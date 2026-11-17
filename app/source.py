"""本地配置源（config-source）。

职责：
- 按服务保存路由发布，每次发布令该服务的 revision 单调递增；
- 提供"当前修订"轻量查询与"指定修订全量配置"查询；
- 支持故障注入：慢响应、错误响应、超时（挂起），仅作用于全量配置拉取，
  当前修订查询始终可靠（保证缓存实例能感知修订推进）。
"""
from __future__ import annotations

import asyncio
import os
import sqlite3
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

DB_PATH = os.environ.get("SOURCE_DB", "/data/source.db")

# 源身份：首次建库时生成并持久化在 meta 表里。数据卷丢失后空库重建会得到
# 新的 source_id，使缓存能区分"新源的同号修订"与"旧快照"。
_SOURCE_ID: str | None = None

# 故障注入状态（进程内即可，编排中只有一个配置源实例）
_fault_lock = asyncio.Lock()
_fault: dict[str, Any] = {"mode": "ok", "delay": 0.0, "code": 500}

# 运行期统计，便于测试断言"并发合并后实际回源次数"
_metrics: dict[str, Any] = {
    "publish_total": 0,
    "fetch_total": 0,
    "fetch_by_revision": {},
    "fault_injected_total": 0,
    "volume_rebuild_total": 0,
}
_metrics_lock = asyncio.Lock()


def _connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def _bootstrap() -> None:
    """建表并确保源身份存在（幂等；首次建库生成新的 source_id）。"""
    global _SOURCE_ID
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    conn = _connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS releases (
                service  TEXT NOT NULL,
                revision INTEGER NOT NULL,
                nodes    TEXT NOT NULL,
                published_at REAL NOT NULL,
                PRIMARY KEY (service, revision)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS current_rev (
                service TEXT PRIMARY KEY,
                revision INTEGER NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """
        )
        row = conn.execute("SELECT value FROM meta WHERE key='source_id'").fetchone()
        if row is None:
            _SOURCE_ID = uuid.uuid4().hex
            conn.execute(
                "INSERT INTO meta(key, value) VALUES('source_id', ?)", (_SOURCE_ID,)
            )
        else:
            _SOURCE_ID = row["value"]
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def source_id() -> str:
    if _SOURCE_ID is None:
        _bootstrap()
    assert _SOURCE_ID is not None
    return _SOURCE_ID


@asynccontextmanager
async def lifespan(app: FastAPI):
    _bootstrap()
    yield


app = FastAPI(
    title="配置源 API（config-source）",
    description=(
        "路由配置发布、修订查询与故障模拟。故障只作用于全量配置拉取。"
        "每个库有持久化的 source_id；空库重建会换新身份。"
    ),
    version="1.1.0",
    lifespan=lifespan,
)


class PublishRequest(BaseModel):
    service: str = Field(..., examples=["payments"])
    nodes: list[str] = Field(..., examples=[["10.0.0.1:80", "10.0.0.2:80"]])


class FaultRequest(BaseModel):
    mode: str = Field(
        "ok",
        description="ok=正常；delay=延迟 delay 秒后正常返回；error=返回 HTTP 错误；hang=挂起直到超时",
    )
    delay: float = Field(0.0, ge=0.0, description="delay 模式下的延迟秒数")
    code: int = Field(500, ge=400, le=599, description="error 模式下返回的状态码")


@app.post("/admin/publish", summary="发布一次路由配置（修订 +1）")
async def publish(req: PublishRequest) -> dict[str, Any]:
    import json

    conn = _connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT revision FROM current_rev WHERE service=?", (req.service,)
        ).fetchone()
        next_rev = (row["revision"] + 1) if row else 1
        conn.execute(
            "INSERT INTO releases(service, revision, nodes, published_at) VALUES (?,?,?,?)",
            (req.service, next_rev, json.dumps(req.nodes), time.time()),
        )
        conn.execute(
            "INSERT INTO current_rev(service, revision) VALUES(?,?) "
            "ON CONFLICT(service) DO UPDATE SET revision=excluded.revision",
            (req.service, next_rev),
        )
        conn.commit()
    finally:
        conn.close()

    async with _metrics_lock:
        _metrics["publish_total"] += 1
    return {
        "service": req.service,
        "revision": next_rev,
        "source_id": source_id(),
        "nodes": req.nodes,
        "published_at": time.time(),
    }


@app.get("/services/{service}/current", summary="查询当前修订与源身份（轻量、始终可靠）")
async def current_revision(service: str) -> dict[str, Any]:
    conn = _connect()
    try:
        row = conn.execute(
            "SELECT revision FROM current_rev WHERE service=?", (service,)
        ).fetchone()
    finally:
        conn.close()
    if row is None:
        # 404 也带上源身份：服务尚未在新源发布时，缓存仍能确认已经换源。
        raise HTTPException(
            status_code=404,
            detail={
                "error": f"service '{service}' not found",
                "service": service,
                "source_id": source_id(),
            },
        )
    return {"service": service, "revision": row["revision"], "source_id": source_id()}


@app.get(
    "/services/{service}/revisions/{revision}",
    summary="拉取指定修订的全量路由（会被故障注入影响）",
)
async def get_revision(service: str, revision: int) -> dict[str, Any]:
    import json

    # 先在"请求开始时刻"取数并固定响应内容与源身份，再做故障延迟。
    # 这样 delay 模式模拟的是"旧源已经算好响应、但迟迟才送达"——
    # 若延迟期间数据卷丢失并重建，迟到的响应仍带旧 source_id，缓存可据
    # 此识别并拒绝覆盖新源结果。
    conn = _connect()
    try:
        row = conn.execute(
            "SELECT revision, nodes, published_at FROM releases "
            "WHERE service=? AND revision=?",
            (service, revision),
        ).fetchone()
    finally:
        conn.close()
    if row is None:
        raise HTTPException(
            status_code=404,
            detail=f"revision {revision} of service '{service}' not found",
        )
    payload = {
        "service": service,
        "revision": row["revision"],
        "source_id": source_id(),
        "nodes": json.loads(row["nodes"]),
        "published_at": row["published_at"],
    }

    # 故障注入仅作用于全量拉取
    async with _fault_lock:
        mode, delay, code = _fault["mode"], float(_fault["delay"]), int(_fault["code"])
    if mode != "ok":
        async with _metrics_lock:
            _metrics["fault_injected_total"] += 1

    if mode == "delay" and delay > 0:
        await asyncio.sleep(delay)
    elif mode == "hang":
        # 一直挂起，依赖客户端超时/连接断开
        await asyncio.Event().wait()
    elif mode == "error":
        raise HTTPException(status_code=code, detail=f"injected error {code}")

    async with _metrics_lock:
        _metrics["fetch_total"] += 1
        by_rev = _metrics["fetch_by_revision"].setdefault(service, {})
        by_rev[str(revision)] = by_rev.get(str(revision), 0) + 1

    return payload


@app.get("/admin/fault", summary="查看当前故障注入配置")
async def get_fault() -> dict[str, Any]:
    async with _fault_lock:
        return dict(_fault)


@app.post("/admin/fault", summary="设置故障注入（ok/delay/error/hang）")
async def set_fault(req: FaultRequest) -> dict[str, Any]:
    if req.mode not in {"ok", "delay", "error", "hang"}:
        raise HTTPException(status_code=400, detail="mode must be ok/delay/error/hang")
    async with _fault_lock:
        _fault.update(mode=req.mode, delay=req.delay, code=req.code)
        return dict(_fault)


@app.get("/admin/metrics", summary="查看发布/回源统计")
async def metrics() -> dict[str, Any]:
    async with _metrics_lock:
        import copy

        return copy.deepcopy(_metrics)


@app.get("/admin/source_id", summary="查看当前源身份（空库重建后会变化）")
async def get_source_id() -> dict[str, str]:
    return {"source_id": source_id()}


@app.post(
    "/admin/simulate_volume_loss",
    summary="模拟数据卷丢失后空库重建（换新源身份、修订从 1 重新开始）",
)
async def simulate_volume_loss() -> dict[str, Any]:
    """清空 releases/current_rev 并轮换 source_id。

    真实事故里由 `docker volume rm` + 重启完成；此处等价地在原进程内换库，
    便于 /docs 演示，也便于测试"重建前发起的慢回源跨过换源"这一交错场景
    （进程重启会打断在途请求，反而无法复现）。
    """
    global _SOURCE_ID

    conn = _connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("DELETE FROM releases")
        conn.execute("DELETE FROM current_rev")
        new_id = uuid.uuid4().hex
        conn.execute(
            "INSERT INTO meta(key, value) VALUES('source_id', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (new_id,),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    _SOURCE_ID = new_id
    async with _metrics_lock:
        _metrics["volume_rebuild_total"] = _metrics.get("volume_rebuild_total", 0) + 1
    return {"rebuilt": True, "source_id": new_id, "revision_base": 1}
