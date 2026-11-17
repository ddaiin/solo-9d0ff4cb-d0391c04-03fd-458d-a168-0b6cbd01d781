"""路由查询缓存实例（cache）。

两个实例共享同一个 SQLite 数据库（docker volume / 本地共享目录），通过
SQLite 的行级事务协调"跨实例并发未命中合并（singleflight）"。

关键保证：
1. 修订+源身份一致：每次查询先向配置源确认当前修订及其 source_id；只
   返回/写入该 (source_id, revision) 的快照。配置源数据卷丢失后用空库
   重建会轮换 source_id，旧源的同号修订快照因此不会被误命中。
2. 同修订并发未命中合并：同一 (service, revision, source_id) 同一时刻
   只允许一个实例回源，其余实例在库内等待结果（snapshot 或 failure 记录）。
3. 租约接管：回源持有者周期性续租；持有者超时或进程退出后，其他实例
   可在租约过期后接管回源。
4. 慢回源跨修订/跨源不写脏数据：回源返回后再次核对"该修订与源身份
   仍是当前值"，否则只按旧源标记为 stale，绝不覆盖新源结果。
5. 回源失败明确 503：失败记录带冷却期，冷却期内快速失败；旧快照
   仍可通过 /snapshots 与故障响应中的 last_good 排障。
6. 源不可用时保留降级：只使用"最后一次确认的源身份"下的有效快照；
   已确认换源后，旧源快照不能再冒充新源路由。
"""
from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import time
import uuid
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

DB_PATH = os.environ.get("CACHE_DB", "/data/cache.db")
SOURCE_BASE = os.environ.get("SOURCE_BASE", "http://source:8080")
INSTANCE_ID = os.environ.get("INSTANCE_ID", f"cache-{uuid.uuid4().hex[:8]}")
HTTP_TIMEOUT = float(os.environ.get("FETCH_TIMEOUT", "6.0"))
LEASE_TTL = float(os.environ.get("LEASE_TTL", "2.0"))
HEARTBEAT_INTERVAL = float(os.environ.get("HEARTBEAT_INTERVAL", "0.7"))
FAILURE_COOLDOWN = float(os.environ.get("FAILURE_COOLDOWN", "3.0"))
POLL_INTERVAL = float(os.environ.get("POLL_INTERVAL", "0.15"))

# 旧版缓存库迁移时使用的占位源身份；它永远不会匹配真实 source_id，
# 因此这些快照只能通过 /snapshots 排障，不能成为现役或降级结果。
LEGACY_SOURCE_ID = "legacy"

SNAPSHOTS_DDL = """
CREATE TABLE IF NOT EXISTS snapshots (
    service     TEXT NOT NULL,
    revision    INTEGER NOT NULL,
    source_id   TEXT NOT NULL,            -- 配置源身份；空库重建后会变化
    nodes       TEXT NOT NULL,
    status      TEXT NOT NULL,            -- valid | stale
    source_published_at REAL,
    cached_at   REAL NOT NULL,
    PRIMARY KEY (service, revision, source_id)
)
"""

INFLIGHT_DDL = """
CREATE TABLE IF NOT EXISTS inflight (
    service     TEXT NOT NULL,
    revision    INTEGER NOT NULL,
    source_id   TEXT NOT NULL,
    leader      TEXT NOT NULL,
    lease_expires_at REAL NOT NULL,
    started_at  REAL NOT NULL,
    PRIMARY KEY (service, revision, source_id)
)
"""

FAILURES_DDL = """
CREATE TABLE IF NOT EXISTS failures (
    service    TEXT NOT NULL,
    revision   INTEGER NOT NULL,
    source_id  TEXT NOT NULL,
    error      TEXT NOT NULL,
    cooldown_until REAL NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (service, revision, source_id)
)
"""

SERVICE_SOURCE_DDL = """
CREATE TABLE IF NOT EXISTS service_source (
    service    TEXT PRIMARY KEY,
    source_id  TEXT NOT NULL,
    revision   INTEGER NOT NULL,
    updated_at REAL NOT NULL
)
"""


def _connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def _ensure_identity_table(
    conn: sqlite3.Connection, name: str, ddl: str, legacy_select: str
) -> None:
    """建表；若旧版本表没有 source_id，则原样迁移为 legacy 身份。

    legacy 快照永远不会匹配真实 source_id，但仍可通过 /snapshots 排障。
    """
    cols = {r["name"] for r in conn.execute(f"PRAGMA table_info({name})").fetchall()}
    if not cols:
        conn.execute(ddl)
        return
    if "source_id" in cols:
        return

    legacy = f"{name}_pre_source_identity"
    conn.execute(f"ALTER TABLE {name} RENAME TO {legacy}")
    conn.execute(ddl)
    # legacy_select 的列顺序必须与 ddl 一致，并在第二列后插入 legacy 身份。
    insert_cols = {
        "snapshots": "service, revision, source_id, nodes, status, "
        "source_published_at, cached_at",
        "inflight": "service, revision, source_id, leader, lease_expires_at, started_at",
        "failures": "service, revision, source_id, error, cooldown_until, updated_at",
    }[name]
    conn.execute(
        f"INSERT INTO {name}({insert_cols}) SELECT {legacy_select} FROM {legacy}"
    )
    if name == "snapshots":
        # 旧版没有源身份，无法证明这些快照属于当前源：只保留作排障。
        conn.execute(
            "UPDATE snapshots SET status='stale' WHERE source_id=?", (LEGACY_SOURCE_ID,)
        )
    elif name == "inflight":
        # 旧版租约可能属于任何源身份，直接清掉让下一次查询重新竞争。
        conn.execute("DELETE FROM inflight WHERE source_id=?", (LEGACY_SOURCE_ID,))
    conn.execute(f"DROP TABLE {legacy}")


def init_db() -> None:
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    conn = _connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        _ensure_identity_table(
            conn,
            "snapshots",
            SNAPSHOTS_DDL,
            "service, revision, 'legacy', nodes, status, source_published_at, cached_at",
        )
        _ensure_identity_table(
            conn,
            "inflight",
            INFLIGHT_DDL,
            "service, revision, 'legacy', leader, lease_expires_at, started_at",
        )
        _ensure_identity_table(
            conn,
            "failures",
            FAILURES_DDL,
            "service, revision, 'legacy', error, cooldown_until, updated_at",
        )
        conn.execute(SERVICE_SOURCE_DDL)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 配置源客户端
# ---------------------------------------------------------------------------
class SourceUnavailable(Exception):
    pass


class SourceNotFound(HTTPException):
    """源确认该服务不存在（404）。source_id 可帮助缓存识别已经换源。"""

    def __init__(self, service: str, source_id: str | None) -> None:
        super().__init__(
            status_code=404,
            detail={
                "error": f"service '{service}' not found",
                "service": service,
                "source_id": source_id,
            },
        )
        self.service = service
        self.source_id = source_id


async def _source_current(service: str) -> tuple[int, str]:
    """返回 (当前修订, 配置源身份)。轻量接口，不受故障注入影响。"""
    try:
        async with httpx.AsyncClient(base_url=SOURCE_BASE, timeout=HTTP_TIMEOUT) as c:
            r = await c.get(f"/services/{service}/current")
            if r.status_code == 404:
                body = r.json()
                detail = body.get("detail")
                hinted = detail.get("source_id") if isinstance(detail, dict) else None
                raise SourceNotFound(service, str(hinted) if hinted else None)
            r.raise_for_status()
            body = r.json()
            return int(body["revision"]), str(body["source_id"])
    except (SourceNotFound, HTTPException):
        raise
    except Exception as exc:  # 连不上 / 超时 / 5xx / 响应不完整
        raise SourceUnavailable(f"current revision lookup failed: {exc}") from exc


async def _source_fetch(service: str, revision: int) -> dict[str, Any]:
    async with httpx.AsyncClient(base_url=SOURCE_BASE, timeout=HTTP_TIMEOUT) as c:
        r = await c.get(f"/services/{service}/revisions/{revision}")
        if r.status_code >= 400:
            raise SourceUnavailable(f"origin returned HTTP {r.status_code}: {r.text[:200]}")
        return r.json()


# ---------------------------------------------------------------------------
# DB 辅助
# ---------------------------------------------------------------------------
def _get_snapshot(
    conn: sqlite3.Connection, service: str, revision: int, source_id: str
) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM snapshots WHERE service=? AND revision=? AND source_id=?",
        (service, revision, source_id),
    ).fetchone()


def _get_known_source(conn: sqlite3.Connection, service: str) -> str | None:
    row = conn.execute(
        "SELECT source_id FROM service_source WHERE service=?", (service,)
    ).fetchone()
    return row["source_id"] if row is not None else None


def _last_good(
    conn: sqlite3.Connection, service: str, source_id: str | None
) -> dict[str, Any] | None:
    """最近一次有效快照。

    严格限定 source_id：没有确认过源身份（None）就视为没有可用的 last_good，
    旧源/legacy 快照只能排障，不能被当作现役或降级结果。
    """
    if source_id is None:
        return None
    row = conn.execute(
        "SELECT * FROM snapshots WHERE service=? AND source_id=? AND status='valid' "
        "ORDER BY revision DESC LIMIT 1",
        (service, source_id),
    ).fetchone()
    if row is None:
        return None
    return {
        "service": row["service"],
        "revision": row["revision"],
        "source_id": row["source_id"],
        "nodes": json.loads(row["nodes"]),
        "cached_at": row["cached_at"],
    }


def _adopt_source(
    conn: sqlite3.Connection, service: str, source_id: str, revision: int
) -> None:
    """记录某服务最后一次确认的源身份；换源时旧源快照全部降为 stale。"""
    _retire_sources(service, source_id, conn=conn, revision=revision)


def _retire_sources(
    service: str,
    source_id: str,
    conn: sqlite3.Connection | None = None,
    revision: int | None = None,
) -> None:
    """确认换源：记录新源身份，并把其它源的有效快照降为 stale（保留排障）。"""
    own = conn is None
    if conn is None:
        conn = _connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT source_id, revision FROM service_source WHERE service=?",
                (service,),
            ).fetchone()
            if row is None or row["source_id"] != source_id:
                conn.execute(
                    "UPDATE snapshots SET status='stale' "
                    "WHERE service=? AND source_id<>? AND status='valid'",
                    (service, source_id),
                )
            keep_rev = revision if revision is not None else (
                row["revision"] if row is not None and row["source_id"] == source_id else 0
            )
            conn.execute(
                "INSERT INTO service_source(service, source_id, revision, updated_at) "
                "VALUES(?,?,?,?) ON CONFLICT(service) DO UPDATE SET "
                "source_id=excluded.source_id, revision=excluded.revision, "
                "updated_at=excluded.updated_at",
                (service, source_id, keep_rev, time.time()),
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
    finally:
        if own:
            conn.close()


def _retire_if_source_changed(service: str, source_id: str) -> bool:
    """遇到新源 404 时：只有确实换过源（或留有旧数据）才落地换源标记。"""
    conn = _connect()
    try:
        known = _get_known_source(conn, service)
        if known == source_id:
            return False
        if known is None:
            exists = conn.execute(
                "SELECT 1 FROM snapshots WHERE service=? LIMIT 1", (service,)
            ).fetchone()
            if exists is None:
                return False
        _retire_sources(service, source_id, conn=conn)
        return True
    finally:
        conn.close()


def _try_acquire_lease(
    conn: sqlite3.Connection, service: str, revision: int, source_id: str
) -> bool:
    """尝试成为 (service, revision, source_id) 的回源 leader；租约有效则失败。"""
    now = time.time()
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            "SELECT leader, lease_expires_at FROM inflight "
            "WHERE service=? AND revision=? AND source_id=?",
            (service, revision, source_id),
        ).fetchone()
        if row is not None and row["lease_expires_at"] > now:
            conn.commit()
            return False
        # 无记录，或租约已过期 -> 接管
        conn.execute(
            "INSERT INTO inflight(service, revision, source_id, leader, "
            "lease_expires_at, started_at) VALUES(?,?,?,?,?,?) "
            "ON CONFLICT(service, revision, source_id) DO UPDATE SET "
            "leader=excluded.leader, lease_expires_at=excluded.lease_expires_at, "
            "started_at=excluded.started_at",
            (service, revision, source_id, INSTANCE_ID, now + LEASE_TTL, now),
        )
        conn.commit()
        return True
    except Exception:
        conn.rollback()
        raise


def _renew_lease(
    conn: sqlite3.Connection, service: str, revision: int, source_id: str
) -> bool:
    now = time.time()
    row = conn.execute(
        "SELECT leader FROM inflight WHERE service=? AND revision=? AND source_id=?",
        (service, revision, source_id),
    ).fetchone()
    if row is None or row["leader"] != INSTANCE_ID:
        return False
    conn.execute(
        "UPDATE inflight SET lease_expires_at=? "
        "WHERE service=? AND revision=? AND source_id=? AND leader=?",
        (now + LEASE_TTL, service, revision, source_id, INSTANCE_ID),
    )
    return True


def _release_lease(
    conn: sqlite3.Connection, service: str, revision: int, source_id: str
) -> None:
    conn.execute(
        "DELETE FROM inflight WHERE service=? AND revision=? AND source_id=? AND leader=?",
        (service, revision, source_id, INSTANCE_ID),
    )


def _record_failure(
    conn: sqlite3.Connection, service: str, revision: int, source_id: str, error: str
) -> None:
    now = time.time()
    conn.execute(
        "INSERT INTO failures(service, revision, source_id, error, cooldown_until, updated_at) "
        "VALUES(?,?,?,?,?,?) "
        "ON CONFLICT(service, revision, source_id) DO UPDATE SET error=excluded.error, "
        "cooldown_until=excluded.cooldown_until, updated_at=excluded.updated_at",
        (service, revision, source_id, error[:500], now + FAILURE_COOLDOWN, now),
    )


def _save_snapshot(
    conn: sqlite3.Connection,
    service: str,
    revision: int,
    source_id: str,
    nodes: list[str],
    source_published_at: float | None,
    still_current: bool,
) -> str:
    """写入快照；仅当源身份+修订仍为当前值才标记 valid，否则标记 stale。"""
    now = time.time()
    status = "valid" if still_current else "stale"
    conn.execute(
        "INSERT INTO snapshots(service, revision, source_id, nodes, status, "
        "source_published_at, cached_at) VALUES(?,?,?,?,?,?,?) "
        "ON CONFLICT(service, revision, source_id) DO UPDATE SET nodes=excluded.nodes, "
        "status=excluded.status, source_published_at=excluded.source_published_at, "
        "cached_at=excluded.cached_at",
        (service, revision, source_id, json.dumps(nodes), status,
         source_published_at, now),
    )
    return status


# ---------------------------------------------------------------------------
# 核心：singleflight 查询
# ---------------------------------------------------------------------------
def _degraded_result(service: str) -> dict[str, Any]:
    """源不可用时的降级：只使用最后确认的源身份下的有效快照。"""
    conn = _connect()
    try:
        known = _get_known_source(conn, service)
        good = _last_good(conn, service, known)
        if good is None:
            raise HTTPException(
                status_code=503,
                detail={
                    "error": "origin unavailable and no local snapshot",
                    "service": service,
                    "source_id": known,
                    "last_good": None,
                },
            )
        return {
            "service": service,
            "revision": good["revision"],
            "source_id": good["source_id"],
            "nodes": good["nodes"],
            "served_by": INSTANCE_ID,
            "from_cache": True,
            "degraded": True,
            "cached_at": good["cached_at"],
        }
    finally:
        conn.close()


async def _query(service: str) -> dict[str, Any]:
    # 第一步：确认当前修订与源身份。配置源整体不可达时降级：
    # 有"当前源身份"下的有效快照则降级服务（标记 degraded），否则 503。
    try:
        current, source_id = await _source_current(service)
    except SourceNotFound as exc:
        # 新源已确认该服务无发布（典型于空库重建后尚未发布）：旧源快照
        # 不能继续冒充现役路由，这里直接 404。
        if exc.source_id is not None:
            _retire_if_source_changed(service, exc.source_id)
        raise
    except SourceUnavailable:
        return _degraded_result(service)

    conn = _connect()
    try:
        known = _get_known_source(conn, service)
        if known != source_id:
            # 确认换源：记录新身份，旧源有效快照降为 stale（仍可排障）
            _adopt_source(conn, service, source_id, current)
        snap = _get_snapshot(conn, service, current, source_id)
        if snap is not None and snap["status"] == "valid":
            return {
                "service": service,
                "revision": current,
                "source_id": source_id,
                "nodes": json.loads(snap["nodes"]),
                "served_by": INSTANCE_ID,
                "from_cache": True,
                "cached_at": snap["cached_at"],
            }

        # 失败冷却期内快速明确失败（旧快照仍可单独查询）。
        # 若仍有 leader 持有效租约（其回源可能仍在途），不提前失败，转入等待/接管逻辑。
        fail = conn.execute(
            "SELECT * FROM failures WHERE service=? AND revision=? AND source_id=?",
            (service, current, source_id),
        ).fetchone()
        inflight_row = conn.execute(
            "SELECT lease_expires_at FROM inflight "
            "WHERE service=? AND revision=? AND source_id=?",
            (service, current, source_id),
        ).fetchone()
        lease_alive = inflight_row is not None and inflight_row["lease_expires_at"] > time.time()
        if fail is not None and fail["cooldown_until"] > time.time() and not lease_alive:
            raise HTTPException(
                status_code=503,
                detail={
                    "error": "origin unavailable (failure cooldown)",
                    "reason": fail["error"],
                    "retry_after": round(fail["cooldown_until"] - time.time(), 2),
                    "source_id": source_id,
                    "last_good": _last_good(conn, service, source_id),
                },
            )

        is_leader = _try_acquire_lease(conn, service, current, source_id)

        if is_leader:
            return await _run_as_leader(conn, service, current, source_id)
        return await _wait_as_follower(conn, service, current, source_id)
    finally:
        conn.close()


async def _run_as_leader(
    conn: sqlite3.Connection, service: str, revision: int, source_id: str
) -> dict[str, Any]:
    heartbeat_task = asyncio.create_task(_heartbeat(service, revision, source_id))
    try:
        # 硬时限：回源不能无限占用回源资格；超时后停心跳、放租约，
        # 其他实例可在租约过期后接管（即使本进程仍然存活）。
        payload = await asyncio.wait_for(
            _source_fetch(service, revision), timeout=HTTP_TIMEOUT
        )
    except asyncio.TimeoutError:
        heartbeat_task.cancel()
        conn2 = _connect()
        try:
            conn2.execute("BEGIN IMMEDIATE")
            _record_failure(
                conn2, service, revision, source_id,
                f"origin fetch timeout after {HTTP_TIMEOUT}s",
            )
            _release_lease(conn2, service, revision, source_id)
            conn2.commit()
        finally:
            conn2.close()
        raise HTTPException(
            status_code=503,
            detail={
                "error": "origin unavailable",
                "reason": f"origin fetch timeout after {HTTP_TIMEOUT}s",
                "service": service,
                "requested_revision": revision,
                "source_id": source_id,
                "last_good": _last_good(conn, service, source_id),
            },
        )
    except SourceUnavailable as exc:
        heartbeat_task.cancel()
        conn2 = _connect()
        try:
            conn2.execute("BEGIN IMMEDIATE")
            _record_failure(conn2, service, revision, source_id, str(exc))
            _release_lease(conn2, service, revision, source_id)
            conn2.commit()
        finally:
            conn2.close()
        raise HTTPException(
            status_code=503,
            detail={
                "error": "origin unavailable",
                "reason": str(exc),
                "service": service,
                "requested_revision": revision,
                "source_id": source_id,
                "last_good": _last_good(conn, service, source_id),
            },
        )
    except Exception as exc:
        heartbeat_task.cancel()
        conn2 = _connect()
        try:
            conn2.execute("BEGIN IMMEDIATE")
            _record_failure(conn2, service, revision, source_id, f"unexpected: {exc!r}")
            _release_lease(conn2, service, revision, source_id)
            conn2.commit()
        finally:
            conn2.close()
        raise HTTPException(
            status_code=503,
            detail={"error": "origin unavailable", "reason": repr(exc),
                    "source_id": source_id,
                    "last_good": _last_good(conn, service, source_id)},
        )
    else:
        heartbeat_task.cancel()

    # 回源响应若来自另一个源身份或另一个修订（回源途中源被空库重建，
    # 或源端取数时机晚于请求），直接丢弃：不能把新源数据挂在旧身份下，
    # 也不能把旧源数据冒充新源结果。
    payload_source = payload.get("source_id")
    payload_revision = payload.get("revision", revision)
    if (
        payload_source is not None and str(payload_source) != source_id
    ) or int(payload_revision) != revision:
        conn2 = _connect()
        try:
            conn2.execute("BEGIN IMMEDIATE")
            _release_lease(conn2, service, revision, source_id)
            conn2.commit()
        finally:
            conn2.close()
        raise HTTPException(
            status_code=409,
            detail={
                "error": "source identity or revision changed during origin fetch; retry for latest",
                "requested_revision": revision,
                "requested_source_id": source_id,
                "fetched_revision": payload_revision,
                "fetched_source_id": payload_source,
            },
        )

    # 回源成功：核对"该修订 + 该源身份"是否仍是当前值，
    # 防止慢回源把旧源/旧修订响应写成新源的有效缓存。
    try:
        latest, latest_source = await _source_current(service)
        still_current = latest == revision and latest_source == source_id
        verify_error = None
    except SourceNotFound as exc:
        # 换源后新源尚未发布该服务：数据只保留为旧源 stale 快照。
        if exc.source_id is not None:
            _retire_if_source_changed(service, exc.source_id)
        latest, latest_source = revision, source_id
        still_current = False
        verify_error = None
    except SourceUnavailable as exc:
        # 无法复核就不晋升为 valid：宁可保留旧快照的降级语义，
        # 也不让一份无法确认归属的响应成为现役路由。
        latest, latest_source = revision, source_id
        still_current = False
        verify_error = str(exc)

    conn3 = _connect()
    try:
        conn3.execute("BEGIN IMMEDIATE")
        status = _save_snapshot(
            conn3,
            service,
            revision,
            source_id,
            payload["nodes"],
            payload.get("published_at"),
            still_current,
        )
        # 成功后清除该 (源, 修订) 的失败记录与租约
        conn3.execute(
            "DELETE FROM failures WHERE service=? AND revision=? AND source_id=?",
            (service, revision, source_id),
        )
        _release_lease(conn3, service, revision, source_id)
        conn3.commit()
    finally:
        conn3.close()

    if not still_current:
        if verify_error is not None:
            raise HTTPException(
                status_code=503,
                detail={
                    "error": "origin became unavailable before fetched data could be confirmed",
                    "reason": verify_error,
                    "requested_revision": revision,
                    "requested_source_id": source_id,
                    "last_good": _last_good(conn, service, source_id),
                },
            )
        # 旧修订/旧源已过期：不把它当有效结果返回，让请求走新源/新修订
        raise HTTPException(
            status_code=409,
            detail={
                "error": "revision or source advanced during slow origin fetch; retry for latest",
                "fetched_revision": revision,
                "fetched_source_id": source_id,
                "current_revision": latest,
                "current_source_id": latest_source,
            },
        )

    return {
        "service": service,
        "revision": revision,
        "source_id": source_id,
        "nodes": payload["nodes"],
        "served_by": INSTANCE_ID,
        "from_cache": False,
        "cached_at": time.time(),
        "snapshot_status": status,
    }


async def _heartbeat(service: str, revision: int, source_id: str) -> None:
    while True:
        await asyncio.sleep(HEARTBEAT_INTERVAL)
        try:
            conn = _connect()
            try:
                if not _renew_lease(conn, service, revision, source_id):
                    return  # 已被接管
            finally:
                conn.close()
        except Exception:
            pass


async def _wait_as_follower(
    conn: sqlite3.Connection, service: str, revision: int, source_id: str
) -> dict[str, Any]:
    # 覆盖：leader 硬超时 + 租约 TTL + 接管者自己的回源时间，再加余量
    deadline = time.time() + HTTP_TIMEOUT * 3 + LEASE_TTL * 2
    next_identity_check = time.time() + 0.3
    while time.time() < deadline:
        await asyncio.sleep(POLL_INTERVAL)

        # 低频复核当前源身份/修订：若等待期间发生换源或发布，立即让客户端
        # 重试新目标，而不是在旧 (源, 修订) 上一直等到超时。
        if time.time() >= next_identity_check:
            next_identity_check = time.time() + 0.5
            try:
                latest, latest_source = await _source_current(service)
            except SourceNotFound as exc:
                if exc.source_id is not None and exc.source_id != source_id:
                    _retire_if_source_changed(service, exc.source_id)
                    raise HTTPException(
                        status_code=409,
                        detail={
                            "error": "source changed and service is not published there; retry",
                            "requested_source_id": source_id,
                            "current_source_id": exc.source_id,
                        },
                    )
            except SourceUnavailable:
                pass
            else:
                if latest_source != source_id or latest != revision:
                    raise HTTPException(
                        status_code=409,
                        detail={
                            "error": "revision or source advanced while waiting; retry for latest",
                            "requested_revision": revision,
                            "requested_source_id": source_id,
                            "current_revision": latest,
                            "current_source_id": latest_source,
                        },
                    )

        snap = _get_snapshot(conn, service, revision, source_id)
        if snap is not None and snap["status"] == "valid":
            return {
                "service": service,
                "revision": revision,
                "source_id": source_id,
                "nodes": json.loads(snap["nodes"]),
                "served_by": INSTANCE_ID,
                "from_cache": True,
                "coalesced": True,
                "cached_at": snap["cached_at"],
            }

        # leader 失败：共享失败记录生效，冷却期内明确 503。
        # 但若仍有 leader 持有有效租约（例如其回源挂起、只是客户端先超时），
        # 不能直接失败，应等待租约过期后接管。
        fail = conn.execute(
            "SELECT * FROM failures WHERE service=? AND revision=? AND source_id=?",
            (service, revision, source_id),
        ).fetchone()
        inflight_row = conn.execute(
            "SELECT lease_expires_at FROM inflight "
            "WHERE service=? AND revision=? AND source_id=?",
            (service, revision, source_id),
        ).fetchone()
        lease_alive = inflight_row is not None and inflight_row["lease_expires_at"] > time.time()
        if fail is not None and not lease_alive:
            now = time.time()
            if fail["cooldown_until"] > now:
                raise HTTPException(
                    status_code=503,
                    detail={
                        "error": "origin unavailable (coalesced leader failure)",
                        "reason": fail["error"],
                        "retry_after": round(fail["cooldown_until"] - now, 2),
                        "source_id": source_id,
                        "last_good": _last_good(conn, service, source_id),
                    },
                )
            # 冷却已过：清掉旧失败记录，尝试接管重新回源
            conn.execute(
                "DELETE FROM failures WHERE service=? AND revision=? AND source_id=?",
                (service, revision, source_id),
            )
            if _try_acquire_lease(conn, service, revision, source_id):
                return await _run_as_leader(conn, service, revision, source_id)

        # 租约过期（leader 超时/退出）：接管
        if inflight_row is None:
            if _try_acquire_lease(conn, service, revision, source_id):
                return await _run_as_leader(conn, service, revision, source_id)
        elif inflight_row["lease_expires_at"] <= time.time():
            if _try_acquire_lease(conn, service, revision, source_id):
                return await _run_as_leader(conn, service, revision, source_id)

    raise HTTPException(
        status_code=503,
        detail={"error": "timed out waiting for in-flight origin fetch",
                "source_id": source_id,
                "last_good": _last_good(conn, service, source_id)},
    )


# ---------------------------------------------------------------------------
# FastAPI
# ---------------------------------------------------------------------------
app = FastAPI(
    title=f"路由查询缓存 API（{INSTANCE_ID}）",
    description=(
        "两个缓存实例共享 SQLite 状态，提供跨实例并发合并、租约接管、"
        "修订一致性，并以配置源身份（source_id）区分空库重建前后的同号修订。"
        "/docs 可直接操作查询、快照排障与状态检查。"
    ),
    version="1.1.0",
)


@app.on_event("startup")
async def _startup() -> None:
    init_db()


class QueryResult(BaseModel):
    service: str
    revision: int
    source_id: str | None = None
    nodes: list[str]
    served_by: str
    from_cache: bool
    coalesced: bool | None = None
    degraded: bool | None = None
    cached_at: float | None = None
    snapshot_status: str | None = None


@app.get("/routes/{service}", response_model=QueryResult, summary="查询服务当前路由（含修订与源身份）")
async def query_route(service: str) -> dict[str, Any]:
    return await _query(service)


@app.get("/snapshots/{service}", summary="列出该服务全部缓存快照（含 stale/旧源，供排障）")
async def list_snapshots(service: str) -> dict[str, Any]:
    conn = _connect()
    try:
        known = _get_known_source(conn, service)
        rows = conn.execute(
            "SELECT service, revision, source_id, nodes, status, source_published_at, cached_at "
            "FROM snapshots WHERE service=? ORDER BY revision, source_id",
            (service,),
        ).fetchall()
        return {
            "service": service,
            "current_source_id": known,
            "snapshots": [
                {
                    "revision": r["revision"],
                    "source_id": r["source_id"],
                    "current_source": r["source_id"] == known,
                    "nodes": json.loads(r["nodes"]),
                    "status": r["status"],
                    "source_published_at": r["source_published_at"],
                    "cached_at": r["cached_at"],
                }
                for r in rows
            ],
        }
    finally:
        conn.close()


@app.get(
    "/snapshots/{service}/revisions/{revision}",
    summary="查看指定修订的历史快照（可用 source_id 精确定位旧源，供排障）",
)
async def get_snapshot(
    service: str,
    revision: int,
    source_id: str | None = Query(
        None, description="不填则优先当前源，其次取最近写入的一份快照"
    ),
) -> dict[str, Any]:
    conn = _connect()
    try:
        known = _get_known_source(conn, service)
        if source_id is not None:
            r = _get_snapshot(conn, service, revision, source_id)
        else:
            r = None
            if known is not None:
                r = _get_snapshot(conn, service, revision, known)
            if r is None:
                r = conn.execute(
                    "SELECT * FROM snapshots WHERE service=? AND revision=? "
                    "ORDER BY cached_at DESC LIMIT 1",
                    (service, revision),
                ).fetchone()
        if r is None:
            raise HTTPException(status_code=404, detail="snapshot not found")
        return {
            "service": service,
            "revision": revision,
            "source_id": r["source_id"],
            "current_source": r["source_id"] == known,
            "nodes": json.loads(r["nodes"]),
            "status": r["status"],
            "source_published_at": r["source_published_at"],
            "cached_at": r["cached_at"],
        }
    finally:
        conn.close()


@app.get("/debug/state", summary="共享数据库内部状态（源身份/inflight/failures/快照）")
async def debug_state() -> dict[str, Any]:
    conn = _connect()
    try:
        inflight = [
            dict(r)
            for r in conn.execute(
                "SELECT service, revision, source_id, leader, lease_expires_at, started_at "
                "FROM inflight"
            ).fetchall()
        ]
        failures = [dict(r) for r in conn.execute("SELECT * FROM failures").fetchall()]
        snaps = [
            {
                "service": r["service"],
                "revision": r["revision"],
                "source_id": r["source_id"],
                "status": r["status"],
                "cached_at": r["cached_at"],
            }
            for r in conn.execute(
                "SELECT service, revision, source_id, status, cached_at FROM snapshots "
                "ORDER BY service, revision, source_id"
            ).fetchall()
        ]
        sources = [dict(r) for r in conn.execute(
            "SELECT service, source_id, revision, updated_at FROM service_source"
        ).fetchall()]
        return {
            "instance_id": INSTANCE_ID,
            "now": time.time(),
            "service_source": sources,
            "inflight": inflight,
            "failures": failures,
            "snapshots": snaps,
        }
    finally:
        conn.close()


@app.post("/debug/reset", summary="清空共享缓存状态（测试用）")
async def debug_reset() -> dict[str, Any]:
    conn = _connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("DELETE FROM snapshots")
        conn.execute("DELETE FROM inflight")
        conn.execute("DELETE FROM failures")
        conn.execute("DELETE FROM service_source")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return {"reset": True, "by": INSTANCE_ID}


@app.get("/health", summary="健康检查")
async def health() -> dict[str, str]:
    return {"status": "ok", "instance_id": INSTANCE_ID}
