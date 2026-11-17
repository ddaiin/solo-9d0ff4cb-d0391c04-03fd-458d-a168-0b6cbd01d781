"""源数据卷丢失 / 空库重建场景自测（不依赖 Docker）。

覆盖：
R1 重建前后同号修订：新源 rev1 必须返回新节点，不能被旧快照命中
R2 旧快照仍可查作排障，但标记 stale + current_source=false
R3 重建前发起的慢回源在新源发布之后完成：不得覆盖新源结果
R4 新源上的并发未命中仍合并为一次回源
R5 源不可用时降级返回"已确认新源"的快照；旧源快照不能冒充新源路由
R6 源恢复后新发布继续生效
R7 旧版本（无 source_id）缓存库可平滑迁移，旧快照降级为 legacy 排障数据
"""
from __future__ import annotations

import asyncio
import os
import signal
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
PY = str(ROOT / ".venv" / "bin" / "python")
DATA = ROOT / "data"
LOG = DATA / "logs"
SRC, C1, C2 = "http://127.0.0.1:8080", "http://127.0.0.1:8081", "http://127.0.0.1:8082"
SERVICE = "billing"

results: list[tuple[str, str, str]] = []


def record(name: str, ok: bool, detail: str = "") -> None:
    results.append(("PASS" if ok else "FAIL", name, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name} {detail}")


class Stack:
    def __init__(self) -> None:
        self.procs: list[subprocess.Popen] = []

    def start(self, what: str, port: int, env: dict[str, str]) -> subprocess.Popen:
        log = open(LOG / f"rebuild-{what}.log", "ab")
        p = subprocess.Popen(
            [PY, "-m", "uvicorn", f"app.{what}:app", "--host", "127.0.0.1", "--port", str(port)],
            cwd=str(ROOT), env={**os.environ, **env},
            stdout=log, stderr=subprocess.STDOUT, preexec_fn=os.setsid,
        )
        self.procs.append(p)
        return p

    @staticmethod
    def kill(p: subprocess.Popen) -> None:
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            p.wait(timeout=5)
        except Exception:
            pass

    def stop_all(self) -> None:
        for p in self.procs:
            self.kill(p)


async def wait_ready(client: httpx.AsyncClient, urls: list[str], timeout: float = 20) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        ok = True
        for u in urls:
            try:
                if (await client.get(u)).status_code != 200:
                    ok = False
            except Exception:
                ok = False
        if ok:
            return
        await asyncio.sleep(0.3)
    raise RuntimeError(f"services not ready: {urls}")


async def publish(client: httpx.AsyncClient, nodes: list[str]) -> dict:
    return (await client.post(
        f"{SRC}/admin/publish", json={"service": SERVICE, "nodes": nodes}
    )).json()


async def source_id(client: httpx.AsyncClient) -> str:
    return (await client.get(f"{SRC}/admin/source_id")).json()["source_id"]


async def main() -> int:
    DATA.mkdir(exist_ok=True)
    LOG.mkdir(parents=True, exist_ok=True)
    for f in (DATA / "source.db", DATA / "cache.db"):
        for suffix in ("", "-wal", "-shm"):
            Path(str(f) + suffix).unlink(missing_ok=True)

    stack = Stack()
    env = {"SOURCE_DB": str(DATA / "source.db"), "CACHE_DB": str(DATA / "cache.db")}
    src_proc = stack.start("source", 8080, env)
    stack.start("cache", 8081, {**env, "SOURCE_BASE": SRC, "INSTANCE_ID": "cache1"})
    stack.start("cache", 8082, {**env, "SOURCE_BASE": SRC, "INSTANCE_ID": "cache2"})

    try:
        async with httpx.AsyncClient(timeout=45) as client:
            await wait_ready(client, [f"{SRC}/docs", f"{C1}/health", f"{C2}/health"])
            await client.post(f"{C1}/debug/reset")
            await client.post(f"{SRC}/admin/fault", json={"mode": "ok"})

            # ---------------------------------------------------------------- R1
            s1 = await source_id(client)
            await publish(client, ["old-1"])
            r1 = await client.get(f"{C1}/routes/{SERVICE}")
            r1b = await client.get(f"{C2}/routes/{SERVICE}")
            ok_r1 = (r1.status_code == 200 and r1.json()["revision"] == 1
                     and r1.json()["nodes"] == ["old-1"]
                     and r1b.json().get("from_cache") is True)
            record("R1 重建前：rev1 写入并跨实例共享", ok_r1,
                   f"rev={r1.json().get('revision')} nodes={r1.json().get('nodes')} "
                   f"c2_cached={r1b.json().get('from_cache')}")

            # 空库重建：源身份轮换，修订从 1 重新开始；两台缓存仍保留旧数据卷
            rebuild = (await client.post(f"{SRC}/admin/simulate_volume_loss")).json()
            s2 = rebuild["source_id"]
            await publish(client, ["new-1"])  # 新源的 rev1
            q_c1 = await client.get(f"{C1}/routes/{SERVICE}")
            q_c2 = await client.get(f"{C2}/routes/{SERVICE}")
            ok_r2 = (
                s2 != s1
                and q_c1.status_code == 200 and q_c2.status_code == 200
                and q_c1.json()["revision"] == 1 and q_c2.json()["revision"] == 1
                and q_c1.json()["nodes"] == ["new-1"] and q_c2.json()["nodes"] == ["new-1"]
                and q_c1.json()["source_id"] == s2 and q_c2.json()["source_id"] == s2
            )
            record("R2 重建后同号 rev1：两实例都返回新节点", ok_r2,
                   f"source_changed={s2 != s1} c1={q_c1.json().get('nodes')} "
                   f"c2={q_c2.json().get('nodes')} sid={q_c1.json().get('source_id') == s2}")

            # ---------------------------------------------------------------- R2
            snaps = (await client.get(f"{C1}/snapshots/{SERVICE}")).json()
            old = next((s for s in snaps["snapshots"]
                        if s["source_id"] == s1 and s["revision"] == 1), None)
            new = next((s for s in snaps["snapshots"]
                        if s["source_id"] == s2 and s["revision"] == 1), None)
            old_by_id = (await client.get(
                f"{C1}/snapshots/{SERVICE}/revisions/1?source_id={s1}"
            )).json()
            default_rev1 = (await client.get(
                f"{C1}/snapshots/{SERVICE}/revisions/1"
            )).json()
            ok_r3 = (
                old is not None and new is not None
                and old["status"] == "stale" and old["current_source"] is False
                and old["nodes"] == ["old-1"]
                and new["status"] == "valid" and new["current_source"] is True
                and old_by_id["status"] == "stale" and old_by_id["nodes"] == ["old-1"]
                and default_rev1["source_id"] == s2 and default_rev1["nodes"] == ["new-1"]
            )
            record("R3 旧快照可按源身份查作排障，但不能冒充新源现役", ok_r3,
                   f"old={old and old['status']}/{old and old['current_source']} "
                   f"new={new and new['status']}/{new and new['current_source']}")

            # ---------------------------------------------------------------- R3
            # 重建前的慢回源：旧源 rev2 已算好响应但延迟送达，期间发生卷重建+新源发布
            await publish(client, ["old-2"])  # 旧源 rev2，未缓存
            await client.post(f"{SRC}/admin/fault", json={"mode": "delay", "delay": 1.5})

            async def slow() -> httpx.Response | Exception:
                try:
                    return await client.get(f"{C1}/routes/{SERVICE}")
                except Exception as exc:
                    return exc

            t_slow = asyncio.create_task(slow())
            await asyncio.sleep(0.4)  # 确保 c1 已发出旧源 rev2 回源
            inflight = (await client.get(f"{C2}/debug/state")).json()["inflight"]
            await client.post(f"{SRC}/admin/simulate_volume_loss")  # 新源 s3
            s3 = await source_id(client)
            await publish(client, ["new-1b"])  # 新源 rev1
            await client.post(f"{SRC}/admin/fault", json={"mode": "ok"})
            during = await client.get(f"{C2}/routes/{SERVICE}")
            late = await t_slow
            after1 = await client.get(f"{C1}/routes/{SERVICE}")
            after2 = await client.get(f"{C2}/routes/{SERVICE}")
            sid_inflight = {x["source_id"] for x in inflight}
            ok_r4 = (
                sid_inflight == {s2} and late.status_code == 409
                and during.status_code == 200 and during.json()["nodes"] == ["new-1b"]
                and after1.json()["nodes"] == ["new-1b"] and after2.json()["nodes"] == ["new-1b"]
                and after1.json()["source_id"] == s3 and after2.json()["source_id"] == s3
            )
            stale_old2 = (await client.get(
                f"{C1}/snapshots/{SERVICE}/revisions/2?source_id={s2}"
            )).json()
            ok_r4 = ok_r4 and stale_old2["status"] == "stale" and stale_old2["nodes"] == ["old-2"]
            record("R4 重建前慢回源在新发布后完成：409 且不覆盖新源结果", ok_r4,
                   f"late={late.status_code} during={during.json().get('nodes')} "
                   f"after={after1.json().get('nodes')} stale_old2={stale_old2.get('status')}")

            # ---------------------------------------------------------------- R4
            await publish(client, ["new-2"])  # 新源 rev2
            await client.post(f"{SRC}/admin/fault", json={"mode": "delay", "delay": 1.0})
            before = (await client.get(f"{SRC}/admin/metrics")).json()["fetch_total"]
            reqs = [client.get(f"{C1 if i % 2 else C2}/routes/{SERVICE}") for i in range(10)]
            responses = await asyncio.gather(*reqs, return_exceptions=True)
            await client.post(f"{SRC}/admin/fault", json={"mode": "ok"})
            after = (await client.get(f"{SRC}/admin/metrics")).json()["fetch_total"]
            statuses = sorted({getattr(x, "status_code", None) for x in responses})
            revs = {x.json()["revision"] for x in responses
                    if hasattr(x, "status_code") and x.status_code == 200}
            nodes = {tuple(x.json()["nodes"]) for x in responses
                     if hasattr(x, "status_code") and x.status_code == 200}
            coalesced = [x for x in responses
                         if hasattr(x, "status_code") and x.status_code == 200
                         and x.json().get("coalesced")]
            sids = {x.json().get("source_id") for x in responses
                    if hasattr(x, "status_code") and x.status_code == 200}
            ok_r5 = (statuses == [200] and revs == {2} and nodes == {("new-2",)}
                     and (after - before) == 1 and len(coalesced) == 9 and sids == {s3})
            record("R5 新源上的并发未命中仍合并为 1 次回源", ok_r5,
                   f"fetches={after - before} coalesced={len(coalesced)} "
                   f"revs={revs} nodes={nodes}")

            # ---------------------------------------------------------------- R5
            stack.kill(src_proc)
            await asyncio.sleep(0.4)
            deg = await client.get(f"{C2}/routes/{SERVICE}")
            unknown = await client.get(f"{C2}/routes/brand-new")
            snaps_down = (await client.get(f"{C1}/snapshots/{SERVICE}")).json()["snapshots"]
            old_valid = [s for s in snaps_down if s["source_id"] != s3 and s["status"] == "valid"]
            body = deg.json() if deg.status_code == 200 else {}
            ok_r6 = (
                deg.status_code == 200 and body.get("degraded") is True
                and body.get("revision") == 2 and body.get("nodes") == ["new-2"]
                and body.get("source_id") == s3
                and unknown.status_code == 503
                and old_valid == []
            )
            record("R6 源不可用：仅降级返回已确认新源快照，旧源快照不冒充", ok_r6,
                   f"degraded={body.get('degraded')} rev={body.get('revision')} "
                   f"old_valid={len(old_valid)} unknown={unknown.status_code}")

            # ---------------------------------------------------------------- R6
            src_proc = stack.start("source", 8080, env)
            await wait_ready(client, [f"{SRC}/docs"])
            assert await source_id(client) == s3, "重启同库后源身份必须保持不变"
            await publish(client, ["new-3"])
            rec = await client.get(f"{C1}/routes/{SERVICE}")
            ok_r7 = (rec.status_code == 200 and rec.json()["revision"] == 3
                     and rec.json()["nodes"] == ["new-3"]
                     and rec.json()["source_id"] == s3)
            record("R7 源恢复后新发布继续生效且源身份稳定", ok_r7,
                   f"rev={rec.json().get('revision')} nodes={rec.json().get('nodes')}")

            # ---------------------------------------------------------------- R7
            for name, url in [("source /docs", f"{SRC}/docs"),
                              ("cache1 /docs", f"{C1}/docs"),
                              ("cache2 /docs", f"{C2}/docs")]:
                rd = await client.get(url)
                record(f"R8 {name} 可打开", rd.status_code == 200, f"status={rd.status_code}")

            # ---------------------------------------------------------------- R8
            # 真实事故路径：停掉源、删掉源库文件、重启空库，缓存卷不动
            stack.kill(src_proc)
            await asyncio.sleep(0.3)
            for suffix in ("", "-wal", "-shm"):
                Path(str(DATA / "source.db") + suffix).unlink(missing_ok=True)
            src_proc = stack.start("source", 8080, env)
            await wait_ready(client, [f"{SRC}/docs"])
            s4 = await source_id(client)
            await publish(client, ["fresh-1"])  # 新源 rev1，与旧源 rev1 同号
            k1 = await client.get(f"{C1}/routes/{SERVICE}")
            k2 = await client.get(f"{C2}/routes/{SERVICE}")
            dbg = (await client.get(f"{C1}/debug/state")).json()
            svc_src = next(x for x in dbg["service_source"] if x["service"] == SERVICE)
            all_snaps = (await client.get(f"{C1}/snapshots/{SERVICE}")).json()["snapshots"]
            old_valid = [s for s in all_snaps if s["source_id"] != s4 and s["status"] == "valid"]
            same_rev_old = [s for s in all_snaps
                            if s["revision"] == 1 and s["source_id"] != s4]
            ok_r10 = (
                s4 != s3
                and k1.status_code == 200 and k2.status_code == 200
                and k1.json()["nodes"] == ["fresh-1"] and k2.json()["nodes"] == ["fresh-1"]
                and k1.json()["source_id"] == s4 and k2.json()["source_id"] == s4
                and svc_src["source_id"] == s4 and svc_src["revision"] == 1
                and old_valid == [] and same_rev_old
                and all(s["status"] == "stale" for s in same_rev_old)
            )
            record("R10 真实删库重启：两实例同号 rev1 返回新节点，旧同号快照降 stale", ok_r10,
                   f"src_changed={s4 != s3} c1={k1.json().get('nodes')} "
                   f"c2={k2.json().get('nodes')} adopted={svc_src['source_id'] == s4} "
                   f"old_valid={len(old_valid)} same_rev_old={len(same_rev_old)}")

            # ---------------------------------------------------------------- R11
            # 换源后、新源尚未发布该服务：必须 404，不能拿旧源快照冒充
            await publish(client, ["fresh-2"])  # 新源 rev2，先让另一个服务用掉发布
            other = (await client.post(
                f"{SRC}/admin/publish", json={"service": "other", "nodes": ["x"]}
            )).json()
            await client.post(f"{SRC}/admin/simulate_volume_loss")
            s5 = await source_id(client)
            await publish(client, ["fresh-2b"])  # billing 在新源 rev1
            await client.get(f"{C1}/routes/{SERVICE}")  # 确认换源并缓存新源 rev1
            await client.post(f"{SRC}/admin/simulate_volume_loss")  # 再次重建
            s6 = await source_id(client)
            unpublished = await client.get(f"{C1}/routes/{SERVICE}")
            snaps6 = (await client.get(f"{C1}/snapshots/{SERVICE}")).json()
            still_valid = [s for s in snaps6["snapshots"] if s["status"] == "valid"]
            ok_r11 = (
                s6 != s5 and unpublished.status_code == 404
                and still_valid == []
                and snaps6["current_source_id"] == s6
            )
            record("R11 换源后新源尚无该服务发布：404 且旧有效快照全部 retire", ok_r11,
                   f"status={unpublished.status_code} known_source={snaps6['current_source_id'] == s6} "
                   f"still_valid={len(still_valid)} other_rev={other.get('revision')}")
    finally:
        stack.stop_all()

    # ---------------------------------------------------------------- R9: 旧库迁移
    legacy_db = DATA / "legacy_cache.db"
    for suffix in ("", "-wal", "-shm"):
        Path(str(legacy_db) + suffix).unlink(missing_ok=True)
    conn = sqlite3.connect(legacy_db)
    conn.execute(
        "CREATE TABLE snapshots (service TEXT NOT NULL, revision INTEGER NOT NULL, "
        "nodes TEXT NOT NULL, status TEXT NOT NULL, source_published_at REAL, "
        "cached_at REAL NOT NULL, PRIMARY KEY (service, revision))"
    )
    conn.execute(
        "INSERT INTO snapshots VALUES('billing', 1, '[\"legacy-node\"]', 'valid', 0, 0)"
    )
    conn.execute(
        "CREATE TABLE inflight (service TEXT NOT NULL, revision INTEGER NOT NULL, "
        "leader TEXT NOT NULL, lease_expires_at REAL NOT NULL, started_at REAL NOT NULL, "
        "PRIMARY KEY (service, revision))"
    )
    conn.execute(
        "CREATE TABLE failures (service TEXT NOT NULL, revision INTEGER NOT NULL, "
        "error TEXT NOT NULL, cooldown_until REAL NOT NULL, updated_at REAL NOT NULL, "
        "PRIMARY KEY (service, revision))"
    )
    conn.commit()
    conn.close()
    code = (
        "import os, sys; sys.path.insert(0, %r); "
        "os.environ['CACHE_DB']=%r; import app.cache as c; c.init_db(); "
        "import sqlite3; db=sqlite3.connect(%r); db.row_factory=sqlite3.Row; "
        "cols=[r['name'] for r in db.execute('PRAGMA table_info(snapshots)')]; "
        "row=db.execute('SELECT * FROM snapshots').fetchone(); "
        "tabs=[r[0] for r in db.execute(\"SELECT name FROM sqlite_master WHERE type='table'\")]; "
        "print(cols); print(dict(row)); print(sorted(tabs))"
    ) % (str(ROOT), str(legacy_db), str(legacy_db))
    out = subprocess.run([PY, "-c", code], capture_output=True, text=True, cwd=str(ROOT))
    ok_r9 = (
        out.returncode == 0 and "source_id" in out.stdout
        and "'status': 'stale'" in out.stdout and "legacy-node" in out.stdout
        and "service_source" in out.stdout
    )
    record("R9 旧版缓存库迁移：补 source_id、旧快照降级为 legacy/stale", ok_r9,
           (out.stdout or out.stderr).replace("\n", " | ")[:300])

    failed = [r for r in results if r[0] == "FAIL"]
    print("\n================ 重建/交错自测汇总 ================")
    for st, name, detail in results:
        print(f"  [{st}] {name} {detail}")
    print(f"\n通过 {len(results) - len(failed)}/{len(results)}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
