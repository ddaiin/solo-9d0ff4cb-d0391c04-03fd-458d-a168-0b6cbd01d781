# 路由查询服务：双缓存实例 + 本地配置源（FastAPI + SQLite）

值班工程师更新服务发现节点列表后，入口实例不能继续把已下线节点从缓存里吐出来。
本项目用 FastAPI + SQLite 实现带**修订一致性、源身份识别、跨实例并发合并、租约接管**的路由查询层。
配置源数据卷丢失后空库重建时，修订会从 1 重新开始；本章"重建语义"说明缓存如何避免拿旧快照冒充新源。

## 架构

```
                         ┌─────────────────────────────┐
  publish / fault  ───►  │ config-source (FastAPI)     │  SQLite: releases / current_rev
  /docs 可操作           │ :8080  修订按服务单调递增     │  故障注入: ok/delay/error/hang
                         └──────────────┬──────────────┘
                                        │ HTTP（current 轻量查询始终可靠；全量拉取可被故障注入）
                     ┌──────────────────┴──────────────────┐
                     ▼                                      ▼
          ┌────────────────────┐                ┌────────────────────┐
          │ cache1  :8081      │                │ cache2  :8082      │
          │ app/cache.py       │   共享 SQLite   │ app/cache.py       │
          └─────────┬──────────┘  (WAL, 卷挂载)  └─────────┬──────────┘
                    └──────────────► cache.db ◄────────────┘
        表: snapshots(valid/stale, 按 source_id 隔离) / inflight(租约) /
            failures(冷却) / service_source(最后一次确认的源身份)
```

- **配置源** (`app/source.py`)：`POST /admin/publish` 每发一次，该服务 `revision + 1`；
  `GET /services/{s}/current` 返回当前修订与**源身份 `source_id`**（轻量、不受故障注入影响）；
  `GET /services/{s}/revisions/{r}` 返回指定修订全量节点（慢/错/挂起只作用在这里）。
  `source_id` 在首次建库时生成并持久化在 `meta` 表；数据卷丢失后空库重建会得到新身份。
- **缓存实例** (`app/cache.py`)：两个实例共享一个 SQLite 文件，无独立缓存进程，
  协调状态全部落在共享库的四张表里（快照/租约/失败/服务-源身份）。
  快照与租约的主键都带 `source_id`，因此**新源的同号修订与旧源快照互不命中**。

## 源数据卷丢失后的重建语义

值班工程师误删配置源数据卷、用空库重建后，修订会从 1 重新开始，而两台缓存实例
仍保留原数据卷（旧快照）。处理规则：

1. 缓存每次查询从 `/current` 同时取得 `(revision, source_id)`；`source_id` 变化即
   判定"已确认换源"，把旧源在该服务下的 `valid` 快照降为 `stale`（保留排障）。
2. 只按 `(service, revision, source_id)` 命中/写入：新源 rev1 不会被旧源 rev1 误命中。
3. 慢回源返回后除了核对修订，还核对源身份；重建前发出的回源即使在新源发布后才完成，
   也只能落为旧源 `stale` 快照，请求返回 409，绝不覆盖新源结果。
4. 租约与失败冷却同样按 `(service, revision, source_id)` 隔离：旧源的在途回源不会
   阻塞新源的并发未命中合并。
5. 源暂不可用时沿用降级：只返回"最后一次确认的源身份"下的有效快照并标记
   `degraded=true`；已确认换源后，旧源快照不会再被当成新源现役路由。
6. 旧版本缓存库（无 `source_id` 列）启动时自动迁移：旧快照标为 `legacy/stale`、
   旧租约清除，仍可通过 `/snapshots` 排障。


## 关键保证与实现方式

1. **新修订提交后的查询拿不到旧路由**
   每次查询先问配置源当前修订，只返回/写入该修订的快照；旧修订快照即使存在也不会被命中。

2. **同一修订的并发未命中合并（跨实例 singleflight）**
   `inflight` 表以 `(service, revision, source_id)` 为主键，`BEGIN IMMEDIATE` 事务抢租约，
   只有一个实例成为 leader 发起回源；其余实例轮询共享库，直接复用 leader 写入的快照
   （响应里 `coalesced=true`）。配置源 `/admin/metrics` 可核对实际回源次数。

3. **leader 超时/退出后其他实例接手**
   leader 每 0.7s 续租（TTL 2s）。回源有 6s 硬时限：超时即停心跳、释放租约并记录失败；
   进程被 kill 时租约自然过期。follower 发现租约过期即接管。
   等待中的 follower 在租约仍有效时不会被失败记录提前打回 503；
   若等待期间发现已换源/已发布新修订，立即 409 让客户端重试新目标。

4. **慢回源跨过修订更新/换源，不把旧响应写成有效缓存**
   回源返回后再次核对 `(当前修订, 当前源身份)`：若已推进或已换源，旧响应只按旧源
   标记为 `status=stale`，本次请求返回 409 提示重试；后续查询走新源新修订。stale 快照保留供排障。

5. **回源失败明确不可用，旧快照可排障**
   回源失败统一 `503`，body 含 `reason` 与 `last_good`（最近一次有效快照）；
   失败有 3s 冷却（共享，两个实例都快速失败，避免雪崩），冷却过后自动重试。
   `GET /snapshots/{service}` 与 `/snapshots/{service}/revisions/{r}` 在源故障期间仍可读。
   源整体宕机时，已有"当前源身份"有效快照的服务降级返回（`degraded=true`），无快照才 503。

## 运行

### Docker Compose（目标部署方式）

```bash
docker compose up --build
# source  http://localhost:8080/docs
# cache1  http://localhost:8081/docs
# cache2  http://localhost:8082/docs
```
两个 cache 容器挂载同一个命名卷 `cache-shared`，SQLite 以 WAL 模式并发访问。

### 本地多进程（无 Docker 环境的等价方式）

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt   # 若环境无 pip，先 bootstrap（见下）
bash scripts/run_local.sh
```

> 极简环境（无 ensurepip/pip）可先 `curl -sS https://bootstrap.pypa.io/get-pip.py -o /tmp/get-pip.py && .venv/bin/python /tmp/get-pip.py`。

## /docs 可操作的完整流程

1. source `/docs` → `POST /admin/publish` 发布 `payments` 的节点（重复发布观察 revision 递增）
2. cache `/docs` → `GET /routes/payments` 查询，观察 `revision / source_id / nodes / from_cache / served_by`
3. source → `POST /admin/fault` 设 `{"mode":"delay","delay":2}` 模拟慢响应；
   `error` 模拟 5xx；`hang` 模拟挂起；`ok` 恢复
4. **模拟数据卷丢失**：source → `POST /admin/simulate_volume_loss` 清空发布并轮换
   `source_id`（等价于 `docker volume rm` + 重启，但不会打断在途请求，可复现交错场景）；
   再发布同号修订，cache 查询必须返回新节点，`/snapshots` 中旧源快照为 `stale` 且
   `current_source=false`，可用 `?source_id=` 精确回看旧快照排障
5. cache → `GET /debug/state` 看 service_source、inflight 租约、failures 冷却、snapshots 状态
6. cache → `GET /snapshots/payments` 看全部历史快照（含 stale 与旧源）

## 自测

```bash
.venv/bin/python -I tests/test_integration.py   # 13 项：修订一致性/并发合并/接管/跨修订/故障
.venv/bin/python -I tests/test_edge.py          # 边界：源宕机降级、404、发布交错单调性
.venv/bin/python -I tests/test_rebuild.py       # 13 项：空库重建/同号修订/慢回源跨换源/旧库迁移
```

## 环境变量（cache）

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `CACHE_DB` | `/data/cache.db` | 共享 SQLite 路径 |
| `SOURCE_BASE` | `http://source:8080` | 配置源地址 |
| `INSTANCE_ID` | 自动生成 | 实例标识（租约 leader 字段） |
| `FETCH_TIMEOUT` | `6` | 回源硬超时秒数 |
| `LEASE_TTL` | `2` | 租约有效期秒数 |
| `HEARTBEAT_INTERVAL` | `0.7` | 续租间隔秒数 |
| `FAILURE_COOLDOWN` | `3` | 失败冷却秒数 |
