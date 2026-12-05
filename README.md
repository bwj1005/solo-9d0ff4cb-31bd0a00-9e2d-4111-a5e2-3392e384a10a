# 异常归组 API（FastAPI + SQLite）

多个容器副本先后报错时，值班员用它判断它们是不是崩在同一处。服务分批
接收带**启动编号（run_id）**和**行号（line_no）**的 stderr，只处理从
`Traceback (most recent call last):` 标题到单行异常名+消息的普通堆栈；
日志允许乱序、跨批补交，按异常类型和最后一帧的文件/行号归组。

## 实现的功能

| 需求 | 实现方式 |
| --- | --- |
| 分批接收 stderr | `POST /logs/batches`，同批可含多个启动编号的多行 |
| 只处理普通堆栈 | 正则限定头行 / `File "...", line N, in ...` 帧行 / 列 0 异常末行；其余内容不参与归组 |
| 乱序补交 | 行按 `(run_id, line_no)` 存储，解析只看当前已收到的行号集合，与到达顺序无关 |
| 同次启动 + 行号连续 | 完整堆栈要求头行到末行之间每个整数行号都已收到；缺行列 `pending_items` 待补，缺行补齐后自动成组 |
| 稀疏行号大缺口 | 缺号先归并成**连续区间**，区间数只随已收行数增长、与行号跨度无关；缺行 ≤ 128 照常返回逐行 `missing_lines`，> 128 快照只给 `missing_count` 与续查入口，快照/续查都不逐行展开（见[稀疏日志与缺行续查](#稀疏日志与缺行续查大缺口)） |
| 续查与旧入口过期 | `GET /pending/{run_id}/{start_line}/missing-ranges` 按行号游标分页列出缺行区间起止；补交后待补消失或缺行有变时，旧入口返回 `409` + `refresh_required` 提示重查 `/snapshot`，无需任何人先重查快照；其他启动的写入不影响目标续查 |
| 归组键 | `异常类型 + 最后一帧文件 + 最后一帧行号`，存于 `groups` 维度表 |
| 同次启动同一起始行只记一次 | `stacks` 表主键 `(run_id, start_line)`，重算时 upsert 语义（先删后插） |
| 按启动编号+行号更正原文 | `PUT /runs/{run_id}/lines/{line_no}`，覆盖原文并标记 `corrected=1` |
| 更正导致不完整/换组 | 只重算受影响启动，重建其堆栈与待补；旧组计数随堆栈删除自动回落，空组被清理 |
| 接收期间照常查询、同一时点 | 每次快照在单个 `BEGIN IMMEDIATE` 事务内完成"重算 dirty → 读计数/堆栈/待补 → 提交"，WAL 模式下读写不互斥 |
| 不重算未变动记录 | 写入仅置 `runs.dirty=1`；查询只重算 dirty 启动，响应中 `recalculated_runs` 列出本次实际重算的启动编号，无变动时为空列表 |
| Docker Compose + /docs | `docker compose up` 后访问 `http://localhost:8000/docs` |

### 待补项的三种 reason

* `awaiting_terminal`：只有头和帧，异常末行还没到
* `missing_lines`：头到末行之间有缺号，`missing_lines` 给出具体缺号
* `malformed_frames`：行号连续但结构不合法（例如帧行被更正成普通日志）

### 缺行的两种返回形态（阈值 128）

每个待补项都带 `missing_count`（缺行总数）与 `missing_interval_count`
（连续缺号区间数）：

* **`missing_count <= 128`**：`missing_lines` 照常是逐行整数数组，
  `missing_continuation` 为 `null`——与旧版响应完全一致。
* **`missing_count > 128`**：`missing_lines` 为 `null`（不再物化百万级
  整数），并给出 `missing_continuation` 续查入口；缺行以紧凑区间
  `[start_line, end_line]` 表示，区间归并只遍历已收到的行号，
  因此"只收几行、行号隔上百万"也不会撑爆内存。

快照元信息里的 `missing_lines_threshold` 固定为 `128`，便于客户端判断。

### 边界约定

* 列 0 的普通日志行（`INFO ...`、全大写 `ERROR ...` 等）视为堆栈外噪声，
  不会终止候选——异常末行跨批补交后仍能闭合同一候选；异常名要求至少含
  一个小写字母，避免日志级别被误判成异常。
* 同一 `(run_id, line_no)` 重复提交相同内容返回 `unchanged`；提交不同
  内容返回 `conflicts` 且不写入，必须走更正接口。
* 更正接口只替换内容、不删除行；不存在的行返回 404。

## 目录结构

```
app/
  main.py        FastAPI 路由与 lifespan（含缺行续查端点）
  schemas.py     Pydantic 模型（快照/续查分页/区间）
  database.py    SQLite 连接、建表、摄入、更正、增量重算、快照查询、缺行区间续查
  parser.py      普通堆栈解析（完整堆栈 / 待补 / 连续缺号区间归并）
tests/           pytest 端到端测试（25 个用例，含并发一致性与稀疏续查）
scripts/demo.py          手工演示脚本（含稀疏大缺口→续查→补交→旧入口过期全流程）
scripts/verify_sparse.py 对运行中服务的稀疏日志/补交续查自测（带实测体积与耗时）
Dockerfile
docker-compose.yml
requirements.txt / requirements-dev.txt
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开交互文档
open http://localhost:8000/docs      # Linux: xdg-open http://localhost:8000/docs
```

SQLite 数据文件在命名卷 `grouper-data` 内（容器路径 `/data/grouper.db`）。

## 不用 Docker 的本地运行方式

```bash
python3 -m venv .venv
.venv/bin/python get-pip.py          # 仅当系统 Python 缺 pip/ensurepip 时
.venv/bin/pip install -r requirements-dev.txt
GROUPER_DB=./data/grouper.db .venv/bin/uvicorn app.main:app --port 8000
.venv/bin/pytest tests/ -v
.venv/bin/python scripts/demo.py http://127.0.0.1:8000
```

## API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/logs/batches` | 批量提交日志行 |
| PUT | `/runs/{run_id}/lines/{line_no}` | 更正某行原文 |
| GET | `/snapshot` | 同事务快照；可选 `?run_id=` 过滤；大缺口待补项带 `missing_count` 与续查入口 |
| GET | `/pending/{run_id}/{start_line}/missing-ranges` | 缺行续查：`?after_line=<行号游标>&limit=<区间数>` 分页返回缺行区间起止；入口过期返回 409 |
| GET | `/runs/{run_id}/lines` | 查看某启动当前原文（含更正标记） |
| GET | `/health` | 健康检查 |
| GET | `/docs` | Swagger UI |

### 最小调用示例

```bash
curl -X POST localhost:8000/logs/batches -H 'Content-Type: application/json' -d '{
  "batch_id": "b1",
  "lines": [
    {"run_id": "replica-A", "line_no": 1, "content": "Traceback (most recent call last):"},
    {"run_id": "replica-A", "line_no": 2, "content": "  File \"/app/w.py\", line 88, in handle_job"},
    {"run_id": "replica-A", "line_no": 3, "content": "    parse(payload)"},
    {"run_id": "replica-A", "line_no": 4, "content": "ValueError: invalid payload"}
  ]
}'
curl 'localhost:8000/snapshot'
```

## 稀疏日志与缺行续查（大缺口）

容器分批交回 stderr 时，可能只收到几行、但行号相隔很远（头在 L1、
异常末行在 L2_000_000）。旧实现把上百万缺号逐个物化成列表再 JSON
序列化，单次 `/snapshot` 就会产生十几 MiB 响应、上百 MiB 峰值内存。
修复后缺行先归并为连续区间，**快照与续查都不逐行展开大缺口**。

### 1. 快照里的大缺口待补项

当 `missing_count > 128` 时，`pending[]` 元素形如：

```json
{
  "run_id": "replica-sparse",
  "start_line": 1,
  "through_line": 400,
  "missing_lines": null,
  "missing_count": 397,
  "missing_interval_count": 1,
  "missing_continuation": {
    "path": "/pending/replica-sparse/1/missing-ranges",
    "url": "/pending/replica-sparse/1/missing-ranges?after_line=0&limit=100",
    "method": "GET",
    "cursor_param": "after_line",
    "limit_param": "limit",
    "default_limit": 100,
    "max_limit": 500
  },
  "awaiting_terminal": false,
  "reason": "missing_lines",
  "frames": [ ... ]
}
```

值班员按 `missing_continuation.url`（或 `path` + 自己的分页参数）续查。

### 2. 续查按行号游标分页列出区间起止

```bash
curl 'localhost:8000/pending/replica-sparse/1/missing-ranges?after_line=0&limit=100'
```

```json
{
  "run_id": "replica-sparse",
  "start_line": 1,
  "missing_count": 397,
  "missing_interval_count": 1,
  "page": {
    "after_line": 0, "limit": 100, "returned_intervals": 1,
    "has_more": false, "next_after_line": null
  },
  "ranges": [
    {"start_line": 3, "end_line": 399, "missing_line_count": 397}
  ],
  "snapshot_path": "/snapshot?run_id=replica-sparse"
}
```

* 每个 `ranges[]` 是一段**连续缺号**的起止行（含两端），采集端可直接
  按 `[start_line, end_line]` 区间回传 stderr，再走 `POST /logs/batches`
  补交其中各行。
* 区间较多时用游标翻页：带上一页的 `page.next_after_line` 作为
  `after_line`；`limit` 是**区间数**（1–500，默认 100），不是缺行数。
* 续查接口只在一个只读一致性事务里读取目标启动的原文与快照待补行，
  不重算、不写库；其他启动的写入既不参与时效指纹，也不会改变本页。

### 3. 补交后旧入口过期 -> 提示重查快照

补交成功只把对应 `runs.dirty` 置 1，`pending_items` 要等下次
`/snapshot` 重算才更新。为了让值班员手里的**旧入口**立刻可用，续查
接口会用当前原文重新解析目标候选，并与快照留下的缺行结构做指纹比对：

* 待补项已消失（缺行补齐、堆栈成组）→ `HTTP 409`，`code=pending_gone`
* 缺行仍在但区间/总数有变（部分补交、更正等）→ `HTTP 409`，
  `code=missing_changed`，响应 `current` 直接带新的紧凑摘要

```json
{
  "refresh_required": true,
  "stale": true,
  "code": "pending_gone",
  "reason": "pending_gone",
  "run_id": "replica-sparse",
  "start_line": 1,
  "snapshot_path": "/snapshot?run_id=replica-sparse",
  "message": "启动 replica-sparse 起始行 1 的待补项已消失（补交后可能已补齐并成组）。请重新 GET /snapshot 获取最新状态与新的续查入口。",
  "current": null
}
```

客户端/值班员据此重新 `GET /snapshot` 拿新的总数与入口；重查后同一
路径会返回最新分页。若有人已经重查过快照，指纹与存储视图一致，入口
直接返回最新区间，不会误报过期。

### 4. 一键演示与自测

```bash
docker compose up --build          # 或本地：GROUPER_DB=./data/grouper.db \
                                   #   .venv/bin/uvicorn app.main:app --port 8000
# 浏览器打开 http://localhost:8000/docs，在 GET /pending/.../missing-ranges
# 上 Try it out；命令行全流程演示：
.venv/bin/python scripts/demo.py http://127.0.0.1:8000
# 对运行中的服务做稀疏日志 + 补交续查自测（含实测体积/耗时与断言）：
.venv/bin/python scripts/verify_sparse.py http://127.0.0.1:8000
.venv/bin/pytest tests/ -q         # 25 个用例
```

## 并发与一致性

* 所有写事务与快照事务都用 `BEGIN IMMEDIATE` 串行化，配合
  `busy_timeout=30s`，并发写入不会产生 SQLITE_BUSY 失败（会排队）。
* WAL 模式下读不阻塞写；一次快照的计数、组内堆栈、待补项必然同点。
* `tests/test_api.py::test_concurrent_writes_and_reads_are_consistent`
  以 12 个写线程 + 8 个读线程（每线程连查 5 次）压测，断言每个快照内部
  计数自洽、完整堆栈与待补互斥、同线程内快照版本单调不减。
* `tests/test_missing_ranges.py::test_other_runs_writes_do_not_affect_continuation`
  以 6 个并发写线程（其他启动）+ 4 个续查读线程压测，断言目标入口
  始终 200 且区间不变。

## 本次修复与实测记录（稀疏行号大缺口）

**问题**：`parser.py` 对每个候选执行
`[no for no in range(start+1, terminal_line) if no not in present]`，
把缺口内每个整数行号物化成 Python int 列表，再经 `json.dumps` 落库、
`json.loads` 读回、Pydantic 校验、响应序列化多次放大；容器只交回几行
但行号相隔百万时，`/snapshot` 的响应体积与峰值内存随缺口跨度线性增长。

**修复要点**：

1. `app/parser.py`：新增 `missing_intervals()` / `summarize_missing()`，
   沿已收行号把缺号归并为最大连续区间（O(已收行数)，不遍历缺口）；
   缺行 ≤ 128 才展开逐行 `missing_lines`，否则输出 `missing_count`
   与紧凑 `missing_ranges`（`missing_lines=None`）；新增
   `pending_fingerprint()` 供入口时效比对。
2. `app/database.py`：`pending_items` 增加 `missing_count`、
   `missing_ranges` 两列（`init_db` 对旧库自动 `ALTER TABLE` 并把全部
   启动置 dirty，首次快照紧凑重建）；快照按阈值输出新旧两种形态与
   `missing_continuation` 入口；新增 `query_missing_ranges()`
   （只读一致性事务 + 当前原文重算 + 指纹比对 + 行号游标分页）与
   `PendingEntryStale`（409 结构化提示）。
3. `app/schemas.py` / `app/main.py`：新增 `GET
   /pending/{run_id}/{start_line}/missing-ranges`
   （`after_line>=0`、`limit∈[1,500]`，非法参数 422；未知启动 404；
   入口过期 409），并补齐 `/docs` 中的模型与响应说明。
4. `scripts/demo.py` 增加场景 9/10；新增 `scripts/verify_sparse.py`；
   新增 `tests/test_missing_ranges.py`（11 个用例）。

**实测（本机 Python 3.11 + 同版本依赖，TestClient/uvicorn 单进程）**：

| 场景（只收 3 行） | 修复前 | 修复后 |
| --- | --- | --- |
| 跨度 2,000,000，`GET /snapshot` | 3.17 s，响应 14.2 MiB，进程峰值 RSS +172 MiB，`missing_lines` 1,999,997 项 | 7.5 ms，响应 722 B（独立复现脚本）/ 2.8 KiB（含全量演示数据的服务），RSS 无明显增长，`missing_count=1,999,997`、1 个区间 |
| 跨度 1,000,000,000 | 不可行（需数十亿 int） | 8.6 ms，响应 727 B，区间 `[3, 999999999]` |
| 续查首页（200 万跨度） | — | 3.9–5.3 ms，响应 733–781 B |
| 250 个离散缺号区间、`limit=50` | — | 5 页游标翻完，收集 250 个区间，每页 ≤50 区间 |
| 397 缺行全额补交后旧入口 | — | 立即 `409 pending_gone`（无需先查快照）；重查 `/snapshot` 后待补 0、堆栈成组 |
| 397 缺行部分补交 `[3,100]` | — | 旧入口 `409 missing_changed`，`current` 给 `299` 与 `[101,399]`；重查后同路径返回新分页 |
| 旧版数据库（20 万缺号巨型行）升级 | — | 自动补列、置 dirty、首次快照重建为 1 个紧凑区间 |

**测试**：`.venv/bin/pytest tests/ -q` → `25 passed`（原 14 个用例
全部不改通过 + 新增 11 个）；`scripts/demo.py` 与
`scripts/verify_sparse.py` 对本地 `uvicorn app.main:app`（与
Dockerfile CMD 相同）跑通，verify 脚本 16 项断言全部 PASS，服务日志
无 500/Traceback。

**余项 / 环境说明**：

* 本交付沙箱内没有 Docker CLI 与 Docker socket（也无 sudo/容器运行时），
  因此未能在此实际执行 `docker compose up --build`；已用与容器相同的
  启动命令（`uvicorn app.main:app --host 0.0.0.0 --port 8000`，
  依赖版本与 `requirements.txt` 一致）完成等效验证，`docker-compose.yml`
  与 `Dockerfile` 未改动、YAML 校验通过。在有 Docker 的环境执行
  `docker compose up --build` 后访问 `http://localhost:8000/docs` 即可
  按上文第 4 节演示。
* 续查分页的粒度是"缺行区间数"（上限 500/页）；若未来单个待补项的
  区间数本身极大（已收行成千上万且高度交错），可再按行号窗口切分，
  当前数据模型与游标已预留 `after_line` 语义。
* 采集端实际补传内容属于采集侧职责；本服务只保证把区间起止行准确、
  紧凑地交给值班员，并在补传后通过旧入口时效提示驱动重查。
