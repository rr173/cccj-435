# 多校合用小型天文台 · Python HTTP 排程后端

一套**仅依赖 Python 3.11 标准库**（`http.server` + `sqlite3`）的天文台观测排程
后端。它覆盖：拼接计划（天空网格 × 滤镜 × 最低累计有效曝光 × 每格时间窗）、
设备可用时窗与夜间换滤镜耗时、多组共享同一视场观测及其撤回语义、
字典序排程目标（先最大化完整达成的计划数，再最小化未开始曝光总时长）、
启动回执的设备互斥、补报结果与质检折算、设备停用时窗、晚到结果重新核算
缺失网格，以及 SQLite 持久化与重启续跑。

## 快速启动

```bash
# 方式一：根目录入口（推荐）
python3 server.py --host 0.0.0.0 --port 8000

# 方式二：模块方式
python3 -m observatory --port 8000

# 方式三：脚本
./run.sh                 # 读取 PORT / OBS_HOST / OBSERVATORY_DB 环境变量
```

可选参数 / 环境变量：

| 变量 / 参数 | 含义 | 默认 |
| --- | --- | --- |
| `--port` / `PORT` / `OBS_PORT` | 监听端口 | `8000` |
| `--host` / `OBS_HOST` | 监听地址 | `0.0.0.0` |
| `--db` / `OBSERVATORY_DB` / `OBS_DB` | SQLite 数据库路径 | `/workspace/observatory.db` |
| `--replan-on-start` | 启动后立即强制全量重排 | 关闭（保留旧承诺 ID，过期镜头由 `GET /api/schedule` 懒重排） |

启动后：

- `GET /health` → `{"status":"ok", ...}`
- `GET /` → 服务信息与全部端点目录
- `GET /openapi.json` → 机器可读的接口摘要
- `GET /api/state` → 一次性拿到组、计划进度、设备/日历/活动快门、共享许可、剩余排程与目标值

零第三方依赖，无需 `pip install`。自检：

```bash
python3 tests/selftest.py        # 起真实子进程 + 临时 SQLite，81 项端到端断言
python3 tests/objective_check.py # 排程求解器边界专项（分块/基数/双设备/范围许可，9 项）
```

## 时间与数值约定

- 所有时间入参接受：ISO-8601 字符串（`2026-12-04T20:00:00Z`、
  `2026-12-04T20:00:00+08:00`、`2026-12-04 20:00:00`；**无时区按 UTC**）
  或 Unix 秒数。
- 所有时间出参同时给出 ISO（`...Z`）与 `*_epoch` 秒。
- 时长单位一律为**秒**（浮点）。
- 时间窗统一表示为 `[[start, end], ...]`，也接受 `{"start":...,"end":...}`
  对象及 `start_time/end_time/begin/finish` 等别名。
- 请求字段同时兼容常见别名（`grid`/`cell_id`、`filter_id`/`band`、
  `required_sec`/`need_sec`/`min_exposure`、`windows`/`time_windows` 等），
  响应在规范 snake_case 之外附带 `id`、`start`/`end` 等短别名。

## 领域模型与关键语义

### 计划 Plan 与需求 Requirement

一个计划属于一个观测组，包含若干需求；每个需求是
`(grid_id 天空网格, filter 滤镜, need_sec 最低累计有效曝光)`，并带该格允许
观测的时间窗（需求级 `windows` > 计划级 `grid_windows[grid]` > 计划级
`windows`）。同一计划内重复的 `(grid, filter)` 会合并累加。

计划完成 = 其**每个**需求的「已质检合格累计秒数 + 已启动快门的承诺秒数」
≥ 需求时长。`GET /api/plans/{id}` 与 `GET /api/progress` 明确返回
`missing_grids`（尚缺网格）与 `missing[]`（含每格每滤镜还差多少秒）。

### 设备 Device

- `filters`：该设备支持的滤镜列表（空列表表示不限）。
- `filter_change_sec`：夜间换滤镜不可曝光的耗时；排程时若新镜头滤镜与
  设备当前挂载滤镜（取最近已启动/已完成镜头的实际滤镜，否则
  `initial_filter`）不同，会在曝光前预留 `setup_sec` 的换镜区间，
  换镜区间同样不得落在停用/占用/可用窗之外。
- `availability_windows`：可用时窗；**未登记任何可用窗时视为未来任意时刻
  可用**（停用窗仍生效）。
- `downtime_windows` 或后续 `POST .../downtime`：停用时窗，立即触发重排，
  把与之冲突的**未开始**承诺移走；已启动/已完成记录不动。

### 共享许可 Share Grant

一条许可表示两个组之间的**双边**共享约定，可带 `grid_id`/`filter`/
`requirement_ids` 范围。排程时，同一 `(grid, filter)` 且两组间存在有效许可
（或本就属于同组）的需求可以被同一张快门同时承诺：

- 共享镜头的一条曝光时长同时计入每个被归属需求的合格时长；
- 无有效许可时，一张快门只能承诺给一个计划需求；
- 撤回（`POST /api/share-grants/{id}/withdraw` 或 `DELETE`）后立即重排：
  所有**尚未启动**的共享承诺被取消并改排为各组独占镜头（旧承诺 ID 再启动
  返回 `409 commitment_superseded`）；
- **已启动**的快门在启动瞬间冻结归属快照 `attribution_at_start`，撤回不影响
  其事后贡献，仍按启动时承诺归属并照常质检。

### 快门 Shot（承诺 + 曝光记录一体）

生命周期：`planned`（排程承诺）→ `started`（收到启动回执）→
`completed`（收到补报结果）；被重排替换的旧承诺为 `cancelled`。

- `POST /api/shots/{id}/start` 以 `BEGIN IMMEDIATE` 事务做设备互斥：
  同一设备只要存在 `started` 未结镜头，其他启动一律 `409 device_busy`
  （并发竞争也只有一个成功）；同一镜头重复回执幂等返回。
- `POST /api/shots/{id}/result` 接收实际网格/滤镜/起止与实测质量：
  - 合格时长 `qualified_sec` 优先级：显式 `qualified_sec/valid_sec/...`
    > 数值质量分（`0..1` 比例或 `0..100` 百分制）×实际时长
    > `qc_passed`/`quality` 判定（`good/pass/合格` 全计，
      `fail/bad/不合格` 计 0）> 无质检信息时按实际时长全计；
  - 只拍到部分时长时，实际时长取实际起止（或 `duration_sec`），贡献只算
    合格部分；质检不通过贡献为 0，但镜头仍以实际区间占用设备历史；
  - 贡献按**实际 `(grid, filter)`** 路由到启动承诺所归属计划的对应需求
    （实际网格/滤镜与承诺不一致时，也会落到同计划下实际键的需求，因此晚到
    结果能重新说明尚缺哪格）；
  - 每次结果都幂等重建该镜头的贡献行并触发重排，未开始部分按最新缺口重排，
    `started/completed` 锚点与历史永不移动。

### 排程目标（字典序）

每次 `POST /api/schedule`（以及任何改变规划输入的写操作后自动）执行：

1. 在所有可行排法中，使**完整达成要求的计划数最多**（已由实测/在飞镜头
   覆盖的计划计入基线；资源/时间窗不足时优先保尽可能多的计划）；
2.  Among 第一目标最优的排法，使所有**未开始承诺的曝光总时长**
   `objective.total_unstarted_exposure_sec` 最小——这自然奖励共享合并与
   按缺口精确定长（不超额拍摄）；
3. 同值任意选取，实现采用确定性 tie-break（计划 ID / 镜头起点），
   返回的承诺即可直接采用。

求解器是带边界候选与回溯的连续时间装箱器：为每个目标计划子集尝试
「共享归属束（许可团）+ 设备/时段/换镜 setup」的可行摆放，外部枚举子集
取最大可完成基数与最小成本；小规模实例精确，规模受限时有节点/时间预算与
贪心兜底。

### 持久化与重启

SQLite（WAL）保存在 `--db` 指定文件，全部实体、贡献、审计事件落盘。
重启后服务从库中加载台站状态：`started` 镜头仍是设备占用锚点（互斥继续
生效），`completed` 贡献仍在；未开始承诺默认保留原 ID 可继续启动，
过期/受新停用时窗影响的承诺在下次 `GET /api/schedule` 或写操作时懒重排。

## HTTP API 一览

所有请求/响应均为 JSON；错误形态：

```json
{"error": {"code": "device_busy", "message": "...", "status": 409}}
```

常用状态码：`200/201` 成功；`400` 校验失败；`404` 资源不存在；
`409` 设备争用 / 承诺已被重排取代；`413` 报文过大；`500` 内部错误。

### 组与计划

```bash
# 注册组（也可在提交计划时自动建组）
curl -s -X POST localhost:8000/api/groups -H 'Content-Type: application/json' \
  -d '{"group_id":"school-a","name":"A校观测组"}'

# 提交拼接计划：两个网格、同一滤镜 R、各需 600s 合格曝光，
# 每格时间窗相同（也可在需求内单独给 windows）
curl -s -X POST localhost:8000/api/plans -H 'Content-Type: application/json' -d '{
  "plan_id":"mosaic-1",
  "group_id":"school-a",
  "title":"猎户座拼接",
  "requirements":[
    {"req_id":"r-g1","grid_id":"G1","filter":"R","min_exposure_sec":600,
     "windows":[["2026-12-04T20:00:00Z","2026-12-04T23:00:00Z"]]},
    {"grid_id":"G2","filter":"R","min_exposure_sec":600,
     "windows":[["2026-12-04T20:00:00Z","2026-12-04T23:00:00Z"]]}
  ]
}'
```

响应（节选）包含 `plan_id`、`complete`、`requirements[]`（每项含
`qualified_sec / in_flight_sec / remaining_sec / complete / windows`）、
`missing_grids` 与本次自动生成的 `schedule[]` 承诺。

- `GET /api/plans`、`GET /api/plans/{id}`、`GET /api/plans/{id}/progress`
- `POST /api/plans/{id}/requirements` 追加需求
- `GET /api/progress`、`GET /api/plans/progress`

### 设备与时窗

```bash
curl -s -X POST localhost:8000/api/devices -H 'Content-Type: application/json' -d '{
  "device_id":"telescope-1",
  "name":"1m 望远镜",
  "filters":["R","V","B"],
  "filter_change_sec":90,
  "initial_filter":"R",
  "availability_windows":[
    ["2026-12-04T18:00:00Z","2026-12-05T06:00:00Z"]
  ]
}'

# 事后补报停用时窗（会触发重排）
curl -s -X POST localhost:8000/api/devices/telescope-1/downtime \
  -H 'Content-Type: application/json' \
  -d '{"start":"2026-12-04T22:00:00Z","end":"2026-12-04T22:30:00Z","note":"制冷故障"}'

# 追加可用窗 / 通用区间接口
POST /api/devices/{id}/windows   {"windows":[[s,e]]}
POST /api/device-intervals        {"device_id":"...","kind":"available|downtime", ...}
POST /api/downtime               {"device_id":"...","start":...,"end":...}
GET  /api/devices                # 含 intervals、active_shot、planned_shots
GET  /api/devices/{id}
```

### 共享许可

```bash
# 两个组预先授予同一 (网格, 滤镜) 视场的共享观测
curl -s -X POST localhost:8000/api/share-grants -H 'Content-Type: application/json' -d '{
  "group_a":"school-a","group_b":"school-b",
  "grid_id":"G1","filter":"R"
}'
# 可选范围："requirement_ids":["r-g1-a","r-g1-b"]

# 撤回（两种方式等价）
POST /api/share-grants/{grant_id}/withdraw
DELETE /api/share-grants/{grant_id}
POST /api/share-grants/withdraw  {"grant_id":"..."}  或 {"group_a":"...","group_b":"..."}
GET  /api/share-grants
```

### 排程

```bash
POST /api/schedule          # 强制以当前状态重新优化，返回完整剩余排程 + 目标值
GET  /api/schedule         # 当前可直接采用的承诺（自动处理过期）
GET  /api/schedule/remaining
GET  /api/state            # 全站快照
```

承诺对象示例：

```json
{
  "shot_id": "sh_9f3a...", "id": "sh_9f3a...", "commitment_id": "sh_9f3a...",
  "device_id": "telescope-1", "grid_id": "G1", "filter": "R",
  "planned_start": 1764878400.0, "planned_end": 1764879000.0,
  "start": "2026-12-04T20:00:00Z", "end": "2026-12-04T20:10:00Z",
  "duration_sec": 600.0,
  "setup_start": 1764878310.0, "setup_sec": 90.0,
  "change_start": "2026-12-04T19:58:30Z",
  "status": "planned",
  "attribution": [
    {"plan_id":"mosaic-1","group_id":"school-a","req_id":"r-...","grid_id":"G1","filter":"R","sec":600},
    {"plan_id":"mosaic-2","group_id":"school-b","req_id":"r-...","grid_id":"G1","filter":"R","sec":600}
  ],
  "shared": true, "attributed_plan_ids": ["mosaic-1","mosaic-2"]
}
```

### 启动回执与结果补报

```bash
# 启动（争用同一设备时只有一个成功）
curl -s -X POST localhost:8000/api/shots/sh_9f3a.../start \
  -H 'Content-Type: application/json' -d '{"actual_start":"2026-12-04T20:00:00Z"}'

# 补报结果（部分时长 + 质检分 0.4 -> 只计 240s）
curl -s -X POST localhost:8000/api/shots/sh_9f3a.../result \
  -H 'Content-Type: application/json' -d '{
    "actual_start":"2026-12-04T20:00:00Z",
    "actual_end":"2026-12-04T20:10:00Z",
    "actual_grid":"G1","actual_filter":"R",
    "quality_score":0.4
  }'

# 质检不通过：{"quality":"fail","duration_sec":600} -> qualified_sec=0
# 显式合格时长：{"qualified_sec":320,"duration_sec":600,"qc_passed":true}
```

等价入口：`POST /api/start-receipts`（body 带 `shot_id`，或按
`device_id`+网格/滤镜匹配活动/计划镜头，甚至可为无承诺的临时启动建记录）、
`POST /api/results`、`POST /api/qc`、`POST /api/shots/{id}/qc`、
`POST /api/devices/{id}/start`。
`GET /api/shots`（可按 `status/device_id/plan_id` 过滤）、
`GET /api/shots/{id}`、`GET /api/events`（审计流）。

### 典型端到端流程

1. `POST /api/devices` 登记设备、滤镜、换镜耗时与可用窗；
2. 各组 `POST /api/plans` 提交拼接计划（或先 `POST /api/groups`）；
3. 需要共享的组 `POST /api/share-grants` 预授许可；
4. `GET /api/schedule` 取可直接执行的承诺（或 `POST /api/schedule` 重算）；
5. 台站按承诺执行，每个快门 `POST /api/shots/{id}/start`；
6. 曝光结束 `POST /api/shots/{id}/result` 补报实际记录与质检；
7. 任意时刻 `GET /api/plans/{id}` / `GET /api/progress` 查看进度与尚缺网格；
   设备故障 `POST /api/devices/{id}/downtime` 后取新排程；
8. 进程重启后数据与活动状态仍在，继续步骤 4–7。

## 目录结构

```
/workspace
├── server.py              # 根入口（python3 server.py）
├── main.py                # 兼容 python main.py
├── app.py                 # WSGI application（observatory.wsgi:application）
├── run.sh                 # 环境变量驱动的启动脚本
├── Makefile               # run / test / compile / clean
├── requirements.txt        # 仅标准库，无第三方依赖
├── README.md
├── observatory/
│   ├── __init__.py
│   ├── __main__.py        # python -m observatory
│   ├── server.py          # ThreadingHTTPServer 启动与参数
│   ├── api.py             # 路由、JSON 适配、别名、OpenAPI、HTTP Handler
│   ├── wsgi.py            # WSGI 适配器
│   ├── engine.py          # 业务服务 + 字典序排程求解器 + 事务操作
│   ├── model.py           # 输入归一化/别名/质检折算/输出序列化
│   ├── storage.py         # SQLite schema、Store、事务
│   └── timeutil.py        # 时间解析与区间集合运算
└── tests/
    ├── selftest.py          # 81 项端到端规则断言（自起服务+临时库+重启）
    └── objective_check.py   # 排程优化器边界专项
```

## 实现说明

- 单进程多线程 HTTP + 单 SQLite 连接（`check_same_thread=False`），
  所有写路径经进程内 RLock 串行化；启动互斥额外使用 `BEGIN IMMEDIATE`
  与 `busy_timeout`，跨线程/跨进程都不会重复接受同一设备的启动。
- 排程器把「换镜耗时」建模为曝光前的设备占用区间，把可用窗/停用窗/
  已启动与已完成镜头统一为设备日历；时间区间运算全部为精确的区间交/差/并。
- 进度不维护易漂移的累计计数器，而是由 `contributions` 明细按需求聚合，
  结果补报幂等重建，天然支持晚到/更正与重启。
