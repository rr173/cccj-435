# 多校合用小型天文台 · Python HTTP 排程后端

一套**仅依赖 Python 3.11 标准库**（`http.server` + `sqlite3`）的天文台观测排程
后端。它覆盖：拼接计划（天空网格 × 滤镜 × 最低累计有效曝光 × 每格时间窗）、
设备可用时窗与夜间换滤镜耗时、多组共享同一视场观测及其撤回语义、
字典序排程目标（先最大化完整达成的计划数，再最小化未开始曝光总时长）、
启动回执的设备互斥、补报结果与质检折算、设备停用时窗、晚到结果重新核算
缺失网格，以及 SQLite 持久化与重启续跑。

v1.1 新增**原片归档 / 取回 / 撤站**服务：每个已有实拍结果的快门可归档一份
原始观测帧，系统在允许名单内的两个不同存储站各落一份与 SHA-256 相符的完整
副本；每个站是独立本地目录、带字节额度（覆盖已占用与进行中的存储承诺）；
同站相同内容只保存并计费一次；按快门取回时逐副本校验、失败自动换副本；
学校退出合作时可对存储站发起**撤站**，全局规划把受影响原片在剩余站点间
重新安置为两份副本，可分步推进、阻塞可诊断、崩溃可续跑。详见
[原片归档、取回与撤站](#原片归档取回与撤站)。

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
| `--archive-root` / `OBS_ARCHIVE_ROOT` | 原片存储站根目录 | `<db 所在目录>/archive-sites` |
| `OBS_ARCHIVE_CHUNK` | 归档流式分块大小（字节） | `1048576`（1 MiB） |
| `--replan-on-start` | 启动后立即强制全量重排 | 关闭（保留旧承诺 ID，过期镜头由 `GET /api/schedule` 懒重排） |

启动后：

- `GET /health` → `{"status":"ok", ...}`
- `GET /` → 服务信息与全部端点目录
- `GET /openapi.json` → 机器可读的接口摘要
- `GET /api/state` → 一次性拿到组、计划进度、设备/日历/活动快门、共享许可、剩余排程与目标值

零第三方依赖，无需 `pip install`。自检：

```bash
python3 tests/selftest.py          # 起真实子进程 + 临时 SQLite，80 项端到端断言
python3 tests/objective_check.py   # 排程求解器边界专项（分块/基数/双设备/范围许可，9 项）
python3 tests/archive_selftest.py  # 原片归档/取回/撤站专项（含崩溃续跑，80 项）
./examples/archive_demo.sh         # 可复跑的 curl 小样：归档 -> 取回 -> 撤站全流程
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

## 原片归档、取回与撤站

学校退出合作时，档案员需要在拔掉该校存储站磁盘之前，把站上的观测原片
安全托管到剩余学校。本服务以**独立本地目录**模拟各校存储站，提供归档、
取回、撤站三组 HTTP 接口；单张原片最大 **512 MiB**，上传/取回/搬迁全部
按固定分块（默认 1 MiB，`OBS_ARCHIVE_CHUNK` 可调）流式处理，内存占用与
分块大小相关而非原片大小。

### 存储站 Site

每个站有独立持久目录与字节额度。额度同时覆盖**已占用字节**与**进行中的
存储承诺**（预留中的副本）；同一站点上相同内容（按 SHA-256）只保存并
**计费一次**，内容相同的不同快门各自持有独立逻辑副本、独立站点名单。

```bash
# 注册站点（root_dir 缺省为 <archive-root>/sites/<site_id>）
curl -s -X POST localhost:8000/api/archive-sites -H 'Content-Type: application/json' -d '{
  "site_id": "school-a", "quota_bytes": 1099511627776, "root_dir": "/data/school-a"
}'

GET  /api/archive-sites                 # 各站 used/reserved/billed/free_bytes、状态、可达性
GET  /api/archive-sites/{site_id}       # 单站详情
POST /api/archive-sites/{site_id}       # 调整额度 {"quota_bytes": ...}（撤站受阻时常用）
```

### 归档 Archive

**每个已有实拍结果（`completed`）的快门可归档一份原片。** 提交时给出快门
ID、字节内容、预期 SHA-256 与允许存放的站点名单；归档成功须在名单内
**两个不同的可接收站点**各落下一份与摘要相符的完整副本。

两种等价的上传形式：

```bash
# 形式一：application/octet-stream 流式上传（推荐，任意大小）
curl -s -X POST "localhost:8000/api/archives?shot_id=sh_xxx&sha256=<64hex>&sites=school-a,school-b,school-c" \
  -H 'Content-Type: application/octet-stream' --data-binary @frame.raw
# 元信息也可放请求头：X-Shot-Id / X-Content-Sha256 / X-Allowed-Sites
# 或 POST /api/shots/{shot_id}/archive（shot_id 在路径里）

# 形式二：JSON + base64（小帧方便；受 JSON 报文 32 MiB 上限约束）
curl -s -X POST localhost:8000/api/archives -H 'Content-Type: application/json' -d '{
  "shot_id": "sh_xxx", "sha256": "<64hex>", "sites": ["school-a","school-b","school-c"],
  "content_base64": "..."
}'
```

语义：

- 成功 `201`：两份副本都通过摘要校验并落盘（fsync + 原子改名）；
- **幂等**：重复提交同一快门的同一份归档（相同摘要 + 相同名单）返回原记录
  `200`；试图**换内容或换名单**返回 `409 archive_conflict`；
- 上传字节与声明摘要不符 `422 checksum_mismatch`，本次提交整体回滚；
- 名单内可接收（`active` 且目录可达且额度够）站点不足两个
  `409 insufficient_sites`（响应带各站剩余额度诊断）；
- 超过 512 MiB `413 frame_too_large`；未出结果的快门 `409 shot_not_completed`；
- `GET /api/archives`、`GET /api/archives/{id}`、`GET /api/shots/{id}/archive`
  查看归档与副本状态；`DELETE /api/archives/{id}` 可中止未完成的归档。

### 取回 Retrieve

```bash
curl -s -OJ "localhost:8000/api/shots/sh_xxx/archive/content"     # 按快门
curl -s -OJ "localhost:8000/api/archives/ar_xxx/content"          # 按归档 ID
```

服务端先对候选副本逐个做 SHA-256 校验（分块流式），**只有校验通过的完整
内容才作为成功返回**；副本缺失或校验失败自动尝试其余可用副本，全部不可用
时返回 `410 no_intact_copy`。响应头带 `X-Content-Sha256`、
`Digest: sha-256=...`、`Content-Length`。

### 撤站 Decommission

```bash
# 发起（一次只能撤一个站；进行中再发起返回 409 decommission_in_progress）
curl -s -X POST localhost:8000/api/archive-sites/school-a/decommission

# 查询状态（受影响原片、每片缺口、阻塞原因与排查线索）
curl -s localhost:8000/api/decommission
curl -s localhost:8000/api/archive-sites/school-a/decommission

# 分步推进：每次搬 1 片；{"steps": N} 搬 N 片；{"all": true} 一次跑完
curl -s -X POST localhost:8000/api/archive-sites/school-a/decommission/advance \
  -H 'Content-Type: application/json' -d '{"steps": 1}'
```

语义：

- 开始撤站后，该站**已有原片仍可取回、也可作为搬迁来源**；新归档自动
  改用其余站点；其余站点在搬迁期间照常接收与提供原片；
- 其余站点上已有的完好副本**原样保留**；规划器在各片允许名单与各站剩余
  额度内寻找**整体可行**的安置（带回溯的全局搜索而非逐片贪心——逐片先选
  有空位的站可能走入死路，只要整体可行安排存在就能完成）；
- 当前确实放不下时撤站保持 `blocked`：报告可用于排查的受影响原片与各站
  限制（`blocking.archives[]` / `blocking.sites[]` / `blocking.hint`），
  并**释放无用的临时占用**；`POST /api/archive-sites/{id}` 调大额度或恢复
  站点目录访问后再次 `advance` 即可继续；
- 撤到 `done` 后即可移走原站目录：此时每份受影响原片都必须已经能从
  **两处剩余站点**独立取回（完成前逐片复核摘要）；
- 并发归档与搬迁**共享同一站点额度**（预留即计费，提交才落账）。

### 崩溃与重启

副本写入、确认或存放位置变更的任何一步被中断，重启后都能继续：

- 启动恢复扫描把「已改名未确认」的对象补记为 `present`、把已确认对象的
  副本补记为 `verified`、清理半截临时文件；
- 同一操作的**重试只占用一份**应计存储（预留记录幂等复用）；
- 进行中的撤站状态持久化，重启后 `advance` 继续；已有归档始终可取回。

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
│   ├── api.py             # 路由、JSON 适配、别名、流式上传/下载、OpenAPI、HTTP Handler
│   ├── wsgi.py            # WSGI 适配器（含流式归档接口）
│   ├── engine.py          # 业务服务 + 字典序排程求解器 + 事务操作
│   ├── archive.py         # 原片归档/取回/撤站：站点额度、去重、全局安置规划、崩溃恢复
│   ├── model.py           # 输入归一化/别名/质检折算/输出序列化
│   ├── storage.py         # SQLite schema、Store、事务
│   └── timeutil.py        # 时间解析与区间集合运算
├── examples/
│   └── archive_demo.sh    # 可复跑 curl 小样（归档 -> 取回 -> 撤站）
└── tests/
    ├── selftest.py          # 80 项端到端规则断言（自起服务+临时库+重启）
    ├── objective_check.py   # 排程优化器边界专项
    └── archive_selftest.py  # 80 项原片归档/取回/撤站断言（含崩溃续跑）
```

## 实现说明

- 单进程多线程 HTTP + 单 SQLite 连接（`check_same_thread=False`），
  所有写路径经进程内 RLock 串行化；启动互斥额外使用 `BEGIN IMMEDIATE`
  与 `busy_timeout`，跨线程/跨进程都不会重复接受同一设备的启动。
- 排程器把「换镜耗时」建模为曝光前的设备占用区间，把可用窗/停用窗/
  已启动与已完成镜头统一为设备日历；时间区间运算全部为精确的区间交/差/并。
- 进度不维护易漂移的累计计数器，而是由 `contributions` 明细按需求聚合，
  结果补报幂等重建，天然支持晚到/更正与重启。
- 原片存储按 `(站点, 内容摘要)` 建物理对象、按 `(归档, 站点)` 建逻辑副本；
  额度在「预留副本」事务内检查并记账，归档上传与撤站搬迁共享同一本账；
  撤站安置用「最受约束优先 + 前向检查」的回溯搜索求整体可行解。
