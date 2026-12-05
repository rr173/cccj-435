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

v1.2 新增**瞬变告警与站点跟进交接**层：观测组按测项编号提交/修订候选发现
（快门 + 正整数修订号 + 度级赤经赤纬，可用更高修订号撤销），版本冲突与
迟到低修订一律拒绝；按 30 角秒 / 120 秒连通（传递闭包、正确跨赤经零点）
且每连通组至少两台不同设备产生不可变告警快照；依据变化产出带
continue/merge/split 谱系的有序变更，旧告警按编号永久可查、无后继明确结束；
站点登记固定（可跨零点、端点包含）赤经区间，用游标有序拉取本站完整变更；
站点可用**独立持久状态的模拟入口**在断网时登记跟进，恢复后同步并由中心
回放历史给出“继续跟哪一支 / 应停止”，一次中断即永久停止、重新合格须另登。
详见[瞬变告警与站点跟进交接](#瞬变告警与站点跟进交接v12)。

v1.3 新增**可复现校准数据产品**服务：管理员把已完成且能从归档校验取回的
快门登记为带修订号的校准帧（类型、滤镜、设备、适用实际开始时间区间，登记/
撤销幂等且保留历史）；研究员用稳定请求编号、原始快门列表、配方标识及参数、
并为每个原始快门显式指定一个校准帧编号与修订号来生成可下载数据产品。
中心受理时即**冻结**校准帧与配方修订：相同请求与配方版本重复提交返回同一
产品版本，改动输入/校准帧/配方一律拒绝；之后撤销只阻止新请求，不改写已
受理请求的来源。处理由**可独立重启的本地处理入口**完成，失败可重试、绝不
留下半个可下载产品，产品按 SHA-256 内容寻址、保存完整来源清单，全部历史
版本可查、可解释差异，归档损坏、中心重启、重复提交、写入中断都不会产生
错误的成功结果或重复占用空间。详见
[可复现校准数据产品（v1.3）](#可复现校准数据产品v13)。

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
python3 tests/archive_selftest.py  # 原片归档/取回/撤站专项（含崩溃续跑，81 项）
python3 tests/transient_selftest.py # 瞬变版本/归组/合并拆分/断线跟进/重启专项（94 项）
python3 tests/calibration_selftest.py # 校准帧/配方/冻结请求/可复现产品/损坏恢复/重启专项（120 项）
./examples/archive_demo.sh         # 可复跑的 curl 小样：归档 -> 取回 -> 撤站全流程
./examples/transient_demo.sh       # 可复跑小样：两告警合并再拆分，断线站点已有跟进的处置
./examples/calibration_demo.sh     # 可复跑小样：两原始快门同配方产品、校准帧修订新版本、幂等、损坏恢复、重启
```

`make test` 依次运行以上五个自检；`make demo-transient` 运行瞬变小样、
`make demo-calibration` 运行校准数据产品小样；
`make compile` 编译全部模块与测试。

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

## 瞬变告警与站点跟进交接（v1.2）

几所学校的观测组把疑似天体瞬变按**测项编号**报给值班台；两台设备看到同一处
变化后，值班台把告警按天空区域通知对应站点；站点在断网期间已经开始的跟进，
在恢复联络后必须得到明确处置。该层与排程、实拍、归档共用同一个 SQLite 库、
同一把进程锁和同一套 JSON/时间约定，**仍然只依赖 Python 3.11 标准库**。
原有排程、`/api/shots/{id}/start`、`/api/shots/{id}/result` 与归档入口
全部保留；夜间质检补报就是走既有的结果补报入口，补报后自动重算瞬变认定。

### 领域语义与关键规则

**测项版本。** 提交体含 `item_id`（测项编号）、正整数 `revision`、
`shot_id`（一个测项固定对应一张已实拍快门，后续修订不得换快门）、
`ra`/`dec`（度；赤纬 ∈ [-90,90]，赤经归一到 [0,360)）。

- 同一 `(item_id, revision)` 且规范内容（动作/快门/坐标）相同：返回**原受理
  结果**（HTTP 200、`idempotent:true`、同一个 `acceptance_id`），不产生新变更；
- 同号同修订但内容不同：`409 revision_content_conflict`，原记录不变；
- 迟到的低修订（`revision < 该测项当前最大修订`）：`409 stale_revision`；
- 修订号必须是正整数（`0`、负数、`1.5`、布尔均 `400 invalid_revision`）；
- 更高修订带 `"revoke": true`（或 `action:"revoke"` / 中文“撤销”等）即撤销
  该测项；撤销修订可省略坐标/快门，系统沿用固定快门。

**认定与归组。** 每次提交/撤销/质检补报后重算：每个测项只取**最高修订**；
该修订为撤销、或其快门当前有效曝光时长 ≤ 0 的测项不参加认定。有效时长取
快门当前的质检合格秒数 `qualified_sec`（质检不合格为 0；尚无质检结果时取
实际起止区间/已启动时长），因此一次 `quality:"fail"` 的结果补报会把发现
排除，而 `quality:"good"` 再补报会让它重新合格。测项时间一律取快门的
`actual_start`。

两条测项连边当且仅当：天球大圆角距 **≤ 30 角秒**（haversine，RA 差先
折叠到 [-180°,180°]，`359.999°` 与 `0.001°` 正确相距约 7.2″）且实际开始
时刻相差 **≤ 120 秒**；连通按并查集取**传递闭包**（允许经第三项桥接）。
每个连通组包含 **≥ 2 台不同设备**才产生告警（设备取自快门记录）。

**告警快照、变更与谱系。** 每次认定把当前告警集合与上一轮活动告警比对：

- 告警列出当时的测项、修订号与实拍依据（快门、设备、实际开始时刻、
  合格秒数、质检结论），落为**不可变快照**；
- 依据指纹（测项/修订/动作/快门/坐标/时刻/有效时长/质检）不变的告警
  **保持原编号**，重复同步/重复认定不会换号；
- 依据变化时，受影响的旧告警置 `ended` 并新建告警编号；新旧告警只要有
  **共同测项**就建立谱系边：一对一为 `continue`，一个旧告警对多个新告警
  为 `split`，多个旧告警对一个新告警为 `merge`（边带 `shared_item_ids`）；
- 没有任何后继的旧告警 `end_reason="ended_no_successor"` 明确结束
  （例如测项被撤销/质检排除后整组只剩单设备）；有后继的为
  `superseded`。旧告警永远可 `GET /api/transient/alerts/{id}` 按编号
  查回**当时内容**，响应内嵌 `successors[]/predecessors[]`。
- 每次产生实际过渡都写一条单调 `change_seq`（`tr_changes`），
  `GET /api/transient/changes?since=N` 与
  `GET /api/transient/changes/{seq}` 可审计整次变化。

**站点区间与有序投递。** 站点 `POST /api/transient/sites` 登记一个固定
赤经区间 `ra_min`/`ra_max`（度，端点都包含）：`ra_min <= ra_max` 为普通
区间，`ra_min > ra_max` 表示跨零点 `[ra_min,360) ∪ [0,ra_max]`
（如 `359.99/0.02` 覆盖 `359.995` 与 `0.0183`）；`[0,360]` 为全天。
区间登记后固定，同站不同区间重登记返回 `409 site_interval_fixed`；同载荷
重复登记幂等，并回带 `latest_seq` 与**登记时已存在且落入区间的活动告警**。

站点用游标拉取本站 feed：`GET /api/transient/sites/{site_id}/feed?since=N`
（或 `POST .../sync`，body `{"since":N}`）。中心把每个全局变更**投影**为
本站视角的一个完整 change 单元：仅当告警快照中至少一个测项的 RA 落入区间，
该告警的失效（`ended`）/新建（`created`）与相关谱系边才下发；同一次更正中
影响本站的失效与接续**作为同一条 change 一次性接收**，不会出现“只收到失效
没收到接续”的半截状态。`latest_seq` 是全局单调序号，站点落盘游标后，
中心重启、重复同步（返回空）、断线补齐（按序返回漏掉的 change）都不丢不重。

**站点跟进状态机。** 站点根据本地已同步到的现行告警，选一个位于本站覆盖
区间内的测项登记“实际已开始的跟进”，自行生成 `followup_id`，记录
`origin_alert_id`、`item_id`、原点修订与本地登记时间。登记是纯本地操作，
断网也能办理，记录保存在站点自己的 SQLite 中。之后每次 sync 应用变更时：

1. 若当前挂载分支告警在该变更中结束，沿谱系找**包含该测项且新坐标仍在
   本站区间内**的新告警 → 接续到该分支（`history` 记 `continue`，
   含 merge/split 关系）；
2. 只要中间有一次找不到合格后继（分支无后继 / 测项进了别的拆分支 /
   坐标修订后移出覆盖 / 测项被撤销或质检归零）→ 跟进立即
   `should_stop` 并记录 `stop_change_seq` 与原因码；
3. 已停止的跟进**永久冻结**：之后测项重新合格、新告警出现、迟到旧通知或
   冲突补报都不能使其重新有效；必须在新告警上用新的 `followup_id` 另行
   登记。

恢复联络后站点 sync 会把所有未上报的本地跟进 POST 到中心
`/api/transient/followups`（补报）。中心：

- 校验站点存在、origin 告警是不可变快照且确实列出该测项、该测项在原点
  坐标位于站点区间——即**承认按站点当时所见成立的跟进**（即使 origin 告警
  此刻早已合并/拆分/结束）；
- 同 `followup_id` 同内容重复补报返回原记录（`idempotent:true`）；
  同 id 不同 origin 返回 `409 followup_conflict`，原记录不改；
- 插入后从 origin 的 `change_seq` 起回放全部漏掉的变更，给出补齐后的
  `disposition`（`following` + `current_alert_id` 该跟哪一支，或
  `should_stop` + `stop`）与完整 `history`；
- 中心在每次认定变更后也会推进所有已知跟进，因此
  `GET /api/transient/followups/{id}` 随时可查“起因（origin 告警/测项/
  本地登记时间）、实际登记（上报载荷/时间）、当前处置（状态/当前分支/
  停止原因/轨迹）”。站点侧 `site_sim.py show/followups` 提供同样视图。

### 中心 HTTP 接口（`/api/transient`）

所有响应仍是既有 JSON 错误形态 `{"error":{"code","message","status",...}}`；
列表接口同时附带 `items/data` 别名。也接受 `/api/transients/...` 复数别名、
裸路径 `/transient/...`、`/alerts`、`/followups` 与中文别名
`/api/瞬变/测项`、`/api/瞬变/告警`、`/api/瞬变站点`、`/api/跟进` 等。

| 方法与路径 | 作用 |
| --- | --- |
| `POST /api/transient/items` | 提交/修订测项（`item_id,revision,shot_id,ra,dec`，可选 `revoke`） |
| `GET  /api/transient/items[?item_id=]` | 全部测项的修订史与当前认定资格 |
| `GET  /api/transient/items/{item_id}` | 单个测项：逐修订、最新资格/排除原因、所在活动告警 |
| `POST /api/transient/items/{item_id}/revoke` | 用 body 中更高 `revision` 撤销 |
| `GET  /api/transient/alerts[?status=active\|ended&site_id=&item_id=]` | 告警快照列表（含谱系） |
| `GET  /api/transient/alerts/{alert_id}` | 当时快照 + `successors/predecessors` |
| `GET  /api/transient/changes[?since=N&limit=]` | 有序变更流 |
| `GET  /api/transient/changes/{seq}` | 单次变更的 ended/created/lineage 全文 |
| `POST /api/transient/sites` | 登记/幂等重登记站点固定 RA 区间 |
| `GET  /api/transient/sites` | 站点列表 |
| `GET  /api/transient/sites/{site_id}` | 站点详情（区间、wrap、latest_seq） |
| `GET  /api/transient/sites/{site_id}/alerts` | 当前落入区间的活动告警 |
| `GET  /api/transient/sites/{site_id}/feed?since=N` | 本站有序、投影后的完整变更 |
| `POST /api/transient/sites/{site_id}/sync` | 同上，cursor 放 body `{"since":N}` |
| `POST /api/transient/followups` | 登记/补报跟进（站点生成 id；幂等/冲突） |
| `GET  /api/transient/followups[?site_id=&status=&item_id=]` | 跟进列表 |
| `GET  /api/transient/followups/{followup_id}` | 起因、登记、当前处置与轨迹 |
| `GET  /api/transient/overview` | 计数与 30″/120s/2 设备匹配参数 |

调用示例（坐标为度；演示小样用的是角秒级布置）：

```bash
# 两台设备各拍一张合格快门（也可走排程 start + result）
curl -s -X POST localhost:8000/api/devices -H 'Content-Type: application/json' \
  -d '{"device_id":"dev-a","filters":["R"]}'
SH1=$(curl -s -X POST localhost:8000/api/results -H 'Content-Type: application/json' \
  -d '{"device_id":"dev-a","actual_start":"2026-12-05T20:00:00Z","duration_sec":120,"quality":"good"}' \
  | python3 -c "import sys,json;print(json.load(sys.stdin)['shot']['shot_id'])")
SH2=$(curl -s -X POST localhost:8000/api/results -H 'Content-Type: application/json' \
  -d '{"device_id":"dev-b","actual_start":"2026-12-05T20:00:30Z","duration_sec":120,"quality":"good"}' \
  | python3 -c "import sys,json;print(json.load(sys.stdin)['shot']['shot_id'])")

# 跨 RA 零点的一对测项（359.995° 与 0.0017°，角距约 24"，时差 30s）-> 告警
curl -s -X POST localhost:8000/api/transient/items -H 'Content-Type: application/json' \
  -d "{\"item_id\":\"TI-1\",\"revision\":1,\"shot_id\":\"$SH1\",\"ra\":359.995,\"dec\":0.0}"
curl -s -X POST localhost:8000/api/transient/items -H 'Content-Type: application/json' \
  -d "{\"item_id\":\"TI-2\",\"revision\":1,\"shot_id\":\"$SH2\",\"ra\":0.0016667,\"dec\":0.0}"

# 站点登记跨零点区间；随后用游标同步
curl -s -X POST localhost:8000/api/transient/sites -H 'Content-Type: application/json' \
  -d '{"site_id":"site-zero","name":"零点站","ra_min":359.99,"ra_max":0.02}'
curl -s "localhost:8000/api/transient/sites/site-zero/feed?since=0"

# 夜间质检把桥接快门判废（既有结果入口）-> 自动拆分，change 流可查
curl -s -X POST localhost:8000/api/shots/$SH5/result -H 'Content-Type: application/json' \
  -d '{"quality":"fail","duration_sec":120}'

# 站点把断网期间登记的跟进补报中心（也可由 site_sim.py sync 自动完成）
curl -s -X POST localhost:8000/api/transient/followups -H 'Content-Type: application/json' \
  -d '{"followup_id":"FU-1","site_id":"site-zero","alert_id":"al_...","item_id":"TI-1"}'
curl -s localhost:8000/api/transient/followups/FU-1
```

### 可独立重启的本地站点模拟入口

`examples/site_sim.py` 是站点侧模拟入口（等价于
`python3 -m observatory.site_cli`）。每个子命令都是**独立进程**，共享
`--state-dir/site-state.sqlite3`（配置、同步游标、本地告警、本地跟进与
上报状态），因此杀掉/重启入口不丢状态。所有中心通信都是同步 JSON 调用；
断线用持久化链路状态模拟（`link offline`，或环境变量 `SITE_LINK=offline`）：
链路断开时网络调用在本地直接失败，`sync` 报告 `offline:true` 且不动游标，
而 `follow` 仍可登记并持久化排队。

```bash
SITE=/tmp/site-zero; CENTER=http://127.0.0.1:8000
# 首次初始化：向中心登记区间并拉取登记时已有的告警，游标置为 latest_seq
python3 examples/site_sim.py init --state-dir "$SITE" --center "$CENTER" \
  --site-id site-zero --ra-min 359.99 --ra-max 0.02 --json
python3 examples/site_sim.py sync     --state-dir "$SITE" --json   # 在线拉变更+补报跟进
python3 examples/site_sim.py alerts   --state-dir "$SITE" --all
python3 examples/site_sim.py link     --state-dir "$SITE" offline   # 模拟断线（持久）
python3 examples/site_sim.py sync     --state-dir "$SITE" --json   # -> synced:false, offline:true
python3 examples/site_sim.py follow   --state-dir "$SITE" \
  --alert al_xxx --item TI-1 --id FU-DEMO-1 --note "断网已开始跟进" --json
python3 examples/site_sim.py link     --state-dir "$SITE" online
python3 examples/site_sim.py sync     --state-dir "$SITE" --json   # 补齐+推进+补报
python3 examples/site_sim.py followups --state-dir "$SITE"         # 本地跟进处置
python3 examples/site_sim.py show     --state-dir "$SITE" --id FU-DEMO-1 --json
python3 examples/site_sim.py status   --state-dir "$SITE" --json
```

`--json`（或 `SITE_CLI_JSON=1`）让所有命令输出单个 JSON 对象，便于脚本/
测试解析；不带 `--json` 时输出人类可读摘要。冲突/未初始化等错误以非零
退出码 + stderr JSON 报告（`3` 本地冲突，`4/5` 中心 404/其他远端错误）。

### 可复跑小样与专项自检

```bash
./examples/transient_demo.sh        # 全新临时目录、自动选端口；约 10 秒
PORT=8019 ./examples/transient_demo.sh
python3 tests/transient_selftest.py # 94 项：真实中心子进程 + 站点 CLI 多进程
make test                           # 四个自检全套
```

小样用角秒级精确布置五张快门与五个测项，完整演示：A、B 两告警 → 站点在线
同步 → 断线登记 FU-DEMO-1 → 桥接项把 A/B **合并**为 M（merge 谱系）→
质检判废桥接快门把 M **拆分**回 C/D（split 谱系）→ 恢复后一次 sync 有序
补齐 #3/#4，跟进沿 `A→M→C` 自动接续并经中心回放确认 → TI-1 质检归零使
C 无后继结束、跟进 `should_stop` → 质检恢复产生新告警 C2，旧跟进不复活、
另登 FU-DEMO-2 跟随 C2 → 重启中心后站点续同步不重复。脚本末尾带关键
断言，任何一环语义不符都会以非零码失败。

## 可复现校准数据产品（v1.3）

研究员把**已经完成并可取回**的原始快门，结合管理员登记的校准帧和一份版本化
处理配方，生成可下载、可复现、来源完整的数据产品。该层与排程、实拍、瞬变、
原片归档共用同一个 SQLite 库、同一把进程锁和同一套 JSON/时间约定，**仍然只
依赖 Python 3.11 标准库**；既有的排程、快门、归档与瞬变入口全部保留，原始
快门与校准帧的可校验取回都建立在[原片归档服务](#原片归档取回与撤站)之上。

### 领域模型与关键不变量

**校准帧（calibration frame）。** 管理员按 `cal_frame_id` 登记，每条修订绑定
一个**已完成（`completed`）且当前能从归档服务校验取回**的快门，并记录校准
类型（`bias/dark/flat/arc/science/calibration`）、滤镜、设备和**适用的实际
开始时间闭区间** `[valid_start, valid_end]`。

- 登记是修订化的：内容指纹（快门/类型/滤镜/设备/区间）相同的重复登记
  **幂等返回原修订**，不产生新修订；内容变化生成下一个单调递增修订号；
  显式指定已存在修订号但内容不同 → `409 revision_content_conflict`，
  跳号 → `409 non_monotonic_revision`；全部修订永久保留、可逐修订查询。
- 快门未完成 `409 shot_not_completed`、未归档 `409 shot_not_archived`、
  归档副本当前全部校验失败 `410 calibration_frame_unverifiable`。
- 撤销幂等：可撤销单个修订或整帧（`POST .../revoke`），重复撤销返回
  `idempotent:true`。**撤销只阻止新请求**；已受理请求冻结的修订不受影响、
  仍可处理与下载。

**配方（recipe）。** 按 `recipe_id` 登记 `kind` + 参数对象。参数先经确定性
契约（`observatory/recipes.py` 的 `RECIPE_SPECS`）校验，未知参数/类型错误
直接 `400`，避免拼写错误悄悄改变产品；`(kind, 规范化参数)` 的指纹相同则
幂等回到同一修订，参数变化生成新修订，旧修订冻结、永久可用。

**产品请求（product request）。** 请求体给出研究员自有的稳定 `request_id`、
`recipe_id` + `recipe_revision`、原始快门列表，并**为每个原始快门显式指定
一个 `cal_frame_id` + `cal_revision`**。受理时中心逐条校验并冻结：

- 原始快门与校准帧快门都必须 `completed` 且归档帧当前可校验取回（
  `410 raw_frame_unverifiable` / `calibration_frame_unverifiable`）；
- 校准帧修订须为 `active`（已撤销 → `409 calibration_revoked`）；
- 覆盖关系：被校准快门的**实际开始时刻**落在适用区间内（
  `409 calibration_window_mismatch`），且设备一致（
  `calibration_device_mismatch`）、滤镜一致（校准帧滤镜非空时，
  `calibration_filter_mismatch`）；
- 受理后把配方修订、每个输入的校准帧修订与解析结果写入不可变 `frozen`
  快照。相同 `(request_id, 配方, 输入校准选择)` 重复提交**幂等返回原结果**
  （即使此后相关修订被撤销或归档暂时损坏，也不会重新校验已冻结来源）；
  同一 `request_id` 改任何输入/校准帧/配方 → `409 request_conflict`。

**请求状态机**：`queued → processing → succeeded / failed`，另有
`cancelled`。管理员可取消**尚未开始**的请求（`.../cancel`，幂等）；
`processing`/`succeeded` 不可取消但始终可查；`failed` 可用 `.../retry`
回到队列，冻结来源不变、追加一条尝试记录。

**处理与提交（worker）。** 本地处理入口（`observatory/product_cli` /
`examples/product_worker.py`）是**独立进程**，在自有 `--state-dir` 的 SQLite
里持久化运行记录，可随时杀掉重启：

1. `claim` 原子认领一个 `queued` 请求（中心用 `BEGIN IMMEDIATE` 串行化，
   多个 worker 绝不会重复认领同一请求），获得带租约（lease）的处理权；
2. 逐个下载原始帧与校准帧，**每帧按归档 SHA-256 校验**，任一帧无完好副本
   即失败（`no_intact_copy` / `frame_verification_failed`），绝不用错数据
   产出“成功”；
3. 用冻结的配方修订对这些字节做**确定性**处理（`recipes.run_recipe`）：
   相同输入字节 + 相同配方参数必然得到字节相同、带自描述信封的产品；
4. 以 octet-stream 回传，中心先写临时文件、复核长度与 SHA-256，再
   `fsync` + 原子改名到**按摘要内容寻址**的最终路径（同摘要只占一份空间），
   最后才把请求置为 `succeeded`。摘要不符 `422 checksum_mismatch`、长度不符
   `422 incomplete_product`，失败不留任何可下载产品、请求回到可重试状态。

**产品与来源。** 成功后保存内容 SHA-256、字节大小、输入快门、实际采用的
校准帧（含各自归档摘要、类型/滤镜/设备/适用区间）与配方参数，构成不可变
来源清单（manifest，自身带 `manifest_digest`）。所有历史版本均可
`GET /api/calibration/products` 查询；用新配方/新校准修订另建的产品可通过
`GET /api/calibration/diff?a=&b=` 说明差异（配方是否变化、原始快门是否变化、
哪些校准帧选择变化、内容是否变化）。已成功产品及其来源**永不被新修订改写**。

**崩溃与恢复。** 中心启动时 `recover()`：把 `staging` 但最终文件已校验存在
的产品补登记为 `complete` 并收尾请求；无最终文件的暂存行删除、请求回到
`queued`；租约过期（worker 死亡）的 `processing` 请求回到队列并把进行中的
尝试记为 `worker_lost`；清理孤儿 `.part` 临时文件。内容寻址 + 原子提交保证
写入中断后重试不会产生错误成功，也不会重复占用磁盘。

### 中心 HTTP 接口（`/api/calibration`）

错误形态与全站一致：`{"error":{"code","message","status",...}}`。除产品字节
用 octet-stream 流式上传/下载外，其余均为 JSON。

| 方法与路径 | 作用 |
| --- | --- |
| `POST /api/calibration/frames` | 登记/幂等重登校准帧修订（完成+可校验取回的快门、类型/滤镜/设备/区间） |
| `GET  /api/calibration/frames` | 校准帧列表（含逐修订历史与当前状态） |
| `GET  /api/calibration/frames/{cal_frame_id}[?revision=N]` | 单帧详情与修订史 |
| `POST /api/calibration/frames/{cal_frame_id}/revoke` | 幂等撤销某修订或整帧（只阻止新请求） |
| `POST /api/calibration/recipes` | 登记版本化配方（新参数=新修订，相同指纹幂等） |
| `GET  /api/calibration/recipes` / `.../{recipe_id}` | 配方列表/详情与修订史 |
| `POST /api/calibration/recipes/{recipe_id}/revoke` | 幂等撤销配方修订 |
| `POST /api/calibration/requests` | 提交并冻结产品请求（幂等；改动被 `409` 拒绝） |
| `GET  /api/calibration/requests[?status=]` | 请求列表 |
| `GET  /api/calibration/requests/{request_id}` | 状态、冻结来源、尝试史、全部产品版本 |
| `POST /api/calibration/requests/{request_id}/cancel` | 管理员取消未开始请求 |
| `POST /api/calibration/requests/{request_id}/retry` | 把失败请求重新入队（来源不变） |
| `POST /api/calibration/requests/{request_id}/fail` | worker 上报可重试失败 |
| `POST /api/calibration/requests/{request_id}/product` | worker octet-stream 回传成品（查询串/头带 `worker_id,sha256,size`，中心哈希校验后原子提交） |
| `GET  /api/calibration/requests/{request_id}/product/content` | 下载该请求最新产品（流式、先校验） |
| `POST /api/calibration/worker/claim` | worker 原子认领一个排队请求（带租约） |
| `POST /api/calibration/worker/heartbeat` | worker 续租（非属主 `409 not_lease_owner`） |
| `GET  /api/calibration/products[?request_id=]` | 全部（或某请求的）产品版本 |
| `GET  /api/calibration/products/{product_id}` | 单版本产品与完整 manifest |
| `GET  /api/calibration/products/{product_id}/content` | 下载校验通过的产品字节 |
| `GET  /api/calibration/diff?a=&b=` | 解释两个产品版本的差异 |
| `GET  /api/calibration/overview` | 校准帧/配方/请求/产品计数 |
| `POST /api/archives/{archive_id}/heal/{site_id}` | 用与摘要相符的字节修复某站点损坏副本（恢复后即可重试） |

调用示例：

```bash
# 1) 登记校准帧（快门 sh_cal 已完成且已归档、两副本可校验）
curl -s -X POST localhost:8000/api/calibration/frames -H 'Content-Type: application/json' -d '{
  "cal_frame_id":"CF-1","shot_id":"sh_cal","cal_type":"flat","filter":"R",
  "device_id":"dev-1",
  "valid_start":"2026-12-05T18:00:00Z","valid_end":"2026-12-05T22:00:00Z"}'

# 2) 登记配方（新参数即新修订）
curl -s -X POST localhost:8000/api/calibration/recipes -H 'Content-Type: application/json' -d '{
  "recipe_id":"RP","kind":"calibration_pipeline",
  "params":{"combine":"subtract","scale":2,"offset":1}}'

# 3) 提交请求：每个原始快门显式给校准帧编号+修订号
curl -s -X POST localhost:8000/api/calibration/requests -H 'Content-Type: application/json' -d '{
  "request_id":"REQ-1","recipe_id":"RP","recipe_revision":1,
  "inputs":[
    {"shot_id":"sh_raw_1","cal_frame_id":"CF-1","cal_revision":1},
    {"shot_id":"sh_raw_2","cal_frame_id":"CF-2","cal_revision":1}]}'

# 4) 独立进程的本地 worker 认领、校验取回、确定性处理并回传
python3 examples/product_worker.py init --state-dir /tmp/w1 --center http://127.0.0.1:8000
python3 examples/product_worker.py work --state-dir /tmp/w1 --json

# 5) 下载并核对摘要；查询来源；比较两个版本
curl -s -OJ "localhost:8000/api/calibration/requests/REQ-1/product/content"
curl -s localhost:8000/api/calibration/requests/REQ-1
curl -s "localhost:8000/api/calibration/diff?a=prd_old&b=prd_new"
```

### 可独立重启的本地处理入口

`examples/product_worker.py`（等价 `python3 -m observatory.product_cli`）的每个
子命令都是独立进程，共享 `--state-dir/product-worker.sqlite3`（配置、处理
运行记录），杀掉/重启不丢状态。所有中心通信为同步 JSON/HTTP；持久化的
`link offline`（或环境变量 `WORKER_LINK=offline`）模拟断网：断网时网络调用
在本地直接失败、不会产生任何成功结果，恢复后重新 `work` 即可。

```bash
python3 examples/product_worker.py init   --state-dir /tmp/w1 --center http://127.0.0.1:8000 [--worker-id w1]
python3 examples/product_worker.py work   --state-dir /tmp/w1 [--max-jobs N] --json  # 处理 N 个（0=抽空队列）
python3 examples/product_worker.py loop   --state-dir /tmp/w1 --max-seconds 5         # 限时持续处理
python3 examples/product_worker.py claim  --state-dir /tmp/w1 --json                  # 只认领不处理
python3 examples/product_worker.py link   --state-dir /tmp/w1 offline|online          # 持久断线开关
python3 examples/product_worker.py runs   --state-dir /tmp/w1 --json                  # 本地处理运行史
python3 examples/product_worker.py status --state-dir /tmp/w1 --json
```

### 可复跑小样与专项自检

```bash
./examples/calibration_demo.sh         # 全新临时目录、自动选端口；约十几秒
PORT=8021 ./examples/calibration_demo.sh
python3 tests/calibration_selftest.py  # 120 项：真实中心子进程 + worker 多进程 + 重启
make test                              # 五个自检全套
```

小样完整演示：两张原始快门用同一配方生成产品（下载核对 SHA-256、重复处理不
产生重复产品/文件）→ 校准帧出新修订、配方出新修订后另建新产品并由 `diff`
说明差异、旧产品字节不变 → 撤销校准帧后已成功产品与冻结来源不变、新请求被
阻止 → 归档副本损坏时 worker 校验失败且无半个产品，`heal` 修复后 `retry`
成功 → 重启中心后状态/来源/产品字节保留、重复请求仍幂等。脚本末尾带关键
断言，任一语义不符即以非零码失败。

## 目录结构

```
/workspace
├── server.py              # 根入口（python3 server.py）
├── main.py                # 兼容 python main.py
├── app.py                 # WSGI application（observatory.wsgi:application）
├── run.sh                 # 环境变量驱动的启动脚本
├── Makefile               # run / test / compile / clean / demo-archive / demo-transient / demo-calibration
├── requirements.txt        # 仅标准库，无第三方依赖
├── README.md
├── observatory/
│   ├── __init__.py
│   ├── __main__.py        # python -m observatory
│   ├── server.py          # ThreadingHTTPServer 启动与参数
│   ├── api.py             # 路由、JSON 适配、别名、流式上传/下载、OpenAPI、HTTP Handler
│   ├── wsgi.py            # WSGI 适配器（含流式归档与数据产品接口）
│   ├── engine.py          # 业务服务 + 字典序排程求解器 + 事务操作（结果补报后联动瞬变认定）
│   ├── archive.py         # 原片归档/取回/撤站/副本 heal：站点额度、去重、全局安置规划、崩溃恢复
│   ├── calibration.py     # 校准帧/配方修订、冻结产品请求、worker 认领/原子提交、来源清单、崩溃恢复
│   ├── recipes.py         # 确定性处理配方（相同输入字节+参数 => 字节相同的产品信封）
│   ├── product_worker.py  # 本地处理进程：独立 SQLite、逐帧校验取回、确定性处理、回传提交、断线开关
│   ├── product_cli.py     # 本地处理入口（python -m observatory.product_cli）
│   ├── transient.py       # 瞬变测项版本、30″/120s 归组、告警快照/变更/谱系、站点 feed、跟进回放
│   ├── site_agent.py      # 本地站点模拟器：独立 SQLite 持久状态、同步 HTTP、断线开关、跟进状态机
│   ├── site_cli.py        # 站点模拟入口（python -m observatory.site_cli）
│   ├── model.py           # 输入归一化/别名/质检折算/输出序列化
│   ├── storage.py         # SQLite schema、Store、事务
│   └── timeutil.py        # 时间解析与区间集合运算
├── examples/
│   ├── archive_demo.sh    # 可复跑 curl 小样（归档 -> 取回 -> 撤站）
│   ├── transient_demo.sh # 可复跑小样（合并/拆分下断线站点跟进处置，含中心重启）
│   ├── calibration_demo.sh # 可复跑小样（同配方产品、校准帧修订新版本、幂等、损坏恢复、重启）
│   ├── site_sim.py        # 本地站点模拟 CLI 薄封装（examples/site_sim.py ...）
│   └── product_worker.py  # 本地数据产品处理入口薄封装（examples/product_worker.py ...）
└── tests/
    ├── selftest.py          # 80 项端到端规则断言（自起服务+临时库+重启）
    ├── objective_check.py  # 排程优化器边界专项（9 项）
    ├── archive_selftest.py # 原片归档/取回/撤站断言（含崩溃续跑，81 项）
    ├── transient_selftest.py # 瞬变/站点/跟进 94 项断言（中心子进程 + 站点 CLI 多进程 + 重启）
    └── calibration_selftest.py # 校准帧/配方/冻结请求/可复现产品/损坏恢复/重启 120 项断言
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
- 校准数据产品层（`cal_*`/`recipe_*`/`product_*` 表）与其余服务同库同锁：
  校准帧与配方修订用规范化 JSON 指纹保证「相同内容=同一修订、幂等登记」；
  产品请求在受理事务内把校准帧/配方修订冻结进不可变快照，重复提交在任何
  重新校验之前按指纹短路返回原结果，故撤销或归档暂损都不影响已受理请求；
  worker 认领用 `BEGIN IMMEDIATE` 保证多进程不重复认领，产品先暂存、复核
  SHA-256/长度后原子改名为内容寻址文件（同摘要全局只占一份），再置成功，
  启动恢复把过期租约/半截暂存统一收敛，失败可重试且无半个可下载产品；
  确定性配方（`recipes.py`）使产品摘要成为冻结输入与配方参数的纯函数。
- 瞬变层的测项/告警/变更/谱系/站点/跟进全部落在同一 SQLite 库的
  `tr_*` 表中，写路径经 `BEGIN IMMEDIATE` 与进程锁串行化；归组用
  并查集 + haversine（RA 差折叠跨零），告警身份由「依据指纹」决定，
  谱系按共同测项在单次变更图上分类 continue/merge/split；站点 feed 是
  全局变更的区间投影，跟进处置用「从 origin 快照回放变更」实现，
  一次断链即冻结；站点侧另有独立 SQLite 状态机，sync 与补报均为
  幂等游标驱动，中心/站点重启后行为连续。
