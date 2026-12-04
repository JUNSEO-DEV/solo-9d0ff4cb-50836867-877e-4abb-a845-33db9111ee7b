# 网关 5xx 查询额度看板

网关故障排查场景：值班员需要知道**一轮排查还能跑多少查询**。本项目用 Flask + 内置
SQLite 实现一个网页看板，对网关访问日志做两类路由查询——**5xx 总数（汇总）**和
**最近的 5xx 请求（明细）**——并按 SQLite 固定步长进度回调精确扣费、控制额度。

## 核心机制

1. **额度模型**
   - 整轮额度：一轮排查内所有报表共享的总上限。
   - 单份报表额度：每一份报表独立的上限。
   - 多份报表可在同一轮内**并发运行**（后台线程，各持独立读连接）。
2. **扣费方式（关键）**
   - 每条查询在独立 SQLite 连接上通过 `Connection.set_progress_handler(cb, step)`
     注册进度回调，`step` 为固定 VM 指令步长（默认 100，见 `SQLITE_PROGRESS_STEP`）。
   - SQLite 每执行 `step` 条指令回调一次，**每次回调扣 1 份额度**；汇总查询和
     明细查询都计费。
   - 回调内先做判定：**下一次扣费若会超出单份上限或整轮上限中的任意一个**，立即
     抛出 `QuotaExceeded` 并让回调返回 1，SQLite 随即以 `OperationalError('interrupted')`
     中断当前查询。
   - **已扣额度保留、不退费**；中断只影响该报表，其余报表继续使用轮次余量。
3. **出报表条件**：汇总（5xx 总数）与明细（最近 5xx）**两阶段都完成**才标记
   `completed` 并落库报表内容；任一阶段中断则标记 `interrupted`，页面不展示报表
   内容，只展示实扣额度、耗时与中断原因。
4. **并发安全**：所有额度表写入经单一 writer 连接 + 线程锁串行化；访问日志走 WAL
   模式，多个报表扫描线程与写线程互不阻塞。`access_log.status` 刻意不建索引，保证
   全表扫描稳定产生进度回调（建索引会让扫描几乎不触发回调，扣费机制失效）。

## 页面功能

- 设置整轮 / 单份报表额度并开启新一轮（旧轮次自动封存，可随时回看）。
- 单份启动或一键**并发启动 3 份**报表；运行中页面每 0.7s 自动轮询刷新。
- 显示本轮余量、已扣额度、余量进度条。
- 每份报表显示：状态、**实扣额度**、**耗时(ms)**、5xx 总数、明细行数、
  **中断原因**（达到单份上限 / 达到整轮上限）。
- 完成的报表可进入详情页查看 50 条最近 5xx 明细；中断报表提示"不产出报表"。
- **故障回放（新增）**：在已完成报表详情里选定请求方法与路径，一键创建本地
  HTTP 回放；按日志编号旧→新领取该分组的明细样本，逐条等满记录耗时后返回原始
  5xx 状态码；每回放最多并发 2 笔、满员可立即 429 重试或排队至多 500ms、
  未获准不耗样本、领出不退；控制台给出回放地址、并发试发与已用/剩余样本。

## 本地 5xx 故障回放（在本机重现网关 5xx）

在**已完成报表的详情页**（仓库自带 `data/gateway.db` 中已有完成报表 #7/#8，
含 50 条明细）新增「🛠 本地故障回放 · 选定请求方法和路径」卡片：

1. 卡片把该报表保存的 50 条明细按 **请求方法 + 路径** 分组，显示每组匹配条数、
   原始状态码集合与记录耗时范围；点「创建回放（N 条样本）」即生成一个独立回放，
   并跳转到回放控制台 `/replays/<id>`。
2. 控制台给出**本机 HTTP 回放地址**：
   `http://<浏览器所用主机>:8000/replay/<回放id><原始路径>`（地址取自请求
   `Host`，Docker Compose 的 `8000:8000` 端口映射下即 `http://localhost:8000/...`；
   也可用环境变量 `REPLAY_BASE_URL` 固定对外基址），并附两条可直接复制的
   `curl -i -X <METHOD> ...`（立即模式 / `?wait_ms=500` 排队模式）。
3. 调用方用**相同方法 + 相同路径**请求该地址：服务端把匹配样本按日志编号
   **id 升序（旧→新；报表明细页本身是 id 降序，回放时反转）** 领取下一条，
   **睡满该记录的 `latency_ms`** 后，把 HTTP 状态码设为该记录的原始状态
   （500/502/503/504）返回；响应 JSON 与 `X-Replay-*` 响应头带回样本日志号、
   领取序号、实际等待毫秒与剩余样本数。

### 并发与领取规则（实现要点）

- 每个回放一个 `_Runtime`，用 `threading.Condition` 把「占槽 + 领样本」放在同一
  临界区：**每个回放最多同时处理 2 笔**。只有拿到槽位的请求才推进游标
  （领取样本）；忙拒绝、用尽、方法/路径不匹配都在推进游标之前返回，
  **未获准的请求绝不消耗样本**。
- 领取后在锁外 `time.sleep(记录耗时)`，结束时在 `finally` 中释放槽位并
  `notify_all()`；各请求独立睡眠，因此完成顺序只取决于样本耗时——
  **后领到短耗时样本的请求可以先返回**（自动化用例与真机实测均验证）。
- 满员两种策略，由查询参数 `wait_ms` 选择（网页两个试发按钮一一对应）：
  - 默认（不带参数或 `wait_ms=0`）：立即返回 `429 replay_busy`，JSON 含中文
    重试提示、当前在处理数与 `Retry-After: 1`；
  - `?wait_ms=500`（服务端把取值夹到 0..500，别名 `wait`）：在条件变量上最多
    等 500ms，槽位一空出即被接纳；超时仍返回 `429 replay_busy`
    （`wait_timeout:true`、`waited_ms` 为实际等待），且不领样本。
  - 多个排队者同时被唤醒时，`Condition.wait_for` 的谓词
    `active < 2` 会重新判定，保证不会越过 2 笔上限（专项用例 test_05b 覆盖）。
- 明确错误提示（均为 JSON + 中文 message，并写入该回放事件流）：
  方法不符 `405 method_mismatch`（带 `Allow` 头）；路径不符 `404 path_mismatch`
  （回显 expected/actual）；回放不存在 `404 replay_not_found`；
  样本用尽 `409 samples_exhausted`；`wait_ms` 非整数/负数 `400`。
- 样本一经领取游标只进不退：**即使客户端在睡眠中断开，服务端仍睡满耗时、
  释放槽位，样本不退回**（`scripts/replay_selftest.py::test_06` 用裸 socket
  发请求后主动断连验证 `used` 不回退、`active` 归零）。
- 每次创建（含控制台「🔄 再开一个同条件回放」）都插入新的 `replay_session`
  行、建立独立游标，从最旧样本重新开始；回放路径只写 `replay_session`，
  **不写 `report_run` / `round_quota`**，原报表内容、实扣额度与轮次余量照旧
  （test_07 与实测 G 核对）。
- 控制台能力：`GET /api/replays/<id>` 返回总数/已领/剩余/处理中/状态
  （ready/running/full/exhausted）、逐条队列的领取标记、最近 60 条事件
  （created/claim/complete/busy/mismatch/exhausted）；页面每 1s 轮询，
  提供单发（立即/排队）与 2/4/6/8 笔并发试发，结果表按响应实际到达顺序追加，
  直观展示短样本先返回与 429/409 等拒绝。

### 数据与进程模型

- 新表 `replay_session` 由 `init_db` 的 `CREATE TABLE IF NOT EXISTS` 自动建立
  （对已有库幂等）：`id, report_id, method, path, created_at, total, used,
  samples_json`。`samples_json` 存按 id 升序的匹配样本；`used` 是领取游标的
  持久镜像（每次领取后更新），进程重启时 `ReplayManager.load_all()` 据此恢复
  游标，不会重复发放已领样本。
- 并发状态为进程内锁模型，沿用 `gunicorn.conf.py` 的 **1 worker × 8 threads**
  （与额度状态同一假设）；请勿把 worker 扩到多进程，否则每进程各有独立的
  2 槽配额与游标。

### 全新 Docker 卷里如何走通「详情 → 回放」

`docker compose up --build` 首次启动会建表并播种 30 万行日志，同时建默认轮次
（整轮 20000 / 单份 8000）。一份完整报表约扣 9485 个额度回调，默认单份 8000
会在汇总扫描阶段触顶中断、不产出明细，也就没有回放卡片。要在全新环境试跑：
首页把**单份报表额度改成 ≥ 10000（例如 20000）**、整轮保持 20000 或更大，
开启新一轮 → 启动一份报表 → 约数秒后状态变「已完成」→ 进入「查看报表」→
在回放卡片选方法/路径创建即可。本仓库自带的 `data/gateway.db` 已含两份完成
报表与若干回放记录，本地 `APP_DB_PATH=./data/gateway.db` 直接启动即可试。

## 目录结构

```
app/
  __init__.py      Flask 应用工厂（初始化 DB、种子数据、默认轮次、回放管理器）
  config.py        环境变量配置（DB 路径、回调步长、默认额度、REPLAY_BASE_URL）
  database.py      schema、WAL 连接、30 万行演示访问日志种子（含 replay_session 表）
  quota.py         QuotaManager：轮次/报表生命周期、回调扣费、双上限判定
  runner.py        ReportRunner：后台线程执行汇总+明细两阶段查询
  replay.py        ReplayManager + replay_bp：回放创建、2 槽条件变量准入、
                   样本领取/睡眠/原状态返回、控制台 API 与 /replay/<id>/<path>
  routes.py        看板/轮次/报表页面路由与 JSON 轮询 API（详情页方法路径分组）
  templates/       base / index / round / report / replay 五个中文页面
scripts/
  seed_db.py          独立种子脚本（容器 entrypoint 调用，幂等）
  selftest.py          额度看板端到端自测（8 个用例，真实线程 + 真实 SQLite）
  replay_selftest.py   回放专项自测（10 个用例，构造样本 + 真实 HTTP 并发/断连）
Dockerfile
docker-compose.yml
gunicorn.conf.py   1 worker × 8 threads（额度/回放状态为进程内加锁模型）
entrypoint.sh
wsgi.py
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

数据持久化在命名卷 `gateway-data`（容器内 `/data/gateway.db`）。首次启动自动
建表并写入 30 万行演示日志（约 5% 为 5xx）。环境变量可调回调步长、种子行数、
明细条数与默认额度，见 `docker-compose.yml`。

## 本地运行（无 Docker 时）

```bash
pip install -r requirements.txt
export APP_DB_PATH=./data/gateway.db
python scripts/seed_db.py 300000
gunicorn --config gunicorn.conf.py wsgi:app
# 或开发模式：python wsgi.py
```

## 自测

```bash
PYTHONPATH=. python scripts/selftest.py          # 额度看板原有 8 个用例
PYTHONPATH=. python scripts/replay_selftest.py   # 回放专项 10 个用例
```

`selftest.py` 覆盖：种子数据与 5xx 真值、页面/API 渲染、正常报表两阶段齐备才完成、
单份上限中断且已扣保留、整轮上限中断与余量复用、4 份并发共享轮次额度且扣费守恒、
双上限直接判定、表单校验。

`replay_selftest.py` 使用临时 SQLite + 手工构造的确定性明细（精确控制
id/状态/耗时），并启动真实 threaded Werkzeug HTTP 服务，覆盖：

1. 表单创建回放、方法大小写归一、样本按 id 升序、控制台/报表/首页渲染；
2. 方法 405 / 路径 404 / 未知回放 404 / 非法 wait 400，且均不消耗样本；
3. 单笔命中睡满记录耗时并返回原始状态码与 `X-Replay-*` 头；
4. 3 笔立即并发：恰 2 笔获准领取最旧两条、1 笔 429 立即拒绝；短耗时样本先返回；
5. 排队成功（占满 2 槽后 `?wait_ms=500` 领第 3 条）与排队超时（200ms 预算
   超时 429 且不领样本）；两个排队者竞争最后一条样本时恰一个 Grant、一个 Exhausted；
6. 裸 socket 中途断连：已领样本不退回、睡眠结束槽位释放；
7. 另开同条件回放游标从头开始，源报表 charged/status 与轮次 charged 不变；
8. 领取游标落库并由新 `ReplayManager.load_all()` 恢复；
9. 控制台 API 结构与创建校验。

## 回放功能实测结果（2026-12-04，本机）

验证环境：Python 3.11.2 + Flask 3.0.3 + gunicorn 22.0.0，
`APP_DB_PATH=/workspace/data/gateway.db`（30 万行种子库，报表 #8 已完成：
charged=9485、5xx 总数 15000、明细 50 条；轮次 #6 额度 50000/20000），
以 `python3 -m gunicorn --config gunicorn.conf.py wsgi:app` 起 1 worker×8 threads，
用网页控制台同款 HTTP 调用驱动（含并发线程与计时），关键实测：

| 场景 | 实测结果 |
|---|---|
| 报表详情页选组 | `/reports/8` 渲染 25 个方法+路径分组表单，计数 9×1 条、11×2 条、3×3 条、1×4 条、1×6 条，合计 50 |
| 表单创建回放 | `POST /replays/create` → 302 `/replays/<id>`；控制台显示地址 `http://127.0.0.1:8000/replay/<id>/api/payments`（浏览器用 localhost 打开时主机名相应为 localhost） |
| 错误方法（回放 GET，发 POST） | `405 method_mismatch`，`Allow: GET`，客户端 2ms；`used` 不变 |
| 错误路径 | `404 path_mismatch`，回显 expected `/api/payments` 与 actual |
| 正确单笔 `GET /api/payments` 首条 | `HTTP 500`（原始日志 #299103），记录 48ms，服务端等待 48ms、客户端 50ms，`X-Replay-Remaining: 2` |
| 4 笔立即并发（3 样本） | 到达顺序：两笔 `429 replay_busy`（3–4ms，不耗样本）→ #299103（48ms，500，51ms 返回）→ #299402（194ms，500，199ms 返回）；终态 used=2/remaining=1 |
| 占满 2 槽后第 3 笔排队 500ms | API 确认 active=2/used=2 后发 `?wait_ms=500`：客户端 285ms 返回 `504`，领到第 3 条 #299203（记录 87ms，排队约 198ms + 睡眠 87ms）；两个持有者分别返回 #299104(239ms→500)、#299105(217ms→504) |
| 1 样本分组连打两次 | 首次 `503` #299903（等满 205ms）；第二次 `409 samples_exhausted` 中文提示 |
| 另开同条件回放 | 新回放首次仍领到 #299903；旧回放 used=1、新回放 used=1，游标互相独立 |
| 6 笔同时 `?wait_ms=500`（6 样本） | 按实际到达完成顺序：#299105(217ms)→#299104(239ms)→#299203(87ms)→**1 笔 `429` 且服务端等待恰 500ms、`wait_timeout=true`、未领样本**→#299501（第 5 条，316ms，客户端 629ms）→#299404（第 4 条，431ms，客户端 676ms）；第 5 条虽更晚领取却因耗时更短先于第 4 条返回；终态 used=5/remaining=1/active=0 |
| 客户端断开不退样本 | 专项 test_06：700ms 长样本睡眠中于 200ms 时裸 socket 断连，`used` 保持 1、700ms 后 `active` 归 0，下一条样本照常发放 |
| 原报表/额度核对 | 全部回放动作后报表 #8 仍 `completed / charged=9485`，轮次 #6 `charged=9485`（与回放前一致）；仅新增 `replay_session` 行 |
| 网页 JS/DOM | 对真实 `/replays/<id>` 页面用 jsdom 执行内联脚本并注入 fetch 代理真实 API：最终 18/18 检查通过（状态徽标、统计/进度条、队列 claimed 标记、事件流轮询与中文渲染、单发/排队/并发按钮追加结果行、HTTP 码着色、请求方法与绝对 URL、复制按钮） |
| 回归与稳定性 | `replay_selftest.py` 连续 3 次 `Ran 10 tests ... OK`（约 3.0s/次）；原 `selftest.py` `Ran 8 tests ... OK`；`python -m compileall` 与 pyflakes 无新增告警 |

## 实测参考值（30 万行，步长 100 指令）

| 查询 | 进度回调次数（=扣费） |
|---|---|
| 5xx 总数（全表扫描汇总） | ≈ 9450 |
| 最近 5xx 明细（LIMIT 50） | ≈ 35 |
| 一份完整报表合计 | ≈ 9485 |

因此默认演示额度：整轮 20000、单份 8000。把单份额度调到 3000 以下可稳定观察
单份上限中断；整轮调到 10000 以下并并发多份可观察整轮上限竞争中断。

## 交付说明与已知余项

- **Docker Compose 仍是指定启动方式**：`docker compose up --build` 后打开
  http://localhost:8000 ，流程与上文一致（全新卷需按「全新 Docker 卷里如何走通
  详情 → 回放」把单份额度调到 ≥10000 跑一份完成报表）。本次开发沙箱内没有
  Docker 守护进程与 CLI（亦无 root 安装），无法实际构建镜像；已用与
  `Dockerfile` 相同的 Python 3.11、`requirements.txt` 锁定的 Flask 3.0.3 /
  gunicorn 22.0.0、同一份 `gunicorn.conf.py` 在本机起真实服务完成网页试跑与
  全部并发/断连实测，并校验 `docker-compose.yml` YAML 合法、`Dockerfile` 的
  `COPY app` / `COPY scripts` 覆盖新增的 `app/replay.py`、
  `app/templates/replay.html`、`scripts/replay_selftest.py`。在有 Docker 的
  机器上首次构建会安装同样的依赖，无需改动 Compose。
- **样本范围**：回放样本来自所选**已保存报表的明细**（完成报表最近 50 条 5xx）
  中与选定方法+路径匹配的记录，而非全量 `access_log`；这与「在已保存的报表
  详情选定方法和路径」的入口一致，分组样本数小、便于观察已用/剩余与用尽。
  若后续需要对全量日志中任意历史记录回放，可再加选择器与独立样本源。
- **事件流**（创建/领取/完成/拒绝等）为进程内最近 60 条环形缓冲，不入库；
  会话与领取游标落库，重启后游标恢复，但在途请求计数归零（重启时不存在跨进程
  在途连接）。
- **部署拓扑约束**：回放的 2 槽并发与条件等待是进程内状态，必须保持
  `gunicorn.conf.py` 的 `workers = 1`（现状如此，额度模型同样依赖这一点）；
  若将来水平扩容到多 worker/多副本，需要把准入与游标移到共享存储（如 SQLite
  原子认领或 Redis 信号量）。

本地无 Docker 时的等价试跑（与容器内同一套依赖和配置）：

```bash
pip install -r requirements.txt
export APP_DB_PATH=./data/gateway.db          # 仓库自带含完成报表的库
python scripts/seed_db.py 300000             # 幂等；已有数据则跳过
python -m gunicorn --config gunicorn.conf.py wsgi:app
PYTHONPATH=. python scripts/replay_selftest.py
```
