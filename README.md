# 本地发布中间件（Release Queue + Target + Workers）

用 **TypeScript + Node.js（仅内置模块，零运行时依赖）** 实现的本地发布中间件。
队列与发布目标是**两个独立进程、各自保存本地数据**，只通过 HTTP JSON 接口交接；
任意多个**独立工作进程**从同一队列领活，支持同渠道并行构建、租约到期换手、
激活回执丢失后的幂等恢复，以及按渠道的“已接收未确认激活”积压额度背压。

## 一条命令看完整验收演示

```bash
npm install        # 只装 typescript / @types/node，安装时间不计入 80 秒
npm run demo       # 构建并用子进程拉起整套系统，跑 4 个场景、33 条断言
```

`npm run demo` 会自动：清理并创建 `.runtime/demo/` → 启动发布目标(18721)、队列(18720，租约 TTL=3s)
→ 按需启动普通/崩溃/冻结工作进程 → 用 HTTP 驱动场景并打印逐项 `✅/❌` 与汇总。
正常机器上**演示内部计时约 21s，整条 `npm run demo`（含 tsc 构建）墙钟约 24s**（依赖安装时间另计）；
脚本内置 75s 硬预算；全部断言通过时退出码 `0`，否则 `1`（基础设施异常为 `2`）。

覆盖的四个要求场景（对应 `src/scripts/demo.ts`）：

| 场景 | 关键断言 | 结果示例 |
| --- | --- | --- |
| S1 并行构建 | 同渠道 3 作业由 `par-1/2/3` 三个进程领取，构建区间最大重叠 ~1.4s | `3/3 activated` |
| S2 租约换手（进程退出） | `bad-exit` 领活后 `exit(9)`；3s 租约到期后 `takeover-1` 以 attempt=2 接手；用旧租约补交付被 `409 LEASE_INVALID` 拒绝 | 5 条断言全过 |
| S3 激活回执丢失 + 重启 | 目标激活落盘后 `SIGKILL`；同数据目录重启目标，队列 `via=query` 找回回执；再重启队列，旧作业可查、`rcpt-2` 续发、履历不重复；额外验证“结果已接收未确认时重启队列”（S3-8~10，目标锁 + 幂等重放保证履历仅 1 条） | 10 条断言全过 |
| S4 渠道积压与恢复 | `backlog` 额度=2；队首 `bl-1` 被冻结工人卡死，`bl-2/bl-3` 先被接收（受理序号 #1/#2）填满额度，`bl-4` 暂停排队，`other` 渠道照常激活；到期队首被好工人接手交付；解除慢门后严格按**受理顺序** `bl-2 > bl-3 > bl-1 > bl-4` 激活，current=`bl-4.0.0`，每版一次，`bl-4` 积压消化后才领取（本次约等待 5s） | 13 条断言全过 |

演示产物保留在 `.runtime/demo/`：

- `queue/queue-state.json`、`queue/audit.ndjson`：队列持久化状态与审计；
- `target/target-state.json`、`target/audit.ndjson`：目标 current + 履历与审计；
- `logs/*.log`：每个子进程的完整日志（失败时先看这里）。

> 想把演示跑在别的端口/目录：`DEMO_QUEUE_PORT=18820 DEMO_TARGET_PORT=18821 DEMO_ROOT=/tmp/demo npm run demo`。
> 重复执行即可：每次启动前会删除 `DEMO_ROOT`，结束时 SIGKILL 所有拉起的子进程，端口立即释放。

---

## 架构与进程边界

```
发布方 (CLI / curl / 自己的程序)
   │  POST /jobs 提交构建输入(按渠道)
   │  GET  /jobs/:id  查进度 / 事件时间线 / 最终结果
   ▼
┌──────────────────────────────┐        HTTP(接口交接)       ┌───────────────────────────────┐
│ 队列服务 queue (独立进程)     │  ───────────────────────────▶ │ 发布目标 target (独立进程)      │
│  :18720                       │   POST /channels/:ch/activate │  :18721                        │
│  本地数据 .data/queue/        │   GET  .../activations/by-job │  本地数据 .data/target/         │
│   - jobs/租约/受理序号         │   GET  /channels/:ch/history  │   - 每渠道 current + history    │
│   - 渠道额度计数               │ ◀─────────────────────────── │   - 激活幂等键 jobId / 版本去重  │
│   - 激活对账泵(按渠道串行)     │        回执 / 查询结果         │   - 同渠道激活锁(防并发重复)    │
└──────────────┬───────────────┘                              └───────────────────────────────┘
               │ POST /jobs/claim (workerId)
               │ POST /jobs/:id/heartbeat | progress | deliver
               ▼
   ┌────────────┬────────────┬────────────┐
   │ worker 进程 │ worker 进程 │ worker 进程 │  任意多个，各自独立；可同渠道并行
   │  w-1        │  w-2        │  w-3 ...    │  租约 TTL 内持续心跳；退出/卡死→到期可接手
   └────────────┴────────────┴────────────┘
        构建行为由 fixtures/*.json 的 build 段驱动（演示用模拟构建，可替换为真实构建器）
```

**三个角色各自独立进程、各自写自己的数据文件**，没有共享内存/数据库连接：
队列只通过 HTTP 调用目标；工作者只通过 HTTP 调用队列；发布方只对接队列。
任一服务重启都从自己的本地 JSON 状态恢复。

## 目录结构

```
src/
  core/
    types.ts          共享领域类型（Job/Lease/ActivationRecord/状态）
    store.ts          原子 JSON 文件持久化（tmp+rename）+ NDJSON 审计 + ID/睡眠工具
    http-server.ts    零依赖 JSON 路由服务器
    http-client.ts    fetch 封装（超时/重试）
    config.ts         环境变量 / 配置文件加载
  queue/main.ts       队列服务：提交、领取、租约、交付闸门、渠道额度、激活对账泵、管理接口
  target/main.ts      发布目标：幂等激活、current/履历、按渠道锁、查询恢复、故障/慢门开关
  worker/main.ts      工作进程：轮询领活、并发槽、心跳、进度、夹具构建、交付重试、故障注入
  client/cli.ts       发布方命令行：submit / status --watch / list
  scripts/demo.ts     端到端演示编排器（npm run demo）
fixtures/             构建输入夹具（见 fixtures/README.md）
config/queue.example.json  队列配置示例
```

## 环境与构建

- Node.js ≥ 18（开发验证版本 v22.23.4；使用全局 `fetch`、`Atomics`）。
- 仅开发依赖 `typescript`、`@types/node`，**没有运行时第三方依赖**。

```bash
npm install
npm run build        # tsc 输出到 dist/
npm run typecheck    # 只做类型检查
```

## 手动启动各进程

建议开三个终端（或用 `&` 后台）。默认端口与数据目录如下，可用环境变量覆盖。

### 1) 发布目标（先启动）

```bash
npm run build
npm run start:target
# 等价于 node dist/target/main.js
# 默认 http://127.0.0.1:18721  数据 .data/target/target-state.json
# 可覆盖：TARGET_PORT=18721 DATA_DIR=/path/to/target-data TARGET_CONFIG=config/target.json
```

### 2) 队列服务

```bash
npm run start:queue
# 默认 http://127.0.0.1:18720  数据 .data/queue/queue-state.json
# 常用环境变量：
#   QUEUE_PORT=18720
#   DATA_DIR=.data/queue
#   TARGET_URL=http://127.0.0.1:18721
#   LEASE_TTL_MS=12000            租约有效期；工作者每 TTL/4 左右心跳
#   ACTIVATION_TICK_MS=300        激活对账循环间隔
#   DEFAULT_MAX_UNCONFIRMED=8     渠道默认额度
#   QUEUE_CONFIG=config/queue.json  （可从 config/queue.example.json 复制）
```

### 3) 多个独立工作进程（想开几个开几个）

```bash
# 终端 A
WORKER_ID=w-1 WORKER_CONCURRENCY=1 npm run start:worker
# 终端 B
WORKER_ID=w-2 WORKER_CONCURRENCY=1 npm run start:worker
# 终端 C（默认 worker-<pid>-xxxx，并发 2）
npm run start:worker -- --id w-3 --concurrency 2
```

工作者环境变量：`QUEUE_URL`（默认 `http://127.0.0.1:18720`）、`WORKER_ID`、
`WORKER_CONCURRENCY`、`POLL_INTERVAL_MS`（默认 500）、`HEARTBEAT_INTERVAL_MS`（默认 2000）、
`WORKER_FAULT=none|exit-first|freeze-first`、`WORKER_FREEZE_MS`（默认 20000）。

> 同一渠道的作业被多个进程并行领取没有任何限制；渠道额度只限制“新作业领取”，
> 不限制已派发作业的租约接管（见下文额度语义）。

### 4) 发布方提交与查询（CLI）

```bash
# 提交夹具，拿到 jobId
npm run cli -- submit fixtures/web-home.json
#   或 node dist/client/cli.js submit fixtures/web-home.json

# 查一次完整状态（含进度与事件时间线）
npm run cli -- status job_xxxxxxxx_yyyyyyyy

# 持续观察直到 activated/failed（退出码 0/2）
npm run cli -- status job_xxxxxxxx_yyyyyyyy --watch

# 列出作业（可按渠道过滤）
npm run cli -- list web
```

队列地址用 `QUEUE_URL` 环境变量覆盖。

## HTTP 接口说明

所有请求/响应均为 JSON；错误形如 `{ "ok": false, "error": "CODE", "message": "..." }`。

### 队列 API（发布方 + 工作者 + 管理）

| 方法与路径 | 调用方 | 说明 |
| --- | --- | --- |
| `GET /health` | 运维 | 健康检查、租约 TTL、作业总数 |
| `POST /jobs` | 发布方 | 提交构建输入。Body 即夹具内容：`{channel, version, title?, build?}`；校验 channel/version；返回 `201 {ok, jobId, status:"queued"}` |
| `GET /jobs/:id` | 发布方 | 完整作业：`status / attempt / progress / lease / result / acceptedSeq / activation / activationError / events[]` |
| `GET /jobs?channel=` | 发布方 | 作业列表摘要（按提交时间倒序） |
| `POST /jobs/claim` | 工作者 | Body `{workerId}`。优先返回**已到期租约**的作业（换手，不受额度限制）；否则按提交顺序返回额度未满渠道的 `queued` 作业；无候选返回 `{ok:true, job:null}`。响应含 `jobId/input/attempt/lease{leaseId,workerId,attempt,claimedAt,expiresAt}` |
| `POST /jobs/:id/heartbeat` | 工作者 | Body `{workerId, leaseId}`；租约匹配且未到期则续期 `LEASE_TTL_MS`，否则 `409 LEASE_INVALID` |
| `POST /jobs/:id/progress` | 工作者 | Body `{workerId, leaseId, percent, phase, message}`；校验租约 |
| `POST /jobs/:id/deliver` | 工作者 | Body `{workerId, leaseId, deliveryId?, result:{ok,version,artifact?,summary?,error?,...}}`。**交付时刻校验租约令牌与 `expiresAt`**，失效/不匹配返回 `409 LEASE_INVALID` 并附带当前租约；`deliveryId` 相同的重试幂等返回；成功的构建结果置 `delivered` 并分配渠道受理序号 `acceptedSeq`，失败结果置 `failed` |
| `GET /admin/channels` | 管理 | 每渠道 `{quota, unconfirmed(=status:delivered 数), claimPaused, queued, leased, activated, failed}` |
| `PUT /admin/channels/:channel/config` | 管理 | Body `{maxUnconfirmed: 2}` 热更新渠道额度并持久化 |
| `GET /admin/state` | 调试 | 队列完整持久化状态 |

curl 示例：

```bash
# 提交
curl -s -X POST http://127.0.0.1:18720/jobs \
  -H 'content-type: application/json' -d @fixtures/web-home.json

# 查进度
curl -s http://127.0.0.1:18720/jobs/job_xxx | jq '.job | {status, attempt, progress, activation}'

# 工作者领活
curl -s -X POST http://127.0.0.1:18720/jobs/claim \
  -H 'content-type: application/json' -d '{"workerId":"w-1"}'

# 交付（leaseId 来自 claim 响应）
curl -s -X POST http://127.0.0.1:18720/jobs/job_xxx/deliver \
  -H 'content-type: application/json' \
  -d '{"workerId":"w-1","leaseId":"lease_...","deliveryId":"dlv_...",
       "result":{"ok":true,"version":"1.4.0","artifact":"dist/web/home-1.4.0"}}'

# 配置 backlog 额度并查看各渠道积压
curl -s -X PUT http://127.0.0.1:18720/admin/channels/backlog/config \
  -H 'content-type: application/json' -d '{"maxUnconfirmed":2}'
curl -s http://127.0.0.1:18720/admin/channels | jq
```

### 发布目标 API（只被队列调用，也可直接 curl 观察）

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 各渠道履历条数与当前版本 |
| `POST /channels/:channel/activate` | 核心交接。Body `{jobId, version, title?, artifact?, summary?}`；以 **jobId 为幂等键**、version 渠道内去重；同渠道在目标进程内加锁串行、提交前复查；成功提交后追加 `history`（含渠道内 `seq`）并更新 `current`，原子落盘，返回 `{ok, duplicated, receipt}` |
| `GET /channels/:channel/activations/by-job/:jobId` | 恢复对账：查某作业的激活回执；不存在 `404 ACTIVATION_NOT_FOUND` |
| `GET /channels/:channel/current` | 当前版本记录 |
| `GET /channels/:channel/history` | 激活履历（按激活/受理顺序）+ current |
| `POST /admin/faults` | 测试开关 `{dropNextActivationReceipt:true}`：下一次**新激活**落盘后立即 `SIGKILL` 自杀、不发回执 |
| `PUT /admin/channels/:channel/gate` | 测试/压测门 `{activationDelayMs:3500}`：该渠道每次激活提交前等待，用于制造积压；置 `0` 解除 |
| `GET /admin/state` | 目标完整状态 + 门 + 故障标志 |

```bash
curl -s http://127.0.0.1:18721/channels/backlog/history | jq '.history[].version'
curl -s http://127.0.0.1:18721/channels/receipt/activations/by-job/job_xxx
```

## 关键机制如何对应需求

### 作业状态机

```
queued ──claim(签发租约)──▶ leased ──deliver(ok, 租约有效)──▶ delivered ──目标激活确认──▶ activated(终态)
                              │                              │
                              ├─ 进程退出/卡住、租约到期       └─ deliver(ok:false) ──▶ failed(终态)
                              └─ 被其他进程 claim 接手(attempt+1，新 leaseId)
                                                                 └─ 激活 409 版本冲突等 ──▶ failed(终态)
```

- **租约**：领取时生成 `leaseId` 与 `expiresAt = now + LEASE_TTL_MS`；工作者每
  `HEARTBEAT_INTERVAL_MS` 调 heartbeat 续期。崩溃进程不再心跳；卡死进程（演示用
  `Atomics.wait` 同步阻塞事件循环）连心跳定时器都无法触发。
- **换手**：claim 时先扫描 `status=leased 且 expiresAt<=now` 的作业（按到期时间排序），
  重新签发租约、`attempt+1`、写 `lease-reclaimed` 事件。
- **交付闸门**：deliver 必须带回当前作业上的 `leaseId + workerId` 且提交时刻 `now < expiresAt`，
  否则一律 409。换手后旧 `leaseId` 立即失配——即使旧进程“复活”迟到交付也会被拒绝（S2-5 验证）。

### 持久化与重启恢复（本地文件）

- 队列数据：`<DATA_DIR>/queue-state.json` 单个 JSON 文档，每次状态变更在同步临界区内
  写 `*.tmp` 再 `rename` 原子替换；另有 `audit.ndjson` 追加审计。队列是该文件的唯一写者。
- 目标数据：`<DATA_DIR>/target-state.json`，结构为 `channels.<ch>.{current, history[]}`，同样原子落盘。
- 因此：
  - **队列重启**：所有作业、租约、已接收结果（`delivered` + `acceptedSeq`）、激活确认都在；
    激活泵启动后按渠道从最早未确认结果继续对账（S3-5/S3-8~10 验证）。
  - **目标重启 / 激活后回执丢失**：激活在发回执前已落盘。队列对账采用
    **“先 `GET .../by-job/:jobId` 查询，404 才 `POST activate`（jobId 幂等）”**；
    恢复后查询命中即确认，记录 `activation.via="query"`（S3-2/3）。目标侧还有同渠道锁与
    提交前复查，即使新旧队列的激活请求并发，履历也只追加一次（S3-10 + 审计中的 replay 记录）。
  - **履历每版一次、后续版本续发**：目标对 `jobId` 幂等、对 `version` 唯一（冲突返回 409），
    `history` 只追加；S3-4/7、S4-11 验证。

### 渠道额度背压（精确语义）

每个渠道配置 `maxUnconfirmed`（`PUT /admin/channels/:ch/config` 热更新，持久化在队列状态里；
未配置则用 `QUEUE_CONFIG.quotas[ch]` 或 `DEFAULT_MAX_UNCONFIRMED`）。

- 计数口径：该渠道 `status="delivered"` 的作业数——即**结果已被队列接收落盘、但激活尚未确认**的数量。
  `leased`（还在构建）与 `queued`（未领取）都不计入。
- claim 候选选择顺序：
  1. **到期租约的接管作业**：始终可领，**不受额度限制**。它是此前已经派发出去的同一份作业，
     不是“新作业领取”；否则额度打满时队首超时作业会永远无法换手，形成死锁。
  2. **新 queued 作业**：按提交时间遍历，跳过 `unconfirmed >= quota` 的渠道；
     其他渠道照常领取（S4-7）。
- 激活泵按渠道各跑一个串行 reconcile：每渠道只处理 `acceptedSeq` 最小的未确认结果，
  保证目标侧看到的激活顺序就是**队列受理（交付落盘）顺序**，与发布方提交顺序无关
  （S4 中提交顺序 bl-1→bl-4，实际激活顺序 bl-2→bl-3→bl-1→bl-4）。
- 额度 ≥ 2 时，队首构建卡住不会阻塞后继结果被接收：多个工作进程并行，后继结果先交付、
  先占额度（S4-3/4）。额度填满后新作业暂停；随着激活确认使计数下降，排队作业自动恢复领取
  （S4-6/13）。

### 演示故障注入一览

| 开关 | 位置 | 作用 |
| --- | --- | --- |
| `WORKER_FAULT=exit-first` | 工作进程环境变量 | 该进程领到第一个作业、队列落盘 leased 后 `process.exit(9)` |
| `WORKER_FAULT=freeze-first` + `WORKER_FREEZE_MS` | 工作进程环境变量 | 领到第一个作业后 `Atomics.wait` 同步冻结事件循环，心跳/轮询全部停摆 |
| `POST /admin/faults {dropNextActivationReceipt:true}` | 目标管理接口 | 下一次新激活提交并落盘后 `SIGKILL` 自身，模拟“激活完成、回执未达、目标退出” |
| `PUT /admin/channels/:ch/gate {activationDelayMs:n}` | 目标管理接口 | 渠道激活提交前延迟 n ms，模拟激活慢/目标处理积压 |

这些开关只存在于演示/测试编排中；正常手动运行不带任何故障开关。

## 本地手工演练剧本（约 2 分钟）

```bash
npm run build
# 终端1
TARGET_PORT=18721 DATA_DIR=.data/target npm run start:target
# 终端2
QUEUE_PORT=18720 DATA_DIR=.data/queue TARGET_URL=http://127.0.0.1:18721 LEASE_TTL_MS=6000 npm run start:queue
# 终端3/4：两个工人
WORKER_ID=w1 WORKER_CONCURRENCY=1 POLL_INTERVAL_MS=200 HEARTBEAT_INTERVAL_MS=1500 npm run start:worker
WORKER_ID=w2 WORKER_CONCURRENCY=1 POLL_INTERVAL_MS=200 HEARTBEAT_INTERVAL_MS=1500 npm run start:worker

# 发布三个同渠道作业，观察并行
for f in web-home web-cart web-user; do npm run cli -- submit fixtures/$f.json; done
npm run cli -- list web
npm run cli -- status <jobId> --watch

# 租约换手：用故障工人领 lease-exit（先确保没有其他工人抢？可只开故障工人）
WORKER_ID=bad WORKER_FAULT=exit-first QUEUE_URL=http://127.0.0.1:18720 node dist/worker/main.js
npm run cli -- submit fixtures/lease-exit.json
# 6 秒后（TTL）普通工人自动接手，status --watch 可见 attempt=2 与 lease-reclaimed 事件

# 渠道额度：设为 2，用 gate 制造激活延迟
curl -s -X PUT localhost:18720/admin/channels/backlog/config -H 'content-type: application/json' -d '{"maxUnconfirmed":2}'
curl -s -X PUT localhost:18721/admin/channels/backlog/gate -H 'content-type: application/json' -d '{"activationDelayMs":8000}'
# 然后按 fixtures/backlog-*.json 顺序提交，观察 /admin/channels 与队列事件
```

## 实现取舍与边界

- “构建”用夹具里的 `durationMs` 做确定性模拟（分段 sleep + 进度上报）；替换为真实构建时，
  只需在 `src/worker/main.ts` 的 `runBuild` 中调用实际构建器并返回 `BuildResultPayload`，
  租约心跳、交付、换手逻辑不变。
- 持久化采用题目允许的**本地文件**方案（单 JSON 快照 + 原子 rename + NDJSON 审计），
  面向单机本地中间件与演示；数据量很大时可把 `JsonFileStore` 换成 SQLite（接口已集中在 `src/core/store.ts`）。
- 所有服务绑定 `127.0.0.1`；这是本地发布中间件，不包含鉴权与远程多机调度。
- 时间判断基于同一台机器的 `Date.now()`；租约 TTL 演示取 3s、手动默认 12s。
