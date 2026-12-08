# 构建输入夹具

每个 JSON 文件就是发布方提交给队列 `POST /jobs` 的一份**构建输入**，也是工作进程模拟构建的指令。
字段：

| 字段 | 说明 |
| --- | --- |
| `channel` | 渠道（字母/数字/`._-`，≤64）。额度、租约领取、逐版激活顺序都按渠道隔离 |
| `version` | 渠道内唯一版本号；发布目标按它去重，履历每版只记一次 |
| `title` | 可选标题，会带到激活履历 |
| `fixture` | 来源夹具文件名（仅记录） |
| `build.durationMs` | 模拟构建耗时 |
| `build.fail` / `build.failReason` | 模拟构建失败，工作者交付失败结果，作业终态 `failed` |
| `build.artifact` | 产物路径（会写入激活履历/结果） |
| `build.logs` | 自定义构建日志 |

## 夹具清单

| 文件 | 渠道 | 版本 | 用途 |
| --- | --- | --- | --- |
| `web-home.json` / `web-cart.json` / `web-user.json` | `web` | 1.4.0 / 1.4.1 / 1.5.0 | 手工联调示例 |
| `parallel-1/2/3.json` | `parallel` | `par-1/2/3.0.0` | 演示 S1：同渠道 3 作业并行 |
| `lease-exit.json` | `lease` | `lease-exit-1.0.0` | 演示 S2：领取进程 `exit-first` 退出，租约换手 |
| `lease-stuck.json` | `lease` | `lease-stuck-1.0.0` | 备用：配合 `WORKER_FAULT=freeze-first` 演示卡死换手 |
| `receipt-1.json` / `receipt-2.json` | `receipt` | `rcpt-1/2.0.0` | 演示 S3：回执丢失→查询找回→队列重启续发 |
| `durability-restart.json` | `durability` | `dur-1.0.0` | 演示 S3b：结果已接收未确认时队列重启 |
| `backlog-head.json` | `backlog` | `bl-1.0.0` | 演示 S4 队首：被冻结工人领取后卡死，到期被接手 |
| `backlog-next-1/2.json` | `backlog` | `bl-2/3.0.0` | 队首卡住时先被接收的两份后继结果 |
| `backlog-tail.json` | `backlog` | `bl-4.0.0` | 额度暂停期间提交、积压消化后才领取 |
| `backlog-other.json` | `other` | `other-1.0.0` | 证明额度暂停只影响 `backlog`，其他渠道照常 |

故障行为由**工作进程环境变量**决定（`WORKER_FAULT=exit-first|freeze-first`），与夹具本身无关：
同一份 `backlog-head.json` 在普通工人手里会正常构建，在故障工人手里才会触发崩溃/冻结。
