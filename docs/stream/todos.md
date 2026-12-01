# Stream 实现清单

`streamd` 支持三副本持久工作队列和按 Redis slot 路由的 NATS 多分区。已发现的问题记录在 [issues](issues/README.md)，大模块的清单拆到 [todos](todos/)。

## 已完成

| 模块 | 结果 | 验收 |
| --- | --- | --- |
| 三副本队列原型 | 独立 Stream 端口，`ENQUEUE`、`TAKE`、`ACK`、租约重投，换主后同 ID 重试 | [native_test.go](../../tests/integration/stream/native_test.go) |
| NATS 兼容入口 | 预置 WorkQueue 和 durable pull consumer，`PublishMsg`、`Fetch`、`AckSync`，`Nats-Msg-Id` 去重 | [nats_test.go](../../tests/integration/stream/nats_test.go) |
| 日志回收与快照恢复 | 提交 `TrimPrefix(C)` 后落盘快照并删除旧段，落后副本追到 `T` 才服务，按磁盘预算准入 | [retention_test.go](../../tests/integration/stream/retention_test.go) |
| 回执保留窗口 | 入队和 ACK 回执各有时间窗与条数上限，淘汰时间随日志复制，兼容旧快照 | [receipts_test.go](../../tests/integration/stream/receipts_test.go) |
| 分区合批提交 | 入队、ACK 和租约共用一个多记录批次，读正文不阻塞写入。16 连接发布吞吐从约 2.4k 提升到约 6.7k msg/s | [batch_test.go](../../tests/integration/stream/batch_test.go) · [STREAM-001](issues/STREAM-001-single-proposal.md) |
| 租约复制时钟 | 租约到期改用复制时钟，墙钟跳变和节点间偏差不影响到期和重投 | [lease_clock_test.go](../../tests/integration/stream/lease_clock_test.go) · [STREAM-002](issues/STREAM-002-lease-wall-clock.md) |
| NATS 换主发现 | `INFO` 公布所有 voter 地址，follower 回复错误后断开，`nats.go` 默认重连到新 leader | [nats_failover_test.go](../../tests/integration/stream/nats_failover_test.go) · [STREAM-004](issues/STREAM-004-nats-leader-discovery.md) |
| 后台构建快照 | 快照编码、写入、校验和同步移到后台线程。10 万条积压时分区线程阻塞从 321 ms 降到 6 ms | [compaction_test.go](../../tests/integration/stream/compaction_test.go) · [STREAM-003](issues/STREAM-003-sync-compaction.md) |
| 消费控制 | NACK、按尝试次数退避的重投延迟、Failed 终态和分页读取，NATS 的 `-NAK`、`NakWithDelay`、`+WPI`、`+TERM`。重试策略可配置，旧日志按原行为回放 | [consumer_test.go](../../tests/integration/stream/consumer_test.go) · [消费控制](todos/consumer-control.md) |
| 静态多分区 | `--stream_partitions=N` 在一个进程打开 N 个独立队列组，Raft、Stream 端口共享并按分区分发，各分区独立选主和恢复 | [partitions_test.go](../../tests/integration/stream/partitions_test.go) · [多分区](todos/multi-partition.md) |
| 慢连接隔离 | 客户端停止读取后，服务端在 3 s 发送期限内重置该连接，健康连接照常领取和确认。被断开连接的租约到期后重投 | [backpressure_test.go](../../tests/integration/stream/backpressure_test.go) |

## 下一步

[多分区控制面](todos/multi-partition.md)：队列首分区已持久化 slot 归属，支持在线迁槽、跨组拉取和按签发组确认。下一项是按 broker 动态分配分区成员。

## 后续模块

| 模块 | 担忧 | 对应测试 |
| --- | --- | --- |
| [Folly follower 异步追加](todos/follower-async-append.md) | 迟到的 I/O 完成推进了错误的持久位置 | 可控 I/O 单测注入短写、同步失败和旧任期完成。合批后先确认 follower 追加是瓶颈再实施。 |
| [多分区控制面](todos/multi-partition.md) | 控制器换主时重复建组，旧路由继续引流 | 在分区创建和切换期间终止 controller。重放相同请求后核对组身份和路由代次，并验证其他分区继续处理请求。 |
| 副本管理与均衡 | 追赶中的副本升票导致多数派失效 | 单测成员变更前置条件。进程测试暂停 learner 追赶并故障一个旧 voter，检查在追平之前保留原投票配置。 |
| [性能验收](todos/performance.md) | 吞吐提高但尾延迟、积压或恢复时间恶化 | 在同机、同三副本持久确认条件下与 Go JetStream 配对。记录确认速率、P99、积压和换主恢复时长。 |
| [TLS](todos/tls.md)（优先级最低，用 Folly I/O 配套 TLS） | 明文监听暴露凭据，握手占满连接名额 | 实际 TLS 连接覆盖证书失败、认证失败和拆包。握手超时和未认证连接数计入限额。 |

[故障注入与复现](implementation.md#单元和进程测试) · [性能口径](implementation.md#性能验收)
