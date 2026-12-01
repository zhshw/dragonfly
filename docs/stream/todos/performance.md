# 性能验收

在同一台机器、同样的三副本持久确认条件下，对比 Dragonfly Stream 和 Go JetStream。口径见 [implementation.md](../implementation.md#性能验收)，本文只列要跑的组合和要记录的数据。

## 现有数据

ubuntu-bj，Debug 构建，单机三副本，loopback：

| 场景 | 结果 | 来源 |
| --- | --- | --- |
| 16 连接 NATS 发布 | 约 6.7k 到 8.3k msg/s，P99 7 到 13 ms | `TestNATSBatchedCommits` |
| 10 万条积压时回收快照 | 分区线程阻塞约 6 ms | `TestCompactionBlockingWithBacklog` |

这些是 Debug 构建上的功能测试顺带测的，不能拿来和 Go 对比。

## 准备

- [ ] **Release 构建。** 用 `WITH_RAFT_FOLLY=ON` 的 Release 二进制，记录编译选项和提交号。
- [ ] **Go 对照组。** nats-server `57756b1`，三节点 R3，文件存储，WorkQueue 保留，durable pull consumer。分两组：`sync: always`（与 Dragonfly 的持久语义一致）和默认同步配置（只用来说明代价）。
- [ ] **压测客户端。** 两边都用 `nats.go`，同一个程序，只换地址。生产侧用 `PublishAsync` 加在途上限，消费侧用 `Fetch` 加 `AckSync`。
- [ ] **环境记录。** CPU、内核、磁盘型号和 fsync 延迟，每轮前用 `fio` 测一次 4 KiB 同步写延迟。

## 测试组合

| 负载 | 消息大小 | 连接数 | 指标 |
| --- | --- | --- | --- |
| 串行发布 | 128 B | 1 | 每条确认延迟 P50/P99 |
| 并发发布 | 128 B、4 KiB | 16、64 | 确认吞吐、P99、每次 fsync 覆盖的消息数 |
| 端到端 | 128 B、4 KiB | 16 生产 + 16 消费 | 完成任务数/s、P99、稳态积压 |
| 大消息冷积压 | 256 KiB | 4 生产 + 4 消费 | 吞吐、磁盘读写字节、RSS |
| 换主 | 128 B | 16 + 16 | 杀掉 leader 到首个成功确认的时长，期间失败和重试次数 |
| 多分区 | 128 B | 64 生产 + 64 消费 | 1、4、8 分区的总吞吐和 P99。单分区结果与 slot 路由前对比 |

每个组合跑 3 轮，每轮至少 60 s，去掉前 10 s 预热。

## 清单

- [ ] **压测工具。** 放在 `tests/integration/stream/bench`，输出 CSV，列与上表一致。
- [ ] **服务端统计。** INFO 增加累计提交批次数、fsync 次数和合批记录数，压测前后各取一次求差。
- [ ] **跑完对照表。** 结果写入本文，附两边的二进制版本和配置文件。
- [ ] **分析差距。** 每项落后超过 20% 的组合，用 trace 定位是合批、follower 追加、正文读取还是客户端解析，并在 [issues](../issues/README.md) 里记一条。follower 追加的瓶颈对应 [Folly follower 异步追加](follower-async-append.md)。
