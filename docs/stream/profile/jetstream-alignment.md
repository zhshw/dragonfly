# Stream 与 Go JetStream：纯发布路径对齐

以压测二进制对应的 JetStream `57756b1ed90948137f658a9991923278c41cebb8` 为准。这里对齐的是复制快路径，不是重写 JetStream，也不改变 Stream 的严格持久化承诺。

## 源码对照

| 阶段 | Go JetStream | Dragonfly Stream |
| --- | --- | --- |
| 受理与封批 | `Propose` 入队；Raft leader drain 当前已有的提案，按字节数和条数封批，不等上一批提交或应用，也不定时等待凑批。 [提案](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/raft.go#L1030) · [leader 循环](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/raft.go#L3727) | 深度 1 的基线要求前批应用、日志尾等于 HW、没有日志 I/O 在途，才追加下一批。实验版只放开纯发布的前批屏障；它没改底层复制或每批持久化次数。 [Queue::Drive](../../../src/server/stream/queue_node.cc) |
| 发送与回报 | leader 把批次写入本地 WAL 后主动发 append；follower 的 WAL 追加成功后直接回传该位置。正常 append 的 ACK 与补追日志的进度回报走不同路径。 [leader 发送](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/raft.go#L5754) · [follower 写入](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/raft.go#L5280) · [follower 回报](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/raft.go#L5427) | follower 发 Fetch 取数据，持久化后用下一次 Fetch 的偏移回报。已有长轮询，leader WAL 写完就能唤醒已挂起的 Fetch，允许复制与 leader 同步重叠；但取数和回报都依赖 Fetch 循环。 [WAL 可读事件](../../../src/server/cluster/raft/quorum/fetch_replication.cc#L261) · [Fetch 处理](../../../src/server/cluster/raft/runtime/group.cc#L1050) |
| 严格持久化 | Stream/Consumer 的文件 WAL 使用 `SyncAlways`，消息块写完后调用 `Sync`；这两个组没有启用额外的 `PersistCommit`，不能把元数据组的配置算进去。复制 Stream 的正文存储可以依赖 WAL，采用 `SyncOnFlush`，在快照前补齐同步。 [组配置](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L4120) · [WAL 写后同步](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/filestore.go#L9130) · [正文存储配置](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/stream.go#L1120) | 正文在 Raft 日志中。严格追加要按顺序同步日志段和恢复标记，完成后才发布本地持久位置。恢复标记记录的是**本地可恢复日志边界**，不是多数提交索引，不能拿 Go 的 `commit.idx` 直接替换。 [严格追加](../../../src/server/cluster/raft/log/partition_log.cc#L647) · [恢复标记](../../../src/server/cluster/raft/log/log_files.cc#L160) |
| 提交与回包 | leader 根据成功响应推进多数提交，顺序将提交记录交给应用队列，Stream 应用消息后发送 PubAck。 [多数提交](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/raft.go#L4268) · [消息应用](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L6242) · [PubAck](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/stream.go#L7578) | 按 voter 位置计算 HW，队列顺序应用，再发 PubAck。同一套选举、复制水位和日志也服务 Redis Raft；Stream 不需要再实现一套共识。 [HW 计算](../../../src/server/cluster/raft/quorum/fetch_replication.cc#L170) · [队列提交](../../../src/server/stream/queue_node.cc) |

[严格刷盘的 tmpfs Trace](stage-analysis.md#严格刷盘与-tmpfs-控制)中，Stream 本批平均用 **0.831–0.903 ms**，Go 为 **0.175–0.180 ms**；按偏移配对的 Stream 批次中，仅「leader WAL 已写完 → follower 开始取本批」就平均花 **0.357–0.397 ms**。后段「follower 收到 → 下一次 Fetch 报告」平均 **0.248–0.277 ms**，含本地追加与同步，不能全算作传输开销。取数、回报和本地同步有重叠，不能将这些均值直接相加当成预测收益。Go 在该窗口平均每批 **2.31** 条，Stream **7.77–7.79** 条；该差距不是 Go 单批更大造成的。NVMe 上只增加 Stream 在途深度反而减小批密度并使吞吐下降，见[深度实测](stage-analysis.md#发布深度实测)。

## 最小实现与验证顺序

1. **先做一个仍沿用 Fetch 取数的对照：严格持久化完成后直接回报。** 在共用 `RaftGroup`/quorum 层做，原型只给静态 Stream 组显式启用。发送仅发生于本地 WAL 和恢复标记都完成之后，不等待 apply 或准备下一次 Fetch；leader 验证组、当前 leader 任期、voter 身份和已发出的匹配前缀后，更新同一份副本进度。不允许回报未发送、非连续、被截断或已换任期的尾部；如果回报先于 leader 自己发布该批持久边界，只允许在本地边界覆盖后计入，且须重新验证。不改 Fetch 的选举联络、补追和快照职责。失败时下一次 Fetch 仍会报告同一个位置，重复回报不能重复计票。
2. **单独去掉取数调度间隔，再评估是否值得做完整 push。** 若最慢的是 WAL 写好后没有已挂起的 Fetch，再测试稳定期由已对齐的 peer 会话直接接收 leader 推送的连续批次，完成本地持久化后沿用同一回报。数据发送以当前的 WAL 可读事件为起点，不等 leader 刷完两道同步；leader 自己仍需满足原有持久发布及提交条件。按 peer 限制在途字节，掉线、分歧、换主或段落后时退回现有 Fetch/FetchSnapshot 对齐共同前缀。同一 follower 同一刻只有一路能追加日志，第一版不推进 Redis 组或元数据组的协议改动。
3. **刷盘成本另做一个变量。** 保留 WAL→恢复标记的顺序，测试同一活跃段内多个连续批次共用一轮同步，再按持久前缀确认。不能用 `memory`、提前回 PubAck 或删除恢复标记来制造收益。仅在复制快路径的 A/B 独立有效后，才组合评估在途深度和刷盘批密度。

每步用同一 Release 版本的开关做配对基准：128 B、64 个同步发布者、16 连接、R3、客户端按 slot 直连、四分区 leader 配平 2/1/1。严格刷盘 tmpfs 用于看路径，最终以 NVMe 的吞吐和 PubAck P99 判断去留，同时记录 `WAL 可读→数据送达`、`follower 持久完成→leader 计票`、`HW→应用→回包` 以及每次同步覆盖的消息数。组数、持久化语义和发布深度都不跟着改。**若改动只降低某段 Trace 耗时，没有可重复的吞吐或尾延迟收益，不保留新的线上协议路径。**

故障验收至少覆盖旧任期或同偏移重放、重复/乱序回报、回报早于 leader 本地同步、follower 在两道同步之间失败、少数派不能成功、断线回退及快照重建后恢复、切主后同 ID 重试只产生一份正文。添加新消息前，先在已有 [`fetch_replication_test`](../../../src/server/cluster/raft/quorum/fetch_replication_test.cc) 中覆盖同一份水位的语义，再用真实三副本集成测试验证回包与恢复。不动消费组拓扑、租约与 ACK 语义。
