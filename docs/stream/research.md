# 源码调研

源码基线见[目录](README.md)。外部源码链接固定到相应提交，本地亦可在 Dragonfly 的同级 `kafka`、`redpanda` 和 `nats-server` 查看。

## Dragonfly 现状

| 能力 | 当前实现 | 队列侧所需改动 |
| --- | --- | --- |
| 复制与确认 | 每组独立选主，follower 通过 Fetch 带回其日志位置。默认 `flush` 下 HW 由多数 voter 的持久位置推进，SET 等本地应用后回复。 | 复用选票、日志修复、复制、HW 和提交等待。队列组固定使用持久确认。 |
| 应用 | `RaftGroup` 提供提交回调和应用驱动。`DataNodeImpl` 承载一个数据组，解释 SET effect 和 slot transfer，向 EngineShard 应用 KV。 | 添加队列状态机和版本化日志记录，队列状态由分区 owner 串行应用。 |
| 磁盘 | `PartitionLog` 已有分段、批次校验、恢复标记、offset 读取和快照传输。当前读取同步获得批次字节，索引常驻内存且按 batch 保存。 | 保留正文的提交区间，增加有界的消息查找和磁盘读。量化批次索引、消息状态索引和重放开销。 |
| 快照 | KV 快照位于已应用的 cut，包含 RDB 和迁槽状态，发布后回收此前的日志。 | 采用队列专用快照，证明完整的业务截断边界，保持未终结及保留窗口内的正文可取。 |
| 路由 | controller 元数据管理 Redis node、slot owner 和 data leader。`SlotDirectory` 限制一个 Redis node 属于一个数据组。`RaftGroup::Open` 给元数据和 KV 使用不同 topic。 | 队列分区有独立身份和路由。`RaftGroup` 增加队列 topic、目录和确认策略。后续引入多组 RPC 分发与队列目录。 |
| Redis Streams | `XADD` 已能将分配后的 ID 写入 journal。`XREADGROUP` 会维护组进度和 PEL，并通过现有 journal 表达变更。Raft 命令分发的业务路径只实现 GET 和 SET。 | 可借鉴 PEL 与阻塞唤醒。如需保留 Redis Streams 语义，要覆盖组创建、领取、重领、确认和裁剪的确定性复制及快照恢复。 |

[RaftGroup](../../src/server/cluster/raft/runtime/group.h) · [提交水位](../../src/server/cluster/raft/quorum/fetch_replication.cc#L170) · [数据节点](../../src/server/cluster/raft/runtime/data_node.cc#L391) · [日志](../../src/server/cluster/raft/log/partition_log.cc#L688) · [KV 快照](../../src/server/cluster/raft/runtime/data_snapshot.cc#L74) · [槽目录](../../src/server/cluster/raft/metadata/slot_directory.cc#L40) · [命令分发](../../src/server/main_service.cc#L1504) · [Streams journal](../../src/server/stream_family.cc#L3015)

## Kafka

- **消息日志。** `Partition.appendRecordsToLeader` 和 `maybeIncrementLeaderHW` 是普通分区的追加与可见边界。普通分区的 HW 由 ISR 进度推进，KRaft 负责元数据。读取通过 `ReplicaManager.fetchMessages` 决定立即回复或进入延迟 Fetch。`UnifiedLog.deleteOldSegments` 按保留规则删除段，并约束删除边界与 HW。可以复用这个设计思路，分别管理可读范围、追加批次及等待唤醒。 [Partition](https://github.com/apache/kafka/blob/5b648ca9cbeed3cebe553fba86c516b08bcaeb40/core/src/main/scala/kafka/cluster/Partition.scala#L1013) · [ReplicaManager](https://github.com/apache/kafka/blob/5b648ca9cbeed3cebe553fba86c516b08bcaeb40/core/src/main/scala/kafka/server/ReplicaManager.scala#L1665) · [UnifiedLog](https://github.com/apache/kafka/blob/5b648ca9cbeed3cebe553fba86c516b08bcaeb40/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java#L1874)
- **生产者。** 日志追加路径可识别重复 batch，并返回原 batch 的 offset。生产者状态有自己的快照。可以采用较小的接口，以分区内请求 ID 和有界保留窗口处理超时重试。 [重复 batch](https://github.com/apache/kafka/blob/5b648ca9cbeed3cebe553fba86c516b08bcaeb40/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java#L1259) · [生产者状态快照](https://github.com/apache/kafka/blob/5b648ca9cbeed3cebe553fba86c516b08bcaeb40/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java#L2333)
- **两种消费。** 普通消费组通过 `__consumer_offsets` 保存组进度，适合独立回放。Share Groups 的 `SharePartition` 管理 acquisition lock、逐条确认和投递次数，并通过 persister 更新 share group 状态。逐条 ACK 语义对工作队列更贴近。Dragonfly 首版可以让状态和消息共享一个组，从而用同一条已提交记录处理竞态。 [消费组](https://github.com/apache/kafka/blob/5b648ca9cbeed3cebe553fba86c516b08bcaeb40/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupCoordinatorService.java#L453) · [SharePartition 领取](https://github.com/apache/kafka/blob/5b648ca9cbeed3cebe553fba86c516b08bcaeb40/core/src/main/java/kafka/server/share/SharePartition.java#L749) · [状态持久化](https://github.com/apache/kafka/blob/5b648ca9cbeed3cebe553fba86c516b08bcaeb40/core/src/main/java/kafka/server/share/SharePartition.java#L2842)

## Redpanda

- **分区是运行单元。** `partition_manager::manage` 先打开 storage log，再创建 Raft group、登记分区和 group 两套索引，并启动分区状态机。Dragonfly 已有按组开日志与驱动的基础，可以从同类边界接入队列分区。进程内多分区还需要独立生命周期、请求分发、资源调度和领导权分布。 [partition_manager](https://github.com/redpanda-data/redpanda/blob/d99448713fc75ac2d5f25021287cc00ffd8e5851/src/v/cluster/partition_manager.cc#L299)
- **队列序号与 Raft offset。** 日志包含内部控制 batch，Redpanda 通过 offset translator 维护客户端可见 offset。Dragonfly 可以给消息单独分配序号，把 Raft offset 留给复制、索引和恢复。 `rm_stm` 展示了同分区维护幂等生产者状态的方式。 [Offset translator](https://github.com/redpanda-data/redpanda/blob/d99448713fc75ac2d5f25021287cc00ffd8e5851/src/v/storage/offset_translator.cc#L54) · [幂等追加](https://github.com/redpanda-data/redpanda/blob/d99448713fc75ac2d5f25021287cc00ffd8e5851/src/v/cluster/rm_stm.cc#L1135)
- **显式协调回收。** `log_eviction_stm` 把存储回收或 DeleteRecords 的边界交给 Raft 做 snapshot-and-truncate，Raft 再按当前可移除范围约束截断。Dragonfly 需要同样明确谁给出业务回收位置、谁验证安全截断。Redpanda 的 `quorum_ack` 与磁盘同步还受 write caching 路径影响，首版确认合同以 Dragonfly 自身的 `flush` 为准。 [Log eviction](https://github.com/redpanda-data/redpanda/blob/d99448713fc75ac2d5f25021287cc00ffd8e5851/src/v/cluster/log_eviction_stm.cc#L53) · [Raft 截断](https://github.com/redpanda-data/redpanda/blob/d99448713fc75ac2d5f25021287cc00ffd8e5851/src/v/raft/consensus.cc#L4379) · [追加批处理](https://github.com/redpanda-data/redpanda/blob/d99448713fc75ac2d5f25021287cc00ffd8e5851/src/v/raft/replicate_batcher.cc#L253)

## NATS JetStream

- **控制面、Stream 和 Consumer。** Meta Raft 保存 stream/consumer assignment。复制的 Stream 有数据 Raft 组，复制的 Consumer 可有独立 Raft 组，成员从 Stream 所在节点中选择。Consumer 的存储和副本数可以按配置选择。这个布局适合多个独立 durable consumer，同时增加了两种领导权和回收协调。 [Meta 与 Stream assignment](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L3817) · [Consumer group placement](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L12856)
- **按提交交付。** 部分复制路径把 delivery state 提案后暂存待发送消息，应用 `updateDeliveredOp` 时才向客户端发出。`updateAcks` 将 delivery sequence 和 stream sequence 写进 consumer proposal，应用 ACK 后再通知 Stream 更新保留状态。这给出了处理「领取后 leader 崩溃」以及「ACK 已提交但响应丢失」的参考。Dragonfly 选用每次领取独立 token，以记录顺序裁定 ACK 和重投。 [投递及 ACK 应用](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L9254) · [ACK 提案](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/consumer.go#L3239)
- **工作队列语义。** `WorkQueuePolicy` 根据确认决定消息是否可移除，`InterestPolicy` 根据相关消费者的确认决定，`LimitsPolicy` 按容量和时间限制。WorkQueue 的 consumer 有 ACK 策略和过滤重叠约束。配置里的 `AckWait`、`MaxDeliver`、`MaxAckPending` 和 `DiscardNew` 对应任务队列的租约、重试和背压。消息去重按 `Nats-Msg-Id` 和有界窗口处理，恢复时能从存储重建。 [保留策略](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/store.go#L150) · [Consumer 配置](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/consumer.go#L88) · [WorkQueue 约束](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/consumer.go#L1185) · [去重恢复](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/stream.go#L1655)
- **正文存储与共识 WAL。** JetStream 的 filestore 支持按序号读、删消息，并保存存储状态。较重的独立正文存储方案可以借鉴这一层，代价是应用写放大、镜像传输和联合恢复。应用层文件同步与 Raft WAL 确认分别检查。 [Filestore 写入](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/filestore.go#L5507) · [按序号读取](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/filestore.go#L9804)

## 架构选择

| 方案 | 适用场景 | 主要代价 |
| --- | --- | --- |
| Redis Streams 接入 Raft KV | 现有客户端依赖 Streams 命令，队列与 KV 一起按 slot 路由，积压能随现有 KV 存储和快照管理。 | 需要覆盖 Streams 的整套消费状态变更，包括阻塞消费、时间值、PEL 与迁槽。payload 仍随 KV 物化、快照及搬迁。 |
| 单分区 Raft 日志保存正文和消费状态 | 一组 worker 消费、磁盘积压、可接受租约重投和有界保留。 | 增加队列快照和索引。前缀回收受最早受保护消息限制，必须用容量上限和重试策略控制磁盘。 |
| 复制 WAL 加独立磁盘正文 | 需要独立压缩、长期积压、单条消息回收，或需要把可消费数据和复制历史的寿命解耦。 | 正文通常经过 WAL 和正文存储两次写入，需要完整的文件清单、提交边界及失败后联合恢复。 |
| 每个消费组独立复制 | 大规模 fan-out、消费组与消息分区有独立的扩缩容需求。 | 存储回收依赖多个消费组，必须定义他们失联、删除和落后时的语义。 |

首版采用单分区 Raft 日志，参考 JetStream 的工作队列语义和 Redpanda 的分区组织。等测试得到长尾任务对前缀回收的影响，再决定是否引入独立正文存储。需要长期回放和多个订阅方时，优先添加按 offset 的读契约与各组的进度存储，再评估逐条投递状态放在哪里。
