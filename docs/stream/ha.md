# 高可用设计与 Go JetStream 对照

Go NATS Server 的 JetStream 用独立的 Raft 组管理集群目录、持久 Stream，以及需要复制的 Consumer。它提供了已运行的发布确认、消费恢复和副本追赶路径。Dragonfly 首版把一个工作队列分区的正文和消费状态放在同一个 Raft 组。两种组边界下都需要分别校验角色、提交、应用和可读正文。

## NATS Go 的故障链

| 环节 | Go JetStream | Dragonfly 采用的规则 |
| --- | --- | --- |
| 放置与组身份 | Meta Raft 应用 Stream、Consumer assignment。Stream 根据副本数、节点状态、容量和 placement tags 选 peer，Consumer 组从 Stream 的可用成员中选择。 [Meta 应用](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L3817) · [放置](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L11109) · [Consumer 分配](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L12856) | 三个不同故障域，每个分区独立投票。静态原型核对三个成员的持久标识和配置。引入目录后，由控制组提交期望布局，组内成员变更仍由分区 Raft 提交。 |
| 接收与 PubAck | Stream leader 检查输入、配额、去重后提出消息。Raft 提交队列驱动 `applyStreamEntries`，后续消息存储与发布响应由应用层处理。已知重复请求可以返回原 sequence。切主时清掉只有提案态的去重条目，保留有已分配序号的条目。 [发布入口](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L13609) · [应用](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L5730) · [去重状态切换](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L6362) | 多数副本持久化、当前 leader 本地应用后返回成功。区分本 term 预留中的 request ID 与已提交去重索引。新 leader 从已提交状态恢复原 ID。 |
| 领取与恢复 | 复制投递可先缓存待发送消息，Consumer 应用 delivery update 后才交付。Consumer leader 切换时撤销旧订阅、处理中的回复和临时定时器，从 ConsumerStore 恢复交付位置、ACK floor、pending 和重投状态。 [投递应用](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L9254) · [角色切换](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/consumer.go#L1672) · [恢复状态](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/consumer.go#L3544) | TAKE 经持久 Lease 提交后才能发送。换主任期变更取消原 owner 的本地等待及未发送结果，已提交的租约和 token 可由新 leader 恢复。客户端重发连接级 TAKE。 |
| ACK 与释放正文 | Consumer 把 ACK 提案。应用时更新 ConsumerStore，发可选 ACK 回执。在 WorkQueue/Interest 下再通知 Stream 处理正文回收。Stream leader 按保留规则提交删除，代码处理 ACK 先于当前副本正文到达的 pre-ack。 [ACK 提案](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/consumer.go#L3239) · [提交后回执](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L9413) · [Stream 回收](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/stream.go#L9420) | 复制 ACK 后把消息标记为终结并保存回执。分区内用同一顺序处理 ACK、超时与重投。物理删除还有独立的截断及快照验证。 |
| 失去多数派 | Raft 跟踪 peer 最近联系和本任期响应。消费组在退位时可发 quorum-lost 通知。Raft WAL 的同步由文件存储配置控制，联系计数只反映 quorum 活性。 [Quorum](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/raft.go#L3847) · [本任期响应](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/raft.go#L4294) · [WAL 配置](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L4120) | 采用 Dragonfly 的 flush 合同，以持久位置推进 HW。没有多数派时停止成功回复及新交付。明确区分没有发起提交和可能已追加的结果。 |
| Snapshot 后补正文 | Stream raft snapshot 带 StreamState 等业务状态。落后副本根据序号和 `MinApplied` 通过单独的同步请求拉正文和删除信息。需要追赶时暂停应用，已经当选的节点可以先退位。 [请求范围](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L13745) · [快照恢复](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L14067) · [发送端](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L14885) | 正文位于本组保留的 Raft 尾部，副本用已有 Fetch 从 C 拉日志。安装后需应用达到 T、排除缺失正文，再标为业务就绪。未来引入独立文件存储时，可借鉴按消息范围的补传。 |

## 分区的服务门槛

1. **识别角色。** 当选时关闭上一任期的服务世代。等待当前任期建立提交水位、已知提交范围完成应用，并校验配置身份以及快照的恢复门槛 T。
2. **验证恢复。** 本地可达的持久记录若已覆盖 T，先完成回放。若缺失所需记录、索引无法定位受保护正文或磁盘失败，退出业务服务并隔离故障，当前 leader 退位，由健康节点接管。故障期间可通过 INFO 暴露具体原因。
3. **处理本地状态。** 仅恢复已经提交的租约、回执和去重状态。释放原 term 的查询、等待者、响应缓存和定时器。重建租约和重试定时器。连接返回带 term 的重新发现指示或按未知结果处理。
4. **重新开放。** 绑定当前 term 成功路径。业务成功响应需要提交及应用进度，INFO 可提供带来源的候选地址与诊断状态。切换期间客户端在种子间发现，并带原 request ID 或 token 重试。

R3 中任意一个故障域失效后，另两票可提交，未完成的读写需要经历切换和重试。只剩一票时暂停分区业务成功路径。控制目录与队列分区分别计算多数。控制面后续支持目录变更时，现有分区持有已经提交的分配及策略，控制组暂时不可用会停止创建和迁移等变更，健康的数据组可继续按现有分配服务。撤销分配前先让该分区提交停写或关闭，避免过期目录继续在旧组受理流量。

## 副本更换与故障验收

借鉴 JetStream 对追赶状态和目标 quorum 的检查。先接入 learner，再验证它的持久进度、恢复门槛和正文可读性。等组内成员变更生效后再移除旧 voter，整个过程检查可用多数及故障域。如果剩余 voter 已经失去多数，优先恢复原 voter 和其存储。 [JetStream 追赶与成员判断](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L13957) · [慢副本扩容测试](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster_2_test.go#L9181)

从 Go 测试迁移故障触发点，并用 Dragonfly 的用户可见合同重写断言。

| Go 测试 | Dragonfly 要验证 |
| --- | --- |
| [DuplicateMsgIdsOnCatchupAndLeaderTakeover](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster_2_test.go#L5401) | 追赶的节点成为 leader 后，重试已确认的请求仍拿到原序号。没有提交的预留去重项可以重试。 |
| [DoubleAckRedelivery](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster_4_test.go#L1004) | 并发批量取件和重复 ACK 下，在提交前后分别切主，只有有效 token 能终结当前尝试，确认回执按窗口重放。 |
| [StreamLeaderStepsDownIfSnapshotCatchupRequired](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster_3_test.go#L10054) | Raft 角色已是 leader 但恢复条件未满足时，保持业务关闭。缺少有效的本地尾部时退位恢复，避免返回空队列或丢失正文。 |
| [DesyncAfterPublishToLeaderWithoutQuorum](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster_4_test.go#L3959) | 隔离原 leader，待决追加不能产生成功或交付。恢复 quorum 后，新 leader 的已提交序号和各副本内容一致。 |

在本地 Go JetStream `57756b1` 上运行了上述四个用例、慢副本扩容 `ScaleUpOfflinePeerPreservesQuorum` 及三副本 ACK 后通知正文回收 `StreamAckMsgR3SignalsRemovedMsg`，六项均通过。 `DoubleAckRedelivery` 在切换期间记录了 ACK 请求超时，测试经过重试后通过。测试验证的是 Go 参考实现的故障语义。

这套设计的主要取舍是合并数据与消费可用性。单组可以用一条已提交序列完成终结、租约栅栏和回收条件。需要多个 durable 订阅、独立的消费状态扩缩容或独立恢复时，再考虑采用 JetStream 分离 Stream/Consumer 组的布局。 [分区语义](design.md) · [存储边界](storage.md) · [实施与验收](implementation.md)
