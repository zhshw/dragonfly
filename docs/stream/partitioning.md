# 分区路由：slot 两级映射

本文说明三件事：NATS 分区设计的缺陷，slot 方案如何复用 Raft KV 已有的实现，以及能否对 nats.go 完全兼容。

## 原则

- **只有一套动态分区。** 分区的增减和迁移只通过 slot 表完成。不再引入按 subject 前缀绑定分区、按日期建组之类的第二套机制。按日期或其他维度组织消息，由业务写进路由键的 `{tag}`。
- **兼容 nats.go，不复刻 JetStream。** 目标是 nats.go 的现有调用不改即可工作。JetStream 的 `partition()` 映射写法也支持，但它只用来选路由键，分区仍由 slot 表决定，见下方 [partition() 映射](#partition-映射)。
- **性能不退化。** 单分区的入队、领取、ACK 路径与现在相同。多分区时每个分区的吞吐和延迟不低于单分区，见下方性能要求。

## 原理

slot 方案是两级映射，和 Redis Cluster 相同：

```text
路由键 --CRC16 & 16383--> slot (0..16383) --slot 表--> 分区（三副本 Raft 组）
```

- **第一级固定。** 键里有非空的 `{...}` 时取第一对花括号内的内容，否则取整个键。这一级永远不变，客户端也能自己算。
- **第二级可变。** slot 表有 16384 项，每项记录 `(partition, generation)`，由 controller 提交修改。扩缩分区、迁移热点只改其中几项。
- **前缀绑定。** 同一个 `{tag}` 的键落在同一个 slot，所以总在同一个分区，迁移时也一起移动。

路由键就是 Redis 的 key。NATS 发布取 `work.tasks.` 之后的 subject 后缀，没有后缀时取 `Nats-Msg-Id`。原生 Stream 协议在 ENQUEUE 里带路由键，缺省时取 `request_id`。

| 消息 | 路由键 | slot 取自 |
| --- | --- | --- |
| `PUB work.tasks.{order-42}.paid` | `{order-42}.paid` | `order-42` |
| `PUB work.tasks.{order-42}.shipped` | `{order-42}.shipped` | `order-42`，与上一条同 slot |
| `PUB work.tasks`，带 `Nats-Msg-Id: a1` | `a1` | `a1` |
| ENQUEUE，路由键 `user:{7}:mail` | `user:{7}:mail` | `7` |

## partition() 映射

NATS 的 `{{partition(N, i, j...)}}` 取 subject 第 i、j 个通配符 token，算 `FNV-1a % N` 得到分区号。这里保留写法，换掉计算：

```text
work.*.*  ->  work.{{partition(4,1)}}.{{wildcard(1)}}.{{wildcard(2)}}

第 1 个通配符 token --CRC16 & 16383--> slot --slot 表--> 分区 p
改写后的 subject：work.p.<token1>.<token2>
```

- **选出的 token 就是路由键。** 多个下标时按顺序拼接，和 NATS 一样。键里有 `{tag}` 时仍按 tag 算 slot。
- **N 只决定初始布局。** 建队列时把 16384 个 slot 均分给 N 个分区。之后增减分区、迁移热点都改 slot 表，映射配置不用改。
- **改写后的分区号取入队时的 slot 归属。** 消息落盘时的 subject 带当时的分区号。slot 迁到新分区后，新消息的 subject 带新分区号，旧消息保持原样。
- **按分区订阅也保序。** 客户端用 `work.2.>` 这类过滤只读一个分区时，迁移仍按排空规则：新分区要等原分区把该 slot 排空后才投递，同一个键不会被两个分区同时投递。迁移后这个键的新消息由订阅新分区的 consumer 收到，原分区的 consumer 不再收到它，这与 NATS 改映射后的行为相同。不按分区过滤、直接订阅 `work.>` 的 consumer 不受影响。
- **与 NATS 的差别。** 同一个键算出的分区号和 NATS 不同，因为哈希换成了 CRC16 加查表。分区号由服务端计算，客户端只看改写后的 subject，nats.go 不受影响。只有在客户端自己按 FNV-1a 预先算分区号的应用才需要调整。

这样 `partition()` 只是从 subject 里取路由键的一种写法，和 `{tag}`、`Nats-Msg-Id` 走同一张 slot 表，没有第二套分区机制。

## 比较口径

两种方案要在相同分区数下比较。全局有序、序号连续、`Nats-Expected-Last-Sequence` 只属于单个 stream，NATS 一分区就没有这些。slot 方案只有一个分区时也全都有。拿单个 stream 和多分区 slot 方案比，会把“分区”本身的代价误算成 slot 方案的缺点。

同理，以下几项不是两种方案的差别：

- **转发到 leader。** NATS 集群里非 leader 节点收到的发布，也要经集群路由转给 stream leader。slot 方案转给分区 leader，次数相同。
- **按分区单独运维。** 每个 stream 能单独备份、镜像、限额，这是运维工具的问题。slot 方案的每个分区也是一个独立 Raft 组，可以提供同样的工具。

## NATS 分区设计的缺陷

JetStream 没有分区。一个 stream 就是一个 Raft 组，横向扩展的做法是在账户里配置 subject 映射，例如把 `work.*` 映射到 `work.{{partition(4,1)}}.{{wildcard(1)}}`，再建 `WORK-0` 到 `WORK-3` 四个 stream 分别绑定 `work.0.>` 到 `work.3.>`。服务端对指定 token 算 FNV-1a 哈希，对分区数取模，改写 subject。 [partition 映射](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/subject_transform.go#L276) · [哈希取模](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/subject_transform.go#L476) · [stream subject 不能重叠](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L1239)

这是一级映射：`键 -> hash % N -> 分区`。相当于 slot 表固定为 `slot % N`，并且不允许修改。由此产生以下缺陷：

1. **分区数不能改。** 键到分区的关系直接依赖 N。4 个分区扩到 5 个，约 80% 的键换分区。只能停发、重配映射、新建 stream。
2. **不能只移动一部分键。** 映射是整体的，热点键所在的分区无法单独拆出去。
3. **改映射后去重失效。** `Nats-Msg-Id` 只在一个 stream 的去重表里查。改映射后同一个 ID 落到另一个 stream，会再入队一次。 [去重表](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/stream.go#L5697)
4. **改映射后乱序。** 同一个键的旧消息还在旧 stream 积压，新消息进新 stream，两边的 consumer 各自投递。要保序只能在应用层先停发，等旧 stream 排空再切。
5. **消费端要感知分区。** 每个 worker 要知道有几个 stream、自己读哪几个。分区变化时由应用协调 worker，服务端不参与。
6. **序号和条件发布按 stream 独立。** 四个 stream 各有一套序号，`Nats-Expected-Last-Subject-Sequence` 只在各自 stream 内成立。改映射后，同一个 subject 的前后序号分在两个 stream，条件发布在切换点失效。
7. **映射是账户配置，不受 Raft 保护。** 映射变更不经过 stream 的 meta 记录，没有 generation，无法和数据迁移做成一个原子步骤。

## slot 方案如何复用 Raft KV

Raft KV 已经实现了 slot 表、迁移状态机和 controller。队列分区复用这些，只替换迁移时搬的数据。

| Raft KV 已有 | 位置 | 队列怎么用 |
| --- | --- | --- |
| 16384 个 slot，`(group, generation)` 归属，区间压缩 | [SlotDirectory](../../src/server/cluster/raft/metadata/slot_directory.h) | 直接复用，group 就是队列分区 |
| `DataGroupRecord`：组 ID 和成员 | [slot_records.h](../../src/server/cluster/raft/protocol/slot_records.h) | 队列分区组用同一条记录，多加一个组类型字段 |
| `SlotAssignmentRecord`：带 expected_group 和 expected_generation 的 CAS | 同上 | 直接复用 |
| `GroupLeaderRecord`：controller 用 `DescribeQuorum` 探测各组 leader 并提交 | [controller.cc](../../src/server/cluster/raft/runtime/controller.cc) | 直接复用，NATS 入口和原生协议据此转发 |
| broker 注册和心跳，按名字登记各监听端口 | [broker_control.h](../../src/server/cluster/raft/metadata/broker_control.h) | 加 `STREAM` 和 `NATS` 两个端口名 |
| 数据节点以 observer 跟随元数据日志 | [data_node.cc](../../src/server/cluster/raft/runtime/data_node.cc) | 队列节点同样跟随，按分配打开分区组 |
| `ctl:req:<id>` 幂等管理请求 | [admin_command.cc](../../src/server/cluster/raft/runtime/admin_command.cc) | 加创建队列和迁移 slot 的请求，controller 换主后重放不重复执行 |
| `SlotMigrationRecord`：preparing、frozen、cutover 三阶段，source_finished 和 target_finished | [slot_migration.h](../../src/server/cluster/raft/metadata/slot_migration.h) | 直接复用，再加一个 `source_drained` 标记 |
| `SlotTransferRecord`：Freeze、SourceChunk、Seal、TargetChunk、Install、Finish、Cancel | [slot_transfer_state.h](../../src/server/cluster/raft/data/slot_transfer_state.h) | 同一套阶段，chunk 内容换成队列回执 |
| `FetchSlotImage` RPC：目标组按位置分块拉取源组镜像 | [slot_migration_driver.h](../../src/server/cluster/raft/runtime/slot_migration_driver.h) | 同一个 RPC，镜像内容换成回执 |
| 多组共用一个 Raft 端口，按分区分发 | [partition_rpc.h](../../src/server/stream/partition_rpc.h) | 已在静态多分区中实现 |

**需要新写的部分：**

- **每个队列一张 slot 表。** KV 整个集群只有一张 slot 表，并要求一个 Redis node 只属于一个数据组。队列按队列 ID 各存一张表，一个节点可以同时是多个分区组的成员。表的结构和 CAS 规则不变。

- **镜像内容。** KV 的镜像是 slot 内全部 key 的 RDB。队列的镜像只有该 slot 的入队回执，以及该 slot 内各 subject 的最后序号，用于 `Nats-Expected-Last-Subject-Sequence`。已入队的消息不搬。
- **排空和放行。** KV 在 cutover 后目标组立刻开放读写。队列在 cutover 后目标分区先只入队、不投递，等源分区把这个 slot 的消息全部处理完，提交 `Drained`，controller 记下 `source_drained`，目标分区再开始投递。源分区按 slot 统计未处理完的消息数，归零即可提交 `Drained`。
- **服务端合并拉取。** `Fetch` 要从多个分区取消息，按分区轮转，并处理长轮询的等待和唤醒。
- **入队校验归属。** 分区只接受自己拥有的 slot 的入队，否则返回带新归属的 `MOVED`。原生协议客户端据此改连。NATS 入口在服务端转发。

迁移 slot s 从分区 P 到 Q 的完整步骤：

| 步骤 | KV 已有 | 队列的差别 |
| --- | --- | --- |
| 1. P 提交 Freeze | 冻结期间该 slot 的读写返回 `TRYAGAIN` | 只拒绝入队，领取和 ACK 照常 |
| 2. Q 拉取镜像并提交 Install | 镜像是 RDB | 镜像是回执和 subject 最后序号 |
| 3. controller 提交 cutover | 归属改为 `(Q, gen+1)` | 相同。Q 开始接受入队，暂不投递 |
| 4. P 提交 Drained | 无 | P 中 s 的消息全部处理完后提交 |
| 5. Q 开始投递 | 无 | 看到 `source_drained` 后开始 |
| 6. 双方提交 Finish | 清理源数据 | P 删除 s 的回执 |

## 能否完全兼容 nats.go

能。nats.go 只看 subject、reply、header 和 JetStream API 的 JSON，不知道服务端有几个 Raft 组。

**分区数为 1 时**，所有 slot 指向同一个分区，行为与原生 JetStream 一个 stream 完全相同。

**分区数大于 1 时**，逐项对照：

| nats.go 用法 | 服务端处理 | 与原生 JetStream |
| --- | --- | --- |
| `Publish`、`PublishMsg` | 按路由键找分区，转给分区 leader，返回 `PubAck` | 相同 |
| `Nats-Msg-Id` 去重 | 回执在键所在分区，迁移时随 slot 搬 | 相同，迁移时仍有效，原生改映射时失效 |
| `Nats-Expected-Last-Subject-Sequence` | 一个 subject 只属于一个 slot，由该分区判断，迁移时随 slot 搬 | 相同 |
| `PubAck.Sequence`、`MsgMetadata.Sequence.Stream` | `(partition << 48) + 分区内序号`，分区 0 与单分区一致 | 单调但不连续 |
| `GetMsg(seq)` | 按序号高位转给分区 | 相同 |
| `GetLastMsg(subject)` | 转给 subject 所在分区 | 相同 |
| `Fetch`、`Ack`、`Nak`、`NakWithDelay`、`InProgress`、`Term` | 服务端合并各分区，回执 subject 带分区号，按它转回 | 相同 |
| `MaxDeliver`、`AckWait`、`MaxAckPending` | 各分区执行同一套策略，`MaxAckPending` 按分区平分或集中计数 | 相同 |
| `StreamInfo`、`ConsumerInfo` | 汇总各分区 | 相同 |
| 同一 subject 内的投递顺序 | subject 属于一个 slot，分区内按序号投递，迁移时排空后再切 | 相同 |
| 整个 stream 的投递顺序 | 各分区独立投递 | 不同 |
| `Nats-Expected-Last-Sequence` | 依赖整个 stream 的最后序号 | 不同 |

只有表中最后两行和序号连续这三项是 stream 级的全局属性，多分区时不提供。这三项 NATS 自己分区后同样不提供：`WORK-0` 到 `WORK-3` 各有序号，没有跨 stream 的顺序和条件发布。所以结论是：

- 不分区时完全兼容。
- 分区后，NATS 分区方案能提供的语义 slot 方案全部提供，并且迁移时去重、条件发布和 subject 内顺序都不失效。
- 需要整个 stream 全局顺序的应用只能用一个分区，在 NATS 里也只能用一个 stream。

## 代价与限制

- **服务端实现量。** slot 表、迁移状态机、回执镜像、排空放行、合并拉取和归属校验都在服务端完成。NATS 把分区分配和迁移交给应用，服务端只改写 subject。
- **迁移等待。** 迁移保序要求目标分区等源分区排空这个 slot。最坏情况下，等待时间约为源分区里最老那条消息剩下的重试时间，即 `max_attempts × (lease_ms + backoff)`。入队不停，只有冻结到切换之间返回 `TRYAGAIN`。不想等时，可以把未处理完的正文复制到目标分区先投递，这要搬正文并处理在途租约，作为后续选项。
- **顺序的含义。** 保证的是同一 slot 内的投递顺序，与单分区相同。多个 worker 并发处理时，处理完成的先后不受保证。需要按键串行处理时，要限制每个 tag 同时只有一条在途，单分区也一样。
- **热点 tag 拆不开。** 一个 `{tag}` 只能在一个 slot，和 Redis 相同。由使用方选择标签粒度。
- **迁移前要启用回执窗口。** 否则要搬的回执没有上限。
- **尚未实现。** 以上是设计。转发延迟、合并拉取的公平性、迁移各步的故障恢复都还没有实现和测试，验收项见 [多分区控制面](todos/multi-partition.md)。NATS 的映射方式已在生产中使用。

## 性能要求

slot 路由加在请求路径上的开销必须是常数级，并且在单分区时为零。

| 环节 | 要求 |
| --- | --- |
| 算 slot | 每条消息一次 CRC16，与 Redis 相同，只在入口算一次。单分区时跳过。 |
| 查 slot 表 | 入口持有只读的分区快照，按数组下标查表，不加锁，不跨线程。slot 表变更时整体替换快照。 |
| 分区内校验归属 | 状态机按 slot 下标查自己拥有的位图，O(1)。 |
| 转发 | leader 在本节点时零转发，直接投到分区执行器。不在本节点时转一次，与 NATS 非 leader 节点转给 stream leader 相同。 |
| 合并拉取 | 优先从本节点领导的分区取，够数即返回，不等待其他分区。不够时才向其他分区 leader 发请求。 |
| 合批 | 每个分区独立合批和 fsync，分区之间不共享锁或队列。 |
| 迁移 | 只有被迁移的 slot 在冻结期间返回 `TRYAGAIN`，其他 slot 和其他分区不受影响。 |

验收口径：同一台机器、同样的三副本持久确认，单分区的发布和端到端结果与实现 slot 路由之前相差不超过 3%。N 个分区时，leader 均匀分布的总吞吐接近单分区的 N 倍，直到受限于磁盘或 CPU。测试组合沿用 [性能验收](todos/performance.md)，另加多分区一列。

## 结论

slot 两级映射是 NATS 一级哈希映射的推广。NATS 的七项缺陷都来自键到分区的关系直接依赖分区数，并且映射不受 Raft 保护。slot 方案把这层关系放进 controller 管理的 slot 表，复用 Raft KV 的 slot 目录、迁移状态机、镜像拉取 RPC 和 controller，只需新写回执镜像、排空放行、合并拉取和归属校验。nats.go 不用修改。

实施步骤见 [多分区控制面](todos/multi-partition.md)。
