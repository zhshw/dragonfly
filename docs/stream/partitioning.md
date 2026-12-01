# 分区路由：slot 两级映射

本文说明三件事：NATS 分区设计的缺陷，slot 方案如何复用 Raft KV 已有的实现，以及能否对 nats.go 完全兼容。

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

## 结论

slot 两级映射是 NATS 一级哈希映射的推广。NATS 的七项缺陷都来自键到分区的关系直接依赖分区数，并且映射不受 Raft 保护。slot 方案把这层关系放进 controller 管理的 slot 表，复用 Raft KV 的 slot 目录、迁移状态机、镜像拉取 RPC 和 controller，只需新写回执镜像、排空放行、合并拉取和归属校验。nats.go 不用修改。

实施步骤见 [多分区控制面](todos/multi-partition.md)。
