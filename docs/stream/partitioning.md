# 分区路由：NATS 做法与 slot 兼容方案

本文比较两种把一个队列拆到多个 Raft 组的方式，并说明 slot 方案能否对 nats.go 保持兼容。结论在最后一节。

## 路由键

路由键就是 Redis 的 key。消息带一个键，按 Redis Cluster 规则算 slot：键里有非空的 `{...}` 时只取第一对花括号内的内容，否则取整个键，再算 `CRC16 & 16383`。slot 表把 slot 映射到分区，分区就是一个三副本 Raft 组。

| 消息 | 路由键 | slot 取自 |
| --- | --- | --- |
| NATS `PUB work.tasks.{order-42}.paid` | `{order-42}.paid` | `order-42` |
| NATS `PUB work.tasks.{order-42}.shipped` | `{order-42}.shipped` | `order-42`，与上一条同 slot |
| NATS `PUB work.tasks`，带 `Nats-Msg-Id: a1` | `a1` | `a1` |
| Stream `ENQUEUE`，带路由键 `user:{7}:mail` | `user:{7}:mail` | `7` |
| 没有路由键 | 无 | 在本节点领导的分区之间轮转 |

这和 Redis 的前缀 key 用法一样：业务把要放在一起的消息放进同一个 `{tag}`，同一个 tag 一定进同一个分区，迁移时也一起移动。

## NATS 的做法

JetStream 没有分区概念。一个 stream 就是一个 Raft 组，横向扩展靠多个 stream 加 subject 映射。

1. **subject 映射。** 账户里配置映射，例如 `work.*` 映射到 `work.{{partition(4,1)}}.{{wildcard(1)}}`。服务端用 FNV-1a 对指定 token 求哈希，再对分区数取模，把消息改写到 `work.0.*` 到 `work.3.*`。 [partition 映射](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/subject_transform.go#L276) · [哈希取模](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/subject_transform.go#L476)
2. **每个分区一个 stream。** 建 `WORK-0` 到 `WORK-3`，各自绑定 `work.0.>` 到 `work.3.>`。meta 组检查 stream 之间的 subject 不能重叠。 [重叠检查](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L1239)
3. **消费端自己分配。** 每个 worker 订阅一部分 stream 的 consumer。分区数、哪个 worker 读哪个分区，由应用自己管理，服务端不感知。
4. **去重按 stream。** `Nats-Msg-Id` 只在一个 stream 的 `duplicate_window` 内去重。 [去重表](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/stream.go#L5697)

**优点：**
- 服务端改动少。映射只是 subject 改写，stream 照常工作。
- 每个分区是普通 stream，监控、限额、镜像、备份都能单独用。
- 路由对客户端透明，发布端只需发到 `work.*`。

**缺点：**
- 分区数写死在映射里。改分区数会改变 `hash % N` 的结果，几乎所有键都换了分区。
- 改映射时已入队的消息不动，去重表不跟着走。同一个 `Nats-Msg-Id` 在改映射前后落到不同 stream，会入队两次。
- 改映射后同一个键的新消息进新 stream，旧 stream 里还有积压，两边的 consumer 各自投递，这个键的顺序会错乱。要保序只能在应用层先停发、等旧 stream 排空再切。
- 不能只移动一部分键。热点只能靠重新配置整个映射来分散。
- 消费者要知道有几个分区并分别订阅，分区变化时要协调 worker。

## slot 兼容方案

一个逻辑队列，后面是 N 个分区组和一张 16384 项的 slot 表。slot 表由 controller 管理，沿用 Raft KV 的 `SlotAssignmentRecord`、generation 和迁移状态机。

**优点：**
- **能只搬一部分。** 改分区数或迁移热点只动选中的 slot，其他 slot 的归属不变。NATS 的取模做不到。
- **迁移时去重不失效。** 迁移 slot 时把它的入队回执一起搬到新分区，同一个 `Nats-Msg-Id` 重试会在新分区查到原序号。这是 NATS 映射方式缺的一环。
- **迁移量小且保序。** KV 迁槽要搬整份数据，队列只搬回执，条数有 `--stream_max_enqueue_receipts` 上限。已入队的消息留在原分区消费完，新分区等它排空后再投递这个 slot，同一 tag 的投递顺序不变。
- **前缀绑定。** 同一个 `{tag}` 固定在同一分区，分区内按序号投递。Redis 用户熟悉这个规则，客户端也能自己算出 slot。
- **消费者不感知分区。** worker 拉取的是逻辑队列，服务端合并各分区。

**缺点：**
- 服务端更复杂：slot 表、迁移状态机、回执导入，以及 NATS 入口的转发和合并。
- 热点 tag 拆不开，这一点和 Redis 一样。
- 迁移要保持顺序，新分区必须等原分区把这个 slot 排空后才开始投递，慢消费者会拖长迁移。
- 迁移前必须启用回执窗口，否则要搬的回执没有上限。

## 能否对 nats.go 兼容

能。nats.go 只看 subject、reply 和 JetStream API 的 JSON，不知道服务端有几个 Raft 组。

| nats.go 行为 | 服务端处理 |
| --- | --- |
| `Publish("work.tasks.{order-42}.paid")` | 入口按路由键算 slot，查 slot 表得到分区。leader 在本节点就直接入队，否则转发给分区 leader，把 `PubAck` 原样回给客户端。 |
| `PubAck.Sequence` | 改成全局唯一的值，例如高位放分区号、低位放分区内序号，客户端只当不透明数字用。 |
| `Fetch(n)` | 从本节点领导的分区按轮转取，不够时再向其他分区 leader 取。返回的每条消息带各自的回执 subject。 |
| `Ack`、`Nak`、`InProgress`、`Term` | 回执 subject 里带分区号和 token，服务端据此转给对应分区。客户端原样回发，不解析内容。 |
| `StreamInfo`、`ConsumerInfo` | 汇总各分区的消息数和待处理数后返回一个 stream、一个 consumer。 |
| 换主 | 分区换主只影响服务端转发目标。客户端连接的节点不变，不需要断开重连。 |

有两处与原生 JetStream 不同，需要写进文档：

- **元数据里的序号。** `MsgMetadata.Sequence.Stream` 是全局唯一的值，不连续，也不能拿来按序号读消息（`GetMsg`）。按序号读消息要等实现了跨分区读之后再开放。
- **顺序。** JetStream 的单个 stream 全局有序。slot 方案保证同一个 slot 内有序，迁移时也保持（新分区等原分区排空后再投递）。不同 slot 之间没有先后，依赖全局顺序的应用只能用单分区。

原生 NATS 的分区映射写法，例如 `work.{{partition(4,1)}}.*` 加 `WORK-0..3`，不需要兼容。它的作用是在多个 stream 上模拟分区，我们这边一个逻辑 stream 已经覆盖了。客户端照旧发 `work.tasks.>`，由服务端决定分区。

## 结论

| 维度 | NATS 映射 | slot 方案 |
| --- | --- | --- |
| 实现量 | 小 | 大：slot 表、迁移、转发和合并 |
| 改分区数 | 几乎所有键换分区 | 只搬选中的 slot |
| 迁移时去重 | 失效，可能重复入队 | 随 slot 迁移，保持有效 |
| 键的亲和性 | 按 token 哈希 | 按 `{tag}`，与 Redis 相同 |
| 消费端 | 自己分配分区 | 不感知分区 |
| 顺序 | 单个 stream 全局有序，改映射时同一键前后错乱 | 同一 slot 有序，迁移时保持；跨 slot 无序 |
| 客户端兼容 | 原生 | nats.go 不改，序号不连续 |

NATS 的做法实现简单，前提是分区数基本固定。我们要做动态扩缩、热点迁移和迁移后去重，slot 方案更合适，而且 Raft KV 已经有 slot 表、generation 和迁移状态机可以复用。nats.go 可以保持兼容，服务端承担转发和合并，代价是序号不连续、只在分区内有序。

实施步骤见 [多分区控制面](todos/multi-partition.md)。
