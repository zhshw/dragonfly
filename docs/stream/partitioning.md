# 分区路由：slot 两级映射与 NATS subject 映射

## 原理

slot 方案是两级映射，和 Redis Cluster 相同：

```text
路由键 --固定哈希--> slot (0..16383) --slot 表--> 分区（三副本 Raft 组）
```

- **第一级固定。** `slot = CRC16(tag) & 16383`。键里有非空的 `{...}` 时 tag 是第一对花括号内的内容，否则是整个键。这一级永远不变，客户端也能自己算。
- **第二级可变。** slot 表是一个 16384 项的数组，每项记录 `(partition, generation)`，由 controller 提交修改。扩缩分区、迁移热点只改其中几项。
- **前缀绑定。** 同一个 `{tag}` 的键落在同一个 slot，所以总在同一个分区，迁移时也一起移动。

NATS 的分区映射只有一级：`partition(N, token)` 计算 `FNV-1a(token) % N`，直接得到分区号，再改写 subject 进入 N 个 stream 之一。 [partition 映射](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/subject_transform.go#L276) · [哈希取模](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/subject_transform.go#L476)

可以看出，NATS 的映射是两级映射的特例：slot 表固定为 `slot -> slot % N`，并且不允许修改。键到分区的关系直接依赖 N，所以 N 一变，几乎所有键都换分区。slot 方案把这个依赖放到可以逐项修改的表里，N 变化时只需移动部分 slot。

## 同等规模下的比较

| 能力 | NATS subject 映射 | slot 两级映射 |
| --- | --- | --- |
| 单分区 | 一个 stream | 全部 slot 指向一个分区，行为相同 |
| 键到分区 | `hash % N`，随 N 变化 | 查表，表项可单独修改 |
| 改分区数 | 几乎所有键换分区，需要重配映射并新建 stream | 只迁移选中的 slot |
| 热点迁移 | 做不到，只能重配整个映射 | 迁移热点 tag 所在的 slot |
| 键的亲和性 | 按指定 token 哈希 | 按 `{tag}`，与 Redis 相同 |
| 改映射时去重 | 去重表留在旧 stream，同一个 `Nats-Msg-Id` 会入队两次 [去重表](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/stream.go#L5697) | 回执随 slot 迁移，重试能查到原序号 |
| 改映射时顺序 | 旧 stream 的积压和新 stream 各自投递，同一键会乱序 | 新分区等原分区把该 slot 排空后再投递，同一 slot 不乱序 |
| 跨分区顺序 | 无 | 无 |
| 消费端 | 要知道有几个 stream，分别订阅 | 拉取一个逻辑队列，服务端合并各分区 |
| 非 leader 节点收到发布 | 经集群路由转给 stream leader | 转给分区 leader |

最后两行两种方案都一样：分区之后都没有跨分区顺序，也都要把消息送到 leader。除此之外，slot 方案要么和 NATS 相同，要么更强。代价在实现量：slot 表、迁移状态机、回执导入，以及服务端合并拉取，都要在服务端完成。NATS 把这些交给了应用。

## 对 nats.go 的兼容

nats.go 只看 subject、reply、header 和 JetStream API 的 JSON，不知道服务端有几个 Raft 组。

| nats.go 用法 | 服务端处理 |
| --- | --- |
| `Publish("work.tasks.{order-42}.paid")` | 按路由键算 slot，查表得到分区，转给分区 leader，返回 `PubAck`。路由键取 `work.tasks.` 之后的后缀，没有后缀时用 `Nats-Msg-Id`。 |
| `PubAck.Sequence`、`MsgMetadata.Sequence.Stream` | `(partition << 48) + 分区内序号`。分区 0 的序号和单分区完全一样。 |
| `GetMsg(seq)` | 从序号高位取出分区，转给该分区。 |
| `Nats-Msg-Id` | 回执在键所在的分区，迁移时随 slot 一起搬。 |
| `Nats-Expected-Last-Subject-Sequence` | 一个 subject 只属于一个 slot，由该分区判断。迁移时把 slot 内各 subject 的最后序号随回执一起搬。 |
| `Fetch`、`Ack`、`Nak`、`InProgress`、`Term` | 服务端合并各分区的消息，回执 subject 带分区号和 token，按它转回分区。 |
| `StreamInfo`、`ConsumerInfo` | 汇总各分区后返回一个 stream 和一个 consumer。 |

只有 stream 级的全局属性在多分区时不提供：序号连续，以及 `Nats-Expected-Last-Sequence` 这类依赖整个 stream 最后序号的条件发布。这两项 NATS 分区后同样不提供。分区数为 1 时，这两项与原生 JetStream 相同。

## 结论

slot 两级映射是 NATS 一级哈希映射的推广。单分区时两者行为相同。多分区时，slot 方案保留 NATS 能提供的全部语义，另外还支持部分迁移、热点迁移、迁移后去重和迁移保序，nats.go 不用修改。我们采用 slot 方案，并复用 Raft KV 已有的 slot 表、generation 和迁移状态机。

实施步骤见 [多分区控制面](todos/multi-partition.md)。
