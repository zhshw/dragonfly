# 多分区控制面

一个队列拆成多个分区，每个分区是独立的三副本 Raft 组。先做静态多分区，再接 controller 目录。与 NATS 做法的比较见 [分区路由](../partitioning.md)。系统只维护 slot 这一套动态分区，兼容 nats.go 的调用，不复刻 JetStream 的服务端特性。

## 现状

- 一个进程只开一个队列组，目录 `__dragonfly_queue-<partition>`。Raft 端口、Stream 端口和 NATS 端口都只服务这一组。 [queue_node.cc](../../../src/server/stream/queue_node.cc)
- 请求带 `resource`（queue UUID + partition）。分区不匹配时返回 `UNKNOWN_PARTITION`。
- Raft RPC 每个请求只带一个 topic/partition，`RaftGroup` 校验 `target.partition`。多组共用一个端口时需要按分区分发。
- controller 只管理 KV 的 broker、slot 和数据组，没有队列目录。 [controller.cc](../../../src/server/cluster/raft/runtime/controller.cc)

## 阶段

1. **静态多分区。** `--stream_partitions=N` 在同一进程打开 N 个队列组，组间共享 Raft、Stream、NATS 端口，每组有独立目录、日志、状态机和执行器。
2. **slot 路由。** 沿用 Raft KV 的 16384 个 slot。入队按去重键算 slot，slot 表决定它属于哪个分区。先由静态参数均分，再接 controller。
3. **controller 队列目录。** 复用元数据日志、broker 注册、`GroupLeaderRecord` 和 `ctl:req:` 幂等请求。分区组和 slot 归属写入元数据，节点按分配打开分区组。
4. **slot 迁移。** 仿照 KV 的冻结、复制、切换流程，但只搬这个 slot 的去重回执，已入队的消息留在原分区消费完。

## slot 设计

- **slot 的来源。** 每条消息有一个路由键，按 Redis Cluster 规则算 slot：键里有非空的 `{...}` 时只取第一对花括号里的内容，否则取整个键，再算 `CRC16 & 16383`。NATS 的路由键是 `work.tasks.` 之后的 subject 后缀，没有后缀时用 `Nats-Msg-Id`。原生协议在 ENQUEUE 里带可选的路由键，缺省时用 `request_id`。没有路由键的发布在本节点领导的分区之间轮转。
- **前缀绑定。** 共享同一个花括号标签的消息落在同一个 slot。例如 `work.tasks.{order-42}.paid` 和 `work.tasks.{order-42}.shipped` 一定进同一个分区，按入队顺序投递，迁移时作为一个整体移动。去重仍按各自的 `Nats-Msg-Id`，但去重回执和消息落在同一个分区，切换后重试也能查到。
- **归属。** 每个 slot 记录 `(partition, generation)`，与 KV 的 `SlotAssignmentRecord` 相同。分区组只接受自己拥有的 slot 的入队，否则返回带新归属的 `MOVED`。
- **迁移 slot s，从 P 到 Q。**
  1. P 提交 `Freeze(s, gen)`，之后 s 的入队返回 `TRYAGAIN`，领取和 ACK 照常。
  2. Q 从 P 拉取 s 的入队回执，带摘要，提交 `ImportReceipts(s, gen)`。
  3. controller 把 s 切到 `(Q, gen+1)`。Q 观察到新归属并应用回执后开放入队，但 s 的新消息先不投递。
  4. P 里 s 的消息全部进入终态（Completed 或 Failed）后，P 提交 `Drained(s, gen)`。P 的状态机按 slot 统计未终结的消息数，归零即可提交。
  5. controller 记录 `source_drained`，Q 观察到后提交 `Unfence(s, gen)`，开始投递 s 的消息。
  6. P 提交 `Release(s)` 删除这些回执。
- **与 KV 的差别。** KV 搬整份数据，冻结时长随数据量增长。队列只搬回执，数量受 `--stream_max_enqueue_receipts` 限制，所以迁移要求先启用回执窗口。迁移后用同一个去重键重试会落在 Q，并在 Q 的回执里查到原序号。
- **顺序。** 迁移不打乱顺序。第 3 步之后 s 的新消息只在 Q 入队、不投递，第 5 步之前 s 只从 P 投递，所以 s 的投递顺序就是入队顺序，和不迁移时一样。代价是 Q 上 s 的投递要等 P 排空，最长约为 P 中最老消息剩余的 `max_attempts × (lease_ms + backoff)`。入队不停，只有冻结到切换之间返回 `TRYAGAIN`。
- **排空前移的做法。** 也可以在第 2 步把 P 中 s 的未终结正文按序号复制到 Q，Q 先投递这些消息。这样不用等排空，但要搬正文，在途租约还要等结算或作废，作为后续选项。
- **顺序的含义。** 这里保证的是投递顺序，和单分区相同。多个 worker 并发处理时处理完成的先后不受保证，需要严格按键串行时，要限制每个 tag 同时只有一条在途，单分区也一样。
- **客户端路由。** 原生协议收到 `MOVED` 后自己改连。nats.go 不处理 `MOVED`，NATS 入口由服务端把请求转给分区 leader，拉取从各分区合并。

## 静态多分区（已完成）

- `--stream_partition=P --stream_partitions=N` 打开分区 `P..P+N-1`，上限 64。每个分区一个 `RaftGroup`，各有目录、日志、Folly 执行器和状态机，leader 各自选举。
- 一个 `RaftServer` 由 `PartitionRpc` 按请求中的 partition 转发 Vote、BeginEpoch、EndEpoch、DescribeQuorum、Fetch、FetchSnapshot。未知分区、无分区或多分区的请求不进入任何组。成员变更 RPC 仍关闭。
- Stream 监听按 `resource.partition` 投递，未知分区返回 `UNKNOWN_PARTITION`。NATS 入口仍只对应首个分区。
- 验收：[partitions_test.go](../../../tests/integration/stream/partitions_test.go) 3 节点 × 4 分区，停一个节点后只有它领导的分区换主，全部重启后各分区按自己的日志恢复。 [partition_rpc_test.cc](../../../src/server/stream/partition_rpc_test.cc)

## 清单

- [x] **按分区分发 Raft RPC。** 一个 `RaftServer` 按请求的 partition 转给对应组。未知分区返回错误，不影响其他组。
- [x] **按分区分发客户端请求。** Stream 和 NATS 监听把请求交给 `resource.partition` 对应的组。`INFO` 返回该分区的 leader。各组 leader 可以在不同节点。
- [ ] **slot 归属。** 路由键按 `{...}` 标签算 slot。分区状态机记录拥有的 slot 和 generation，回执记下 slot。入队校验归属，不属于本分区返回 `MOVED`。静态参数把 16384 个 slot 均分给 N 个分区。
- [ ] **partition() 映射。** 解析 `{{partition(N, i...)}}`，选中的 token 作为路由键，经 slot 表得到分区，改写后的 subject 带入队时的分区号。N 只用于初始均分 slot。
- [ ] **NATS 多分区。** 发布按 `KeySlot(Nats-Msg-Id)` 选分区，leader 不在本节点时服务端转发。拉取合并各分区，回执 subject 带分区号。
- [ ] **controller 目录。** 复用 KV 的元数据日志和 `ctl:req:` 幂等请求，新增队列和分区组记录。controller 换主后重放同一请求不重复建组。
- [ ] **slot 迁移。** `Freeze`、`ImportReceipts`、`Drained`、`Unfence`、`Release` 记录，controller 按 KV 的迁移状态机推进。分区按 slot 统计未终结消息数。

## 验收

| 场景 | 测试 |
| --- | --- |
| 静态多分区 | 3 节点 × 4 分区，各分区独立入队、领取、ACK，重启后状态一致。 |
| 故障隔离 | 停掉一个分区 leader 所在节点，其他节点上的分区不中断，故障分区选出新 leader 后继续。 |
| 未知分区 | 请求不存在的分区返回 `UNKNOWN_PARTITION`，Raft RPC 带未知分区被拒绝。 |
| controller 换主 | 建队列期间终止 controller，重放相同请求，组身份和分区数不变。 |
| partition() 映射 | 配置 `work.{{partition(4,1)}}.>`，同一 token 的消息进同一分区，subject 带分区号。迁移该 slot 后新消息带新分区号，按 `work.<p>.>` 订阅的 consumer 仍按入队顺序收到。 |
| 标签绑定 | 同一 `{tag}` 的不同 subject 和不同 `Nats-Msg-Id` 都进同一分区，按入队顺序领取。不同标签分散到各分区。 |
| slot 迁移 | 迁移期间用同一个 `Nats-Msg-Id` 反复重试，切换后得到原序号，消息只入队一次。冻结期间其他 slot 照常入队，原分区的旧消息照常领取。 |
| 迁移保序 | 迁移前后对同一 tag 持续入队，记录全部投递顺序，与入队顺序一致。P 中留一条租约未结的消息，确认 Q 在它终结之前不投递该 slot。 |
| 性能不退化 | 单分区的发布和端到端结果与实现 slot 路由前相差不超过 3%。4 分区 leader 均匀分布时总吞吐接近单分区的 4 倍。 |
| 迁移中故障 | 在冻结、导入、切换各步终止 controller 或分区 leader，重启后迁移继续或停在可重试状态，slot 只有一个拥有者。 |
