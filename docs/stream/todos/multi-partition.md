# 多分区控制面

一个队列拆成多个分区，每个分区是独立的三副本 Raft 组。先做静态多分区，再接 controller 目录。

## 现状

- 一个进程只开一个队列组，目录 `__dragonfly_queue-<partition>`。Raft 端口、Stream 端口和 NATS 端口都只服务这一组。 [queue_node.cc](../../../src/server/stream/queue_node.cc)
- 请求带 `resource`（queue UUID + partition）。分区不匹配时返回 `UNKNOWN_PARTITION`。
- Raft RPC 每个请求只带一个 topic/partition，`RaftGroup` 校验 `target.partition`。多组共用一个端口时需要按分区分发。
- controller 只管理 KV 的 broker、slot 和数据组，没有队列目录。 [controller.cc](../../../src/server/cluster/raft/runtime/controller.cc)

## 阶段

1. **静态多分区。** `--stream_partitions=N` 在同一进程打开 N 个队列组，组间共享 Raft、Stream、NATS 端口，每组有独立目录、日志、状态机和执行器。
2. **controller 队列目录。** 队列和分区分配写入元数据日志，节点按分配打开或关闭分区组，替代静态参数。
3. **路由代次和切换。** 分区分配带代次，客户端按代次更新路由，旧代次的请求被拒绝。

## 静态多分区（已完成）

- `--stream_partition=P --stream_partitions=N` 打开分区 `P..P+N-1`，上限 64。每个分区一个 `RaftGroup`，各有目录、日志、Folly 执行器和状态机，leader 各自选举。
- 一个 `RaftServer` 由 `PartitionRpc` 按请求中的 partition 转发 Vote、BeginEpoch、EndEpoch、DescribeQuorum、Fetch、FetchSnapshot。未知分区、无分区或多分区的请求不进入任何组。成员变更 RPC 仍关闭。
- Stream 监听按 `resource.partition` 投递，未知分区返回 `UNKNOWN_PARTITION`。NATS 入口仍只对应首个分区。
- 验收：[partitions_test.go](../../../tests/integration/stream/partitions_test.go) 3 节点 × 4 分区，停一个节点后只有它领导的分区换主，全部重启后各分区按自己的日志恢复。 [partition_rpc_test.cc](../../../src/server/stream/partition_rpc_test.cc)

## 清单

- [x] **按分区分发 Raft RPC。** 一个 `RaftServer` 按请求的 partition 转给对应组。未知分区返回错误，不影响其他组。
- [x] **按分区分发客户端请求。** Stream 和 NATS 监听把请求交给 `resource.partition` 对应的组。`INFO` 返回该分区的 leader。各组 leader 可以在不同节点。
- [ ] **NATS 多分区。** 发布按 `Nats-Msg-Id` 哈希到分区，无 ID 时轮转。拉取从本节点为 leader 的分区取，回执 subject 带分区号。
- [ ] **controller 目录。** 新增队列元数据记录：创建队列、分区数、副本放置。重复请求按队列 ID 幂等，controller 换主后不重复建组。
- [ ] **路由代次。** 分配变更提交新代次，数据组提交停写后旧代次失效。

## 验收

| 场景 | 测试 |
| --- | --- |
| 静态多分区 | 3 节点 × 4 分区，各分区独立入队、领取、ACK，重启后状态一致。 |
| 故障隔离 | 停掉一个分区 leader 所在节点，其他节点上的分区不中断，故障分区选出新 leader 后继续。 |
| 未知分区 | 请求不存在的分区返回 `UNKNOWN_PARTITION`，Raft RPC 带未知分区被拒绝。 |
| controller 换主 | 建队列期间终止 controller，重放相同请求，组身份和分区数不变。 |
| 路由代次 | 切换分区分配期间，旧代次请求被拒绝，其他分区照常处理。 |
