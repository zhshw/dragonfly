# STREAM-003：回收在分区 owner 上同步写快照

- 状态：待测量
- 优先级：P2

## 问题

日志回收在分区的 Folly EventBase 上同步执行。重放每轮最多处理 1 MiB，随后同步写出整个快照并执行 fsync，再同步发布日志起点、删除旧段和同步目录。在此期间，这个组的 Fetch、投票和请求都要排队等待。

- 回收入口。 [Compact](../../../src/server/stream/queue_node.cc#L194)
- 写快照。 [WriteQueueSnapshot](../../../src/server/stream/queue_node.cc#L213) · [snapshot_file.cc](../../../src/server/cluster/raft/log/snapshot_file.cc#L224)
- 删除旧段。 [DeleteBeforeSnapshot](../../../src/server/stream/queue_node.cc#L230)

## 影响

快照随 Ready 消息数和回执条数增大。阻塞时间超过选举超时会触发不必要的换主，没那么长时也会抬高回收期间的 P99。目前还没有实测数据。

## 决策

先测量，再决定是否改造。

1. 给快照写入和起点发布加 trace，在积压 10 万条消息时测量阻塞时长。
2. 阻塞时长达到选举超时的 10% 时，改用现有 Folly 文件 I/O 异步写快照，完成后再发布起点。发布和删段保留现有的顺序屏障。

## 验收

积压情况下持续回收，没有因回收触发的换主。与不回收时相比，发布 P99 的增量有记录。
