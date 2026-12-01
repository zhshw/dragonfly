# STREAM-003：回收在分区 owner 上同步写快照

- 状态：已修复，回归通过
- 优先级：P2

## 问题

日志回收在分区的 Folly EventBase 上同步执行。重放每轮最多处理 1 MiB，随后同步写出整个快照并执行 fsync，再同步发布日志起点、删除旧段和同步目录。在此期间，这个组的 Fetch、投票和请求都要排队等待。

- 回收入口。 [Compact](../../../src/server/stream/queue_node.cc#L194)
- 写快照。 [WriteQueueSnapshot](../../../src/server/stream/queue_node.cc#L213) · [snapshot_file.cc](../../../src/server/cluster/raft/log/snapshot_file.cc#L224)
- 删除旧段。 [DeleteBeforeSnapshot](../../../src/server/stream/queue_node.cc#L230)

## 实测

ubuntu-bj，Debug 构建，`TestCompactionBlockingWithBacklog`。快照是截断点上的状态，包含当时仍在队列里的全部消息。

| 截断点积压 | 快照大小 | 修复前阻塞 | 编码 | 写入 | 校验和 fsync |
| --- | --- | --- | --- | --- | --- |
| 20,030 条 | 2.0 MB | 63.7 ms | | | |
| 100,023 条 | 10.2 MB | 320.8 ms | 114 ms | 18 ms | 168 ms 校验 + 16 ms 同步 |

10 万条积压时阻塞达到选举超时（1000 ms）的 32%，超过 10% 的改造门槛。

## 修复

- 快照拆成三步。分区线程规划：读截断点批次、生成快照头、读取磁盘占用。后台线程构建：编码、写临时文件、校验、fsync，复用分区组已有的 `Encode` 线程。分区线程发布：`link` 和目录 fsync。 [queue_snapshot.cc](../../../src/server/stream/queue_snapshot.cc) · [queue_node.cc](../../../src/server/stream/queue_node.cc)
- `SnapshotWriter::Prepare` 把校验和 fsync 从 `Freeze` 中拆出，`InstallSnapshot` 对已准备好的文件只做发布。 [snapshot_file.cc](../../../src/server/cluster/raft/log/snapshot_file.cc)
- 构建期间后台线程只读重放镜像，镜像不再修改。构建期间若装入了 leader 快照，结果作废，临时文件随 writer 释放删除。

## 验收结果

| 截断点积压 | 修复前阻塞 | 修复后阻塞 |
| --- | --- | --- |
| 20,030 条 | 63.7 ms | 3.4 ms |
| 100,023 条 | 320.8 ms | 5.6 ms |

- `TestCompactionBlockingWithBacklog` 要求阻塞低于 100 ms，且回收期间不换主。
- `queue_state_test` 新增：后台构建的快照在发布前不可见，丢弃时删除临时文件。
- 现有 Go 用例全部通过，`-race` 连跑三轮通过。
