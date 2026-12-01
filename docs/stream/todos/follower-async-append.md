# Folly follower 异步追加

把队列 `flush` 模式下 follower 的普通 Fetch 追加接到现有 Folly I/O，由完成事件推进复制。每组保持一个 Fetch 在途。控制批、换段、恢复标记替换、截断和快照继续走同步路径。 [WAL 与正文 I/O](../io.md) · [当前 follower 追加](../../../src/server/cluster/raft/quorum/fetch_replication.cc#L584)

## 进入条件

[STREAM-001](../issues/STREAM-001-single-proposal.md) 的合批已完成。接下来用 trace 量一次提交的耗时构成，只有 follower 的写段和两次同步占主要部分时才实施。原因是 follower 的下一次 Fetch 要等本批落盘，异步化只能释放组执行器，单条提交的延迟不会缩短。

## 约束

- 现有 `TryAppendAsync` 只接受当前任期的完整批次。follower 需要接受历史任期的批次，并丢弃 Fetch 截断的半个尾批。不能直接复用 leader 的调用方式。 [leader 异步追加](../../../src/server/cluster/raft/log/partition_log.cc#L542) · [follower 同步校验](../../../src/server/cluster/raft/log/partition_log.cc#L452)
- 落盘顺序固定为写段、同步段、选定并同步恢复标记。三步全部完成后才推进持久 LEO、成员历史、HW 和下一次 Fetch 的确认位置。

## 清单

- [ ] **复用追加状态机。** 异步路径接收当前段内连续的完整数据批，允许历史任期，持有 Fetch 缓冲直到完成。单测对照同步路径，覆盖混合任期、半个尾批、未来任期及跨段回退。
- [ ] **按持久顺序发布进度。** 用可控 I/O 注入短写、`EINTR` 和两道同步各自失败，逐步断言位置和失败隔离。 [现有日志单测](../../../src/server/cluster/raft/log/partition_log_test.cc)
- [ ] **校验完成归属。** 回调按任期、leader、Fetch 序号和日志代次匹配。已开始的物理写按持久流程收尾，失效的回调不得采用旧 HW、重置 Fetch 超时或续发旧请求。单测覆盖切主、截断或装快照前排空，以及关停时迟到的完成。
- [ ] **Go 三副本验收。** 在真实 Folly 路径卡住两名 follower 的恢复标记完成事件，用 `nats.go` 确认 `Flush` 后发布仍在等回执。放开一票后取得回执，再切主并保留原盘重启，核对原序号、正文和 ACK。回归现有 Raft KV，与同步基线对照发布吞吐及 P95/P99。 [Go 测试目录](../../../tests/integration/stream)
