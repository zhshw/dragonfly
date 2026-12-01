# Stream 问题记录

记录源码中确认的问题、影响和处理决策。问题解决后保留编号，并更新状态和提交。

| 编号 | 问题 | 优先级 | 状态 |
| --- | --- | --- | --- |
| [STREAM-001](STREAM-001-single-proposal.md) | 分区一次只提交一个操作 | P0 | 已修复 |
| [STREAM-002](STREAM-002-lease-wall-clock.md) | 租约到期依赖 leader 墙钟 | P1 | 已修复 |
| [STREAM-003](STREAM-003-sync-compaction.md) | 回收在分区 owner 上同步写快照 | P2 | 已修复 |
| [STREAM-004](STREAM-004-nats-leader-discovery.md) | NATS 客户端换主后找不到 leader | P1 | 已修复 |

代码基线为 `stream-raft` 分支的 `f7f0bece`。
