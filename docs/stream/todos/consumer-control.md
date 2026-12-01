# 消费控制

> **状态：已完成。** 验收见 [consumer_test.go](../../../tests/integration/stream/consumer_test.go) 和 [queue_state_test.cc](../../../src/server/stream/queue_state_test.cc)。

补齐 [design.md](../design.md#消费状态机) 里定义但还没实现的 NACK、Failed 终态和可配置的重试策略，并接通 NATS 的对应回执。

## 现状

- 记录类型只有 `Init`、`Enqueue`、`Lease`、`Ack`、`Expire`、`TrimPrefix`、`ReceiptPolicy`、`PruneReceipts`，没有 `Nack`。 [queue_state.h](../../../src/server/stream/queue_state.h)
- 重试上限固定为 `kMaxAttempts = 5`，写在 `Init` 记录里。租约到期时尝试次数达到上限，消息直接删除，不留痕迹。 [queue_state.cc](../../../src/server/stream/queue_state.cc)
- 重投没有延迟，到期后立即回到 Ready 队首。
- 协议 `Op` 只有 1 到 6，[protocol.md](../protocol.md) 里的 7 `NACK`、8 `FAILED` 未实现。
- NATS 回执只接受 `+ACK`，其他内容返回 503。 [nats_session.cc](../../../src/server/stream/nats_session.cc)

## 清单

- [x] **`Nack` 记录。** 校验当前 token，记录 NACK 时刻，按尝试次数进入 Ready 或 Failed。NACK 释放 in-flight 名额。同一 token 的 ACK 和 NACK 以先提交者为准，后到的返回已确定的结果。
- [x] **重投延迟。** 重回 Ready 的消息带可用时刻，`Lease` 跳过尚未到期的消息。延迟按尝试次数退避（例如 1 s、5 s、30 s），时间用已有的复制租约时钟，避免墙钟偏差。
- [x] **Failed 终态。** 达到上限的消息不再删除，转入 Failed 并记录原因（1 NACK 达上限，2 租约到期达上限）。Failed 正文受保留时长和条数上限约束，到期后提交清理记录。回收边界把 Failed 视为受保护正文。快照保存 Failed 索引。
- [x] **`FAILED` 读取。** 按 [protocol.md](../protocol.md) 实现分页读取，起始序号包含式，返回下一页游标。早于保留起点返回 `OUT_OF_RANGE`。
- [x] **重试策略可配置。** `--stream_max_attempts`、`--stream_retry_backoff_ms` 和 Failed 保留参数写进策略记录。旧日志按 5 次、无延迟、不保留 Failed 回放。
- [x] **NATS 回执。** `-NAK` 走 NACK，`-NAK {"delay":...}` 带延迟。`+WPI` 延长当前租约，作为新的 `Lease` 期限记录，不增加尝试次数。`+TERM` 直接进入 Failed。`AckSync` 对每种回执都返回结果。

## 实现结果

- 新增记录 `Nack`、`Touch`、`RetryPolicy`、`PruneFailed`。`Touch` 承载 `+WPI`，只延长当前租约，延长不足租约 1/10 时不写记录。
- 参数：`--stream_max_attempts`（默认 5，上限 100）、`--stream_retry_backoff_ms`（逗号分隔，最后一项重复）、`--stream_failed_retention_ms`、`--stream_max_failed`。与默认值不同时才写入 `RetryPolicy`，旧日志按 5 次、无延迟、不保留 Failed 回放。
- Failed 原因：1 NACK 达上限，2 租约到期达上限，3 `+TERM`。保留上限为 0 时，达到上限的消息直接删除。
- 快照格式 `DFQS\x03` 带重试策略、租约时钟、延迟时刻和 Failed 列表。未配置且没有延迟或 Failed 时仍写旧格式。
- `FAILED` 应答为 `u64 next, list<(u64 position, u64 sequence, u8 reason, u32 attempt, bytes32 body)>`，按失败位置分页，`from=0` 从最早一条开始。
- 对已 ACK 的 token 发 NACK 返回 `TOKEN_ALREADY_SETTLED`。

## 验收

| 场景 | 测试 |
| --- | --- |
| 事件竞争 | 单测对同一 token 排列 ACK、NACK、Expire 的提交顺序，只有第一条生效，后续返回确定结果或 `STALE_TOKEN`。 |
| 重试上限 | 单测连续 NACK 到上限，消息进入 Failed，原因为 1。租约到期到上限，原因为 2。 |
| 重投延迟 | 单测用复制时钟推进，延迟未到时 `Lease` 跳过该消息，到期后可领取。 |
| 快照 | Failed 和延迟中的消息写入快照，从快照恢复后状态一致，旧快照格式仍可读。 |
| 回收 | Failed 正文在保留期内钉住日志段，清理后段可回收。 |
| 三副本切主 | 租约期间切主，NACK 旧 token 返回 `STALE_TOKEN`，重投次数与提交记录一致，Failed 列表在新 leader 上相同。 |
| NATS | `nats.go` 的 `Nak()`、`NakWithDelay()`、`InProgress()`、`Term()` 都得到预期的重投或终态，`MaxDeliver` 与 `--stream_max_attempts` 一致。 |
