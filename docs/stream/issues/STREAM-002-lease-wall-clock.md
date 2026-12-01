# STREAM-002：租约到期依赖 leader 墙钟

- 状态：待处理
- 优先级：P1

## 问题

租约截止时间是 leader 的 `system_clock` 加上 `lease_ms`。到期记录携带 leader 当时的墙钟，应用时只校验 `expires_at <= now_ms`。回执窗口已经改用每个任期内单调推进的复制时间，租约还没有。

- 生成租约截止时间。 [queue_node.cc](../../../src/server/stream/queue_node.cc#L471)
- 发起到期。 [queue_node.cc](../../../src/server/stream/queue_node.cc#L570)
- 应用到期的校验。 [queue_state.cc](../../../src/server/stream/queue_state.cc#L318)
- 回执时钟的做法。 [ReceiptClock](../../../src/server/stream/queue_state.cc#L45)

## 影响

- leader 时钟往回跳，或新 leader 的时钟偏慢时，重投会推迟同样长的时间，消息在此期间无法交给其他 worker。
- leader 时钟往前跳，或新 leader 的时钟偏快时，租约会提前到期，同一条消息会同时被两个 worker 处理。

## 决策

租约截止时间和到期记录改用复制的逻辑时间，复用 `ReceiptClock` 的规则：新任期从已提交的时间续走，任期内按单调时钟推进。返回给客户端的截止时间由 leader 按本地时钟换算。旧快照中的墙钟截止时间在策略切换时按剩余时长转换。

## 验收

- 单测注入 leader 时钟回拨和前跳各一小时，确认租约仍在 `lease_ms` 后到期，没有批量提前到期。
- 三副本让两个节点的墙钟相差数秒，在租约期间切主，核对重投时间和 attempt。
