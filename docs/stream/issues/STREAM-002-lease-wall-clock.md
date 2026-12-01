# STREAM-002：租约到期依赖 leader 墙钟

- 状态：已修复，回归通过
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

## 修复

- 租约截止时间和 `Expire` 记录改用复制时钟 `lease_time`，规则与回执时钟相同：新任期从已提交的时间续走，任期内按单调时钟推进。 [queue_node.cc](../../../src/server/stream/queue_node.cc)
- `lease_time` 从已提交的 `Lease`（截止时间减租约时长）和 `Expire` 记录恢复，快照按活跃租约的签发时间恢复，日志和快照格式不变。 [queue_state.cc](../../../src/server/stream/queue_state.cc)
- 返回给客户端的 `expires_at_ms` 仍是 leader 本地墙钟加租约时长。

旧日志里墙钟写下的截止时间会被当作复制时钟，因此升级后首个任期的时钟会从最近一次签发的墙钟时间续走。旧数据里的租约仍按原时长到期，不会提前。

## 验收结果

- `TestLeaseClockIgnoresWallClockSkew`：三节点墙钟分别偏移 +1 小时、-1 小时和 0。在 +1 小时节点上领取，租约期内杀掉它，换到另一节点后，重投发生在租约时长之后，旧 token 返回 `STALE_TOKEN`。修复前的二进制在这里失败（租约在新 leader 上不会按时到期）。修复后连跑 8 轮通过。
- `queue_state_test` 新增从已提交记录恢复租约时钟，并校验提前的 `Expire` 被拒绝。
- 现有 Go 用例全部通过，`-race` 连跑三轮通过。
