# Stream 实现清单

## 第一阶段 · 三副本队列原型

让客户端通过独立 Stream 端口，在一个静态配置的三副本分区上完成入队、领取、确认和换主。

- [x] **Folly 监听。** 实现独立 Stream 端口的增量解帧、读写分离和有界输出队列。实现 `HELLO`、`AUTH` 和最小测试客户端，先用 loopback 联调。 [协议](protocol.md) · [I/O 设计](io.md)
- [x] **启动分区。** 新增队列角色和独立日志目录，启动三个静态 voter，复用 Raft 选主、Fetch 和 `flush` 确认。通过 `INFO` 和 `NOT_LEADER` 发现当前 leader。 [高可用设计](ha.md)
- [x] **提交消息。** 实现 `ENQUEUE`、`TAKE`、`ACK`。正文写入分段日志，领取从已提交日志读取正文。入队请求 ID、领取 token 和 ACK 回执随日志复制，租约到期后可重投。配置磁盘和在途请求上限。 [队列语义](design.md)
- [x] **跑通进程验收。** 用真实 Stream 客户端验证二进制消息往返、换主后同 ID 重试、到期重投及旧 token 失效。保留原盘重启三个进程，已确认的消息仍可恢复，已 ACK 的消息不会重投。隔离到只剩一票时停止确认新请求。 [进程验收](../../tests/integration/stream/native_test.go) · [复现命令](implementation.md#单元和进程测试)

官方 `nats.go v1.55.0` 已通过 Go JetStream 的发布、拉取和 `AckSync` 验证。直连 Dragonfly Stream 的 TCP 成功，NATS 握手超时。NATS 客户端等待服务端先发 `INFO`，Stream 等待客户端先发 `DFLYSTRM`。 [Stream 握手](protocol.md#传输与帧)

## NATS 兼容入口 · 三副本原型

- [x] **开兼容端口。** 用 Folly 启动独立 NATS listener，实现服务端首发 `INFO`、`CONNECT` 认证、`PING/PONG` 和 inbox 收发。单测覆盖拆包及错误凭证，用官方 `nats.go` 验证连接和 `Flush`。
- [x] **绑定现有队列。** 预置一个 WorkQueue stream 和一个 durable pull consumer，提供绑定所需的 `CONSUMER.INFO`。用官方客户端验证 `PullSubscribe` 加 `nats.Bind` 能绑定已知资源，未知资源返回明确错误。
- [x] **接通发布、领取和确认。** 把 `PublishMsg`、`Fetch`、`AckSync` 接到现有 `ENQUEUE`、`TAKE`、`ACK`。将 `Nats-Msg-Id` 映射为持久去重键，回执等待多数落盘和 leader 应用。测试二进制正文及同 ID 重试返回原序号。
- [x] **跑三副本验收。** 暂停两名 follower 的进程，确认客户端收到 `PONG` 后仍在等待发布回执。恢复后切主，由测试夹具把官方客户端连到新 leader，验证同 ID 重试、租约到期重投、旧 token 被拒绝，以及 `AckSync` 成功的消息在重启后仍保持终结。 [Go 验收](../../tests/integration/stream/nats_test.go)

## 后续阶段

### 第二阶段 · 单分区可运维

| 模块 | 担忧 | 对应测试 |
| --- | --- | --- |
| 日志保留与快照恢复 | 截断误删待投递正文，落后副本过早开放服务 | 单测覆盖跨段 ACK 和截断边界。三副本在截断标记落盘前后注入崩溃，落后副本恢复到 T 后才开放服务，逐条核对正文和 ACK 回执。 |
| Folly follower 异步追加 | 迟到的 I/O 完成推进了错误的持久位置 | 单测注入短写、同步失败和旧任期完成回调。三副本卡住恢复标记 fsync 后切主，确认提交水位只计入已持久化的位置。 |
| TLS 与连接背压 | 慢连接占满输出队列，拖住健康 worker | 实际 TLS 连接覆盖认证失败和拆包。停止读取一条连接，检查缓冲上限与写超时，同时健康连接仍能完成领取和确认。 |
| 消费控制 | 超时、NACK 与 ACK 竞争，旧 token 确认了新尝试 | 用可控时钟单测各事件顺序和重试上限。三副本在租约期间切主，核对重投次数及旧 token 的 `STALE_TOKEN` 响应。 |
| NATS 客户端故障恢复 | 连接留在旧 leader，切主期间的发布或 ACK 结果不明确 | 用官方 `nats.go` 在长轮询和未确认发布期间切主。恢复连接后用原消息 ID 重试，核对原序号、租约和 ACK 终结状态。 |

### 第三阶段 · 多分区

| 模块 | 担忧 | 对应测试 |
| --- | --- | --- |
| 多分区控制面 | 控制器换主时重复建组，旧路由继续引流 | 在分区创建和切换期间终止 controller。重放相同请求后核对组身份和路由代次，并验证其他分区继续处理请求。 |
| 副本管理与均衡 | 追赶中的副本升票导致多数派失效 | 单测成员变更前置条件。进程测试暂停 learner 追赶并故障一个旧 voter，检查在追平之前保留原投票配置。 |
| 运维和性能验收 | 吞吐提高但尾延迟、积压或恢复时间恶化 | 在同机、同三副本持久确认条件下与 Go JetStream 配对。记录确认速率、P99、积压和换主恢复时长。 |

[故障注入与复现](implementation.md#单元和进程测试) · [性能口径](implementation.md#性能验收)
