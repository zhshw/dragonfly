# Stream 实现清单

## 第一阶段 · 三副本队列原型

让客户端通过独立 Stream 端口，在一个静态配置的三副本分区上完成入队、领取、确认和换主。

- [x] **Folly 监听。** 实现独立 Stream 端口的增量解帧、读写分离和有界输出队列。实现 `HELLO`、`AUTH` 和最小测试客户端，先用 loopback 联调。 [协议](protocol.md) · [I/O 设计](io.md)
- [x] **启动分区。** 新增队列角色和独立日志目录，启动三个静态 voter，复用 Raft 选主、Fetch 和 `flush` 确认。通过 `INFO` 和 `NOT_LEADER` 发现当前 leader。 [高可用设计](ha.md)
- [x] **提交消息。** 实现 `ENQUEUE`、`TAKE`、`ACK`。正文写入分段日志，领取从已提交日志读取正文。入队请求 ID、领取 token 和 ACK 回执随日志复制，租约到期后可重投。配置磁盘和在途请求上限。 [队列语义](design.md)
- [x] **跑通进程验收。** 用真实 Stream 客户端验证二进制消息往返、换主后同 ID 重试、到期重投及旧 token 失效。保留原盘重启三个进程，已确认的消息仍可恢复，已 ACK 的消息不会重投。隔离到只剩一票时停止确认新请求。 [进程验收](../../tests/integration/stream_queue_test.py) · [复现命令](implementation.md#单元和进程测试)

官方 `nats.go v1.55.0` 已通过 Go JetStream 的发布、拉取和 `AckSync` 验证。直连 Dragonfly Stream 的 TCP 成功，NATS 握手超时。NATS 客户端等待服务端先发 `INFO`，Stream 等待客户端先发 `DFLYSTRM`。 [Stream 握手](protocol.md#传输与帧)

## 后续阶段

- **第二阶段**　日志保留与快照恢复、Folly follower 异步追加、TLS 与消费控制、NATS/JetStream 兼容入口。
- **第三阶段**　多分区控制面、副本管理与均衡、运维和性能验收。
