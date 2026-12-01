# Folly I/O 设计

Stream 采用 Folly io_uring。连接层遵循 NATS 的读写分工、增量解析、独立输出队列、批量 flush 和慢连接隔离。业务层把 JetStream 的“提交后才能交付”落实为队列分区的 HW 与 applied 门槛。TCP、内部 Raft RPC、文件 I/O 各自有明确定义的 owner。

## NATS 源码对应

| NATS 实现 | Stream 对应实现 |
| --- | --- |
| `client.readLoop` 持续读取，`client.parse` 保存半包及解析状态。 | Folly ReadCallback 增量解析前导、头部和 payload。完整帧才转给业务层，限制单次回调的字节和帧数。 |
| `client.writeLoop` 被输出事件唤醒，`flushOutbound` 拼合 pending buffer，通过 `net.Buffers.WriteTo` 批写，保留部分写进度。 | EventBase 上独立的写驱动按队列聚合 `IOBuf` 链，每连接最多一个 `writeChain` 在途。完成后释放预算，并继续 flush 后续数据。 |
| `queueOutbound` 计算积压字节，超过最大 pending 或 write deadline 时关闭慢连接。 | 限制输入、业务在途、已排队和在写的输出。到高水位暂停读，低水位恢复。超过硬上限或发送期限则关闭该连接，回收未发出的任务。 |
| JetStream 的 `jsOutQ` 将分区/消费处理与发送解耦。已提交的消费记录在应用后才进入交付路径。 | 分区 owner 只提交有界业务结果。网络 EventBase 持有连接和发送状态，TCP 流控不会阻塞分区推进 HW 或归还任务。 |

[NATS read/write loops](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/client.go#L1423) · [Parser](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/parser.go#L140) · [Flush 与写超时](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/client.go#L1779) · [Pending bytes](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/client.go#L2650) · [JetStream 输出队列](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/stream.go#L8564) · [提交后发出投递](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L9254)

## 网络事件循环

~~~mermaid
flowchart LR
    D[客户端 TCP] <-->|AsyncIoUringSocket| R[Stream EventBase]
    R -->|增量解析与有界准入| G[分区 Raft owner]
    G -->|持久化与正文读取| F[Folly 文件 I/O]
    G <-->|组内复制| P[Raft RPC EventBase]
    G -->|提交与应用完成| Q[连接输出队列]
    Q -->|批量 writeChain| R
~~~

- **连接归属。** 首个原型用一个 Stream EventBase 持有原生 Folly listener 和连接。解析器、认证状态、请求关联表、等待发送及在写缓冲只由该 EventBase 修改。分区用于业务状态的 Folly GroupLoop 与连接循环分别运行。规模上来后按连接分配到多个 EventBase，连接在关闭前保持归属。 [当前 Folly accept 与绑定](../../src/server/cluster/raft/transport/folly_rpc.cc#L290) · [分区执行器](../../src/server/cluster/raft/runtime/group_loop.h)
- **读驱动。** 用 `IOBufQueue` 或有界的等价缓冲解析半包与连续帧。`ReadCallback` 只做 framing、准入和轻量分类，按本轮预算分派。跨线程移动拥有明确生命周期的 payload，不能保存回调临时缓冲的 view。允许多条业务请求在途，一条 TAKE 长轮询不会停掉连接的 ACK 处理。
- **分区准入。** 连接先保留请求/响应额度，再把请求投给分区。GroupLoop 已有任务数上限，队列还要按字节和请求类别限制。跨线程分别保留响应完成槽位与控制流量额度，避免满队列时丢失已接收操作的完成事件。发生可重试的准入拒绝时返回 BUSY。硬资源上限走连接关闭并按结果未知规则处理已提交请求。
- **写驱动。** 业务完成后只投递一次有界结果，再由连接 EventBase 组装头部、元数据及正文缓冲。将同轮可发的响应组为一个有界 `IOBuf` 链，用 `writeChain` 提交。批量逻辑一次只持有一个在写链，限制每轮帧数、字节及年龄。Folly 负责剩余写进度。writeSuccess 释放在写计费和 correlation ID，writeErr 关闭连接。发送高低水位包含跨线程结果、队列和在写链，且合计受节点级上限控制。 [Folly 写链与发送超时](../../../folly/folly/io/async/AsyncIoUringSocket.h#L128)
- **慢连接。** 每条连接的内核发送缓冲限制为 256 KiB。没有这个上限，自动调优会吸收数 MiB，写操作立即完成，发送期限无从生效。每个写批次有 3 s 发送期限，到期后以 RST 关闭连接，客户端能立即发现。暂停读取只影响本连接，owner 继续推进复制、租约和其他连接。已发出的租约到期后重投。 [listener.cc](../../src/server/stream/listener.cc) · [backpressure_test.go](../../tests/integration/stream/backpressure_test.go)
- **关闭和取消。** 每个请求持有取消状态和有限截止时间。网络 EOF、错误及停止时通知分区撤销尚未派发的 TAKE 等待者。可能已追加的写入照常完成并更新状态，迟到响应按连接代次丢弃。关闭时先停 accept，取消长轮询，再下线分区并排空 I/O 完成。回调、句柄和 EventBase 按依赖次序销毁。

现有 `FollyRpcServer::Connection::Next` 接收一条 Raft 请求后暂停读取，直到写完响应才继续。这符合当前组内单请求调用模型。Stream 复用 EventBase/backend 配置、accept、原生 socket 与关闭习惯，业务连接单独实现读写驱动和积压管理。 [当前 Raft RPC 连接](../../src/server/cluster/raft/transport/folly_rpc.cc#L211)

## TLS

TLS 握手位于协议前导之前，参考 NATS 连接对 TLS 的包装边界。Stream 保留 `AsyncIoUringSocket` 承载字节流，使用 OpenSSL 与有容量的 BIO pair 在同一事件循环驱动握手、解密与加密，处理 WANT_READ/WANT_WRITE。网络写驱动从加密输出缓冲提取写链。握手时间、未认证连接数、明文和密文积压都计入限额。客户端验证证书后才能发送认证。

Folly 的 `AsyncSSLSocket` 派生自 `AsyncSocket`，需要单独评估其网络路径。使用 BIO pair 的实现可以保持 TCP 数据面在 `AsyncIoUringSocket` 上。这个适配先用真实 TLS 客户端验证握手、分段解密、部分写、拥塞和关闭，再开放网络业务接入。 [NATS TLS 包装](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/client.go#L6991) · [Folly TLS socket 定义](../../../folly/folly/io/async/AsyncSSLSocket.h#L76)

## WAL 与正文 I/O

- **持久追加。** Linux 使用 `WITH_RAFT_FOLLY=ON`。队列组复用 `FollyIo` 和提交链，普通追加仍按写段、同步段、发布并同步恢复标记、推进持久 LEO 的顺序。控制批、换段和恢复标记替换保留现有顺序屏障。首轮可保留既有的同步文件结构变更，隔离在分区执行路径，并测量其对选举和长尾的影响。 [Folly 构建](../cluster/io_uring.md#folly-编译变体) · [当前 I/O](../../src/server/cluster/raft/storage/folly_io.cc#L99) · [现有异步追加约束](../../src/server/cluster/raft/log/partition_log.cc#L523)
- **副本追加。** 当前 `ReceiveFetchResponse` 的 follower 追加仍同步执行。队列要获得完整的 Folly 异步普通写路径，需要复用追加状态机的写入和发布流程，并新增 follower 的历史 term 验证和完成续接。一组保持单次 Fetch 在途。所收日志写入后只有持久化完成才更新 LEO、membership、应用水位及下一次 Fetch 的确认位置。换主时未完成的物理写必须有明确的收尾或恢复规则，业务回调结合 term、peer 和 Fetch 序号控制。 [现有 follower 追加](../../src/server/cluster/raft/quorum/fetch_replication.cc#L584) · [按组 Fetch](../../src/server/cluster/raft/runtime/group.cc#L1025)
- **已提交正文读取。** owner 找到只读文件句柄和索引范围，用 Folly `IoUringBackend::queueRead` 提交有界 pread。可为读取单设 EventBase 和 ring，避免大量冷读占满 WAL 完成预算。读取完成后校验大小、generation、消息状态及任期。快照、删除旧段和切主都要覆盖读任务迟到与短读。 [Folly 文件 API](../../../folly/folly/io/async/IoUringBackend.h#L144)

上线时应能从启动日志和测试探针确认真实的 Stream socket、Raft RPC 和文件 I/O 后端。Linux 或 Folly io_uring 不可用时，队列角色启动报出原因。
