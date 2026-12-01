# TLS

> **优先级：最低。** 排在其他后续模块之后。实现改用 Folly I/O 配套的 TLS，不再用 Helio `tls::Engine`。

Stream 和 NATS 两个监听目前只有明文，启动时只接受 loopback 地址。本模块给两个监听加上 TLS，之后才放开非 loopback 地址。设计见 [io.md](../io.md#tls)。

## 现状

- 连接在 [listener.cc](../../../src/server/stream/listener.cc) 里直接读写 `AsyncIoUringSocket`。`--stream_listen`、`--stream_nats_listen` 在 [queue_node.cc](../../../src/server/stream/queue_node.cc) 中强制要求 `127.0.0.1`。
- Stream 的网络和 Raft 都跑在 Folly EventBase 上，TLS 随 Folly I/O 一起走：`folly::SSLContext` 加 `AsyncSSLSocket`。 [AsyncSSLSocket.h](../../../../folly/folly/io/async/AsyncSSLSocket.h)
- 每个监听最多 32 条连接，超出直接关闭。认证前的连接不单独计数，也没有握手期限。

## 设计取舍

用 Folly 配套的 TLS，不在 Stream 里自己接 Helio `tls::Engine` 或 BIO pair。Stream 不再维护一套独立的加解密写链。实现时要先确认 `AsyncSSLSocket` 在 `IoUringBackend` 的 EventBase 上的实际 I/O 路径，并保证现有的输出上限、发送期限和慢连接重置在 TLS 连接上继续生效。

证书参数复用 Redis 端口的 `--tls_cert_file`、`--tls_key_file` 和 `--tls_ca_cert_file`，另加 `--stream_tls` 开关。首版只做服务端证书，客户端证书认证留到授权模块。

## 清单

- [ ] **连接层接入 Folly TLS。** 用 `SSLContext` 加载证书，接受连接后以 `AsyncSSLSocket` 做服务端握手，握手在协议前导之前完成。握手失败或对端发送明文时关闭连接。
- [ ] **握手期限和名额。** 认证完成前的连接计入单独上限，握手和认证共用一个期限（暂定 5 s）。期限内不完成就关闭，不占用正式连接名额。
- [ ] **关闭。** 正常关闭发送 `close_notify`，慢连接和协议错误仍直接重置。对端只发 FIN 不发 `close_notify` 时，按截断处理，不交付半个帧。
- [ ] **放开非 loopback 地址。** 开启 TLS 后允许任意监听地址。未开 TLS 时保持 loopback 限制，非 loopback 地址启动失败。
- [ ] **NATS 入口。** NATS 客户端先收 `INFO` 再升级 TLS。`INFO` 需带 `tls_required:true`，握手在 `INFO` 之后、`CONNECT` 之前。另支持 `handshake_first` 模式。 [NATS TLS 包装](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/client.go#L6991)

## 验收

| 场景 | 测试 |
| --- | --- |
| 正常收发 | Go `crypto/tls` 客户端走完 HELLO、AUTH、ENQUEUE、TAKE、ACK。帧按 1 字节拆开发送，结果与明文一致。 |
| 证书失败 | 客户端用另一个 CA，握手失败，服务端不分配业务状态。 |
| 明文连 TLS 端口 | 服务端在握手期限内关闭，日志记录原因。 |
| 握手不完成 | 开 32 条连接只发 ClientHello 的一半，健康客户端仍能连上并完成任务，半连接在期限后关闭。 |
| 慢连接 | 复用 `TestSlowStreamClientIsIsolated`，换成 TLS 连接后结果不变。 |
| NATS | `nats.go` 用 `nats.Secure()` 发布、拉取、`AckSync`，换主后重连仍走 TLS。 |
| 吞吐 | `TestNATSBatchedCommits` 开 TLS 后记录吞吐和 P99，与明文对比。 |
