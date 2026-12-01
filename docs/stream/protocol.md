# Stream 客户端协议 v1

## 监听与进程

Stream 可以使用独立的客户端协议与端口。建议队列进程采用 `--cluster_mode=raft --raft_role=queue`，通过 `--stream_listen=<host:port>` 接受客户端连接，通过 `--raft_listen=<host:port>` 接受副本复制。每个 voter 启动时检查两种地址均已显式配置并可以绑定，`--port=0` 关闭 Redis 监听。与 Redis KV 同机部署时可使用独立进程、目录和端口。后续队列目录挂到 controller 的受控管理入口，管理凭证和业务凭证独立。

在 `RunEngine` 分发角色时，于构造 Redis `Service` 及 Redis 端口校验前进入队列分支。新 Stream listener 使用 `folly::AsyncServerSocket`、`AsyncIoUringSocket` 和 `EventBase/IoUringBackend`，与 Raft RPC 分别监听。Stream listener 自己解析帧和认证连接，经有界队列调用分区接口。 [启动入口](../../src/server/dfly_main.cc#L353) · [现有 Folly RPC](../../src/server/cluster/raft/transport/folly_rpc.cc#L211) · [Folly I/O 设计](io.md)

## 传输与帧

TCP 上使用 TLS，先验证服务器证书，再发送协议前导和认证信息。隔离测试可以显式开启 loopback 明文监听。握手完成后，同一连接允许有界的并发请求，建议每连接最多一个长轮询。响应可以按完成顺序返回，通过 correlation ID 对应请求。应用若依赖操作的先后，先等待前一次操作的成功响应。批次内部的消息顺序由请求顺序确定。

客户端在第一个请求前发送一次固定八字节 ASCII 前导 `DFLYSTRM`。随后每个请求和响应使用同一个帧头。

| 字段 | 类型 | 定义 |
| --- | --- | --- |
| `frame_len` | u32 | 从 opcode 起的剩余字节数。至少为 12，最多为协商上限。 |
| `opcode` | u16 | 操作码，响应回显请求值。 |
| `flags` | u16 | bit 0 为 1 表示响应。v1 其余位为 0。 |
| `correlation_id` | u64 | 客户端选择的非零连接内请求编号，响应原样回显。它只用于关联本次请求。 |
| `payload` | bytes | 按操作码定义。响应 payload 以 u16 status 开头。 |

整数使用网络字节序。`str16` 是 u16 字节长度加 UTF-8。`bytes32` 是 u32 字节长度加原始字节。`list<T>` 以 u16 元素数起始。`uuid` 与 `token` 使用固定 16 个原始字节。`resource` 依次为 queue UUID 和 u32 partition。数组长度、字符串和总消息大小都先校验，再分配或借用缓冲区。每个 payload 按协议版本完整解析，多余字节视为格式错误。

前导和 HELLO 使用固定格式，后续 payload 按协商版本解析。首版候选上限为单帧 4 MiB、单条正文 1 MiB、长轮询 5 秒。HELLO 选用客户端上限和服务端上限中较小者，允许区间为 1 KiB 至 4 MiB。服务端另行校验入队编码后的 Raft batch 长度，避免消息能接收却无法复制。接收、处理与发包各有超时，超长帧、错误前导和非法帧头关闭连接。

`HELLO` 请求样例，支持协议版本 1，帧上限 4 MiB，关联编号 1。

~~~text
44 46 4c 59 53 54 52 4d
00 00 00 14  00 01  00 00  00 00 00 00 00 00 00 01
00 01  00 01  00 40 00 00
~~~

## 操作与字段

| 操作码 | 请求 payload | 成功响应字段，按表内顺序 |
| --- | --- | --- |
| 1 `HELLO` | `list<u16> versions, u32 max_frame` | `u16 selected_version, u32 max_frame, u16 max_inflight, u32 max_wait_ms` |
| 2 `AUTH` | `str16 principal, bytes32 credential` | 空 |
| 3 `INFO` | `resource` | `resource, u32 term, u8 role, u8 ready, str16 leader_host, u16 leader_port, u32 max_message_bytes, u64 enqueue_retry_ms, u64 receipt_retry_ms, u64 ready_count, u64 inflight_count, u64 retained_bytes` |
| 4 `ENQUEUE` | `resource, uuid request_id, list<bytes32> messages` | `list<u64> sequences` |
| 5 `TAKE` | `resource, u16 max_count, u32 max_response_bytes, u32 wait_ms` | `list<(u64 sequence, token, u32 attempt, u64 expires_at_ms, bytes32 body)>` |
| 6 `ACK` | `resource, list<token>` | `list<u16> item_statuses` |
| 7 `NACK` | `resource, list<token>` | `list<u16> item_statuses` |
| 8 `FAILED` | `resource, u64 from_position, u16 max_count, u32 max_response_bytes` | `u64 next_position, list<(u64 position, u64 sequence, u8 reason, u32 attempt, bytes32 body)>` |

第一个请求是 HELLO，后接 AUTH。客户端分别等到两次握手响应，随后才能流水发送业务帧。相同 correlation ID 在响应完成前只能使用一次，重复时关闭连接。`AUTH` 身份跨 voter 一致，用于分区授权和生产者去重。凭证配置分别授予 producer、worker 和 admin 权限，认证数据禁止进访问日志或追踪。内部 Raft 地址不会作为业务 leader hint 返回。

`INFO` 的角色枚举为 0 Unknown、1 Follower、2 Leader，`ready` 为 0 或 1。未知 leader 时 host 为空且 port 为 0。TAKE 和 FAILED 的 `max_response_bytes` 计入状态码与全部返回字段，帧头另受协商上限约束。FAILED 按失败位置分页，起始位置为包含式，0 表示最早一条，返回游标可以继续分页。早于保留起点返回 OUT_OF_RANGE。失败原因为 1 NACK 达重试上限、2 租约到期达上限、3 NATS `+TERM`。表中的时间单位均为毫秒，绝对时刻以 Unix epoch 为基准。

## 状态码与重试

| ID | 状态 | 客户端处理 |
| --- | --- | --- |
| 0 | `OK` | 按操作解释响应。ACK/NACK 的 item status 顺序对应输入 token。 |
| 1、2、3 | `BAD_REQUEST`、`UNSUPPORTED_VERSION`、`UNAUTHENTICATED` | 修正请求、客户端版本或认证。 |
| 4、5 | `FORBIDDEN`、`UNKNOWN_PARTITION` | 检查授权或资源。 |
| 6、7 | `NOT_LEADER`、`UNAVAILABLE` | 从业务 leader hint 或种子重新发现，退避后重试。 |
| 8、9 | `QUEUE_FULL`、`OUTCOME_UNKNOWN` | 明确拒绝时退避。可能追加时按原幂等键或 token 重试。 |
| 10、11、12 | `IDEMPOTENCY_CONFLICT`、`STALE_TOKEN`、`TOKEN_ALREADY_SETTLED` | 检查请求内容或任务尝试。后两项也可作为逐 token 结果。 |
| 13、14 | `OUT_OF_RANGE`、`RESPONSE_TOO_SMALL` | 用返回的最早游标或所需字节数调整请求。 |
| 15 | `BUSY` | 当前请求在准入阶段被拒绝，按客户端退避重试。 |

帧级失败在 status 后携带 `str16 message`。其中 NOT_LEADER 追加 `u32 term, str16 leader_host, u16 leader_port`，OUT_OF_RANGE 追加 `u64 first_sequence`，RESPONSE_TOO_SMALL 追加 `u32 required_bytes`。ACK/NACK 的逐项状态为纯 u16。服务端可对可解析的未知 opcode 返回 BAD_REQUEST。

连接在收到完整响应前断开时，客户端需把可能已发送的操作视为结果未知。ENQUEUE 的 request ID 和 token 是跨连接的业务凭证，correlation ID 可以随连接重建。TAKE 可重新请求，已提交但未收到的租约会到期。leader hint 只能更新该分区的路由，低任期提示不覆盖高任期资料，重连仍须通过证书和集群地址配置校验。

首版客户端先实现连接建立、编码、超时、种子发现、leader 切换和前述重试。用 TCP 分段读、多个帧合并到一次接收、上限、长轮询断连及半关闭覆盖真实进程。长轮询等待有 owner 侧上限，即使断连在下一次 I/O 才能被发现，也能按 deadline 释放登记和内存。
