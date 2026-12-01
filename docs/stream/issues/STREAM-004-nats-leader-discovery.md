# STREAM-004：NATS 客户端换主后找不到 leader

- 状态：已修复，回归通过
- 优先级：P1

## 问题

NATS 的 `INFO` 不包含 `connect_urls`，客户端只知道自己连接的那个节点。连到 follower 时，发布返回 10008 “queue commit unavailable or unknown”，`AckSync` 收到 503 No Responders。客户端分不清“当前节点不是 leader”和“提交结果未知”。现有测试由夹具通过原生 `INFO` 找到新 leader 后，再重新建立 NATS 连接。

- `INFO` 的内容。 [ConnectInfo](../../../src/server/stream/nats_session.cc#L151)
- 错误映射。 [Complete](../../../src/server/stream/nats_session.cc#L346)

## 影响

使用默认配置的 `nats.go` 客户端在换主后会一直连在 follower 上，发布和确认持续失败，需要人工切换地址。

## 修复

- 新增 `--stream_nats_voters=id@host:port,...`。`INFO` 的 `connect_urls` 列出全部 voter 的 NATS 地址，`nats.go` 默认会把它们加入重连地址池。 [ConnectInfo](../../../src/server/stream/nats_session.cc)
- follower 收到发布、拉取或确认时先回复错误再关闭连接。发布返回 JetStream 的 10009 “not leader”，确认返回 503。这类请求没有追加，用原 `Nats-Msg-Id` 重试是安全的。 [Complete](../../../src/server/stream/nats_session.cc) · [listener.cc](../../../src/server/stream/listener.cc)
- follower 不转发请求。

## 验收结果

- `TestNATSClientFollowsLeader`：客户端只用一个 follower 作种子，使用默认重连。首条发布即迁到 leader，杀掉 leader 后自动连到新 leader。原 ID 重试返回原序号且 `duplicate=true`，新消息继续分配序号，已确认的消息不会再投递。
- `nats_session_test` 新增 `connect_urls` 内容，以及 follower 对发布、确认、拉取的回复和关闭行为。
- 现有 Go 用例全部通过，`-race` 连跑三轮通过。
