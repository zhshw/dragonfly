# STREAM-004：NATS 客户端换主后找不到 leader

- 状态：待处理
- 优先级：P1

## 问题

NATS 的 `INFO` 不包含 `connect_urls`，客户端只知道自己连接的那个节点。连到 follower 时，发布返回 10008 “queue commit unavailable or unknown”，`AckSync` 收到 503 No Responders。客户端分不清“当前节点不是 leader”和“提交结果未知”。现有测试由夹具通过原生 `INFO` 找到新 leader 后，再重新建立 NATS 连接。

- `INFO` 的内容。 [ConnectInfo](../../../src/server/stream/nats_session.cc#L151)
- 错误映射。 [Complete](../../../src/server/stream/nats_session.cc#L346)

## 影响

使用默认配置的 `nats.go` 客户端在换主后会一直连在 follower 上，发布和确认持续失败，需要人工切换地址。

## 决策

- `INFO` 的 `connect_urls` 列出所有 voter 的 NATS 地址。
- 非 leader 节点收到发布、拉取或确认时，先回复错误，再关闭连接。客户端按地址池重连，用原 `Nats-Msg-Id` 重试。
- 首版 follower 不转发请求。连接在 follower 之间来回切换的代价实测过高时，再评估转发。

## 验收

`nats.go` 使用默认重连配置，不经测试夹具改地址。停掉 leader 后，客户端能在新 leader 上继续发布和确认。同 ID 重试返回原序号，已经 `AckSync` 成功的消息不会再次投递。
