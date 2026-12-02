# streamd 高可用工作队列

`streamd` 复用 Redis Raft 的复制与恢复层，在独立的队列目录中运行磁盘工作队列。Redis KV 和 Redis Raft 由 `dragonfly` 提供。每个分区由一个三副本 Raft 组承载，消息和领取、确认状态在同一组内提交。第一版服务一类场景：多个 worker 竞争处理任务，处理失败可以重投，成功确认后换主或重启也不会重新投递。

这个方向适合需要持久积压、故障切换和有限重试的任务系统。如果产品只需要少量积压和 Redis Streams 兼容，给现有 Raft KV 引入一组确定性的 Streams 操作改动更小。如果主要需求是多订阅方独立消费、按 offset 回放，则应优先做追加日志和消费进度，领取租约可以后置。

| 文档 | 内容 |
| --- | --- |
| [实现清单](todos.md) | 已完成模块、下一步和后续模块 |
| [问题记录](issues/README.md) | 源码中确认的问题、影响和处理决策 |
| [源码调研](research.md) | Dragonfly、Kafka、Redpanda、NATS JetStream 的源码对照和架构选择 |
| [高可用设计](ha.md) | 对照 Go JetStream 的发布确认、消费换主、快照追赶与成员变更 |
| [分区与客户端语义](design.md) | Raft 组、幂等、租约、重投和背压 |
| [分区路由](partitioning.md) | NATS subject 映射与 slot 方案的对比，以及对 nats.go 的兼容方式 |
| [Stream 客户端协议](protocol.md) | 独立的 TCP/TLS 端口、帧、版本协商、操作及重试 |
| [Folly I/O 设计](io.md) | 以 NATS 的读写、输出队列和慢连接处理为参考，定义 Folly 实现 |
| [磁盘日志与恢复](storage.md) | 日志格式、保留边界、截断证明、快照安装和副本追赶 |
| [实施与验收](implementation.md) | 改动入口、阶段边界、故障测试和性能验证 |
| [性能阶段分析](profile/stage-analysis.md) | 客户端直连 leader 时的 PubAck、Raft 复制，以及端到端确认耗时 |

每个 voter 可打开 1 到 64 个队列分区，分别选主。NATS 的可选逻辑桶和 Redis tag 都使用同一张 16384-slot 归属表。在三个共驻 voter 上已验证跨分区领取、确认、带旧租约的在线迁槽和原盘恢复。当前监听使用 loopback 明文 TCP，跨机器放置和 TLS 的进度见[实现清单](todos.md)。

调研的源码基线为 Dragonfly `1a1c1f71`、Kafka `5b648ca9cb`、Redpanda `d994487` 和 NATS Server `57756b1`。
