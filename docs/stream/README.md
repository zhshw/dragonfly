# Dragonfly 高可用队列设计

建议在现有 Raft 上实现**独立的磁盘工作队列分区**。每个分区由一个三副本 Raft 组承载，消息和领取、确认状态在同一组内提交。第一版服务一类场景：多个 worker 竞争处理任务，处理失败可以重投，成功确认后换主或重启也不会重新投递。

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

首个实现目标是**一个静态配置的三副本分区**。队列进程用专用 Stream 端口提供业务请求，副本走内部 Raft 端口。原型先验证入队、领取、确认和换主，再完成积压下的快照回收、磁盘背压和整组重启。控制器队列目录和进程内多组承载在这之后引入。

三副本单分区已通过 Linux Folly 进程验收，包括 NATS 兼容入口、日志回收和回执保留窗口。当前只支持明文连接，TLS 在后续阶段。调研的源码基线为 Dragonfly `1a1c1f71`、Kafka `5b648ca9cb`、Redpanda `d994487` 和 NATS Server `57756b1`。 [验收范围](todos.md)
