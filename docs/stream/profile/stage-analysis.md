# Stream 性能阶段分析

按消息拆解发布、复制、投递和确认。纯发布的主对照由两边客户端用相同的 slot 算法直连目标分区 leader。配平 leader 分布后，Stream 和 Go 默认组的纯发布中位数分别为 **20,905** 和 **206,381 条/s**。

## 实验口径

- 2026-12-02 在 `ubuntu-bj` 上测试，配置 4 个物理分区和 3 个 voter，节点经 loopback 连接。主机为 i7-13700KF，Linux 7.0.0-43。正式基准使用同一块 WD_BLACK SN770 的 ext4，物理磁盘对照另将数据目录放在 tmpfs。tmpfs 只用于观察仍执行同步代码时的软件路径。
- nats.go 1.55.0，同步发布 128 B 正文。64 个发布协程共用 16 条连接。端到端负载再加 64 个消费协程和 16 条连接，使用 Fetch(8) 并逐条 AckSync，客户端未完成上限为 4,096，服务端总在途上限为 2,048。
- Stream 基线为 `df5e087d`，租约合批与跨节点转发修复版为 `23ea34c0`。Go JetStream 使用 `57756b1`，每个物理分区部署一个 R3 WorkQueue stream 和一个 R3 durable pull consumer。Go 使用实测吞吐最高的默认刷盘配置（`sync_always=false`、`sync_interval=2m`）。WAL 可以先留在页缓存，发布、投递和 ACK 仍走多数复制与应用。Stream 以严格刷盘的原配置运行。[持久化口径](../implementation.md#与-go-jetstream-对照)

| 后端，NVMe 上的原常规接入基准 | 纯发布（条/s） | 端到端（条/s） | 端到端 P99 | 端到端期末积压 |
| --- | ---: | ---: | ---: | ---: |
| Go JetStream 默认 | 166,733 | 67,159 | 257 ms | 4,011 |
| Stream 修复后 | 23,510 | 15,644 | 336 ms | 4,023 |

表中各项是三轮的中位数，每轮 60 s，去掉前 10 s。Go 三轮最高值分别为 169,196 和 71,011 条/s。P99 从调用 Publish 算到该条完成 AckSync，包含消息在队列里等待被领取的时间。这一组从任意 voter 接入，提供此前的三轮基线。两端实际积压不同，端到端延迟另有每秒 2,500 条的固定输入对照。[正式基准与验收口径](../todos/performance.md#2026-12-02-在-ubuntu-bj-上的-release-对照) · [固定速率对照](../todos/performance.md#相同发布速率下的延迟)

## 纯发布阶段

主对照使用同一 nats.go 客户端。两边以消息 ID 的 Redis CRC16 slot 查分区，从客户端直连该分区当前 leader。每个分区固定 4 条发布连接，共 16 条。每轮在开始负载前确认 leader 数为 2/1/1，固定同样的发布并发和消息大小。Go 延续默认周期刷盘，Stream 延续严格刷盘。

关闭诊断埋点，两边交替各跑三轮，每轮 30 s，去掉前 5 s。下表记录三轮中位数与吞吐范围。

| NVMe 上的直连纯发布 | 吞吐（条/s） | 三轮吞吐范围（条/s） | PubAck P99 |
| --- | ---: | ---: | ---: |
| Stream 严格刷盘 | 20,905 | 20,785–20,993 | 6.197 ms |
| Go JetStream 默认 | 206,381 | 204,676–216,781 | 0.918 ms |

每边另跑两轮 18 s 的诊断压测，每轮采一个 650 ms 窗口。每 32 个请求选一条，用正文里的发送时间关联客户端和服务端，剔除时间戳冲突及窗口边界事件不齐的样本。下表取两轮各阶段均值的范围。Stream 在构造提案批次时起算本批，Go 在 leader 进入本批 WAL 追加时起算。回包就绪点分别为 Stream 队列回调和 Go 的 PubAck 进入输出队列。

| NVMe 上客户端直连 leader 的 PubAck 阶段 | Stream 严格刷盘（每轮 396–399 条） | Go 默认（每轮 4,115–4,148 条） |
| --- | ---: | ---: |
| Publish → leader 接收 | 0.469–0.481 ms | 0.053–0.056 ms |
| leader 接收 → 开始本批 | **1.138–1.140 ms** | **0.018–0.019 ms** |
| 开始本批 → 可回 PubAck | **1.482–1.504 ms** | **0.155–0.162 ms** |
| 可回 PubAck → 客户端收到 | 0.095–0.098 ms | 0.079–0.080 ms |
| 合计 | **3.186–3.220 ms** | **0.309–0.312 ms** |
| 整轮纯发布（条/s） | 19,870–20,049 | 203,016–205,942 |

Stream 两窗全部 795 条配对发布都在接入节点提交，窗口内的跨节点转发事件数为 0。PubAck 的平均差约为 **2.9 ms**，其中 leader 接收后等本批开始约多 1.12 ms，处理本批约多 1.32–1.35 ms。等待开始本批的时间中，1.122–1.124 ms 与上一批提案在途重叠。Go leader 发送 append 时，同组未提交批次数（计入当前批）P50 为 3。本批从 WAL 写完到进入已提交的应用队列平均用 0.115–0.120 ms。已导入两端共 4 个采集窗口、36 条 Trace，并按清单核对全部观测数。[Stream 配平直连 Trace](http://172.31.23.2:3007/project/dragonfly-performance/traces/2ea9374abd4d0eda773a12cc9074b90d) · [Go 配平直连 Trace](http://172.31.23.2:3007/project/dragonfly-performance/traces/2bf9176b2dbd91ae73ac7654c38252cb)

同一接入方式仍有入口阶段差异。Stream 从 Publish 到请求进入 NATS 路由平均为 0.397–0.409 ms，中位数为 0.021–0.026 ms。路由入口到本地分区受理平均 0.072 ms。这个窗口的长尾集中在进入路由前，连接接收、排队和解析的耗时仍待单独拆分。

此前 Go 默认刷盘的直连短测做到了 203,267–233,646 条/s，Stream 同轮次的 leader 分布为 4/0/0、3/1/0。该组保留供复核，本节阶段对照使用配平后的窗口。[此前最快 Go Trace](http://172.31.23.2:3007/project/dragonfly-performance/traces/51267f420aee4065f03590670a0fc7fa)

两边均经任意节点接入时，较早 NVMe 诊断窗口的平均 PubAck 为 Stream 3.058 ms、Go 默认 0.386 ms。该接入方式下本批开始到可回复的差值为 1.596 ms。Stream 当前批从 leader WAL 写完到恢复标记同步结束平均 1.13 ms，与 follower 复制在时间上重叠。[Stream 常规接入 Trace](http://172.31.23.2:3007/project/dragonfly-performance/traces/2eec410c7906a7d781ac57202f45ce76) · [Go 默认常规接入 Trace](http://172.31.23.2:3007/project/dragonfly-performance/traces/af8ad9fb383f7227d56bebcfff895130)

## 端到端阶段

单独控制发布侧接入时，两边发布客户端都按 slot 直连 leader，消费客户端仍从任意 voter 接入。Go 每个分区绑定一个 durable pull consumer，Stream 使用跨分区的逻辑 consumer。两边都使用 Fetch(8) 和逐条 AckSync。每轮 30 s，去掉前 5 s。

| 发布均直连 leader，消费经任意 voter | 端到端吞吐（条/s） | 端到端 P99 |
| --- | ---: | ---: |
| Stream 严格刷盘，常见磁盘时段的两轮 | 15,973–15,982 | 292–301 ms |
| Go 默认，两轮 | 73,463–73,657 | 227–228 ms |

Stream 的另一个完整轮次记录为 2,041 条/s，P99 为 1,760 ms。该轮 NVMe flush 平均等待的采样中位数为 1.645 ms，另外两轮分别为 0.135 和 0.134 ms。原始日志保留这三轮，所以 Stream 三轮的端到端吞吐中位数为 15,973 条/s。

单独测量 Go 的分区本地消费时仍使用默认刷盘。发布按 slot 连对应 stream leader，消费者按分区连各自的 durable consumer leader。两轮各 24 s，去掉前 4 s，仍使用 64 个发布协程、64 个消费协程、Fetch(8) 和逐条 AckSync。每条消息按客户端时间戳拆解，表中阶段数据为平均值，范围取两轮各自均值。下表中 Stream 和 Go 的常规接入列来自此前的独立诊断窗口。

| 端到端客户端阶段 | Stream 常规接入 | Go 默认，常规接入 | Go 默认，分别直连 leader |
| --- | ---: | ---: | ---: |
| Publish → Fetch 返回 | 255.74–265.59 ms | 57.28 ms | **42.77–46.43 ms** |
| Fetch 返回 → 开始本条 AckSync | 13.01–13.58 ms | 2.20 ms | **1.51–1.76 ms** |
| 本条 AckSync | 3.72–3.88 ms | 0.741 ms | **0.505–0.588 ms** |
| 端到端合计 | 272.47–283.05 ms | 60.22 ms | **44.78–48.77 ms** |
| 把 Fetch 均摊后，每条占用消费协程 | 4.26–4.42 ms | 0.945 ms | **0.704–0.762 ms** |
| 整轮完成量（条/s） | 14,476–15,036 | 67,549 | **83,710–90,664** |

Go 直连两轮分别完成 1,813,286 和 1,674,191 条样本 ACK，端到端 P99 为 119、199 ms，期末积压为 3,993、4,046 条。Publish 到 Fetch 返回涵盖发布确认、排队、投递和客户端收到这一批的时间。Go 的服务端 ACK 分段仍待测，当前端到端对照给出的是客户端耗时。[客户端积压与 Fetch 大小](../todos/performance.md#客户端积压与-fetch-大小)

旧版两个窗口中，最慢 1% 消息端到端平均 643、540 ms，其中 618、451 ms 花在 Publish 到 leader 选好本批租约之间。旧版每个提案最多服务一次 Fetch。分区还有 Ready 消息和额度时，正在读正文或提交租约也可能让另一个探测返回空。修复后多个 Fetch 各自预留消息和额度，约 78% 的 Fetch 与另一个 Fetch 共用一次持久提交，两个复测窗口的空探测分别为 1/1,123、2/1,195。入队到 leader 选好租约的 P99 从 620、472 ms 降到 289、282 ms。[旧版慢路径](../todos/performance.md#修复前的-otel-慢路径) · [并发领取时序](../partitioning.md#并发-fetch-如何共用一次提交) · [修复后租约 Trace](http://172.31.23.2:3007/project/dragonfly-performance/traces/498e080b5c371029ac2d79fed6a5c2ee)

## 严格刷盘与 tmpfs 控制

在 NVMe 上把 Go 改为 `sync: always` 后，三轮中位数为纯发布 15,742 条/s、端到端 3,902 条/s。再把两端的数据目录放在 tmpfs 上，仍执行各自的严格刷盘代码，用于量化没有物理磁盘等待时的剩余差距。每端采两个 650 ms 窗口，对应独立 16 s 压测。下表的范围取两轮各阶段均值。

| PubAck 阶段 | Stream（每轮 657–737 条） | Go 严格刷盘（每轮 3,155–3,168 条） |
| --- | ---: | ---: |
| Publish → leader 接收 | 0.193–0.198 ms | 0.087–0.088 ms |
| leader 接收 → 开始本批 | 0.514–0.580 ms | 0.019 ms |
| 开始本批 → 可回 PubAck | 0.831–0.903 ms | 0.175–0.180 ms |
| 可回 PubAck → 客户端收到 | 0.254–0.305 ms | 0.119–0.126 ms |
| 合计 | 1.796–1.980 ms | 0.400–0.413 ms |

tmpfs 两轮中，本批复制和提交占 PubAck 平均差值的 46%–47%，等待上一批占 35%–36%。未加埋点的 tmpfs 对照吞吐为 Stream 36,213、Go 171,146 条/s。两轮诊断分别为 Stream 34,606–38,073、Go 159,077–159,300 条/s。按 slot 直连各自 leader 的一轮为 Stream 39,674、Go 194,727 条/s。这组控制去掉了 NATS 入口的跨节点转发，吞吐差距仍在。[Stream tmpfs 窗口](http://172.31.23.2:3007/project/dragonfly-performance/traces/2ebcef7074fd5b46b0543732cdc7633f) · [Go tmpfs 窗口](http://172.31.23.2:3007/project/dragonfly-performance/traces/c913899f53c914bab0f9a5c3bb2af85d) · [直连 Stream](http://172.31.23.2:3007/project/dragonfly-performance/traces/099a19fddc82dd3691e8d0e03765819f)

### leader 等上一批结束

按同一 leader、分区和偏移配对，Stream 从收到请求到开始本批的 0.514–0.580 ms 中，有 **0.492–0.559 ms** 与前一批提案在途重叠。前一批结束后到本批开始平均约 0.021 ms。Stream 在这两轮平均每批 7.77–7.79 条记录，每组等上一批应用且日志尾等于高水位后才能追加下一批。Go 平均每批 2.31 条记录，发送 append 时同组未提交批次数（包含当前批）P50 为 3、P99 为 8。[Stream 的提交门槛](../../../src/server/stream/queue_node.cc#L1032) · [Go 的提案循环](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/raft.go#L3779)

### 本批等 follower 取数据和回报

按分区、任期和日志末偏移配对，只保留高水位推进前观测到一个 follower 回报且各段完整的提案。两轮分别匹配 2,863 和 2,535 批。leader WAL 写完后，平均以下列阶段推进。

| Stream 本批复制阶段 | tmpfs 两轮平均值范围 |
| --- | ---: |
| leader WAL 完成 → follower 开始取本批的 Fetch，已发出计零 | **0.357–0.397 ms** |
| Fetch 开始或 leader WAL 完成（取较晚者）→ follower 收到本批 | 0.147–0.169 ms |
| follower 收到数据 → 随后的 Fetch 报告持久位置 | 0.248–0.277 ms |

在前序请求也完整的样本中，63%–67% 的前序 Fetch 在同一偏移返回空并推进 follower 高水位。前序 Fetch 处理结束到发出取本批请求的间隔，与 leader WAL 完成之后重叠的部分平均为 **0.242–0.275 ms**。这个数值仅适用于 tmpfs 上从任意节点接入的两个窗口，包含唤醒、任务调度和提交 RPC 前的等待。Go 从 leader WAL 写完到已提交的记录进入应用队列，平均为 0.123–0.127 ms。[Stream 的 Fetch 与高水位判断](../../../src/server/cluster/raft/quorum/fetch_replication.cc#L390) · [Go 的多数提交](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/raft.go#L4268)

```mermaid
sequenceDiagram
    participant C as 发布客户端
    participant L as 分区 leader
    participant F as follower
    C->>L: Publish
    Note over L: 等上一批应用，再开始本批
    L->>L: 追加本批 WAL
    Note over F: 处理前序 Fetch，再发起取本批的请求
    F->>L: Fetch
    L-->>F: 本批日志
    F->>F: 本地追加并同步
    F->>L: 下一次 Fetch 报告持久位置
    L->>L: 多数持久提交并应用
    L-->>C: PubAck
```

## 与 Redis Raft 的历史 Trace 复核

Redis Raft 在 v15 已经查到过 follower 的 Fetch 等待。一个慢样本的 RPC 用时 2.751 ms，返回后到开始处理用了 1,707.560 ms，主要在等后台 flush 完成。v16 允许先追加响应中的完整日志前缀。旧 Fetch delay 页面按同一条 RPC 的返回后等待排序，初始阈值为 10 ms。跨两次 Fetch 的发起间隔需要相邻配对查询。[v16 慢路径](../../cluster/profile/v16-wal-encode-overlap.md#13-沿排名中的-fetch-等待查-flush-gate) · [旧 Trace 查询口径](../../cluster/otel/trace.md#查询约定)

从 Langfuse 重算 Redis v16/v17 测量区间内的样本，再用同一口径计算 Stream 原始 OTLP。固定同一 follower、Raft 组、任期及 peer，按相邻请求序号配对，要求下一次 Fetch 返回 Data。间隔从前一次 Fetch 处理结束算到下一次 RPC 发出，全段计入。[Redis v16 Trace](http://172.31.23.2:3007/project/dragonfly-performance/traces/d745346c9a532abebf9d8a21c2a9e785) · [Redis v17 Trace](http://172.31.23.2:3007/project/dragonfly-performance/traces/d072b875e58c16464da2388ebcda4413)

| 负载 | 相邻配对数 | 前一 Fetch 处理结束 → 下一次 RPC 发出，均值 | Data RPC 返回 → 开始处理，P99 |
| --- | ---: | ---: | ---: |
| Redis Raft v16，`memory` | 149 | 0.170 ms | 0.254 ms |
| Redis Raft v17，`memory` | 131 | 0.160 ms | 0.261 ms |
| Stream NVMe，配平后直连 leader，两轮 | 3,449 / 3,416 | 0.121 / 0.121 ms | 0.149 / 0.151 ms |
| Stream tmpfs，从任意节点接入，两轮 | 5,322 / 4,815 | 0.407 / 0.433 ms | 0.454 / 0.492 ms |

两套入口共用 Raft 的 Fetch、WAL 和组调度。Redis v16/v17 的正式压测显式选用 `memory`，单连接 pipeline 64、每个值 256 KiB，末尾在同一连接执行 `WAIT 1`。Redis 数据组默认使用 `flush`，普通 `SET` 的追加与回复分开推进。Stream 分区固定使用 `flush`。表中的 Stream 基线等上一批应用、无日志 I/O 在途、日志尾等于高水位后才追加下一批，当前批的等待也会推迟下一批。表中 NVMe 直连的两项 follower 等待都低于 Redis 历史样本，当前主对照的差距主要落在 Stream 等前批和等待本批处理完成的时间。两组负载和持久确认条件不同，共用层还需要同条件复测。[Redis v17 压测配置](../../cluster/profile/v17-group-scheduling.md#同机结果) · [Raft 确认模式](../../../src/server/cluster/raft/runtime/group.cc#L1469) · [Redis 写入追加](../../../src/server/cluster/raft/runtime/data_node.cc#L1021)

## 与 JetStream 对齐的实现边界

复核压测所用的 JetStream `57756b1` 后，优先对齐的是**稳态复制的发送与持久回报**，不是未提交提案数。下一轮先固定 Stream 深度 1，验证能否缩短本批提交；刷盘合并独立测。见[源码对照、原型范围及验收](jetstream-alignment.md)。

## 批次设计实验

NVMe 直连时，Stream 等待开始本批的时间有 **1.122–1.124 ms** 与上一批在途重叠。第一步让普通发布可以在上一批等多数确认或应用时追加下一批。每个 Raft 组单独控制批次大小和在途深度，持久确认继续由各入口按原有语义决定。[纯发布阶段](#纯发布阶段)

### 发布流水线实现

- Redis 和 Stream 共用 [`ProposalProgress`](../../../src/server/cluster/raft/runtime/proposal_progress.h)，按当前领导任期与日志位置推进确认水位。Redis 仍用原来的准入环、异步编码和追加、应用 lane、连接内 FIFO；Stream 接在同一套 Raft WAL/应用进度事件上，不引入新 worker 或轮询。
- `streamd --stream_publish_depth` 控制每个分区的普通发布在途深度，范围 `1` 到 `4`，默认 `1`。只有纯发布批次能越过前一批的应用屏障；本地仍只有一次 WAL I/O 在途，且保留 WAL 和恢复标记的两道同步。上限为 8 MiB 未应用发布日志。控制操作与维护仍使用已应用屏障，流水线会停发并等现有批次排空。
- 在途发布一直占用请求 ID、消息序号、回执额度和磁盘预算；重试等待原提案应用后读取回执。客户端超时只结束回包等待，不释放仍可能应用的预留。故障用例暂停两个 follower，验证两批能独立写入 leader WAL、少数派不确认，并覆盖恢复多数派或杀 leader 后按同 ID 重试。

### 发布深度实测

同一台 `ubuntu-bj` 的 NVMe，沿用四分区三 voter、leader 配平 2/1/1、128 B、64 个同步发布协程和 16 条连接，客户端按 slot 直连。新旧 Release 均无埋点且严格刷盘。四种配置交错各跑三轮，每轮 18 s，去掉前 3 s。结果如下：

| 配置 | 吞吐中位数（条/s） | 三轮范围（条/s） | PubAck P99 中位数 |
| --- | ---: | ---: | ---: |
| 改动前，单批 | 20,995 | 20,847–21,024 | 6.120 ms |
| 改动后，深度 1 | 21,036 | 20,932–21,068 | 6.136 ms |
| 改动后，深度 2 | 16,087 | 16,050–16,101 | 7.540 ms |
| 改动后，深度 4 | 15,980 | 15,896–16,001 | 7.742 ms |

深度 1 与改动前接近；深度 2/4 分别比深度 1 少约 24%，因此**保留深度 1 为默认**。在途提案能重叠多数确认，但这组结果不支持在严格刷盘的闭环小消息负载下盲目增加深度。原始日志和脚本在 `ubuntu-bj:~/workspace/db/stream-proposal-pipeline.FY4OZ0EY/` 的 `bench-stream/`、`bench-stream.log` 和 `bench-stream.py`。

另对深度 1/2/4 各做一次短测，在配平后的各分区 leader WAL 取两个稳态采样点，计算新增的完整数据批次与记录数。平均每批分别为 **7.43 / 5.11 / 5.13 条**，同步步骤并未合并。也就是说，提前追加虽然能重叠一部分多数确认等待，但每批两道同步覆盖的消息少了约三成。下一步先保住每次同步的合批密度，再独立验证刷盘合批，不继续盲目加深。采样见 `bench-batch-density.py` 和 `density-final.log`。

### Redis 复用回归

沿用 v17 的 `memory`、单连接 pipeline 64、256 KiB/value 和末尾 `WAIT 1`。同机交替跑三对，含 `WAIT 1` 的吞吐中位数为 **620.64 → 637.47 MiB/s**，SET 批次 P95 中位数为 **27.71 → 28.87 ms**。三对都通过故障恢复及逐值读回；吞吐中位数未降，但这一组的批次尾延迟多 1.16 ms，不能据此宣布尾延迟无退化。原始数据见同目录的 `bench-redis-final/`。

Debug 和 Release 的 `data_dispatch_test` 各通过 15 项；Redis `memory`/`flush` 数据组进程回归中 19 项通过，Java Kafka 用例缺运行依赖、跳过。Stream Release 的 Go race 进程回归在深度 1、4 各通过 24 项。

### 在途提案与合批

- **在途批次与请求合批分开。** 实现不为凑批人为延时，也不在前一批仍占用本地 WAL 时预编码。WAL 可追加时，从已有队列取可安全准入的记录，按记录数、字节数和在途深度限额封批。[Stream 提案](../../../src/server/stream/queue_node.cc) · [Raft 组进度事件](../../../src/server/cluster/raft/runtime/group.cc#L519)
- **单独验证刷盘合批。** 第一轮保留 WAL 单次追加和现有同步顺序，量出单纯重叠多数确认与应用等待的收益。如果剩余耗时集中在本地同步，再验证多个连续日志批次共用一次 WAL 同步和一次恢复标记同步。持久位置只推进到两道同步都完成的连续前缀，仍按各批末偏移释放确认，覆盖段切换和中途崩溃恢复。[WAL 追加限制](../../../src/server/cluster/raft/log/partition_log.cc#L542) · [两道同步](../../../src/server/cluster/raft/log/partition_log.cc#L647)

下面是本地 WAL 已空闲、前一批仍等多数确认时的目标时序。

```mermaid
sequenceDiagram
    participant C as 发布客户端
    participant L as 分区 leader
    participant R as Raft 复制与提交
    C->>L: Publish A
    L->>R: 追加 A，按现有顺序本地持久化
    C->>L: Publish B
    Note over L,R: A 正等多数确认，WAL 已可追加
    L->>R: 追加 B，按现有顺序本地持久化
    R-->>L: 多数持久位置覆盖 A
    L->>L: 按序应用 A
    L-->>C: PubAck A
    R-->>L: 多数持久位置覆盖 B
    L->>L: 按序应用 B
    L-->>C: PubAck B
```

### 两边的兼容条件

| 范围 | 批次规则 |
| --- | --- |
| Redis Raft | 沿用普通 `SET` 的追加与回复水位、连接内 FIFO 和 `WAIT` 按副本应用位置计数。`memory` 与 `flush` 各自沿用既有确认规则。条件 `SET` 和迁移继续按现有应用屏障推进。共享改动以现有 Redis WAL、快照和 Raft RPC 格式为兼容边界。 |
| Stream 普通发布 | 准入以已应用状态加全部在途提案的预留为依据，累计分区序号、请求 ID、回执额度和磁盘预算。同一请求 ID 的重试等原批应用后按已有回执和摘要规则处理。`PubAck` 仍在当前任期的多数持久提交且本地按序应用后发出。 |
| Stream 依赖状态的操作 | 第一轮只放开普通发布。领取、结算、slot 冻结或切换、裁剪和快照仍按现有屏障推进，避免跨过尚未应用的依赖。已发出但结果不确定的提案沿用结果未知语义。客户端超时只结束等待，预留由应用或任期恢复确认的日志边界回收。 |

[Redis 回复和 WAIT 水位](../../cluster/profile/v17-group-scheduling.md#一批-set-如何得到回复) · [条件 SET](../../../src/server/cluster/raft/runtime/data_node.cc#L1145) · [Stream 去重和容量校验](../../../src/server/stream/queue_node.cc#L479) · [磁盘和协议兼容边界](../partitioning.md#slot-方案如何复用-raft-kv)

## 待验证的阶段

1. **复核稳态复制路径。** [深度吞吐对照](#发布深度实测)已测，下一轮固定深度 1，按任期和末偏移关联 WAL 可读、follower 收到数据、本地持久、leader 计票、提交及回包。先分离持久位置回报与下一次 Fetch，再判断是否需要主动发送数据；刷盘合批单独测。[对齐顺序和判据](jetstream-alignment.md#最小实现与验证顺序)
2. **共用层对照。** 用同一版本的 Redis Raft `flush` 沿用上述直连负载和并发口径，测相邻 Fetch 间隔和当前批的持久提交。若相邻间隔在同条件下仍偏高，再记录组执行器准备请求、传输队列入队和 socket 提交时点。刷盘合批作为独立变量配对复测。
3. **两边回归。** Redis 跑原有 `memory` 和 `flush` 回归，覆盖 pipeline、条件 `SET`、`WAIT` 和旧数据恢复。Stream 在至少两批在途时验证同 ID 重试、容量和租约额度、slot 迁移、换主、崩溃重启及单副本磁盘丢失后的重建。恢复后核对已确认消息的可读内容或已提交终态，以及序号和去重回执。故障分别注入 WAL 同步和恢复标记同步边界。[Redis 回归](../../cluster/profile/v17-group-scheduling.md#实现后的防退化验收) · [Stream 回执用例](../../../tests/integration/stream/receipts_test.go#L106) · [Stream slot 迁移用例](../../../tests/integration/stream/partitions_test.go#L421)

## Trace 与复核

实验目录为 `ubuntu-bj:~/workspace/db/jetstream-compare.Napteab6/`。Stream 诊断源码位于 `pubdiag/`，原始 OTLP 位于 `diagnostics/pub-study-*/`。Go 诊断源码位于 `upstream-pubdiag/`，原始客户端与服务端时间戳在 `publish-study/`。Langfuse 中的 Go spans 从完整配对的时间戳转换，Trace 核验清单在 `langfuse-import/verified.json`。

在实验目录可运行以下命令生成已有窗口的统计，按 `pub-study-21` 至 `24` 查看配平后的直连诊断，按 `11`、`12` 查看常规接入，按 `13` 至 `16` 查看早期 NVMe 直连，按 `03`、`04`、`09`、`10` 查看 tmpfs 控制。对称直连的夹具和日志分别位于 `publication-balanced/` 和 `leader-pinned/`。Go 默认直连的端到端原始数据位于 `scale-study/go-default-direct-1/` 和 `go-default-direct-2/`，客户端夹具为 `diagdirect/`。两边都按 slot 直连发布的端到端轮次在 `leader-pinned/` 的 `pub-study-25`、`26`、`29` 至 `31`。

```sh
python3 pub-stats.py
python3 leader-pinned-stats.py --verify
python3 pub-commit-stats.py
python3 scale-client-stats.py
python3 go-direct-e2e-stats.py
PYTHONPATH=proto python3 redis-fetch-crosscheck.py
```
