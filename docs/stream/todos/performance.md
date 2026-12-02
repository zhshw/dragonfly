# 性能验收

在同一台机器、同样的三副本持久确认条件下，对比 Dragonfly Stream 和 Go JetStream。本文记录已完成的对照与剩余测试组合。[性能验收口径](../implementation.md#性能验收)

## 2026-12-02 在 ubuntu-bj 上的 Release 对照

同一台 i7-13700KF、24 个逻辑 CPU，Linux 7.0.0-43，三个 voter 走 loopback，三个目录均在同一块 WD_BLACK SN770 的 ext4 上。旧版和修复版分别是 `df5e087d`、`23ea34c0`（领取合批和转发提交 `e2ce4bd3`，另修复长轮询到期的空结果），GCC 15.2 Release，启用 Folly。二进制 SHA256 前 12 位分别为 `0265337e3940`、`3fea8a967662`。官方 Go 对照由 nats-server `57756b1` 在该机用 Go 1.27.1 构建，版本 2.16.0-dev，SHA256 前 12 位为 `2428a0f5c898`。

所有压测共用 nats.go 1.55.0 客户端。64 个发布协程共用 16 条连接，同步发布 128 B 正文和唯一消息 ID。端到端场景增加 64 个消费协程和 16 条连接，每次 Fetch 8 条，逐条 AckSync。该端到端场景限制客户端最多保留 4096 条未确认消息。纯发布场景只等待 PubAck。两个后端都用三副本文件日志、30 s 租约和总额 2048 的服务端在途限制。单分区连 leader，多分区从三个 voter 接入。Stream 每进程一个 Helio proactor，每个分区有自己的 Raft 执行器。Go 使用运行时默认并行度。[Stream 压测入口](../../../tests/integration/stream/partition_bench_test.go)

Go 为每个物理分区建一个 R3 WorkQueue stream 和一个 R3 durable pull consumer，按同一 ID 的 Redis CRC16 slot 分发，各分区均分消费协程和额度。Stream 使用一个逻辑 consumer 跨组领取。Go 严格组在三个节点运行时均核实了 `sync_always=true`，另测四分区的默认组（`sync_always=false`、`sync_interval=2m`）。默认组使用周期性刷盘，确认时可能仍有数据留在页缓存。Go 的 consumer ACK 和工作队列正文删除也可分属不同组。[Go 组 WAL 与 ACK 回执口径](../implementation.md#与-go-jetstream-对照)

主测试共 60 轮，各组合单独运行三轮，每轮 60 s，去掉前 10 s 预热。正式压测关闭 trace，吞吐、P99 和期末积压分别取三轮中位数，范围列保留三轮端到端吞吐的最小和最大值。纯发布从 Publish 计到 PubAck，端到端从 Publish 计到该条消息完成 AckSync。期末积压为已确认发布数减已完成 ACK 数。这次测量限于单机三副本、同步发布的小消息工作队列。

| 后端 | 分区 | 纯发布（条/s） | PubAck P99（ms） | 端到端（条/s） | 端到端 P99（ms） | 端到端期末积压（条） | 三轮端到端范围（条/s） |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Stream 修复前 | 1 | 13,484 | 7.29 | 2,164 | 1,996 | 4,088 | 2,160–2,172 |
| Stream 修复后 | 1 | 13,577 | 7.19 | 9,382 | 501 | 4,038 | 9,358–9,417 |
| Go JetStream 严格刷盘 | 1 | 15,648 | 7.87 | 1,298 | 496 | 64 | 1,271–1,670 |
| Stream 修复前 | 4 | 18,194 | 7.41 | 7,785 | 1,741 | 3,942 | 1,528–8,442 |
| Stream 修复后 | 4 | 23,510 | 4.96 | 15,644 | 336 | 4,023 | 15,633–15,668 |
| Go JetStream 严格刷盘 | 4 | 15,742 | 9.41 | 3,902 | 98 | 12 | 3,815–3,974 |
| Go JetStream 默认 | 4 | 166,733 | 1.21 | 67,159 | 257 | 4,011 | 66,208–71,011 |
| Stream 修复前 | 8 | 20,016 | 7.09 | 10,632 | 1,652 | 3,959 | 9,772–10,663 |
| Stream 修复后 | 8 | 22,625 | 5.12 | 15,462 | 317 | 4,030 | 15,419–15,676 |
| Go JetStream 严格刷盘 | 8 | 15,022 | 9.42 | 6,505 | 95 | 115 | 1,058–6,733 |

四分区修复后，端到端吞吐达到旧版的 2.01 倍，P99 降低 81%。同样设置为严格刷盘，修复版端到端吞吐是 Go 的 4.01 倍。这组饱和测试中两端实际排队量相差较大，Go 严格组的 P99 为 98 ms。Go 默认配置的端到端吞吐是修复版的 4.29 倍。

单分区修复后，端到端吞吐是旧版的 4.34 倍。纯发布不走领取路径，修复版在单分区仍低于 Go 严格组（13,577 对 15,648 条/s）。修复版从 1 分区增到 4 分区，三个 voter 的 leader 数每轮都是 2/1/1，端到端吞吐达到单分区的 1.67 倍。增到 8 分区，端到端中位数为 15,462 条/s，比 4 分区低 1.2%。在这台共用一块盘的机器和这组客户端并发下，4 分区的扩展未达到原定接近 4 倍的目标。

四分区端到端稳态采样中，修复版三个服务进程合计使用约 2.51 个 CPU 核，设备写入为 124–131 MiB/s（三轮各自的中位数）。Go 严格组有采样的两轮分别使用 8.21 和 8.68 个核。Go 严格组八分区第三轮只有 1,058 条/s，同期设备 flush 平均等待的采样中位数为 2.04 ms，第二轮为 0.16 ms。设备计数覆盖整机，现有采样不能确定这次波动的来源。

### 相同发布速率下的延迟

另在四分区严格刷盘配置下，将 64 个发布协程的计划发送时间错开，合计每秒 2,500 条，每轮 30 s，去掉前 5 s。两端各跑三轮，第二轮交换顺序，继续使用 Fetch(8) 和逐条 AckSync。除了从实际 Publish 开始计时，还在每条消息中携带计划发送时间，计入发布协程等待前一个 PubAck 的延误。

| 后端 | 实际完成量（条/s） | 期末积压（条） | Publish 到 AckSync P99 | 各轮该 P99 的范围 | 计划发送到 AckSync P99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Stream 修复后 | 2,500 | 46 | 533 ms | 128–541 ms | 668 ms |
| Go JetStream 严格刷盘 | 2,500 | 65 | 460 ms | 133–509 ms | 576 ms |

两边在这个速率下都能消化输入。三轮 P99 的范围重叠，修复版的 P99 中位数高于 Go。此组没有采 trace，无法把轮间波动分解到租约、客户端或磁盘。

## 修复前的 OTEL 慢路径

Dragonfly 的 Redis Raft 数据节点和 `streamd` 都通过 `RaftGroup` 执行选主、Fetch 复制、推进高水位和调度 WAL I/O。Redis 的 SET 入口有自己的准入和分片应用队列。Stream 的入口把请求交给 `Queue::Drive`，一个任务依次需要 Enqueue、Lease、Ack 三次状态变化。不同任务的记录可以混在同一 Raft 批次。对应记录达到多数持久提交并应用后，客户端才收到确认。Redis v16 的 SET 实验使用 `memory` 和 pipeline 64，Queue 组固定使用 `kFlush`。[Redis v16 实验](../../cluster/profile/v16-wal-encode-overlap.md) · [组的确认策略](../../../src/server/cluster/raft/runtime/group.cc#L1479) · [队列提交和应用](https://github.com/zhshw/dragonfly/blob/df5e087d7b026221dfab10bed507dc7de8197800/src/server/stream/queue_node.cc#L1004)

Redis 数据节点启动时会创建 TraceSession。生产版 Stream 入口没有把 capture 传给队列组。本次在隔离的 Release 诊断二进制里为每个队列组挂上同一套 `SetTraceCapture`，在入口、租约与严格刷盘处补充时间戳，用仓库的 OTEL SDK 导出 OTLP。每个稳态窗口采 650 ms。四分区场景的三个 voter 共导出 15 份 capture（每个 voter 采 4 个分区和 1 个入口）。服务端按节点、组和任期区分事件，客户端按分区和消息序号关联到 leader，使用同机时钟。[Raft Trace](../../cluster/otel/trace.md) · [Redis 接入点](../../../src/server/cluster/raft/runtime/data_node.cc#L216) · [队列接入点](https://github.com/zhshw/dragonfly/blob/df5e087d7b026221dfab10bed507dc7de8197800/src/server/stream/queue_node.cc#L1435)

### 一条慢消息把时间花在哪里

四分区的两个独立窗口分别记录 140,706 和 144,119 个事件，所有 capture 都完整、零丢弃。从每个窗口内已配对的消息中取端到端最慢的 1%，逐条分解用时，再算各段均值。第一段从调用 Publish 开始，涵盖发布、等待领取和读正文。客户端对同一 Fetch 返回的消息逐条同步 ACK。

| 窗口 | 配对 / 慢尾条数 | Publish → leader 选好本批租约 | 选好本批租约 → Fetch 返回 | 等同批前序消息 ACK | 本条 AckSync | 合计 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 5,448 / 55 | 618.49 ms | 1.62 ms | 19.62 ms | 3.20 ms | 642.93 ms |
| B | 5,552 / 56 | 450.60 ms | 1.66 ms | 76.71 ms | 11.18 ms | 540.15 ms |

窗口 A 中，按消息记录的入队时间到选好本批租约，P50 为 406 ms，P99 为 620 ms。即使只开一个分区、客户端直连 leader，最慢的 13 条消息平均 2,156 ms，其中 2,119 ms 发生在选好本批租约之前。

### 为什么有积压还会返回空

旧版 `Queue::Drive` 能合并多个入队和 ACK，但同一分区只有一个正在读正文的 `take_`，一批提案最多容纳一个 Fetch 的租约。前一批租约提交并应用之前，候选消息仍在 Ready 集合，随后到达的 Take 必须等待才能安全领取。多分区入口把每次分区探测设为 `wait_ms=0`，从轮转起点顺序探测。分区暂忙时入口也会收到零条。跨节点探测、入队和 ACK 共用每个 peer 的 8 条转发连接。[分区准入](https://github.com/zhshw/dragonfly/blob/df5e087d7b026221dfab10bed507dc7de8197800/src/server/stream/queue_node.cc#L1174) · [等待前一批应用](https://github.com/zhshw/dragonfly/blob/df5e087d7b026221dfab10bed507dc7de8197800/src/server/stream/queue_node.cc#L1024) · [入口 Fetch](https://github.com/zhshw/dragonfly/blob/df5e087d7b026221dfab10bed507dc7de8197800/src/server/stream/partition_router.cc#L302) · [转发连接池](https://github.com/zhshw/dragonfly/blob/df5e087d7b026221dfab10bed507dc7de8197800/src/server/stream/partition_router.cc#L248)

- 窗口 A，入口统计 2,574 次探测，其中 1,896 次返回空（74%）。分区端记录了 1,899 次空返回，每次至少还有 769 条 Ready、412 个剩余租约额度，且有另一个 Take 正在读正文，或有一批租约已规划、正在提交。两端以各自的事件结束时间划入窗口，因此相差 3 次。窗口 B 的空探测占 69%，分区端的 1,522 次空返回也都符合上述条件。
- 窗口 A，入队、Take、ACK 等待转发连接的 P99 分别为 17.36、14.78、13.63 ms，获得连接后的请求往返 P99 分别为 5.27、3.93、6.17 ms。单次正文读取 P99 为 0.014 ms。
- 窗口 A，1,603 个 leader 提案从开始构造到观察到应用的 P50/P99 为 1.54/2.57 ms。只选有数据的 3,204 次 follower 复制 Fetch，P99 为 2.12 ms，对应请求返回后等待调度的 P99 为 0.15 ms。Raft worker 排队和 apply 的 P99 分别为 0.041 和 0.056 ms。Redis v15 上秒级的 follower 返回后等待在这个窗口没有重现。

### 慢盘时的提交成本

为严格确认路径补采两个 span，分别从提交 WAL 同步和恢复标记同步算到各自 I/O 回调。以 (voter、分区、任期、批次末偏移) 对齐同一 leader 提案，且要求两段完整落入该提案。两个同步在 leader 上依次执行，副本同时复制，因此不能再把 follower 的 Fetch 耗时加到表里的总时间。[严格刷盘](../../../src/server/cluster/raft/log/partition_log.cc#L647)

| 四分区旧版窗口 | 配对提案 | 两次本地同步合计 P50 | 提案到应用 P50 | 所有配对提案中同步占总时长 | 同期设备 flush 平均等待 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 常见时段 | 1,681 | 1.08 ms | 1.49 ms | 73% | 0.13–0.14 ms |
| 低吞吐时段 | 201 | 10.29 ms | 12.64 ms | 80% | 1.45–1.52 ms |

第二个窗口所在的 16 秒压测只完成 1,106 条/s，端到端 P99 为 3.97 s。这个窗口里单次正文读取 P99 为 0.068 ms，设备 flush 也随两道同步一起变慢。一次只给一个 Fetch 发租约会把提交变慢直接传导到领取速率，大量未确认消息又会把这个差距放大为秒级等待。首轮正式测试的 1,528 条/s 当时未采 Trace，其逐批原因无法回溯。以上设备时间来自同一 NVMe 的系统计数器，无法据此确定固件或其他写入者的行为。

### 客户端积压与 Fetch 大小

旧版两个四分区集群分别在固定 leader 的条件下切换客户端未确认上限，每阶段 18 秒，前三秒预热，切换前排清前一阶段消息。第一个集群依次用 4096、256、4096，第二个集群反向。4096 时吞吐 8,145–8,220 条/s，P99 为 795–824 ms。上限为 256 时吞吐 7,535–7,621 条/s，P99 为 75–77 ms。服务端 `MaxAckPending` 全程相同。这组结果量化了生产速度超过消费速度时，允许积压对延迟的影响。

旧版另一个单分区集群固定 leader、积压上限 4096，依次把 Fetch 大小设为 1、8、16、1，分别完成 341、2,129、3,851、345 条/s。客户端并发和持久策略相同。旧版一批租约只服务一个拉取请求，小 Fetch 让每次提交覆盖的消息数很少。

## 修复后按相同埋点复测

并发 Fetch 在分区内分别预留消息和额度、并行读正文，按顺序将多份 Lease 放进一个 Raft 提案。入口按 peer 的 HELLO 并发限额合并已排队的转发帧，按 correlation ID 返回响应。已观测到空队列或额度用尽的长轮询到期后返回空结果。已发出但断连前未获回执的转发返回结果未知。实现及领取时序见[分区设计](../partitioning.md#并发-fetch-如何共用一次提交)。

| 四分区，650 ms 窗口 | 旧版 A / B | 修复版 A / B |
| --- | --- | --- |
| 入口空探测 / 总探测 | 1,896/2,574 · 1,541/2,236 | 1/1,123 · 2/1,195 |
| 与其他 Fetch 共用持久提交的 Fetch 占比 | 0% · 0% | 77.9% · 77.8% |
| 一次跨节点写入的平均请求数 | 1 · 1 | 1.90 · 2.57 |
| 消息入队到 leader 选好租约，P99 | 620 ms · 472 ms | 289 ms · 282 ms |

修复版两窗各导出 15 份完整 capture，分别含 103,527、108,138 个事件，均无丢弃。单分区另一个窗口的 103 个含租约提案服务了 690 个 Fetch，平均每个提案承载 6.70 个，三副本仍按原来的 WAL 与恢复标记顺序同步。

在最终版本上，Release 的 23 个 Go 进程用例和 Debug 的 123 个 DFLY CTest 全部通过。Release、Debug 和 ASan/UBSan 各用 Go race 连跑三轮两项并发回归，覆盖转发中杀掉 leader、按原 ID 重试和两个消费者争抢最后一个额度。Redis `dragonfly` 的 Debug 和 Release SHA256 分别以 `c4f5bece859a` 和 `f5acd1bea6ce` 开头，与通过旧版七节点升级验证的二进制逐一相符。[并发用例](../../../tests/integration/stream/partitions_test.go) · [旧 Redis 升级基线](multi-partition.md#redis-raft-兼容基线)

实验目录为 `ubuntu-bj:~/workspace/db/jetstream-compare.Napteab6/`。其中 `client/upstream_fixture_test.go` 给出 Go 对照的静态分区和集群配置，`logs/` 保存 60 轮原始结果，`paced/` 留存固定发布速率的客户端和六轮结果。`diagnostics/` 留存逐节点 OTLP、解码后的事件、客户端时间戳和运行日志。旧版典型窗口为 `trace4-e2e-a/b`，慢盘窗口为 `strict4-repeat`，修复版为 `verified4-a/b`。在该目录运行以下命令即可复核。

```sh
python3 audit-matrix.py --verify
python3 matrix-stats.py --verify
python3 stages.py
python3 fix-stats.py
python3 resource-stats.py
```

## 纯发布 PubAck 的逐阶段对照

两边客户端按 slot 直连 leader 的 PubAck 分段对照、follower Fetch 回报链路、原始 Trace 和刷盘控制见[性能阶段分析](../profile/stage-analysis.md)。单分区单发布者在 tmpfs 上直连各自 leader 的一轮独立控制中，Stream 和 Go 严格组分别为 5,640、3,779 条/s。

## 为什么增加分区追不上默认 Go JetStream

四分区正式基准里，默认 Go 的纯发布和端到端吞吐分别为 Stream 的 7.09 倍和 4.29 倍。只在 Go 上把刷盘从默认改为 `sync: always`，这两项从 166,733 和 67,159 条/s 降到 15,742 和 3,902 条/s。两版 Go 都使用 R3 WorkQueue stream 和 R3 durable consumer。默认模式仍会复制并应用发布、投递和 ACK 的状态，WAL 写入可以先留在页缓存。对于本次 AckExplicit pull consumer，Go 在 consumer 组取得多数并应用投递记录后才发正文，ACK 回执也等 consumer 组应用，随后正文回收走 stream 组。Go 的每个物理分区有两条独立的 Raft 提交流水线，leader 能缓存多个未提交的 append。[Go WAL 配置](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L4115) · [Raft leader 批处理](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/raft.go#L3779) · [投递门槛](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/consumer.go#L6032) · [ACK 应用](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L9442)

### 四到八分区把同一批并发切成更小的提案

用相同 Release 诊断二进制，在原 NVMe 上按 4、8、8、4 分区顺序执行四个独立的 650 ms 采集窗口。四、八分区分别有 15、27 份清单，每份都与实际事件数一致且零丢弃。表中每个范围取该分区数两个窗口的最小和最大值。两次同步合计按同一 voter、分区、任期和末偏移匹配，要求两个同步区间都完整落在提案起止内。

| 650 ms 稳态窗口 | 4 分区 | 8 分区 |
| --- | ---: | ---: |
| leader 提案数 | 1,317–1,383 | 2,533–2,545 |
| 每提案平均记录数 | 14.63–14.77 | 7.45–7.47 |
| 每个含租约的提案平均服务的 Fetch 数 | 1.79–1.81 | 1.18–1.19 |
| 每个提案平均签发的投递数，含无租约提案 | 6.87–6.94 | 3.49–3.51 |
| 提案到应用 P50 | 1.76–1.87 ms | 1.97–1.99 ms |
| leader WAL 和恢复标记两次同步合计 P50 | 1.04–1.06 ms | 1.16–1.18 ms |
| 同步占所有匹配提案总时长 | 55%–58% | 58%–59% |
| 空探测 / 全部探测 | 0/1,186、5/1,148 | 0/1,111、2/1,111 |
| Raft worker 排队 P99 | 0.062–0.066 ms | 0.025–0.027 ms |
| 转发连接等待 P99，各操作范围 | 1.75–2.35 ms | 1.77–2.19 ms |

同一分区的 Enqueue、Lease 和 ACK 进入同一条日志。下一批提案要等前一批应用、当前日志没有待完成 I/O，且日志尾等于高水位。按各窗口所有 leader 提案时长之和除以分区数和采样长度，提案占据约 98%–99% 的分区时间。八分区让提案数约翻倍，但每批签发的投递数约减半。各分区投递数差异小，八分区两窗的 8 个 leader 各发出了约 1,100 条消息。空探测几乎消失，转发连接等候和 worker 排队也没有随分区数显著增加。[分区提交门槛](../../../src/server/stream/queue_node.cc#L1032) · [两段严格同步](../../../src/server/cluster/raft/log/partition_log.cc#L647)

客户端配对数据覆盖 8,856–9,520 条消息/窗。四分区每条 `AckSync` 平均 3.72–3.88 ms，八分区为 3.98–4.01 ms。将每次 Fetch 的等待均摊到该批，再加逐条等待 ACK，平均每条占用一个消费协程 4.26–4.42 ms 和 4.49–4.54 ms。64 个消费协程持续串行等回复，于是两者都约落在 14k–15k 条/s。八分区两窗内最慢的 1% 平均用 340–343 ms，其中 305–309 ms 发生在从发布到 leader 选出租约的阶段。真实分区活动、客户端等待和积压是不同层级的指标，分区 P99 不能直接与端到端 P99 相加。

### 去掉物理设备等待后的差距

控制实验保持同一套 Release 二进制、R3、64 个发布协程、64 个消费协程、Fetch(8) 和逐条 AckSync。在相同主机将本轮三个数据目录放在 tmpfs 上，双方仍然走原来的刷盘代码，文件系统不需要把同步请求落到 NVMe。各轮 26 s，去掉前约 4.3 s。Stream 四分区端到端两次用 ext4 和两次用 tmpfs，其他表项为单轮控制。tmpfs 数字只用于分析路径。

| 后端与存储 | 分区 | 纯发布（条/s） | 端到端（条/s） |
| --- | ---: | ---: | ---: |
| Stream / ext4 | 4 | 23,510（正式基准中位数） | 15,681–16,187 |
| Stream / tmpfs | 4 | 37,942 | 21,997–24,337 |
| Stream / tmpfs | 8 | — | 19,761 |
| Go JetStream 严格刷盘 / tmpfs | 4 | 163,154 | 69,880 |
| Go JetStream 默认 / ext4 | 4 | 166,733（正式基准中位数） | 67,159（正式基准中位数） |

物理盘等待会显著限制两边严格刷盘的速度。把盘等待去掉后，四分区 Go 严格组在 tmpfs 的端到端吞吐是 Stream 的 2.87–3.18 倍，纯发布是 4.30 倍。纯发布的差距发生在进入领取和 ACK 路径之前。Go 默认组在 tmpfs 上的一轮端到端达到 74,097 条/s。

tmpfs 上再用诊断二进制采两窗。四、八分区的两道 leader 同步合计 P50 只剩 0.012、0.014 ms，约占配对提案用时的 1%，但提案到应用 P50 仍为 1.27、1.53 ms。再以同一末偏移和任期关联 follower 的带数据 Fetch、下一次 Fetch 报告该位置和 leader 高水位，保留高水位推进前只观测到一个报告的完整样本。四分区匹配 1,839 个提案，八分区匹配 3,147 个。leader WAL 写完至 follower 数据 RPC 返回的中位数分别为 0.77、0.78 ms，follower 收到数据至下一次 Fetch 上报该位置分别为 0.31、0.63 ms。两条链路按同机单调时钟配对，前者包含当时的 Fetch 和接收调度。后者包含 follower 记录和发起下一次 Fetch 的用时。只靠减少 leader 同步无法缩短这些区间，单批提交门槛会让每批承担这段复制和报告成本。[Fetch 持久位置回报](../../../src/server/cluster/raft/runtime/group.cc#L1437)

Go 默认组另采了 20 s 的客户端时间戳。1,125,813 条成功 ACK 中，单条 `AckSync` 平均 0.741 ms，成功 Fetch 平均 1.056 ms，把 Fetch 等待均摊后每条占用消费协程 0.945 ms。64 个串行消费协程对应约 67.7k 条/s，实测为 67.55k 条/s。Stream 四分区同类窗口的 4.26–4.42 ms/条和 Go 默认的 0.945 ms/条说明了相同并发数下端到端吞吐如何拉开。严格 Go 的独立窗口中单条 ACK 平均为 6.19 ms，成功 Fetch 为 20.07 ms。Go 的分段数据来自客户端，未从服务端 Trace 拆分其等待。

### 并发与入口对照

八分区的正式负载用 64 个发布、64 个消费协程，各占 16 条连接。用同一 Release 在 ext4 上只把两端一起增至 128 个协程、32 条连接，端到端从首尾对照的 15,341–15,451 条/s 提升到 21,720 条/s。只将消费侧增至 128 个时，完成 13,734 条/s，期末积压 361 条。两端仍为 64 时，将每次 Fetch 从 8 增至 16，八分区完成 16,437 条/s，四分区为 16,909 条/s。这些是单轮变量对照，服务端在途上限与持久化配置一致。

把每个 Stream 进程的 Helio proactor 从 1 调到 4，ext4 的四、八分区单轮分别是 18,215 和 17,965 条/s，tmpfs 的四分区是 18,777 条/s。增加入口线程未解除四到八分区的吞吐平台。Go 默认组在 ext4 补测的四分区为 68,387 条/s，八分区两轮分别为 64,729 和 66,681 条/s。单机配置下，默认 Go 在这个负载里也未从四到八分区获得收益。 四分区同轮稳态采样中，Stream 三个进程合计使用约 2.5 个 CPU 核，Go 默认约 17.2 个。现有分段和线程对照说明两者能重叠的工作量不同，进程总 CPU 数本身不能定位一条关键路径。

这批补测在 `ubuntu-bj:~/workspace/db/jetstream-compare.Napteab6/`，包括 30 轮成功且互不重叠的补测。Go 两次短测第一次在启动阶段返回 `no responders`，保留初始日志，重跑后取成功结果。实验脚本与逐秒资源计数保存在该目录和 `scale-study/`。OTEL 对照可运行 `python3 scale-trace-stats.py`、`python3 scale-commit-stats.py`、`python3 scale-client-stats.py`。

新采的六个 OTEL 窗口已导入 Langfuse，126 条 Trace、868,107 条观测全部与采集清单核对一致。[四分区 NVMe](http://172.31.23.2:3007/project/dragonfly-performance/traces/6a66639c6d2d61cb6af832fa0578e3a0) · [八分区 NVMe](http://172.31.23.2:3007/project/dragonfly-performance/traces/0e65b41cb979df491a4127961383d5f9) · [四分区 tmpfs](http://172.31.23.2:3007/project/dragonfly-performance/traces/91908d0e7ec5d12d11a5b497f2d98708) · [八分区 tmpfs](http://172.31.23.2:3007/project/dragonfly-performance/traces/d06ef535060cc75b5ac32fac86ee2898)

## 历史 Debug 数据

ubuntu-bj，Debug 构建，单机三副本，loopback：

| 场景 | 结果 | 来源 |
| --- | --- | --- |
| 16 连接 NATS 发布 | 约 6.7k 到 8.3k msg/s，P99 7 到 13 ms | `TestNATSBatchedCommits` |
| 10 万条积压时回收快照 | 分区线程阻塞约 6 ms | `TestCompactionBlockingWithBacklog` |

这些是 Debug 构建上的功能测试顺带测的，不能拿来和 Go 对比。

## 准备

- [x] **Release 构建。** 用 `WITH_RAFT_FOLLY=ON` 的 Release 二进制，记录编译选项和提交号。
- [x] **Go 对照组。** nats-server `57756b1`，三节点 R3，文件存储，WorkQueue 保留，durable pull consumer。分别测量 `sync: always` 和默认同步配置。
- [ ] **压测客户端。** 两边都用 `nats.go`，同一个程序，只换地址。同步 Publish、Fetch、AckSync 已测。生产侧 `PublishAsync` 加在途上限仍待测。
- [ ] **环境记录。** CPU、内核、磁盘型号和 fsync 延迟，每轮前用 `fio` 测一次 4 KiB 同步写延迟。

## 测试组合

| 负载 | 消息大小 | 连接数 | 指标 |
| --- | --- | --- | --- |
| 串行发布 | 128 B | 1 | 每条确认延迟 P50/P99 |
| 并发发布 | 128 B、4 KiB | 16、64 | 确认吞吐、P99、每次 fsync 覆盖的消息数 |
| 端到端 | 128 B、4 KiB | 16 生产 + 16 消费 | 完成任务数/s、P99、稳态积压 |
| 大消息冷积压 | 256 KiB | 4 生产 + 4 消费 | 吞吐、磁盘读写字节、RSS |
| 换主 | 128 B | 16 + 16 | 杀掉 leader 到首个成功确认的时长，期间失败和重试次数 |
| 多分区 | 128 B | 64 生产 + 64 消费 | 1、4、8 分区的总吞吐和 P99。单分区结果与 slot 路由前对比 |

每个组合跑 3 轮，每轮至少 60 s，去掉前 10 s 预热。

## 清单

- [ ] **压测工具。** 放在 `tests/integration/stream/bench`，输出 CSV，列与上表一致。
- [ ] **服务端统计。** INFO 增加累计提交批次数、fsync 次数和合批记录数，压测前后各取一次求差。
- [ ] **跑完对照表。** 128 B、1/4/8 分区同步负载见本文。4 KiB、大消息冷积压和切主时延仍待测。
- [ ] **分析差距。** 每项落后超过 20% 的组合，用 trace 定位是合批、follower 追加、正文读取还是客户端解析，并在 [issues](../issues/README.md) 里记一条。follower 追加的瓶颈对应 [Folly follower 异步追加](follower-async-append.md)。
