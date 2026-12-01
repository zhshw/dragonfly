# 实施与验收

## 代码落点

| 模块 | 实现任务 |
| --- | --- |
| 进程与目录 | `streamd` 启动队列端口和分区。`raft_storage` 增加队列组身份及目录校验。数据与复制端口从各自地址加载。Redis 使用独立的 `dragonfly` 可执行文件。 [启动入口](../../src/server/stream/stream_main.cc) · [目录格式化](../../src/server/cluster/raft/bootstrap/raft_storage.cc) |
| Stream 协议 | 协议编解码、Folly listener、分区路由和请求会话位于 `src/server/stream/`。应用接口接收结构化请求，完成结果与连接生命周期解耦。 [Stream 协议](protocol.md) · [Folly I/O](io.md) |
| 分区运行时 | 新增队列分区和状态机。扩展 `RaftGroup::Kind`、topic ID/name、目录和静态启动；显式选择 flush、提交回调及业务批次限制。复用 election、Fetch、成员变更、快照数据传输和本地 apply 门槛。 [RaftGroup](../../src/server/cluster/raft/runtime/group.h) · [组打开与 topic 区分](../../src/server/cluster/raft/runtime/group.cc#L1428) |
| 持久存储 | 在队列状态机解码版本化记录，建立顺序、租约、回执及位置索引。为批次正文实现有界 Folly 读，新增快照验证和提交回收 T。常规 follower 追加由 Folly 文件 I/O 续接现有持久发布顺序。 [分段日志接口](../../src/server/cluster/raft/log/partition_log.h) · [保存与恢复顺序](storage.md) |
| 客户端 | 先写最小测试客户端和协议向量，再实现重连、leader 发现、并发和重试。生产者和 worker 最早可通过真实 Stream socket 验证。 |

队列集成通过 CMake 加入 Folly 目标和 Linux 构建，使用现有 Raft Folly 链接项。主干的 codec/state machine 单测可独立运行。对新分支单独检查采用 Folly 的成功和错误日志，确保实验使用队列端口实际启动的网络后端。 [Folly 构建选项](../../CMakeLists.txt#L98) · [Stream 构建与测试目标](../../src/server/stream/CMakeLists.txt)

## 实现顺序

单分区通过 Folly 读取已提交正文，采用 leader 异步普通追加和 follower 同步追加。磁盘预算不足时拒绝新正文，保留租约与确认所需空间。队列按已提交的 `TrimPrefix` 回收终态消息的旧段后恢复写入。 [实现清单](todos.md) · [回收设计](storage.md)

多分区控制面要支持分区创建、查询和成员调整的幂等流程。队列元数据走专用记录，slot 分配和 Redis node 约束继续服务 KV。控制组决定期望布局，分区项中的 active voter 和 term 由数据组已提交状态决定。动态扩分区需要约定生产者的分区键映射和待重试请求的原分区。删除队列需要先收紧写入和投递、提交终止，再由各副本验证身份后释放目录。跨队列原子操作、多个独立消费组、跨分区 DLQ、长期回放等可按实际需求单独排期。

## 单元和进程测试

优先扩展已有日志、恢复标记、快照和 quorum 测试。新增队列测试聚焦新状态机与协议。现有集成夹具包含三票切主、recovery、snapshot transfer 和网络阻断，可复用进程管理、故障注入和 DescribeQuorum 探针。 [数据组夹具](../../tests/integration/raft_data_group_test.py) · [落后副本](../../tests/integration/raft_snapshot_stall_test.py) · [Raft 验收命令](../cluster/todos.md#复现命令)

在 Linux 上用 `WITH_RAFT_FOLLY=ON` 构建，安装 Go 1.26 或更新版本。Go 测试会准备三个独立目录、启动三个真实进程并发现当前 leader。原生协议和 NATS 入口共用三副本夹具。 [进程夹具](../../tests/integration/stream/cluster_test.go) · [原生协议测试](../../tests/integration/stream/native_test.go) · [NATS 测试](../../tests/integration/stream/nats_test.go)

```sh
ninja -C build-dbg dragonfly streamd raft_storage nats_session_test queue_state_test partition_rpc_test
ctest --test-dir build-dbg --output-on-failure -R '^(nats_session_test|queue_state_test|partition_rpc_test)$'
cd tests/integration/stream
GOWORK=off go test -v -count=1 ./...
```

测试默认使用仓库根目录的 `build-dbg/streamd`，可用 `STREAMD_PATH` 指定其他构建的二进制绝对路径。`raft_storage` 位于同一目录。`-run TestNATSThreeReplicas` 可单独运行官方 `nats.go v1.55.0` 验收。

`-run TestNATSLogReclamation` 用小段和小配额触发真实回收。Go 测试用 `cc` 构建一个仅加载到测试进程的故障辅助库，在发布日志起点前、起点落盘后，以及落后副本重置到快照但尚未拉取尾部日志时停止进程。重启后验证 ACK 回执、同 ID 去重、可用容量和剩余任务正文。 [回收进程用例](../../tests/integration/stream/retention_test.go)

`-run TestNATSReceiptWindows` 验证回执表满时的写入背压、旧任期未提交淘汰时的切主、重启和快照容量。三个副本升级后，首次启用时一起设置入队窗口 `--stream_enqueue_receipt_ms`、ACK 窗口 `--stream_ack_receipt_ms`、入队回执上限 `--stream_max_enqueue_receipts` 和 ACK 回执及活跃任务的合计上限 `--stream_max_ack_receipts`。这四项缺省为 `0`，初次启用时均须设置正值。已提交的策略随日志和快照恢复。 [Go 回执用例](../../tests/integration/stream/receipts_test.go)

队列进程可用 `--stream_nats_listen=127.0.0.1:<port>` 启用独立兼容端口，凭据为用户 `stream` 和 `--requirepass`。当前支持预置的 `WORK`、`WORKERS` 和 `work.tasks`，通过 `nats.Bind` 绑定并调用 `PublishMsg`、`Fetch`、`AckSync`。用例通过原生 `INFO` 找到新 leader，再建立 NATS 连接。过期 token 的 `AckSync` 返回 `nats.ErrNoResponders`。 [NATS 会话](../../src/server/stream/nats_session.cc)

| 场景 | 判据 |
| --- | --- |
| Enqueue 回包前 leader 退出 | 把故障钉在追加前、写盘后、多数提交后及 apply 后。相同请求重试，提交过的批次返回同一 ID，未提交的批次可被尾部修复或按同 ID 补写。payload 和顺序与原请求一致。 |
| TAKE 已提交但未发出 | 连接断开或 leader 退出，恢复后有效租约仍占 in-flight。到期提交后重投，attempt 增加且 token 更换。 |
| ACK/NACK 与到期竞争 | 各复制节点和重放后得出相同状态。收到新 token 后旧 token 无法确认当前尝试。ACK 提交后丢响应，重试返回原回执。快照删除正文后回执仍按窗口可用。 |
| leader 隔离及控制面提示过期 | 孤立 leader 无法产生新的已提交成功。活跃多数派可接班。旧 hint 触发重试，客户端持有的更高 term 路由保持有效。 |
| 时钟变化和长期等待 | 注入 leader 时钟偏差及切主，过期满足时间策略。等待者记录和取消有界，连接关闭释放长轮询，慢连接不会阻塞其他连接的 ACK 和 Raft 进展。 |
| 快照与连续积压 | 构造 [C/T 例子](storage.md#例子) 的跨段 ACK，限制 follower 只收到快照或部分尾部，检查恢复门槛。覆盖晚 ACK、Failed 保留、滚动回收和旧快照传输中途失效。只剩一票可推进持久位置时，不能返回提交成功。 |
| 文件失败与整组重启 | 在 segment 同步、恢复标记同步、snapshot rename、截断标记发布及 unlink 插入故障。测试短读、短写、ENOSPC、本地盘损坏、停机时迟到的 I/O。恢复后的消息集合及摘要对齐已提交历史。 |
| 背压与慢读 | 逼近物理磁盘水位后拒绝新正文，已有任务仍可完成并回收。堆积网络发送并维持半开连接，检查在途、队列字节、文件句柄和通知数上限。 |
| 原有 Raft KV | 同一构建跑 GET/SET、条件写、WAIT、迁槽、切主和恢复。与同配置基线配对核对吞吐和延迟。 |

三副本端到端测试记录客户端可见结果以及组内实际提交位置。用可注入时钟、复制阻断和 I/O 完成屏障定位故障，避免只用 sleep 推测已提交。对结果未知的操作按最终日志核对。进程重启验证恢复逻辑，设备掉电持久性另用能够验证落盘条件的环境测试。

## 性能验收

在 Linux 上按[当前 Folly 构建](../cluster/io_uring.md#folly-编译变体)构建 `streamd`、`dragonfly` 和相关单测目标，运行对应的队列及现有 Raft 集成测试，再做性能测试。改动代码时按仓库约定运行 `pre-commit run --files <files>`。

### 与 Go JetStream 对照

最有机会取得稳定优势的场景是**多连接、高并发、小消息的批量入队和批量处理**。Folly 提供可控的连接缓冲和批量写链。同分区合批可以摊薄同步次数，一份正文保留在 Raft 日志中，省去单独的 payload 物化路径。每个任务仍要经历 Enqueue、Lease、Ack 三道提交边界，共享分区和磁盘预算。Go JetStream 本身也会合并写缓冲、聚合 Raft append，并把复制 Stream 的正文 filestore 同步推到快照 flush。Go 的 ACK 回执由 ConsumerStore 应用后发出，正文删除还需要 Stream 组处理。这笔删除开销应计入稳态运行和磁盘写入，ACK RTT 只测客户端实际等待的部分。 [NATS 写批次](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/client.go#L1779) · [Raft append](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/raft.go#L5754) · [Stream filestore 同步](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/stream.go#L1120) · [ACK 应用](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L9413)

| 负载 | 预判与需要验证的关键路径 |
| --- | --- |
| 单连接、串行持久入队 | 优势最难兑现。Go leader 先执行 `storeToWAL` 再发 append。Dragonfly 可在 leader WAL 写完成后就把数据交给 follower，重叠两边的刷盘。现有 follower 仍需完成本地追加，再用下一次 Fetch 报告持久位置。段和恢复标记还有两个有序同步屏障。比较 leader/follower 同步的重叠、每批等待及跨节点收发时序。 |
| 多连接、小消息、批量 | 测每次同步覆盖的消息数、满负载 CPU、每条完整处理任务的拷贝和实际出队速率。分区串行应用、握手后的 parser 或 TLS 可能先饱和。 |
| 大消息、冷积压 | 单日志可以减少正文物化写入。读取可能被批次读放大、冷读和最老任务钉住旧段抵消。测页缓存命中和冷读两组，比较物理读写字节、RSS、每秒成功确认量和回收滞后。 |

当前 Dragonfly 的 Folly/Helio SET 同机配对结果随并发变化，样本区间有重叠。这些结果提供了排队和刷盘的验证方法。实现时先跟踪最小工作队列的延迟，优先验证合批、follower 异步追加和正文读取。异步 follower 追加可以释放组执行器处理其他事件，但该 follower 的下一次 Fetch 仍依赖本批持久化。以实测跟踪为依据，分别处理 worker 阻塞、同步次数和复制进度。 [Dragonfly 已有实测](../cluster/io_uring.md#同版-liburing-215-的实测对照) · [leader 早期提供 WAL 字节](../../src/server/cluster/raft/quorum/fetch_replication.cc#L228) · [持久发布顺序](../../src/server/cluster/raft/log/partition_log.cc#L629)

性能主对照使用同一 Linux 平台、磁盘和网络，在两侧都配置三个 voter、文件存储、相同批量与积压，使用相同的 TLS 条件。Go JetStream 持久对照设置 `sync: always`、R3 Stream、R3 durable Consumer、WorkQueue 保留、pull 和同步 ACK 回执。另记录 Go 的常规同步配置及其持久语义，用于说明运行配置的代价。每轮先验证实际 WAL 同步策略、消息确认和切主后恢复。 [NATS sync 配置](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/opts.go#L2747) · [组 WAL 配置](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L4120)

报告两条成绩。**生产侧**用收到成功确认的入队消息数和 P50/P95/P99。**端到端**以成功完成领取及确认的任务数为准，另外报告同等负载下的 P99、CPU、磁盘读写、稳态积压以及切主和重建时长。按轮记录两侧二进制、实测在途数、合批分布和 fsync 次数。先在单分区判定差异，再测多分区的扩展曲线。
