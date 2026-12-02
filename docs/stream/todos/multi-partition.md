# 多分区控制面

本清单跟踪一个逻辑工作队列在多个三副本 Raft 组上的实现。Redis hash tag、NATS 逻辑桶和物理归属的约定见[分区设计](../partitioning.md)。发布与迁移时序以该文档为准。

## 现状

- `--stream_partition=P --stream_partitions=N` 打开分区 `P..P+N-1`，上限 64。每个分区一个 `RaftGroup`，各有目录、日志、Folly 执行器和状态机，leader 各自选举。
- 一个 `RaftServer` 由 `PartitionRpc` 按请求中的 partition 转发 Vote、BeginEpoch、EndEpoch、DescribeQuorum、Fetch、FetchSnapshot。未知分区、无分区或多分区的请求不进入任何组。成员变更 RPC 仍关闭。
- Stream 监听按 `resource.partition` 投递，未知分区返回 `UNKNOWN_PARTITION`。原生 `ENQUEUE_KEY` 和 NATS 共用 Redis slot 规则。NATS 入口支持跨节点转发、跨分区 Fetch 和按签发组 ACK。
- 验收：[partitions_test.go](../../../tests/integration/stream/partitions_test.go) 3 节点 × 4 分区，停一个节点后只有它领导的分区换主，全部重启后各分区按自己的日志恢复。 [partition_rpc_test.cc](../../../src/server/stream/partition_rpc_test.cc)

首分区持久化队列初始归属和 NATS 映射，各组独立回放自己的队列快照。三节点进程测试覆盖从 4 组重启为 6 组，旧 ID 仍返回原分区和序号。启动范围若排除任何已有组，进程在监听前报错。修改已绑定的映射会停止路由准入。当前 Redis controller 维护 KV 的 broker、数据组和 slot 归属。当前由首队列组记录管理请求，支持在这三个 voter 上承载的各分区间在线迁槽。按 broker 动态放置分区和改变成员仍待接入。[队列进程](../../../src/server/stream/queue_node.cc) · [controller](../../../src/server/cluster/raft/runtime/controller.cc)

### Redis Raft 兼容基线

2026-12-02 在 `ubuntu-bj` 上，以旧发布包 `dragonfly-raft-release-1a1c1f71` 创建七节点 Redis Raft 集群，旧包通过随包 SHA256 校验。下列两个场景分别用当前 Folly Debug 和 Release 的 `dragonfly` 验证。每次都在原目录上逐个或整群替换重启，七个节点最终全部升级。旧版、当前 Debug（启用搜索）和当前 Release 可执行文件的 SHA256 前 12 位分别为 `5f89b8c8b8f7`、`c4f5bece859a` 和 `f5acd1bea6ce`。

| 旧版留下的状态 | 新版实测结果 |
| --- | --- |
| 两个数据组都已有确认写入，整群退出并移除初始拓扑文件 | 七节点从原盘恢复，slot 范围、Redis 节点 ID 和已确认的值一致。 |
| slot 42 在迁移中已冻结，源 voter 已生成快照 | 源 voter 用新版恢复后仍对该 slot 返回 `TRYAGAIN`，相邻 slot 可读写。目标 voter 恢复后迁移完成，归属从组 10、代次 1 变为组 20、代次 2。再次整群原盘重启，多 DB 数据和切换后的写入均可读回。 |

两项升级用例分别复用 `test_recover_confirmed_values_without_bootstrap_after_cluster_crash` 和 `test_submit_query_and_recover_management_request` 的断言。复现升级时，设置 `RAFT_INITIAL_DRAGONFLY_PATH` 为旧包、`DRAGONFLY_PATH` 为新版可执行文件。夹具用旧包格式化并首次启动，后续每次重启使用新版，两个用例均检查最终的七个进程。条件写与 `WAIT` 单独在新版集群验证。[七节点夹具](../../../tests/integration/raft_data_group_test.py)

## 实施清单

- [x] **静态分区。** 同进程多组独立选主和恢复，原生 Stream 请求按 queue UUID 与 partition 投递，Raft RPC 按分区分发。
- [x] **代码边界与旧版本兼容。** 将队列目录适配、NATS 路由、回执编解码和排空状态放在 `src/server/stream/`。共享 Raft 代码只接入组分派和可兼容演进的接口。队列新增记录只进入队列组的 WAL 和快照，Redis 旧节点继续按原格式读写 KV 日志。[复用边界](../partitioning.md#slot-方案如何复用-raft-kv)
- [x] **稳定取键和 slot 归属。** 固定每个队列的取键规则，复用 Redis 标准花括号 tag 和 `KeySlot` 计算。区分路由键与去重 ID，只有缺省业务键时按 ID 路由。先以静态配置均分 slots，在消息与入队回执上记录 slot。在接收端以 slot、generation、冻结状态约束入队，旧归属返回 `MOVED`，冻结返回 `TRYAGAIN`。定义旧单分区数据第一次拆分前的索引重建或排空流程。
- [x] **NATS 多分区发布。** 入口按归属快照选 leader，本地直接提交、远端转发，收到旧路由或暂时冻结的响应时在期限内按原 ID 重试。配置 `partition(N, …)` 的队列按 NATS 计算固定逻辑桶并以桶编号取 slot。客户端可见的 subject 只由映射配置决定。[发布时序](../partitioning.md#发布和回执时序)
- [x] **跨分区消费。** 对同一逻辑 consumer 合并拉取、轮转有积压的分区、唤醒长轮询并实施总在途上限。ACK reply subject 编入签发组，ACK、NACK、续租及终止在该组结算。声明并验证发布序号、按 subject 条件发布和查询的适用范围。[兼容范围](../partitioning.md#natsgo-兼容范围)
- [ ] **controller 队列目录。** 以 queue UUID 隔离 slot 表，记录分区组、成员、leader 和每次归属变更的 expected generation。复用元数据日志、broker 心跳及 `ctl:req:` 幂等管理请求，让节点按分配打开组并生成入口快照。
- [x] **slot 迁移。** 实现冻结、分块导入、切换归属、源组排空、目标组放行和源组清理。导入窗口内的入队回执以及所支持的 subject 索引，保留原分区、序号和回执有效期。各阶段绑定迁移 ID 与代次。仅对排空的 slot 放行，保留源组的旧租约结算与 ACK 重试能力。[迁移时序](../partitioning.md#slot-迁移时序)

## 验收

三副本进程用例已覆盖旧单分区扩容、旧序号与 ACK、在线迁移往返、带在途租约的整群重启、共享额度，以及逻辑桶在迁槽与扩容后的过滤。下表保留各项验收口径；不同 broker 放置和每个迁移阶段独立注入故障仍待验收。[三副本进程用例](../../../tests/integration/stream/partitions_test.go)

`ubuntu-bj` 的 NVMe/ext4 上，Debug 和 Release 均通过完整的 Go Stream 进程测试，旧数据由 `b51f87ad` 的队列进程写入。启用搜索并使用 LLD 链接的 Debug 构建通过全部 123 个 `DFLY` CTest。ASan/UBSan 构建通过队列状态机、NATS 会话、Raft RPC 分派三个 CTest，并通过共享在途额度、带租约迁槽、旧单分区拆分和 Redis 前缀 tag 四个三副本进程用例。

关闭搜索并使用 GNU ld.bfd 时，110 个 Debug CTest 中有 107 个通过。`page_usage_stats_test`、`blocking_controller_test` 链接失败，`rdb_test` 的八个搜索恢复用例失败。这三项异常已在拆分前的 `b51f87ad` 上复现。

在启用搜索的 Debug 构建中，`TestLeaseClockIgnoresWallClockSkew` 有一次从首次领取到换主后重投耗时 7.218 秒，超过用例的 7.2 秒上限。日志显示第 2 任期未选出 leader，第 3 任期选举成功。相同二进制单独连跑 5 次和随后整套测试中的该用例均通过，复验沿用原有时间上限。

| 场景 | 通过条件 |
| --- | --- |
| Redis Raft 旧数据与协议 | 用旧版 Redis Raft 生成有已确认写入、slot 归属和快照的目录，以新版原盘重启，核对 `GET`、条件写、`WAIT`、`CLUSTER SLOTS`、`MOVED`、冻结期 `TRYAGAIN` 和迁槽后恢复。在相关读取方尚未升级时，新队列记录不得进入共享日志。[现有 KV 进程用例](../../../tests/integration/raft_data_group_test.py) |
| KV 与 Stream 隔离 | 在两个目录使用相同的 slot 编号，分别迁移 Redis slot 和队列 slot。核对另一侧的 owner、generation、数据及可用性，验证 KV 的恢复和迁移不依赖队列的 `Drained`。 |
| Redis tag 与入口一致性 | NATS 和原生协议在同一队列发布不同 ID，用相同 `{order-42}` 取到 slot 9984。两端对多个花括号、空 tag、未闭合 tag 和无 tag 的结果与 Redis 一致。覆盖重连后按同一键重试。 |
| 扩容及旧数据 | 从含有积压、在途租约和回执的单分区开始拆分。检查被迁和未迁 slots 的归属、旧 ACK 以及窗口内重试。其他 slot 继续服务。 |
| NATS 固定逻辑桶 | 对照原生 NATS 的 `partition(4,1)`、多 token 和省略下标的向量。迁移其中一个桶所在的 slot，再增加物理分区。对同一输入，两次操作前后的映射 subject 相同，绑定原桶的 consumer 仍收到该键的新消息。 |
| 发布回包丢失 | 在源组已提交后丢掉 PubAck，分别在冻结期间、切换后以相同路由键及 ID 重试。窗口内只产生一条消息，返回首次入队的序号。 |
| 排空、ACK 和重投 | 在 P 留下 Ready、延迟重投及未结租约。切换后 Q 可入队，旧任务未终结前 Q 的 Fetch 取不到该 slot 的新消息。旧 ACK 和续租仍送 P。暂停 worker 再恢复，确认放行跟随已提交的 Drained。 |
| 拉取公平性和序号 | 本地持续有积压时远端也能投递，并且总在途数不超过 consumer 上限。分别从高、低编号分区领取，验证按复合序号定向读取，不以数值大小推断先后。指定 subject 的最后正文仍在源组时，验证所声明的查询/条件发布行为。 |
| 控制面换主和故障隔离 | 建队列和迁移各提交点分别终止 controller、源 leader 或目标 leader。用相同管理请求重试，核对组身份、唯一写归属、代次和投递放行状态。过期命令不得放行后续迁移，其他分区应继续接受请求。 |
| 性能 | 同机同持久语义配对比较单分区发布和端到端吞吐，目标退化不超过 3%。分别记录 1、4、8 个分区的吞吐、P99 和积压，4 分区的原定扩展目标是 leader 均布时总吞吐接近单分区的 4 倍。[性能验收](performance.md) |

### ubuntu-bj 单机三副本对照

本节保留 slot 路由首次落地时的单分区兼容性和扩展基线。后续的并发租约合批、跨节点转发和官方 Go JetStream 对照使用相同的 128 B 同步负载，另有逐条消息的 OTEL 慢路径分解。[优化后的 Release 测量](performance.md)

在同一台 i7-13700KF（24 个逻辑 CPU，Linux `7.0.0-43-generic`）上运行三个 voter。三个数据目录均在 WD_BLACK SN770 的 ext4 分区。旧版是 `b51f87ad` 的队列角色，候选是 `df5e087d` 的 `streamd`。二者均用 GCC 15.2 Release、`WITH_RAFT_FOLLY=ON`、同一份 Folly 和 liburing 构建。可执行文件 SHA256 前 12 位分别为 `be700174532d`、`0265337e3940`。

每进程一个 Helio proactor，每个分区有独立 Raft 执行器。64 个发布协程共用 16 个连接，同步发布 128 B 正文和唯一 ID。纯发布不消费。端到端增加 64 个消费协程和 16 个连接，每次最多 Fetch 8 条，逐条 AckSync。此时客户端将未确认消息限制在 4096 条以内。单分区连 leader，多分区从三个 voter 轮流接入。每组 3 轮，每轮 60 s，去掉前 10 s。P99 分别从发布开始计到 PubAck 和 AckSync，积压为结束时已发布数减已确认数。对照对象是拆分前的队列实现。

下表每项取三轮中位数。纯发布吞吐按收到 PubAck 的消息数计算，端到端吞吐按完成 AckSync 的消息数计算。端到端 P99 包含消息在队列中等待的时间。

| 同机三副本 | 纯发布（条/s） | PubAck P99（ms） | 纯发布期末积压（条） | 端到端（条/s） | 端到端 P99（ms） | 端到端期末积压（条） |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 旧队列，1 分区 | 13,774 | 7.06 | 828,035 | 2,162 | 1,991 | 4,088 |
| `streamd`，1 分区 | 13,615 | 7.16 | 821,732 | 2,166 | 1,993 | 4,088 |
| `streamd`，4 分区 | 17,089 | 8.32 | 1,025,913 | 8,515 | 1,181 | 3,966 |
| `streamd`，8 分区 | 19,517 | 6.60 | 1,171,945 | 10,681 | 1,903 | 4,005 |

新版单分区相对旧版，纯发布吞吐下降 1.15%，端到端吞吐提升 0.18%，均满足本机退化不超过 3% 的目标。相对新版单分区，4 分区端到端达到 3.93 倍，纯发布为 1.26 倍，后者未达到接近 4 倍的目标。8 分区分别达到 4.93 和 1.43 倍，端到端 P99 也从 4 分区的 1.18 秒升到 1.90 秒。在消费并发和积压上限相同的条件下，4 分区给出了这轮最低的端到端 P99。

leader 由各组自行选举。4 分区端到端的三轮里，三个 voter 各自持有的 leader 数（按数量排序）均为 `3/1/0`。8 分区端到端分别为 `3/3/2`、`3/3/2`、`5/3/0`。稳定期每轮另取 12 秒采样，1、4、8 分区端到端的三个服务进程合计分别使用 1.0–1.1、1.9、3.0–3.3 个 CPU 核，设备写入分别为 42–44、118–121、176–180 MiB/s。整机 CPU 忙碌率为 6.9%–16.6%。这些样本来自同一台机器、同一块 NVMe，尚未测量独立机器上的复制延迟和扩展倍数。

在 `tests/integration/stream` 中运行下列命令，用位于待测文件系统的目录作为 `TMPDIR`。`raft_storage` 需与各自二进制放在同一目录。用 `STREAM_BENCH=e2e` 切换到端到端负载，用 `STREAM_BENCH_PARTITIONS=1|4|8` 分别设定组数，旧版设为 1。[压测源码](../../../tests/integration/stream/partition_bench_test.go)

```sh
mkdir -p "$PWD/../../../build-opt/bench-data"
export TMPDIR="$(cd ../../../build-opt/bench-data && pwd)"
findmnt -T "$TMPDIR" -o SOURCE,FSTYPE,TARGET
STREAMD_PATH="$(cd ../../../build-opt && pwd)/streamd" \
  STREAM_BENCH=publish STREAM_BENCH_PARTITIONS=4 \
  GOWORK=off go test -run '^TestPartitionBenchmark$' -v -count=1
```
