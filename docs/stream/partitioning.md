# 分区路由与 slot 迁移

一个逻辑工作队列可以由多个三副本 Raft 分区承载。每个队列有自己的 16384 个 Redis Cluster slots。服务端把路由键映射到稳定的 slot，队列的目录组以代次控制 slot 的归属。应用可以继续使用原来的 subject 发布和订阅，运维可以独立调整物理分区数。

启用多分区或显式配置映射、tag 规则后，NATS 可从任一 voter 发布、合并拉取，并把确认发回签发租约的分区。首分区通过队列 Raft 日志提交初始 slot 布局和 subject 映射，其余组在本组提交同一布局后才接受带 slot 的入队。扩展进程打开的组数会保留旧归属。增加物理分区需要在各 voter 上重启进程以打开新组，随后可以在线迁移单个 slot。进程启动时检查已有组目录，配置范围须覆盖全部旧组，以便旧 ACK、序号和在途额度仍可寻址。每个 voter 承载全部分区，首分区担任该队列的目录组。实施进度和验收用例见[多分区任务清单](todos/multi-partition.md)。

## 路由键与 Redis hash tag

```text
队列的取键规则 → 路由键 → Redis KeySlot → slot → (Raft 分区, generation) → 当前 leader
```

建队列时固定取键规则。启用 slot 路由后，NATS 取 `work.tasks.` 后的 subject 后缀，原生 `ENQUEUE_KEY` 取显式 routing key。旧原生 `ENQUEUE` 继续直接寻址分区。需要按订单号等指定 token 取键时，在下一节的 NATS 映射中选择通配符下标。没有业务键时，分别回退到 `Nats-Msg-Id` 或 `request_id`。没有客户端 ID 的 NATS 发布由入口生成请求 ID，同一次内部重试沿用它。客户端重新发布时若需要去重，须提供稳定 ID。

对取出的键使用 Redis 的 `KeySlot` 规则。找到第一个 `{` 和随后的第一个 `}`，中间非空就取这段字节，否则取整个键，再算 `CRC16 & 16383`。Dragonfly 的 `KeySlot` 调用 `LockTagOptions::Tag`。队列默认使用标准花括号、空前缀及零跳过数。`streamd` 也接受原有的 `--locktag_prefix`、`--locktag_delimiter` 和 `--locktag_skip_n_end_delimiters`，将它们一起写入队列布局；节点配置与已提交值不一致时拒绝路由。[KeySlot](../../src/server/cluster_support.cc) · [Tag](../../src/server/lock_tag.cc) · [KeyTagTest](../../src/server/cluster/cluster_config_test.cc)

| 发布或路由键 | 参与 CRC16 的字节 | 结果 |
| --- | --- | --- |
| `work.tasks.{order-42}.created`、`work.tasks.{order-42}.paid` | `order-42` | 两条消息都落在 slot 9984，迁移时一起移动 |
| 原生路由键 `billing:{order-42}:invoice` | `order-42` | 在同一队列中，与上述 NATS 消息共置 |
| 配置 `--locktag_prefix=bull --locktag_delimiter=:`，发布 `work.tasks.bull:queue:paid` 或原生键 `bull:queue:job` | `queue` | 同属 slot 13011。非 `bull` 前缀按整键计算 |
| `x{a}{b}`、`x{}{b}`、`x{a` | 依次为 `a`、`x{}{b}`、`x{a` | 第一对为空或未闭合时使用整键 |
| `work.tasks`，携带 `Nats-Msg-Id: a1` | `a1` | 不要求 subject 内顺序的独立任务可以按 ID 分散 |

普通前缀相同不保证共置，不同 tag 也可能碰到同一 slot。用 `{2026-12-01}` 可以把当天任务放在一起，但一个热 tag 无法拆到多个组。希望分散当天负载时可采用更细的业务键。按日期过滤、保留或释放磁盘空间还取决于 subject 索引和日志段布局。

## partition() 映射

已有 NATS 应用可能订阅具体的逻辑桶，例如 `work.0.>`。对于显式配置的 `{{partition(N, i...)}}`，保留原生 subject 转换语义。指定下标时按顺序拼接选中的通配符 token 字节，省略下标时使用带点号的完整源 subject，计算 `FNV-1a-32 % N`。这里的 N 是可见的逻辑桶数。扩缩物理分区只更改 slot 表。[NATS 转换实现](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/subject_transform.go#L476)

例如，`work.*.* → work.{{partition(4,1)}}.{{wildcard(1)}}.{{wildcard(2)}}` 把 `work.order-42.paid` 映射为 `work.0.order-42.paid`。该队列用逻辑桶编号的十进制文本（这里是 `0`）作为 Redis 路由键，仍走同一张 slot 表。把该 slot 从 P 迁往 Q，迁移前后的消息仍匹配 `work.0.>`。启动参数示例为 `--stream_nats_mapping=work.*.*=work.{{partition(4,1)}}.{{wildcard(1)}}.{{wildcard(2)}}`，在 shell 中应将整个参数加单引号。映射支持一个 partition 函数、通配符引用和配对的尾部 `>`。默认的 `WORKERS` 领取整个队列。建队列时开启 `--stream_nats_bucket_consumers` 后，每桶有独立的 `WORKERS-<编号>` durable。例如用 `js.PullSubscribe("work.0.>", "WORKERS-0", nats.Bind("WORK", "WORKERS-0"))` 绑定桶 0。分区签发租约前检查已提交消息的桶编号，即使两个桶碰到同一 slot 也能区分。在此模式下，`WORKERS` 只处理缺省 subject `work.tasks`，映射外的业务后缀不接受发布。映射、consumer 模式和总在途额度随布局持久化。这种配置以整桶为共置单位，最多产生 N 个不同的路由键。没有配置映射的队列保留原 subject，直接用上一节的业务键获得更细的迁移粒度。

## 为什么物理扩容用 slots

原生 NATS 常见做法是用上述 subject 转换，再建 `WORK-0` 到 `WORK-3` 四个 stream 分别绑定对应的 subject。这适合固定分桶。若把逻辑桶数直接用作物理分区数，从 4 个桶改成 5 个，均匀哈希下约 80% 的键会改变桶号。账户映射本身没有针对单个桶内部分键的归属记录，也没有与各 stream 协调的冻结、切换和排空步骤。[NATS subject 约束](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/jetstream_cluster.go#L1239)

旧消息、去重回执和 subject 最后序号都在旧 stream，新 stream 上的重试可能重复入队，两个 consumer 也可能先投递新消息。应用须协调 stream 绑定、消费和切换。slot 设计将这些步骤放在服务端，由带 generation 的归属记录串起两组的提交。多个独立 stream 原本也各有序号和顺序，比较扩容时应使用相同的分区数和持久确认条件。[NATS 去重索引](https://github.com/nats-io/nats-server/blob/57756b1ed90948137f658a9991923278c41cebb8/server/stream.go#L5697)

## slot 方案如何复用 Raft KV

队列专属代码放在 `src/server/stream/`。队列进程通过现有的 `RaftGroup::Kind::kQueue` 打开组，调用 Raft 的提交、复制、快照和恢复接口。NATS 转换、按队列查 slot、合并拉取、回执镜像、租约结算和排空放行都在 Stream 侧实现。公共 Raft 层负责组和协议版本的分派，Redis 数据组继续使用原有的 KV 状态机。[队列运行时](../../src/server/stream/queue_node.cc) · [Raft 组类型](../../src/server/cluster/raft/runtime/group.h)

| 可复用的机制 | Stream 的接入方式 | Redis Raft 兼容约束 |
| --- | --- | --- |
| slot 区间和 `(group, generation)` 归属校验 | 以 queue UUID 选择队列目录，初始按等长区间计算归属，迁移覆盖项按 slot 查询，接受管理请求时对源组和代次做 CAS。 | Redis 保有原集群 slot 表和节点约束。即使 slot 或组编号相同，两边也只更新自己的目录。[SlotDirectory](../../src/server/cluster/raft/metadata/slot_directory.h) · [归属记录](../../src/server/cluster/raft/protocol/slot_records.h) |
| broker 注册、leader 发现、元数据回放和幂等管理请求 | 当前使用启动时配置的三个 voter 和各组的 Raft 选主结果。按 broker 心跳调度独立分区仍是控制面的后续工作。 | 已有 Redis 监听端口、管理键及其响应保持原义。[broker](../../src/server/cluster/raft/metadata/broker_control.h) · [controller](../../src/server/cluster/raft/runtime/controller.cc) · [数据节点](../../src/server/cluster/raft/runtime/data_node.cc) · [管理请求](../../src/server/cluster/raft/runtime/admin_command.cc) |
| Freeze、分块拉取、校验摘要、Install 和切换归属 | Stream 单独编解码入队回执页。源组和目标组在同一批 voter 上复制，目标 leader 从本地源组副本取已冻结的回执页，逐页提交到目标 WAL。 | KV 仍传输原格式的 key/value 镜像，按原来的冻结和切换条件开放读写。[KV 迁移](../../src/server/cluster/raft/metadata/slot_migration.h) · [分块传输](../../src/server/cluster/raft/runtime/slot_migration_driver.h) |
| 组内复制和共享 Raft 端口 | 现有 Stream 分派器根据 partition 将请求送到对应的队列组。 | 保留 Redis 数据组的 topic、RPC 版本、WAL、快照与磁盘目录的解释方式。[队列分派](../../src/server/stream/partition_rpc.h) · [组打开与恢复](../../src/server/cluster/raft/runtime/group.cc) |

旧版本写出的 Redis 元数据、WAL 和快照须能被新二进制直接恢复，缺省启动 Redis Raft 无需初始化队列目录。新增队列记录采用可区分的类型或协议版本。如果要写入 Redis 节点也会回放的共享元数据日志，须等所有相关读取方支持该版本后再启用写入。混合版本期间应继续提供原有 Redis 服务。

KV 的目录记录按区间压缩。队列入口从已提交的元数据生成只读查找表，分区则在提案和应用入队时校验 slot、归属代次和冻结状态。leader 换届只更新同组的 leader 信息，迁移到另一组才改变 slot 归属。controller 无需处理每条发布。

## 发布和回执时序

本地 leader 直接提交，远端 leader 由入口转发。NATS 入口在请求期限内按同一个 ID 刷新路由并重试，超时返回客户端可识别的失败。原生 Stream 客户端可根据 `MOVED` 刷新路由。

```mermaid
sequenceDiagram
    participant C as nats.go
    participant I as NATS 入口
    participant P as 分区 leader
    participant R as 分区副本
    C->>I: PublishMsg(subject, ID, body)
    I->>I: 取路由键并查 slot 对应的分区和代次
    I->>P: Enqueue(slot, generation, ID, body)
    alt 归属过期或正在冻结
        P-->>I: MOVED 或 TRYAGAIN
        I->>I: 刷新归属或等待解冻后重试
    else 窗口内已有同一请求的回执
        P-->>I: 返回原入队序号
        I-->>C: PubAck
    else 首次入队
        P->>R: 复制 Enqueue
        R-->>P: 已持久化
        P->>P: 多数提交并应用记录
        P-->>I: 已提交的入队序号
        I-->>C: PubAck
    end
```

`Fetch` 由入口在符合 subject 过滤条件的分区间轮转，合并到本次 batch 上限。长轮询应能被任一有可投递消息的分区唤醒。本地持续有积压时，远端分区仍需获得领取机会。每条投递的 ACK reply subject 编码签发租约的分区和 token。`AckSync`、`Nak`、`InProgress`、`Term` 回到**签发组的当前 leader**，即使 slot 已迁走。业务 subject 独立于这个内部地址。

当两个分区同时有积压时，队列级在途上限仍然有效。举例来说，上限为 1、唯一额度最初在 P，Q 的第一条消息需要等 P 的旧租约结算。

```mermaid
sequenceDiagram
    participant W as nats.go worker
    participant I as 任一 NATS 入口
    participant P as 旧租约签发组 P
    participant Q as 有积压的分区 Q
    W->>I: Fetch
    I->>Q: 探测可投递消息和剩余额度
    Q->>Q: 提交额度申请
    W->>I: AckSync（旧租约）
    I->>P: 按 ACK 地址将 token 交给 P
    P->>P: 提交 ACK，释放一个额度
    P-->>W: 经入口返回确认
    P->>P: 提交向 Q 转让一个空闲额度
    Q->>Q: 观察 P 的已提交转让，按累计值入账并唤醒拉取
    I->>Q: 取数（按桶过滤并检查迁槽屏障）
    Q->>Q: 提交租约
    Q-->>W: 经入口返回正文和指向 Q 的 ACK 地址
```

### 并发 Fetch 如何共用一次提交

分区在已提交的 Ready 或到期重投集合中为每个 Fetch 选择不同的消息，预留本组的租约额度，再并行读取正文。每组同时为领取请求预留最多 128 条消息，正文缓冲合计最多 4 MiB。按领取顺序把已读好的 Lease 记录放入同一 Raft 提案，为每条消息分配独立 token 和连续的分区内投递序号。多数持久提交并应用后，各 Fetch 才能收到自己的正文和 ACK 地址。读失败、连接提前关闭或任期改变时，未提交的预留随读请求释放。[读取与预留](../../src/server/stream/queue_node.cc#L718) · [租约规划](../../src/server/stream/queue_node.cc#L927)

```mermaid
sequenceDiagram
    participant C as 两个 nats.go worker
    participant I as 接入 voter
    participant L as 分区 leader
    participant R as Raft 副本
    C->>I: 两次 Fetch
    I->>L: 转发 Take A
    I->>L: 转发 Take B
    L->>L: 为 A、B 预留不同消息和额度，读取已提交正文
    L->>R: 一个 Raft 批次包含 Lease A、Lease B
    R-->>L: 报告已持久化的位置
    L->>L: 推进高水位，按记录顺序应用租约
    L-->>I: 按请求编号返回各自的消息和 token
    I-->>C: 每个 Fetch 只收到自己的结果
    C->>I: AckSync(token)
    I->>L: 在签发组提交 ACK
    L-->>C: 经入口返回已提交的确认
```

跨节点转发沿用原生协议的 HELLO 和 correlation ID。每个 peer 最多保留 8 条连接，单连接按对端通告的并发额度发送已排队的请求，当前原生监听器允许 4 个在途请求。每批最多携带一个可能返回正文的操作，其余位置可承载入队或结算。入口按编号匹配乱序响应；断连后，已发出且还没有回执的请求返回结果未知。分区探测发现有匹配消息、也有尚未预留的额度时，可以等正在提交的那一批租约应用后再取数。没有可领取工作时继续轮转到其他分区。[转发连接](../../src/server/stream/partition_router.cc#L324) · [性能对照与 Trace](todos/performance.md)

## slot 迁移时序

迁移的单位是一个队列中的一个 slot。假设源组 P 持有代次 g，目标组为 Q。两个提交点分别决定谁可以接受新发布、谁可以开始投递新消息。图中的确认均以对应 Raft 组已提交并应用的记录为准。

```mermaid
sequenceDiagram
    participant M as 队列首分区（目录组）
    participant P as 源分区 P
    participant Q as 目标分区 Q
    participant W as Worker 经 NATS 入口
    M->>P: 准备迁移 s，期望归属 P 和代次 g
    P->>P: 提交 Freeze，截定镜像位置
    P-->>M: 已冻结 s 的入队
    Q->>P: 从本机已提交的源组副本逐页读取
    P-->>Q: 带原序号、摘要和过期时刻的入队回执
    Q->>Q: 校验摘要并提交 Install
    Q-->>M: 镜像已应用
    M->>M: 提交 Cutover，从 P,g 切到 Q,g+1
    M-->>Q: 新归属生效
    Note over P,Q: Q 接受新发布，暂缓 s 的投递。P 继续投递旧消息
    W->>P: 对旧任务发送 ACK 或续租
    P->>P: 未终结数归零，提交 Drained
    P-->>M: 此次迁移的源组已排空
    M->>M: 提交 source_drained
    M-->>Q: 可以放行此代次的投递
    Q->>Q: 提交 Unfence
    Q-->>M: 此次迁移已放行
    Q-->>W: 可领取新消息
    M->>P: 完成迁移并释放已移交的入队回执
```

管理端连接首分区的 Stream leader，用配置的 `--stream_admin_password` 认证为 `admin`，发送 `MOVE_SLOT(queue, request_id, slot, P, Q, g)`。同一请求可跨换主、重启查询进度。每队列同时执行一次迁移，其他 slots 继续工作。目录组、源组和目标组都把各自的阶段记录在本组 WAL 和快照中。[管理操作及响应](protocol.md#操作与字段) · [迁移驱动](../../src/server/stream/slot_move_driver.cc)

- **冻结和切换。** Freeze 后 P 对该 slot 的入队返回 `TRYAGAIN`，其他 slot 照常写入。Q 只有在镜像安装完成且观察到已提交的新归属后才能接受入队。过期入口发往 P 的写入不能成功。迁移命令、回执和放行都绑定迁移 ID 与代次，换主后按已提交阶段继续，同一 slot 在上次迁移完成前不能再次切换。
- **容量不足。** 源组为冻结镜像检查磁盘预算。目标每提交一页前检查回执上限、旧租约所需的控制记录和快照余量。切换前拒绝迁移时，目标丢弃已导入的页，目录把源组代次加一，源组按已提交决定解冻。原 ID 可查询终态，重新发起迁移使用新的请求 ID 和代次。
- **镜像和读取。** 正文、旧租约和 ACK 回执留在 P。Q 导入窗口内的入队回执时保留原始分区、序号和过期信息，重复发布返回旧序号。回执保留签发组的复制时钟期限，导入不延长窗口。当前没有按 subject 建立最后序号索引。入队回执窗口能限制回执量，subject 索引的规模和传输预算需单独约束。
- **排空和顺序。** P 对 Ready、延迟重投和在途消息计数，直至均进入 Completed 或 Failed。Q 才能放行该 slot 的新消息。没有 worker、持续续租或积压很大时，排空没有固定时限。这个屏障保证源组旧任务先终结，不保证多个 worker 的完成顺序。需要按键串行处理时，还须限制同一键的在途数。
- **收尾。** P 仅清理已移交的入队回执，旧 ACK 重试仍按原保留窗口处理，正文按原有保留策略回收。若要在排空前下线整个 P，需要另行迁移未终结正文和租约，或等待其自然终结。

## nats.go 兼容范围

物理路由可以对应用透明。现有进程测试覆盖预置的 `WORK`、`WORKERS` 和 `work.tasks` 上的发布、领取及确认。下表列出将这些调用扩展到一个多分区逻辑队列时的约束。完整 JetStream API 的支持程度由逐项验收确定。[NATS 会话](../../src/server/stream/nats_session.cc) · [三副本测试](../../tests/integration/stream/nats_test.go)

| 接口或语义 | 多分区设计边界 |
| --- | --- |
| 发布、订阅过滤、拉取和 ACK | 业务 subject 与逻辑桶稳定。服务端转发发布、合并拉取、按签发组结算租约。应用继续绑定同一逻辑 stream 和 consumer。 |
| `Nats-Msg-Id` | 在回执窗口内，同一路由键和 ID 的重试须返回首次入队的序号。原生 JetStream 在同一 stream 内仅按 ID 去重。若同一 ID 改用另一业务键，仅凭各组的本地回执无法提供此保证。 |
| `PubAck.Sequence`、`GetMsg(seq)` | PubAck 与投递元数据以高 16 位标识原分区，低 48 位标识分区内序号。`GetMsg(seq)` 直接到原组读仍存活的正文、subject 和入队时间，消息终结后返回 404/10037。跨分区数值可能倒退并且有空洞。路由模式限制分区编号和新消息序号的范围，运维须保留仍被引用的分区。 |
| `GetLastMsg(subject)`、`Nats-Expected-Last-Subject-Sequence` | 两者均返回 JetStream 400/10003。要支持它们，按 subject 发布需固定归属，或者另建跨组索引，并在迁移期间保留最后序号与正文位置。 |
| 顺序、`Nats-Expected-Last-Sequence` | 独立 Raft 组之间没有 stream 级全序。依赖全局顺序的队列使用单分区。全局条件发布返回 400/10003。 |
| `StreamInfo`、`ConsumerInfo`、消费限制 | 入口汇总各组 leader 的已提交状态，各组取样时间可能不同。消息数与正文总字节数包括就绪、延迟和在途消息，终态不计入。按桶 consumer 单独统计待领和在途数。`MaxDeliver`、`AckWait` 在签发分区执行。全队列共享 `MaxAckPending`，缺额度的分区先申请，供给组先提交扣减，接收组按累计转移量去重入账。 |

## 性能要求

单分区保留直接提交路径。旧单分区首次拆分时，若仍有存量消息或回执，初始布局把所有 slots 留在原组。未携带路由键的旧消息保留原始序号和 ACK 地址。迁槽时保守复制尚有效的旧入队回执，并等待无法归类的旧任务全部终结，再放行目标 slot 的投递。多分区入口从本地初始布局和已提交的 slot 归属变更查找分区，路由稳定时至多转发一次。各组独立合批和 fsync。Freeze 只对指定 slot 关闭入队。当前 Freeze 在源组执行器上扫描回执，Drained 检查也要遍历未终结消息，大积压下这两步会占用同组其他 slot 的执行时间。

同机、相同三副本持久确认下，将单分区发布和端到端吞吐与改动前配对比较，验收目标为退化不超过 3%，同时报告 P99。对 1、4、8 个分区分别测总吞吐、P99 和积压，4 分区的目标为 leader 均布时总吞吐接近单分区的 4 倍。记录 CPU 与磁盘占用，区分同机三个 voter 和独立机器的部署条件。这些是目标，实际结果以基准为准。[性能验收](todos/performance.md) · [多分区任务清单](todos/multi-partition.md)
