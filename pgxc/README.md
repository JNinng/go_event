# pgxc

go_event 的 Postgres 后端，基于 pgx v5 连接池（`*pgxpool.Pool`）。与
[postgrec](../postgrec/) 共享同一套能力与选项语义（docs/api.md §3），仅连接
载体不同。

```go
pool, _ := pgxpool.New(ctx, dsn)
_ = pgxc.Migrate(ctx, pool) // 部署/启动期可选：与缺省 Create 同义，需 DDL 权限
drv := pgxc.NewDriver(pool, pgxc.WithRetention(7*24*time.Hour))
// 运行账号仅 DML（+ 系统目录读）、表已由部署流程建好时：
// drv := pgxc.NewDriver(pool, pgxc.WithMigrateMode(event.MigrateVerify))

// 组合对象（可选便利）：一个对象持有 Driver / Inspector / Admin /
// TransactionalAppender 各面。
st := pgxc.NewStore(pool, pgxc.WithRetention(7*24*time.Hour))
// st.Driver 传给 NewPublisher / NewRunner；st.Inspector 查询状态与
// failed 列表；st.Admin 重放 failed 事件；st.TransactionalAppender 在
// 业务事务内追加事件（outbox，ADR 0012）。
```

缺省迁移模式 `Create` 在首次操作时持迁移锁幂等应用版本计划全量语句
（基线与各版本；升级随部署隐式发生）；`Verify` 只读校验；`None` 不建表
也不校验。无 DDL 权限的运行连接不能自动迁移，只能用后两者。`NewStore`
是便利构造（组合而非合并接口，非能力面）：选项解析一次、各面共享同一
连接池与命名空间、观测口径一致，内部只建一个 Driver 实例，各面行为与
独立构造完全等价；构造不触发迁移，与 `NewDriver` 一致。

## 能力边界表（ADR 0005）

核心语义全部为「原生」实现；eventtest 全套契约测试通过。

| 语义 | 档位 | 实现 |
| --- | --- | --- |
| 幂等 Append（首写为准） | 原生 | `event` 表 PRIMARY KEY (id) + `ON CONFLICT DO NOTHING` |
| 元数据透传 | 原生 | `jsonb` 列原样存取 |
| 广播 Fetch（类型过滤 + 水位 + 升序 + 限额） | 原生 | `WHERE type = $1 AND position > $2 AND superseded_at IS NULL AND (deliver_at IS NULL OR deliver_at <= $3) ORDER BY position ASC LIMIT $4`（bigserial 全序位置） |
| 广播基线锚点（HeadPosition） | 原生 | `SELECT COALESCE(MAX(position), 0) FROM event WHERE type = $1`（(type, position) 索引即时求值，单条语句快照；无该类型事件时返回空串） |
| 认领互斥 / 接管 / SKIP LOCKED | 原生 | `FOR UPDATE SKIP LOCKED` + `event_claim` 唯一约束 + `ON CONFLICT DO UPDATE`（CAS 谓词） |
| 接管计入重试、达上限置 failed；接管/终态计数随 ClaimResult 返回 | 原生 | 认领事务内终态标记（影响行数）+ 认领 UPDATE 接管标记（拾取窗口内按旧行状态区分接管与 retrying 重认领）；计数与落库事实一致，可经 Inspector 对账（ADR 0011） |
| 心跳 / 迟到 Complete / Fail 不生效（CAS） | 原生 | `lease_token` 条件更新，不命中静默返回 |
| 递增退避 | 原生 | Fail 事务内按 `Backoff.Next` 计算 `next_eligible_at` |
| 错误摘要与终态时刻（Fail 落库） | 原生 | 终态 UPDATE 写 `last_error`（`SanitizeErrorSummary` 清洗：去除 Unicode 控制字符、4 KiB 截断、不落堆栈）与 `failed_at`；接管终态仅写 `failed_at`；重试中与迟到 Fail 不写（ADR 0009） |
| 查询面 Inspector（状态 / 分档计数 / failed 列表） | 原生 | SQL 直查 `event` / `event_claim`：状态与计数按认领行 `status` 与「无认领行」分档（「待处理」= 无认领行且未被取代，不做租约过期推断；superseded 档见合并投递行）；failed 列表按 `failed_at` 降序偏移分页，`last_error` / `failed_at` 随行返回（ADR 0009）；只读、不参与认领路径；结果仅在保留窗口内可见（硬边界）。`NewInspector` 构造（与 Driver 共享连接与命名空间）或对 Driver 做 `event.Inspector` 类型断言探测 |
| 管理面 Admin（failed 手工重放） | 原生 | `NewAdmin` 构造（与 Driver 共享连接与命名空间选项；写路径不经 Driver 类型暴露，ADR 0010）：`ReplayFailed` 以单条条件更新（`WHERE status='failed'` 的 CAS，行归属校验即 CAS——主键 + status 条件 + 构造期 schema 命名空间）置 `retrying`、`claim_count=0`、清 `lease_token`、`lease_until` / `next_eligible_at` 置重放时刻、`failed_at=NULL`、`last_error` 保留（ADR 0009）；done / active / retrying 与行不存在统一 `ok=false` 且不改动；重放窗口 = 保留窗口。写路径在事务内持与迁移执行共用的命名空间互斥锁（键含 schema，等待有界且上限经 `WithAdminLockWait` 配置，超时 `ErrAdminLockTimeout`——未预热实例首次操作时 ensure 撞上的迁移锁等待同键同判）；操作来源观测：`<scope>.admin.replay` 指标（result=ok/no_effect/canceled/lock_timeout/error + schema）+ `<scope>.admin.replay.duration` 直方图 + slog 审计日志 + `AdminReplayEvent`（`WithObserver` 注入，ObserverV3 分发）；无自动 down。契约套件 `eventtest.RunAdminReplaySuite`（含互斥与观测注入断言）全过 |
| 惰性清理 | 原生 | 超窗且无活跃租约（无论终态）行删除，`event_claim` 经 FK ON DELETE CASCADE 级联；保留窗口自可投递时刻起算（`COALESCE(deliver_at, occurred_at)`，延迟行不因「等待投递」被清理，ADR 0013）；墙钟节流，随 Append 机会性执行 |
| 延迟投递（deliver\_at） | 原生 | 版本计划 v3 加列 `event.deliver_at timestamptz` 可空（零值/NULL = 立即，ADR 0013）：`WithDeliverAt` / `RawEnvelope.DeliverAt` 落库透传，Fetch / Claim 下推 `deliver_at <= now`（判据时钟由 core 下推，过滤在单条操作内完成）；HeadPosition / position 语义不变；广播组合边界——延迟行可被水位越过而不再投递，需要定时必达用认领消费。契约套件 `eventtest.RunDelayedDeliverySuite` 全过 |
| 合并投递（coalesce\_key） | 原生 | 版本计划 v4 加列 `event.coalesce_key text` / `event.superseded_at timestamptz` 可空（NULL = 未设置 / 未取代）+ `(type, coalesce_key)` 部分索引（ADR 0014）：`WithCoalesceKey` / `RawEnvelope.CoalesceKey` 落库透传，Append 单条 CTE 原子「置同键待消费前驱 superseded + 插入新行」（取代范围 = 无任何认领行的待消费前驱，活跃租约 / 退避 / 待接管 / 终态行不动；重复 Append 同 ID 纯 no-op 不触发取代——幂等与合并正交）；Fetch / Claim 下推排除 superseded（广播水位直接越过，HeadPosition / position 语义不变）；被取代的延迟行永不到期投递；superseded 行照常参与保留期清理；取代行数随 `Driver.Append` 的 `AppendResult` 返回（与落库事实一致），core 发射 `<scope>.append.supersede` 计数。契约套件 `eventtest.RunCoalescingSuite` 全过 |
| 分区公平认领（partition\_key） | 原生 | 版本计划 v5 加列 `event.partition_key text` 可空（NULL = 未设置 = 各自成区，ADR 0016）：`WithPartitionKey` / `RawEnvelope.PartitionKey` 落库透传（与合并键、deliver_at 正交可组合）；Claim 拾取为两段化 CTE——ranked 秩窗口按「同区未终态、未取代的本身份在途（active/retrying 任意资格）与可认领行」计算分区内位次（PARTITION BY partition_key + 空键行的 id，无键行各自成区、全表无键时全部 rank-1 退化等价于 position FIFO），picked 在加锁窗口重查可认领资格与 superseded_at 并按 (位次, position) 升序取限额（FOR UPDATE SKIP LOCKED 互斥不变；两段间认领态竞态由 takeover/reclaim 既有守卫兜底，被合并取代的行由重查排除）；洪泛键的在途工作使其后继行退位、其他键队首（rank-1）优先（max-min 公平），单区独占积压仍占满限额（吞吐不降）；退避中的前驱不阻塞同区后继（分区公平不是分区串行——每键串行属分区单飞、不做）；批次成员构成遵循交错、批次内顺序不承诺；广播 Fetch 不做交错（水位与 position 语义不变）；不建索引（分区键不是过滤谓词，(type, position) 既有索引驱动秩窗口）；混合版本下旧二进制按 position FIFO 消费——公平是调度优化不是正确性保证。契约套件 `eventtest.RunPartitionFairnessSuite` 全过 |
| 事件链（correlation\_id / causation\_id） | 原生 | 版本计划 v6 加列 `event.correlation_id text` / `event.causation_id text` 可空（NULL = 未设置，ADR 0018）：`WithCorrelationID` / `WithCausationID` / `WithChain` / `RawEnvelope` 同名字段落库透传，广播与认领两路同形返回；机制零耦合——不参与 Append / Fetch / Claim / HeadPosition 语义与保留期清理，不做过滤谓词、不建索引、不做 Inspector 查询（按链查询另立 ADR）；任意字符串不校验（标注非外键，允许指向外部系统消息 ID；引用行可能已过保留期清理，不保证可解引用）；便捷派生 `Chain` / `Envelope.Chain()` / `WithChain`（causation=父事件 ID、继承链根，父未入链以父 ID 为新链根），库不做自动传播（显式选项、无隐式上下文）；混合版本下旧二进制照常发布与消费，仅链字段随信封往返丢失——标注非保证。契约套件 `eventtest.RunEventChainSuite` 全过 |
| 跨实例唤醒（LISTEN/NOTIFY） | 原生 | `NewWake` 构造跨实例唤醒总线（ADR 0013）：发布侧 INSERT 经 CTE 发 `pg_notify`（通道 `go_event_wake_<schema>`——前缀 + 全名超 63 字节的 schema 走确定性哈希通道名，两侧同源派生必然一致，任意合法 schema 都有通道；payload 只带 schema 名，仅实际插入行时发出；`pg_notify` 随事务提交可见，AppendTx 的信号在提交时刻发出）；订阅侧 `Wake` 专用连接 LISTEN、断线有界退避重连（100ms 起、封顶 30s），`Bind(*event.LocalWake)` 桥接为 `NotifyAll` 信号（跨实例信号触发本地已挂起的 Fetch/唤醒等待）。仅信号、不承载投递保证（ADR 0003 边界不变）：错过的信号（断连窗口、通道满、无订阅）由周期 poll 兜底；延迟行的信号在插入时发出、不判断 deliver\_at（消费侧空拉一趟由轮询兜底）。观测保持最小：无新指标，连接生命周期走 `WithLogger` 日志 |
| 事务性入队 outbox（TransactionalAppender） | 原生 | `NewTransactionalAppender` 构造（与 Driver 共享连接与命名空间选项；不经运行面类型获得，ADR 0012）：入口 ensure 在调用方事务外的池连接执行、失败上抛；`AppendTx(ctx, tx pgx.Tx, e)` 把事件 INSERT 加入调用方业务事务（INSERT 语句与普通 Append 共用同一份定义，同 ID 首写为准），随事务原子提交/回滚——提交与回滚归调用方，事务回滚不产生事件行；提交前对外不可见（Fetch / Claim / HeadPosition 只锚已提交行）；不触发惰性清理（清理 DELETE 不落入调用方事务）、不发射观测（库侧发射点在提交前，与回滚后的事实可能矛盾）；就近唤醒信号不覆盖事务内发布，广播消费下可能被并发提交的更大 position 越过水位而漏投（广播位置语义经 ADR 0012 §2 重审定稿——认领消费不受影响）；position 回滚不回收，缺口不进消费契约。契约套件 `eventtest.RunTransactionalAppendSuite` 全过 |

## 迁移能力

迁移相关能力与 [ADR 0007](../docs/adr/0007-migration-mode-and-protocol.md) 的协议一致；核心语义档位见上表（[ADR 0005](../docs/adr/0005-backend-capability-boundary.md)）。

| 项 | 值 | 说明 |
| --- | --- | --- |
| 迁移模式 | `Create` / `Verify` / `None` | `Create` 缺省，首次操作持锁幂等应用版本计划全量语句（升级随部署隐式发生）；`Verify` 只读校验；`None` 不建不校验 |
| DDL 原子性 | 跨语句事务 | 版本计划在单事务内执行；失败整体回滚 |
| 执行路径 | 单一路径 | 锁 + 接管校验（对象集合与计划期望比对）+ 计划语句同事务；不逐对象探测、无台账 |
| 基线接管校验 | 系统目录快照 | 定义一致且仅缺对象则补齐；冲突返回差异错误、不自动修复 |
| `Verify` 报告 | `VerifyReport` / `*VerifyError` | 报告 `missing`（待升级）/ `outdated`（不自动修复）；`too_new` / `failed` 为预留 |
| 导出物 | `Statements` / `SQL` | 两者由同一版本计划派生；`Statements` 不含锁；`SQL` 以 `BEGIN` 开始，随后设 `lock_timeout` 并取迁移锁（锁语句位于全部 DDL 之前），随后输出计划内全部语句，末尾 `COMMIT`；整段可重放 |
| 锁原语 | 事务级 advisory 锁 | `pg_try_advisory_xact_lock(hashtext('go_event:<schema>'))`，有界等待；提交/回滚自动释放 |
| 能力声明 | `Capabilities()` | 跨语句事务；constraint 无原生 `IF NOT EXISTS`（探测 + DO 块）；schema 仅存在性，表/列/索引/约束为存在性 + 定义；错误分类全支持；同步完成；计划可包含事务外语句；不隐式提交 |
| 权限边界 | 按模式 | `Create`/`Migrate` 需 DDL；`Verify`/`None` 只需 DML（+ 系统目录读）；锁能力为 `LockNone` 时 `Create` 返回 `ErrMigrationUnsupported` |
| 可观测 | `pgxc.migrate` + `.duration`、`pgxc.admin.replay` + `.duration` | 迁移/校验结果计数与耗时（`result`：ok/canceled/lock_timeout/permission_denied/verify_conflict/permanent/transient；`schema` 维度），发射点单一（包级 `Migrate`/`Verify`，ensure 同路径）；成功打 Info `pgxc: migration applied`；管理面 Admin 另发 `<scope>.admin.replay`（result=ok/no_effect/canceled/lock_timeout/error）与 `<scope>.admin.replay.duration`（result 维度，操作入口到返回全程耗时）+ slog 审计日志 + `AdminReplayEvent`（`WithObserver` 注入）；`WithLogger`/`WithMeterProvider`/`WithScopeName`/`WithObserver` 注入，缺省构造期快照全局（快照后替换全局不追溯） |

导出 `SQL` 使用阻塞式 `pg_advisory_xact_lock` + `lock_timeout`；执行器使用
`pg_try_advisory_xact_lock` + 有界退避，两者不是同一形式。

完整能力矩阵与连接权限矩阵见 [design.md §8](../docs/design.md#8-后端能力边界)。

## 可选能力

| 能力 | 支持度 |
| --- | --- |
| 查询面 Inspector | 已支持：`NewInspector` 构造或对 `Driver` 做 `event.Inspector` 类型断言（契约套件 `eventtest.RunInspectorSuite` 全过） |
| 管理面 Admin（failed 重放） | 已支持：`NewAdmin` 构造（写路径不经 Driver 类型暴露；持与迁移执行共用的命名空间互斥锁、等待上限 `WithAdminLockWait`、操作来源观测 `WithObserver`、`ErrAdminLockTimeout` 瞬时锁超时——未预热实例首调的 ensure 迁移锁超时同键改判本哨兵；契约套件 `eventtest.RunAdminReplaySuite` 全过） |
| 延迟事件（deliver_at） | 已支持：`WithDeliverAt` / `RawEnvelope.DeliverAt`，Fetch / Claim 下推到期判定，保留窗口自可投递时刻起算（ADR 0013；契约套件 `eventtest.RunDelayedDeliverySuite` 全过；广播组合的水位边界见能力边界表） |
| 合并投递（CoalesceKey） | 已支持：`WithCoalesceKey` / `RawEnvelope.CoalesceKey`，同 (Type, key) 作用域最新一次消费（如知识库重建短窗多次触发）；去抖经与 `WithDeliverAt` 组合表达（合并键 + deliver_at = now + 静默期，配方见 usage.md §4.3）。已知边界：同键并发发布不互斥（短窗可能并存）；混合版本下旧二进制照常消费被取代行——合并是优化不是正确性保证（ADR 0014；契约套件 `eventtest.RunCoalescingSuite` 全过；见能力边界表与 usage.md §11） |
| 分区公平认领（PartitionKey） | 已支持：`WithPartitionKey` / `RawEnvelope.PartitionKey`，认领拾取按（分区内位次, position）交错——类型内单一业务键积压不挤占其他键（max-min 公平，单区独占时吞吐不降）；无键行为与 position FIFO 完全一致（退化等价）。已知边界：退避中的前驱不阻塞同区后继——分区公平不是分区串行（每键串行属分区单飞、不做，ADR 0016）；设键与不设键的行之间不保证隔离（全类型公平须各发布方一致设键）；广播消费不使用；混合版本下旧二进制按 position FIFO 消费——公平是调度优化不是正确性保证（契约套件 `eventtest.RunPartitionFairnessSuite` 全过；见能力边界表与 usage.md §11） |
| 事件链（CorrelationID / CausationID） | 已支持：`WithChain(e.Chain())` 在 Handler 内一行完成传播（causation=被消费事件 ID、继承链根，父未入链以父 ID 为新链根）；跨进程由调用方携带 Chain 两字段、对端 `WithChain` 显式重建。已知边界：链完整性归使用方（漏传即断链，库不补齐不告警）；causation_id 不保证可解引用（引用行可能已过保留期清理）；纯透传不做按链查询（ADR 0018；契约套件 `eventtest.RunEventChainSuite` 全过；见能力边界表与 usage.md §11） |
| LISTEN/NOTIFY 跨实例推送唤醒 | 已支持：`NewWake(pool, opts...)` + `Bind(*event.LocalWake)` + `Close()`（ADR 0013）——同 schema 任一实例发布即唤醒本实例立即拉取/认领；专用连接 LISTEN、断线重连、payload 只带 schema 名；仅信号不承载投递保证，错过的信号由轮询兜底 |

```go
// 跨实例低延迟唤醒（ADR 0013）：同一 LocalWake 注入 Publisher 与多个
// Runner；Wake 收到同 schema 其他实例的 NOTIFY 后向 LocalWake 注入信号。
wake := event.NewLocalWake()
wk := pgxc.NewWake(pool, pgxc.WithSchema("public"))
wk.Bind(wake)
defer wk.Close()
pub := event.NewPublisher(drv, event.WithLocalWake(wake))
run := event.NewRunner(drv, event.WithIdentity("worker"), event.WithLocalWake(wake))
```
