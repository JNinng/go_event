# go_event

后端无关的事件生产/消费库（Go）。提供两种消费方式：

- **广播消费**：发完即忘，上游无感；消费端不在存储侧留下任何簿记。
- **认领消费**：消费者身份 + 租约 + 心跳 + 完成标记；失败自动重试且有上限。

两种消费方式与**强类型事件 / 无参事件**两个维度正交组合，支持分布式多实例与同进程就近唤醒。存储后端可插拔，内置两个 Postgres 实现（`pgxc` 基于 pgx v5，`postgrec` 基于 `database/sql`）。

> **定位**：面向低频事件的任务协作场景（长尾副作用异步化、完成状态追踪），不追求高吞吐流水线与毫秒级投递。选型与边界见 [docs/design.md](docs/design.md)。

## 特性

- **2×2 正交**：`Declare[T]` 声明强类型事件，`NoPayload` 表示无参事件；广播/认领共享同一 `Handler[T]` 签名。
- **广播发完即忘**：基线锚定于订阅生效时刻（Start 前注册在 `Runner.Start` 内锚定；启动后动态注册在注册调用内锚定），只处理订阅生效后发布的事件；失败仅记日志跳过，不重试、不阻塞、不保序。
- **动态订阅**：订阅注册在 Runner 生命周期内任意时刻可用（Stop 前），启动后注册即时生效——广播基线锚定于注册调用、认领起点对齐新身份口径；Stop 后注册返回 `ErrRunnerStopped`（ADR 0015）。
- **认领至少一次**：租约互斥、自动心跳续租、接管计入重试、递增退避、`done`/`failed` 终态；失败终态留存错误摘要与时刻（`last_error`/`failed_at`，去除控制字符、截断 4 KiB、不含堆栈），可直接查库排障；迟到的 `Complete`/`Fail` 不生效。接管与终态计数随 `Claim` 的 `ClaimResult` 返回、与落库事实一致，`<scope>.claim.takeover` / `.terminal_failed` 指标与 Observer 事件可直接观测接管。
- **查询面（可选）**：`Inspector` 只读查询——事件 × 消费者身份的状态与重试计数、按身份的分档计数（「待处理」= 该身份无认领行）、failed 事件偏移分页列表（错误摘要与终态时刻随行返回）；按能力探测接入（对 `Driver` 做 `event.Inspector` 类型断言或后端 `NewInspector` 构造），结果仅在保留窗口内可见。
- **管理面（可选）**：`Admin` 写操作与运行面分离、不进 `Driver`——`ReplayFailed` 把（事件 × 消费者身份）的 `failed` 终态行重置为可认领（仅 failed 可重放，`done` 不可逆；重试计数归零、清租约、立即可认领；`last_error` 保留、`failed_at` 清空）；经后端 `NewAdmin` 构造，重放窗口 = 保留窗口。写路径加固：持与迁移执行共用的命名空间互斥锁（等待有界）、行归属校验即 CAS、操作来源观测（指标 / 日志 / Observer 事件）、错误可判别（`ErrAdminLockTimeout` / 迁移面哨兵 / 连接故障）。
- **组合对象（可选便利）**：后端 `NewStore` 一个对象同时持有 `Driver` / `Inspector` / `Admin` / `TransactionalAppender`（组合而非合并接口，核心仍保持独立能力）；选项解析一次、各面共享同一连接与命名空间、观测口径一致，各面行为与独立构造等价。
- **多身份**：一个进程可承载多个消费者身份，各身份独立认领；同一 `Runner` 可混合承载广播与认领订阅。
- **延迟投递**：`WithDeliverAt` 声明最早投递时刻（零值 = 立即），到期前行不满足 Fetch / Claim 下推条件；保留窗口自可投递时刻起算（延迟行不因等待投递被清理）；与广播消费组合有水位越过边界，定时必达用认领消费（ADR 0013）。
- **合并投递**：`WithCoalesceKey` 声明合并键（作用域 (Type, key)，与事件 ID 正交），同键短期多次发布只消费最新一次——Append 原子将同键待消费前驱置为 superseded 并插入新行，Fetch / Claim 下推排除（广播水位直接越过）；不内建时间窗，去抖经与 `WithDeliverAt` 组合表达（ADR 0014）。
- **分区公平**：`WithPartitionKey` 声明分区键（作用域 (Type, key)，与事件 ID、合并键正交），认领拾取按（分区内位次, position）交错——单一业务键的大量慢任务不再挤占其他键（受害键队首与洪泛键队首同层竞争，max-min 公平），单区独占积压仍占满并发（吞吐不降）；无键行为与 position FIFO 完全一致（退化等价）；退避不阻塞同区后继（分区公平不是分区串行）；广播消费不使用（ADR 0016）。
- **事件链**：`WithCorrelationID` / `WithCausationID` / `WithChain` 声明链 ID 与直接前因（纯透传、任意字符串不校验），correlation\_id 贯穿一条业务链的事件族、causation\_id 指向引发本事件的那条事件；Handler 内再发布经 `WithChain(e.Chain())` 一行传播（causation=父事件 ID、继承链根，父未入链以父 ID 为新链根），库不做自动传播、不做按链查询（ADR 0018）。
- **就近唤醒**：同进程发布触发本实例 poller 立即拉取；仅信号，不跳过存储，跨实例与信号丢失由轮询兜底。pgxc 另提供跨实例推送唤醒（LISTEN/NOTIFY，`Wake.Bind` 桥接，仅信号、断连重连；postgrec 退化轮询）——同样仅信号不承载投递保证（ADR 0013）。
- **幂等发布**：发布侧生成或通过 `WithEventID` 显式指定唯一事件 ID，重复 `Append` 同 ID 幂等（首写为准）；元数据块原样透传（如 `trace_id`）。
- **可观测**：otel 指标 + slog 日志 + 类型化 Observer，默认跟随全局装配（未配置即 noop 静默）；core 计量发布/消费/终态操作，后端计量迁移生命周期与管理面写操作（见 usage.md §13、ADR 0008）。
- **迁移模式**：`Create`（缺省，首次操作持迁移锁幂等应用版本计划全量语句；升级随部署隐式发生）/ `Verify`（只读自检）/ `None`；运行账号只有 DML 权限时用后两者，部署期由高权限连接建表。
- **最小缝合点**：`Driver` 只做单次原子操作，全部编排（轮询、心跳、重试、并发、优雅停机）在 core 的 `Runner`。
- **多 module**：core 依赖标准库与 otel/metric（可观测，未配置即 noop），后端依赖按需引入；接口语义由 `eventtest` 契约测试约束。

## 两种消费方式对比

| 维度 | 广播消费 | 认领消费 |
| --- | --- | --- |
| 投递语义 | 尽力而为，不承诺 at-least-once | at-least-once，不承诺 exactly-once |
| 存储簿记 | 无；已读水位保存在实例内存 | `event_claim` 租约表 |
| 起点 | 订阅生效（`Start` 或动态注册返回）之后发布的事件 | 无主历史事件；新身份与动态注册的订阅重放保留窗口内全部历史 |
| 失败处理 | 记日志跳过 | 退避重试，达上限置 `failed` |
| 消费者身份 | 不需要 | 必需（构造默认或订阅覆盖） |
| 多实例 | 每个实例各自全收 | 同身份同一时刻至多一个活跃租约 |
| 适用场景 | 通知、广播类副作用 | 任务、需要完成追踪与自动重试的副作用 |

## 安装

core 与后端是独立的 Go module，按需引入：

```bash
go get github.com/jninng/go_event            # core
go get github.com/jninng/go_event/pgxc       # Postgres（pgx v5）
# 或
go get github.com/jninng/go_event/postgrec   # Postgres（database/sql）

go get github.com/jninng/go_event/eventtest  # 用 inmem 做本地测试 / 编写新后端契约测试
```

## 快速开始

以下示例使用 `pgxc`。缺省迁移模式 `Create` 会在首次操作时持迁移锁幂等应用
版本计划全量语句；
若表已由部署流程建好、运行账号只有 DML 权限，改用
`pgxc.WithMigrateMode(event.MigrateVerify)`（启动自检）或
`pgxc.WithMigrateMode(event.MigrateNone)`（完全交给部署流程）。

```go
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jninng/go_event"
	"github.com/jninng/go_event/pgxc"
)

type DocUploaded struct{ DocID string }

// 事件声明：Name 是认领与路由的稳定标识，改名即破坏性变更。
var docUploaded = event.Declare[DocUploaded]("doc.uploaded")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	pool, err := pgxpool.New(ctx, "postgres://user:pass@localhost:5432/app")
	if err != nil {
		slog.Error("connect", "err", err)
		return
	}
	defer pool.Close()

	drv := pgxc.NewDriver(pool, pgxc.WithRetention(7*24*time.Hour))
	wake := event.NewLocalWake() // 同进程发布 → 本实例 poller 立即拉取

	pub := event.NewPublisher(drv, event.WithLocalWake(wake))
	run := event.NewRunner(drv, event.WithLocalWake(wake))

	err = docUploaded.SubscribeBroadcast(run, func(ctx context.Context, e event.Envelope[DocUploaded]) error {
		slog.Info("doc uploaded", "doc", e.Payload.DocID,
			"trace_id", e.Metadata["trace_id"])
		return nil
	})
	if err != nil {
		slog.Error("subscribe", "err", err)
		return
	}

	if err := run.Start(ctx); err != nil {
		slog.Error("start", "err", err)
		return
	}
	defer run.Stop(context.Background())

	// 主流程发布即返回，上游无需感知消费方。
	if err := docUploaded.Publish(ctx, pub, DocUploaded{DocID: "d-1"}); err != nil {
		slog.Error("publish", "err", err)
	}

	slog.Info("consumer running; press Ctrl+C to exit")
	<-ctx.Done()
}
```

完整教程（认领消费、多身份、选项参考、测试与运维注意事项）见 [usage.md](usage.md)。

## 仓库布局

module path 为 `github.com/jninng/go_event`，子 module 独立发版（如 `pgxc/v0.1.0`）。

| 路径 | 内容 |
| --- | --- |
| `*.go`（仓库根） | core：事件声明、Publisher、Runner、Driver 接口、codec、就近唤醒（package `event`） |
| `pgxc/` | Postgres 后端，pgx v5 连接池 |
| `postgrec/` | Postgres 后端，标准库 `database/sql` |
| `postgresschema/` | Postgres 方言 DDL 单一事实源（版本计划、期望对象、锁语句与共享执行器，无驱动依赖） |
| `eventtest/` | 契约测试套件；`eventtest/inmem` 为进程内 Driver，`eventtest/simmigrate` 为迁移模拟 backend |
| `docs/` | 设计文档、API 签名、ADR |

## 文档

- [使用指南](usage.md)：从安装到广播/认领消费、后端配置、测试与常见问题。
- [设计文档](docs/design.md)：能力面与语义的单一事实源。
- [API 签名](docs/api.md)：接口、结构体、选项与错误。
- [架构决策记录](docs/adr/)：多 module 布局、两种消费方式、就近唤醒、需求驱动拉取、后端能力边界、广播/认领语义、迁移模式与迁移协议、可观测（0008）、错误摘要落库（0009）、管理面写面与重放（0010）、认领接管与终态计数（0011）、outbox 事务性入队与广播位置语义重审（0012）、延迟事件与跨实例低延迟唤醒（0013）、合并投递同键最新一次消费（0014）、启动后动态注册订阅（0015）、分区公平认领（0016）、dead-letter 处置钩子（0017）、事件链纯透传与便捷派生（0018）。

## 开发与测试

仓库使用 `go.work` 串联各 module：

```bash
# core
go test ./...

# 各子 module 分别测试
(cd eventtest && go test ./...)
(cd pgxc && go test ./...)
(cd postgrec && go test ./...)
(cd postgresschema && go test ./...)
```

Postgres 集成测试需要真实数据库，通过 `TEST_POSTGRES_DSN` 启用（未设置时跳过）：

```bash
TEST_POSTGRES_DSN='postgres://user:pass@localhost:5432/postgres' go test ./...
```

新后端必须实现 `event.Driver`，按能力面通过以下契约测试套件（进程内模拟 backend 常驻，真实 Postgres 集成由环境变量门控）：

- `eventtest.RunSuite` + `eventtest.RunRetentionSuite`：`Driver` 全套契约测试。
- `eventtest.RunMigrationSuite`：迁移面，由后端提供 `MigrationBackend` 实现。
- `eventtest.RunInspectorSuite`：提供只读查询面的后端（pgxc / postgrec / inmem）加跑；套件对 Driver 做 `event.Inspector` 类型断言探测。
- `eventtest.RunAdminReplaySuite`：提供管理面的后端加跑；`admin` 由后端 `NewAdmin` 构造传入，套件经 `AdminExclusionLock` / `AdminObserverSetter` 注入接口断言互斥与操作来源观测，缺失即 Fatal。
- `eventtest.RunStoreSuite`：提供组合对象 `Store` 的后端加跑；传入同一 Store 的三面，钉住三面同源与独立构造等价。
- `eventtest.RunTransactionalAppendSuite`：提供事务性入队（outbox）的后端加跑；经 `TxSession` 适配注入事务载体，钉住回滚零事件、提交前不可见、提交后可见、事务内幂等与乱序边界（ADR 0012）。
- `eventtest.RunCoalescingSuite`：合并投递为核心语义（全后端同形实现），加跑；latest-wins、双模式排除、保守取代范围、ID 正交、与延迟组合、AppendTx 同事务、superseded 分档与保留期清理（ADR 0014）。
- `eventtest.RunPartitionFairnessSuite`：分区公平认领为核心语义（全后端同形实现），加跑；退化等价、洪泛键不挤占、交错排空序、单区独占占满限额、无键行各自成区、资格边界不进秩窗口、退避不阻塞同区后继、信封透传、接管计数不变（ADR 0016）。
- `eventtest.RunEventChainSuite`：事件链字段为核心语义（全后端同形实现），加跑；广播与认领两路透传、空串=未设置零回归、Chain 派生三分支、选项顺序、与合并/分区/延迟/元数据组合正交（ADR 0018）。

## 状态与路线

- **P0（已实现）**：事件生产、广播消费、认领消费、就近唤醒、Postgres 两个后端、契约测试（覆盖两种消费方式与保留窗口清理）；持久结构迁移三模式（`Create` 缺省 / `Verify` / `None`）、版本化迁移（幂等语句、单一执行路径、无台账，升级随部署隐式发生）、基线接管校验、迁移能力声明与 `RunMigrationSuite`；失败错误摘要落库（`Fail` 扩展，ADR 0009）；`Inspector` 只读查询面（状态 / 分档计数 / failed 分页列表，按能力探测接入）；`Admin` 管理面 failed 手工重放与加固（持迁移互斥锁、CAS 行归属校验、操作来源观测、错误可判别，ADR 0010）；otel 指标 + slog + 类型化 Observer 观测面（ADR 0008）；接管计数（`Claim` 返回 `ClaimResult{Leases, Takeovers, TerminalFailed}`，ADR 0011）；后端组合对象 `Store`（三面同源便利构造，各面与独立构造等价）。
- **P1（已落地：outbox）**：事务性入队 `TransactionalAppender`（业务事务与事件入队原子提交/回滚；core 不定义接口，pgxc / postgrec / inmem 各提供构造或经组合对象 Store 聚合，ADR 0012——广播位置语义随本项重审定稿：事务内发布下广播投递为尽力而为，认领消费不受影响）。
- **P1（已落地：延迟事件与跨实例唤醒）**：`WithDeliverAt` / `RawEnvelope.DeliverAt` 延迟投递（Fetch / Claim 下推 `deliver_at <= now`；保留窗口自可投递时刻起算；广播组合的水位越过边界写进文档，ADR 0013）；跨实例推送唤醒由 pgxc `Wake`（LISTEN/NOTIFY，专用连接 + 断线重连，payload 只带 schema 名）桥接 `LocalWake.NotifyAll`，postgrec 退化轮询（ADR 0013）。**P1（已落地：合并投递）**：`WithCoalesceKey` / `RawEnvelope.CoalesceKey` 同键最新一次消费（Append 单条 CTE 原子取代与插入，v1 保守取代范围仅无认领行的待消费前驱；Fetch / Claim 下推排除被取代行，一种机制服务广播与认领；不内建时间窗——去抖经与 `WithDeliverAt` 组合表达；`<scope>.append.supersede` 计数与 Inspector superseded 分档；Postgres 后端 v4 加列，ADR 0014）。**P1（规划）**：无——生产化缺口收尾完成；剩余规划项见 design.md §9.3（管理面查询、真推送投递 DeliverySource）。
- **P2（已落地：分区公平、批量认领）**：`WithPartitionKey` 分区公平认领——拾取按（分区内位次, position）交错（max-min 公平、单区独占吞吐不降、无键退化等价），Postgres 后端 v5 加列，ADR 0016；批量认领由 `Driver.Claim`（`Limit`）与 `Runner` 按 `min(WithFetchLimit, 空闲并发槽位)` 一次抢多条覆盖，不预取超出并发槽位的未派发租约（契约套件 `RunSuite` 覆盖多轮分批耗尽与非正限额边界）。
- **P2（已落地：事件链）**：`WithCorrelationID` / `WithCausationID` / `WithChain` / `RawEnvelope.CorrelationID` / `RawEnvelope.CausationID` 业务链事件族追踪——correlation\_id 贯穿一条链、causation\_id 指向直接前因，纯透传（不校验、不建索引、不做 Inspector 查询），便捷派生 `Chain` / `Envelope.Chain()` 一行传播（库不做自动传播），Postgres 后端 v6 加列，ADR 0018。
- **P2（规划）**：NATS JetStream / RocketMQ / Redis Stream / RabbitMQ 后端、限流背压、按链查询（Inspector 链字段过滤，另立 ADR）。

详见 [docs/design.md §9](docs/design.md)。

## 许可证

本项目采用 [MIT 许可证](LICENSE)。
