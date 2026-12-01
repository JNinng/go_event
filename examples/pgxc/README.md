# pgxc 全量对外 API 示例（独立 Go Module）

本目录是一个独立的 Go module（`github.com/jninng/go_event/examples/pgxc`），使用
`pgxc`（pgx v5 连接池后端）端到端演示 `go_event` core 与 `pgxc` 的全部对外 API。

## 前置条件

- Go 1.26+
- 可连接的 PostgreSQL 实例（默认 `postgres://postgresql:root@localhost:5432/postgres?sslmode=disable`）

## 运行方式

```bash
cd examples/pgxc

# 使用默认本地连接串运行（自动建临时 schema，退出自动清理）
go run .

# 或脱离 go.work 作为完全独立 module 运行
GOWORK=off go run .

# 自定义连接串
POSTGRES_DSN="postgres://user:pass@localhost:5432/mydb?sslmode=disable" go run .

# 如需保留临时 schema 以便查表
KEEP_SCHEMA=1 go run .
```

## 演示内容一览

| 章节 | 文件 | 覆盖的对外 API |
| --- | --- | --- |
| 1. 迁移与构造 | `demo_migration.go` | `pgxc.Capabilities`、`Statements`、`SQL`、`Verify`、`Migrate`、`NewDriver`、`NewInspector`、`NewAdmin`、`NewTransactionalAppender`、`NewStore`、全部 `pgxc.Option`、`event.MigrateMode`、`*event.VerifyError`、`IsPermanentMigrationError`、`ErrInvalidSchema`、`ErrMigrateModeUnsupported` |
| 2-3. 发布订阅与 Runner | `demo_pubsub.go` | `Declare[T]`、`NoPayload`、`NewJSONCodec`/`Codec`、`NewPublisher`（全部选项）、`Publish`/`ev.Publish`/`PublishNoPayload`、`WithEventID`（幂等 + `ErrEmptyEventID`）、`WithMetadata`、`NewRunner`（全部选项）、`SubscribeBroadcast`/`SubscribeClaim`（2×2 组合、多身份、全部 `SubscribeOption`、`LinearBackoff`/`ExponentialBackoff`）、`NewLocalWake`/`NotifyAll`、`pgxc.NewWake`/`Bind`/`Close`、动态订阅、`Start`/`Stop`/`Run`、`ErrNotClaimSubscription`/`ErrIdentityMissing`/`ErrRunnerStopped` |
| 4. 延迟与合并投递 | `demo_delivery_semantics.go` | `WithDeliverAt`、`WithCoalesceKey`（及去抖组合） |
| 5. 分区公平认领 | `demo_delivery_semantics.go` | `WithPartitionKey`（热键积压下的跨分区交错认领） |
| 6. 事务性 Outbox | `demo_delivery_semantics.go` | `TransactionalAppender.AppendTx`（`pgx.Tx` 事务回滚与提交） |
| 7. Inspector、Admin 与 Dead-Letter | `demo_ops.go` | `Inspector.ClaimState`/`CountStates`/`FailedEvents`（`FailedQuery`、`ClaimStatus`）、`Admin.ReplayFailed`、`AdminReplay*` 枚举、`WithAdminLockWait` + `ErrAdminLockTimeout`、`WithDeadLetterHandler`/`DeadLetterEvent`/`FailResult` |
| 8. 底层 Driver 原语 | `demo_ops.go` | `Driver.Append`（`AppendResult`）、`HeadPosition`、`Fetch`、`Claim`（`ClaimResult`/`Lease`）、`Heartbeat`、`Fail`、`Complete`、`SanitizeErrorSummary`、`MaxErrorSummaryBytes` |
| 9. 可观测汇总 | `demo_ops.go` | OpenTelemetry `MeterProvider` 指标采集（`go_event.*` / `pgxc.*`）与 `Observer`/`ObserverV2`/`ObserverV3`/`ObserverV4` 全回调 |
