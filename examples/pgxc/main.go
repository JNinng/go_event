package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/jninng/go_event/pgxc"
)

const defaultDSN = "postgres://postgresql:root@localhost:5432/postgres?sslmode=disable"

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "example failed: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		dsn = defaultDSN
	}
	return runWithConfig(ctx, dsn, os.Getenv("KEEP_SCHEMA") == "1")
}

func runWithConfig(ctx context.Context, dsn string, keepSchema bool) error {
	// 日志器：Warn 级别减少热路径噪音，重要生命周期与示例进度由 fmt 输出。
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))

	// OpenTelemetry 内存指标收集器，便于在程序结束时打印所有落库/运行指标。
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.Background()) }()

	obs := &demoObserver{}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping postgres: %w", err)
	}

	// 独立临时 schema，避免污染默认库；设 KEEP_SCHEMA=1 可保留表便于手工检查。
	schema := fmt.Sprintf("go_event_demo_%d", time.Now().UnixNano())
	if !keepSchema {
		defer func() {
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cleanCancel()
			_, _ = pool.Exec(cleanCtx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
		}()
	}

	fmt.Printf("=== go_event + pgxc 全量对外 API 示例 (schema=%s) ===\n", schema)

	// 1. 迁移、校验、能力声明、选项与各能力面构造
	store, err := demoMigrationAndConstructors(ctx, pool, schema, logger, mp, obs)
	if err != nil {
		return fmt.Errorf("section 1 (migration): %w", err)
	}

	// 2 & 3. 广播/认领 2×2、多身份、心跳/重试/退避、本地与跨实例唤醒、动态订阅、Run 与哨兵错误
	if err := demoPubSubAndRunner(ctx, pool, schema, store, logger, mp, obs); err != nil {
		return fmt.Errorf("section 2-3 (pubsub/runner): %w", err)
	}

	// 4. 延迟投递（WithDeliverAt）与合并投递（WithCoalesceKey + 去抖组合）
	if err := demoDelayedAndCoalescing(ctx, store, logger, mp, obs); err != nil {
		return fmt.Errorf("section 4 (delayed/coalesce): %w", err)
	}

	// 5. 分区公平认领（WithPartitionKey）
	if err := demoPartitionFairness(ctx, store, logger, mp, obs); err != nil {
		return fmt.Errorf("section 5 (partition fairness): %w", err)
	}

	// 6. 批量认领（Driver.Claim Limit 分批 + Runner 并发槽位批认领）
	if err := demoBatchClaim(ctx, store, logger, mp, obs); err != nil {
		return fmt.Errorf("section 6 (batch claim): %w", err)
	}

	// 7. 事务性入队 Outbox（TransactionalAppender.AppendTx：提交与回滚）
	if err := demoTransactionalOutbox(ctx, pool, schema, store); err != nil {
		return fmt.Errorf("section 7 (outbox): %w", err)
	}

	// 8. 只读查询面 Inspector 与管理写面 Admin（含互斥锁超时 ErrAdminLockTimeout）
	if err := demoInspectorAndAdmin(ctx, pool, schema, store, logger, mp, obs); err != nil {
		return fmt.Errorf("section 8 (inspector/admin): %w", err)
	}

	// 9. 底层 Driver 原子原语（Append / HeadPosition / Fetch / Claim / Heartbeat / Fail / Complete / SanitizeErrorSummary）
	if err := demoLowLevelDriver(ctx, store.Driver); err != nil {
		return fmt.Errorf("section 9 (driver): %w", err)
	}

	// 10. 可观测汇总：OpenTelemetry 指标快照与 ObserverV4 统计
	if err := demoObservabilitySummary(ctx, reader, obs); err != nil {
		return fmt.Errorf("section 10 (observability): %w", err)
	}

	// 顺带演示 MigrateNone 模式构造的运行面能正常读取已迁移的 schema。
	noneDrv := pgxc.NewDriver(pool,
		pgxc.WithSchema(schema),
		pgxc.WithMigrateMode(pgxcModeNone()),
	)
	if _, err := noneDrv.HeadPosition(ctx, docUploaded.Name); err != nil {
		return fmt.Errorf("verify MigrateNone driver: %w", err)
	}

	fmt.Println("\n=== 全部对外 API 演示完成 ===")
	return nil
}

func section(title string) {
	fmt.Printf("\n------------------------------------------------------------\n%s\n------------------------------------------------------------\n", title)
}
