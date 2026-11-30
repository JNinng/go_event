package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric"

	"github.com/jninng/go_event"
	"github.com/jninng/go_event/pgxc"
)

func pgxcModeNone() event.MigrateMode {
	return event.MigrateNone
}

// demoMigrationAndConstructors 演示：
//   - pgxc.Capabilities / Statements / SQL / Verify / Migrate
//   - event.MigrateMode（MigrateCreate / MigrateVerify / MigrateNone + String）
//   - *event.VerifyError / VerifyReport / VerifyIssue / VerifyProblem / ObjectKind
//   - event.IsPermanentMigrationError + ErrInvalidSchema / ErrMigrateModeUnsupported
//   - pgxc 全部选项：WithSchema / WithRetention / WithMigrateMode / WithLogger /
//     WithMeterProvider / WithScopeName / WithObserver / WithAdminLockWait
//   - 独立构造（NewDriver / NewInspector / NewAdmin / NewTransactionalAppender）与
//     组合对象构造（NewStore）及能力探测（Driver -> event.Inspector）
func demoMigrationAndConstructors(
	ctx context.Context,
	pool *pgxpool.Pool,
	schema string,
	logger *slog.Logger,
	mp metric.MeterProvider,
	obs event.Observer,
) (*pgxc.Store, error) {
	section("1. 迁移、校验、能力声明与能力面构造")

	// 1.1 能力声明
	caps := pgxc.Capabilities()
	fmt.Printf("[Capabilities] Atomicity=%d(transactional=%v) Lock=%d(xact=%v) LockRelease=%d Completion=%d ImplicitCommit=%v NonTxSteps=%v\n",
		caps.Atomicity, caps.Atomicity == event.DDLAtomicTransactional,
		caps.Lock, caps.Lock == event.LockTransaction,
		caps.LockRelease, caps.Completion, caps.ImplicitCommit, caps.NonTransactionalSteps)
	fmt.Printf("[Capabilities] IfNotExists[table]=%d Probe[column]=%d ErrorClasses=%+v\n",
		caps.IfNotExists[event.KindTable], caps.Probe[event.KindColumn], caps.Errors)

	// 1.2 导出 DDL 语句与带锁完整手工脚本
	stmts, err := pgxc.Statements(pgxc.WithSchema(schema))
	if err != nil {
		return nil, fmt.Errorf("pgxc.Statements: %w", err)
	}
	sqlScript, err := pgxc.SQL(pgxc.WithSchema(schema))
	if err != nil {
		return nil, fmt.Errorf("pgxc.SQL: %w", err)
	}
	fmt.Printf("[DDL 导出] Statements=%d 条, SQL 脚本长度=%d 字节（首行: %q）\n",
		len(stmts), len(sqlScript), strings.Split(sqlScript, "\n")[0])

	// 1.3 迁移相关哨兵错误与 IsPermanentMigrationError
	if _, err := pgxc.Statements(pgxc.WithSchema("bad-schema-name!")); err != nil {
		fmt.Printf("[哨兵错误] 非法 schema -> ErrInvalidSchema=%v, IsPermanent=%v (%v)\n",
			errors.Is(err, event.ErrInvalidSchema), event.IsPermanentMigrationError(err), err)
	}
	if err := pgxc.Migrate(ctx, pool, pgxc.WithSchema(schema), pgxc.WithMigrateMode(event.MigrateVerify)); err != nil {
		fmt.Printf("[哨兵错误] Migrate 传 WithMigrateMode -> ErrMigrateModeUnsupported=%v, IsPermanent=%v\n",
			errors.Is(err, event.ErrMigrateModeUnsupported), event.IsPermanentMigrationError(err))
	}
	fmt.Printf("[迁移错误分类] LockTimeout(永久=%v) PermissionDenied(永久=%v) Unsupported(永久=%v)\n",
		event.IsPermanentMigrationError(event.ErrMigrationLockTimeout),
		event.IsPermanentMigrationError(event.ErrMigrationPermissionDenied),
		event.IsPermanentMigrationError(event.ErrMigrationUnsupported))

	// 1.4 迁移前 Verify：返回非 OK 报告与 *event.VerifyError（均属永久配置错误）
	reportBefore, verifyErr := pgxc.Verify(ctx, pool,
		pgxc.WithSchema(schema),
		pgxc.WithLogger(logger),
		pgxc.WithMeterProvider(mp),
		pgxc.WithScopeName("pgxc"),
	)
	var vErr *event.VerifyError
	if errors.As(verifyErr, &vErr) {
		fmt.Printf("[迁移前 Verify] OK=%v, Issues=%d, 首项={Object:%s Kind:%s Problem:%s}, IsPermanent=%v\n",
			reportBefore.OK(), len(vErr.Report.Issues),
			vErr.Report.Issues[0].Object, vErr.Report.Issues[0].Kind, vErr.Report.Issues[0].Problem,
			event.IsPermanentMigrationError(verifyErr))
	}

	// 1.5 显式执行 Migrate（幂等，可重复执行）
	if err := pgxc.Migrate(ctx, pool,
		pgxc.WithSchema(schema),
		pgxc.WithLogger(logger),
		pgxc.WithMeterProvider(mp),
		pgxc.WithScopeName("pgxc"),
	); err != nil {
		return nil, fmt.Errorf("pgxc.Migrate: %w", err)
	}

	// 1.6 迁移后 Verify
	reportAfter, err := pgxc.Verify(ctx, pool,
		pgxc.WithSchema(schema),
		pgxc.WithLogger(logger),
		pgxc.WithMeterProvider(mp),
		pgxc.WithScopeName("pgxc"),
	)
	if err != nil {
		return nil, fmt.Errorf("pgxc.Verify after migrate: %w", err)
	}
	fmt.Printf("[迁移后 Verify] OK=%v, Issues=%d（模式名: %s / %s / %s）\n",
		reportAfter.OK(), len(reportAfter.Issues),
		event.MigrateCreate.String(), event.MigrateVerify.String(), event.MigrateNone.String())

	// 1.7 展示独立构造与能力边界（Driver 实现 Inspector，不实现 Admin）
	opts := []pgxc.Option{
		pgxc.WithSchema(schema),
		pgxc.WithRetention(7 * 24 * time.Hour),
		pgxc.WithMigrateMode(event.MigrateVerify),
		pgxc.WithLogger(logger),
		pgxc.WithMeterProvider(mp),
		pgxc.WithScopeName("pgxc"),
		pgxc.WithObserver(obs),
		pgxc.WithAdminLockWait(3 * time.Second),
	}
	standaloneDriver := pgxc.NewDriver(pool, opts...)
	standaloneInspector := pgxc.NewInspector(pool, opts...)
	standaloneAdmin := pgxc.NewAdmin(pool, opts...)
	standaloneOutbox := pgxc.NewTransactionalAppender(pool, opts...)
	_, driverIsInspector := standaloneDriver.(event.Inspector)
	_, driverIsAdmin := standaloneDriver.(event.Admin)
	fmt.Printf("[独立构造与能力探测] Driver 实现 Inspector=%v, 实现 Admin=%v; 独立面均已构造(%T, %T, %T)\n",
		driverIsInspector, driverIsAdmin, standaloneInspector, standaloneAdmin, standaloneOutbox)

	// 1.8 组合对象 NewStore（推荐：一次解析选项、共享 ensure 与观测口径）
	store := pgxc.NewStore(pool, opts...)
	fmt.Println("[NewStore] 已创建组合对象，持有 Driver / Inspector / Admin / TransactionalAppender 四面")

	return store, nil
}
