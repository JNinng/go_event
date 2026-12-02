package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/jninng/go_event"
	"github.com/jninng/go_event/pgxc"
)

var testSchemaSeq atomic.Int64

type testEnv struct {
	pool   *pgxpool.Pool
	schema string
	logger *slog.Logger
	reader *sdkmetric.ManualReader
	mp     *sdkmetric.MeterProvider
	obs    *demoObserver
	store  *pgxc.Store
}

func requirePostgresDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("TEST_POSTGRES_DSN not set; skipping pgxc example integration test")
	}
	return dsn
}

// setupTestEnv 建立独立临时 schema 并可按需预迁移，测试结束自动清理。
func setupTestEnv(t *testing.T, migrate bool) *testEnv {
	t.Helper()
	dsn := requirePostgresDSN(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("pool.Ping: %v", err)
	}

	schema := fmt.Sprintf("go_event_ex_%d_%d", time.Now().UnixNano(), testSchemaSeq.Add(1))
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanCancel()
		_, _ = pool.Exec(cleanCtx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
	})

	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	obs := &demoObserver{}
	env := &testEnv{
		pool:   pool,
		schema: schema,
		logger: logger,
		reader: reader,
		mp:     mp,
		obs:    obs,
	}

	if migrate {
		if err := pgxc.Migrate(ctx, pool,
			pgxc.WithSchema(schema),
			pgxc.WithLogger(logger),
			pgxc.WithMeterProvider(mp),
			pgxc.WithScopeName("pgxc"),
		); err != nil {
			t.Fatalf("pgxc.Migrate: %v", err)
		}
		env.store = pgxc.NewStore(pool,
			pgxc.WithSchema(schema),
			pgxc.WithRetention(7*24*time.Hour),
			pgxc.WithMigrateMode(event.MigrateVerify),
			pgxc.WithLogger(logger),
			pgxc.WithMeterProvider(mp),
			pgxc.WithScopeName("pgxc"),
			pgxc.WithObserver(obs),
			pgxc.WithAdminLockWait(3*time.Second),
		)
	}

	return env
}

func TestRunWithConfig_ValidDSN_CompletesAllSections(t *testing.T) {
	dsn := requirePostgresDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	if err := runWithConfig(ctx, dsn, false); err != nil {
		t.Fatalf("runWithConfig: %v", err)
	}
}

func TestDemoMigrationAndConstructors_EmptySchema_MigratesAndBuildsStore(t *testing.T) {
	env := setupTestEnv(t, false)
	ctx := t.Context()

	store, err := demoMigrationAndConstructors(ctx, env.pool, env.schema, env.logger, env.mp, env.obs)
	if err != nil {
		t.Fatalf("demoMigrationAndConstructors: %v", err)
	}
	if store == nil || store.Driver == nil || store.Inspector == nil || store.Admin == nil || store.TransactionalAppender == nil {
		t.Fatalf("store surfaces must all be non-nil: %+v", store)
	}
	report, err := pgxc.Verify(ctx, env.pool, pgxc.WithSchema(env.schema))
	if err != nil || !report.OK() {
		t.Fatalf("Verify after migration: err=%v report=%+v", err, report)
	}
}

func TestDemoPubSubAndRunner_AllModes_DeliversAndStopsCleanly(t *testing.T) {
	env := setupTestEnv(t, true)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	if err := demoPubSubAndRunner(ctx, env.pool, env.schema, env.store, env.logger, env.mp, env.obs); err != nil {
		t.Fatalf("demoPubSubAndRunner: %v", err)
	}
	for _, consumer := range []string{"vectorizer", "worker-default"} {
		st, ok, err := env.store.Inspector.ClaimState(ctx, "doc.vectorize:doc-1", consumer)
		if err != nil {
			t.Fatalf("ClaimState(%s): %v", consumer, err)
		}
		if !ok || st.Status != event.ClaimDone {
			t.Fatalf("ClaimState(%s) = (ok=%v, status=%s), want done", consumer, ok, st.Status)
		}
	}
}

func TestDemoDelayedAndCoalescing_ThreeVersions_DeliversOnlyLatest(t *testing.T) {
	env := setupTestEnv(t, true)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	if err := demoDelayedAndCoalescing(ctx, env.store, env.logger, env.mp, env.obs); err != nil {
		t.Fatalf("demoDelayedAndCoalescing: %v", err)
	}
	counts, err := env.store.Inspector.CountStates(ctx, indexRebuild.Name, "rebuilder")
	if err != nil {
		t.Fatalf("CountStates: %v", err)
	}
	if counts.Superseded != 2 || counts.Done != 1 || counts.Pending != 0 {
		t.Fatalf("CountStates = %+v, want Superseded=2 Done=1 Pending=0", counts)
	}
}

func TestDemoPartitionFairness_HotAndLightKeys_DrainsAllSixEvents(t *testing.T) {
	env := setupTestEnv(t, true)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	if err := demoPartitionFairness(ctx, env.store, env.logger, env.mp, env.obs); err != nil {
		t.Fatalf("demoPartitionFairness: %v", err)
	}
	counts, err := env.store.Inspector.CountStates(ctx, partitionJob.Name, "partition-worker")
	if err != nil {
		t.Fatalf("CountStates: %v", err)
	}
	if counts.Done != 6 || counts.Pending != 0 || counts.Processing != 0 {
		t.Fatalf("CountStates = %+v, want Done=6 Pending=0 Processing=0", counts)
	}
}

func TestDemoBatchClaim_DriverAndRunner_DrainsAllAndObservesMultiLeaseBatch(t *testing.T) {
	env := setupTestEnv(t, true)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	if err := demoBatchClaim(ctx, env.store, env.logger, env.mp, env.obs); err != nil {
		t.Fatalf("demoBatchClaim: %v", err)
	}
	for _, consumer := range []string{"batch-driver-worker", "batch-runner-worker"} {
		counts, err := env.store.Inspector.CountStates(ctx, batchJob.Name, consumer)
		if err != nil {
			t.Fatalf("CountStates(%s): %v", consumer, err)
		}
		if counts.Done != 5 || counts.Pending != 0 || counts.Processing != 0 {
			t.Fatalf("CountStates(%s) = %+v, want Done=5 Pending=0 Processing=0", consumer, counts)
		}
	}

	env.obs.mu.Lock()
	claims := append([]event.ClaimEvent(nil), env.obs.claims...)
	env.obs.mu.Unlock()
	multiLeaseRound := false
	for _, c := range claims {
		if c.Event == batchJob.Name && c.Identity == "batch-runner-worker" && c.Leases > 1 {
			multiLeaseRound = true
			break
		}
	}
	if !multiLeaseRound {
		t.Fatalf("expected Runner to claim >1 leases in a batch round, got claims=%+v", claims)
	}
}

func TestDemoTransactionalOutbox_RollbackAndCommit_OnlyCommittedPersisted(t *testing.T) {
	env := setupTestEnv(t, true)
	ctx := t.Context()

	if err := demoTransactionalOutbox(ctx, env.pool, env.schema, env.store); err != nil {
		t.Fatalf("demoTransactionalOutbox: %v", err)
	}
	var orderCount int
	if err := env.pool.QueryRow(ctx, fmt.Sprintf("SELECT COUNT(*) FROM %s.orders", env.schema)).Scan(&orderCount); err != nil {
		t.Fatalf("query orders count: %v", err)
	}
	if orderCount != 1 {
		t.Fatalf("orders row count = %d, want 1", orderCount)
	}
	rows, err := env.store.Driver.Fetch(ctx, event.FetchQuery{Type: orderCreated.Name, Limit: 10, Now: time.Now()})
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if len(rows) != 1 || rows[0].ID != "order.created:ord-commit" {
		t.Fatalf("fetched outbox rows = %+v, want only order.created:ord-commit", rows)
	}
}

func TestDemoInspectorAndAdmin_ReplayAndDeadLetter_LeavesExpectedStates(t *testing.T) {
	env := setupTestEnv(t, true)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	if err := demoInspectorAndAdmin(ctx, env.pool, env.schema, env.store, env.logger, env.mp, env.obs); err != nil {
		t.Fatalf("demoInspectorAndAdmin: %v", err)
	}

	replayedState, ok, err := env.store.Inspector.ClaimState(ctx, "order.created:ord-failed-1", "billing-worker")
	if err != nil {
		t.Fatalf("ClaimState(replayed): %v", err)
	}
	if !ok || replayedState.Status != event.ClaimRetrying || replayedState.Attempts != 0 {
		t.Fatalf("replayed state = (ok=%v, %+v), want retrying attempts=0", ok, replayedState)
	}

	dlState, ok, err := env.store.Inspector.ClaimState(ctx, "ord-dead-letter-1", "dl-worker")
	if err != nil {
		t.Fatalf("ClaimState(dead-letter): %v", err)
	}
	if !ok || dlState.Status != event.ClaimFailed {
		t.Fatalf("dead-letter state = (ok=%v, %+v), want failed", ok, dlState)
	}
}

func TestDemoLowLevelDriver_LifecyclePrimitives_EndsDoneWithSupersededPredecessor(t *testing.T) {
	env := setupTestEnv(t, true)
	ctx := t.Context()

	if err := demoLowLevelDriver(ctx, env.store.Driver); err != nil {
		t.Fatalf("demoLowLevelDriver: %v", err)
	}
	st, ok, err := env.store.Inspector.ClaimState(ctx, "drv:2", "raw-driver-worker")
	if err != nil {
		t.Fatalf("ClaimState(drv:2): %v", err)
	}
	if !ok || st.Status != event.ClaimDone || st.Attempts != 1 {
		t.Fatalf("drv:2 state = (ok=%v, %+v), want done attempts=1", ok, st)
	}
	counts, err := env.store.Inspector.CountStates(ctx, driverLowLevel.Name, "raw-driver-worker")
	if err != nil {
		t.Fatalf("CountStates: %v", err)
	}
	if counts.Superseded != 1 || counts.Done != 1 {
		t.Fatalf("CountStates = %+v, want Superseded=1 Done=1", counts)
	}
}

func TestDemoObservabilitySummary_AfterBatchClaim_CollectsOTelMetrics(t *testing.T) {
	env := setupTestEnv(t, true)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	if err := demoBatchClaim(ctx, env.store, env.logger, env.mp, env.obs); err != nil {
		t.Fatalf("demoBatchClaim: %v", err)
	}
	if err := demoObservabilitySummary(ctx, env.reader, env.obs); err != nil {
		t.Fatalf("demoObservabilitySummary: %v", err)
	}

	var rm metricdata.ResourceMetrics
	if err := env.reader.Collect(ctx, &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(rm.ScopeMetrics) == 0 {
		t.Fatal("expected non-empty OTel ScopeMetrics")
	}
}
