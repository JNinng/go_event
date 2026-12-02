package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/jninng/go_event"
	"github.com/jninng/go_event/pgxc"
)

// demoInspectorAndAdmin 演示：
//   - Inspector：ClaimState / CountStates / FailedEvents（FailedQuery 偏移分页）
//   - ClaimStatus 枚举（ClaimRetrying / ClaimProcessing / ClaimDone / ClaimFailed）
//   - Admin：ReplayFailed（failed -> ok, 非 failed -> ok=false）
//   - AdminReplay* 结果枚举（OK / NoEffect / Canceled / LockTimeout / Error）
//   - WithAdminLockWait 与 ErrAdminLockTimeout（并发持命名空间锁实测超时）
func demoInspectorAndAdmin(
	ctx context.Context,
	pool *pgxpool.Pool,
	schema string,
	store *pgxc.Store,
	logger *slog.Logger,
	mp metric.MeterProvider,
	obs event.Observer,
) error {
	section("8. 查询面 Inspector 与管理写面 Admin（含锁超时实测）")

	now := time.Now()
	const consumer = "billing-worker"
	const failEventID = "order.created:ord-failed-1"

	// 制造一条进入 failed 终态的认领行（携带含控制字符的错误摘要，验证清洗落库）
	if _, err := store.Driver.Append(ctx, event.RawEnvelope{
		ID:         failEventID,
		Type:       orderCreated.Name,
		Payload:    []byte(`{"order_id":"ord-failed-1","amount":500}`),
		OccurredAt: now,
	}); err != nil {
		return err
	}
	claimed, err := store.Driver.Claim(ctx, event.ClaimQuery{
		Type:         orderCreated.Name,
		ConsumerType: consumer,
		Lease:        5 * time.Second,
		Limit:        10,
		RetryLimit:   1,
		Now:          now,
	})
	if err != nil {
		return err
	}
	var targetLease event.Lease
	for _, l := range claimed.Leases {
		if l.Envelope.ID == failEventID {
			targetLease = l
		} else {
			// 把前一小节的 ord-commit 标记完成，便于演示多档计数
			if err := store.Driver.Complete(ctx, event.CompleteRequest{
				EventID:      l.Envelope.ID,
				ConsumerType: consumer,
				LeaseToken:   l.LeaseToken,
				Now:          now,
			}); err != nil {
				return err
			}
		}
	}

	// 达到 RetryLimit=1 立即置 failed 终态，错误摘要经过 SanitizeErrorSummary 清洗
	rawErrMsg := "payment gateway 502\n\ttrace:\x00upstream down"
	failRes, err := store.Driver.Fail(ctx, event.FailRequest{
		EventID:      targetLease.Envelope.ID,
		ConsumerType: consumer,
		LeaseToken:   targetLease.LeaseToken,
		Error:        rawErrMsg,
		RetryLimit:   1,
		Backoff:      event.ExponentialBackoff(time.Second, time.Minute),
		Now:          now,
	})
	if err != nil {
		return err
	}
	fmt.Printf("[Driver.Fail] terminal_failed=%v\n", failRes.TerminalFailed)

	// 7.1 Inspector.ClaimState
	cs, ok, err := store.Inspector.ClaimState(ctx, failEventID, consumer)
	if err != nil {
		return err
	}
	fmt.Printf("[Inspector.ClaimState] exists=%v status=%s(isFailed=%v) attempts=%d\n",
		ok, cs.Status, cs.Status == event.ClaimFailed, cs.Attempts)

	// 7.2 Inspector.CountStates
	counts, err := store.Inspector.CountStates(ctx, orderCreated.Name, consumer)
	if err != nil {
		return err
	}
	fmt.Printf("[Inspector.CountStates] %+v\n", counts)

	// 7.3 Inspector.FailedEvents（偏移分页）
	failedList, err := store.Inspector.FailedEvents(ctx, event.FailedQuery{
		Type:         orderCreated.Name,
		ConsumerType: consumer,
		Offset:       0,
		Limit:        10,
	})
	if err != nil {
		return err
	}
	for _, fe := range failedList {
		fmt.Printf("[Inspector.FailedEvents] id=%s type=%s consumer=%s last_error=%q failed_at=%s\n",
			fe.EventID, fe.Type, fe.ConsumerType, fe.LastError, fe.FailedAt.Format(time.RFC3339))
	}

	// 7.4 演示 Admin 写互斥锁超时（WithAdminLockWait + ErrAdminLockTimeout）
	lockTx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	if _, err := lockTx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtext($1))", "go_event:"+schema); err != nil {
		_ = lockTx.Rollback(ctx)
		return err
	}
	shortWaitAdmin := pgxc.NewAdmin(pool,
		pgxc.WithSchema(schema),
		pgxc.WithMigrateMode(event.MigrateNone),
		pgxc.WithAdminLockWait(50*time.Millisecond),
		pgxc.WithLogger(logger),
		pgxc.WithMeterProvider(mp),
		pgxc.WithScopeName("pgxc"),
		pgxc.WithObserver(obs),
	)
	_, lockErr := shortWaitAdmin.ReplayFailed(ctx, failEventID, consumer, time.Now())
	_ = lockTx.Rollback(ctx)
	fmt.Printf("[Admin 锁超时] 并发持锁期间 ReplayFailed -> ErrAdminLockTimeout=%v (%v)\n",
		errors.Is(lockErr, event.ErrAdminLockTimeout), lockErr)

	// 7.5 释放锁后重放 failed 事件 -> ok=true
	replayed, err := store.Admin.ReplayFailed(ctx, failEventID, consumer, time.Now())
	if err != nil {
		return err
	}
	csAfterReplay, _, err := store.Inspector.ClaimState(ctx, failEventID, consumer)
	if err != nil {
		return err
	}
	fmt.Printf("[Admin.ReplayFailed] 首次重放 ok=%v -> 新状态=%s(isRetrying=%v) attempts=%d\n",
		replayed, csAfterReplay.Status, csAfterReplay.Status == event.ClaimRetrying, csAfterReplay.Attempts)

	// 7.6 对非 failed 状态（retrying / done / 不存在）再次重放 -> ok=false（no_effect）
	replayedAgain, err := store.Admin.ReplayFailed(ctx, failEventID, consumer, time.Now())
	if err != nil {
		return err
	}
	fmt.Printf("[Admin.ReplayFailed] 重复重放(retrying) ok=%v（预期 false，结果枚举: %s / %s / %s / %s / %s）\n",
		replayedAgain,
		event.AdminReplayOK, event.AdminReplayNoEffect,
		event.AdminReplayCanceled, event.AdminReplayLockTimeout, event.AdminReplayError)

	// 7.7 Dead-Letter 处置钩子（WithDeadLetterHandler）：
	// 发布一条必然失败的事件（RetryLimit=1），进入 failed 终态时自动触发处置回调
	dlCh := make(chan event.DeadLetterEvent, 1)
	dlEvent := event.Declare[OrderCreated]("demo.dead_letter.order")
	dlRunner := event.NewRunner(store.Driver,
		event.WithIdentity("dl-worker"),
		event.WithPollInterval(50*time.Millisecond),
		event.WithLogger(logger),
		event.WithDeadLetterHandler(func(_ context.Context, e event.DeadLetterEvent) error {
			dlCh <- e
			return nil
		}),
	)
	if err := dlEvent.SubscribeClaim(dlRunner, func(_ context.Context, _ event.Envelope[OrderCreated]) error {
		return errors.New("downstream rejected permanently")
	}, event.WithRetryLimit(1)); err != nil {
		return err
	}
	if err := dlRunner.Start(ctx); err != nil {
		return err
	}
	pub := event.NewPublisher(store.Driver)
	if err := dlEvent.Publish(ctx, pub, OrderCreated{OrderID: "ORD-DL-1", Amount: 99},
		event.WithEventID("ord-dead-letter-1")); err != nil {
		_ = dlRunner.Stop(ctx)
		return err
	}
	select {
	case dl := <-dlCh:
		fmt.Printf("[DeadLetterHandler] id=%s consumer=%s reason=%s attempts=%d last_error=%q failed_at=%s\n",
			dl.Envelope.ID, dl.ConsumerType, dl.Reason, dl.Attempts, dl.LastError, dl.FailedAt.Format(time.RFC3339))
	case <-time.After(3 * time.Second):
		_ = dlRunner.Stop(ctx)
		return errors.New("timed out waiting for DeadLetterHandler")
	}
	if err := dlRunner.Stop(ctx); err != nil {
		return err
	}

	return nil
}

// demoLowLevelDriver 演示直接操作底层 event.Driver 原语与错误摘要清洗工具：
//   - Append（含 AppendResult.Superseded）
//   - HeadPosition / Fetch（FetchQuery）
//   - Claim（ClaimQuery / ClaimResult{Leases, Takeovers, TerminalFailed}）
//   - Heartbeat（HeartbeatRequest）
//   - 租约过期接管（Takeovers 计数）+ Complete（CompleteRequest）
//   - SanitizeErrorSummary / MaxErrorSummaryBytes
func demoLowLevelDriver(ctx context.Context, drv event.Driver) error {
	section("9. 底层 Driver 原子原语与错误摘要清洗")

	t0 := time.Now()
	const consumer = "raw-driver-worker"

	// 8.1 SanitizeErrorSummary & MaxErrorSummaryBytes
	dirty := "err:\x00\x07line1\nline2\t" + strings.Repeat("x", 32)
	clean := event.SanitizeErrorSummary(dirty)
	fmt.Printf("[SanitizeErrorSummary] MaxErrorSummaryBytes=%d, 清洗前长度=%d -> 清洗后=%q\n",
		event.MaxErrorSummaryBytes, len(dirty), clean)

	// 8.2 Append 两条同 coalesce_key 事件，观察 AppendResult.Superseded=1
	res1, err := drv.Append(ctx, event.RawEnvelope{
		ID:          "drv:1",
		Type:        driverLowLevel.Name,
		Payload:     []byte(`{"doc_id":"d-old","title":"old"}`),
		CoalesceKey: "k-1",
		OccurredAt:  t0,
	})
	if err != nil {
		return err
	}
	res2, err := drv.Append(ctx, event.RawEnvelope{
		ID:          "drv:2",
		Type:        driverLowLevel.Name,
		Payload:     []byte(`{"doc_id":"d-new","title":"new"}`),
		CoalesceKey: "k-1",
		OccurredAt:  t0,
	})
	if err != nil {
		return err
	}
	fmt.Printf("[Driver.Append] 第1次 Superseded=%d, 第2次 Superseded=%d\n", res1.Superseded, res2.Superseded)

	// 8.3 HeadPosition & Fetch
	headPos, err := drv.HeadPosition(ctx, driverLowLevel.Name)
	if err != nil {
		return err
	}
	fetched, err := drv.Fetch(ctx, event.FetchQuery{
		Type:  driverLowLevel.Name,
		After: "",
		Limit: 10,
		Now:   t0,
	})
	if err != nil {
		return err
	}
	fmt.Printf("[Driver.HeadPosition/Fetch] head=%s, 可见条数=%d(id=%s, pos=%s)\n",
		headPos, len(fetched), fetched[0].ID, fetched[0].Position)

	// 8.4 Claim -> Heartbeat 续租
	claim1, err := drv.Claim(ctx, event.ClaimQuery{
		Type:         driverLowLevel.Name,
		ConsumerType: consumer,
		Lease:        1 * time.Second,
		Limit:        5,
		RetryLimit:   3,
		Now:          t0,
	})
	if err != nil {
		return err
	}
	lease1 := claim1.Leases[0]
	fmt.Printf("[Driver.Claim 首认] leases=%d takeovers=%d terminalFailed=%d attempts=%d\n",
		len(claim1.Leases), claim1.Takeovers, claim1.TerminalFailed, lease1.Attempts)

	// Heartbeat 续租 1s（Now=t0+500ms，租约延至 t0+1.5s）
	if err := drv.Heartbeat(ctx, event.HeartbeatRequest{
		EventID:      lease1.Envelope.ID,
		ConsumerType: consumer,
		LeaseToken:   lease1.LeaseToken,
		Extend:       1 * time.Second,
		Now:          t0.Add(500 * time.Millisecond),
	}); err != nil {
		return err
	}
	if insp, ok := drv.(event.Inspector); ok {
		st, _, err := insp.ClaimState(ctx, lease1.Envelope.ID, consumer)
		if err != nil {
			return err
		}
		fmt.Printf("[Driver.Heartbeat] 续租成功，当前状态=%s(isProcessing=%v)\n",
			st.Status, st.Status == event.ClaimProcessing)
	}

	// 8.5 推进逻辑时钟模拟租约过期 -> 另一实例接管（Takeovers=1, Attempts=2）
	tExpired := t0.Add(5 * time.Second)
	claim2, err := drv.Claim(ctx, event.ClaimQuery{
		Type:         driverLowLevel.Name,
		ConsumerType: consumer,
		Lease:        5 * time.Second,
		Limit:        5,
		RetryLimit:   3,
		Now:          tExpired,
	})
	if err != nil {
		return err
	}
	lease2 := claim2.Leases[0]
	fmt.Printf("[Driver.Claim 过期接管] leases=%d takeovers=%d terminalFailed=%d attempts=%d\n",
		len(claim2.Leases), claim2.Takeovers, claim2.TerminalFailed, lease2.Attempts)

	// 8.6 旧属主迟到 Complete（CAS 不命中静默返回 nil，不覆盖新属主）
	if err := drv.Complete(ctx, event.CompleteRequest{
		EventID:      lease1.Envelope.ID,
		ConsumerType: consumer,
		LeaseToken:   lease1.LeaseToken,
		Now:          tExpired,
	}); err != nil {
		return err
	}

	// 新属主 Complete -> done
	if err := drv.Complete(ctx, event.CompleteRequest{
		EventID:      lease2.Envelope.ID,
		ConsumerType: consumer,
		LeaseToken:   lease2.LeaseToken,
		Now:          tExpired,
	}); err != nil {
		return err
	}

	if insp, ok := drv.(event.Inspector); ok {
		st, _, err := insp.ClaimState(ctx, lease2.Envelope.ID, consumer)
		if err != nil {
			return err
		}
		fmt.Printf("[Driver.Complete] 迟到旧凭证被 CAS 忽略，新凭证完成 -> status=%s(isDone=%v) attempts=%d\n",
			st.Status, st.Status == event.ClaimDone, st.Attempts)
	}

	return nil
}

// demoObservabilitySummary 收集并打印本次运行的全部 OpenTelemetry 指标与 ObserverV4 统计。
func demoObservabilitySummary(ctx context.Context, reader *sdkmetric.ManualReader, obs *demoObserver) error {
	section("10. 可观测汇总（OpenTelemetry 指标 + ObserverV4）")

	fmt.Printf("[ObserverV4] %s（claim_rounds 仅计成功轮；go_event.claim 指标另含停机 canceled 轮）\n", obs.summary())

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		return fmt.Errorf("collect otel metrics: %w", err)
	}

	var lines []string
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Sum[int64]:
				var total int64
				for _, dp := range data.DataPoints {
					total += dp.Value
				}
				lines = append(lines, fmt.Sprintf("  [%s] %-32s sum=%d (points=%d)", sm.Scope.Name, m.Name, total, len(data.DataPoints)))
			case metricdata.Histogram[float64]:
				var count uint64
				for _, dp := range data.DataPoints {
					count += dp.Count
				}
				lines = append(lines, fmt.Sprintf("  [%s] %-32s count=%d (points=%d)", sm.Scope.Name, m.Name, count, len(data.DataPoints)))
			}
		}
	}
	sort.Strings(lines)
	fmt.Printf("[OTel Metrics] 共采集 %d 个指标:\n", len(lines))
	for _, line := range lines {
		fmt.Println(line)
	}
	return nil
}
