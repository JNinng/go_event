package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric"

	"github.com/jninng/go_event"
	"github.com/jninng/go_event/pgxc"
)

// demoDelayedAndCoalescing 演示：
//   - 延迟投递：WithDeliverAt（到期前不可见，到期后自动认领）
//   - 合并投递：WithCoalesceKey（同 Type+Key 短窗多次发布，原子取代待消费前驱，只消费最新一条）
//   - 去抖配方：WithCoalesceKey + WithDeliverAt 组合使用
func demoDelayedAndCoalescing(
	ctx context.Context,
	store *pgxc.Store,
	logger *slog.Logger,
	mp metric.MeterProvider,
	obs event.Observer,
) error {
	section("4. 延迟投递（WithDeliverAt）与合并投递（WithCoalesceKey）")

	pub := event.NewPublisher(store.Driver,
		event.WithMeterProvider(mp),
		event.WithScopeName("go_event"),
		event.WithObserver(obs),
	)

	// 4.1 去抖/合并组合：连续发布 3 次同 coalesce_key 的重建请求，且携带短暂延迟；
	// 前 2 次会被原子标记为 superseded，只有第 3 次（version=3）会被消费。
	deliverAt := time.Now().Add(350 * time.Millisecond)
	for v := 1; v <= 3; v++ {
		if err := indexRebuild.Publish(ctx, pub, IndexRebuild{RepoID: "repo-42", Version: v},
			event.WithEventID(fmt.Sprintf("index.rebuild:repo-42:v%d", v)),
			event.WithCoalesceKey("repo-42"),
			event.WithDeliverAt(deliverAt),
		); err != nil {
			return err
		}
	}
	publishedAt := time.Now()

	// 查询状态分档：2 条已被 superseded，1 条 pending
	countsBefore, err := store.Inspector.CountStates(ctx, indexRebuild.Name, "rebuilder")
	if err != nil {
		return err
	}
	fmt.Printf("[合并+延迟入队后] CountStates=%+v（期望 Superseded=2, Pending=1）\n", countsBefore)

	// 启动认领 Runner，观察确实在 deliverAt 之后且仅消费到 Version=3
	runner := event.NewRunner(store.Driver,
		event.WithIdentity("rebuilder"),
		event.WithPollInterval(50*time.Millisecond),
		event.WithLogger(logger),
		event.WithMeterProvider(mp),
		event.WithScopeName("go_event"),
		event.WithObserver(obs),
	)
	received := make(chan event.Envelope[IndexRebuild], 4)
	if err := indexRebuild.SubscribeClaim(runner, func(ctx context.Context, e event.Envelope[IndexRebuild]) error {
		received <- e
		return nil
	}, event.WithConcurrency(1)); err != nil {
		return err
	}
	if err := runner.Start(ctx); err != nil {
		return err
	}

	var got event.Envelope[IndexRebuild]
	select {
	case got = <-received:
	case <-ctx.Done():
		_ = runner.Stop(context.WithoutCancel(ctx))
		return ctx.Err()
	}
	waited := time.Since(publishedAt)
	fmt.Printf("[合并+延迟消费] 仅收到最新事件 id=%s version=%d coalesceKey=%q deliverAt=%s 实际等待=%s\n",
		got.ID, got.Payload.Version, got.CoalesceKey,
		got.DeliverAt.Format("15:04:05.000"), waited.Round(time.Millisecond))

	if err := runner.Stop(ctx); err != nil {
		return err
	}
	return nil
}

// demoPartitionFairness 演示：
//   - WithPartitionKey 分区公平认领：热键（tenant-heavy）先灌入大量任务，
//     受害键（tenant-light）在后入队；有限批次认领按（分区内位次, position）交错，
//     受害键队首立即进入首批（rank-1），不会被热键挤占。
func demoPartitionFairness(
	ctx context.Context,
	store *pgxc.Store,
	logger *slog.Logger,
	mp metric.MeterProvider,
	obs event.Observer,
) error {
	section("5. 分区公平认领（WithPartitionKey）")

	pub := event.NewPublisher(store.Driver,
		event.WithMeterProvider(mp),
		event.WithScopeName("go_event"),
		event.WithObserver(obs),
	)

	// 先为热键 tenant-heavy 灌入 4 条积压任务
	for i := 1; i <= 4; i++ {
		if err := partitionJob.Publish(ctx, pub, VectorizeTask{DocID: fmt.Sprintf("heavy-%d", i), Tenant: "tenant-heavy", Seq: i},
			event.WithPartitionKey("tenant-heavy"),
		); err != nil {
			return err
		}
	}
	// 再为两个轻键各发布 1 条任务（按 FIFO 本应排在最后）
	for _, tenant := range []string{"tenant-alpha", "tenant-beta"} {
		if err := partitionJob.Publish(ctx, pub, VectorizeTask{DocID: tenant + "-1", Tenant: tenant, Seq: 1},
			event.WithPartitionKey(tenant),
		); err != nil {
			return err
		}
	}

	// 单次 Claim Limit=3：应各取一个分区的 rank-1 队首（tenant-heavy / tenant-alpha / tenant-beta）
	res, err := store.Driver.Claim(ctx, event.ClaimQuery{
		Type:         partitionJob.Name,
		ConsumerType: "partition-worker",
		Lease:        10 * time.Second,
		Limit:        3,
		RetryLimit:   3,
		Now:          time.Now(),
	})
	if err != nil {
		return err
	}

	firstBatch := make([]string, 0, len(res.Leases))
	for _, l := range res.Leases {
		firstBatch = append(firstBatch, fmt.Sprintf("%s(key=%s)", l.Envelope.ID, l.Envelope.PartitionKey))
		if err := store.Driver.Complete(ctx, event.CompleteRequest{
			EventID:      l.Envelope.ID,
			ConsumerType: l.ConsumerType,
			LeaseToken:   l.LeaseToken,
			Now:          time.Now(),
		}); err != nil {
			return err
		}
	}
	fmt.Printf("[分区公平首批 Limit=3] 拿到 3 个不同分区的队首（批次内顺序不承诺）: %v\n", firstBatch)

	// 用 Runner 消费完剩余 3 条 tenant-heavy 任务（单区独占积压仍满额消费）
	var mu sync.Mutex
	var rest []string
	allDone := make(chan struct{})
	runner := event.NewRunner(store.Driver,
		event.WithIdentity("partition-worker"),
		event.WithPollInterval(50*time.Millisecond),
		event.WithLogger(logger),
		event.WithMeterProvider(mp),
		event.WithScopeName("go_event"),
		event.WithObserver(obs),
	)
	if err := partitionJob.SubscribeClaim(runner, func(ctx context.Context, e event.Envelope[VectorizeTask]) error {
		mu.Lock()
		rest = append(rest, fmt.Sprintf("%s(key=%s)", e.Payload.DocID, e.PartitionKey))
		done := len(rest) == 3
		mu.Unlock()
		if done {
			close(allDone)
		}
		return nil
	}, event.WithConcurrency(2)); err != nil {
		return err
	}
	if err := runner.Start(ctx); err != nil {
		return err
	}
	select {
	case <-allDone:
	case <-ctx.Done():
		_ = runner.Stop(context.WithoutCancel(ctx))
		return ctx.Err()
	}
	if err := runner.Stop(ctx); err != nil {
		return err
	}
	fmt.Printf("[分区公平剩余排空] 单区独占继续满额消费（并发完成顺序非确定）: %v\n", rest)
	return nil
}

// demoBatchClaim 演示：
//   - 底层 Driver.Claim(Limit > 1) 单事务一次抢多条、多轮分批耗尽，以及 Limit <= 0 零发放边界
//   - Runner 认领每轮以 min(WithFetchLimit, 空闲并发槽位) 发起批量认领（不预取超出并发槽位的租约）
func demoBatchClaim(
	ctx context.Context,
	store *pgxc.Store,
	logger *slog.Logger,
	mp metric.MeterProvider,
	obs event.Observer,
) error {
	section("6. 批量认领（Driver.Claim Limit 分批 + Runner 并发槽位批认领）")

	now := time.Now()
	const driverConsumer = "batch-driver-worker"
	for i := 1; i <= 5; i++ {
		if _, err := store.Driver.Append(ctx, event.RawEnvelope{
			ID:         fmt.Sprintf("job.batch:drv-%d", i),
			Type:       batchJob.Name,
			Payload:    []byte(fmt.Sprintf(`{"doc_id":"drv-%d","seq":%d}`, i, i)),
			OccurredAt: now,
		}); err != nil {
			return err
		}
	}

	// 6.1 Limit <= 0 边界：不发放租约、不消费事件
	zeroRes, err := store.Driver.Claim(ctx, event.ClaimQuery{
		Type: batchJob.Name, ConsumerType: driverConsumer,
		Lease: 10 * time.Second, Limit: 0, RetryLimit: 3, Now: now,
	})
	if err != nil {
		return err
	}
	if len(zeroRes.Leases) != 0 {
		return fmt.Errorf("limit 0 granted %d leases, want 0", len(zeroRes.Leases))
	}

	// 6.2 Limit=3 多轮分批耗尽 5 条（首轮 3 条 + 次轮 2 条 + 末轮 0 条）
	var batchSizes []int
	seen := make(map[string]struct{}, 5)
	for range 3 {
		res, err := store.Driver.Claim(ctx, event.ClaimQuery{
			Type: batchJob.Name, ConsumerType: driverConsumer,
			Lease: 10 * time.Second, Limit: 3, RetryLimit: 3, Now: now,
		})
		if err != nil {
			return err
		}
		batchSizes = append(batchSizes, len(res.Leases))
		for _, l := range res.Leases {
			seen[l.Envelope.ID] = struct{}{}
			if err := store.Driver.Complete(ctx, event.CompleteRequest{
				EventID: l.Envelope.ID, ConsumerType: l.ConsumerType,
				LeaseToken: l.LeaseToken, Now: now,
			}); err != nil {
				return err
			}
		}
	}
	if len(seen) != 5 || batchSizes[0] != 3 || batchSizes[1] != 2 || batchSizes[2] != 0 {
		return fmt.Errorf("unexpected driver batch drain: sizes=%v unique=%d", batchSizes, len(seen))
	}
	fmt.Printf("[Driver.Claim 批量认领] Limit=3 分批耗尽 5 条: 各轮条数=%v, 互异总数=%d\n", batchSizes, len(seen))

	// 6.3 Runner 并发批量认领：使用独立消费者身份，Concurrency=3、FetchLimit=10，
	//     首轮空闲槽位=3 时一次抢 3 条并行处理，随后槽位释放补领剩余 2 条。
	const runnerConsumer = "batch-runner-worker"
	var mu sync.Mutex
	var processed int
	allDone := make(chan struct{})
	runner := event.NewRunner(store.Driver,
		event.WithIdentity(runnerConsumer),
		event.WithPollInterval(50*time.Millisecond),
		event.WithLogger(logger),
		event.WithMeterProvider(mp),
		event.WithScopeName("go_event"),
		event.WithObserver(obs),
	)
	if err := batchJob.SubscribeClaim(runner, func(ctx context.Context, e event.Envelope[VectorizeTask]) error {
		mu.Lock()
		processed++
		done := processed == 5
		mu.Unlock()
		if done {
			close(allDone)
		}
		return nil
	}, event.WithConcurrency(3), event.WithFetchLimit(10)); err != nil {
		return err
	}
	if err := runner.Start(ctx); err != nil {
		return err
	}
	select {
	case <-allDone:
	case <-ctx.Done():
		_ = runner.Stop(context.WithoutCancel(ctx))
		return ctx.Err()
	}
	if err := runner.Stop(ctx); err != nil {
		return err
	}
	fmt.Printf("[Runner 批量认领] identity=%s Concurrency=3 FetchLimit=10 共完成 %d 条\n", runnerConsumer, processed)
	return nil
}

// demoTransactionalOutbox 演示：
//   - TransactionalAppender.AppendTx(ctx, tx pgx.Tx, e event.RawEnvelope)
//   - 业务表写入与事件入队同事务原子提交 / 回滚
func demoTransactionalOutbox(
	ctx context.Context,
	pool *pgxpool.Pool,
	schema string,
	store *pgxc.Store,
) error {
	section("7. 事务性入队 Outbox（TransactionalAppender.AppendTx）")

	// 创建一张示例业务表 orders
	if _, err := pool.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s.orders (
			id TEXT PRIMARY KEY,
			amount INT NOT NULL
		)`, schema)); err != nil {
		return fmt.Errorf("create business table: %w", err)
	}

	encodeOrder := func(o OrderCreated) []byte {
		b, _ := json.Marshal(o)
		return b
	}

	// 6.1 回滚的业务事务：订单与事件一起撤销，对外零痕迹
	txRollback, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	if _, err := txRollback.Exec(ctx, fmt.Sprintf("INSERT INTO %s.orders (id, amount) VALUES ($1, $2)", schema), "ord-rollback", 99); err != nil {
		_ = txRollback.Rollback(ctx)
		return err
	}
	if err := store.TransactionalAppender.AppendTx(ctx, txRollback, event.RawEnvelope{
		ID:         "order.created:ord-rollback",
		Type:       orderCreated.Name,
		Payload:    encodeOrder(OrderCreated{OrderID: "ord-rollback", Amount: 99}),
		Metadata:   map[string]string{"tx": "rollback"},
		OccurredAt: time.Now(),
	}); err != nil {
		_ = txRollback.Rollback(ctx)
		return err
	}
	if err := txRollback.Rollback(ctx); err != nil {
		return err
	}

	// 6.2 提交的业务事务：订单与事件原子提交，提交后对外可见
	txCommit, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	if _, err := txCommit.Exec(ctx, fmt.Sprintf("INSERT INTO %s.orders (id, amount) VALUES ($1, $2)", schema), "ord-commit", 299); err != nil {
		_ = txCommit.Rollback(ctx)
		return err
	}
	if err := store.TransactionalAppender.AppendTx(ctx, txCommit, event.RawEnvelope{
		ID:         "order.created:ord-commit",
		Type:       orderCreated.Name,
		Payload:    encodeOrder(OrderCreated{OrderID: "ord-commit", Amount: 299}),
		Metadata:   map[string]string{"tx": "commit"},
		OccurredAt: time.Now(),
	}); err != nil {
		_ = txCommit.Rollback(ctx)
		return err
	}
	if err := txCommit.Commit(ctx); err != nil {
		return err
	}

	rows, err := store.Driver.Fetch(ctx, event.FetchQuery{
		Type:  orderCreated.Name,
		Limit: 10,
		Now:   time.Now(),
	})
	if err != nil {
		return err
	}
	ids := make([]string, 0, len(rows))
	for _, r := range rows {
		ids = append(ids, r.ID)
	}
	fmt.Printf("[Outbox 结果] Fetch 仅见已提交事件: %v（回滚事务未产生事件行）\n", ids)
	return nil
}
