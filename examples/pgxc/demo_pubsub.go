package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric"

	"github.com/jninng/go_event"
	"github.com/jninng/go_event/pgxc"
)

// demoPubSubAndRunner 演示：
//   - Publisher 构造与全部选项（WithPublisherCodec / WithIDGenerator / WithLocalWake /
//     WithMeterProvider / WithScopeName / WithObserver）
//   - 发布入口：event.Publish[T]、Event[T].Publish、Publisher.PublishNoPayload
//   - PublishOption：WithEventID（含幂等去重与 ErrEmptyEventID）、WithMetadata
//   - Runner 构造与全部选项（WithIdentity / WithRunnerCodec / WithPollInterval /
//     WithLocalWake / WithLogger / WithMeterProvider / WithScopeName / WithObserver）
//   - 2×2 消费组合：强类型/无参 × 广播/认领，多消费者身份（WithConsumerType）
//   - 认领全部选项：WithConcurrency / WithFetchLimit / WithLease / WithHeartbeat /
//     WithMaxProcessing / WithRetryLimit / WithBackoff（LinearBackoff / ExponentialBackoff）
//   - 就近唤醒（NewLocalWake / NotifyAll）+ pgxc 跨实例 LISTEN/NOTIFY 唤醒（NewWake / Bind / Close）
//   - 运行期动态订阅（Start 后注册广播/认领）与 Runner.Run 阻塞封装
//   - 哨兵错误：ErrNotClaimSubscription / ErrIdentityMissing / ErrRunnerStopped
func demoPubSubAndRunner(
	ctx context.Context,
	pool *pgxpool.Pool,
	schema string,
	store *pgxc.Store,
	logger *slog.Logger,
	mp metric.MeterProvider,
	obs event.Observer,
) error {
	section("2. 发布订阅（2×2 矩阵、多身份、重试退避、本地+跨实例唤醒）")

	// 2.1 就近唤醒 + pgxc 跨实例 LISTEN/NOTIFY 唤醒桥接
	localWake := event.NewLocalWake()
	pgWake := pgxc.NewWake(pool, pgxc.WithSchema(schema), pgxc.WithLogger(logger))
	pgWake.Bind(localWake)
	defer pgWake.Close()

	// 2.2 构造 Publisher（展示全部 PublisherOption）
	var idSeq atomic.Int64
	codec := newTracingCodec()
	pub := event.NewPublisher(store.Driver,
		event.WithPublisherCodec(codec),
		event.WithIDGenerator(func() string {
			return fmt.Sprintf("evt-%04d", idSeq.Add(1))
		}),
		event.WithLocalWake(localWake),
		event.WithMeterProvider(mp),
		event.WithScopeName("go_event"),
		event.WithObserver(obs),
	)

	// 校验 WithEventID("") 返回 ErrEmptyEventID
	if err := docUploaded.Publish(ctx, pub, DocUploaded{DocID: "invalid"}, event.WithEventID("")); err != nil {
		fmt.Printf("[校验] WithEventID(\"\") -> ErrEmptyEventID=%v\n", errors.Is(err, event.ErrEmptyEventID))
	}

	// 2.3 构造 Runner（展示全部 RunnerOption）
	runner := event.NewRunner(store.Driver,
		event.WithIdentity("worker-default"),
		event.WithRunnerCodec(codec),
		event.WithPollInterval(150*time.Millisecond),
		event.WithLocalWake(localWake),
		event.WithLogger(logger),
		event.WithMeterProvider(mp),
		event.WithScopeName("go_event"),
		event.WithObserver(obs),
	)

	// 校验广播订阅传入认领专属选项 -> ErrNotClaimSubscription
	if err := docUploaded.SubscribeBroadcast(runner, func(context.Context, event.Envelope[DocUploaded]) error {
		return nil
	}, event.WithRetryLimit(3)); err != nil {
		fmt.Printf("[校验] 广播订阅传 WithRetryLimit -> ErrNotClaimSubscription=%v\n",
			errors.Is(err, event.ErrNotClaimSubscription))
	}

	// 校验无默认身份的 Runner 注册认领订阅且不设 WithConsumerType -> ErrIdentityMissing
	noIDRunner := event.NewRunner(store.Driver, event.WithLogger(logger))
	if err := vectorizeTask.SubscribeClaim(noIDRunner, func(context.Context, event.Envelope[VectorizeTask]) error {
		return nil
	}); err != nil {
		fmt.Printf("[校验] 无身份认领订阅 -> ErrIdentityMissing=%v\n",
			errors.Is(err, event.ErrIdentityMissing))
	}

	// 2.4 注册 2×2 订阅：
	// (a) 强类型广播
	docBroadcastDone := make(chan event.Envelope[DocUploaded], 4)
	if err := docUploaded.SubscribeBroadcast(runner, func(ctx context.Context, e event.Envelope[DocUploaded]) error {
		docBroadcastDone <- e
		return nil
	}, event.WithConcurrency(2), event.WithFetchLimit(10)); err != nil {
		return err
	}

	// (b) 无参广播（NoPayload）
	cacheFlushDone := make(chan event.Envelope[event.NoPayload], 2)
	if err := cacheFlush.SubscribeBroadcast(runner, func(ctx context.Context, e event.Envelope[event.NoPayload]) error {
		cacheFlushDone <- e
		return nil
	}, event.WithConcurrency(1), event.WithFetchLimit(5)); err != nil {
		return err
	}

	// (c) 强类型认领——身份 1：首次失败退避重试，第二次成功（演示 Attempts / LinearBackoff）
	var vecAttempts atomic.Int32
	vecSucceeded := make(chan event.Envelope[VectorizeTask], 2)
	if err := vectorizeTask.SubscribeClaim(runner, func(ctx context.Context, e event.Envelope[VectorizeTask]) error {
		n := vecAttempts.Add(1)
		fmt.Printf("  [认领:vectorizer] 收到 doc=%s attempts=%d lastAttempt=%v trace=%s\n",
			e.Payload.DocID, e.Attempts, e.LastAttempt, e.Metadata["trace_id"])
		if n == 1 {
			return errors.New("temporary embedding timeout")
		}
		vecSucceeded <- e
		return nil
	},
		event.WithConsumerType("vectorizer"),
		event.WithConcurrency(2),
		event.WithFetchLimit(5),
		event.WithLease(5*time.Second),
		event.WithHeartbeat(1500*time.Millisecond),
		event.WithMaxProcessing(30*time.Second),
		event.WithRetryLimit(3),
		event.WithBackoff(event.LinearBackoff(80*time.Millisecond, time.Second)),
	); err != nil {
		return err
	}

	// (d) 同一事件的多身份独立认领——身份 2（使用 Runner 默认身份 worker-default + ExponentialBackoff）
	auditDone := make(chan event.Envelope[VectorizeTask], 2)
	if err := vectorizeTask.SubscribeClaim(runner, func(ctx context.Context, e event.Envelope[VectorizeTask]) error {
		auditDone <- e
		return nil
	},
		event.WithConcurrency(1),
		event.WithLease(5*time.Second),
		event.WithRetryLimit(2),
		event.WithBackoff(event.ExponentialBackoff(50*time.Millisecond, time.Second)),
	); err != nil {
		return err
	}

	// 启动 Runner（广播基线在此同步锚定）
	if err := runner.Start(ctx); err != nil {
		return fmt.Errorf("runner.Start: %w", err)
	}

	// 2.5 发布事件：演示 event.Publish、ev.Publish、PublishNoPayload、WithEventID 幂等去重、WithMetadata
	// (1) 包级泛型函数 event.Publish + WithEventID + WithMetadata
	if err := event.Publish(ctx, pub, docUploaded, DocUploaded{DocID: "doc-1", Title: "Architecture"},
		event.WithEventID("doc.uploaded:doc-1"),
		event.WithMetadata(map[string]string{"trace_id": "trace-abc-001", "source": "upload-api"}),
	); err != nil {
		return err
	}
	// 同 ID 重复发布：幂等首写为准，不会产生第二条投递
	if err := docUploaded.Publish(ctx, pub, DocUploaded{DocID: "doc-1", Title: "DUPLICATE-IGNORED"},
		event.WithEventID("doc.uploaded:doc-1"),
	); err != nil {
		return err
	}

	// (2) 无参事件糖 PublishNoPayload
	if err := pub.PublishNoPayload(ctx, cacheFlush,
		event.WithMetadata(map[string]string{"reason": "config-reload"}),
	); err != nil {
		return err
	}

	// (3) 认领任务事件
	if err := vectorizeTask.Publish(ctx, pub, VectorizeTask{DocID: "doc-1", Tenant: "acme"},
		event.WithEventID("doc.vectorize:doc-1"),
		event.WithMetadata(map[string]string{"trace_id": "trace-vec-001"}),
	); err != nil {
		return err
	}

	// 演示 LocalWake.NotifyAll 手动触发一次广播唤醒信号
	notified, dropped := localWake.NotifyAll()
	fmt.Printf("[唤醒] LocalWake.NotifyAll -> notified=%d dropped=%d\n", notified, dropped)

	// 等待消费结果
	gotDoc := <-docBroadcastDone
	fmt.Printf("[广播:doc.uploaded] 收到 id=%s title=%q trace_id=%s attempts=%d lastAttempt=%v\n",
		gotDoc.ID, gotDoc.Payload.Title, gotDoc.Metadata["trace_id"], gotDoc.Attempts, gotDoc.LastAttempt)

	gotFlush := <-cacheFlushDone
	fmt.Printf("[广播:cache.flush(NoPayload)] 收到 id=%s reason=%s\n", gotFlush.ID, gotFlush.Metadata["reason"])

	gotVec := <-vecSucceeded
	gotAudit := <-auditDone
	fmt.Printf("[多身份认领完成] vectorizer(attempts=%d) 与 worker-default(attempts=%d) 均独立完成 id=%s\n",
		gotVec.Attempts, gotAudit.Attempts, gotVec.ID)

	// ---- Section 3: 动态订阅、Runner.Run 与停机后 ErrRunnerStopped ----
	section("3. 运行期动态订阅、Runner.Run 与停机约束")

	// 先发布一条在动态广播订阅之前的消息：广播基线锚定后不会收到它
	if err := dynamicNotice.Publish(ctx, pub, DynamicNotice{Message: "before-subscribe"}); err != nil {
		return err
	}

	dynCh := make(chan event.Envelope[DynamicNotice], 2)
	if err := dynamicNotice.SubscribeBroadcast(runner, func(ctx context.Context, e event.Envelope[DynamicNotice]) error {
		dynCh <- e
		return nil
	}); err != nil {
		return fmt.Errorf("dynamic SubscribeBroadcast: %w", err)
	}

	// 动态注册完成后发布新消息：必然可投递
	if err := dynamicNotice.Publish(ctx, pub, DynamicNotice{Message: "after-dynamic-subscribe"}); err != nil {
		return err
	}
	gotDyn := <-dynCh
	fmt.Printf("[动态广播订阅] 基线锚定生效，仅收到注册后消息: %q (id=%s)\n", gotDyn.Payload.Message, gotDyn.ID)

	// 优雅停机 Stop
	stopCtx, stopCancel := context.WithTimeout(ctx, 5*time.Second)
	defer stopCancel()
	if err := runner.Stop(stopCtx); err != nil {
		return fmt.Errorf("runner.Stop: %w", err)
	}

	// Stop 后再注册返回 ErrRunnerStopped
	if err := dynamicNotice.SubscribeBroadcast(runner, func(context.Context, event.Envelope[DynamicNotice]) error {
		return nil
	}); err != nil {
		fmt.Printf("[停机约束] Stop 后再订阅 -> ErrRunnerStopped=%v\n", errors.Is(err, event.ErrRunnerStopped))
	}

	// 演示 Runner.Run(ctx) 阻塞式生命周期封装
	runCtx, runCancel := context.WithCancel(ctx)
	runRunner := event.NewRunner(store.Driver,
		event.WithIdentity("run-demo-worker"),
		event.WithPollInterval(50*time.Millisecond),
		event.WithLogger(logger),
	)
	var wg sync.WaitGroup
	wg.Add(1)
	var runErr error
	go func() {
		defer wg.Done()
		runErr = runRunner.Run(runCtx)
	}()
	time.Sleep(80 * time.Millisecond)
	runCancel()
	wg.Wait()
	fmt.Printf("[Runner.Run] 随 context 取消优雅退出 -> err=%v\n", runErr)

	return nil
}
