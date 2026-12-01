package event_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jninng/go_event"
)

// deadLetterStubDriver 面向 Runner dead-letter 钩子测试的最小可控 Driver：
// 通过函数字段精确注入 ClaimResult / FailResult，验证 Runner 在显式 Fail 终态、
// 迟到 Fail（CAS 未命中）与过期接管终态三种场景下的精确触发语义。
type deadLetterStubDriver struct {
	claimFn func(ctx context.Context, q event.ClaimQuery) (event.ClaimResult, error)
	failFn  func(ctx context.Context, f event.FailRequest) (event.FailResult, error)
}

func (d *deadLetterStubDriver) Append(context.Context, event.RawEnvelope) (event.AppendResult, error) {
	return event.AppendResult{}, nil
}
func (d *deadLetterStubDriver) Fetch(context.Context, event.FetchQuery) ([]event.RawEnvelope, error) {
	return nil, nil
}
func (d *deadLetterStubDriver) HeadPosition(context.Context, string) (string, error) {
	return "", nil
}
func (d *deadLetterStubDriver) Claim(ctx context.Context, q event.ClaimQuery) (event.ClaimResult, error) {
	if d.claimFn != nil {
		return d.claimFn(ctx, q)
	}
	return event.ClaimResult{}, nil
}
func (d *deadLetterStubDriver) Heartbeat(context.Context, event.HeartbeatRequest) error { return nil }
func (d *deadLetterStubDriver) Complete(context.Context, event.CompleteRequest) error   { return nil }
func (d *deadLetterStubDriver) Fail(ctx context.Context, f event.FailRequest) (event.FailResult, error) {
	if d.failFn != nil {
		return d.failFn(ctx, f)
	}
	return event.FailResult{}, nil
}

// 显式 Fail 达到终态（FailResult.TerminalFailed == true）时触发 dead-letter 钩子，
// 中间重试与迟到 Fail（TerminalFailed == false）不触发。
func TestDeadLetterHandler_ExplicitFail_TriggersOnlyOnTerminal(t *testing.T) {
	type payload struct {
		Msg string `json:"msg"`
	}
	ev := event.Declare[payload]("unit.dl.explicit")
	rawPayload, _ := event.NewJSONCodec().Encode(payload{Msg: "boom"})

	var calls atomic.Int32
	drv := &deadLetterStubDriver{
		claimFn: func(_ context.Context, q event.ClaimQuery) (event.ClaimResult, error) {
			n := calls.Add(1)
			switch n {
			case 1:
				// 第 1 次：未达终态（TerminalFailed=false）
				return event.ClaimResult{Leases: []event.Lease{{
					Envelope:     event.RawEnvelope{ID: "e-retry", Type: q.Type, Payload: rawPayload},
					ConsumerType: q.ConsumerType, LeaseToken: "tok-1", Attempts: 1,
				}}}, nil
			case 2:
				// 第 2 次：虽为 LastAttempt，但模拟迟到 CAS 未命中（TerminalFailed=false）
				return event.ClaimResult{Leases: []event.Lease{{
					Envelope:     event.RawEnvelope{ID: "e-stale", Type: q.Type, Payload: rawPayload},
					ConsumerType: q.ConsumerType, LeaseToken: "tok-stale", Attempts: 2,
				}}}, nil
			case 3:
				// 第 3 次：真实进入 failed 终态（TerminalFailed=true）
				return event.ClaimResult{Leases: []event.Lease{{
					Envelope:     event.RawEnvelope{ID: "e-term", Type: q.Type, Payload: rawPayload},
					ConsumerType: q.ConsumerType, LeaseToken: "tok-term", Attempts: 2,
				}}}, nil
			default:
				return event.ClaimResult{}, nil
			}
		},
		failFn: func(_ context.Context, f event.FailRequest) (event.FailResult, error) {
			return event.FailResult{TerminalFailed: f.EventID == "e-term"}, nil
		},
	}

	gotCh := make(chan event.DeadLetterEvent, 4)
	r := event.NewRunner(drv,
		event.WithIdentity("worker"),
		event.WithPollInterval(5*time.Millisecond),
		event.WithDeadLetterHandler(func(_ context.Context, e event.DeadLetterEvent) error {
			gotCh <- e
			return nil
		}),
	)
	if err := ev.SubscribeClaim(r, func(context.Context, event.Envelope[payload]) error {
		return errors.New("handler boom")
	}, event.WithRetryLimit(2)); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatalf("start: %v", err)
	}

	select {
	case got := <-gotCh:
		if got.Envelope.ID != "e-term" {
			t.Fatalf("want event e-term, got %q", got.Envelope.ID)
		}
		if got.ConsumerType != "worker" {
			t.Fatalf("want consumer worker, got %q", got.ConsumerType)
		}
		if got.Reason != event.DeadLetterReasonHandlerFailed {
			t.Fatalf("want reason %q, got %q", event.DeadLetterReasonHandlerFailed, got.Reason)
		}
		if got.Envelope.Attempts != 0 || got.Envelope.LastAttempt {
			t.Fatalf("want zero runtime fields on DeadLetterEvent.Envelope, got Attempts=%d LastAttempt=%v",
				got.Envelope.Attempts, got.Envelope.LastAttempt)
		}
		if got.Attempts != 2 {
			t.Fatalf("want attempts 2, got %d", got.Attempts)
		}
		if got.LastError != "handler boom" {
			t.Fatalf("want last_error 'handler boom', got %q", got.LastError)
		}
		if got.FailedAt.IsZero() {
			t.Fatalf("want non-zero FailedAt")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for dead-letter event")
	}

	if err := r.Stop(t.Context()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if len(gotCh) != 0 {
		t.Fatalf("unexpected extra dead-letter events: %d", len(gotCh))
	}
}

// 租约过期接管在 Claim 内直接置 failed 终态时，Runner 将 ClaimResult.TerminalFailedEvents
// 派发给 dead-letter 钩子；钩子返回错误或 panic 不崩溃、且 Stop 等待在途钩子完成。
func TestDeadLetterHandler_LeaseExpiredAndFaultIsolation_StopsGracefully(t *testing.T) {
	ev := event.Declare[event.NoPayload]("unit.dl.expired")
	failedAt := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	var claimed atomic.Bool
	drv := &deadLetterStubDriver{
		claimFn: func(_ context.Context, q event.ClaimQuery) (event.ClaimResult, error) {
			if !claimed.CompareAndSwap(false, true) {
				return event.ClaimResult{}, nil
			}
			return event.ClaimResult{
				Takeovers:      2,
				TerminalFailed: 2,
				TerminalFailedEvents: []event.DeadLetterEvent{
					{
						Envelope:     event.RawEnvelope{ID: "e-exp-1", Type: q.Type},
						ConsumerType: q.ConsumerType,
						Reason:       event.DeadLetterReasonLeaseExpired,
						Attempts:     3,
						FailedAt:     failedAt,
					},
					{
						Envelope:     event.RawEnvelope{ID: "e-exp-2", Type: q.Type},
						ConsumerType: q.ConsumerType,
						Reason:       event.DeadLetterReasonLeaseExpired,
						Attempts:     3,
						FailedAt:     failedAt,
					},
				},
			}, nil
		},
	}

	var mu sync.Mutex
	seen := make(map[string]event.DeadLetterReason)
	started := make(chan struct{}, 2)
	release := make(chan struct{})

	r := event.NewRunner(drv,
		event.WithIdentity("worker"),
		event.WithPollInterval(5*time.Millisecond),
		event.WithDeadLetterHandler(func(_ context.Context, e event.DeadLetterEvent) error {
			mu.Lock()
			seen[e.Envelope.ID] = e.Reason
			mu.Unlock()
			started <- struct{}{}
			if e.Envelope.ID == "e-exp-1" {
				panic("dl handler panic")
			}
			<-release
			return errors.New("dl downstream error")
		}),
	)
	if err := ev.SubscribeClaim(r, func(context.Context, event.Envelope[event.NoPayload]) error {
		return nil
	}, event.WithRetryLimit(3)); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatalf("start: %v", err)
	}

	for range 2 {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for dead-letter handlers to start")
		}
	}

	// Stop 必须等待仍在执行的 e-exp-2 钩子完成后返回。
	stopDone := make(chan error, 1)
	go func() { stopDone <- r.Stop(t.Context()) }()
	select {
	case err := <-stopDone:
		t.Fatalf("Stop returned before in-flight dead-letter handler finished: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("Stop failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Stop timed out after releasing dead-letter handler")
	}

	mu.Lock()
	defer mu.Unlock()
	if seen["e-exp-1"] != event.DeadLetterReasonLeaseExpired || seen["e-exp-2"] != event.DeadLetterReasonLeaseExpired {
		t.Fatalf("unexpected dead-letter records: %+v", seen)
	}
}
