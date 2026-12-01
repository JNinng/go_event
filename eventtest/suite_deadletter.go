package eventtest

import (
	"testing"
	"time"

	"github.com/jninng/go_event"
)

// FailResult.TerminalFailed 仅在本次 CAS 命中并翻转至 failed 终态时为 true；
// 未达 RetryLimit 转入 retrying、或迟到 Fail（CAS 未命中）均为 false。
func testFailResultTerminalOnlyOnTransition(t *testing.T, d event.Driver) {
	typ := t.Name()
	appendEvent(t, d, "dl-fail-1", typ, "payload-1", nil)

	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	res, err := d.Claim(t.Context(), event.ClaimQuery{
		Type: typ, ConsumerType: "w", Lease: time.Minute, Limit: 10, RetryLimit: 2, Now: t0,
	})
	if err != nil || len(res.Leases) != 1 {
		t.Fatalf("claim 1: err=%v len=%d", err, len(res.Leases))
	}
	l1 := res.Leases[0]

	// 第 1 次 Fail：未达 RetryLimit=2，转 retrying，TerminalFailed 必须为 false。
	f1, err := d.Fail(t.Context(), event.FailRequest{
		EventID: l1.Envelope.ID, ConsumerType: "w", LeaseToken: l1.LeaseToken,
		Error: "transient", RetryLimit: 2, Backoff: event.LinearBackoff(time.Second, time.Minute), Now: t0,
	})
	if err != nil {
		t.Fatalf("fail 1: %v", err)
	}
	if f1.TerminalFailed {
		t.Fatalf("first fail (retrying) must not report TerminalFailed=true")
	}

	// 退避期满重认领。
	t1 := t0.Add(2 * time.Second)
	res2, err := d.Claim(t.Context(), event.ClaimQuery{
		Type: typ, ConsumerType: "w", Lease: time.Minute, Limit: 10, RetryLimit: 2, Now: t1,
	})
	if err != nil || len(res2.Leases) != 1 {
		t.Fatalf("claim 2: err=%v len=%d", err, len(res2.Leases))
	}
	l2 := res2.Leases[0]

	// 持旧 token 迟到 Fail：CAS 未命中，返回 nil 且 TerminalFailed 必须为 false。
	fStale, err := d.Fail(t.Context(), event.FailRequest{
		EventID: l2.Envelope.ID, ConsumerType: "w", LeaseToken: l1.LeaseToken,
		Error: "stale", RetryLimit: 2, Backoff: event.LinearBackoff(time.Second, time.Minute), Now: t1,
	})
	if err != nil {
		t.Fatalf("stale fail: %v", err)
	}
	if fStale.TerminalFailed {
		t.Fatalf("stale fail (CAS miss) must not report TerminalFailed=true")
	}

	// 持当前 token 第 2 次 Fail：达 RetryLimit=2，翻转至 failed 终态，TerminalFailed 必须为 true。
	f2, err := d.Fail(t.Context(), event.FailRequest{
		EventID: l2.Envelope.ID, ConsumerType: "w", LeaseToken: l2.LeaseToken,
		Error: "terminal boom", RetryLimit: 2, Backoff: event.LinearBackoff(time.Second, time.Minute), Now: t1,
	})
	if err != nil {
		t.Fatalf("fail 2: %v", err)
	}
	if !f2.TerminalFailed {
		t.Fatalf("terminal fail must report TerminalFailed=true")
	}

	// 终态后再次持同 token 重复 Fail：CAS 未命中，TerminalFailed 必须为 false。
	fDup, err := d.Fail(t.Context(), event.FailRequest{
		EventID: l2.Envelope.ID, ConsumerType: "w", LeaseToken: l2.LeaseToken,
		Error: "dup", RetryLimit: 2, Backoff: event.LinearBackoff(time.Second, time.Minute), Now: t1,
	})
	if err != nil {
		t.Fatalf("dup fail: %v", err)
	}
	if fDup.TerminalFailed {
		t.Fatalf("duplicate fail on terminal row must not report TerminalFailed=true")
	}
}

// 租约过期接管直接置 failed 终态时，ClaimResult.TerminalFailedEvents 返回完整事件明细，
// 且长度与 TerminalFailed 一致、Attempts 等于 RetryLimit、Reason 为 lease_expired。
func testClaimOverLimitReturnsDeadLetterEvents(t *testing.T, d event.Driver) {
	typ := t.Name()
	appendEvent(t, d, "dl-exp-1", typ, "payload-exp", map[string]string{"k": "v"})

	t0 := time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC)
	// RetryLimit=1：首次认领后不 Complete/Fail，租约过期后下一次 Claim 接管即直接置 failed。
	res1, err := d.Claim(t.Context(), event.ClaimQuery{
		Type: typ, ConsumerType: "w", Lease: time.Second, Limit: 10, RetryLimit: 1, Now: t0,
	})
	if err != nil || len(res1.Leases) != 1 {
		t.Fatalf("claim 1: err=%v len=%d", err, len(res1.Leases))
	}

	t1 := t0.Add(2 * time.Second)
	res2, err := d.Claim(t.Context(), event.ClaimQuery{
		Type: typ, ConsumerType: "w", Lease: time.Second, Limit: 10, RetryLimit: 1, Now: t1,
	})
	if err != nil {
		t.Fatalf("claim 2: %v", err)
	}
	if len(res2.Leases) != 0 {
		t.Fatalf("want 0 leases on over-limit takeover, got %d", len(res2.Leases))
	}
	if res2.TerminalFailed != 1 || len(res2.TerminalFailedEvents) != 1 {
		t.Fatalf("want TerminalFailed=1 and 1 TerminalFailedEvents, got %d / %d",
			res2.TerminalFailed, len(res2.TerminalFailedEvents))
	}
	dl := res2.TerminalFailedEvents[0]
	if dl.Envelope.ID != "dl-exp-1" || dl.Envelope.Type != typ {
		t.Fatalf("envelope mismatch: %+v", dl.Envelope)
	}
	var p suitePayload
	if err := event.NewJSONCodec().Decode(dl.Envelope.Payload, &p); err != nil || p.Value != "payload-exp" {
		t.Fatalf("payload mismatch: err=%v val=%q", err, p.Value)
	}
	if dl.Envelope.Metadata["k"] != "v" {
		t.Fatalf("metadata mismatch: %+v", dl.Envelope.Metadata)
	}
	if dl.ConsumerType != "w" {
		t.Fatalf("want consumer 'w', got %q", dl.ConsumerType)
	}
	if dl.Reason != event.DeadLetterReasonLeaseExpired {
		t.Fatalf("want reason %q, got %q", event.DeadLetterReasonLeaseExpired, dl.Reason)
	}
	if dl.Attempts != 1 {
		t.Fatalf("want attempts 1, got %d", dl.Attempts)
	}
	if dl.LastError != "" {
		t.Fatalf("want empty LastError on lease_expired, got %q", dl.LastError)
	}
	if !dl.FailedAt.Equal(t1) {
		t.Fatalf("want FailedAt %v, got %v", t1, dl.FailedAt)
	}
}
