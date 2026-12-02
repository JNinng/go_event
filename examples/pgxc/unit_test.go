package main

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jninng/go_event"
)

func TestTracingCodec_ValidPayload_RoundTripsJSON(t *testing.T) {
	t.Parallel()

	codec := newTracingCodec()
	want := DocUploaded{DocID: "doc-42", Title: "Design Spec"}

	data, err := codec.Encode(want)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}

	var got DocUploaded
	if err := codec.Decode(data, &got); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got != want {
		t.Fatalf("decoded = %+v, want %+v", got, want)
	}
}

func TestTracingCodec_InvalidJSON_DecodeReturnsError(t *testing.T) {
	t.Parallel()

	codec := newTracingCodec()
	var got DocUploaded
	if err := codec.Decode([]byte(`{invalid-json`), &got); err == nil {
		t.Fatal("Decode invalid JSON = nil, want error")
	}
}

func TestDemoObserver_AllCallbacks_AccumulatesSummary(t *testing.T) {
	t.Parallel()

	obs := &demoObserver{}
	obs.OnPublish(event.PublishEvent{Event: "doc.uploaded", Result: "ok"})
	obs.OnConsume(event.ConsumeEvent{Mode: "claim", Event: "doc.vectorize", Result: "ok", Attempts: 1})
	obs.OnWake(event.WakeEvent{Event: "doc.uploaded", Notified: 1, Dropped: 0})
	obs.OnLeaseAbandoned(event.LeaseEvent{Event: "doc.vectorize"})
	obs.OnRunnerStopped(event.StopEvent{TimedOut: false})
	obs.OnAdminReplay(event.AdminReplayEvent{EventID: "e-1", ConsumerType: "w", Result: event.AdminReplayOK})
	obs.OnClaim(event.ClaimEvent{Event: "job.batch", Identity: "w", Leases: 3, Takeovers: 1, TerminalFailed: 1})
	obs.OnClaim(event.ClaimEvent{Event: "job.batch", Identity: "w", Leases: 2, Takeovers: 0, TerminalFailed: 0})

	got := obs.summary()
	want := "publish=1 consume=1 wake=1 claim_rounds=2(leases=5 takeovers=1 terminal_failed=1) abandoned=1 stops=1 admin_replays=1"
	if got != want {
		t.Fatalf("summary = %q, want %q", got, want)
	}
}

func TestDemoObserver_ZeroValue_SummaryAllZeroes(t *testing.T) {
	t.Parallel()

	obs := &demoObserver{}
	want := "publish=0 consume=0 wake=0 claim_rounds=0(leases=0 takeovers=0 terminal_failed=0) abandoned=0 stops=0 admin_replays=0"
	if got := obs.summary(); got != want {
		t.Fatalf("zero summary = %q, want %q", got, want)
	}
}

func TestDemoObserver_ConcurrentCallbacks_RaceSafe(t *testing.T) {
	t.Parallel()

	obs := &demoObserver{}
	const workers = 8
	const perWorker = 25

	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range perWorker {
				obs.OnPublish(event.PublishEvent{Event: "e", Result: "ok"})
				obs.OnConsume(event.ConsumeEvent{Event: "e", Result: "ok", Err: errors.New("x")})
				obs.OnWake(event.WakeEvent{Event: "e"})
				obs.OnLeaseAbandoned(event.LeaseEvent{Event: "e"})
				obs.OnRunnerStopped(event.StopEvent{})
				obs.OnAdminReplay(event.AdminReplayEvent{Result: event.AdminReplayNoEffect})
				obs.OnClaim(event.ClaimEvent{Leases: 2, Takeovers: 1, TerminalFailed: 0})
			}
		})
	}
	wg.Wait()

	got := obs.summary()
	want := "publish=200 consume=200 wake=200 claim_rounds=200(leases=400 takeovers=200 terminal_failed=0) abandoned=200 stops=200 admin_replays=200"
	if got != want {
		t.Fatalf("concurrent summary = %q, want %q", got, want)
	}
}

func TestPgxcModeNone_Call_ReturnsMigrateNone(t *testing.T) {
	t.Parallel()

	if got := pgxcModeNone(); got != event.MigrateNone {
		t.Fatalf("pgxcModeNone() = %v, want %v", got, event.MigrateNone)
	}
}

func TestRunWithConfig_MalformedDSN_ReturnsError(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if err := runWithConfig(ctx, "://malformed-dsn", false); err == nil {
		t.Fatal("runWithConfig malformed DSN = nil, want error")
	}
}
