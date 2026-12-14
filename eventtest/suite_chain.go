package eventtest

import (
	"testing"
	"time"

	"github.com/jninng/go_event"
)

// 事件链契约（correlation_id / causation_id 纯透传，ADR 0018）：信封字段
// 往返（广播 Fetch 与认领 Claim 两路同形）、空串 = 未设置等价（未设链行
// 为零回归）、Chain 派生三分支（继承链根 / 链根降级 / causation 恒为父
// ID）、发布选项装配与选项顺序（同字段后设覆盖先设）、与其他信封可选字
// 段（合并键 / 分区键 / 延迟 / 元数据）组合正交。
func RunEventChainSuite(t *testing.T, d event.Driver) {
	t.Run("ChainFields_Append_FetchAndClaimRoundTrip", func(t *testing.T) { testChainRoundTrip(t, d) })
	t.Run("UnsetChainFields_Append_EmptyRoundTripZeroRegression", func(t *testing.T) { testChainUnsetZeroRegression(t, d) })
	t.Run("PublishWithChain_FieldsReachFetchAndClaim", func(t *testing.T) { testChainPublishWithChain(t, d) })
	t.Run("PublishChainOptions_LastSetWinsPerField", func(t *testing.T) { testChainOptionOrder(t, d) })
	t.Run("ChainDerive_ChainedParent_InheritsCorrelation", func(t *testing.T) { testChainDeriveInherit(t, d) })
	t.Run("ChainDerive_UnchainedParent_RootDemotion", func(t *testing.T) { testChainDeriveRootDemotion(t, d) })
	t.Run("ChainFields_ComposeOrthogonalWithCoalescePartitionDeliverAt", func(t *testing.T) { testChainComposeOrthogonal(t, d) })
}

// appendChain 以指定链字段追加事件（事件链用例构造）。
func appendChain(t *testing.T, d event.Driver, id, typ, corr, caus string) {
	t.Helper()
	payload, err := event.NewJSONCodec().Encode(suitePayload{Value: id})
	if err != nil {
		t.Fatalf("encode payload: %v", err)
	}
	e := event.RawEnvelope{
		ID: id, Type: typ, Payload: payload,
		OccurredAt:    baseNow,
		CorrelationID: corr,
		CausationID:   caus,
	}
	if _, err := d.Append(t.Context(), e); err != nil {
		t.Fatalf("append chain event: %v", err)
	}
}

// 链字段经广播（Fetch）与认领（Claim）两路原样往返（后端原样落库透传，
// 空串落 NULL、读回空串）。
func testChainRoundTrip(t *testing.T, d event.Driver) {
	typ := t.Name()
	appendChain(t, d, "chain-rt-1", typ, "corr-root", "cause-parent")

	now := time.Now().UTC()
	envs, err := d.Fetch(t.Context(), event.FetchQuery{Type: typ, Limit: 10, Now: now})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(envs) != 1 {
		t.Fatalf("fetch len = %d, want 1", len(envs))
	}
	if envs[0].CorrelationID != "corr-root" || envs[0].CausationID != "cause-parent" {
		t.Fatalf("fetch chain fields = %q/%q, want corr-root/cause-parent",
			envs[0].CorrelationID, envs[0].CausationID)
	}

	leases := claim(t, d, typ, "chain-rt", time.Minute, now)
	if len(leases) != 1 || leases[0].Envelope.ID != "chain-rt-1" {
		t.Fatalf("claim = %+v, want exactly chain-rt-1", leases)
	}
	if leases[0].Envelope.CorrelationID != "corr-root" || leases[0].Envelope.CausationID != "cause-parent" {
		t.Fatalf("claim chain fields = %q/%q, want corr-root/cause-parent",
			leases[0].Envelope.CorrelationID, leases[0].Envelope.CausationID)
	}
}

// 未设链字段零回归：空串（落 NULL）读回空串，行照常可广播可认领——链字
// 段是惰性透传，缺省行为与既有契约完全一致。
func testChainUnsetZeroRegression(t *testing.T, d event.Driver) {
	typ := t.Name()
	appendChain(t, d, "chain-zero-1", typ, "", "")

	now := time.Now().UTC()
	envs, err := d.Fetch(t.Context(), event.FetchQuery{Type: typ, Limit: 10, Now: now})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(envs) != 1 {
		t.Fatalf("fetch len = %d, want 1", len(envs))
	}
	if envs[0].CorrelationID != "" || envs[0].CausationID != "" {
		t.Fatalf("unset chain fields must read back empty, got %q/%q",
			envs[0].CorrelationID, envs[0].CausationID)
	}
	if leases := claim(t, d, typ, "chain-zero", time.Minute, now); len(leases) != 1 {
		t.Fatalf("claim len = %d, want 1 (unset chain fields must not affect delivery)", len(leases))
	}
}

// 发布路径：WithChain 经 Publish 落库，广播与认领两路原样透传。
func testChainPublishWithChain(t *testing.T, d event.Driver) {
	ctx := t.Context()
	typ := "chain-pub-" + t.Name()
	ev := event.Declare[suitePayload](typ)
	pub := event.NewPublisher(d)

	mustPublish(t, ctx, pub, ev, suitePayload{"child"},
		event.WithEventID("chain-pub-1"),
		event.WithChain(event.Chain{CorrelationID: "pub-corr", CausationID: "pub-cause"}))

	now := time.Now().UTC()
	envs, err := d.Fetch(t.Context(), event.FetchQuery{Type: typ, Limit: 10, Now: now})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(envs) != 1 || envs[0].CorrelationID != "pub-corr" || envs[0].CausationID != "pub-cause" {
		t.Fatalf("fetch = %+v, want exactly one row with chain pub-corr/pub-cause", envs)
	}
	leases := claim(t, d, typ, "chain-pub", time.Minute, now)
	if len(leases) != 1 || leases[0].Envelope.CorrelationID != "pub-corr" || leases[0].Envelope.CausationID != "pub-cause" {
		t.Fatalf("claim = %+v, want chain pub-corr/pub-cause", leases)
	}
}

// 选项顺序语义：WithChain 与 WithCorrelationID / WithCausationID 同字段按
// 选项顺序后设覆盖先设（逐字段判定，非整体覆盖）。
func testChainOptionOrder(t *testing.T, d event.Driver) {
	ctx := t.Context()
	typ := "chain-opt-" + t.Name()
	ev := event.Declare[suitePayload](typ)
	pub := event.NewPublisher(d)

	mustPublish(t, ctx, pub, ev, suitePayload{"a"}, event.WithEventID("chain-opt-a"),
		event.WithCorrelationID("corr-first"), event.WithCausationID("cause-first"),
		event.WithChain(event.Chain{CorrelationID: "corr-second", CausationID: "cause-second"}))
	mustPublish(t, ctx, pub, ev, suitePayload{"b"}, event.WithEventID("chain-opt-b"),
		event.WithChain(event.Chain{CorrelationID: "corr-second", CausationID: "cause-second"}),
		event.WithCorrelationID("corr-third"))

	now := time.Now().UTC()
	envs, err := d.Fetch(t.Context(), event.FetchQuery{Type: typ, Limit: 10, Now: now})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	byID := make(map[string]event.RawEnvelope, len(envs))
	for _, e := range envs {
		byID[e.ID] = e
	}
	a, ok := byID["chain-opt-a"]
	if !ok || a.CorrelationID != "corr-second" || a.CausationID != "cause-second" {
		t.Fatalf("option order (chain last) = %+v, want corr-second/cause-second", a)
	}
	b, ok := byID["chain-opt-b"]
	if !ok || b.CorrelationID != "corr-third" || b.CausationID != "cause-second" {
		t.Fatalf("option order (per-field last wins) = %+v, want corr-third/cause-second", b)
	}
}

// Chain 派生（继承分支）：父已入链——子继承父链 ID、causation 恒为父 ID。
func testChainDeriveInherit(t *testing.T, d event.Driver) {
	parent := event.Envelope[suitePayload]{
		ID: "parent-1", CorrelationID: "root-corr",
	}
	got := parent.Chain()
	want := event.Chain{CorrelationID: "root-corr", CausationID: "parent-1"}
	if got != want {
		t.Fatalf("Chain() = %+v, want %+v", got, want)
	}
}

// Chain 派生（链根降级分支）：父未入链——父事件成为新链根（correlation =
// 父 ID），causation 恒为父 ID。
func testChainDeriveRootDemotion(t *testing.T, d event.Driver) {
	parent := event.Envelope[suitePayload]{ID: "root-1"}
	got := parent.Chain()
	want := event.Chain{CorrelationID: "root-1", CausationID: "root-1"}
	if got != want {
		t.Fatalf("Chain() = %+v, want %+v", got, want)
	}
}

// 组合正交：WithChain 与 WithCoalesceKey / WithPartitionKey / WithDeliverAt
// / WithMetadata 互不干扰——各字段同行齐备；同合并键再发布照常取代前驱，
// 新行链字段随新事件（链字段不参与合并作用域，合并不吞链字段）。
func testChainComposeOrthogonal(t *testing.T, d event.Driver) {
	ctx := t.Context()
	typ := "chain-mix-" + t.Name()
	ev := event.Declare[suitePayload](typ)
	pub := event.NewPublisher(d)
	// 到期时刻取微秒截断（Postgres timestamptz 精度，suite_delayed 同款），
	// 使 Equal 断言经落库往返后确定性成立。
	due := microNow().Add(time.Minute)

	mustPublish(t, ctx, pub, ev, suitePayload{"v1"}, event.WithEventID("chain-mix-1"),
		event.WithCoalesceKey("mix-key"),
		event.WithChain(event.Chain{CorrelationID: "mix-corr-1", CausationID: "mix-cause-1"}))
	mustPublish(t, ctx, pub, ev, suitePayload{"v2"}, event.WithEventID("chain-mix-2"),
		event.WithCoalesceKey("mix-key"),
		event.WithPartitionKey("mix-part"),
		event.WithDeliverAt(due),
		event.WithMetadata(map[string]string{"trace_id": "tr-mix"}),
		event.WithChain(event.Chain{CorrelationID: "mix-corr-2", CausationID: "mix-cause-2"}))

	// 取代生效：到期前 v2 不可见（deliver_at 下推）且 v1 被取代。
	now := time.Now().UTC()
	if envs, err := d.Fetch(t.Context(), event.FetchQuery{Type: typ, Limit: 10, Now: now}); err != nil {
		t.Fatalf("fetch: %v", err)
	} else if len(envs) != 0 {
		t.Fatalf("fetch before due = %+v, want none (v1 superseded, v2 delayed)", envs)
	}

	envs, err := d.Fetch(t.Context(), event.FetchQuery{Type: typ, Limit: 10, Now: due})
	if err != nil {
		t.Fatalf("fetch at due: %v", err)
	}
	if len(envs) != 1 || envs[0].ID != "chain-mix-2" {
		t.Fatalf("fetch at due = %+v, want exactly chain-mix-2 (v1 superseded)", envs)
	}
	e := envs[0]
	if e.CorrelationID != "mix-corr-2" || e.CausationID != "mix-cause-2" {
		t.Fatalf("composed chain fields = %q/%q, want mix-corr-2/mix-cause-2", e.CorrelationID, e.CausationID)
	}
	if e.PartitionKey != "mix-part" || e.Metadata["trace_id"] != "tr-mix" || !e.DeliverAt.Equal(due) {
		t.Fatalf("composed fields = part %q trace %q deliver_at %v, want mix-part/tr-mix/%v",
			e.PartitionKey, e.Metadata["trace_id"], e.DeliverAt, due)
	}

	// 认领路径同样齐备（分区键行照常可认领）。
	leases := claim(t, d, typ, "chain-mix", time.Minute, due)
	if len(leases) != 1 || leases[0].Envelope.CorrelationID != "mix-corr-2" {
		t.Fatalf("claim = %+v, want chain-mix-2 with mix-corr-2", leases)
	}
}
