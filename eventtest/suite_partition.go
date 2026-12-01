package eventtest

import (
	"fmt"
	"testing"
	"time"

	"github.com/jninng/go_event"
)

// RunPartitionFairnessSuite 运行分区公平认领契约测试（拾取按（分区内位次,
// position）交错，design.md §9.3、ADR 0016，契约要点见 docs/api.md §4）：
// 退化等价（无键 = position FIFO）、洪泛键不挤占其他键、交错排空序、
// 单区独占吞吐不降、无键行各自成区、资格边界（被取代/延迟/终态/在途）不
// 进秩窗口、退避不阻塞同区后继（分区公平不是分区串行）、信封透传、接管
// 路径计数不变。d 为构造好的 Driver（判据时钟经 q.Now 下推，全确定性），
// nil 即 Fatal。
func RunPartitionFairnessSuite(t *testing.T, d event.Driver) {
	if d == nil {
		t.Fatal("driver is nil: the partition fairness suite requires a constructed driver")
	}

	// ---- 退化等价（无键行为不变）----
	t.Run("NoKeyRows_Claim_DegeneratePositionFIFO", func(t *testing.T) {
		testPartitionDegenerateFIFO(t, d)
	})

	// ---- 洪泛键不挤占（核心钉：受害键队首进有限批次）----
	t.Run("HotKeyBacklog_VictimClaimedWithinLimit", func(t *testing.T) {
		testPartitionHotKeyVictim(t, d)
	})

	// ---- 交错排空序（位次层内按 position，层间轮转）----
	t.Run("InterleaveDrain_SequenceRoundRobinPerPartition", func(t *testing.T) {
		testPartitionInterleaveDrain(t, d)
	})

	// ---- 单区独占吞吐不降 ----
	t.Run("SinglePartition_UsesFullLimit", func(t *testing.T) {
		testPartitionSinglePartitionFullLimit(t, d)
	})

	// ---- 无键行各自独立成区（不被节流）----
	t.Run("EmptyKeyRows_IndependentPartitions", func(t *testing.T) {
		testPartitionEmptyKeyRows(t, d)
	})

	// ---- 资格边界：被取代 / 延迟未到期 / 终态 / 在途行不进秩窗口 ----
	t.Run("SupersededDelayedTerminalInflight_ExcludedFromRankWindow", func(t *testing.T) {
		testPartitionEligibilityBoundary(t, d)
	})

	// ---- 退避不阻塞同区后继（分区公平不是分区串行）----
	t.Run("BackoffPeer_ClaimableWhilePredecessorInBackoff", func(t *testing.T) {
		testPartitionBackoffPeerNotBlocked(t, d)
	})

	// ---- 信封透传 ----
	t.Run("PartitionKey_Envelope_RoundTripsBothModes", func(t *testing.T) {
		testPartitionEnvelopeRoundTrip(t, d)
	})

	// ---- 接管路径在新拾取窗口下计数不变 ----
	t.Run("ExpiredLease_Takeover_RankOnePreferred", func(t *testing.T) {
		testPartitionExpiredLeaseTakeover(t, d)
	})
}

// appendPartitioned 以分区键追加事件（空键 = 未设置 = 各自成区）。
func appendPartitioned(t *testing.T, d event.Driver, id, typ, key string,
	opts ...func(*event.RawEnvelope)) {
	t.Helper()
	payload, err := event.NewJSONCodec().Encode(suitePayload{Value: id})
	if err != nil {
		t.Fatalf("encode payload: %v", err)
	}
	e := event.RawEnvelope{
		ID: id, Type: typ, Payload: payload,
		OccurredAt: baseNow, PartitionKey: key,
	}
	for _, opt := range opts {
		opt(&e)
	}
	if _, err := d.Append(t.Context(), e); err != nil {
		t.Fatalf("append partitioned: %v", err)
	}
}

// claimN 以自定义限额认领并返回完整落库事实（区别于 claimResult 的固定
// 限额 10 与 claimLimit 的 []Lease 返回）。
func claimN(t *testing.T, d event.Driver, typ, consumer string, limit int,
	now time.Time) event.ClaimResult {
	t.Helper()
	res, err := d.Claim(t.Context(), event.ClaimQuery{
		Type: typ, ConsumerType: consumer, Lease: 30 * time.Second,
		Limit: limit, RetryLimit: 5, Now: now,
	})
	if err != nil {
		t.Fatalf("claim limit %d: %v", limit, err)
	}
	return res
}

// leaseIDs 提取租约事件 ID（保持 Claim 返回序，供排空序断言）。
func leaseIDs(res event.ClaimResult) []string {
	ids := make([]string, 0, len(res.Leases))
	for _, l := range res.Leases {
		ids = append(ids, l.Envelope.ID)
	}
	return ids
}

// sameIDs 无序比较两组事件 ID（批次内返回顺序不承诺，契约钉成员构成）。
func sameIDs(got []string, want ...string) bool {
	if len(got) != len(want) {
		return false
	}
	seen := make(map[string]int, len(want))
	for _, id := range got {
		seen[id]++
	}
	for _, id := range want {
		seen[id]--
		if seen[id] < 0 {
			return false
		}
	}
	return true
}

// idsEqual 有序比较（排空序断言：limit 1 连续认领的发放序即拾取序）。
func idsEqual(got []string, want ...string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// 退化等价：全表无键时全部 rank-1，limit 1 连续认领的发放序与 position
// FIFO 完全一致（ADR 0016——无键行为零回归）。
func testPartitionDegenerateFIFO(t *testing.T, d event.Driver) {
	typ := t.Name()
	for i := 1; i <= 5; i++ {
		appendPartitioned(t, d, fmt.Sprintf("u%d", i), typ, "")
	}
	var drained []string
	for i := 0; i < 5; i++ {
		res := claimN(t, d, typ, "worker", 1, baseNow)
		if len(res.Leases) != 1 {
			t.Fatalf("claim %d = %d leases, want 1", i, len(res.Leases))
		}
		drained = append(drained, res.Leases[0].Envelope.ID)
	}
	if !idsEqual(drained, "u1", "u2", "u3", "u4", "u5") {
		t.Fatalf("drain order = %v, want position FIFO [u1..u5]", drained)
	}
}

// 洪泛键不挤占：热键 10 行在前、受害键 1 行在后，limit 3 批次必含受害键
// 队首——全局 position FIFO 会取 {ha1,ha2,ha3}，交错取 {ha1, vb1, ha2}。
func testPartitionHotKeyVictim(t *testing.T, d event.Driver) {
	typ := t.Name()
	for i := 1; i <= 10; i++ {
		appendPartitioned(t, d, fmt.Sprintf("ha%d", i), typ, "hot")
	}
	appendPartitioned(t, d, "vb1", typ, "victim")
	res := claimN(t, d, typ, "worker", 3, baseNow)
	if !sameIDs(leaseIDs(res), "ha1", "ha2", "vb1") {
		t.Fatalf("batch = %v, want {ha1, ha2, vb1} (victim within limit)", leaseIDs(res))
	}
}

// 交错排空序：A×3 / B×2 / C×1，limit 1 连续认领发放序
// a1,b1,c1,a2,b2,a3——位次层内按 position、层间轮转，且在途工作使同区
// 后继行退位（limit 1 下仍是交错而非 FIFO）。
func testPartitionInterleaveDrain(t *testing.T, d event.Driver) {
	typ := t.Name()
	for i := 1; i <= 3; i++ {
		appendPartitioned(t, d, fmt.Sprintf("a%d", i), typ, "A")
	}
	for i := 1; i <= 2; i++ {
		appendPartitioned(t, d, fmt.Sprintf("b%d", i), typ, "B")
	}
	appendPartitioned(t, d, "c1", typ, "C")
	var drained []string
	for i := 0; i < 6; i++ {
		res := claimN(t, d, typ, "worker", 1, baseNow)
		if len(res.Leases) != 1 {
			t.Fatalf("claim %d = %d leases, want 1", i, len(res.Leases))
		}
		drained = append(drained, res.Leases[0].Envelope.ID)
	}
	if !idsEqual(drained, "a1", "b1", "c1", "a2", "b2", "a3") {
		t.Fatalf("drain order = %v, want round-robin [a1 b1 c1 a2 b2 a3]", drained)
	}
}

// 单区独占吞吐不降：仅有热键积压时占满批次限额（公平不以牺牲独占吞吐为代价）。
func testPartitionSinglePartitionFullLimit(t *testing.T, d event.Driver) {
	typ := t.Name()
	for i := 1; i <= 8; i++ {
		appendPartitioned(t, d, fmt.Sprintf("sa%d", i), typ, "solo")
	}
	res := claimN(t, d, typ, "worker", 8, baseNow)
	if len(res.Leases) != 8 {
		t.Fatalf("claim = %d leases, want 8 (sole partition fills the limit)", len(res.Leases))
	}
	if !sameIDs(leaseIDs(res), "sa1", "sa2", "sa3", "sa4", "sa5", "sa6", "sa7", "sa8") {
		t.Fatalf("batch = %v, want all eight rows", leaseIDs(res))
	}
}

// 无键行各自独立成区：无键行全部 rank-1，不被任何设键分区的积压节流；
// 设键分区在无键洪泛期间每轮至多让出队首。
func testPartitionEmptyKeyRows(t *testing.T, d event.Driver) {
	typ := t.Name()
	appendPartitioned(t, d, "pa1", typ, "P")
	for i := 1; i <= 5; i++ {
		appendPartitioned(t, d, fmt.Sprintf("eu%d", i), typ, "")
	}
	appendPartitioned(t, d, "pa2", typ, "P")
	var drained []string
	for i := 0; i < 7; i++ {
		res := claimN(t, d, typ, "worker", 1, baseNow)
		if len(res.Leases) != 1 {
			t.Fatalf("claim %d = %d leases, want 1", i, len(res.Leases))
		}
		drained = append(drained, res.Leases[0].Envelope.ID)
	}
	// pa1 认领后在途，pa2 退到 rank-2；无键行全部 rank-1，按 position 先于
	// pa2 排空。
	if !idsEqual(drained, "pa1", "eu1", "eu2", "eu3", "eu4", "eu5", "pa2") {
		t.Fatalf("drain order = %v, want [pa1 eu1..eu5 pa2] (unkeyed rows not throttled)", drained)
	}
}

// 资格边界：被取代、延迟未到期、终态（done）与在途（活跃租约）行不进拾取
// 窗口——被取代与延迟行不占分区内位次（延迟行不把同区后继压到 rank-2）。
func testPartitionEligibilityBoundary(t *testing.T, d event.Driver) {
	typ := t.Name()
	ck := "ck-" + typ
	// ID 全套件唯一（Driver 跨子用例共享、事件 ID 全局幂等首写为准）。
	appendPartitioned(t, d, "b6a1", typ, "K")
	appendPartitioned(t, d, "b6a3", typ, "K", func(e *event.RawEnvelope) {
		e.DeliverAt = baseNow.Add(time.Hour) // 延迟未到期
	})
	appendPartitioned(t, d, "b6a2", typ, "K", func(e *event.RawEnvelope) {
		e.CoalesceKey = ck // 供后续合并取代（合并键与分区键正交，ADR 0014）
	})
	appendPartitioned(t, d, "b6a4", typ, "K")
	appendPartitioned(t, d, "b6u1", typ, "")  // 无键行（将进入在途）
	appendPartitioned(t, d, "b6v1", typ, "V") // 受害键（对照延迟行不占位次）
	// 合并取代 b6a2（同 (Type, CoalesceKey) 无认领行前驱，ADR 0014）；b6a5
	// 本身未设分区键，是独立分区的可认领行。
	appendCoalesced(t, d, "b6a5", typ, ck, baseNow, time.Time{})

	first := claimN(t, d, typ, "worker", 3, baseNow)
	// rank-1 层按 position 取前 3：b6a1、b6u1、b6v1（b6a5 的 position 更深，
	// b6a4 是 K 区 rank-2——延迟 b6a3、被取代 b6a2 不占位次）。
	if !sameIDs(leaseIDs(first), "b6a1", "b6u1", "b6v1") {
		t.Fatalf("first batch = %v, want {b6a1, b6u1, b6v1}", leaseIDs(first))
	}
	// b6a1 置 done 终态：不再进秩窗口、不再认领。
	leaseOf := func(res event.ClaimResult, id string) event.Lease {
		for _, l := range res.Leases {
			if l.Envelope.ID == id {
				return l
			}
		}
		t.Fatalf("lease %s not found", id)
		return event.Lease{}
	}
	if err := d.Complete(t.Context(), event.CompleteRequest{
		EventID: "b6a1", ConsumerType: "worker",
		LeaseToken: leaseOf(first, "b6a1").LeaseToken, Now: baseNow,
	}); err != nil {
		t.Fatalf("complete b6a1: %v", err)
	}
	second := claimN(t, d, typ, "worker", 1, baseNow)
	// b6a1 done 后 K 区可认领行为 b6a4（rank-1：b6a2 被取代、b6a3 延迟均不
	// 占位次；在途 b6u1/b6v1 不发放）。若延迟行占位次，b6a5 将先被认领。
	if !sameIDs(leaseIDs(second), "b6a4") {
		t.Fatalf("second batch = %v, want {b6a4} (superseded/delayed/done/inflight excluded)", leaseIDs(second))
	}
}

// 退避不阻塞同区后继：前驱退避等待期间，同区后继照常可认领（分区公平
// 不是分区串行——每键串行属分区单飞，另立能力）；退避期满后前驱照常重认领。
func testPartitionBackoffPeerNotBlocked(t *testing.T, d event.Driver) {
	typ := t.Name()
	appendPartitioned(t, d, "ba1", typ, "A")
	appendPartitioned(t, d, "ba2", typ, "A")

	first := claimN(t, d, typ, "worker", 1, baseNow)
	if len(first.Leases) != 1 || first.Leases[0].Envelope.ID != "ba1" {
		t.Fatalf("first claim = %v, want [ba1]", leaseIDs(first))
	}
	l := first.Leases[0]
	if _, err := d.Fail(t.Context(), event.FailRequest{
		EventID: "ba1", ConsumerType: "worker", LeaseToken: l.LeaseToken,
		// 退避 2s：第三次认领把判据时钟推进 3s 越过退避，同时 ba2 的 30s
		// 租约仍在期内（在途不发放）。
		RetryLimit: 5, Backoff: event.LinearBackoff(2*time.Second, 4*time.Second),
		Now: baseNow,
	}); err != nil {
		t.Fatalf("fail ba1: %v", err)
	}
	second := claimN(t, d, typ, "worker", 1, baseNow)
	if len(second.Leases) != 1 || second.Leases[0].Envelope.ID != "ba2" {
		t.Fatalf("second claim = %v, want [ba2] (backoff must not block partition peer)", leaseIDs(second))
	}
	if second.Takeovers != 0 {
		t.Fatalf("takeovers = %d, want 0 (retrying re-claim is not a takeover)", second.Takeovers)
	}
	// 退避期满：前驱 ba1 重认领（retrying 退避期满分支），ba2 租约仍有效。
	res := claimN(t, d, typ, "worker", 10, baseNow.Add(3*time.Second))
	if !sameIDs(leaseIDs(res), "ba1") {
		t.Fatalf("after backoff = %v, want [ba1] (ba2 in flight, ba1 reclaimable)", leaseIDs(res))
	}
	if res.Takeovers != 0 {
		t.Fatalf("takeovers = %d, want 0", res.Takeovers)
	}
}

// 信封透传：分区键经 Fetch 与 Claim 原样返回；空键行为空串（NULL 归一）。
func testPartitionEnvelopeRoundTrip(t *testing.T, d event.Driver) {
	typ := t.Name()
	appendPartitioned(t, d, "rk1", typ, "tenant-42")
	appendPartitioned(t, d, "rk0", typ, "")

	fetched, err := d.Fetch(t.Context(), event.FetchQuery{
		Type: typ, Limit: 10, Now: baseNow,
	})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	byID := make(map[string]string, len(fetched))
	for _, e := range fetched {
		byID[e.ID] = e.PartitionKey
	}
	if byID["rk1"] != "tenant-42" || byID["rk0"] != "" {
		t.Fatalf("fetch round-trip = %v, want rk1=tenant-42 rk0=\"\"", byID)
	}
	res := claimN(t, d, typ, "worker", 10, baseNow)
	for _, l := range res.Leases {
		want := "tenant-42"
		if l.Envelope.ID == "rk0" {
			want = ""
		}
		if l.Envelope.PartitionKey != want {
			t.Fatalf("claim round-trip %s = %q, want %q", l.Envelope.ID, l.Envelope.PartitionKey, want)
		}
	}
}

// 接管路径：过期租约行是 rank-1（在途工作计位次且可认领），接管优先于同
// 区后继；计数与落库事实一致（ADR 0011 口径在新拾取窗口下不变）。
func testPartitionExpiredLeaseTakeover(t *testing.T, d event.Driver) {
	typ := t.Name()
	appendPartitioned(t, d, "ta1", typ, "A")
	appendPartitioned(t, d, "ta2", typ, "A")

	first := claimN(t, d, typ, "worker", 1, baseNow)
	if len(first.Leases) != 1 || first.Leases[0].Envelope.ID != "ta1" {
		t.Fatalf("first claim = %v, want [ta1]", leaseIDs(first))
	}
	// 前推判据时钟使 ta1 租约过期：接管路径发放 ta1 而非 ta2。
	res := claimN(t, d, typ, "worker", 1, baseNow.Add(time.Minute))
	if len(res.Leases) != 1 || res.Leases[0].Envelope.ID != "ta1" {
		t.Fatalf("takeover claim = %v, want [ta1]", leaseIDs(res))
	}
	if res.Takeovers != 1 {
		t.Fatalf("takeovers = %d, want 1", res.Takeovers)
	}
	if res.Leases[0].Attempts != 2 {
		t.Fatalf("attempts = %d, want 2 (takeover increments retry count)", res.Leases[0].Attempts)
	}
}
