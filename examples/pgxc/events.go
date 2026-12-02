package main

import (
	"fmt"
	"sync"

	"github.com/jninng/go_event"
)

// ---- 事件载荷定义 ----

type DocUploaded struct {
	DocID string `json:"doc_id"`
	Title string `json:"title"`
}

type VectorizeTask struct {
	DocID  string `json:"doc_id"`
	Tenant string `json:"tenant,omitempty"`
	Seq    int    `json:"seq,omitempty"`
}

type IndexRebuild struct {
	RepoID  string `json:"repo_id"`
	Version int    `json:"version"`
}

type OrderCreated struct {
	OrderID string `json:"order_id"`
	Amount  int    `json:"amount"`
}

type DynamicNotice struct {
	Message string `json:"message"`
}

// ---- 事件声明（2×2 正交：强类型 / NoPayload × 广播 / 认领） ----

var (
	docUploaded    = event.Declare[DocUploaded]("doc.uploaded")
	cacheFlush     = event.Declare[event.NoPayload]("cache.flush")
	vectorizeTask  = event.Declare[VectorizeTask]("doc.vectorize")
	indexRebuild   = event.Declare[IndexRebuild]("index.rebuild")
	partitionJob   = event.Declare[VectorizeTask]("job.partitioned")
	batchJob       = event.Declare[VectorizeTask]("job.batch")
	orderCreated   = event.Declare[OrderCreated]("order.created")
	dynamicNotice  = event.Declare[DynamicNotice]("notice.dynamic")
	driverLowLevel = event.Declare[DocUploaded]("driver.lowlevel")
)

// ---- 可插拔 Codec 示例（委托内置 JSONCodec） ----

type tracingCodec struct {
	inner *event.JSONCodec
}

func newTracingCodec() event.Codec {
	return &tracingCodec{inner: event.NewJSONCodec()}
}

func (c *tracingCodec) Encode(payload any) ([]byte, error) {
	return c.inner.Encode(payload)
}

func (c *tracingCodec) Decode(data []byte, into any) error {
	return c.inner.Decode(data, into)
}

// ---- 完整 ObserverV4 观测旁路（覆盖 V1 / V2 / V3 / V4 全部回调） ----

type demoObserver struct {
	mu           sync.Mutex
	publishes    []event.PublishEvent
	consumes     []event.ConsumeEvent
	wakes        []event.WakeEvent
	abandoned    []event.LeaseEvent
	stops        []event.StopEvent
	adminReplays []event.AdminReplayEvent
	claims       []event.ClaimEvent
}

// 编译期断言：同时满足全部 Observer 扩展层级。
var (
	_ event.Observer   = (*demoObserver)(nil)
	_ event.ObserverV2 = (*demoObserver)(nil)
	_ event.ObserverV3 = (*demoObserver)(nil)
	_ event.ObserverV4 = (*demoObserver)(nil)
)

func (o *demoObserver) OnPublish(e event.PublishEvent) {
	o.mu.Lock()
	o.publishes = append(o.publishes, e)
	o.mu.Unlock()
}

func (o *demoObserver) OnConsume(e event.ConsumeEvent) {
	o.mu.Lock()
	o.consumes = append(o.consumes, e)
	o.mu.Unlock()
}

func (o *demoObserver) OnWake(e event.WakeEvent) {
	o.mu.Lock()
	o.wakes = append(o.wakes, e)
	o.mu.Unlock()
}

func (o *demoObserver) OnLeaseAbandoned(e event.LeaseEvent) {
	o.mu.Lock()
	o.abandoned = append(o.abandoned, e)
	o.mu.Unlock()
}

func (o *demoObserver) OnRunnerStopped(e event.StopEvent) {
	o.mu.Lock()
	o.stops = append(o.stops, e)
	o.mu.Unlock()
}

func (o *demoObserver) OnAdminReplay(e event.AdminReplayEvent) {
	o.mu.Lock()
	o.adminReplays = append(o.adminReplays, e)
	o.mu.Unlock()
}

func (o *demoObserver) OnClaim(e event.ClaimEvent) {
	o.mu.Lock()
	o.claims = append(o.claims, e)
	o.mu.Unlock()
}

func (o *demoObserver) summary() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	var granted, takeovers, termFailed int
	for _, c := range o.claims {
		granted += c.Leases
		takeovers += c.Takeovers
		termFailed += c.TerminalFailed
	}
	return fmt.Sprintf(
		"publish=%d consume=%d wake=%d claim_rounds=%d(leases=%d takeovers=%d terminal_failed=%d) abandoned=%d stops=%d admin_replays=%d",
		len(o.publishes), len(o.consumes), len(o.wakes),
		len(o.claims), granted, takeovers, termFailed,
		len(o.abandoned), len(o.stops), len(o.adminReplays),
	)
}
