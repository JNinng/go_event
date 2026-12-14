package event

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// IDGenerator 事件 ID 生成器；发布侧注入（缺省内置实现）。
type IDGenerator func() string

// Publisher 发布实现。依赖注入：Driver、ID 生成器、codec、就近唤醒总线，
// 全部经 NewPublisher 构造级注入（design.md §4）。可观测面（指标 provider
// 与 scope、Observer）同样构造期注入，缺省构造期快照全局（快照后替换
// 全局不追溯已建实例，语义同 observability.go）。
type Publisher struct {
	drv   Driver
	idgen IDGenerator
	codec Codec
	wake  *LocalWake

	mp    metric.MeterProvider // 选项注入值；nil = 未注入（构造期全局兜底）
	scope string
	obs   Observer

	metrics *publisherMetrics // 构造期从快照 provider 派生
	hub     observerHub
}

// PublisherOption 生产者构造选项。与 RunnerOption 同为接口形态：
// 同时实现两侧 apply 方法的选项（如 WithLocalWake 与 codec 选项）可注入
// 任一构造器；其余选项传错构造器会编译报错（两侧选项清单见
// docs/api.md §2.3/§2.5）。
type PublisherOption interface {
	applyPublisher(*Publisher)
}

// NewPublisher 构造生产者。
func NewPublisher(d Driver, opts ...PublisherOption) *Publisher {
	p := &Publisher{
		drv:   d,
		idgen: defaultIDGenerator,
		codec: NewJSONCodec(),
	}
	for _, opt := range opts {
		opt.applyPublisher(p)
	}
	p.metrics = newPublisherMetrics(p.mp, scopeOrDefault(p.scope))
	p.hub = newObserverHub(p.obs)
	return p
}

type codecOption struct{ c Codec }

func (o codecOption) applyPublisher(p *Publisher) { p.codec = o.c }
func (o codecOption) applyRunner(r *Runner)       { r.codec = o.c }

// WithPublisherCodec 注入 payload codec（缺省 JSON）。
func WithPublisherCodec(c Codec) PublisherOption { return codecOption{c} }

// WithRunnerCodec 注入消费侧 payload codec（缺省 JSON）；与
// WithPublisherCodec 共享同一实现（docs/api.md §2.5）。
func WithRunnerCodec(c Codec) RunnerOption { return codecOption{c} }

type idGenOption struct{ g IDGenerator }

func (o idGenOption) applyPublisher(p *Publisher) { p.idgen = o.g }

// WithIDGenerator 注入事件 ID 生成器。
func WithIDGenerator(g IDGenerator) PublisherOption { return idGenOption{g} }

type wakeOption struct{ w *LocalWake }

func (o wakeOption) applyPublisher(p *Publisher) { p.wake = o.w }
func (o wakeOption) applyRunner(r *Runner)       { r.wake = o.w }

// WithLocalWake 注入就近唤醒总线（ADR 0003）：单一选项同时可传给
// NewPublisher（发布成功后发唤醒信号）与 NewRunner（唤醒路由入口）。
func WithLocalWake(w *LocalWake) wakeOption { return wakeOption{w} }

// PublishOption 发布选项。
type PublishOption func(*publishConfig)

type publishConfig struct {
	metadata map[string]string
	// eventID 为 nil 表示未显式指定（回退到 Publisher 的 IDGenerator）；
	// 非 nil 即显式指定，其值为空串时非法。nil 与指向空串必须可区分，
	// 不能以字符串零值判断「是否设置」。
	eventID *string
	// deliverAt 是延迟投递声明（WithDeliverAt）；零值 = 立即可投递。
	deliverAt time.Time
	// coalesceKey 是合并投递键声明（WithCoalesceKey，ADR 0014）；空串 =
	// 未设置，不参与合并。
	coalesceKey string
	// partitionKey 是分区键声明（WithPartitionKey，ADR 0016）；空串 =
	// 未设置，各自独立成区。
	partitionKey string
	// correlationID / causationID 是事件链字段声明（WithCorrelationID /
	// WithCausationID / WithChain，ADR 0018）；空串 = 未设置。
	correlationID string
	causationID   string
}

// WithEventID 显式指定事件 ID，优先于 IDGenerator；空串非法，
// Publish 返回 ErrEmptyEventID（不静默回退到生成器）。
//
// ID 是事件主键、全局唯一，Append 以其为唯一冲突目标（首写为准）。
// 业务键必须按类型加前缀（或与类型绑定）后才能当 ID 用：跨事件类型
// 复用同一 ID 不报错，而是静默视为同一事件、丢弃第二个 payload
// （docs/api.md §2.3）。
func WithEventID(id string) PublishOption {
	return func(c *publishConfig) { c.eventID = &id }
}

// WithMetadata 合并进缺省元数据（如 trace_id，design.md §4）。
func WithMetadata(meta map[string]string) PublishOption {
	return func(c *publishConfig) {
		if c.metadata == nil {
			c.metadata = make(map[string]string, len(meta))
		}
		for k, v := range meta {
			c.metadata[k] = v
		}
	}
}

// WithDeliverAt 声明最早投递时刻（延迟事件，ADR 0013）：到期前行不满足
// Fetch / Claim 的下推条件，到期后照常可投递。零值（选项缺省）= 立即
// 可投递；过去时刻等价立即，不报错。仅声明「不早于」语义：投递本身仍
// 经轮询/认领路径，不保证恰在该时刻发生。广播消费下延迟行可能被内存
// 水位越过而不再投递（ADR 0012 同源的乱序边界），需要定时必达用认领
// 消费。
func WithDeliverAt(t time.Time) PublishOption {
	return func(c *publishConfig) { c.deliverAt = t }
}

// WithCoalesceKey 声明合并投递键（ADR 0014）：同 (Type, CoalesceKey)
// 作用域内，Append 原子将「无任何认领行的待消费前驱」置为 superseded
// 并插入新行——同键短期多次发布只消费最新一次；空串（选项缺省）= 未
// 设置。键与事件 ID 正交：重复 Append 同 ID 不触发取代，去抖须每次
// 发布新 ID（usage.md §4.3）；窗口语义经与 WithDeliverAt 组合表达
// （docs/api.md §2.3）。被取代行照常占 position，广播水位直接越过。
func WithCoalesceKey(key string) PublishOption {
	return func(c *publishConfig) { c.coalesceKey = key }
}

// WithPartitionKey 声明分区键（ADR 0016）：认领消费下，同 (Type,
// PartitionKey) 作用域内的行构成分区，Claim 拾取按（分区内位次,
// position）交错——单一键的大量慢任务不再挤占其他键。空串（选项缺省）
// = 未设置，各行独立成区、行为与按 position FIFO 一致（退化等价）。
// 位次只计当前可认领与在途行：退避中的前驱不阻塞同区后继（分区公平不
// 是分区串行）；单区独占积压时仍占满批次限额（吞吐不降）。广播消费不
// 使用分区键——Fetch 不做交错，水位与 position 语义不变。
func WithPartitionKey(key string) PublishOption {
	return func(c *publishConfig) { c.partitionKey = key }
}

// WithCorrelationID 声明链 ID（ADR 0018）：同一条业务链上派生的全部事件
// 共享同一值；链根事件自身不设置（选项缺省空串 = 未设置），链根 = 链上
// 事件的 CorrelationID 所指（即根事件 ID）。任意字符串、库不校验（标注
// 非外键，允许指向外部系统消息 ID）。纯透传字段：不参与投递语义，仅随
// 信封落库透传。Handler 内再发布通常用 WithChain 一行完成派生；本选项
// 用于链外重建——如跨进程入口把上游链值接到本库事件上。
func WithCorrelationID(corr string) PublishOption {
	return func(c *publishConfig) { c.correlationID = corr }
}

// WithCausationID 声明直接前因的标识（ADR 0018）：指向引发本事件的那条
// 事件。任意字符串、库不校验，且不保证可解引用（被指事件可能已过保留期
// 清理）。空串（选项缺省）= 未设置（链根事件无前因）。
func WithCausationID(caus string) PublishOption {
	return func(c *publishConfig) { c.causationID = caus }
}

// WithChain 声明事件链字段（ADR 0018）：等价同时设置 WithCorrelationID
// 与 WithCausationID；与两者同字段按选项顺序后设覆盖先设。零值 Chain =
// 两者皆未设置。Handler 内再发布的一行传播形态：
//
//	Publish(ctx, p, evB, payloadB, event.WithChain(e.Chain()))
//
// 其中 e.Chain() 以被消费事件为直接前因派生：causation = 父事件 ID、继
// 承链根，父未入链则以父事件 ID 开启新链。跨进程场景由调用方把 Chain 两
// 字段随请求传输、对端显式重建（库不做隐式上下文传播）。
func WithChain(ch Chain) PublishOption {
	return func(c *publishConfig) {
		c.correlationID = ch.CorrelationID
		c.causationID = ch.CausationID
	}
}

// Publish 发布实现：ID 与 OccurredAt 缺省自动填充（design.md §6）。
// 显式 WithEventID 优先于 IDGenerator；空串返回 ErrEmptyEventID。
// 事件侧糖 Event[T].Publish 委托到此。
//
// Go 方法不支持类型参数，故为包级泛型函数而非 Publisher 方法。
func Publish[T any](ctx context.Context, p *Publisher, ev Event[T],
	payload T, opts ...PublishOption) error {
	var cfg publishConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	id := ""
	if cfg.eventID != nil {
		if *cfg.eventID == "" {
			p.recordPublish(ctx, ev.Name, resultInvalidID, ErrEmptyEventID, 0)
			return ErrEmptyEventID
		}
		id = *cfg.eventID
	} else {
		id = p.idgen()
	}
	encoded, err := p.codec.Encode(payload)
	if err != nil {
		p.recordPublish(ctx, ev.Name, resultEncodeError, err, 0)
		return err
	}
	raw := RawEnvelope{
		ID:            id,
		Type:          ev.Name,
		Payload:       encoded,
		Metadata:      cfg.metadata,
		OccurredAt:    time.Now().UTC(),
		DeliverAt:     cfg.deliverAt,     // 零值 = 立即可投递（WithDeliverAt 缺省）
		CoalesceKey:   cfg.coalesceKey,   // 空串 = 未设置（WithCoalesceKey 缺省）
		PartitionKey:  cfg.partitionKey,  // 空串 = 未设置（WithPartitionKey 缺省）
		CorrelationID: cfg.correlationID, // 空串 = 未设置（WithChain 缺省，ADR 0018）
		CausationID:   cfg.causationID,   // 空串 = 未设置（WithChain 缺省，ADR 0018）
	}
	start := time.Now()
	res, err := p.drv.Append(ctx, raw)
	result := resultOK
	if err != nil {
		result = resultAppendError
	}
	p.recordPublish(ctx, ev.Name, result, err, time.Since(start))
	if err != nil {
		return err
	}
	if res.Superseded > 0 {
		// 合并取代计数（ADR 0014）：计数与落库事实一致（AppendResult），
		// 非零才打点（与 claim.granted 口径一致）。
		p.metrics.supersede.Add(ctx, int64(res.Superseded),
			metric.WithAttributes(attribute.String(attrEvent, ev.Name)))
	}
	if p.wake != nil {
		notified, dropped := p.wake.notify(ev.Name) // 仅信号；poll 兜底（ADR 0003）
		if notified > 0 || dropped > 0 {
			p.metrics.wake.Add(ctx, 1, resultAttrs(wakeResult(notified, dropped)))
			p.hub.wake(WakeEvent{Event: ev.Name, Notified: notified, Dropped: dropped})
		}
	}
	return nil
}

// recordPublish 发布结果计量 + 观测旁路：仅 Append 已尝试的结果（ok /
// append_error）记录耗时（粗粒度时钟下耗时可为 0，照实记录）。
func (p *Publisher) recordPublish(ctx context.Context, typ, result string,
	err error, elapsed time.Duration) {
	attrs := metric.WithAttributes(
		attribute.String(attrEvent, typ),
		attribute.String(attrResult, result),
	)
	p.metrics.publish.Add(ctx, 1, attrs)
	switch result {
	case resultOK, resultAppendError:
		p.metrics.publishDuration.Record(ctx, elapsed.Seconds(), resultAttrs(result))
	}
	p.hub.publish(PublishEvent{Event: typ, Result: result, Err: err})
}

// PublishNoPayload 无参事件糖，等价 Publish(ctx, p, ev, NoPayload{})。
func (p *Publisher) PublishNoPayload(ctx context.Context, ev Event[NoPayload],
	opts ...PublishOption) error {
	return Publish(ctx, p, ev, NoPayload{}, opts...)
}

// defaultIDGenerator 内置 ID 生成：crypto/rand 16 字节 hex。
func defaultIDGenerator() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand 失败极罕见；退化为时间戳拼接保证可用性。
		return hex.EncodeToString([]byte(time.Now().String()))[:32]
	}
	return hex.EncodeToString(b[:])
}
