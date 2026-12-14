package postgrec

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jninng/go_event"
	"github.com/jninng/go_event/postgresschema"
	"go.opentelemetry.io/otel/metric"
)

// Driver event.Driver 的 Postgres 实现（*sql.DB 载体）。
// 持久结构按迁移模式在首次使用时处理（design.md §8）：缺省 Create 幂等
// 应用版本计划全量语句，Verify 只读校验，None 直接放行。
type Driver struct {
	db        *sql.DB
	schema    string
	retention time.Duration
	mode      event.MigrateMode
	manager   schemaManager

	ensureMu     sync.Mutex
	ensured      bool
	ensureErr    error
	retryAt      time.Time
	retryBackoff time.Duration

	// now 可注入时钟（缺省 time.Now），用于失败负缓存的退避判定。
	now func() time.Time

	// initErr 是构造期错误（非法 schema）；所有模式都要在 ensure 首行返回，
	// 避免非法 schema 拼进任何 DML/DDL。
	initErr error

	cleanupMu   sync.Mutex
	lastCleanup time.Time
}

// NewDriver 基于 *sql.DB 构造 event.Driver。schema 名在构造期校验（所有
// 模式一致）：非法名记录为 initErr，首次操作直接返回 ErrInvalidSchema。
func NewDriver(db *sql.DB, opts ...Option) event.Driver {
	return newDriver(db, opts...)
}

// newDriver 构造具体 Driver（*Driver 同时实现 event.Inspector，供
// NewInspector 与调用方的类型断言探测共用）。
func newDriver(db *sql.DB, opts ...Option) *Driver {
	return newDriverConfig(db, newConfig(opts))
}

// newDriverConfig 以已解析的配置构造具体 Driver：NewStore 用同一份配置
// 构造三面，保证选项口径一致（不重复解析）。
func newDriverConfig(db *sql.DB, cfg *config) *Driver {
	d := &Driver{
		db:        db,
		schema:    cfg.schema,
		retention: cfg.retention,
		mode:      cfg.mode,
		manager: &pgSchemaManager{db: db, schema: cfg.schema,
			logger: cfg.logger, mp: cfg.mp, scope: cfg.scope},
		now: time.Now,
	}
	if err := postgresschema.ValidateSchema(cfg.schema); err != nil {
		d.initErr = fmt.Errorf("postgrec: %w: %v", event.ErrInvalidSchema, err)
	}
	return d
}

// schemaManager 抽象初始化面的两种操作，便于在无 DB 的单测中注入替身。
type schemaManager interface {
	migrate(ctx context.Context) error
	verify(ctx context.Context) (event.VerifyReport, error)
}

type pgSchemaManager struct {
	db     *sql.DB
	schema string

	// 可观测注入：透传给包级 Migrate/Verify（迁移指标的单一发射点）。
	logger *slog.Logger
	mp     metric.MeterProvider
	scope  string
}

func (m *pgSchemaManager) migrate(ctx context.Context) error {
	return Migrate(ctx, m.db, WithSchema(m.schema),
		WithLogger(m.logger), WithMeterProvider(m.mp), WithScopeName(m.scope))
}

func (m *pgSchemaManager) verify(ctx context.Context) (event.VerifyReport, error) {
	return Verify(ctx, m.db, WithSchema(m.schema),
		WithLogger(m.logger), WithMeterProvider(m.mp), WithScopeName(m.scope))
}

const (
	ensureInitialBackoff = 100 * time.Millisecond
	ensureMaxBackoff     = 30 * time.Second
)

// ensure 按迁移模式处理持久结构，并对失败做并发安全的负缓存：
// 瞬时错误（DB 不可用、锁等待超时）在指数退避窗口内直接返回同一错误，
// 窗口过后重试；永久配置错误（权限、定义冲突、不支持的模式）fail-fast，
// 不再重试。Verify 成功后同样缓存「首次检查通过」。
func (d *Driver) ensure(ctx context.Context) error {
	if d.initErr != nil {
		return d.initErr
	}
	d.ensureMu.Lock()
	defer d.ensureMu.Unlock()
	if d.ensured {
		return nil
	}
	if d.ensureErr != nil {
		if event.IsPermanentMigrationError(d.ensureErr) {
			return d.ensureErr
		}
		if d.now().Before(d.retryAt) {
			return d.ensureErr
		}
	}
	err := d.runEnsure(ctx)
	if err == nil {
		d.ensured = true
		d.ensureErr = nil
		d.retryBackoff = 0
		return nil
	}
	// 调用方取消/超时不是迁移结论：ctx 已取消时（含 DDL 执行中取消被驱动
	// 映射为 57014/连接关闭）不写负缓存、不推进退避。
	if ctx.Err() != nil {
		return err
	}
	d.ensureErr = err
	if event.IsPermanentMigrationError(err) {
		return err
	}
	if d.retryBackoff == 0 {
		d.retryBackoff = ensureInitialBackoff
	} else {
		d.retryBackoff *= 2
		if d.retryBackoff > ensureMaxBackoff {
			d.retryBackoff = ensureMaxBackoff
		}
	}
	d.retryAt = d.now().Add(d.retryBackoff)
	return err
}

func (d *Driver) runEnsure(ctx context.Context) error {
	switch d.mode {
	case event.MigrateCreate:
		return d.manager.migrate(ctx)
	case event.MigrateVerify:
		report, err := d.manager.verify(ctx)
		if err != nil {
			return err
		}
		if !report.OK() {
			return &event.VerifyError{Report: report}
		}
		return nil
	case event.MigrateNone:
		return nil
	default:
		return fmt.Errorf("postgrec: unsupported migrate mode %d: %w",
			int(d.mode), event.ErrMigrateModeUnsupported)
	}
}

// HeadPosition 广播基线锚点：该类型已提交事件的最大 Position，无该类型
// 事件时返回空串。单条语句快照（ADR 0006）；(type, position) 索引支撑即时求值。
func (d *Driver) HeadPosition(ctx context.Context, typ string) (string, error) {
	if err := d.ensure(ctx); err != nil {
		return "", err
	}
	var pos int64
	if err := d.db.QueryRowContext(ctx, fmt.Sprintf(
		`SELECT COALESCE(MAX(position), 0) FROM %s.event WHERE type = $1`, d.schema),
		typ).Scan(&pos); err != nil {
		return "", fmt.Errorf("postgrec: head position: %w", err)
	}
	if pos == 0 {
		return "", nil
	}
	return strconv.FormatInt(pos, 10), nil
}

// Append 写入事件：同 ID 首写为准、不覆盖不重投（幂等）；CoalesceKey 非
// 空时原子执行「置同键待消费前驱 superseded + 插入新行」（ADR 0014）。
// INSERT 语句与事务性 AppendTx 共用同一份定义（appendInsertSQL，ADR 0012）；
// 本后端不发跨实例唤醒信号（退化轮询，ADR 0013 §4）。返回取代行数（与
// 落库事实一致，供观测面计量）。
func (d *Driver) Append(ctx context.Context, e event.RawEnvelope) (event.AppendResult, error) {
	if err := d.ensure(ctx); err != nil {
		return event.AppendResult{}, err
	}
	meta, err := marshalMetadata(e.Metadata)
	if err != nil {
		return event.AppendResult{}, err
	}
	res, err := d.execAppend(ctx, d.db.QueryRowContext, e, meta)
	if err != nil {
		return event.AppendResult{}, fmt.Errorf("postgrec: append: %w", err)
	}
	d.lazyCleanup(ctx, time.Now())
	return res, nil
}

// Fetch 返回 position 严格大于 After 的已提交事件（升序，按 Limit 截断）；
// 延迟事件以 q.Now 判定到期，未到期行在单条读取内过滤（ADR 0013 §1）；
// 被取代行（superseded）不满足下推条件——广播水位直接越过（ADR 0014）。
// Limit<=0 返回 nil。
func (d *Driver) Fetch(ctx context.Context, q event.FetchQuery) ([]event.RawEnvelope, error) {
	if err := d.ensure(ctx); err != nil {
		return nil, err
	}
	if q.Limit <= 0 {
		return nil, nil
	}
	after := int64(0)
	if q.After != "" {
		var err error
		if after, err = strconv.ParseInt(q.After, 10, 64); err != nil {
			return nil, fmt.Errorf("postgrec: invalid position %q: %w", q.After, err)
		}
	}
	rows, err := d.db.QueryContext(ctx, fmt.Sprintf(`
SELECT id, type, payload, metadata, occurred_at, position, deliver_at, coalesce_key, partition_key, correlation_id, causation_id
FROM %s.event
WHERE type = $1 AND position > $2
  AND superseded_at IS NULL
  AND (deliver_at IS NULL OR deliver_at <= $3)
ORDER BY position ASC
LIMIT $4`, d.schema), q.Type, after, q.Now, q.Limit)
	if err != nil {
		return nil, fmt.Errorf("postgrec: fetch: %w", err)
	}
	defer rows.Close()
	return scanEnvelopes(rows)
}

type claimedRow struct {
	eventID  string
	count    int  // 认领后的 claim_count（已失败次数）
	takeover bool // 本次认领接管了过期租约（active 过期分支；retrying 重认领与无主首认不标记）
}

// Claim 原子认领至多 Limit 个租约：终态接管、CAS 抢租约与取回拼装在同一事务内完成。
// 接管与终态计数取自语句影响行数与认领标记，与落库事实一致（design.md §9.2）。
func (d *Driver) Claim(ctx context.Context, q event.ClaimQuery) (event.ClaimResult, error) {
	if err := d.ensure(ctx); err != nil {
		return event.ClaimResult{}, err
	}
	if q.Limit <= 0 {
		return event.ClaimResult{}, nil
	}
	leaseUntil := q.Now.Add(q.Lease)
	token := newToken()

	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return event.ClaimResult{}, fmt.Errorf("postgrec: claim tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// 1) 接管达重试上限的行：递增 claim_count、置 failed 终态、不再认领（ADR 0006）。
	//    failed_at 记录进入终态的时刻；接管路径没有本次处理错误，不写摘要。
	//    置终态的下推条件含「租约过期」，故认领侧终态必经接管路径。
	termRows, err := tx.QueryContext(ctx, fmt.Sprintf(`
UPDATE %s.event_claim c
SET claim_count = c.claim_count + 1, status = 'failed', lease_until = $3,
	next_eligible_at = '-infinity'::timestamptz, failed_at = $3
FROM %s.event e
WHERE c.event_id = e.id AND e.type = $1 AND c.consumer_type = $2
  AND c.status = 'active'
  AND c.lease_until <= $3 AND c.next_eligible_at <= $3
  AND c.claim_count + 1 >= $4
RETURNING c.event_id, c.claim_count`, d.schema, d.schema),
		q.Type, q.ConsumerType, q.Now, q.RetryLimit)
	if err != nil {
		return event.ClaimResult{}, fmt.Errorf("postgrec: claim terminal: %w", err)
	}
	type terminalRow struct {
		eventID string
		count   int
	}
	var terminals []terminalRow
	for termRows.Next() {
		var tr terminalRow
		if err := termRows.Scan(&tr.eventID, &tr.count); err != nil {
			termRows.Close()
			return event.ClaimResult{}, fmt.Errorf("postgrec: claim terminal scan: %w", err)
		}
		terminals = append(terminals, tr)
	}
	termRows.Close()
	if err := termRows.Err(); err != nil {
		return event.ClaimResult{}, fmt.Errorf("postgrec: claim terminal rows: %w", err)
	}
	terminalFailed := len(terminals)

	// 2) 原子认领：两段化拾取（分区公平，ADR 0016）。ranked 在无锁窗口内
	//    计算分区内位次——位次按「同区未终态、未取代的本身份在途（active/
	//    retrying 任意资格）与可认领行」计数，洪泛区的在途工作使其后继行
	//    退位，其他键队首（rank-1）优先；无键行各自独立成区（PARTITION BY
	//    键值 + 空键行的 id，避免 NULL 键被 GROUP 到单一分区而误节流），
	//    全表无键时全部 rank-1、行为与 position FIFO 一致（退化等价）。
	//    picked 在加锁窗口内重查可认领资格与 superseded_at（秩计算与加锁
	//    两段之间认领态可能变化：认领态竞态由 takeover/reclaim 的条件守卫
	//    兜底，被合并取代的行必须在此排除），按 (rn, position) 升序取限额，
	//    FOR UPDATE SKIP LOCKED 保持跨实例互斥。延迟事件按 q.Now 判定到期
	//    （ADR 0013 §1）。无主 / retrying 重认领走 INSERT（接管不计入——
	//    Fail 时已计入，ADR 0006），active 过期租约走 UPDATE 接管（计入
	//    重试）。迟到 Fail 竞态边界见 ADR 0011。
	rows, err := tx.QueryContext(ctx, fmt.Sprintf(`
WITH ranked AS (
	SELECT e.id AS event_id,
	       ROW_NUMBER() OVER (
	         PARTITION BY e.partition_key,
	                      CASE WHEN e.partition_key IS NULL THEN e.id END
	         ORDER BY e.position ASC) AS rn
	FROM %s.event e
	LEFT JOIN %s.event_claim c
	       ON c.event_id = e.id AND c.consumer_type = $2
	WHERE e.type = $1
	  AND e.superseded_at IS NULL
	  AND (e.deliver_at IS NULL OR e.deliver_at <= $3)
	  AND (c.event_id IS NULL OR c.status IN ('active', 'retrying'))
),
picked AS (
	SELECT e.id, c.status
	FROM %s.event e
	JOIN ranked r ON r.event_id = e.id
	LEFT JOIN %s.event_claim c
	       ON c.event_id = e.id AND c.consumer_type = $2
	WHERE e.superseded_at IS NULL
	  AND (e.deliver_at IS NULL OR e.deliver_at <= $3)
	  AND (
	        c.event_id IS NULL
	     OR (c.status = 'active' AND c.lease_until <= $3 AND c.next_eligible_at <= $3)
	     OR (c.status = 'retrying' AND c.next_eligible_at <= $3)
	  )
	ORDER BY r.rn ASC, e.position ASC
	LIMIT $4
	FOR UPDATE OF e SKIP LOCKED
),
takeover AS (
	UPDATE %s.event_claim c
	SET lease_token      = $5,
	    lease_until      = $6,
	    status           = 'active',
	    next_eligible_at = '-infinity'::timestamptz,
	    claim_count      = c.claim_count + 1  -- 接管：前任失去租约计一次失败
	FROM picked p
	WHERE c.event_id = p.id AND c.consumer_type = $2 AND p.status = 'active'
	  AND c.status = 'active' AND c.lease_until <= $3 AND c.next_eligible_at <= $3
	RETURNING c.event_id, c.claim_count, TRUE AS takeover
),
reclaim AS (
	INSERT INTO %s.event_claim
		(event_id, consumer_type, lease_token, lease_until, claim_count, status, next_eligible_at)
	SELECT p.id, $2, $5, $6, 0, 'active', '-infinity'::timestamptz
	FROM picked p
	WHERE p.status IS NULL OR p.status = 'retrying'
	ON CONFLICT (event_id, consumer_type) DO UPDATE
		SET lease_token      = $5,
		    lease_until      = $6,
		    status           = 'active',
		    next_eligible_at = '-infinity'::timestamptz,
		    claim_count      = %s.event_claim.claim_count  -- retrying 重认领：Fail 时已计入
		WHERE %s.event_claim.status = 'retrying'
		  AND %s.event_claim.next_eligible_at <= $3
	RETURNING event_id, claim_count, FALSE AS takeover
)
SELECT event_id, claim_count, takeover FROM takeover
UNION ALL
SELECT event_id, claim_count, takeover FROM reclaim
`, d.schema, d.schema, d.schema, d.schema, d.schema, d.schema, d.schema, d.schema, d.schema),
		q.Type, q.ConsumerType, q.Now, q.Limit, token, leaseUntil)
	if err != nil {
		return event.ClaimResult{}, fmt.Errorf("postgrec: claim: %w", err)
	}
	var claimed []claimedRow
	for rows.Next() {
		var c claimedRow
		if err = rows.Scan(&c.eventID, &c.count, &c.takeover); err != nil {
			rows.Close()
			return event.ClaimResult{}, fmt.Errorf("postgrec: claim scan: %w", err)
		}
		claimed = append(claimed, c)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return event.ClaimResult{}, fmt.Errorf("postgrec: claim rows: %w", err)
	}

	// 3) 取回信封拼回。批次内顺序不承诺（契约仅约束 Fetch 升序）：
	//    claimed 来自 RETURNING，顺序无保证。
	byID := make(map[string]event.RawEnvelope, len(claimed)+len(terminals))
	if len(claimed) > 0 || len(terminals) > 0 {
		ids := make([]string, 0, len(claimed)+len(terminals))
		for _, c := range claimed {
			ids = append(ids, c.eventID)
		}
		for _, tr := range terminals {
			ids = append(ids, tr.eventID)
		}
		envs, err := fetchByIDInTx(ctx, tx, d.schema, ids)
		if err != nil {
			return event.ClaimResult{}, err
		}
		for _, e := range envs {
			byID[e.ID] = e
		}
	}
	if err = tx.Commit(); err != nil {
		return event.ClaimResult{}, fmt.Errorf("postgrec: claim commit: %w", err)
	}

	// 4) 汇总：接管计数覆盖发放（takeover 标记）与终态（步骤 1 影响行数）
	//    两条路径；终态接管同时计入两者。
	leases := make([]event.Lease, 0, len(claimed))
	grantedTakeovers := 0
	for _, c := range claimed {
		env, ok := byID[c.eventID]
		if !ok {
			return event.ClaimResult{}, fmt.Errorf("postgrec: claimed event %s not found", c.eventID)
		}
		if c.takeover {
			grantedTakeovers++
		}
		leases = append(leases, event.Lease{
			Envelope:     env,
			ConsumerType: q.ConsumerType,
			LeaseToken:   token,
			LeaseUntil:   leaseUntil,
			Attempts:     c.count + 1, // 含本次认领
		})
	}
	var terminalFailedEvents []event.DeadLetterEvent
	if len(terminals) > 0 {
		terminalFailedEvents = make([]event.DeadLetterEvent, 0, len(terminals))
		for _, tr := range terminals {
			env, ok := byID[tr.eventID]
			if !ok {
				return event.ClaimResult{}, fmt.Errorf("postgrec: terminal failed event %s not found", tr.eventID)
			}
			terminalFailedEvents = append(terminalFailedEvents, event.DeadLetterEvent{
				Envelope:     env,
				ConsumerType: q.ConsumerType,
				Reason:       event.DeadLetterReasonLeaseExpired,
				Attempts:     tr.count,
				FailedAt:     q.Now,
			})
		}
	}
	return event.ClaimResult{
		Leases:               leases,
		Takeovers:            terminalFailed + grantedTakeovers,
		TerminalFailed:       terminalFailed,
		TerminalFailedEvents: terminalFailedEvents,
	}, nil
}

// fetchByIDInTx 按 ID 列表取回信封（结果以 map 返回，行序无意义）。
// database/sql 无数组绑定，用动态 IN 参数（driver 无关）。
func fetchByIDInTx(ctx context.Context, tx *sql.Tx, schema string, ids []string) (map[string]event.RawEnvelope, error) {
	var sb strings.Builder
	fmt.Fprintf(&sb, `SELECT id, type, payload, metadata, occurred_at, position, deliver_at, coalesce_key, partition_key, correlation_id, causation_id FROM %s.event WHERE id IN (`, schema)
	args := make([]any, 0, len(ids))
	for i, id := range ids {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "$%d", i+1)
		args = append(args, id)
	}
	sb.WriteString(`) ORDER BY position ASC`)
	rows, err := tx.QueryContext(ctx, sb.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("postgrec: claim fetch: %w", err)
	}
	defer rows.Close()
	envs, err := scanEnvelopes(rows)
	if err != nil {
		return nil, err
	}
	out := make(map[string]event.RawEnvelope, len(envs))
	for _, e := range envs {
		out[e.ID] = e
	}
	return out, nil
}

// Heartbeat CAS 续租：仅属主凭证匹配且租约未过期时生效，不命中静默返回 nil。
func (d *Driver) Heartbeat(ctx context.Context, h event.HeartbeatRequest) error {
	if err := d.ensure(ctx); err != nil {
		return err
	}
	_, err := d.db.ExecContext(ctx, fmt.Sprintf(`
UPDATE %s.event_claim SET lease_until = $4
WHERE event_id = $1 AND consumer_type = $2 AND lease_token = $3
  AND status = 'active' AND lease_until > $5`, d.schema),
		h.EventID, h.ConsumerType, h.LeaseToken, h.Now.Add(h.Extend), h.Now)
	if err != nil {
		return fmt.Errorf("postgrec: heartbeat: %w", err)
	}
	return nil
}

// Complete CAS 置 done：幂等、不可逆，迟到的 Complete 静默不生效（ADR 0006）。
func (d *Driver) Complete(ctx context.Context, c event.CompleteRequest) error {
	if err := d.ensure(ctx); err != nil {
		return err
	}
	_, err := d.db.ExecContext(ctx, fmt.Sprintf(`
UPDATE %s.event_claim SET status = 'done', lease_until = $4
WHERE event_id = $1 AND consumer_type = $2 AND lease_token = $3
  AND status = 'active'`, d.schema),
		c.EventID, c.ConsumerType, c.LeaseToken, c.Now)
	if err != nil {
		return fmt.Errorf("postgrec: complete: %w", err)
	}
	return nil
}

// Fail 记失败：递增计数、退避调度与终态判定在单事务内原子完成
// （ADR 0006）；行锁 + CAS 谓词保证仅属主凭证匹配时生效。仅当本次 Fail
// 使行进入 failed 终态时写入错误摘要与终态时刻：摘要经
// event.SanitizeErrorSummary 清洗（截断 4 KiB、去控制字符、不落堆栈），
// 空串视为未提供（NULL）；重试中（retrying）与迟到的 Fail 均不写。
func (d *Driver) Fail(ctx context.Context, f event.FailRequest) (event.FailResult, error) {
	if err := d.ensure(ctx); err != nil {
		return event.FailResult{}, err
	}
	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return event.FailResult{}, fmt.Errorf("postgrec: fail tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// 属主 CAS 锁行并读取当前失败计数。
	var count int
	err = tx.QueryRowContext(ctx, fmt.Sprintf(`
SELECT claim_count FROM %s.event_claim
WHERE event_id = $1 AND consumer_type = $2 AND lease_token = $3
  AND status = 'active'
FOR UPDATE`, d.schema), f.EventID, f.ConsumerType, f.LeaseToken).Scan(&count)
	if errors.Is(err, sql.ErrNoRows) {
		return event.FailResult{}, nil // 迟到的 Fail 不递增、不写摘要、不污染新属主状态（静默）
	}
	if err != nil {
		return event.FailResult{}, fmt.Errorf("postgrec: fail scan: %w", err)
	}

	count++
	terminal := count >= f.RetryLimit
	if terminal {
		var lastErr any
		if summary := event.SanitizeErrorSummary(f.Error); summary != "" {
			lastErr = summary
		}
		_, err = tx.ExecContext(ctx, fmt.Sprintf(`
UPDATE %s.event_claim SET claim_count = $4, status = 'failed',
	lease_until = $5, next_eligible_at = '-infinity'::timestamptz,
	last_error = $6, failed_at = $7
WHERE event_id = $1 AND consumer_type = $2 AND lease_token = $3`, d.schema),
			f.EventID, f.ConsumerType, f.LeaseToken, count, f.Now, lastErr, f.Now)
	} else {
		_, err = tx.ExecContext(ctx, fmt.Sprintf(`
UPDATE %s.event_claim SET claim_count = $4, status = 'retrying',
	lease_until = $5, next_eligible_at = $6
WHERE event_id = $1 AND consumer_type = $2 AND lease_token = $3`, d.schema),
			f.EventID, f.ConsumerType, f.LeaseToken, count,
			f.Now, f.Now.Add(f.Backoff.Next(count))) // 首次失败 = 1
	}
	if err != nil {
		return event.FailResult{}, fmt.Errorf("postgrec: fail update: %w", err)
	}
	if err = tx.Commit(); err != nil {
		return event.FailResult{}, fmt.Errorf("postgrec: fail commit: %w", err)
	}
	return event.FailResult{TerminalFailed: terminal}, nil
}

// lazyCleanup 惰性清理：超保留窗口且无活跃租约的行（无论终态与否）均可
// 清理；认领记录经 FK ON DELETE CASCADE 一并清理（design.md §5.2）。
// 保留窗口自「可投递时刻」起算（COALESCE(deliver_at, occurred_at)，
// ADR 0013 §1）——延迟行不因「等待投递」被清理，零值行口径不变。
// 内部簿记用墙钟，不参与契约语义。
func (d *Driver) lazyCleanup(ctx context.Context, now time.Time) {
	d.cleanupMu.Lock()
	defer d.cleanupMu.Unlock()
	if !d.lastCleanup.IsZero() && now.Sub(d.lastCleanup) < max(d.retention/4, 50*time.Millisecond) {
		return
	}
	d.lastCleanup = now
	cutoff := now.Add(-d.retention)
	_, _ = d.db.ExecContext(ctx, fmt.Sprintf(`
DELETE FROM %s.event e
WHERE COALESCE(e.deliver_at, e.occurred_at) < $1
  AND NOT EXISTS (
	SELECT 1 FROM %s.event_claim c
	WHERE c.event_id = e.id AND c.status = 'active' AND c.lease_until > $2
)`, d.schema, d.schema), cutoff, now) // 失败静默：清理不影响主语义
}

// ---- helpers ----

func marshalMetadata(meta map[string]string) (string, error) {
	if meta == nil {
		return "{}", nil
	}
	b, err := json.Marshal(meta)
	if err != nil {
		return "", fmt.Errorf("postgrec: marshal metadata: %w", err)
	}
	return string(b), nil
}

func scanEnvelopes(rows *sql.Rows) ([]event.RawEnvelope, error) {
	var out []event.RawEnvelope
	for rows.Next() {
		var e event.RawEnvelope
		var meta []byte
		var pos int64
		var deliverAt sql.NullTime       // NULL = 立即可投递（零值）
		var coalesceKey sql.NullString   // NULL = 未设置（空串）
		var partitionKey sql.NullString  // NULL = 未设置（空串）
		var correlationID sql.NullString // NULL = 未设置（空串，ADR 0018）
		var causationID sql.NullString   // NULL = 未设置（空串，ADR 0018）
		if err := rows.Scan(&e.ID, &e.Type, &e.Payload, &meta, &e.OccurredAt, &pos, &deliverAt, &coalesceKey, &partitionKey, &correlationID, &causationID); err != nil {
			return nil, fmt.Errorf("postgrec: scan envelope: %w", err)
		}
		e.Position = strconv.FormatInt(pos, 10)
		if deliverAt.Valid {
			e.DeliverAt = deliverAt.Time
		}
		if coalesceKey.Valid {
			e.CoalesceKey = coalesceKey.String
		}
		if partitionKey.Valid {
			e.PartitionKey = partitionKey.String
		}
		if correlationID.Valid {
			e.CorrelationID = correlationID.String
		}
		if causationID.Valid {
			e.CausationID = causationID.String
		}
		if len(meta) > 0 {
			if err := json.Unmarshal(meta, &e.Metadata); err != nil {
				return nil, fmt.Errorf("postgrec: unmarshal metadata: %w", err)
			}
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgrec: scan rows: %w", err)
	}
	return out, nil
}

func newToken() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
