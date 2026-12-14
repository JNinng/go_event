package inmem_test

import (
	"testing"
	"time"

	"github.com/jninng/go_event"
	"github.com/jninng/go_event/eventtest"
	"github.com/jninng/go_event/eventtest/inmem"
)

// 进程内 Driver 无持久结构：迁移模式固定为 no-op，不参与 RunMigrationSuite
// 的建表用例，这里固定其 no-op 语义。
func TestInmemMigrationNoop(t *testing.T) {
	t.Run("Capabilities_Declared_ZeroValue", func(t *testing.T) {
		cap := inmem.Capabilities()
		if cap.Atomicity != event.DDLAtomicNone {
			t.Fatalf("Atomicity = %v, want DDLAtomicNone", cap.Atomicity)
		}
		if cap.Lock != event.LockNone {
			t.Fatalf("Lock = %v, want LockNone", cap.Lock)
		}
		if cap.ImplicitCommit || cap.NonTransactionalSteps {
			t.Fatalf("capabilities = %+v, want zero-value no-op declaration", cap)
		}
	})
	t.Run("Empty_Migrate_ReturnsNil", func(t *testing.T) {
		if err := inmem.Migrate(t.Context()); err != nil {
			t.Fatalf("Migrate = %v, want nil", err)
		}
	})
	t.Run("Empty_Verify_ReportsOK", func(t *testing.T) {
		report, err := inmem.Verify(t.Context())
		if err != nil {
			t.Fatalf("Verify = %v, want nil", err)
		}
		if !report.OK() {
			t.Fatalf("Verify issues = %+v, want empty", report.Issues)
		}
	})
	t.Run("ExistingData_MigrateAndVerify_NoStateChange", func(t *testing.T) {
		drv := inmem.New()
		env := event.RawEnvelope{
			ID: "noop-1", Type: "noop", Payload: []byte(`{}`), OccurredAt: time.Now(),
		}
		if _, err := drv.Append(t.Context(), env); err != nil {
			t.Fatalf("append: %v", err)
		}
		if err := inmem.Migrate(t.Context()); err != nil {
			t.Fatalf("Migrate = %v, want nil", err)
		}
		if _, err := inmem.Verify(t.Context()); err != nil {
			t.Fatalf("Verify = %v, want nil", err)
		}
		batch, err := drv.Fetch(t.Context(), event.FetchQuery{Type: "noop", Limit: 10})
		if err != nil {
			t.Fatalf("fetch: %v", err)
		}
		if len(batch) != 1 || batch[0].ID != env.ID {
			t.Fatalf("migration no-op changed state: %+v", batch)
		}
	})
}

// inmem Driver 必须全过契约套件（语义即测试，design.md §9.1）。
func TestInmemContractSuite(t *testing.T) {
	eventtest.RunSuite(t, inmem.New())
}

// 延迟事件契约（deliver_at 定时投递，ADR 0013 §1）：inmem 在内存模拟同一
// 到期判据，契约套件全过。
func TestInmemDelayedDeliverySuite(t *testing.T) {
	eventtest.RunDelayedDeliverySuite(t, inmem.New())
}

// 分区公平认领契约（拾取按（分区内位次, position）交错，ADR 0016）：inmem
// 在内存按同一秩语义排序，契约套件全过。
func TestInmemPartitionFairnessSuite(t *testing.T) {
	eventtest.RunPartitionFairnessSuite(t, inmem.New())
}

// 事件链契约（correlation_id / causation_id 纯透传，ADR 0018）：inmem 原
// 样随信封往返，契约套件全过。
func TestInmemEventChainSuite(t *testing.T) {
	eventtest.RunEventChainSuite(t, inmem.New())
}

// Inspector 查询面契约：inmem 原生实现（可选能力按类型断言探测，ADR 0005）。
func TestInmemInspectorSuite(t *testing.T) {
	eventtest.RunInspectorSuite(t, inmem.New())
}

// Admin 管理面重放契约：写路径由独立 Admin 承载（NewAdmin 构造，与 Driver
// 共享同一份内存状态，不挂 Driver 类型）。互斥锁等待缩短为 300ms（套件
// 的锁超时用例不需要真实等待上限）。
func TestInmemAdminReplaySuite(t *testing.T) {
	d := inmem.New()
	eventtest.RunAdminReplaySuite(t, d,
		inmem.NewAdmin(d, inmem.WithAdminLockWait(300*time.Millisecond)))
}

// Store 组合对象三面同源契约（便利构造，非能力面）：NewStore 构造的三面
// 共享同一份内存状态——Driver 落库事实对 Inspector 可见、Admin 重放对
// Driver 生效。各面完整语义仍由上述三套件约束，此处不重复。
func TestInmemStoreSuite(t *testing.T) {
	st := inmem.NewStore()
	eventtest.RunStoreSuite(t, st.Driver, st.Inspector, st.Admin)
}

// 事务性入队契约（outbox 可选面，ADR 0012）：inmem 提供最小缓冲事务
// 模拟，契约套件经 TxSession 适配统一跑，无需按后端能力门控。
func TestInmemTransactionalAppendSuite(t *testing.T) {
	d := inmem.New()
	ta := inmem.NewTransactionalAppender(d)
	eventtest.RunTransactionalAppendSuite(t, d, func(t *testing.T) eventtest.TxSession {
		tx, err := ta.BeginTx(t.Context())
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		return &inmemTxSession{ta: ta, tx: tx}
	})
}

// 合并投递契约（同键最新一次消费，ADR 0014）：inmem 在内存模拟同一取代
// 与下推排除口径，契约套件全过。工厂按用例返回配置保留窗口的全新 Driver
// （保留期清理用例构造超窗行）；beginTx 与传入 driver 同源绑定事务会话。
func TestInmemCoalescingSuite(t *testing.T) {
	eventtest.RunCoalescingSuite(t,
		func(t *testing.T) event.Driver {
			return inmem.New(inmem.WithRetention(2 * time.Second))
		},
		func(t *testing.T, d event.Driver) eventtest.TxSession {
			ta := inmem.NewTransactionalAppender(d)
			tx, err := ta.BeginTx(t.Context())
			if err != nil {
				t.Fatalf("begin tx: %v", err)
			}
			return &inmemTxSession{ta: ta, tx: tx}
		})
}

// inmemTxSession 把 TransactionalAppender 的缓冲事务适配成套件 TxSession。
type inmemTxSession struct {
	ta *inmem.TransactionalAppender
	tx *inmem.Tx
}

func (s *inmemTxSession) AppendTx(t *testing.T, e event.RawEnvelope) {
	t.Helper()
	if err := s.ta.AppendTx(t.Context(), s.tx, e); err != nil {
		t.Fatalf("append tx: %v", err)
	}
}

func (s *inmemTxSession) Commit(t *testing.T) {
	t.Helper()
	if err := s.tx.Commit(); err != nil {
		t.Fatalf("commit tx: %v", err)
	}
}

func (s *inmemTxSession) Rollback(t *testing.T) {
	t.Helper()
	if err := s.tx.Rollback(); err != nil {
		t.Fatalf("rollback tx: %v", err)
	}
}

// NewTransactionalAppender 传入非本包构造的 Driver 视为装配错误（panic，
// 与 NewAdmin 同义）。
func TestForeignDriver_NewTransactionalAppender_Panics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("NewTransactionalAppender with a foreign driver must panic")
		}
	}()
	_ = inmem.NewTransactionalAppender(struct{ event.Driver }{})
}

// Tx 公开错误契约（docs/api.md §4）：nil 事务、非本 appender 开启的事务、
// 已终结事务再操作三类错误路径显式断言。每子用例独立 Driver（隔离性）。
func TestInmemTxSession_ErrorContract(t *testing.T) {
	envelope := func(id string) event.RawEnvelope {
		return event.RawEnvelope{
			ID: id, Type: "txerr", Payload: []byte(`{}`), OccurredAt: time.Now(),
		}
	}
	fresh := func(t *testing.T) (*inmem.TransactionalAppender, event.Driver) {
		t.Helper()
		d := inmem.New()
		return inmem.NewTransactionalAppender(d), d
	}

	t.Run("NilTx_AppendTx_ReturnsError", func(t *testing.T) {
		ta, _ := fresh(t)
		if err := ta.AppendTx(t.Context(), nil, envelope("nil-tx")); err == nil {
			t.Fatal("AppendTx with a nil tx must return an error")
		}
	})
	t.Run("ForeignAppenderTx_AppendTx_ReturnsError", func(t *testing.T) {
		ta, _ := fresh(t)
		other := inmem.NewTransactionalAppender(inmem.New())
		tx2, err := other.BeginTx(t.Context())
		if err != nil {
			t.Fatalf("begin foreign tx: %v", err)
		}
		if err := ta.AppendTx(t.Context(), tx2, envelope("foreign-tx")); err == nil {
			t.Fatal("AppendTx with a transaction opened by another appender must return an error")
		}
	})
	t.Run("CommittedTx_AppendTxAgain_ReturnsError", func(t *testing.T) {
		ta, _ := fresh(t)
		tx, err := ta.BeginTx(t.Context())
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit: %v", err)
		}
		if err := ta.AppendTx(t.Context(), tx, envelope("post-commit")); err == nil {
			t.Fatal("AppendTx on a committed tx must return an error")
		}
	})
	t.Run("CommittedTx_CommitAgain_ReturnsError", func(t *testing.T) {
		ta, _ := fresh(t)
		tx, err := ta.BeginTx(t.Context())
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit: %v", err)
		}
		if err := tx.Commit(); err == nil {
			t.Fatal("double commit must return an error")
		}
	})
	t.Run("CommittedTx_Rollback_ReturnsError", func(t *testing.T) {
		ta, _ := fresh(t)
		tx, err := ta.BeginTx(t.Context())
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit: %v", err)
		}
		if err := tx.Rollback(); err == nil {
			t.Fatal("rollback after commit must return an error")
		}
	})
	t.Run("RolledBackTx_AppendTxAgain_ReturnsError", func(t *testing.T) {
		ta, _ := fresh(t)
		tx, err := ta.BeginTx(t.Context())
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatalf("rollback: %v", err)
		}
		if err := ta.AppendTx(t.Context(), tx, envelope("post-rollback")); err == nil {
			t.Fatal("AppendTx on a rolled-back tx must return an error")
		}
	})
	t.Run("RolledBackTx_Commit_ReturnsError", func(t *testing.T) {
		ta, _ := fresh(t)
		tx, err := ta.BeginTx(t.Context())
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatalf("rollback: %v", err)
		}
		if err := tx.Commit(); err == nil {
			t.Fatal("commit after rollback must return an error")
		}
	})
	t.Run("RolledBackTx_RollbackAgain_ReturnsError", func(t *testing.T) {
		ta, _ := fresh(t)
		tx, err := ta.BeginTx(t.Context())
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatalf("rollback: %v", err)
		}
		if err := tx.Rollback(); err == nil {
			t.Fatal("double rollback must return an error")
		}
	})
}

// NewAdmin 传入非本包构造的 Driver 视为装配错误（panic）。
func TestForeignDriver_NewAdmin_Panics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("NewAdmin with a foreign driver must panic")
		}
	}()
	_ = inmem.NewAdmin(struct{ event.Driver }{})
}

// 保留窗口惰性清理契约：每用例独立的短窗口全新 Driver（design.md §5.2）。
func TestInmemRetentionSuite(t *testing.T) {
	eventtest.RunRetentionSuite(t, func(t *testing.T) event.Driver {
		return inmem.New(inmem.WithRetention(2 * time.Second))
	})
}
