# ADR 0017: Dead-Letter 处置钩子

- 状态：已接受
- 日期：2026-12-01
- 关联：`docs/design.md` §5.3 / §9.2、ADR 0006、ADR 0009、ADR 0011

## 背景

认领消费中事件进入 `failed` 终态存在两条路径：
1. **显式失败（`Driver.Fail`）**：handler 返回错误或 panic，重试计数递增后达到 `RetryLimit`；
2. **过期接管（`Driver.Claim`）**：前任实例崩溃、停机放弃租约或超时停止续租，后任在 `Claim` 内接管时发现 `claim_count + 1 >= RetryLimit`，直接置 `failed` 终态。

此前：
- `Driver.Fail` 仅返回 `error`，CAS 未命中（迟到的 Fail）也静默返回 `nil`，Runner 无法区分「真实翻转至 `failed`」与「迟到 Fail」，直接凭 `LastAttempt` 触发会产生误报。
- `Driver.Claim` 仅返回计数 `ClaimResult.TerminalFailed`，Runner 无法获知被接管置终态的具体事件明细。
- 业务若需实时告警、转发外部 DLQ 或触发补偿，只能轮询 `Inspector.FailedEvents`。

## 决策

1. **补齐 `Driver` 落库事实返回**：
   - `Driver.Fail(ctx, FailRequest) (FailResult, error)`：`FailResult.TerminalFailed` 仅在本次属主 CAS 命中并使行翻转至 `failed` 终态时为 `true`；转 `retrying` 或 CAS 未命中均为 `false`。
   - `ClaimResult.TerminalFailedEvents []DeadLetterEvent`：与 `TerminalFailed` 计数长度一致，在 `Claim` 接管置 `failed` 时带回完整 `DeadLetterEvent`（含 `RawEnvelope`、`ConsumerType`、`Reason: DeadLetterReasonLeaseExpired`、`Attempts`、`FailedAt`）；同时统一各后端在接管终态时递增 `claim_count`。
2. **提供独立 Runner 级处置钩子而非塞入 `Observer`**：
   - 新增 `DeadLetterHandler func(ctx context.Context, e DeadLetterEvent) error` 与 `WithDeadLetterHandler(h DeadLetterHandler) RunnerOption`。
   - 不复用于 `Observer`：`Observer` 契约要求同步、微秒级、无 `ctx`、无返回值，不适合承载网络 I/O（发告警、写外部 DLQ 等）。
3. **执行与容错语义**：
   - 钩子在独立 goroutine 中执行，不阻塞 `pollClaim` 轮询循环，也不占用订阅并发槽位 `s.sem`，同时纳入 `Runner.wg` 受 `Runner.Stop(ctx)` 优雅等待。
   - 内部 `recover()` panic 并记录 `slog.Error` 日志，返回错误仅记日志、不重试、不影响主链路。
   - 明确 **best-effort / at-most-once** 语义：钩子触发与 DB 落库非同一事务，进程在落库后钩子执行前崩溃可能漏触发，终态兜底仍以 `Inspector.FailedEvents` 为准。

## 后果

- 正面：同时覆盖 `handler_failed` 与 `lease_expired` 两条终态路径，消除 CAS 未命中误报，业务可直接获取完整信封与失败摘要进行实时处置。
- 权衡：`Driver.Fail` 返回值由 `error` 变更为 `(FailResult, error)`，属 0.x 阶段 `Driver` 接口破坏性变更；所有内置后端（`inmem`、`pgxc`、`postgrec`）与 `eventtest` 契约套件已同步更新。
