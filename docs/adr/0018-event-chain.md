# ADR 0018: 事件链——correlation_id / causation_id 纯透传与便捷派生

- 状态：已接受
- 日期：2026-12-14

## 背景

事件库的追踪主键只有事件 ID（幂等去重与全链路追踪的主键，design.md §4）
与自由元数据块（Metadata，透传不解释）。两者都回答不了业务链问题：一次
业务操作沿处理链派生出一族事件（订单创建 → 支付指令 → 履约任务 → …），
排查时无法回答「这条事件属于哪条业务链」「它由哪条事件直接引起」。传统
解法是事件溯源生态的两个标准字段：`correlation_id`（一条业务链的全部事
件共享同一标识）与 `causation_id`（直接导致本事件的前因事件 ID）——前
者把链拉成平面集合（族），后者把链拉成因果树（父子边）。设计文档 §9.3
将其列为 P2 扩展能力（面扩张），本项目契约面已成熟（§9.4 前置条件满足），
本 ADR 定口径。

既有先例与约束：信封可选字段形态（ADR 0013 延迟事件、ADR 0014 合并键、
ADR 0016 分区键——无独立能力面、全后端同形实现、expand-only 加列）、
需求条件下推与无状态下推（ADR 0004——字段不得引入拾取/水位状态）、
能力分级框架（ADR 0005——核心语义须原生或模拟）、显式依赖注入
（design.md §4——无包级可变状态、无隐式上下文）。

## 决策

### 1. 信封可选字段 `CorrelationID` / `CausationID`：纯透传

- **承载形态**：core 不新增接口面——事件链是既有信封上的两个可选字段
  （ADR 0013/0014/0016 先例）。`RawEnvelope` / `Envelope` 增加
  `CorrelationID` / `CausationID`；发布侧经 `WithCorrelationID(corr)` /
  `WithCausationID(caus)` 设置，事务性入队直填 `RawEnvelope` 同名字段。
  空串 = 未设置（后端落库 NULL），后端原样落库透传、不解释语义。
- **语义约定**：`CorrelationID` 是链 ID——同一条业务链上的事件族共享同
  一值；`CausationID` 是直接前因的标识——指向引发本事件的那条事件。链
  根约定：根事件自身不设置 `CorrelationID`（空），链根 = 链上事件的
  `CorrelationID` 所指（即根事件 ID）；链上首个传播事件起，
  `CorrelationID` 即链根 ID。
- **引用域：任意字符串、不校验（否决备选：限定本库事件 ID 并校验存在
  性）**——字段是标注不是外键：允许指向外部系统消息 ID（跨系统链路、
  异构网关入口），库不做存在性校验；限定本库 ID 会卡住跨后端 / 外部链
  路 / outbox 半事务场景，且必须回答「被引用行过保留期清理后怎么办」
  （答案只能是放弃校验，绕一圈回到本决策）。随之写进契约的边界：
  **`CausationID` 不保证可解引用**——被指事件可能已按保留期清理，字段
  永远只是标注。
- **机制零耦合**：两字段不参与 Append / Fetch / Claim / HeadPosition 任
  一语义，不参与保留期清理判定，不进拾取条件、不建索引、不进观测面
  （沿用既有指标与 Observer，无新事件类型）。广播与认领两路消费同形透
  传（`wrapHandler` 回填 `Envelope` 字段）。库对字段「只声明、不解释」
  ——不做路由、去重、排序、查询。
- **否决备选：经 Metadata map 传播**——Metadata 是无契约的透传块（后端
  原样存储、不解释语义）：键名无约束（`correlation_id` / `trace_id` /
  自造名并存，无法形成库级口径）、后端不落列（无法被后续查询 / 观测统
  一消费）、类型系统不参与（拼错键名静默断链）。类型化字段让链路成为
  契约而非约定。

### 2. 便捷派生工具：`Chain` 值 + `Envelope.Chain()` + `WithChain`

手工传播（Handler 再发布时自行复制字段）是默认形态，但两个字段的派生
规则（causation=父 ID、链根继承与降级）不该让每个使用方重写。core 提供
三个一组的纯函数工具，无隐式状态：

- **`Chain` 值类型**：`Chain struct { CorrelationID, CausationID string }`
  ——一次派生结果的载体，可跨进程携带（序列化友好，两字段即契约全貌）。
- **`Envelope[T].Chain() Chain`**：以本事件为直接前因派生子事件链路值，
  纯函数、不落库不校验：
  - `CausationID = parent.ID`；
  - `CorrelationID = parent.CorrelationID`（父已设链即继承）；
  - 父未设链（`parent.CorrelationID == ""`）时 = `parent.ID`——父事件成
    为新链根（链根降级规则：任何未入链事件被消费再发布，即开启新链）。
- **`WithChain(c Chain) PublishOption`**：把派生值声明为发布选项，等价
  同时设置两字段。与 `WithCorrelationID` / `WithCausationID` 同字段按选
  项顺序后设覆盖先设；零值 `Chain`（两字段皆空）= 两者皆未设置。
- **用法**：广播 / 认领 Handler 内一行完成传播——

  ```go
  evB.SubscribeClaim(runner, func(ctx context.Context, e event.Envelope[B]) error {
      return event.Publish(ctx, publisher, evC, payloadC, event.WithChain(e.Chain()))
  })
  ```

  事务性入队无选项形态，直填字段：`raw.CorrelationID` / `raw.CausationID`
  取 `Chain` 值两字段即可。
- **跨进程断链面**：A 服务消费后经 RPC 调 B 服务、由 B 再发布的场景，
  调用方自行把 `Chain` 两字段随请求传输，B 侧经 `WithChain`（或
  `WithCorrelationID` / `WithCausationID`）显式重建——工具不覆盖 RPC 场
  景，否则又回到隐式上下文（见下条否决备选）。
- **否决备选：Runner / Publisher 自动传播**（消费上下文内发布时自动盖
  causation、继承 correlation）——需要向 Publisher 注入消费上下文（发布
  入口携带隐式状态，违反显式依赖注入），Handler 内批量再发布的因果归属
  无一致语义，跨进程断链后静默错链难排查。工具形态把传播成本降为一行
  选项，同时保持发布入口无状态。

### 3. 不做查询面

- `Inspector` 不加链字段过滤、不建索引（沿 ADR 0016 先例：非过滤谓词
  不建索引；纯透传定位，查询面是独立扩张）。按链排查先经业务侧存储或
  日志聚合（字段已随信封可观测）。
- 后续真有「按 correlation_id 查事件族 / 回溯因果树」需求时，另立 ADR
  以 expand-only 方式补查询能力——本决策的字段与落库形态是它的前置且兼
  容（加列已存在，只加读路径）。

### 4. schema v6：expand-only 加列、不建索引

- 版本计划追加 v6（沿 v2–v5 先例）：`event` 表加 `correlation_id text`
  与 `causation_id text`，可空无默认（NULL = 未设置）。**不建索引**——
  两字段不是任何读取路径的谓词（§3）。
- **混合版本边界（写进文档）**：混合版本部署下旧二进制照常发布 / 消费
  （不识别该列，随信封往返自然丢失字段值）——链字段是惰性标注，丢失不
  损失任何投递正确性（弱于合并 / 分区的「优化非保证」，此处是「标注非
  保证」：多实例应同版本部署以保链路完整）。

### 5. 契约钉死

- eventtest 新增 `RunEventChainSuite`（信封字段往返——广播与认领两路、
  空串 = NULL = 未设置等价、`Chain()` 派生三分支（继承 / 链根降级 /
  causation 恒为父 ID）、`WithChain` 与 `WithCoalesceKey` /
  `WithPartitionKey` / `WithDeliverAt` / `WithMetadata` 组合正交、未设
  链行为零回归）。
- 迁移契约：后端集成增 v5 基线升级用例（Migrate 补齐 v6 两列、幂等、
  Verify 报告缺失、首次 DML 收敛）。

## 后果

- core 变更（实现期，本次不动代码）：`RawEnvelope` / `Envelope` 增
  `CorrelationID` / `CausationID`、`Chain` 类型与 `Envelope[T].Chain()`
  方法、`WithCorrelationID` / `WithCausationID` / `WithChain` 选项、
  `wrapHandler` 回填、`Publish` 装配；`Driver` / `ClaimQuery` /
  `FetchQuery` / `AppendResult` / Runner / 观测面均无变更。
- pgxc / postgrec 同步 v6 计划与列映射（Append 写入 / Fetch、Claim 返
  回；唤醒 NOTIFY 路径不变）；inmem 同形。
- 文档同步（实现落地时）：design.md §4/§6/§9.3、api.md §2.2/§2.3、
  usage.md、根与后端 README 能力边界表、CHANGELOG；本次仅同步 design.md
  §9.3 与 TODO 标注（文档不先行于代码）。
- 已知限制（写进 usage，实现时）：`CausationID` 不保证可解引用（引用行
  可能过保留期清理）；链完整性归使用方（漏传即断链，库不补齐不告警）；
  跨进程传播需业务自行携带 `Chain` 值；混合版本部署下旧二进制丢失链字
  段（标注非保证，§4）。
