# 架构契约与数据规范（SPEC）

## 1. 核心业务流与跨模块版本传播

本系统围绕“汽修厂非标配件检索词 + 车型 OE 别名词典 → 规范化 OE 料号改写树 + 灰度生效回执”构建严格无环（DAG）的 7 模块架构，跨模块只经公开门面（`__init__.py`、`contracts.py`、`service.py`）通信：

```text
[M1 vin_query_lexer] ──────────────────────────┐
                                               ▼
[M3 dict_epoch_gate] ─(epoch_fingerprint)─▶ [M2 oe_alias_graph] ─▶ [M4 fitment_qualifier]
        │                                                                   │
        │ (SQLite WAL 生效/回滚)                                            ▼
        ├──────────────────────────────────────────────────────────▶ [M5 part_beam_planner]
        │                                                                   │
        ▼                                                                   ▼
[M7 rewrite_version_journal] ◀───(CompiledRewriteTree)──── [M6 recall_query_compiler]
```

关键跨模块状态传播链路（跨越 M3 → M2 → M4 → M6 → M7 共 5 个模块）：

1. `dict_epoch_gate`（M3）在 SQLite WAL 事务中发布、激活或回滚车型词典版本，生成绑定内容与生效窗的 `epoch_fingerprint` 与 `ActiveLexiconSnapshot`。
2. `oe_alias_graph`（M2）基于 `ActiveLexiconSnapshot` 构建 OE 同义等价类，并在每次解析时校验 `expected_epoch_fingerprint`，拒绝过期图谱查询。
3. `fitment_qualifier`（M4）仅加载与当前 `ActiveLexiconSnapshot` 绑定的适配规则集，输出携带 `epoch_fingerprint` 的 `FitmentDecision`。
4. `recall_query_compiler`（M6）以 `(normalized_query, brand_scope, channel, epoch_fingerprint, policy_digest)` 作为复合缓存键，并在同域指纹变更或回滚时自动驱逐旧版本缓存条目。
5. `rewrite_version_journal`（M7）将 `CompiledRewriteTree` 连同 `epoch_id`、`epoch_fingerprint` 与 `policy_digest` 持久化到 `rewrite_journal` 表，支持基线/灰度对账与原子 JSON 导出。

## 2. SQLite WAL 表结构

| 表名 | 用途 | 关键字段 |
| --- | --- | --- |
| `lexicon_epochs` | 词典版本主表 | `epoch_id` (PK), `brand_scope`, `channel`, `effective_from`, `effective_to`, `rollout_percent`, `status`, `epoch_fingerprint`, `payload_json` |
| `epoch_transitions` | 版本生命周期审计流水 | `transition_id` (PK), `epoch_id`, `action` (`PUBLISH`/`PROMOTE`/`ROLLBACK`/`RESTORE`), `from_status`, `to_status`, `previous_fingerprint`, `new_fingerprint` |
| `rewrite_journal` | 改写回执与召回指标台账 | `receipt_id` (PK), `query_id`, `normalized_query`, `epoch_id`, `epoch_fingerprint`, `policy_digest`, `decision_status`, `canonical_oe_list_json`, `cache_hit`, `degraded_empty_hit`, `metrics_json` |

## 3. 核心契约对象

- `ParsedVehicleQuery`（M1）：保留 `raw_query`、`normalized_query`、每条 `LexToken(kind, normalized, raw_surface, raw_start, raw_end)` 及 `offsets_verified` 审计标志。
- `ActiveLexiconSnapshot`（M3）：包含 `epoch_id`、`epoch_fingerprint`、半开生效窗 `[effective_from, effective_to)` 及规范化节点/边/规则元组。
- `AliasResolutionResult`（M2）：包含 `queried_oe`、`canonical_oe`、`cluster_id`、`synonyms`、`hop_distance` 与绑定的 `epoch_fingerprint`。
- `FitmentDecision`（M4）：包含 `status`（`QUALIFIED` / `ABSTAIN_OOD` / `ABSTAIN_EMPTY` / `DENIED_BY_RULE`）、`allowed_candidates`、`denied_oe_codes`、`conflicts`、`raw_confidence`、`calibrated_confidence`、`ood_score`。
- `BeamPlanResult`（M5）：包含按长度归一化分值排序的 `BeamCandidate` 列表、`blocked_repetitions`、`pruned_hypotheses`。
- `CompiledRewriteTree`（M6）：包含 `should_clauses`、`must_not_clauses`、`filter_tags`、`RecallMetricSnapshot`、`CacheTelemetry` 与 `extreme_logits_clamped`。
- `EpochReconciliationReport`（M7）：汇总基线与灰度版本在共享 `query_id` 上的 OE 变更数、平均召回差值及逐条差异清单。

## 4. 策略配置（`configs/oe_rewrite_policy.json`）

- `lexer`：已知品牌、车系、发动机型号、安装方位与配件品类映射表。
- `qualifier`：`calibration_temperature`（默认 `1.65`）、`abstain_confidence_threshold`（`0.42`）、`ood_score_threshold`（`0.62`）、`prior_shrinkage`（`0.15`）、`conflict_deny_wins`（`true`）。
- `beam_planner`：`beam_width`（`4`）、`max_steps`（`4`）、`length_penalty_alpha`（`0.72`）、`no_repeat_ngram_size`（`2`）、`max_candidates`（`6`）。
- `compiler`：`cache_max_entries`（`256`）、`max_clause_terms`（`12`）、`min_score_clamp`（`-50.0`）、`max_score_clamp`（`50.0`）、`default_top_k`（`5`）。

## 5. HTTP API 契约

- `GET /healthz` → `200 OK`：返回服务状态、策略摘要、SQLite `journal_mode` 与各表行数。
- `GET /routes` → `200 OK`：返回全部已注册路由说明。
- `GET /api/epochs?brand_scope=&channel=` → `200 OK`：列出版本、流转流水与缓存统计。
- `POST /api/epochs/publish` → `201 Created`（窗口重叠返回 `409 Conflict` 并附冲突区间明细；字段非法返回 `400 Bad Request`）。
- `POST /api/epochs/rollback` → `200 OK`：回滚指定版本并驱逐对应指纹的编译缓存。
- `POST /api/rewrite` → `200 OK`：执行 M1..M7 全链路改写并落盘回执。
- `GET /api/journal?epoch_id=&query_id=&limit=` → `200 OK`：回放台账与健康度统计。
- `POST /api/journal/reconcile` → `200 OK`：返回基线与灰度版本的逐条对账报告。

## 6. M8 多厂牌应急恢复协同契约（`emergency_recovery`）

应急恢复入口与车型词典升版共用同一 SQLite 账本与 scope 语义，在 M3 之上新增协同层 `auto_oe_rewriter.emergency_recovery`（M8），并由 `OeRewriterRuntime.recovery` 与 HTTP 路由 `/api/emergency-recovery` 等暴露。

### 6.1 Scope 与边界模型

- 范围键 `scope_key = "{channel}::{BRAND_SCOPE}"`，品牌统一大写；`brand_scope="*"`（或 `ALL`/`CHANNEL`/`全系` 等别名）表示同渠道全系（含渠道通用别名层）。
- 词典载荷在 M3 三段（`oe_nodes`/`alias_edges`/`fitment_rules`）之外扩展两段，均参与 `epoch_fingerprint`：
  - `generic_aliases`：渠道级通用别名词典（通常发布在 `brand_scope="*"` 的 epoch），每项 `{alias_key, alias_text, canonical_oe, version, shared}`；
  - `generic_alias_refs`：某厂牌版本所绑定的通用别名版本依据，每项 `{alias_key, canonical_oe}`。
- 裁定决策 `RecoveryDecision`：
  - `BRAND_ONLY_RECOVERY`：故障厂牌的恢复依据与在用通用别名层一致，边界限定故障厂牌，正常厂牌不动；
  - `GENERIC_LAYER_EXPANDED_RECOVERY`：存在通用别名落差，边界上扩到渠道通用别名层的兼容前驱，但无其他厂牌耦合；
  - `CHANNEL_CLOSURE_RECOVERY`：通用别名依赖闭包波及其他在用厂牌，这些厂牌各自回退到本 scope 的兼容前驱；无耦合厂牌保持在用；
  - `CHANNEL_FULL_RECOVERY`：请求显式 `scope_policy=channel_full` 或 `brand_scope="*"`/`scope_level=channel`，同渠道每个 live scope 只回退到**本 scope 自己的**上一在用版本。
- 边界策略 `scope_policy`：`adaptive`（默认，系统按上述闭包裁定）、`brand_only`（仅故障厂牌；若检测到别名落差则抛 `GENERIC_ALIAS_GAP` 409 并附 `recommended_boundary`，绝不产出不一致状态）、`channel_full`。

### 6.2 回执契约（必须含恢复范围与版本依据）

`POST /api/emergency-recovery`（别名 `/api/recovery`、`/api/recover`、`/api/epochs/recover`、`/api/coordination/recovery`）返回的回执顶层即包含：

- `receipt_id` / `recovery_id`：服务端生成的恢复回执号；
- `request_id`：客户端编号（幂等键）；
- `decision` / `boundary_policy`；
- `recovery_scope`：`{channel, requested_brand_scope, level, scope_keys[], brand_scopes[], layers[], touched_scopes[], expansion, rationale[]}`——恢复范围的权威描述；
- `version_basis[]`：每个被触达 scope 一条 `{channel, brand_scope, scope_key, role(PRIMARY_FAULT/SHARED_GENERIC_LAYER/COUPLED_BRAND/CHANNEL_MEMBER), selection, fault:{epoch_id,epoch_fingerprint,status_before}, restored:{epoch_id,epoch_fingerprint,effective_from,status_before}, compatibility_note}`——版本依据；
- `coherence`：通用别名引用数、落差清单、`compatible_after_closure`、`resolved_by_generic_layer`、`coupled_brands`；
- `rolled_back[]` / `restored[]`（epoch 摘要）、`transitions_appended`、`cache_evicted_entries`、`idempotent_replay`、`content_fingerprint`、`created_at`。

恢复在单个 `BEGIN IMMEDIATE` 事务内完成：故障 epoch 置 `ROLLED_BACK` 并追加 `ROLLBACK` 流水，恢复目标经半开窗口冲突复检后置 `ACTIVE` 并追加 `RESTORE` 流水（reason 带 `emergency_recovery:<decision>:<request_id>`），同时写 `coordination_requests` 与 `recovery_receipts`；提交后按触达 scope 驱逐 M6 编译缓存。

### 6.3 五条硬不变量与实现位置

| 规则 | 机制 | 错误码 / HTTP |
| --- | --- | --- |
| 回执给出恢复范围与版本依据 | `RecoveryReceipt.to_dict()` 的 `recovery_scope` + `version_basis`，持久化到 `recovery_receipts` | 200 |
| 系统裁定恢复边界（避免盲连带与单厂牌落差） | `RecoveryEngine.adjudicate` 的通用别名一致性检查 + 最小依赖闭包；`brand_only` 遇落差安全拒绝并推荐闭包 | 200 / 409 `GENERIC_ALIAS_GAP` |
| 并发升版与恢复同一范围只容先到生效 | `ScopeLockManager` 每 scope 非阻塞线程锁 + `scope_admissions` 租约表（跨实例）；经典 `/api/epochs/publish` 也经 `OeRewriterRuntime.publish_lexicon_gated` 共用同一闸门 | 后到者 409 `SCOPE_OPERATION_CONFLICT`（带 `scope_key`/`winner_request_id`） |
| 跨厂牌旧版不越界顶替在用词典 | 显式 `fault_epoch_id`/`restore_epoch_id` 与闭包目标均按 `(channel, brand_scope)` 精确归属校验；闭包前驱 SQL 按 scope 过滤 | 409 `CROSS_BRAND_VERSION_BOUNDARY` |
| 同编号同内容重试幂等返原结果、异内容拒收 | `coordination_requests.request_id` 主键 + 规范化内容 SHA-256 指纹；同指纹回放存储的原始回执（`idempotent_replay=true`），异指纹抛错 | 重放 200 原结果；异内容 409 `IDEMPOTENCY_CONTENT_MISMATCH` |

### 6.4 新增 HTTP 接口

- `POST /api/recovery/preview`（别名 `/api/recovery/adjudicate`）→ `200`：只读边界裁定（`dry_run=true`），不落库、不改状态。
- `POST /api/coordination/upgrade`（别名 `/api/epochs/coordinated-publish`）：带 `request_id` 的协同升版，与恢复共用幂等表与 scope 闸门；首次 `201`，同编号同内容重放 `200`，异内容 `409`。
- `POST /api/coordination/submit`：统一入口，体含 `operation=RECOVERY|UPGRADE`。
- `GET /api/recovery/receipts?request_id=&scope_key=&limit=`（别名 `/api/recovery/requests`、`/api/coordination/requests`）→ 回执与协同操作台账。
- CLI：`python -m auto_oe_rewriter.cli recovery --body-file req.json [--request-id … --brand-scope … --policy adaptive|brand_only|channel_full --fault-epoch … --restore-epoch … --dry-run]`；`python -m auto_oe_rewriter.cli recovery-drill` 运行多厂牌两世界 + 幂等/跨牌/并发演练（13 项检查，全过退出码 0）。
- 样例目录 `sample_data/recovery/multi_brand_recovery_catalogs.json` 提供“通用别名兼容→仅恢复故障厂牌”与“别名漂移→依赖闭包”两套多厂牌目录。
