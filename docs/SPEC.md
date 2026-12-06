# 规格契约文档 · Biobank Cryo Index

## 1. 模块数据契约与依赖拓扑

本项目采用有向无环图（DAG）模块依赖拓扑，兄弟模块之间仅通过 `contracts.py` 与 `service.py` 公开接口衔接：

- `cryo_rack_ingest`（无内部模块依赖）：输入 `RackDeltaEvent` 与半开 `MaintenanceInterval`，输出 `IngestBatchReport`（含 `ArbitratedRackState`、`ConflictRecord`、`RejectedDelta`）。
- `biobank_index_ledger`（无内部模块依赖）：输入 `LedgerAppendRequest`，输出哈希链 `LedgerEntry` 与 `LedgerAuditReport`。
- `biosafety_dual_index`（依赖 `cryo_rack_ingest.contracts`）：构建世代绑定 `DualIndexSegment`，输出 `DualQueryOutcome` 与 `IndexCacheStats`。
- `dewar_tombstone_map`（依赖 `cryo_rack_ingest.contracts`）：评估 `ThermalExcursionEvent` 与 `DewarMaintenanceWindow`，输出 `TombstoneMask` 与 `WindowOverlapConflict`。
- `aliquot_slot_matcher`（依赖 `biosafety_dual_index`、`dewar_tombstone_map` 门面）：输入 `AliquotMatchQuery`，输出 `MatchOutcome` 与 `RetrievalEvalMetrics`。
- `cryo_gen_committer`（依赖 `cryo_rack_ingest`、`biosafety_dual_index`、`dewar_tombstone_map`、`aliquot_slot_matcher`、`biobank_index_ledger` 门面）：原子持久化 `GenerationSnapshot` 并传播世代切换。
- `thermal_abort_reverter`（依赖 `cryo_rack_ingest`、`dewar_tombstone_map`、`cryo_gen_committer` 门面）：评估失温越限并执行回滚，输出 `RollbackOrder`。
- `incremental_release`（依赖 `cryo_rack_ingest`、`cryo_gen_committer`、`biosafety_dual_index`、`dewar_tombstone_map`、`aliquot_slot_matcher`、`biobank_index_ledger` 门面）：在活跃世代上按盒合并部分扫码批次，执行跨世代优先级/时间戳仲裁与幂等发版，输出 `IncrementalReleaseReceipt`（含逐盒 `BoxChangeDecision`）。

## 2. 存储区与生物安全约束契约

| 温区 ID | 标称温度 | 半开合法区间 `[min_c, max_c)` | 失温越限阈值 |
|---|---:|---:|---:|
| `LN2_VAPOR` | -190.0 C | `[-196.0, -150.0)` | `>= -150.0 C` |
| `MECH_80` | -80.0 C | `[-90.0, -65.0)` | `>= -65.0 C` |
| `FREEZER_20` | -20.0 C | `[-28.0, -12.0)` | `>= -12.0 C` |

- 冻存盒容量契约：`9x9` 固定 81 槽位，`10x10` 固定 100 槽位；强制校验 `free_slots + occupied_slots + reserved_slots + quarantined_slots == capacity`。
- 生物安全等级隔离：`biosafety_level` 取值 `{1, 2, 3}`，启用 `strict_bsl_isolation` 时严禁跨级混放（BSL-3 样本仅可落入 BSL-3 专用冻存盒）。

## 3. 核心数学公式与数值容限

1. **稳定 LogSumExp 与温度缩放 Softmax**：
   $$\text{LSE}(x) = m + \ln \sum_i \exp(x_i - m), \quad m = \max_i x_i$$
   $$p_i = \exp\!\left(\frac{x_i}{T} - \text{LSE}\!\left(\frac{x}{T}\right)\right)$$
   容限：在 `[-800, +800]` 极端 logits 下无 `NaN`/`Inf`，相对 `Decimal` 高精度参考绝对误差 `< 1e-6`。
2. **RRF 与 IPS 纠偏融合**：
   $$S_{\text{RRF}}(d) = w_{\text{ips}}(d) \cdot \left(\frac{w_s}{k + r_s(d)} + \frac{w_d}{k + r_d(d)}\right), \quad w_{\text{ips}}(d) = \min\!\left(4.0, \, \text{pos}(d)^{\alpha}\right)$$
   其中 $r_s(d)$ 与 $r_d(d)$ 分别为稀疏 BM25 车道与稠密热特征余弦相似度车道的严格排名。
3. **空相关集安全评估**：
   当查询的相关黄金集 $|R| = 0$ 时，`NDCG@k = 0.0`、`Recall@k = 0.0`、`MRR = 0.0`，并标记 `empty_relevant_status = "EMPTY_RELEVANT_SET"`。

## 4. 退化与冲突原因码表

| 状态/原因码 | 触发模块 | 含义 |
|---|---|---|
| `SLOT_CONSERVATION_MISMATCH` | `cryo_rack_ingest` | 四类槽位之和不等于 81 或 100 |
| `NEGATIVE_SLOT_COUNT` | `cryo_rack_ingest` | 任意槽位计数为负数 |
| `THERMAL_EXCURSION_BREACH` | `cryo_rack_ingest` | 温度越过所属温区半开上限 |
| `WINDOW_OVERLAP_CONFLICT` | `dewar_tombstone_map` | 同目标冷架维护窗区间交集非空 |
| `STALE_GENERATION_CONFLICT` | `cryo_gen_committer` | 提交携带的 `expected_generation` 落后于当前世代 |
| `STALE_GENERATION_CACHE` | `biosafety_dual_index` | 查询携带过期世代号或过期 `config_hash` |
| `STALE_ROLLBACK_REJECTED` | `thermal_abort_reverter` | 回滚期望世代与当前活跃世代不一致 |
| `APPLIED` | `incremental_release` | 批次事件通过跨世代仲裁，覆盖该盒活跃状态 |
| `SUPPRESSED_STALE` | `incremental_release` | 批次事件优先级更低或时间戳更旧，被抑制且不回退最新占用数 |
| `UNTOUCHED` | `incremental_release` | 该盒不在批次内，整体继承活跃世代状态（健康盒仍可选） |
| `IDEMPOTENT_REPLAY` | `incremental_release` | 携带相同 `idempotency_key` 的重试，返回原收据且不重复发版 |
| `REQUEST_FINGERPRINT_MISMATCH` | `incremental_release` | 同一 `idempotency_key` 被用于不同请求内容，拒绝且原收据保持权威 |

## 5. 增量发版跨世代仲裁契约

增量发版只覆盖批次中出现的冻存盒，未出现的盒逐盒继承。对批次内每个盒，系统将批次胜出事件与活跃世代在任事件按以下确定性规则裁定（由 `rule_outranks` 实现）：

1. **优先级优先**：`incoming.rule_priority > incumbent.rule_priority` 时，无论时间戳新旧一律采用新事件（原因码 `HIGHER_RULE_PRIORITY`）。这保证高优先级隔离单即使在新余位生效后才送达，依然能把目标盒移出可选集。
2. **同优先级时间戳严格更新**：优先级相等时，仅当事件时间戳严格更新才覆盖（`NEWER_TIMESTAMP_AT_EQUAL_PRIORITY`）；时间戳更旧返回 `STALE_TIMESTAMP_AT_EQUAL_PRIORITY`，相等返回 `EQUAL_PRIORITY_AND_TIMESTAMP`，从而迟到的普通扫码记录无法把最新占用数改回旧数。
3. **低优先级不覆盖**：`incoming.rule_priority < incumbent.rule_priority` 恒为 `LOWER_RULE_PRIORITY` 抑制。
4. **旧单按盒裁定**：旧隔离单/旧扫码单不会整单照收，每个盒独立产出 `APPLIED` / `SUPPRESSED_STALE` 决策；未在批次中出现的健康盒标记 `UNTOUCHED` 并保持可选。
5. **幂等**：`idempotency_key` 为必填，与请求内容指纹（不含乐观锁令牌 `expected_generation`）一同在单 SQLite WAL 事务内唯一落盘；回执丢失后的重试命中唯一键，不产生新世代、不重复记账，直接返回原收据并标记 `IDEMPOTENT_REPLAY`。同键不同内容返回 `REQUEST_FINGERPRINT_MISMATCH`。
6. **世代来源兼容**：由旧版全量 `commit` 路径产生、缺少盒级 provenance 的世代，首次增量发版时按中性优先级退化为纯时间戳仲裁，避免幻影优先级导致迟到事件误覆盖。
