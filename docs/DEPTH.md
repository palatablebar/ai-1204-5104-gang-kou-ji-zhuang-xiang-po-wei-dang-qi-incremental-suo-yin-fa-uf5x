# 工程深度与模块边界登记

- 项目名称：港口集装箱泊位档期增量索引发布与撤船回滚（`berth_slot_index`）
- 所属领域：AI/ML - 搜索与推荐
- 运行形态：纯后端 CLI + 标准库 `ThreadingHTTPServer` HTTP API（Python 3.11 零第三方依赖）
- 持久化引擎：SQLite WAL 模式（`PRAGMA journal_mode=WAL`）+ 同目录 `fsync + os.replace` 原子 JSON 证据落盘

## 功能模块

| 模块编号 | 模块名称 | 核心职责 | 核心代码文件 | 独立测试文件 |
| :--- | :--- | :--- | :--- | :--- |
| M1 | 靠泊增量接入 (`vessel_delta_ingest`) | 增量事件解析、半开时间窗 `[start, end)` 边界校验、重叠检测与脏数据隔离 | `src/berth_slot_index/vessel_delta_ingest/contracts.py`, `src/berth_slot_index/vessel_delta_ingest/delta_validator.py`, `src/berth_slot_index/vessel_delta_ingest/service.py` | `tests/test_vessel_delta_ingest.py` |
| M2 | 水深倒排索引段 (`draft_inverted_seg`) | 水深梯级/岸桥/冷箱/小时桶倒排段构建、确定性 SHA-256 摘要与空段防除零 | `src/berth_slot_index/draft_inverted_seg/contracts.py`, `src/berth_slot_index/draft_inverted_seg/posting_builder.py`, `src/berth_slot_index/draft_inverted_seg/service.py` | `tests/test_draft_inverted_seg.py` |
| M3 | 世代指针账本 (`quay_epoch_catalog`) | SQLite WAL 不可变世代快照持久化、CAS 乐观锁指针推进与安全世代回退 | `src/berth_slot_index/quay_epoch_catalog/contracts.py`, `src/berth_slot_index/quay_epoch_catalog/epoch_ledger.py`, `src/berth_slot_index/quay_epoch_catalog/service.py` | `tests/test_quay_epoch_catalog.py` |
| M4 | 泊位秩融合检索 (`berth_search_exec`) | 数值稳定 BM25+水深适配多特征融合、拼批不变性、空命中与零僵尸泊位隔离 | `src/berth_slot_index/berth_search_exec/contracts.py`, `src/berth_slot_index/berth_search_exec/rank_fusion.py`, `src/berth_slot_index/berth_search_exec/service.py` | `tests/test_berth_search_exec.py` |
| M5 | 封港撤船协调 (`storm_withdraw_mgr`) | 临时封港全世代原子回滚、按泊区/船舶 IMO 定向撤船与 SHA-256 撤单凭证签发 | `src/berth_slot_index/storm_withdraw_mgr/contracts.py`, `src/berth_slot_index/storm_withdraw_mgr/withdraw_coordinator.py`, `src/berth_slot_index/storm_withdraw_mgr/service.py` | `tests/test_storm_withdraw_mgr.py` |
| M6 | 墓碑清零合并 (`tombstone_compactor`) | 撤船墓碑过滤、僵尸泊位清零合并与超出保留窗口的历史旧世代段回收 | `src/berth_slot_index/tombstone_compactor/contracts.py`, `src/berth_slot_index/tombstone_compactor/compaction_engine.py`, `src/berth_slot_index/tombstone_compactor/service.py` | `tests/test_tombstone_compactor.py` |
| M7 | 重放对账审计 (`port_replay_verifier`) | 发布/回滚倒排段全量重算、可泊窗口守恒校验、凭证验签与原子 JSON 证据导出 | `src/berth_slot_index/port_replay_verifier/contracts.py`, `src/berth_slot_index/port_replay_verifier/replay_auditor.py`, `src/berth_slot_index/port_replay_verifier/service.py` | `tests/test_port_replay_verifier.py` |

## 依赖方向与跨模块状态传播

- 严格 DAG：`M1 -> M2 -> M3 -> {M4, M5, M6} -> M7`，跨模块仅允许导入 `__init__.py`、`contracts.py` 或 `service.py` 公开门面，禁止跨子包直接穿透引擎实现文件。
- 状态传播链：`M3 (quay_epoch_catalog)` 在 SQLite WAL 中推进/回滚 `active_pointer` 与 `lock_version` → `M2 (draft_inverted_seg)` 与 `M6 (tombstone_compactor)` 生成并清理绑定世代的倒排段与墓碑 → `M5 (storm_withdraw_mgr)` 在台风封港时执行 CAS 回滚并签发撤单凭证 → `M4 (berth_search_exec)` 仅从当前活跃世代快照检索（杜绝僵尸泊位） → `M7 (port_replay_verifier)` 重放活跃世代核对摘要与守恒不变量。

## 陷阱登记

| 陷阱编号 | 所属模块 | 风险描述与工程对策 | 代码处理位置 | 验证测试映射 |
| :--- | :--- | :--- | :--- | :--- |
| TRAP-23 | M1 | 半开时间窗 `[start, end)` 精确邻接允许、跨时区偏移归一 UTC、零长度及 1 分钟重叠严格拦截 | `src/berth_slot_index/vessel_delta_ingest/delta_validator.py:22` | `tests/test_vessel_delta_ingest.py::TestVesselDeltaIngest::test_trap23_half_open_exact_adjacency_allowed`, `tests/test_vessel_delta_ingest.py::TestVesselDeltaIngest::test_trap23_overlap_and_timezone_normalization_detected` |
| TRAP-25 | M1 | 重复增量事件基于规范指纹幂等去重；NaN/负水深/非法 IMO/缺字段隔离至 quarantine 队列不污染主批次 | `src/berth_slot_index/vessel_delta_ingest/delta_validator.py:75` | `tests/test_vessel_delta_ingest.py::TestVesselDeltaIngest::test_trap25_idempotent_dedup_and_dirty_bounds_quarantine` |
| TRAP-26 | M3 | SQLite WAL `BEGIN IMMEDIATE` 事务中执行 `lock_version` CAS 乐观锁校验，并发过期写入全事务回滚 | `src/berth_slot_index/quay_epoch_catalog/epoch_ledger.py:67`, `src/berth_slot_index/quay_epoch_catalog/epoch_ledger.py:216` | `tests/test_quay_epoch_catalog.py::TestQuayEpochCatalog::test_trap26_stale_cas_lock_rejected_atomically`, `tests/test_quay_epoch_catalog.py::TestQuayEpochCatalog::test_trap26_atomic_switch_active_epoch_and_lock_increment` |
| TRAP-31 | M4 | 多特征 BM25+水深适配得分经 max-shift 稳定 Softmax 校准，拦截 ±1e4 极端尺度与 NaN/Inf 溢出 | `src/berth_slot_index/berth_search_exec/rank_fusion.py:21` | `tests/test_berth_search_exec.py::TestBerthSearchExec::test_trap31_extreme_logit_softmax_stability` |
| TRAP-43 | M4 | 逐条独立饱和变换与单查评分解耦批统计，确保单条检索与任意批量拼批输出分值与排序严格不变 | `src/berth_slot_index/berth_search_exec/rank_fusion.py:186` | `tests/test_berth_search_exec.py::TestBerthSearchExec::test_trap43_single_vs_batch_strict_invariance`, `tests/test_end_to_end.py::TestEndToEndWorkflow::test_anti_naive_batch_invariance_under_adversarial_queries` |
| TRAP-50 | M4 | 空命中、超深吃水、全墓碑世代及未初始化库返回结构化空响应与原因码，杜绝空序列 max 与除零崩溃 | `src/berth_slot_index/berth_search_exec/rank_fusion.py:116` | `tests/test_berth_search_exec.py::TestBerthSearchExec::test_trap50_empty_hits_and_empty_epoch_guard` |
| TRAP-53 | M4 | 严格锁定活跃世代且过滤墓碑槽位（零僵尸泊位泄漏），平分按 `(-score, -draft_margin, start_ts_utc, slot_key)` 确定性决胜 | `src/berth_slot_index/berth_search_exec/rank_fusion.py:268` | `tests/test_berth_search_exec.py::TestBerthSearchExec::test_trap53_active_epoch_isolation_zero_ghost_berths`, `tests/test_berth_search_exec.py::TestBerthSearchExec::test_trap53_deterministic_tie_break_ordering` |
| TRAP-54 | M2 | 毫米整数离散水深桶消除浮点边界漂移，倒排段 SHA-256 摘要顺序无关，空段输出 `avg_doc_len=0.0` 防除零 | `src/berth_slot_index/draft_inverted_seg/posting_builder.py:28`, `src/berth_slot_index/draft_inverted_seg/posting_builder.py:119` | `tests/test_draft_inverted_seg.py::TestDraftInvertedSeg::test_trap54_order_invariant_deterministic_digest`, `tests/test_draft_inverted_seg.py::TestDraftInvertedSeg::test_trap54_empty_segment_and_all_tombstone_no_zero_division`, `tests/test_draft_inverted_seg.py::TestDraftInvertedSeg::test_trap54_draft_bucket_float_boundary_consistency` |
| TRAP-61 | M3/M5 | 自动回滚只按编号挑非废弃世代会误跳旁支或涉险旧代；强制沿 `parent_epoch_id` 血缘上溯，跳过废弃/回收代与含涉险船期世代，目标不在血缘直接拒绝 | `src/berth_slot_index/quay_epoch_catalog/epoch_ledger.py:36`, `src/berth_slot_index/storm_withdraw_mgr/withdraw_coordinator.py:43`, `src/berth_slot_index/quay_epoch_catalog/service.py:88` | `tests/test_quay_epoch_catalog.py::TestQuayEpochCatalog::test_rollback_rejects_side_branch_and_marks_it_abandoned`, `tests/test_storm_withdraw_mgr.py::TestStormWithdrawMgr::test_auto_rollback_follows_lineage_never_jumps_to_side_branch`, `tests/test_storm_withdraw_mgr.py::TestStormWithdrawMgr::test_at_risk_quay_filter_skips_risky_ancestor_to_clean_epoch`, `tests/test_storm_withdraw_mgr.py::TestStormWithdrawMgr::test_at_risk_imo_filter_raises_when_no_clean_ancestor_exists` |
| TRAP-62 | M3/M5 | 回滚后旁支世代若仍留 `SUPERSEDED` 会被后续检索/回滚误当作有效代；切换时统一将血缘外历史代标记 `ABANDONED`，上游重新发布后废弃分支持续失效 | `src/berth_slot_index/quay_epoch_catalog/epoch_ledger.py:262`, `src/berth_slot_index/quay_epoch_catalog/epoch_ledger.py:55` | `tests/test_quay_epoch_catalog.py::TestQuayEpochCatalog::test_lineage_walk_follows_parent_chain_only`, `tests/test_storm_withdraw_mgr.py::TestStormWithdrawMgr::test_abandoned_branch_stays_invalid_after_upstream_republish` |
| TRAP-63 | M6 | 清理只看近几代会误删被撤单凭证引用的基线世代、摧毁回退余地；回收集合额外剔除凭证 `rolled_back_from_epoch`/`restored_epoch_id` 锚定世代 | `src/berth_slot_index/tombstone_compactor/compaction_engine.py:41`, `src/berth_slot_index/tombstone_compactor/compaction_engine.py:159` | `tests/test_tombstone_compactor.py::TestTombstoneCompactor::test_compaction_pins_voucher_baseline_epochs_against_reclamation`, `tests/test_tombstone_compactor.py::TestTombstoneCompactor::test_compaction_reclaims_old_epochs_beyond_retention` |
