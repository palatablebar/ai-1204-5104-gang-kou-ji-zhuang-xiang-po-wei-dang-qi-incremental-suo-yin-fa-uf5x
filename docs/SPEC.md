# 系统契约规范与数据字典

## 1. 业务对象与不变量

### 1.1 规范化泊位档期记录 (`BerthSlotSpec`)

| 字段 | 类型 | 约束说明 |
| :--- | :--- | :--- |
| `slot_key` | `string` | 泊位靠泊窗口唯一主键（同一世代内唯一） |
| `quay_code` | `string` | 岸线/泊区代码（大写，如 `Q1`、`Q2`、`Q3`） |
| `berth_no` | `string` | 泊位号（大写，如 `B01`..`B12`） |
| `vessel_imo` | `string` | 国际海事组织船舶识别号，正则 `^IMO\d{7}$` |
| `voyage_code` | `string` | 航次编号（大写，非空） |
| `start_ts_utc` | `string` | 半开区间起点，UTC ISO-8601 (`YYYY-MM-DDTHH:MM:SSZ`) |
| `end_ts_utc` | `string` | 半开区间终点，严格满足 `start_ts_utc < end_ts_utc` |
| `draft_depth_m` | `float` | 泊位可用水深（米），位于 `[6.0, 22.0]` 且为有限浮点数 |
| `crane_count` | `int` | 分配岸桥数，位于 `[1, 16]` |
| `reefer_plugs` | `int` | 可用冷箱插口数，位于 `[0, 2400]` |
| `cargo_tags` | `list[string]` | 规范化小写货类与作业标签（排序去重） |
| `is_tombstone` | `bool` | 撤船墓碑标记，`true` 表示已逻辑撤销、对检索不可见 |

### 1.2 核心工程不变量

1. **半开泊位窗无重叠不变式**：同一 `(quay_code, berth_no)` 下任意两条存活档期 `[s1, e1)` 与 `[s2, e2)` 必须满足 `e1 <= s2` 或 `e2 <= s1`。
2. **倒排段确定性摘要不变式**：同一存活泊位集合无论以何种顺序输入，构建出的 `InvertedSegmentSnapshot.segment_digest` 完全一致；空段 `avg_doc_len = 0.0`。
3. **CAS 世代指针原子切换不变式**：`active_pointer.lock_version` 单调递增，任何携带过期 `expected_lock_version` 的发布、回滚、撤船或合并操作必须抛出 `EpochConflictError` 并回滚整个 SQLite WAL 事务。
4. **拼批检索不变式**：`search_single(q)` 与 `search_batch([..., q, ...])` 对查询 `q` 返回的命中顺序、`fused_score` 与 `calibrated_prob` 逐位一致。
5. **可泊窗口守恒与零僵尸泊位不变式**：活跃世代满足 `live_slots == metadata.slot_count == segment.doc_count == search_reachable_live` 且 `ghost_berth_count == 0`。

## 2. SQLite WAL 表结构

- `index_epochs`：记录每个世代的 `epoch_id`、`version_tag`、`parent_epoch_id`、`status`（`ACTIVE` / `SUPERSEDED` / `ROLLED_BACK` / `ABANDONED` / `RECLAIMED`）、`slot_count`、`tombstone_count`、`segment_digest`。其中 `ABANDONED` 表示回滚后脱离当前活跃血缘的废弃旁支世代，对自动回滚目标选择与检索立即失效。
- `active_pointer`：单行表（`singleton_id = 1`），记录 `active_epoch_id` 与 CAS 乐观锁 `lock_version`。
- `berth_slot_records`：按 `(epoch_id, slot_key)` 存储各世代泊位档期及墓碑状态。
- `inverted_segment_blobs`：按 `epoch_id` 持久化倒排链 `posting_json` 与 BM25 语料统计 `stats_json`。
- `withdrawal_vouchers`：持久化封港回滚与定向撤船凭证及其 `signature_sha256`；其引用的 `rolled_back_from_epoch` / `restored_epoch_id` 构成凭证基线世代集合，任何清理回收都不得删除这些世代的段数据。
- `tombstone_registry`：跟踪待清理撤船墓碑及 `compacted` 合并状态。
- `compaction_runs`：记录每次墓碑清零合并与过期旧段回收流水。
- `audit_replays`：记录每次全量重放对账结论、守恒差值与僵尸泊位计数。

### 2.1 世代血缘与封港回滚选择规则

1. **血缘唯一性**：每个新世代的 `parent_epoch_id` 指向发布时刻的活跃世代，形成单条祖先链；回滚只允许沿当前活跃世代的 `parent_epoch_id` 血缘向上选择目标，目标不在血缘上（旁支）时返回 `EpochNotFoundError`，不得误用旁支或涉险旧代。
2. **自动清洁代选择**：未显式指定 `target_epoch_id` 时，自动回滚从活跃尖峰的父代开始逐代上溯，跳过 `ROLLED_BACK` / `ABANDONED` / `RECLAIMED` 世代以及仍含涉险船期（`affected_vessel_imos` / `affected_quay_codes` 命中存活档期）的世代，返回最近的清洁代；血缘上不存在清洁代时抛出 `EpochNotFoundError` 且不签发凭证。
3. **旁支废弃失效**：回滚指针切换后，所有不在目标世代血缘上且未回收的历史世代统一标记 `ABANDONED`，原活跃尖峰标记 `ROLLED_BACK`；上游船期更新重新发布后，废弃旁支在当前检索视图与后续回滚目标选择中持续失效。
4. **凭证基线保护**：合并回收除保留最近 N 代与显式 `pinned_epoch_ids` 外，额外锚定全部撤单凭证引用的基线世代，凭证基线不进入清理回收，保留完整回退余地。

## 3. HTTP API 契约

| 方法 | 路径 | 输入/输出说明 |
| :--- | :--- | :--- |
| `GET` | `/healthz` | 返回 `status`、`terminal_id`、`journal_mode`（`wal`）与 `active_pointer` |
| `GET` | `/routes` | 返回完整路由表 |
| `GET` | `/api/epochs` | 返回活跃指针与全部历史世代元数据 |
| `GET` | `/api/vouchers` | 返回已签发撤单凭证列表 |
| `GET` | `/api/tombstones` | 返回墓碑登记与当前合并评估计划 |
| `GET` | `/api/audits` | 返回历史重放对账记录 |
| `POST` | `/api/publish` | 接收 `batch_id`、`events`、可选 `version_tag` 与 `expected_lock_version`；CAS 冲突返回 `409` |
| `POST` | `/api/search` | 接收单条查询对象或 `{"queries": [...]}` 批量查询列表 |
| `POST` | `/api/rollback` | 接收 `storm_notice_id`、可选 `target_epoch_id`、`reason`、`voucher_output_path`、`affected_vessel_imos`、`affected_quay_codes`；目标不在当前血缘返回 `404`，CAS 冲突返回 `409` |
| `POST` | `/api/withdraw` | 接收 `storm_notice_id`、`vessel_imos`、`quay_codes`、`reason` |
| `POST` | `/api/compact` | 接收可选 `retain_recent_epochs`、`pinned_epoch_ids`、`expected_lock_version` |
| `POST` | `/api/verify` | 接收可选 `evidence_output_path`，返回 `ReplayAuditReport` |

## 4. 原子 JSON 落盘协议

撤单凭证与全量重放审计证据均经由 `core.quay_wal_store.write_json_atomic` 写入：先在目标文件同目录创建临时文件并写入 UTF-8 规范排序 JSON，依次执行 `flush()` 与 `os.fsync(fd)`，最后通过 `os.replace()` 原子替换目标路径，避免中途异常产生半截 JSON 文件。
