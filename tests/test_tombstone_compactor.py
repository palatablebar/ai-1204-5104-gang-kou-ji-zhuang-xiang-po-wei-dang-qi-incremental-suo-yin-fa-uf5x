"""M6 单元测试：撤船墓碑过滤、僵尸泊位清零合并与过期旧段回收。"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from berth_slot_index.berth_search_exec.contracts import BerthSearchQuery
from berth_slot_index.berth_search_exec.service import BerthSearchExecService
from berth_slot_index.core.quay_wal_store import QuayWalStore, load_terminal_config
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.quay_epoch_catalog.contracts import EpochConflictError
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from berth_slot_index.storm_withdraw_mgr.contracts import VesselWithdrawalRequest
from berth_slot_index.storm_withdraw_mgr.service import StormWithdrawMgrService
from berth_slot_index.tombstone_compactor.service import TombstoneCompactorService
from berth_slot_index.vessel_delta_ingest.contracts import BerthSlotSpec


def _slot(slot_key: str, quay: str, berth: str, imo: str, draft_m: float = 15.5) -> BerthSlotSpec:
    return BerthSlotSpec(
        slot_key=slot_key,
        quay_code=quay,
        berth_no=berth,
        vessel_imo=imo,
        voyage_code="V-CMP",
        start_ts_utc="2026-12-04T00:00:00Z",
        end_ts_utc="2026-12-04T12:00:00Z",
        draft_depth_m=draft_m,
        crane_count=6,
        reefer_plugs=320,
        cargo_tags=("reefer", "ulcv"),
    )


class TestTombstoneCompactor(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = QuayWalStore(Path(self._tmp.name) / "compact_wal.db")
        self.config = load_terminal_config()
        self.seg_svc = DraftInvertedSegService(self.config)
        self.catalog = QuayEpochCatalogService(self.store)
        self.withdraw = StormWithdrawMgrService(self.store, self.catalog, self.config)
        self.compactor = TombstoneCompactorService(self.store, self.catalog, self.config)
        self.search = BerthSearchExecService(self.catalog, self.config)

        base_slots = [
            _slot("S-LIVE-1", "Q1", "B01", "IMO9810001", 16.8),
            _slot("S-LIVE-2", "Q1", "B02", "IMO9810002", 15.8),
            _slot("S-DEAD-1", "Q2", "B05", "IMO9810003", 14.2),
            _slot("S-DEAD-2", "Q2", "B06", "IMO9810004", 13.8),
        ]
        self.catalog.publish_epoch("ep1", base_slots, self.seg_svc.build_segment(base_slots).snapshot)
        self.withdraw.withdraw_vessels(
            VesselWithdrawalRequest(
                storm_notice_id="STORM-CMP",
                quay_codes=("Q2",),
                reason="Q2封港撤船",
                version_tag="ep2-withdrawn",
            )
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_inspect_plan_detects_tombstone_ratio_and_need_for_compaction(self) -> None:
        """合并评估计划正确统计存活泊位数、墓碑占比（50%）与待清理墓碑登记数。"""
        plan = self.compactor.inspect_plan()
        self.assertEqual(plan.live_slot_count, 2)
        self.assertEqual(plan.tombstone_slot_count, 2)
        self.assertAlmostEqual(plan.tombstone_ratio, 0.5, places=4)
        self.assertEqual(plan.uncompacted_registry_count, 2)
        self.assertTrue(plan.should_compact)

    def test_compaction_purges_tombstones_with_zero_ghost_berths(self) -> None:
        """清零合并发布零墓碑新世代，存活泊位守恒且搜索结果无僵尸泊位。"""
        report = self.compactor.compact_active_epoch(retain_recent_epochs=2, version_tag="ep3-clean")
        self.assertEqual(report.purged_tombstone_slots, 2)
        self.assertEqual(report.compacted_registry_rows, 2)
        self.assertEqual(report.surviving_live_slots, 2)
        self.assertEqual(report.ghost_berths_remaining, 0)

        active = self.catalog.load_active_snapshot()
        self.assertEqual(len(active.tombstoned_slots()), 0)
        self.assertEqual(len(active.live_slots()), 2)

        resp = self.search.search_single(
            BerthSearchQuery(query_id="Q-POST-CMP", required_draft_m=10.0, require_ukc_margin=False, top_k=10)
        )
        self.assertEqual({h.slot_key for h in resp.hits}, {"S-LIVE-1", "S-LIVE-2"})

    def test_compaction_marks_tombstone_registry_as_compacted(self) -> None:
        """合并后 tombstone_registry 中所有未合并项均标记为 compacted=True。"""
        self.assertEqual(len(self.compactor.list_tombstones(only_uncompacted=True)), 2)
        self.compactor.compact_active_epoch()
        self.assertEqual(len(self.compactor.list_tombstones(only_uncompacted=True)), 0)
        self.assertEqual(len(self.compactor.list_tombstones(only_uncompacted=False)), 2)

    def test_compaction_reclaims_old_epochs_beyond_retention(self) -> None:
        """连续发布多个世代后执行合并，回收超出保留窗口且未被凭证锚定的历史旧世代段。"""
        s_extra = [_slot("S-LIVE-1", "Q1", "B01", "IMO9810001", 16.8)]
        for tag in ("ep3", "ep4", "ep5", "ep6"):
            self.catalog.publish_epoch(tag, s_extra, self.seg_svc.build_segment(s_extra).snapshot)

        report = self.compactor.compact_active_epoch(retain_recent_epochs=2)
        # 超出保留窗口且未被任何撤单凭证引用的旧世代被回收（ep3/ep4/ep5）
        self.assertGreaterEqual(len(report.reclaimed_epoch_ids), 2)
        self.assertNotIn(report.target_epoch_id, report.reclaimed_epoch_ids)
        # 定向撤船凭证引用的基线世代 ep1/ep2 即便超出保留窗口也绝不进入回收
        self.assertNotIn(1, report.reclaimed_epoch_ids)
        self.assertNotIn(2, report.reclaimed_epoch_ids)
        protected = self.catalog.load_epoch_snapshot(1)
        self.assertEqual(len(protected.live_slots()), 4)

    def test_compaction_pins_voucher_baseline_epochs_against_reclamation(self) -> None:
        """被撤船凭证引用的基线世代在任何保留窗口下都受保护，评估计划显式列出锚定世代。"""
        plan = self.compactor.inspect_plan()
        self.assertEqual(set(plan.voucher_protected_epoch_ids), {1, 2})
        self.assertNotIn(1, plan.reclaimable_epoch_ids)
        self.assertNotIn(2, plan.reclaimable_epoch_ids)

        report = self.compactor.compact_active_epoch(retain_recent_epochs=1)
        self.assertNotIn(1, report.reclaimed_epoch_ids)
        self.assertNotIn(2, report.reclaimed_epoch_ids)
        # 凭证基线的完整快照仍可加载，回退余地不被清理破坏
        self.assertEqual(len(self.catalog.load_epoch_snapshot(2).slots), 4)
        self.assertEqual(len(self.catalog.load_epoch_snapshot(1).live_slots()), 4)

    def test_compaction_respects_pinned_rollback_anchor_epoch(self) -> None:
        """显式锚定的历史安全世代在旧段回收中受到保护不会被删除。"""
        report = self.compactor.compact_active_epoch(retain_recent_epochs=1, pinned_epoch_ids=(1,))
        self.assertNotIn(1, report.reclaimed_epoch_ids)
        snap1 = self.catalog.load_epoch_snapshot(1)
        self.assertEqual(len(snap1.live_slots()), 4)

    def test_compaction_records_run_history_and_guards_cas_lock(self) -> None:
        """过期锁版本触发 CAS 冲突，正常合并记录写入 compaction_runs 历史表。"""
        ptr = self.catalog.get_active_pointer()
        assert ptr is not None
        with self.assertRaises(EpochConflictError):
            self.compactor.compact_active_epoch(expected_lock_version=ptr.lock_version - 1)

        self.compactor.compact_active_epoch(expected_lock_version=ptr.lock_version)
        runs = self.compactor.list_runs()
        self.assertEqual(len(runs), 1)
        self.assertEqual(runs[0]["purged_tombstones"], 2)


if __name__ == "__main__":
    unittest.main()
