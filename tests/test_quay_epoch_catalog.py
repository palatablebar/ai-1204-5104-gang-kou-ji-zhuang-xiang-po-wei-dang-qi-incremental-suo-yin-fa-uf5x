"""M3 单元测试：SQLite WAL 泊位索引世代发布、CAS 乐观锁冲突防护（TRAP-26）与旧段回收。"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from berth_slot_index.core.quay_wal_store import QuayWalStore, load_terminal_config
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.quay_epoch_catalog.contracts import (
    EpochConflictError,
    EpochNotFoundError,
)
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from berth_slot_index.vessel_delta_ingest.contracts import BerthSlotSpec


def _slot(slot_key: str, draft_m: float = 15.0) -> BerthSlotSpec:
    return BerthSlotSpec(
        slot_key=slot_key,
        quay_code="Q1",
        berth_no="B01",
        vessel_imo="IMO9811001",
        voyage_code="V-1",
        start_ts_utc="2026-12-04T00:00:00Z",
        end_ts_utc="2026-12-04T08:00:00Z",
        draft_depth_m=draft_m,
        crane_count=6,
        reefer_plugs=300,
        cargo_tags=("reefer",),
    )


class TestQuayEpochCatalog(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "catalog_wal.db"
        self.store = QuayWalStore(self.db_path)
        self.config = load_terminal_config()
        self.seg_svc = DraftInvertedSegService(self.config)
        self.catalog = QuayEpochCatalogService(self.store)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_wal_mode_enabled_and_initial_publish(self) -> None:
        """确认 SQLite WAL 模式开启且首个世代原子初始化活跃指针。"""
        self.assertEqual(self.store.journal_mode(), "wal")
        slots = [_slot("S-1")]
        seg = self.seg_svc.build_segment(slots).snapshot
        meta, ptr = self.catalog.publish_epoch("v1", slots, seg, expected_lock_version=0)
        self.assertEqual(meta.epoch_id, 1)
        self.assertEqual(ptr.active_epoch_id, 1)
        self.assertEqual(ptr.lock_version, 1)

    def test_trap26_stale_cas_lock_rejected_atomically(self) -> None:
        """TRAP-26: 并发写手持有过期 lock_version 发布新世代时触发 CAS 冲突且零脏写入。"""
        s1 = [_slot("S-1")]
        s2 = [_slot("S-1"), _slot("S-2", draft_m=16.0)]
        self.catalog.publish_epoch("v1", s1, self.seg_svc.build_segment(s1).snapshot, expected_lock_version=0)
        self.catalog.publish_epoch("v2", s2, self.seg_svc.build_segment(s2).snapshot, expected_lock_version=1)

        s3 = [_slot("S-STALE")]
        with self.assertRaises(EpochConflictError) as ctx:
            self.catalog.publish_epoch(
                "v3-stale",
                s3,
                self.seg_svc.build_segment(s3).snapshot,
                expected_lock_version=1,  # 实际已是 2
            )
        self.assertEqual(ctx.exception.actual_lock_version, 2)
        # 确认失败事务完全回滚，世代数仍为 2 且活跃指针未动
        self.assertEqual(len(self.catalog.list_epochs()), 2)
        ptr = self.catalog.get_active_pointer()
        assert ptr is not None
        self.assertEqual(ptr.active_epoch_id, 2)
        self.assertEqual(ptr.lock_version, 2)

    def test_trap26_atomic_switch_active_epoch_and_lock_increment(self) -> None:
        """TRAP-26: CAS 原子切换活跃指针回历史世代并递增 lock_version。"""
        s1 = [_slot("S-1")]
        s2 = [_slot("S-1"), _slot("S-2")]
        m1, _ = self.catalog.publish_epoch("v1", s1, self.seg_svc.build_segment(s1).snapshot)
        m2, p2 = self.catalog.publish_epoch("v2", s2, self.seg_svc.build_segment(s2).snapshot)

        with self.assertRaises(EpochConflictError):
            self.catalog.switch_active_epoch(m1.epoch_id, expected_lock_version=p2.lock_version - 1)

        restored_meta, new_ptr, prev_id = self.catalog.switch_active_epoch(
            m1.epoch_id,
            expected_lock_version=p2.lock_version,
        )
        self.assertEqual(prev_id, m2.epoch_id)
        self.assertEqual(restored_meta.epoch_id, m1.epoch_id)
        self.assertEqual(new_ptr.active_epoch_id, m1.epoch_id)
        self.assertEqual(new_ptr.lock_version, p2.lock_version + 1)

    def test_duplicate_version_tag_raises_conflict_and_preserves_state(self) -> None:
        """重复的 version_tag 触发唯一性冲突并保持原有活跃快照不变。"""
        s1 = [_slot("S-1")]
        self.catalog.publish_epoch("dup-tag", s1, self.seg_svc.build_segment(s1).snapshot)
        with self.assertRaises(EpochConflictError):
            self.catalog.publish_epoch("dup-tag", s1, self.seg_svc.build_segment(s1).snapshot)
        self.assertEqual(len(self.catalog.list_epochs()), 1)

    def test_load_active_snapshot_before_publish_raises_not_found(self) -> None:
        """空库读取活跃快照抛出 EpochNotFoundError。"""
        with self.assertRaises(EpochNotFoundError):
            self.catalog.load_active_snapshot()

    def test_reclaim_old_epochs_preserves_active_and_pinned(self) -> None:
        """回收过期世代时绝不回收活跃世代与显式锚定世代，且被回收世代不可切回。"""
        for idx in range(1, 6):
            slots = [_slot(f"S-{idx}")]
            self.catalog.publish_epoch(f"v{idx}", slots, self.seg_svc.build_segment(slots).snapshot)

        reclaimed = self.catalog.reclaim_old_epochs(retain_recent=2, pinned_epoch_ids=(1,))
        self.assertEqual(reclaimed, [2, 3])
        ptr = self.catalog.get_active_pointer()
        assert ptr is not None
        with self.assertRaises(EpochNotFoundError):
            self.catalog.switch_active_epoch(2, expected_lock_version=ptr.lock_version)


if __name__ == "__main__":
    unittest.main()
