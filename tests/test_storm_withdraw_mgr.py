"""M5 单元测试：临时封港全世代原子回滚、定向撤船与防篡改撤单凭证签发。"""

from __future__ import annotations

import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from berth_slot_index.berth_search_exec.contracts import BerthSearchQuery
from berth_slot_index.berth_search_exec.service import BerthSearchExecService
from berth_slot_index.core.quay_wal_store import QuayWalStore, load_terminal_config
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.quay_epoch_catalog.contracts import EpochConflictError, EpochNotFoundError
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from berth_slot_index.storm_withdraw_mgr.contracts import (
    StormRollbackRequest,
    VesselWithdrawalRequest,
)
from berth_slot_index.storm_withdraw_mgr.service import StormWithdrawMgrService
from berth_slot_index.vessel_delta_ingest.contracts import BerthSlotSpec


def _slot(slot_key: str, quay: str, berth: str, imo: str, draft_m: float = 15.0) -> BerthSlotSpec:
    return BerthSlotSpec(
        slot_key=slot_key,
        quay_code=quay,
        berth_no=berth,
        vessel_imo=imo,
        voyage_code="V-10",
        start_ts_utc="2026-12-04T00:00:00Z",
        end_ts_utc="2026-12-04T10:00:00Z",
        draft_depth_m=draft_m,
        crane_count=6,
        reefer_plugs=300,
        cargo_tags=("reefer", "ulcv"),
    )


class TestStormWithdrawMgr(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self._tmp.name)
        self.store = QuayWalStore(self.tmp_path / "storm_wal.db")
        self.config = load_terminal_config()
        self.seg_svc = DraftInvertedSegService(self.config)
        self.catalog = QuayEpochCatalogService(self.store)
        self.mgr = StormWithdrawMgrService(store=self.store, catalog=self.catalog, config=self.config)
        self.search = BerthSearchExecService(catalog=self.catalog, config=self.config)

        self.ep1_slots = [
            _slot("S-Q1-1", "Q1", "B01", "IMO9800001", 16.5),
            _slot("S-Q2-1", "Q2", "B05", "IMO9800002", 14.5),
        ]
        self.ep2_slots = self.ep1_slots + [
            _slot("S-Q2-STORM", "Q2", "B06", "IMO9800099", 15.0),
        ]
        self.m1, _ = self.catalog.publish_epoch("ep1", self.ep1_slots, self.seg_svc.build_segment(self.ep1_slots).snapshot)
        self.m2, self.p2 = self.catalog.publish_epoch("ep2", self.ep2_slots, self.seg_svc.build_segment(self.ep2_slots).snapshot)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_storm_rollback_restores_safe_epoch_and_writes_atomic_voucher(self) -> None:
        """临时封港全世代原子回滚切回安全世代，签发可验签凭证并原子落盘 JSON。"""
        voucher_file = self.tmp_path / "voucher_rb.json"
        out = self.mgr.rollback_for_storm(
            StormRollbackRequest(
                storm_notice_id="TYPHOON-99",
                target_epoch_id=self.m1.epoch_id,
                reason="强台风警报封港回滚",
                voucher_output_path=str(voucher_file),
            )
        )
        self.assertEqual(out.new_active_epoch_id, self.m1.epoch_id)
        self.assertEqual(out.voucher.affected_slots, ("S-Q2-STORM",))
        self.assertEqual(out.voucher.affected_vessels, ("IMO9800099",))
        self.assertEqual(out.tombstones_recorded, 1)
        self.assertTrue(self.mgr.verify_voucher(out.voucher))
        self.assertTrue(voucher_file.is_file())
        parsed = json.loads(voucher_file.read_text(encoding="utf-8"))
        self.assertEqual(parsed["signature_sha256"], out.voucher.signature_sha256)

    def test_targeted_withdrawal_marks_tombstones_and_hides_from_search(self) -> None:
        """按泊区与船舶 IMO 定向撤船后，新世代检索立即排除受影响船舶。"""
        out = self.mgr.withdraw_vessels(
            VesselWithdrawalRequest(
                storm_notice_id="GUST-Q2",
                quay_codes=("Q2",),
                reason="Q2岸线临时大风停工撤船",
            )
        )
        self.assertEqual(set(out.voucher.affected_slots), {"S-Q2-1", "S-Q2-STORM"})
        self.assertTrue(self.mgr.verify_voucher(out.voucher))

        resp = self.search.search_single(
            BerthSearchQuery(query_id="Q-POST-WD", required_draft_m=10.0, require_ukc_margin=False, top_k=10)
        )
        self.assertEqual([h.slot_key for h in resp.hits], ["S-Q1-1"])

    def test_voucher_tampering_detected_by_signature_verifier(self) -> None:
        """篡改撤单凭证受影响槽位或原因字段后签名校验必然失败。"""
        out = self.mgr.rollback_for_storm(
            StormRollbackRequest(storm_notice_id="TYPHOON-TAMPER")
        )
        self.assertTrue(self.mgr.verify_voucher(out.voucher))
        tampered = replace(out.voucher, affected_slots=())
        self.assertFalse(self.mgr.verify_voucher(tampered))

    def test_storm_rollback_rejects_stale_lock_version(self) -> None:
        """封港回滚携带过期 CAS 锁版本时被拦截，不签发虚假凭证。"""
        with self.assertRaises(EpochConflictError):
            self.mgr.rollback_for_storm(
                StormRollbackRequest(
                    storm_notice_id="TYPHOON-STALE",
                    target_epoch_id=self.m1.epoch_id,
                    expected_lock_version=self.p2.lock_version - 1,
                )
            )
        self.assertEqual(len(self.mgr.list_vouchers()), 0)

    def test_targeted_withdrawal_requires_filter_target(self) -> None:
        """未指定 IMO 或泊区代码时拒绝空撤船指令。"""
        with self.assertRaises(ValueError):
            self.mgr.withdraw_vessels(VesselWithdrawalRequest(storm_notice_id="EMPTY-REQ"))

    def test_rollback_when_no_prior_epoch_raises_not_found(self) -> None:
        """仅存在单一世代时自动寻找前序安全世代抛出 EpochNotFoundError。"""
        with tempfile.TemporaryDirectory() as single_dir:
            s_store = QuayWalStore(Path(single_dir) / "single.db")
            s_cat = QuayEpochCatalogService(s_store)
            s_mgr = StormWithdrawMgrService(s_store, s_cat, self.config)
            s_cat.publish_epoch("only-1", self.ep1_slots, self.seg_svc.build_segment(self.ep1_slots).snapshot)
            with self.assertRaises(EpochNotFoundError):
                s_mgr.rollback_for_storm(StormRollbackRequest(storm_notice_id="NO-PREV"))


if __name__ == "__main__":
    unittest.main()
