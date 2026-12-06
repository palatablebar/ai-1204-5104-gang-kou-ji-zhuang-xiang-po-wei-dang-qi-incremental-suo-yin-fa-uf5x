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

    def _reparent_epoch(self, epoch_id: int, new_parent_id: int | None) -> None:
        with self.store.write_transaction() as conn:
            conn.execute(
                "UPDATE index_epochs SET parent_epoch_id = ? WHERE epoch_id = ?",
                (new_parent_id, epoch_id),
            )

    def test_explicit_rollback_to_side_branch_is_rejected(self) -> None:
        """显式回滚目标不在当前世代血缘上（旁支）时拒绝且不签发凭证。"""
        ep3_slots = self.ep2_slots + [_slot("S-Q1-2", "Q1", "B02", "IMO9800100", 16.0)]
        m3, _ = self.catalog.publish_epoch("ep3", ep3_slots, self.seg_svc.build_segment(ep3_slots).snapshot)
        # 将活跃尖峰 ep3 改挂 ep1，使 ep2 脱离当前血缘成为旁支
        self._reparent_epoch(m3.epoch_id, self.m1.epoch_id)

        with self.assertRaises(EpochNotFoundError):
            self.mgr.rollback_for_storm(
                StormRollbackRequest(
                    storm_notice_id="STORM-SIDE-BRANCH",
                    target_epoch_id=self.m2.epoch_id,
                )
            )
        self.assertEqual(len(self.mgr.list_vouchers()), 0)
        ptr = self.catalog.get_active_pointer()
        assert ptr is not None
        self.assertEqual(ptr.active_epoch_id, m3.epoch_id)

    def test_auto_rollback_follows_lineage_never_jumps_to_side_branch(self) -> None:
        """自动回滚沿血缘选择 ep1，编号更大的旁支 ep2 被跳过并在切换后标记 ABANDONED。"""
        ep3_slots = self.ep2_slots + [_slot("S-Q1-2", "Q1", "B02", "IMO9800100", 16.0)]
        m3, _ = self.catalog.publish_epoch("ep3", ep3_slots, self.seg_svc.build_segment(ep3_slots).snapshot)
        self._reparent_epoch(m3.epoch_id, self.m1.epoch_id)

        out = self.mgr.rollback_for_storm(StormRollbackRequest(storm_notice_id="STORM-LINEAGE-AUTO"))
        self.assertEqual(out.new_active_epoch_id, self.m1.epoch_id)

        statuses = {ep.epoch_id: ep.status for ep in self.catalog.list_epochs()}
        self.assertEqual(statuses[self.m2.epoch_id], "ABANDONED")
        self.assertEqual(statuses[m3.epoch_id], "ROLLED_BACK")
        self.assertEqual(statuses[self.m1.epoch_id], "ACTIVE")

        # 旁支废弃世代在后续自动回滚选择中持续失效
        safe = self.catalog.find_previous_safe_epoch(exclude_epoch_id=self.m1.epoch_id)
        self.assertIsNone(safe)

    def test_at_risk_quay_filter_skips_risky_ancestor_to_clean_epoch(self) -> None:
        """涉险泊区过滤：自动回滚逐代跳过仍含涉险船期的世代，落在最近的清洁代。"""
        with tempfile.TemporaryDirectory() as risk_dir:
            r_store = QuayWalStore(Path(risk_dir) / "risk.db")
            r_cat = QuayEpochCatalogService(r_store)
            r_mgr = StormWithdrawMgrService(r_store, r_cat, self.config)

            clean = [_slot("R-Q1-1", "Q1", "B01", "IMO9801001", 16.0)]
            risky = clean + [_slot("R-Q2-1", "Q2", "B05", "IMO9801002", 14.0)]
            tip = risky + [_slot("R-Q1-2", "Q1", "B02", "IMO9801003", 15.0)]
            r1, _ = r_cat.publish_epoch("risk-ep1", clean, self.seg_svc.build_segment(clean).snapshot)
            r2, _ = r_cat.publish_epoch("risk-ep2", risky, self.seg_svc.build_segment(risky).snapshot)
            r3, _ = r_cat.publish_epoch("risk-ep3", tip, self.seg_svc.build_segment(tip).snapshot)

            out = r_mgr.rollback_for_storm(
                StormRollbackRequest(
                    storm_notice_id="STORM-Q2-AT-RISK",
                    affected_quay_codes=("Q2",),
                )
            )
            # ep3 为当前尖峰跳过；ep2 仍含 Q2 涉险船期跳过；清洁代 ep1 命中
            self.assertEqual(out.new_active_epoch_id, r1.epoch_id)
            self.assertEqual(out.voucher.affected_vessels, ("IMO9801002", "IMO9801003"))
            statuses = {ep.epoch_id: ep.status for ep in r_cat.list_epochs()}
            # 尖峰 ep3 回滚废弃；ep2 仍在血缘上保留 SUPERSEDED（仅因涉险被跳过，并非旁支）
            self.assertEqual(statuses[r3.epoch_id], "ROLLED_BACK")
            self.assertEqual(statuses[r2.epoch_id], "SUPERSEDED")
            self.assertEqual(statuses[r1.epoch_id], "ACTIVE")

    def test_at_risk_imo_filter_raises_when_no_clean_ancestor_exists(self) -> None:
        """血缘上所有世代都含涉险船舶时，自动回滚不得落到涉险旧代，抛出 EpochNotFoundError。"""
        with tempfile.TemporaryDirectory() as no_clean_dir:
            n_store = QuayWalStore(Path(no_clean_dir) / "noclean.db")
            n_cat = QuayEpochCatalogService(n_store)
            n_mgr = StormWithdrawMgrService(n_store, n_cat, self.config)

            s1 = [_slot("N-1", "Q1", "B01", "IMO9802001", 15.0)]
            s2 = s1 + [_slot("N-2", "Q1", "B02", "IMO9802002", 15.0)]
            n_cat.publish_epoch("nc-ep1", s1, self.seg_svc.build_segment(s1).snapshot)
            n_cat.publish_epoch("nc-ep2", s2, self.seg_svc.build_segment(s2).snapshot)

            with self.assertRaises(EpochNotFoundError):
                n_mgr.rollback_for_storm(
                    StormRollbackRequest(
                        storm_notice_id="STORM-NO-CLEAN",
                        affected_vessel_imos=("IMO9802001",),
                    )
                )
            self.assertEqual(len(n_mgr.list_vouchers()), 0)

    def test_abandoned_branch_stays_invalid_after_upstream_republish(self) -> None:
        """上游船期更新重新发布后，废弃分支在当前检索与回滚目标选择中持续失效。"""
        ep3_slots = self.ep2_slots + [_slot("S-Q1-2", "Q1", "B02", "IMO9800100", 16.0)]
        m3, _ = self.catalog.publish_epoch("ep3", ep3_slots, self.seg_svc.build_segment(ep3_slots).snapshot)
        self._reparent_epoch(m3.epoch_id, self.m1.epoch_id)

        # 回滚到清洁血缘 ep1，ep2 旁支标记 ABANDONED
        self.mgr.rollback_for_storm(StormRollbackRequest(storm_notice_id="STORM-REPUBLISH"))
        self.assertEqual(
            self.catalog.get_active_pointer().active_epoch_id,  # type: ignore[union-attr]
            self.m1.epoch_id,
        )

        # 上游修正后基于当前活跃世代重新发布
        corrected = self.ep1_slots + [_slot("S-Q1-FIX", "Q1", "B03", "IMO9800200", 16.2)]
        m4, _ = self.catalog.publish_epoch(
            "ep4-republished", corrected, self.seg_svc.build_segment(corrected).snapshot
        )
        self.assertEqual(m4.parent_epoch_id, self.m1.epoch_id)

        # 新血缘上自动安全世代只能是 ep1；旁支 ep2/ep3 不再可选
        safe = self.catalog.find_previous_safe_epoch(exclude_epoch_id=m4.epoch_id)
        assert safe is not None
        self.assertEqual(safe.epoch_id, self.m1.epoch_id)
        self.assertFalse(self.catalog.is_on_active_lineage(self.m2.epoch_id))

        # 当前检索视图绝不泄漏废弃分支的涉险船舶
        resp = self.search.search_single(
            BerthSearchQuery(query_id="Q-AFTER-REPUBLISH", required_draft_m=10.0, require_ukc_margin=False, top_k=20)
        )
        returned_imos = {h.vessel_imo for h in resp.hits}
        self.assertNotIn("IMO9800099", returned_imos)
        self.assertNotIn("IMO9800100", returned_imos)
        self.assertIn("IMO9800200", returned_imos)


if __name__ == "__main__":
    unittest.main()
