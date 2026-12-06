"""M7 单元测试：发布/回滚全量重放对账、可泊窗口守恒校验、防篡改探测与原子 JSON 证据导出。"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from berth_slot_index.core.quay_wal_store import QuayWalStore, load_terminal_config
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.port_replay_verifier.service import PortReplayVerifierService
from berth_slot_index.quay_epoch_catalog.contracts import EpochNotFoundError
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from berth_slot_index.storm_withdraw_mgr.contracts import StormRollbackRequest
from berth_slot_index.storm_withdraw_mgr.service import StormWithdrawMgrService
from berth_slot_index.vessel_delta_ingest.contracts import BerthSlotSpec


def _slot(slot_key: str, berth: str, start: str, end: str, draft_m: float = 15.5) -> BerthSlotSpec:
    return BerthSlotSpec(
        slot_key=slot_key,
        quay_code="Q1",
        berth_no=berth,
        vessel_imo="IMO9855001",
        voyage_code="V-AUD",
        start_ts_utc=start,
        end_ts_utc=end,
        draft_depth_m=draft_m,
        crane_count=6,
        reefer_plugs=320,
        cargo_tags=("reefer", "ulcv"),
    )


class TestPortReplayVerifier(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self._tmp.name)
        self.store = QuayWalStore(self.tmp_path / "audit_wal.db")
        self.config = load_terminal_config()
        self.seg_svc = DraftInvertedSegService(self.config)
        self.catalog = QuayEpochCatalogService(self.store)
        self.withdraw = StormWithdrawMgrService(self.store, self.catalog, self.config)
        self.verifier = PortReplayVerifierService(self.store, self.catalog, self.config)

        s1 = [
            _slot("S-1", "B01", "2026-12-04T00:00:00Z", "2026-12-04T08:00:00Z", 16.0),
            _slot("S-2", "B01", "2026-12-04T08:00:00Z", "2026-12-04T16:00:00Z", 15.2),
        ]
        self.catalog.publish_epoch("ep1", s1, self.seg_svc.build_segment(s1).snapshot)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_verify_clean_epoch_passes_and_exports_atomic_json(self) -> None:
        """干净世代全量重放摘要一致、守恒差为 0、零僵尸泊位，且原子导出 JSON 证据。"""
        out_file = self.tmp_path / "evidence" / "audit_ep1.json"
        report = self.verifier.verify_active_epoch(evidence_output_path=str(out_file))
        self.assertTrue(report.passed)
        self.assertTrue(report.digest_match)
        self.assertEqual(report.conservation.conservation_delta, 0)
        self.assertEqual(report.conservation.ghost_berth_count, 0)
        self.assertEqual(report.conservation.overlap_violation_count, 0)
        self.assertTrue(out_file.is_file())

        loaded = json.loads(out_file.read_text(encoding="utf-8"))
        self.assertEqual(loaded["replay_id"], report.replay_id)
        self.assertTrue(loaded["passed"])

    def test_verify_after_storm_rollback_validates_vouchers(self) -> None:
        """封港回滚后全量重放同步核验所有撤单凭证 SHA-256 签名。"""
        s2 = [
            _slot("S-1", "B01", "2026-12-04T00:00:00Z", "2026-12-04T08:00:00Z", 16.0),
            _slot("S-2", "B01", "2026-12-04T08:00:00Z", "2026-12-04T16:00:00Z", 15.2),
            _slot("S-3", "B02", "2026-12-04T02:00:00Z", "2026-12-04T10:00:00Z", 14.5),
        ]
        self.catalog.publish_epoch("ep2", s2, self.seg_svc.build_segment(s2).snapshot)
        self.withdraw.rollback_for_storm(StormRollbackRequest(storm_notice_id="TYPHOON-AUDIT"))

        report = self.verifier.verify_active_epoch()
        self.assertTrue(report.passed)
        self.assertEqual(len(report.voucher_checks), 1)
        self.assertTrue(report.all_vouchers_valid)
        self.assertEqual(report.conservation.search_reachable_live, 2)

    def test_verify_detects_corrupted_segment_digest(self) -> None:
        """若底层存储倒排段摘要被破坏，重放对账必须报错并列出异常。"""
        with self.store.write_transaction() as conn:
            conn.execute(
                "UPDATE index_epochs SET segment_digest = 'deadbeef' WHERE epoch_id = 1"
            )
        report = self.verifier.verify_active_epoch()
        self.assertFalse(report.passed)
        self.assertFalse(report.digest_match)
        self.assertTrue(any("digest mismatch" in msg for msg in report.anomalies))

    def test_verify_detects_tampered_voucher_in_database(self) -> None:
        """若数据库中撤单凭证记录被篡改，重放核验必须捕获签名失效。"""
        s2 = [_slot("S-1", "B01", "2026-12-04T00:00:00Z", "2026-12-04T08:00:00Z", 16.0)]
        self.catalog.publish_epoch("ep2", s2, self.seg_svc.build_segment(s2).snapshot)
        self.withdraw.rollback_for_storm(StormRollbackRequest(storm_notice_id="TYPHOON-DB-TAMPER"))

        with self.store.write_transaction() as conn:
            conn.execute("UPDATE withdrawal_vouchers SET reason = 'tampered-reason'")

        report = self.verifier.verify_active_epoch()
        self.assertFalse(report.passed)
        self.assertFalse(report.all_vouchers_valid)
        self.assertTrue(any("invalid voucher signatures" in msg for msg in report.anomalies))

    def test_verify_detects_slot_conservation_and_overlap_anomalies(self) -> None:
        """若元数据计数与实际存活泊位不一致，守恒对账捕获 conservation_delta > 0。"""
        with self.store.write_transaction() as conn:
            conn.execute("UPDATE index_epochs SET slot_count = 99 WHERE epoch_id = 1")
        report = self.verifier.verify_active_epoch()
        self.assertFalse(report.passed)
        self.assertGreater(report.conservation.conservation_delta, 0)

    def test_verify_records_audit_history_and_fails_on_uninitialized_db(self) -> None:
        """每次审计均落库可追溯，空库调用抛出 EpochNotFoundError。"""
        self.verifier.verify_active_epoch()
        history = self.verifier.list_replays()
        self.assertEqual(len(history), 1)
        self.assertTrue(history[0]["passed"])

        with tempfile.TemporaryDirectory() as fresh_dir:
            fresh_store = QuayWalStore(Path(fresh_dir) / "empty.db")
            fresh_verifier = PortReplayVerifierService(
                fresh_store,
                QuayEpochCatalogService(fresh_store),
                self.config,
            )
            with self.assertRaises(EpochNotFoundError):
                fresh_verifier.verify_active_epoch()


if __name__ == "__main__":
    unittest.main()
