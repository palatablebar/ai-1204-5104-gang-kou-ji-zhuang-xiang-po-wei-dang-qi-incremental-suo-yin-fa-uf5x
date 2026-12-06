"""M1 单元测试：船舶靠泊增量事件解析、半开时间窗边界（TRAP-23）与脏数据幂等隔离（TRAP-25）。"""

from __future__ import annotations

import math
import unittest
from pathlib import Path

from berth_slot_index.core.quay_wal_store import load_terminal_config
from berth_slot_index.vessel_delta_ingest.service import VesselDeltaIngestService


def _make_raw_event(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "event_id": "EV-1",
        "op": "UPSERT",
        "slot_key": "YS4-Q1-B01-00",
        "quay_code": "Q1",
        "berth_no": "B01",
        "vessel_imo": "IMO9811001",
        "voyage_code": "V-01",
        "start_ts": "2026-12-04T00:00:00Z",
        "end_ts": "2026-12-04T08:00:00Z",
        "draft_depth_m": 15.5,
        "crane_count": 6,
        "reefer_plugs": 320,
        "cargo_tags": ["ulcv", "reefer"],
    }
    base.update(overrides)
    return base


class TestVesselDeltaIngest(unittest.TestCase):
    def setUp(self) -> None:
        self.config = load_terminal_config()
        self.svc = VesselDeltaIngestService(self.config)

    def test_trap23_half_open_exact_adjacency_allowed(self) -> None:
        """TRAP-23: 同一泊位半开区间 [00:00, 08:00) 与 [08:00, 16:00) 精确邻接不冲突。"""
        ev1 = _make_raw_event(
            event_id="EV-ADJ-1",
            slot_key="S-ADJ-1",
            start_ts="2026-12-04T00:00:00Z",
            end_ts="2026-12-04T08:00:00Z",
        )
        ev2 = _make_raw_event(
            event_id="EV-ADJ-2",
            slot_key="S-ADJ-2",
            vessel_imo="IMO9811002",
            voyage_code="V-02",
            start_ts="2026-12-04T08:00:00Z",
            end_ts="2026-12-04T16:00:00Z",
        )
        res = self.svc.ingest_batch("B-ADJ", [ev1, ev2])
        self.assertEqual(len(res.accepted_upserts), 2)
        self.assertEqual(len(res.quarantined), 0)
        self.assertFalse(self.svc.check_overlap(res.accepted_upserts[0], res.accepted_upserts[1]))

    def test_trap23_overlap_and_timezone_normalization_detected(self) -> None:
        """TRAP-23: 带 +08:00 偏移的窗口归一化为 UTC 后检出 1 分钟重叠并拒绝，零长度窗口亦被拦截。"""
        ev1 = _make_raw_event(
            event_id="EV-TZ-1",
            slot_key="S-TZ-1",
            start_ts="2026-12-04T08:00:00+08:00",  # 00:00Z
            end_ts="2026-12-04T16:01:00+08:00",    # 08:01Z
        )
        ev2 = _make_raw_event(
            event_id="EV-TZ-2",
            slot_key="S-TZ-2",
            vessel_imo="IMO9811003",
            voyage_code="V-03",
            start_ts="2026-12-04T08:00:00Z",
            end_ts="2026-12-04T14:00:00Z",
        )
        ev_zero = _make_raw_event(
            event_id="EV-ZERO",
            slot_key="S-ZERO",
            berth_no="B02",
            start_ts="2026-12-04T10:00:00Z",
            end_ts="2026-12-04T10:00:00Z",
        )
        res = self.svc.ingest_batch("B-OVL", [ev1, ev2, ev_zero])
        self.assertEqual(len(res.accepted_upserts), 1)
        self.assertEqual(res.accepted_upserts[0].start_ts_utc, "2026-12-04T00:00:00Z")
        codes = {q.event_id: q.code for q in res.quarantined}
        self.assertEqual(codes["EV-TZ-2"], "BERTH_WINDOW_OVERLAP")
        self.assertEqual(codes["EV-ZERO"], "EMPTY_OR_REVERSED_WINDOW")

    def test_trap25_idempotent_dedup_and_dirty_bounds_quarantine(self) -> None:
        """TRAP-25: 重复事件幂等去重，NaN/负水深/非法 IMO/缺字段隔离而不污染干净批次。"""
        clean = _make_raw_event(event_id="EV-CLEAN-1", slot_key="S-CLEAN-1")
        dup = _make_raw_event(event_id="EV-CLEAN-1-RETRY", slot_key="S-CLEAN-1")
        nan_draft = _make_raw_event(
            event_id="EV-NAN",
            slot_key="S-NAN",
            berth_no="B02",
            draft_depth_m=math.nan,
        )
        neg_draft = _make_raw_event(
            event_id="EV-NEG",
            slot_key="S-NEG",
            berth_no="B03",
            draft_depth_m=-2.0,
        )
        bad_imo = _make_raw_event(
            event_id="EV-IMO",
            slot_key="S-IMO",
            berth_no="B04",
            vessel_imo="BAD123",
        )
        non_dict = "corrupted-line"

        res = self.svc.ingest_batch("B-DIRTY", [clean, dup, nan_draft, neg_draft, bad_imo, non_dict])
        self.assertEqual(len(res.accepted_upserts), 1)
        self.assertEqual(res.duplicate_event_ids, ("EV-CLEAN-1-RETRY",))
        codes = {q.event_id: q.code for q in res.quarantined}
        self.assertEqual(codes["EV-NAN"], "INVALID_NUMERIC_FIELD")
        self.assertEqual(codes["EV-NEG"], "DRAFT_OUT_OF_RANGE")
        self.assertEqual(codes["EV-IMO"], "INVALID_IMO")
        self.assertEqual(codes["UNKNOWN"], "MALFORMED_RECORD")

    def test_withdraw_op_removes_existing_slot_and_quarantines_missing(self) -> None:
        """WITHDRAW 增量事件可移除已存在档期，对不存在的 slot_key 记录隔离告警。"""
        first = self.svc.ingest_batch("B-1", [_make_raw_event(slot_key="S-LIVE-1")])
        withdraw_ok = {"event_id": "EV-W1", "op": "WITHDRAW", "slot_key": "S-LIVE-1"}
        withdraw_miss = {"event_id": "EV-W2", "op": "WITHDRAW", "slot_key": "S-NO-SUCH"}
        second = self.svc.ingest_batch(
            "B-2",
            [withdraw_ok, withdraw_miss],
            existing_live_slots=first.merged_live_slots,
        )
        self.assertEqual(second.accepted_withdrawals, ("S-LIVE-1",))
        self.assertEqual(len(second.merged_live_slots), 0)
        self.assertEqual(second.quarantined[0].code, "WITHDRAW_TARGET_MISSING")

    def test_same_slot_key_update_replaces_without_self_conflict(self) -> None:
        """同 slot_key 的修订事件覆盖旧窗而不与自身旧记录误报泊位重叠。"""
        initial = self.svc.ingest_batch("B-INIT", [_make_raw_event(slot_key="S-UPD-1", draft_depth_m=15.0)])
        updated = self.svc.ingest_batch(
            "B-UPD",
            [
                _make_raw_event(
                    event_id="EV-UPD",
                    slot_key="S-UPD-1",
                    start_ts="2026-12-04T01:00:00Z",
                    end_ts="2026-12-04T09:00:00Z",
                    draft_depth_m=16.0,
                )
            ],
            existing_live_slots=initial.merged_live_slots,
        )
        self.assertEqual(len(updated.quarantined), 0)
        self.assertEqual(len(updated.merged_live_slots), 1)
        self.assertEqual(updated.merged_live_slots[0].draft_depth_m, 16.0)

    def test_sample_degraded_file_isolation(self) -> None:
        """验证仓库自带脏数据样例能精确分离 2 条合法邻接窗、1 条重复与 4 条异常。"""
        sample_path = Path(__file__).resolve().parents[1] / "sample_data" / "berth_schedule_degraded.json"
        res = self.svc.ingest_json_file(sample_path)
        self.assertEqual(len(res.accepted_upserts), 2)
        self.assertEqual(len(res.duplicate_event_ids), 1)
        self.assertEqual(len(res.quarantined), 4)
        self.assertEqual(len(res.merged_live_slots), 2)


if __name__ == "__main__":
    unittest.main()
