"""M2 单元测试：水深/岸桥/冷箱倒排索引段构建、确定性哈希与空段保护（TRAP-54）。"""

from __future__ import annotations

import unittest

from berth_slot_index.core.quay_wal_store import load_terminal_config
from berth_slot_index.draft_inverted_seg.contracts import InvertedSegmentSnapshot
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.vessel_delta_ingest.contracts import BerthSlotSpec


def _slot(
    slot_key: str,
    draft_m: float = 15.5,
    cranes: int = 6,
    reefer: int = 350,
    start_ts: str = "2026-12-04T02:00:00Z",
    end_ts: str = "2026-12-04T05:00:00Z",
    tags: tuple[str, ...] = ("ulcv", "reefer"),
    is_tombstone: bool = False,
) -> BerthSlotSpec:
    return BerthSlotSpec(
        slot_key=slot_key,
        quay_code="Q1",
        berth_no="B01",
        vessel_imo="IMO9811001",
        voyage_code="V-100",
        start_ts_utc=start_ts,
        end_ts_utc=end_ts,
        draft_depth_m=draft_m,
        crane_count=cranes,
        reefer_plugs=reefer,
        cargo_tags=tags,
        is_tombstone=is_tombstone,
    )


class TestDraftInvertedSeg(unittest.TestCase):
    def setUp(self) -> None:
        self.config = load_terminal_config()
        self.svc = DraftInvertedSegService(self.config)

    def test_trap54_order_invariant_deterministic_digest(self) -> None:
        """TRAP-54: 相同泊位集合按任意顺序输入生成的倒排段 SHA-256 摘要完全一致。"""
        s1 = _slot("SLOT-A", draft_m=16.5, cranes=8, reefer=620)
        s2 = _slot("SLOT-B", draft_m=13.5, cranes=4, reefer=180, tags=("feeder", "cold_chain"))
        s3 = _slot("SLOT-C", draft_m=15.0, cranes=6, reefer=310, tags=("hazmat_dg",))

        rep_abc = self.svc.build_segment([s1, s2, s3], built_utc="2026-12-04T00:00:00Z")
        rep_cba = self.svc.build_segment([s3, s1, s2], built_utc="2026-12-04T00:00:00Z")
        self.assertEqual(rep_abc.snapshot.segment_digest, rep_cba.snapshot.segment_digest)
        self.assertEqual(rep_abc.snapshot.doc_count, 3)
        self.assertEqual(rep_abc.snapshot.avg_doc_len, rep_cba.snapshot.avg_doc_len)

    def test_trap54_empty_segment_and_all_tombstone_no_zero_division(self) -> None:
        """TRAP-54: 空段或全墓碑输入构建安全输出 doc_count=0、avg_doc_len=0.0，无除零异常。"""
        empty_rep = self.svc.build_segment([])
        self.assertEqual(empty_rep.snapshot.doc_count, 0)
        self.assertEqual(empty_rep.snapshot.avg_doc_len, 0.0)
        self.assertEqual(len(empty_rep.snapshot.postings), 0)

        tomb_only = self.svc.build_segment([_slot("SLOT-DEAD", is_tombstone=True)])
        self.assertEqual(tomb_only.snapshot.doc_count, 0)
        self.assertEqual(tomb_only.skipped_tombstones, 1)
        self.assertEqual(tomb_only.snapshot.segment_digest, empty_rep.snapshot.segment_digest)

    def test_trap54_draft_bucket_float_boundary_consistency(self) -> None:
        """TRAP-54: 浮点边界吃水（如 14.7 + 0.8 = 15.500000000000002）离散到精确水深桶。"""
        s = _slot("SLOT-EDGE", draft_m=15.5)
        rep = self.svc.build_segment([s])
        req_token = self.svc.required_draft_bucket_token(14.7, include_ukc=True)
        self.assertEqual(req_token, "draft_ge:15.50")
        self.assertIn("SLOT-EDGE", self.svc.lookup_term_postings(rep.snapshot, req_token))
        self.assertNotIn("SLOT-EDGE", self.svc.lookup_term_postings(rep.snapshot, "draft_ge:16.00"))

    def test_half_open_hour_buckets_exclude_exact_end_hour(self) -> None:
        """小时桶倒排严格遵循半开区间 [02:00, 05:00)，仅包含 02/03/04 不含 05。"""
        s = _slot("SLOT-HR", start_ts="2026-12-04T02:00:00Z", end_ts="2026-12-04T05:00:00Z")
        rep = self.svc.build_segment([s])
        self.assertIn("SLOT-HR", self.svc.lookup_term_postings(rep.snapshot, "hour:20261204T02"))
        self.assertIn("SLOT-HR", self.svc.lookup_term_postings(rep.snapshot, "hour:20261204T04"))
        self.assertNotIn("SLOT-HR", self.svc.lookup_term_postings(rep.snapshot, "hour:20261204T05"))

    def test_segment_storage_roundtrip_preserves_digest_and_postings(self) -> None:
        """倒排段序列化为 JSON 字典再反序列化后完全等价。"""
        rep = self.svc.build_segment([_slot("SLOT-RT-1"), _slot("SLOT-RT-2", draft_m=17.0)])
        p_dict, s_dict = rep.snapshot.to_storage_dicts()
        restored = InvertedSegmentSnapshot.from_storage_dicts(p_dict, s_dict)
        self.assertEqual(restored.segment_digest, rep.snapshot.segment_digest)
        self.assertEqual(restored.doc_lengths, rep.snapshot.doc_lengths)
        self.assertEqual(restored.postings["draft_ge:17.00"][0].slot_key, "SLOT-RT-2")

    def test_diff_segments_reports_added_and_removed_slots(self) -> None:
        """段差异比对精确识别新增/移除泊位与词项。"""
        seg1 = self.svc.build_segment([_slot("SLOT-1", tags=("reefer",))]).snapshot
        seg2 = self.svc.build_segment([_slot("SLOT-2", tags=("hazmat_dg",))]).snapshot
        diff = self.svc.diff_segments(seg1, seg2)
        self.assertFalse(diff.identical)
        self.assertEqual(diff.added_slots, ("SLOT-2",))
        self.assertEqual(diff.removed_slots, ("SLOT-1",))
        self.assertIn("tag:hazmat_dg", diff.added_terms)
        self.assertIn("tag:reefer", diff.removed_terms)


if __name__ == "__main__":
    unittest.main()
