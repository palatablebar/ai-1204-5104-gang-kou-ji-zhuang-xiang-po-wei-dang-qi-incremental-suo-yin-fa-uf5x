"""M4 单元测试：数值稳定秩融合（TRAP-31）、拼批不变性（TRAP-43）、空命中保护（TRAP-50）与防僵尸泊位/平分决胜（TRAP-53）。"""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

from berth_slot_index.berth_search_exec.contracts import BerthSearchQuery
from berth_slot_index.berth_search_exec.service import BerthSearchExecService
from berth_slot_index.core.quay_wal_store import QuayWalStore, load_terminal_config
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from berth_slot_index.vessel_delta_ingest.contracts import BerthSlotSpec


def _slot(
    slot_key: str,
    quay: str = "Q1",
    berth: str = "B01",
    imo: str = "IMO9811001",
    start_ts: str = "2026-12-04T00:00:00Z",
    end_ts: str = "2026-12-04T12:00:00Z",
    draft_m: float = 16.0,
    cranes: int = 7,
    reefer: int = 500,
    tags: tuple[str, ...] = ("ulcv", "reefer"),
    is_tombstone: bool = False,
) -> BerthSlotSpec:
    return BerthSlotSpec(
        slot_key=slot_key,
        quay_code=quay,
        berth_no=berth,
        vessel_imo=imo,
        voyage_code="V-TEST",
        start_ts_utc=start_ts,
        end_ts_utc=end_ts,
        draft_depth_m=draft_m,
        crane_count=cranes,
        reefer_plugs=reefer,
        cargo_tags=tags,
        is_tombstone=is_tombstone,
    )


class TestBerthSearchExec(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = QuayWalStore(Path(self._tmp.name) / "search_wal.db")
        self.config = load_terminal_config()
        self.seg_svc = DraftInvertedSegService(self.config)
        self.catalog = QuayEpochCatalogService(self.store)
        self.search = BerthSearchExecService(catalog=self.catalog, config=self.config)

        slots = [
            _slot("SLOT-DEEP-REEFER", quay="Q1", berth="B01", draft_m=17.0, cranes=8, reefer=800, tags=("ulcv", "reefer", "cold_chain")),
            _slot("SLOT-MID-REEFER", quay="Q1", berth="B02", imo="IMO9811002", draft_m=15.5, cranes=6, reefer=450, tags=("post_panamax", "reefer")),
            _slot("SLOT-SHALLOW", quay="Q2", berth="B05", imo="IMO9811003", draft_m=11.5, cranes=3, reefer=120, tags=("feeder",)),
            _slot("SLOT-TOMBSTONE-ZOMBIE", quay="Q1", berth="B03", imo="IMO9811999", draft_m=18.0, cranes=10, reefer=999, tags=("ulcv", "reefer"), is_tombstone=True),
        ]
        self.catalog.publish_epoch("v1", slots, self.seg_svc.build_segment(slots).snapshot)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_trap31_extreme_logit_softmax_stability(self) -> None:
        """TRAP-31: 极端尺度得分（±1e4 与 NaN/Inf）下 Softmax 校准不溢出且概率和为 1。"""
        probs_huge = self.search.calibrate_scores([10000.0, 9999.0, -10000.0])
        self.assertEqual(len(probs_huge), 3)
        self.assertTrue(all(math.isfinite(p) and p >= 0.0 for p in probs_huge))
        self.assertAlmostEqual(sum(probs_huge), 1.0, places=9)
        self.assertGreater(probs_huge[0], probs_huge[1])

        probs_nan = self.search.calibrate_scores([math.nan, math.inf, -math.inf])
        self.assertAlmostEqual(sum(probs_nan), 1.0, places=9)

        # 通过大 score_scale 验证端到端检索在极端放大尺度下仍然稳定
        q_scaled = BerthSearchQuery(
            query_id="Q-EXTREME-SCALE",
            required_draft_m=13.0,
            min_cranes=4,
            cargo_keywords=("reefer",),
            score_scale=5000.0,
            top_k=5,
        )
        resp = self.search.search_single(q_scaled)
        self.assertEqual(len(resp.hits), 2)
        self.assertAlmostEqual(sum(h.scores.calibrated_prob for h in resp.hits), 1.0, places=6)

    def test_trap43_single_vs_batch_strict_invariance(self) -> None:
        """TRAP-43: 单条检索与任意批量拼批（混入噪声/空命中查询）结果分值与排序严格一致。"""
        q_target = BerthSearchQuery(
            query_id="Q-TARGET",
            required_draft_m=14.0,
            min_cranes=5,
            min_reefer_plugs=300,
            cargo_keywords=("reefer", "ulcv"),
            top_k=5,
        )
        q_shallow = BerthSearchQuery(
            query_id="Q-SHALLOW",
            required_draft_m=9.5,
            min_cranes=2,
            cargo_keywords=("feeder",),
            top_k=5,
        )
        q_empty = BerthSearchQuery(
            query_id="Q-IMPOSSIBLE",
            required_draft_m=21.9,
            min_cranes=12,
            top_k=5,
        )

        single = self.search.search_single(q_target)
        batch_a = self.search.search_batch([q_target, q_shallow, q_empty])
        batch_b = self.search.search_batch([q_empty, q_target])

        self.assertEqual(single.to_dict(), batch_a.responses[0].to_dict())
        self.assertEqual(single.to_dict(), batch_b.responses[1].to_dict())

    def test_trap50_empty_hits_and_empty_epoch_guard(self) -> None:
        """TRAP-50: 超深吃水无命中、空世代与未发布库均安全返回空列表与结构化原因码。"""
        q_too_deep = BerthSearchQuery(query_id="Q-DEEP", required_draft_m=21.5, min_cranes=6)
        resp_deep = self.search.search_single(q_too_deep)
        self.assertEqual(len(resp_deep.hits), 0)
        self.assertIsNotNone(resp_deep.empty_reason)

        # 发布空世代（全部撤船后）
        empty_seg = self.seg_svc.build_segment([]).snapshot
        self.catalog.publish_epoch("v-empty", [], empty_seg)
        resp_empty_ep = self.search.search_single(BerthSearchQuery(query_id="Q-ZERO", required_draft_m=10.0))
        self.assertEqual(resp_empty_ep.empty_reason, "EMPTY_ACTIVE_EPOCH")
        self.assertEqual(len(resp_empty_ep.hits), 0)

        # 未初始化库
        with tempfile.TemporaryDirectory() as fresh_dir:
            fresh_store = QuayWalStore(Path(fresh_dir) / "fresh.db")
            fresh_search = BerthSearchExecService(QuayEpochCatalogService(fresh_store), self.config)
            resp_fresh = fresh_search.search_single(BerthSearchQuery(query_id="Q-UNINIT", required_draft_m=10.0))
            self.assertEqual(resp_fresh.empty_reason, "NO_ACTIVE_EPOCH_PUBLISHED")

    def test_trap53_active_epoch_isolation_zero_ghost_berths(self) -> None:
        """TRAP-53: 检索严格只读活跃世代，绝不泄漏墓碑泊位或已被回滚世代的僵尸泊位。"""
        q = BerthSearchQuery(
            query_id="Q-NO-ZOMBIE",
            required_draft_m=10.0,
            min_cranes=1,
            require_ukc_margin=False,
            cargo_keywords=("ulcv", "reefer"),
            top_k=10,
        )
        resp1 = self.search.search_single(q)
        keys1 = {h.slot_key for h in resp1.hits}
        self.assertNotIn("SLOT-TOMBSTONE-ZOMBIE", keys1)

        # 发布包含新船的世代 2，随后原子切回世代 1，验证世代 2 新船立即消失
        s_ep2 = [
            _slot("SLOT-DEEP-REEFER", draft_m=17.0),
            _slot("SLOT-EP2-ONLY", quay="Q3", berth="B09", imo="IMO9899888", draft_m=18.5, cranes=9, reefer=900),
        ]
        _, ptr2 = self.catalog.publish_epoch("v2", s_ep2, self.seg_svc.build_segment(s_ep2).snapshot)
        resp2 = self.search.search_single(q)
        self.assertIn("SLOT-EP2-ONLY", {h.slot_key for h in resp2.hits})

        self.catalog.switch_active_epoch(1, expected_lock_version=ptr2.lock_version)
        resp_back = self.search.search_single(q)
        self.assertNotIn("SLOT-EP2-ONLY", {h.slot_key for h in resp_back.hits})

    def test_trap53_deterministic_tie_break_ordering(self) -> None:
        """TRAP-53: 特征得分完全相同的候选泊位按水深裕量、靠泊开始时间与 slot_key 稳定排序。"""
        tied_slots = [
            _slot("SLOT-Z", berth="B02", start_ts="2026-12-04T02:00:00Z", end_ts="2026-12-04T10:00:00Z", draft_m=16.0),
            _slot("SLOT-A", berth="B01", start_ts="2026-12-04T02:00:00Z", end_ts="2026-12-04T10:00:00Z", draft_m=16.0),
            _slot("SLOT-EARLY", berth="B03", start_ts="2026-12-04T01:00:00Z", end_ts="2026-12-04T09:00:00Z", draft_m=16.0),
        ]
        self.catalog.publish_epoch("v-tie", tied_slots, self.seg_svc.build_segment(tied_slots).snapshot)
        q = BerthSearchQuery(query_id="Q-TIE", required_draft_m=14.0, min_cranes=4, top_k=5)
        order1 = [h.slot_key for h in self.search.search_single(q).hits]
        order2 = [h.slot_key for h in self.search.search_single(q).hits]
        self.assertEqual(order1, ["SLOT-EARLY", "SLOT-A", "SLOT-Z"])
        self.assertEqual(order1, order2)

    def test_window_overlap_and_quay_filtering(self) -> None:
        """泊区过滤与目标时间窗重叠度过滤准确筛出可泊窗口。"""
        q_q2 = BerthSearchQuery(
            query_id="Q-QUAY-2",
            required_draft_m=10.0,
            min_cranes=2,
            quay_filter="Q2",
            window_start_utc="2026-12-04T04:00:00Z",
            window_end_utc="2026-12-04T08:00:00Z",
            top_k=5,
        )
        resp = self.search.search_single(q_q2)
        self.assertEqual([h.slot_key for h in resp.hits], ["SLOT-SHALLOW"])
        self.assertAlmostEqual(resp.hits[0].scores.window_overlap_ratio, 1.0, places=6)

    def test_batch_search_with_empty_query_list(self) -> None:
        """空查询列表批量调用安全返回零结果且携带当前活跃世代号。"""
        resp = self.search.search_batch([])
        self.assertEqual(resp.active_epoch_id, 1)
        self.assertEqual(len(resp.responses), 0)


if __name__ == "__main__":
    unittest.main()
