"""M4 服务门面：单条与批量拼批泊位检索执行（严格只读当前活跃世代）。"""

from __future__ import annotations

from typing import Sequence

from berth_slot_index.core.quay_wal_store import TerminalIndexConfig, load_terminal_config
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.quay_epoch_catalog.contracts import EpochNotFoundError
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from .contracts import (
    BatchSearchResponse,
    BerthSearchQuery,
    BerthSearchResponse,
)
from .rank_fusion import execute_single_query, stable_softmax_probabilities


class BerthSearchExecService:
    """只读取 SQLite WAL 当前活跃世代快照执行可泊窗口排序检索。"""

    def __init__(
        self,
        catalog: QuayEpochCatalogService,
        config: TerminalIndexConfig | None = None,
    ) -> None:
        self.catalog = catalog
        self.config = config or load_terminal_config()
        self.seg_service = DraftInvertedSegService(self.config)

    def search_single(self, query: BerthSearchQuery) -> BerthSearchResponse:
        try:
            snapshot = self.catalog.load_active_snapshot()
        except EpochNotFoundError:
            return BerthSearchResponse(
                query_id=query.query_id,
                active_epoch_id=0,
                segment_digest="",
                total_live_docs=0,
                candidate_count=0,
                hits=(),
                empty_reason="NO_ACTIVE_EPOCH_PUBLISHED",
            )
        return execute_single_query(
            snapshot=snapshot,
            query=query,
            config=self.config,
            seg_service=self.seg_service,
        )

    def search_batch(self, queries: Sequence[BerthSearchQuery]) -> BatchSearchResponse:
        """批量检索：固定同一活跃世代快照并逐条独立评分，保证严格拼批不变性（TRAP-43）。"""
        if not queries:
            ptr = self.catalog.get_active_pointer()
            return BatchSearchResponse(
                active_epoch_id=ptr.active_epoch_id if ptr else 0,
                segment_digest="",
                responses=(),
            )
        try:
            snapshot = self.catalog.load_active_snapshot()
        except EpochNotFoundError:
            empty_resps = tuple(
                BerthSearchResponse(
                    query_id=q.query_id,
                    active_epoch_id=0,
                    segment_digest="",
                    total_live_docs=0,
                    candidate_count=0,
                    hits=(),
                    empty_reason="NO_ACTIVE_EPOCH_PUBLISHED",
                )
                for q in queries
            )
            return BatchSearchResponse(
                active_epoch_id=0,
                segment_digest="",
                responses=empty_resps,
            )

        results = tuple(
            execute_single_query(
                snapshot=snapshot,
                query=q,
                config=self.config,
                seg_service=self.seg_service,
            )
            for q in queries
        )
        return BatchSearchResponse(
            active_epoch_id=snapshot.metadata.epoch_id,
            segment_digest=snapshot.segment.segment_digest,
            responses=results,
        )

    def calibrate_scores(self, logits: Sequence[float]) -> list[float]:
        return stable_softmax_probabilities(logits, temperature=self.config.softmax_temperature)
