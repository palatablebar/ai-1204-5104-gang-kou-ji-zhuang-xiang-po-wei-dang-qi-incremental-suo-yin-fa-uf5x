"""M2 服务门面：倒排索引段构建、水深桶查表、差异比对与词项展开。"""

from __future__ import annotations

from typing import Iterable

from berth_slot_index.core.quay_wal_store import TerminalIndexConfig, load_terminal_config
from berth_slot_index.vessel_delta_ingest.contracts import BerthSlotSpec
from .contracts import InvertedSegmentSnapshot, SegmentBuildReport, SegmentDiffSummary
from .posting_builder import (
    build_inverted_segment,
    diff_inverted_segments,
    extract_hour_bucket_tokens,
    format_draft_bucket_token,
    quantize_draft_bucket_mm,
    tokenize_free_text,
)


class DraftInvertedSegService:
    """面向调度、检索与审计层的水深/岸桥/冷箱倒排索引段服务。"""

    def __init__(self, config: TerminalIndexConfig | None = None) -> None:
        self.config = config or load_terminal_config()

    def build_segment(
        self,
        slots: Iterable[BerthSlotSpec],
        built_utc: str | None = None,
    ) -> SegmentBuildReport:
        return build_inverted_segment(slots=slots, config=self.config, built_utc=built_utc)

    def diff_segments(
        self,
        old_seg: InvertedSegmentSnapshot,
        new_seg: InvertedSegmentSnapshot,
    ) -> SegmentDiffSummary:
        return diff_inverted_segments(old_seg, new_seg)

    def required_draft_bucket_token(self, required_draft_m: float, include_ukc: bool = False) -> str:
        effective = required_draft_m + (self.config.under_keel_safety_m if include_ukc else 0.0)
        clamped = max(self.config.draft_min_m, effective)
        bucket_mm = quantize_draft_bucket_mm(clamped, self.config.draft_bucket_step_m)
        return format_draft_bucket_token(bucket_mm)

    def query_hour_tokens(self, start_ts_utc: str, end_ts_utc: str) -> tuple[str, ...]:
        return tuple(extract_hour_bucket_tokens(start_ts_utc, end_ts_utc))

    def query_keywords(self, text: str) -> tuple[str, ...]:
        tokens = tokenize_free_text(text)
        expanded: list[str] = []
        for tok in tokens:
            expanded.append(f"tag:{tok}")
            expanded.append(f"kw:{tok}")
            if tok.startswith("q") and len(tok) <= 4:
                expanded.append(f"quay:{tok}")
            if tok.startswith("b") and len(tok) <= 4:
                expanded.append(f"berth:{tok}")
        return tuple(dict.fromkeys(expanded))

    def lookup_term_postings(
        self,
        segment: InvertedSegmentSnapshot,
        term: str,
    ) -> tuple[str, ...]:
        entries = segment.postings.get(term, ())
        return tuple(entry.slot_key for entry in entries)
