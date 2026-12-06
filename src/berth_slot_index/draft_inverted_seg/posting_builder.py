"""M2 倒排段构建引擎：水深/岸桥/冷箱/时间桶词项提取、确定性哈希与空段保护。"""

from __future__ import annotations

import math
import re
from collections import Counter
from datetime import timedelta
from typing import Iterable

from berth_slot_index.core.quay_wal_store import (
    TerminalIndexConfig,
    parse_utc_timestamp,
    sha256_canonical,
    utc_now_iso,
)
from berth_slot_index.vessel_delta_ingest.contracts import BerthSlotSpec
from .contracts import (
    InvertedSegmentSnapshot,
    PostingEntry,
    SegmentBuildReport,
    SegmentDiffSummary,
)

TOKEN_SPLIT_RE = re.compile(r"[^a-z0-9\u4e00-\u9fa5_]+")


def quantize_draft_bucket_mm(draft_m: float, step_m: float) -> int:
    """按毫米整数离散化水深桶，消除浮点除法舍入漂移（TRAP-54）。"""
    if not math.isfinite(draft_m) or not math.isfinite(step_m) or step_m <= 0:
        raise ValueError(f"invalid draft_m={draft_m} or step_m={step_m}")
    draft_mm = int(round(draft_m * 1000))
    step_mm = max(1, int(round(step_m * 1000)))
    return (draft_mm // step_mm) * step_mm


def format_draft_bucket_token(bucket_mm: int) -> str:
    return f"draft_ge:{bucket_mm / 1000.0:.2f}"


def extract_hour_bucket_tokens(start_ts_utc: str, end_ts_utc: str) -> list[str]:
    """按半开区间 [start, end) 展开小时桶，严格不包含恰好整点结束的边界小时。"""
    start_dt = parse_utc_timestamp(start_ts_utc)
    end_dt = parse_utc_timestamp(end_ts_utc)
    if end_dt <= start_dt:
        return []
    cursor = start_dt.replace(minute=0, second=0, microsecond=0)
    tokens: list[str] = []
    while cursor < end_dt:
        tokens.append(f"hour:{cursor.strftime('%Y%m%dT%H')}")
        cursor += timedelta(hours=1)
    return tokens


def tokenize_free_text(text: str) -> list[str]:
    lowered = text.strip().lower()
    if not lowered:
        return []
    tokens = [tok for tok in TOKEN_SPLIT_RE.split(lowered) if tok]
    return tokens


def extract_slot_terms(
    slot: BerthSlotSpec,
    config: TerminalIndexConfig,
) -> list[str]:
    """从规范化泊位记录生成倒排词项列表（水深梯级桶、岸桥桶、冷箱桶、货类标签与小时桶）。"""
    terms: list[str] = [
        f"quay:{slot.quay_code.lower()}",
        f"berth:{slot.berth_no.lower()}",
        f"vessel:{slot.vessel_imo.lower()}",
        f"voyage:{slot.voyage_code.lower()}",
    ]

    # 水深梯级倒排桶：从配置最小水深到该泊位离散水深桶，实现 O(1) 倒排命中 "水深 >= X"
    min_mm = quantize_draft_bucket_mm(config.draft_min_m, config.draft_bucket_step_m)
    max_bucket_mm = quantize_draft_bucket_mm(slot.draft_depth_m, config.draft_bucket_step_m)
    step_mm = max(1, int(round(config.draft_bucket_step_m * 1000)))
    current_mm = min_mm
    while current_mm <= max_bucket_mm:
        terms.append(format_draft_bucket_token(current_mm))
        current_mm += step_mm

    for threshold in config.crane_bucket_thresholds:
        if slot.crane_count >= threshold:
            terms.append(f"cranes_ge:{threshold}")

    for threshold in config.reefer_bucket_thresholds:
        if slot.reefer_plugs >= threshold:
            terms.append(f"reefer_ge:{threshold}")

    for tag in slot.cargo_tags:
        clean_tag = tag.strip().lower()
        if not clean_tag:
            continue
        terms.append(f"tag:{clean_tag}")
        for piece in tokenize_free_text(clean_tag.replace("_", " ")):
            terms.append(f"kw:{piece}")

    terms.extend(extract_hour_bucket_tokens(slot.start_ts_utc, slot.end_ts_utc))
    return terms


def compute_segment_digest(
    postings: dict[str, tuple[PostingEntry, ...]],
    doc_lengths: dict[str, int],
) -> str:
    """计算与输入顺序无关的确定性倒排段 SHA-256 摘要（TRAP-54）。"""
    canonical_body = {
        "doc_lengths": [[k, doc_lengths[k]] for k in sorted(doc_lengths)],
        "postings": [
            [term, [[entry.slot_key, entry.tf] for entry in postings[term]]]
            for term in sorted(postings)
        ],
    }
    return sha256_canonical(canonical_body)


def build_inverted_segment(
    slots: Iterable[BerthSlotSpec],
    config: TerminalIndexConfig,
    built_utc: str | None = None,
) -> SegmentBuildReport:
    """构建仅包含存活泊位的倒排索引段；空段安全输出 avg_doc_len=0.0（TRAP-54）。"""
    all_slots = list(slots)
    live_slots = sorted(
        (slot for slot in all_slots if not slot.is_tombstone),
        key=lambda s: s.slot_key,
    )
    skipped_tombstones = len(all_slots) - len(live_slots)

    raw_postings: dict[str, list[PostingEntry]] = {}
    doc_lengths: dict[str, int] = {}
    draft_bucket_set: set[str] = set()

    for slot in live_slots:
        terms = extract_slot_terms(slot, config)
        counts = Counter(terms)
        doc_lengths[slot.slot_key] = len(terms)
        for term, tf in sorted(counts.items()):
            raw_postings.setdefault(term, []).append(
                PostingEntry(slot_key=slot.slot_key, tf=tf)
            )
            if term.startswith("draft_ge:"):
                draft_bucket_set.add(term)

    frozen_postings: dict[str, tuple[PostingEntry, ...]] = {
        term: tuple(sorted(entries, key=lambda e: e.slot_key))
        for term, entries in sorted(raw_postings.items())
    }
    term_df: dict[str, int] = {
        term: len(entries) for term, entries in frozen_postings.items()
    }
    doc_count = len(live_slots)
    avg_doc_len = (sum(doc_lengths.values()) / doc_count) if doc_count > 0 else 0.0
    digest = compute_segment_digest(frozen_postings, doc_lengths)

    snapshot = InvertedSegmentSnapshot(
        segment_digest=digest,
        doc_count=doc_count,
        avg_doc_len=round(avg_doc_len, 6),
        postings=frozen_postings,
        doc_lengths=doc_lengths,
        term_df=term_df,
        draft_buckets=tuple(sorted(draft_bucket_set)),
        built_utc=built_utc or utc_now_iso(),
    )
    return SegmentBuildReport(
        snapshot=snapshot,
        input_total_slots=len(all_slots),
        skipped_tombstones=skipped_tombstones,
    )


def diff_inverted_segments(
    old_seg: InvertedSegmentSnapshot,
    new_seg: InvertedSegmentSnapshot,
) -> SegmentDiffSummary:
    """比较两个倒排索引段的文档集合与词项集合差异。"""
    old_docs = set(old_seg.doc_lengths)
    new_docs = set(new_seg.doc_lengths)
    old_terms = set(old_seg.postings)
    new_terms = set(new_seg.postings)
    return SegmentDiffSummary(
        old_digest=old_seg.segment_digest,
        new_digest=new_seg.segment_digest,
        added_slots=tuple(sorted(new_docs - old_docs)),
        removed_slots=tuple(sorted(old_docs - new_docs)),
        added_terms=tuple(sorted(new_terms - old_terms)),
        removed_terms=tuple(sorted(old_terms - new_terms)),
        identical=old_seg.segment_digest == new_seg.segment_digest,
    )
