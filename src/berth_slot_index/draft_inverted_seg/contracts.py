"""M2 数据契约：倒排索引段、倒排链条目与增量段差异报告。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class PostingEntry:
    """倒排链中单文档词频项。"""

    slot_key: str
    tf: int

    def to_dict(self) -> dict[str, Any]:
        return {"slot_key": self.slot_key, "tf": self.tf}

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "PostingEntry":
        return cls(slot_key=str(raw["slot_key"]), tf=int(raw["tf"]))


@dataclass(frozen=True)
class InvertedSegmentSnapshot:
    """某世代对应的不可变水深/岸桥/冷箱/时间桶倒排索引段。"""

    segment_digest: str
    doc_count: int
    avg_doc_len: float
    postings: dict[str, tuple[PostingEntry, ...]]
    doc_lengths: dict[str, int]
    term_df: dict[str, int]
    draft_buckets: tuple[str, ...]
    built_utc: str

    def to_storage_dicts(self) -> tuple[dict[str, Any], dict[str, Any]]:
        posting_payload = {
            term: [entry.to_dict() for entry in entries]
            for term, entries in sorted(self.postings.items())
        }
        stats_payload = {
            "segment_digest": self.segment_digest,
            "doc_count": self.doc_count,
            "avg_doc_len": self.avg_doc_len,
            "doc_lengths": dict(sorted(self.doc_lengths.items())),
            "term_df": dict(sorted(self.term_df.items())),
            "draft_buckets": list(self.draft_buckets),
            "built_utc": self.built_utc,
        }
        return posting_payload, stats_payload

    @classmethod
    def from_storage_dicts(
        cls,
        posting_payload: dict[str, Any],
        stats_payload: dict[str, Any],
    ) -> "InvertedSegmentSnapshot":
        postings: dict[str, tuple[PostingEntry, ...]] = {}
        for term, entries in sorted(posting_payload.items()):
            postings[str(term)] = tuple(
                PostingEntry.from_dict(item) for item in entries
            )
        return cls(
            segment_digest=str(stats_payload["segment_digest"]),
            doc_count=int(stats_payload["doc_count"]),
            avg_doc_len=float(stats_payload["avg_doc_len"]),
            postings=postings,
            doc_lengths={str(k): int(v) for k, v in (stats_payload.get("doc_lengths") or {}).items()},
            term_df={str(k): int(v) for k, v in (stats_payload.get("term_df") or {}).items()},
            draft_buckets=tuple(str(b) for b in (stats_payload.get("draft_buckets") or ())),
            built_utc=str(stats_payload.get("built_utc") or ""),
        )

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "segment_digest": self.segment_digest,
            "doc_count": self.doc_count,
            "avg_doc_len": round(self.avg_doc_len, 4),
            "term_count": len(self.postings),
            "draft_bucket_count": len(self.draft_buckets),
            "built_utc": self.built_utc,
        }


@dataclass(frozen=True)
class SegmentBuildReport:
    """段构建汇总（含跳过墓碑数与段摘要）。"""

    snapshot: InvertedSegmentSnapshot
    input_total_slots: int
    skipped_tombstones: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "segment_digest": self.snapshot.segment_digest,
            "doc_count": self.snapshot.doc_count,
            "avg_doc_len": round(self.snapshot.avg_doc_len, 4),
            "term_count": len(self.snapshot.postings),
            "input_total_slots": self.input_total_slots,
            "skipped_tombstones": self.skipped_tombstones,
            "draft_buckets": list(self.snapshot.draft_buckets),
            "built_utc": self.snapshot.built_utc,
        }


@dataclass(frozen=True)
class SegmentDiffSummary:
    """两世代倒排索引段之间的增量差异。"""

    old_digest: str
    new_digest: str
    added_slots: tuple[str, ...]
    removed_slots: tuple[str, ...]
    added_terms: tuple[str, ...]
    removed_terms: tuple[str, ...]
    identical: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "old_digest": self.old_digest,
            "new_digest": self.new_digest,
            "added_slots": list(self.added_slots),
            "removed_slots": list(self.removed_slots),
            "added_terms": list(self.added_terms),
            "removed_terms": list(self.removed_terms),
            "identical": self.identical,
        }
