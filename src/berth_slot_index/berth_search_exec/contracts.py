"""M4 数据契约：泊位窗口检索请求、多特征分项评分与单条/批量响应。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class BerthSearchQuery:
    """船舶可泊窗口检索条件。"""

    query_id: str = "Q-DEFAULT"
    required_draft_m: float = 10.0
    min_cranes: int = 1
    min_reefer_plugs: int = 0
    window_start_utc: str | None = None
    window_end_utc: str | None = None
    quay_filter: str | None = None
    cargo_keywords: tuple[str, ...] = field(default_factory=tuple)
    require_ukc_margin: bool = True
    top_k: int = 5
    score_scale: float = 1.0

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "BerthSearchQuery":
        kws_raw = raw.get("cargo_keywords") or ()
        if isinstance(kws_raw, str):
            kws = tuple(tok.strip().lower() for tok in kws_raw.split() if tok.strip())
        else:
            kws = tuple(str(tok).strip().lower() for tok in kws_raw if str(tok).strip())
        quay = raw.get("quay_filter")
        return cls(
            query_id=str(raw.get("query_id") or "Q-API").strip(),
            required_draft_m=float(raw.get("required_draft_m", 10.0)),
            min_cranes=int(raw.get("min_cranes", 1)),
            min_reefer_plugs=int(raw.get("min_reefer_plugs", 0)),
            window_start_utc=(str(raw["window_start_utc"]).strip() if raw.get("window_start_utc") else None),
            window_end_utc=(str(raw["window_end_utc"]).strip() if raw.get("window_end_utc") else None),
            quay_filter=(str(quay).strip().upper() if quay else None),
            cargo_keywords=kws,
            require_ukc_margin=bool(raw.get("require_ukc_margin", True)),
            top_k=max(1, int(raw.get("top_k", 5))),
            score_scale=float(raw.get("score_scale", 1.0)),
        )


@dataclass(frozen=True)
class FeatureScoreBreakdown:
    """单条候选泊位的多特征得分明细。"""

    bm25_raw: float
    bm25_norm: float
    draft_margin_m: float
    draft_utility: float
    crane_fit: float
    reefer_headroom: float
    window_overlap_ratio: float
    fused_score: float
    calibrated_prob: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "bm25_raw": round(self.bm25_raw, 6),
            "bm25_norm": round(self.bm25_norm, 6),
            "draft_margin_m": round(self.draft_margin_m, 4),
            "draft_utility": round(self.draft_utility, 6),
            "crane_fit": round(self.crane_fit, 6),
            "reefer_headroom": round(self.reefer_headroom, 6),
            "window_overlap_ratio": round(self.window_overlap_ratio, 6),
            "fused_score": round(self.fused_score, 6),
            "calibrated_prob": round(self.calibrated_prob, 6),
        }


@dataclass(frozen=True)
class BerthSearchHit:
    """检索命中的单个可泊窗口记录。"""

    rank: int
    slot_key: str
    quay_code: str
    berth_no: str
    vessel_imo: str
    voyage_code: str
    start_ts_utc: str
    end_ts_utc: str
    draft_depth_m: float
    crane_count: int
    reefer_plugs: int
    cargo_tags: tuple[str, ...]
    scores: FeatureScoreBreakdown

    def to_dict(self) -> dict[str, Any]:
        return {
            "rank": self.rank,
            "slot_key": self.slot_key,
            "quay_code": self.quay_code,
            "berth_no": self.berth_no,
            "vessel_imo": self.vessel_imo,
            "voyage_code": self.voyage_code,
            "start_ts_utc": self.start_ts_utc,
            "end_ts_utc": self.end_ts_utc,
            "draft_depth_m": self.draft_depth_m,
            "crane_count": self.crane_count,
            "reefer_plugs": self.reefer_plugs,
            "cargo_tags": list(self.cargo_tags),
            "scores": self.scores.to_dict(),
        }


@dataclass(frozen=True)
class BerthSearchResponse:
    """单条检索请求的完整结果（含活跃世代号、空命中原因与候选统计）。"""

    query_id: str
    active_epoch_id: int
    segment_digest: str
    total_live_docs: int
    candidate_count: int
    hits: tuple[BerthSearchHit, ...]
    empty_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "active_epoch_id": self.active_epoch_id,
            "segment_digest": self.segment_digest,
            "total_live_docs": self.total_live_docs,
            "candidate_count": self.candidate_count,
            "hit_count": len(self.hits),
            "empty_reason": self.empty_reason,
            "hits": [hit.to_dict() for hit in self.hits],
        }


@dataclass(frozen=True)
class BatchSearchResponse:
    """批量拼批检索响应，保证与逐条独立检索严格同值同序。"""

    active_epoch_id: int
    segment_digest: str
    responses: tuple[BerthSearchResponse, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_epoch_id": self.active_epoch_id,
            "segment_digest": self.segment_digest,
            "query_count": len(self.responses),
            "responses": [resp.to_dict() for resp in self.responses],
        }
