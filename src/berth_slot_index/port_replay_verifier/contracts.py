"""M7 数据契约：可泊窗口守恒对账、撤单凭证核验与全量重放审计报告。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ConservationCheck:
    """活跃世代可泊窗口守恒与无冲突校验结果。"""

    epoch_id: int
    total_records: int
    live_slots: int
    tombstoned_slots: int
    metadata_slot_count: int
    metadata_tombstone_count: int
    segment_doc_count: int
    search_reachable_live: int
    conservation_delta: int
    ghost_berth_count: int
    overlap_violation_count: int
    passed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_id": self.epoch_id,
            "total_records": self.total_records,
            "live_slots": self.live_slots,
            "tombstoned_slots": self.tombstoned_slots,
            "metadata_slot_count": self.metadata_slot_count,
            "metadata_tombstone_count": self.metadata_tombstone_count,
            "segment_doc_count": self.segment_doc_count,
            "search_reachable_live": self.search_reachable_live,
            "conservation_delta": self.conservation_delta,
            "ghost_berth_count": self.ghost_berth_count,
            "overlap_violation_count": self.overlap_violation_count,
            "passed": self.passed,
        }


@dataclass(frozen=True)
class VoucherVerificationItem:
    """单张撤船/封港回滚凭证的签名完整性核验项。"""

    voucher_id: str
    storm_notice_id: str
    action_kind: str
    signature_valid: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "voucher_id": self.voucher_id,
            "storm_notice_id": self.storm_notice_id,
            "action_kind": self.action_kind,
            "signature_valid": self.signature_valid,
        }


@dataclass(frozen=True)
class ReplayAuditReport:
    """全量重放对账与原子 JSON 证据导出报告。"""

    replay_id: str
    checked_epoch_id: int
    active_lock_version: int
    passed: bool
    stored_segment_digest: str
    replayed_segment_digest: str
    digest_match: bool
    conservation: ConservationCheck
    voucher_checks: tuple[VoucherVerificationItem, ...]
    all_vouchers_valid: bool
    anomalies: tuple[str, ...]
    verified_utc: str
    exported_evidence_path: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "replay_id": self.replay_id,
            "checked_epoch_id": self.checked_epoch_id,
            "active_lock_version": self.active_lock_version,
            "passed": self.passed,
            "stored_segment_digest": self.stored_segment_digest,
            "replayed_segment_digest": self.replayed_segment_digest,
            "digest_match": self.digest_match,
            "conservation": self.conservation.to_dict(),
            "voucher_checks": [item.to_dict() for item in self.voucher_checks],
            "all_vouchers_valid": self.all_vouchers_valid,
            "anomalies": list(self.anomalies),
            "verified_utc": self.verified_utc,
            "exported_evidence_path": self.exported_evidence_path,
        }
