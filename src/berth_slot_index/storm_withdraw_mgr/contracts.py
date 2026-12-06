"""M5 数据契约：封港回滚请求、定向撤船请求与原子撤单凭证。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class StormRollbackRequest:
    """临时封港全世代原子回滚指令。"""

    storm_notice_id: str
    target_epoch_id: int | None = None
    reason: str = "气象封港应急回滚"
    expected_lock_version: int | None = None
    voucher_output_path: str | None = None
    # 涉险船期过滤条件：自动回滚沿当前世代血缘找回不含任何涉险存活档期的最近清洁代。
    affected_vessel_imos: tuple[str, ...] = field(default_factory=tuple)
    affected_quay_codes: tuple[str, ...] = field(default_factory=tuple)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "StormRollbackRequest":
        target = raw.get("target_epoch_id")
        lock = raw.get("expected_lock_version")
        imos = tuple(
            sorted({str(v).strip().upper() for v in (raw.get("affected_vessel_imos") or ()) if str(v).strip()})
        )
        quays = tuple(
            sorted({str(q).strip().upper() for q in (raw.get("affected_quay_codes") or ()) if str(q).strip()})
        )
        return cls(
            storm_notice_id=str(raw.get("storm_notice_id") or "STORM-NOTICE-AUTO").strip(),
            target_epoch_id=int(target) if target is not None else None,
            reason=str(raw.get("reason") or "气象封港应急回滚").strip(),
            expected_lock_version=int(lock) if lock is not None else None,
            voucher_output_path=(str(raw["voucher_output_path"]).strip() if raw.get("voucher_output_path") else None),
            affected_vessel_imos=imos,
            affected_quay_codes=quays,
        )


@dataclass(frozen=True)
class VesselWithdrawalRequest:
    """局部封港或单船撤单指令（按 IMO 或泊区批量标墓碑并重建倒排段）。"""

    storm_notice_id: str
    vessel_imos: tuple[str, ...] = field(default_factory=tuple)
    quay_codes: tuple[str, ...] = field(default_factory=tuple)
    reason: str = "临港阵风定向撤船"
    version_tag: str | None = None
    expected_lock_version: int | None = None
    voucher_output_path: str | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "VesselWithdrawalRequest":
        imos = tuple(
            sorted({str(v).strip().upper() for v in (raw.get("vessel_imos") or ()) if str(v).strip()})
        )
        quays = tuple(
            sorted({str(q).strip().upper() for q in (raw.get("quay_codes") or ()) if str(q).strip()})
        )
        lock = raw.get("expected_lock_version")
        return cls(
            storm_notice_id=str(raw.get("storm_notice_id") or "WITHDRAW-AUTO").strip(),
            vessel_imos=imos,
            quay_codes=quays,
            reason=str(raw.get("reason") or "临港阵风定向撤船").strip(),
            version_tag=(str(raw["version_tag"]).strip() if raw.get("version_tag") else None),
            expected_lock_version=int(lock) if lock is not None else None,
            voucher_output_path=(str(raw["voucher_output_path"]).strip() if raw.get("voucher_output_path") else None),
        )


@dataclass(frozen=True)
class WithdrawalVoucher:
    """带 SHA-256 签名的原子封港/撤船回滚凭证。"""

    voucher_id: str
    storm_notice_id: str
    action_kind: str
    rolled_back_from_epoch: int
    restored_epoch_id: int
    affected_vessels: tuple[str, ...]
    affected_slots: tuple[str, ...]
    reason: str
    issued_utc: str
    signature_sha256: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "voucher_id": self.voucher_id,
            "storm_notice_id": self.storm_notice_id,
            "action_kind": self.action_kind,
            "rolled_back_from_epoch": self.rolled_back_from_epoch,
            "restored_epoch_id": self.restored_epoch_id,
            "affected_vessels": list(self.affected_vessels),
            "affected_slots": list(self.affected_slots),
            "affected_slot_count": len(self.affected_slots),
            "reason": self.reason,
            "issued_utc": self.issued_utc,
            "signature_sha256": self.signature_sha256,
        }


@dataclass(frozen=True)
class WithdrawalOutcome:
    """封港回滚或定向撤船执行结果。"""

    voucher: WithdrawalVoucher
    new_active_epoch_id: int
    new_lock_version: int
    tombstones_recorded: int
    exported_voucher_path: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "voucher": self.voucher.to_dict(),
            "new_active_epoch_id": self.new_active_epoch_id,
            "new_lock_version": self.new_lock_version,
            "tombstones_recorded": self.tombstones_recorded,
            "exported_voucher_path": self.exported_voucher_path,
        }
