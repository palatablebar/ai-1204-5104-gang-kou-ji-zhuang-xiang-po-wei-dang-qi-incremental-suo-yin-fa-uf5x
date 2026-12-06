"""M6 数据契约：撤船墓碑记录、合并计划与僵尸泊位清零合并报告。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class TombstoneEntry:
    """撤船或回滚登记的单条墓碑记录。"""

    tombstone_id: str
    epoch_id: int
    slot_key: str
    vessel_imo: str
    reason: str
    compacted: bool
    marked_utc: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "tombstone_id": self.tombstone_id,
            "epoch_id": self.epoch_id,
            "slot_key": self.slot_key,
            "vessel_imo": self.vessel_imo,
            "reason": self.reason,
            "compacted": self.compacted,
            "marked_utc": self.marked_utc,
        }


@dataclass(frozen=True)
class CompactionPlan:
    """合并前的墓碑占比评估与待回收旧世代预览。"""

    active_epoch_id: int
    live_slot_count: int
    tombstone_slot_count: int
    uncompacted_registry_count: int
    tombstone_ratio: float
    should_compact: bool
    reclaimable_epoch_ids: tuple[int, ...]
    voucher_protected_epoch_ids: tuple[int, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_epoch_id": self.active_epoch_id,
            "live_slot_count": self.live_slot_count,
            "tombstone_slot_count": self.tombstone_slot_count,
            "uncompacted_registry_count": self.uncompacted_registry_count,
            "tombstone_ratio": round(self.tombstone_ratio, 4),
            "should_compact": self.should_compact,
            "reclaimable_epoch_ids": list(self.reclaimable_epoch_ids),
            "voucher_protected_epoch_ids": list(self.voucher_protected_epoch_ids),
        }


@dataclass(frozen=True)
class CompactionReport:
    """一次墓碑清零合并与旧段回收的持久化执行凭证。"""

    run_id: str
    source_epoch_id: int
    target_epoch_id: int
    purged_tombstone_slots: int
    compacted_registry_rows: int
    surviving_live_slots: int
    reclaimed_epoch_ids: tuple[int, ...]
    new_segment_digest: str
    ghost_berths_remaining: int
    executed_utc: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "source_epoch_id": self.source_epoch_id,
            "target_epoch_id": self.target_epoch_id,
            "purged_tombstone_slots": self.purged_tombstone_slots,
            "compacted_registry_rows": self.compacted_registry_rows,
            "surviving_live_slots": self.surviving_live_slots,
            "reclaimed_epoch_ids": list(self.reclaimed_epoch_ids),
            "new_segment_digest": self.new_segment_digest,
            "ghost_berths_remaining": self.ghost_berths_remaining,
            "executed_utc": self.executed_utc,
        }
