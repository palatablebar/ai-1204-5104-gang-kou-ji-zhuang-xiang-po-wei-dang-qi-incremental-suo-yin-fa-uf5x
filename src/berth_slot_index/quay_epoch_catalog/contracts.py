"""M3 数据契约：索引世代元数据、活跃指针、完整快照与乐观锁异常。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from berth_slot_index.draft_inverted_seg.contracts import InvertedSegmentSnapshot
from berth_slot_index.vessel_delta_ingest.contracts import BerthSlotSpec


class EpochConflictError(RuntimeError):
    """世代切换 CAS 乐观锁冲突（并发写入或预期版本号已过期）。"""

    def __init__(
        self,
        message: str,
        expected_lock_version: int | None = None,
        actual_lock_version: int | None = None,
    ) -> None:
        super().__init__(message)
        self.expected_lock_version = expected_lock_version
        self.actual_lock_version = actual_lock_version


class EpochNotFoundError(LookupError):
    """目标泊位索引世代不存在或已被回收。"""


@dataclass(frozen=True)
class EpochMetadata:
    """单个索引世代的元信息记录。"""

    epoch_id: int
    version_tag: str
    parent_epoch_id: int | None
    status: str
    slot_count: int
    tombstone_count: int
    segment_digest: str
    created_utc: str
    note: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_id": self.epoch_id,
            "version_tag": self.version_tag,
            "parent_epoch_id": self.parent_epoch_id,
            "status": self.status,
            "slot_count": self.slot_count,
            "tombstone_count": self.tombstone_count,
            "segment_digest": self.segment_digest,
            "created_utc": self.created_utc,
            "note": self.note,
        }


@dataclass(frozen=True)
class ActiveEpochPointer:
    """当前对外提供检索服务的活跃世代指针与 CAS 乐观锁版本。"""

    active_epoch_id: int
    lock_version: int
    updated_utc: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_epoch_id": self.active_epoch_id,
            "lock_version": self.lock_version,
            "updated_utc": self.updated_utc,
        }


@dataclass(frozen=True)
class EpochSnapshot:
    """某一世代的完整不可变快照（元数据 + 泊位档期表 + 倒排索引段）。"""

    metadata: EpochMetadata
    slots: tuple[BerthSlotSpec, ...]
    segment: InvertedSegmentSnapshot

    def live_slots(self) -> tuple[BerthSlotSpec, ...]:
        return tuple(slot for slot in self.slots if not slot.is_tombstone)

    def tombstoned_slots(self) -> tuple[BerthSlotSpec, ...]:
        return tuple(slot for slot in self.slots if slot.is_tombstone)

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "metadata": self.metadata.to_dict(),
            "live_slot_count": len(self.live_slots()),
            "tombstoned_slot_count": len(self.tombstoned_slots()),
            "segment": self.segment.to_summary_dict(),
        }
