"""M3 服务门面：泊位索引世代发布、活跃快照读取、CAS 切换与旧段回收。"""

from __future__ import annotations

from typing import Iterable

from berth_slot_index.core.quay_wal_store import QuayWalStore
from berth_slot_index.draft_inverted_seg.contracts import InvertedSegmentSnapshot
from berth_slot_index.vessel_delta_ingest.contracts import BerthSlotSpec
from .contracts import (
    ActiveEpochPointer,
    EpochMetadata,
    EpochNotFoundError,
    EpochSnapshot,
)
from .epoch_ledger import (
    UNSAFE_EPOCH_STATUSES,
    delete_reclaimable_epochs,
    fetch_active_pointer,
    fetch_epoch_lineage,
    list_all_epochs,
    publish_epoch_cas,
    read_epoch_snapshot,
    switch_active_epoch_cas,
)


class QuayEpochCatalogService:
    """管理 SQLite WAL 世代指针、快照查询与乐观锁切换。"""

    def __init__(self, store: QuayWalStore) -> None:
        self.store = store

    def get_active_pointer(self) -> ActiveEpochPointer | None:
        return fetch_active_pointer(self.store)

    def publish_epoch(
        self,
        version_tag: str,
        slots: Iterable[BerthSlotSpec],
        segment: InvertedSegmentSnapshot,
        expected_lock_version: int | None = None,
        status: str = "ACTIVE",
        note: str = "",
    ) -> tuple[EpochMetadata, ActiveEpochPointer]:
        return publish_epoch_cas(
            store=self.store,
            version_tag=version_tag,
            slots=slots,
            segment=segment,
            expected_lock_version=expected_lock_version,
            status=status,
            note=note,
        )

    def switch_active_epoch(
        self,
        target_epoch_id: int,
        expected_lock_version: int,
        mark_aborted_status: str = "ROLLED_BACK",
    ) -> tuple[EpochMetadata, ActiveEpochPointer, int]:
        return switch_active_epoch_cas(
            store=self.store,
            target_epoch_id=target_epoch_id,
            expected_lock_version=expected_lock_version,
            mark_aborted_status=mark_aborted_status,
        )

    def load_epoch_snapshot(self, epoch_id: int) -> EpochSnapshot:
        return read_epoch_snapshot(self.store, epoch_id)

    def load_active_snapshot(self) -> EpochSnapshot:
        pointer = self.get_active_pointer()
        if pointer is None:
            raise EpochNotFoundError("no active epoch published yet")
        return read_epoch_snapshot(self.store, pointer.active_epoch_id)

    def list_epochs(self) -> list[EpochMetadata]:
        return list_all_epochs(self.store)

    def get_epoch_lineage(self, epoch_id: int) -> list[EpochMetadata]:
        """返回给定世代沿 parent_epoch_id 向上的完整血缘（含自身，近→远）。"""
        return fetch_epoch_lineage(self.store, epoch_id)

    def is_on_active_lineage(self, candidate_epoch_id: int) -> bool:
        """判断候选世代是否位于当前活跃世代的 parent 血缘链上。"""
        pointer = self.get_active_pointer()
        if pointer is None:
            return False
        lineage_ids = {ep.epoch_id for ep in fetch_epoch_lineage(self.store, pointer.active_epoch_id)}
        return int(candidate_epoch_id) in lineage_ids

    def find_previous_safe_epoch(self, exclude_epoch_id: int) -> EpochMetadata | None:
        """沿当前活跃世代的 parent 血缘找回最近的安全（非废弃）世代。

        只在血缘链上选择，绝不跨旁支；已回滚/已废弃/已回收的世代一律跳过。
        """
        lineage = fetch_epoch_lineage(self.store, exclude_epoch_id)
        for ep in lineage:
            if ep.epoch_id == exclude_epoch_id:
                continue
            if ep.status in UNSAFE_EPOCH_STATUSES:
                continue
            return ep
        return None

    def reclaim_old_epochs(
        self,
        retain_recent: int,
        pinned_epoch_ids: Iterable[int] = (),
    ) -> list[int]:
        return delete_reclaimable_epochs(
            store=self.store,
            retain_recent=retain_recent,
            pinned_epoch_ids=pinned_epoch_ids,
        )
