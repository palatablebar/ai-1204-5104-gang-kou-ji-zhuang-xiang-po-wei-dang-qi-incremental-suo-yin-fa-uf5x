"""M6 服务门面：墓碑状态评估、清零合并执行与历史回收日志查询。"""

from __future__ import annotations

from typing import Iterable

from berth_slot_index.core.quay_wal_store import (
    QuayWalStore,
    TerminalIndexConfig,
    load_terminal_config,
)
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from .contracts import CompactionPlan, CompactionReport, TombstoneEntry
from .compaction_engine import (
    evaluate_compaction_plan,
    fetch_tombstones,
    list_compaction_history,
    run_tombstone_compaction,
)


class TombstoneCompactorService:
    """管理撤船墓碑过滤、僵尸泊位清零合并及过期世代段回收。"""

    def __init__(
        self,
        store: QuayWalStore,
        catalog: QuayEpochCatalogService,
        config: TerminalIndexConfig | None = None,
    ) -> None:
        self.store = store
        self.catalog = catalog
        self.config = config or load_terminal_config()
        self.seg_service = DraftInvertedSegService(self.config)

    def inspect_plan(self, pinned_epoch_ids: Iterable[int] = ()) -> CompactionPlan:
        return evaluate_compaction_plan(
            store=self.store,
            catalog=self.catalog,
            config=self.config,
            pinned_epoch_ids=pinned_epoch_ids,
        )

    def compact_active_epoch(
        self,
        retain_recent_epochs: int | None = None,
        pinned_epoch_ids: Iterable[int] = (),
        version_tag: str | None = None,
        expected_lock_version: int | None = None,
    ) -> CompactionReport:
        return run_tombstone_compaction(
            store=self.store,
            catalog=self.catalog,
            seg_service=self.seg_service,
            config=self.config,
            retain_recent_epochs=retain_recent_epochs,
            pinned_epoch_ids=pinned_epoch_ids,
            version_tag=version_tag,
            expected_lock_version=expected_lock_version,
        )

    def list_tombstones(self, only_uncompacted: bool = False) -> list[TombstoneEntry]:
        return fetch_tombstones(self.store, only_uncompacted=only_uncompacted)

    def list_runs(self) -> list[dict[str, object]]:
        return list_compaction_history(self.store)
