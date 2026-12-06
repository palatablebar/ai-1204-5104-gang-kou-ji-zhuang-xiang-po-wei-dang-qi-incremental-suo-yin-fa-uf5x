"""M7 服务门面：发布/回滚全量重放对账与原子证据导出。"""

from __future__ import annotations

from berth_slot_index.berth_search_exec.service import BerthSearchExecService
from berth_slot_index.core.quay_wal_store import (
    QuayWalStore,
    TerminalIndexConfig,
    load_terminal_config,
)
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from berth_slot_index.storm_withdraw_mgr.service import StormWithdrawMgrService
from .contracts import ReplayAuditReport
from .replay_auditor import execute_full_replay_audit, list_audit_history


class PortReplayVerifierService:
    """编排活跃世代倒排段重算、可泊窗口守恒检查、撤单凭证核验与 JSON 证据原子写入。"""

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
        self.search_service = BerthSearchExecService(catalog=self.catalog, config=self.config)
        self.withdraw_service = StormWithdrawMgrService(
            store=self.store,
            catalog=self.catalog,
            config=self.config,
        )

    def verify_active_epoch(
        self,
        evidence_output_path: str | None = None,
    ) -> ReplayAuditReport:
        return execute_full_replay_audit(
            store=self.store,
            catalog=self.catalog,
            seg_service=self.seg_service,
            search_service=self.search_service,
            withdraw_service=self.withdraw_service,
            config=self.config,
            evidence_output_path=evidence_output_path,
        )

    def list_replays(self) -> list[dict[str, object]]:
        return list_audit_history(self.store)
