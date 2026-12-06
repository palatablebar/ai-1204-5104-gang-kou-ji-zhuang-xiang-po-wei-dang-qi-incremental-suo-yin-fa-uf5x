"""M5 服务门面：临时封港回滚、定向撤船、凭证查询与签名校验。"""

from __future__ import annotations

from berth_slot_index.core.quay_wal_store import (
    QuayWalStore,
    TerminalIndexConfig,
    load_terminal_config,
)
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from .contracts import (
    StormRollbackRequest,
    VesselWithdrawalRequest,
    WithdrawalOutcome,
    WithdrawalVoucher,
)
from .withdraw_coordinator import (
    execute_storm_rollback,
    execute_targeted_withdrawal,
    fetch_all_vouchers,
    verify_voucher_integrity,
)


class StormWithdrawMgrService:
    """编排封港紧急回滚、定向撤船与撤单凭证生命周期。"""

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

    def rollback_for_storm(self, request: StormRollbackRequest) -> WithdrawalOutcome:
        return execute_storm_rollback(
            store=self.store,
            catalog=self.catalog,
            config=self.config,
            request=request,
        )

    def withdraw_vessels(self, request: VesselWithdrawalRequest) -> WithdrawalOutcome:
        return execute_targeted_withdrawal(
            store=self.store,
            catalog=self.catalog,
            seg_service=self.seg_service,
            config=self.config,
            request=request,
        )

    def list_vouchers(self) -> list[WithdrawalVoucher]:
        return fetch_all_vouchers(self.store)

    def verify_voucher(self, voucher: WithdrawalVoucher) -> bool:
        return verify_voucher_integrity(voucher, self.config.voucher_signing_salt)
