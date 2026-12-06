"""M5 撤船与封港回滚协调器：世代差异计算、墓碑登记与撤单凭证防篡改签发。"""

from __future__ import annotations

import json
from dataclasses import replace

from berth_slot_index.core.quay_wal_store import (
    QuayWalStore,
    TerminalIndexConfig,
    sha256_canonical,
    utc_now_iso,
    write_json_atomic,
)
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.quay_epoch_catalog.contracts import EpochNotFoundError
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from berth_slot_index.vessel_delta_ingest.contracts import BerthSlotSpec
from .contracts import (
    StormRollbackRequest,
    VesselWithdrawalRequest,
    WithdrawalOutcome,
    WithdrawalVoucher,
)


def _snapshot_contains_at_risk_slots(
    snapshot,
    affected_imos: set[str],
    affected_quays: set[str],
) -> bool:
    """判断世代快照的存活档期中是否包含涉险船舶 IMO 或涉险泊区的船期。"""
    if not affected_imos and not affected_quays:
        return False
    for slot in snapshot.live_slots():
        if slot.vessel_imo in affected_imos or slot.quay_code in affected_quays:
            return True
    return False


def resolve_clean_rollback_target(
    catalog: QuayEpochCatalogService,
    from_epoch_id: int,
    request: StormRollbackRequest,
) -> int:
    """解析封港回滚目标世代。

    - 显式 target_epoch_id：必须位于当前活跃世代的 parent 血缘链上，否则拒绝（不得误用旁支）。
    - 自动模式：沿当前世代血缘逐代向上，跳过废弃/回收世代以及仍含涉险船期的世代，
      返回最近的清洁代；找不到则抛出 EpochNotFoundError。
    """
    if request.target_epoch_id is not None:
        if not catalog.is_on_active_lineage(request.target_epoch_id):
            raise EpochNotFoundError(
                f"target_epoch_id {request.target_epoch_id} is not on the active lineage "
                f"rooted at epoch {from_epoch_id}; refusing side-branch rollback"
            )
        return request.target_epoch_id

    affected_imos = set(request.affected_vessel_imos)
    affected_quays = set(request.affected_quay_codes)
    lineage = catalog.get_epoch_lineage(from_epoch_id)
    for ep in lineage:
        if ep.epoch_id == from_epoch_id:
            continue
        if ep.status in {"ROLLED_BACK", "ABANDONED", "RECLAIMED"}:
            continue
        snapshot = catalog.load_epoch_snapshot(ep.epoch_id)
        if _snapshot_contains_at_risk_slots(snapshot, affected_imos, affected_quays):
            continue
        return ep.epoch_id
    raise EpochNotFoundError(
        f"no clean ancestor epoch available on the active lineage before epoch {from_epoch_id}"
    )


def sign_voucher_payload(
    voucher_id: str,
    storm_notice_id: str,
    action_kind: str,
    rolled_back_from_epoch: int,
    restored_epoch_id: int,
    affected_vessels: tuple[str, ...],
    affected_slots: tuple[str, ...],
    reason: str,
    issued_utc: str,
    signing_salt: str,
) -> str:
    body = {
        "voucher_id": voucher_id,
        "storm_notice_id": storm_notice_id,
        "action_kind": action_kind,
        "rolled_back_from_epoch": rolled_back_from_epoch,
        "restored_epoch_id": restored_epoch_id,
        "affected_vessels": list(affected_vessels),
        "affected_slots": list(affected_slots),
        "reason": reason,
        "issued_utc": issued_utc,
        "signing_salt": signing_salt,
    }
    return sha256_canonical(body)


def verify_voucher_integrity(voucher: WithdrawalVoucher, signing_salt: str) -> bool:
    expected = sign_voucher_payload(
        voucher_id=voucher.voucher_id,
        storm_notice_id=voucher.storm_notice_id,
        action_kind=voucher.action_kind,
        rolled_back_from_epoch=voucher.rolled_back_from_epoch,
        restored_epoch_id=voucher.restored_epoch_id,
        affected_vessels=voucher.affected_vessels,
        affected_slots=voucher.affected_slots,
        reason=voucher.reason,
        issued_utc=voucher.issued_utc,
        signing_salt=signing_salt,
    )
    return expected == voucher.signature_sha256


def _persist_voucher_and_tombstones(
    store: QuayWalStore,
    voucher: WithdrawalVoucher,
    tombstone_rows: list[tuple[str, int, str, str, str, str]],
) -> None:
    with store.write_transaction() as conn:
        conn.execute(
            """
            INSERT INTO withdrawal_vouchers (
                voucher_id, storm_notice_id, action_kind,
                rolled_back_from_epoch, restored_epoch_id,
                affected_vessels_json, affected_slots_json,
                reason, issued_utc, signature_sha256
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                voucher.voucher_id,
                voucher.storm_notice_id,
                voucher.action_kind,
                voucher.rolled_back_from_epoch,
                voucher.restored_epoch_id,
                json.dumps(list(voucher.affected_vessels), ensure_ascii=False),
                json.dumps(list(voucher.affected_slots), ensure_ascii=False),
                voucher.reason,
                voucher.issued_utc,
                voucher.signature_sha256,
            ),
        )
        if tombstone_rows:
            conn.executemany(
                """
                INSERT OR REPLACE INTO tombstone_registry (
                    tombstone_id, epoch_id, slot_key, vessel_imo, reason, compacted, marked_utc
                ) VALUES (?, ?, ?, ?, ?, 0, ?)
                """,
                tombstone_rows,
            )


def execute_storm_rollback(
    store: QuayWalStore,
    catalog: QuayEpochCatalogService,
    config: TerminalIndexConfig,
    request: StormRollbackRequest,
) -> WithdrawalOutcome:
    """执行临时封港全世代原子回滚并签发撤单凭证。"""
    pointer = catalog.get_active_pointer()
    if pointer is None:
        raise EpochNotFoundError("cannot rollback: no active epoch exists")

    from_epoch_id = pointer.active_epoch_id
    lock_ver = (
        request.expected_lock_version
        if request.expected_lock_version is not None
        else pointer.lock_version
    )

    target_epoch_id = resolve_clean_rollback_target(
        catalog=catalog,
        from_epoch_id=from_epoch_id,
        request=request,
    )

    if target_epoch_id == from_epoch_id:
        raise ValueError(f"target_epoch_id ({target_epoch_id}) equals active epoch")

    from_snapshot = catalog.load_epoch_snapshot(from_epoch_id)
    target_snapshot = catalog.load_epoch_snapshot(target_epoch_id)

    from_live = {slot.slot_key: slot for slot in from_snapshot.live_slots()}
    target_live = {slot.slot_key: slot for slot in target_snapshot.live_slots()}
    reverted_keys = sorted(set(from_live) - set(target_live))
    reverted_vessels = sorted({from_live[k].vessel_imo for k in reverted_keys})

    _, new_pointer, previous_epoch = catalog.switch_active_epoch(
        target_epoch_id=target_epoch_id,
        expected_lock_version=lock_ver,
        mark_aborted_status="ROLLED_BACK",
    )

    now_utc = utc_now_iso()
    voucher_id = f"WV-RB-{previous_epoch}TO{target_epoch_id}-{sha256_canonical([request.storm_notice_id, previous_epoch, target_epoch_id, new_pointer.lock_version])[:10].upper()}"
    signature = sign_voucher_payload(
        voucher_id=voucher_id,
        storm_notice_id=request.storm_notice_id,
        action_kind="STORM_EPOCH_ROLLBACK",
        rolled_back_from_epoch=previous_epoch,
        restored_epoch_id=target_epoch_id,
        affected_vessels=tuple(reverted_vessels),
        affected_slots=tuple(reverted_keys),
        reason=request.reason,
        issued_utc=now_utc,
        signing_salt=config.voucher_signing_salt,
    )
    voucher = WithdrawalVoucher(
        voucher_id=voucher_id,
        storm_notice_id=request.storm_notice_id,
        action_kind="STORM_EPOCH_ROLLBACK",
        rolled_back_from_epoch=previous_epoch,
        restored_epoch_id=target_epoch_id,
        affected_vessels=tuple(reverted_vessels),
        affected_slots=tuple(reverted_keys),
        reason=request.reason,
        issued_utc=now_utc,
        signature_sha256=signature,
    )

    tomb_rows = [
        (
            f"TB-{previous_epoch}-{slot_key}",
            previous_epoch,
            slot_key,
            from_live[slot_key].vessel_imo,
            f"storm_rollback:{request.storm_notice_id}",
            now_utc,
        )
        for slot_key in reverted_keys
    ]
    _persist_voucher_and_tombstones(store, voucher, tomb_rows)

    exported_path: str | None = None
    if request.voucher_output_path:
        dest = write_json_atomic(request.voucher_output_path, voucher.to_dict())
        exported_path = str(dest)

    return WithdrawalOutcome(
        voucher=voucher,
        new_active_epoch_id=new_pointer.active_epoch_id,
        new_lock_version=new_pointer.lock_version,
        tombstones_recorded=len(tomb_rows),
        exported_voucher_path=exported_path,
    )


def execute_targeted_withdrawal(
    store: QuayWalStore,
    catalog: QuayEpochCatalogService,
    seg_service: DraftInvertedSegService,
    config: TerminalIndexConfig,
    request: VesselWithdrawalRequest,
) -> WithdrawalOutcome:
    """按船舶 IMO 或受影响泊区定向标墓碑、重建新世代倒排段并签发撤船凭证。"""
    if not request.vessel_imos and not request.quay_codes:
        raise ValueError("targeted withdrawal requires at least one vessel_imo or quay_code")

    pointer = catalog.get_active_pointer()
    if pointer is None:
        raise EpochNotFoundError("cannot withdraw vessels: no active epoch exists")

    current_snapshot = catalog.load_active_snapshot()
    lock_ver = (
        request.expected_lock_version
        if request.expected_lock_version is not None
        else pointer.lock_version
    )

    imo_set = set(request.vessel_imos)
    quay_set = set(request.quay_codes)
    updated_slots: list[BerthSlotSpec] = []
    withdrawn_slots: list[BerthSlotSpec] = []

    for slot in current_snapshot.slots:
        if not slot.is_tombstone and (slot.vessel_imo in imo_set or slot.quay_code in quay_set):
            marked = replace(slot, is_tombstone=True)
            updated_slots.append(marked)
            withdrawn_slots.append(marked)
        else:
            updated_slots.append(slot)

    seg_report = seg_service.build_segment(updated_slots)
    ver_tag = request.version_tag or (
        f"withdraw-{request.storm_notice_id}-e{current_snapshot.metadata.epoch_id}-v{lock_ver + 1}"
    )
    new_meta, new_pointer = catalog.publish_epoch(
        version_tag=ver_tag,
        slots=updated_slots,
        segment=seg_report.snapshot,
        expected_lock_version=lock_ver,
        status="ACTIVE",
        note=f"targeted withdrawal {request.storm_notice_id}: {request.reason}",
    )

    now_utc = utc_now_iso()
    affected_slots = tuple(sorted(s.slot_key for s in withdrawn_slots))
    affected_vessels = tuple(sorted({s.vessel_imo for s in withdrawn_slots}))
    voucher_id = f"WV-WD-{current_snapshot.metadata.epoch_id}TO{new_meta.epoch_id}-{sha256_canonical([request.storm_notice_id, affected_slots, new_pointer.lock_version])[:10].upper()}"
    signature = sign_voucher_payload(
        voucher_id=voucher_id,
        storm_notice_id=request.storm_notice_id,
        action_kind="TARGETED_VESSEL_WITHDRAWAL",
        rolled_back_from_epoch=current_snapshot.metadata.epoch_id,
        restored_epoch_id=new_meta.epoch_id,
        affected_vessels=affected_vessels,
        affected_slots=affected_slots,
        reason=request.reason,
        issued_utc=now_utc,
        signing_salt=config.voucher_signing_salt,
    )
    voucher = WithdrawalVoucher(
        voucher_id=voucher_id,
        storm_notice_id=request.storm_notice_id,
        action_kind="TARGETED_VESSEL_WITHDRAWAL",
        rolled_back_from_epoch=current_snapshot.metadata.epoch_id,
        restored_epoch_id=new_meta.epoch_id,
        affected_vessels=affected_vessels,
        affected_slots=affected_slots,
        reason=request.reason,
        issued_utc=now_utc,
        signature_sha256=signature,
    )
    tomb_rows = [
        (
            f"TB-{new_meta.epoch_id}-{slot.slot_key}",
            new_meta.epoch_id,
            slot.slot_key,
            slot.vessel_imo,
            f"targeted_withdraw:{request.storm_notice_id}",
            now_utc,
        )
        for slot in withdrawn_slots
    ]
    _persist_voucher_and_tombstones(store, voucher, tomb_rows)

    exported_path: str | None = None
    if request.voucher_output_path:
        dest = write_json_atomic(request.voucher_output_path, voucher.to_dict())
        exported_path = str(dest)

    return WithdrawalOutcome(
        voucher=voucher,
        new_active_epoch_id=new_pointer.active_epoch_id,
        new_lock_version=new_pointer.lock_version,
        tombstones_recorded=len(tomb_rows),
        exported_voucher_path=exported_path,
    )


def fetch_all_vouchers(store: QuayWalStore) -> list[WithdrawalVoucher]:
    with store.read_connection() as conn:
        rows = conn.execute(
            "SELECT * FROM withdrawal_vouchers ORDER BY issued_utc ASC, voucher_id ASC"
        ).fetchall()
    result: list[WithdrawalVoucher] = []
    for row in rows:
        result.append(
            WithdrawalVoucher(
                voucher_id=str(row["voucher_id"]),
                storm_notice_id=str(row["storm_notice_id"]),
                action_kind=str(row["action_kind"]),
                rolled_back_from_epoch=int(row["rolled_back_from_epoch"]),
                restored_epoch_id=int(row["restored_epoch_id"]),
                affected_vessels=tuple(json.loads(str(row["affected_vessels_json"]))),
                affected_slots=tuple(json.loads(str(row["affected_slots_json"]))),
                reason=str(row["reason"]),
                issued_utc=str(row["issued_utc"]),
                signature_sha256=str(row["signature_sha256"]),
            )
        )
    return result
