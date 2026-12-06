"""M7 重放审计引擎：倒排段确定性重算、窗口守恒、僵尸泊位排查与证据持久化。"""

from __future__ import annotations

import json
from collections import defaultdict

from berth_slot_index.berth_search_exec.contracts import BerthSearchQuery
from berth_slot_index.berth_search_exec.service import BerthSearchExecService
from berth_slot_index.core.quay_wal_store import (
    QuayWalStore,
    TerminalIndexConfig,
    parse_utc_timestamp,
    sha256_canonical,
    utc_now_iso,
    write_json_atomic,
)
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.quay_epoch_catalog.contracts import EpochNotFoundError
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from berth_slot_index.storm_withdraw_mgr.service import StormWithdrawMgrService
from .contracts import ConservationCheck, ReplayAuditReport, VoucherVerificationItem


def _count_berth_overlap_violations(
    live_slots: tuple[object, ...],
    allow_exact_adjacency: bool,
) -> int:
    by_berth: dict[str, list[tuple[object, object, str]]] = defaultdict(list)
    for slot in live_slots:
        start_dt = parse_utc_timestamp(slot.start_ts_utc)  # type: ignore[attr-defined]
        end_dt = parse_utc_timestamp(slot.end_ts_utc)  # type: ignore[attr-defined]
        by_berth[slot.berth_uid()].append((start_dt, end_dt, slot.slot_key))  # type: ignore[attr-defined]

    violations = 0
    for intervals in by_berth.values():
        ordered = sorted(intervals, key=lambda item: (item[0], item[1], item[2]))
        for idx in range(len(ordered) - 1):
            _, prev_end, _ = ordered[idx]
            next_start, _, _ = ordered[idx + 1]
            if allow_exact_adjacency:
                if next_start < prev_end:
                    violations += 1
            else:
                if next_start <= prev_end:
                    violations += 1
    return violations


def execute_full_replay_audit(
    store: QuayWalStore,
    catalog: QuayEpochCatalogService,
    seg_service: DraftInvertedSegService,
    search_service: BerthSearchExecService,
    withdraw_service: StormWithdrawMgrService,
    config: TerminalIndexConfig,
    evidence_output_path: str | None = None,
) -> ReplayAuditReport:
    """对当前活跃世代执行全量重放对账、守恒检查与原子证据输出。"""
    pointer = catalog.get_active_pointer()
    if pointer is None:
        raise EpochNotFoundError("cannot verify replay: no active epoch published")

    snapshot = catalog.load_active_snapshot()
    live_slots = snapshot.live_slots()
    tomb_slots = snapshot.tombstoned_slots()
    live_keys = {slot.slot_key for slot in live_slots}
    tomb_keys = {slot.slot_key for slot in tomb_slots}

    # 1. 重放活跃世代泊位记录，重算倒排索引段摘要并与落盘摘要比对
    replayed_report = seg_service.build_segment(snapshot.slots)
    replayed_digest = replayed_report.snapshot.segment_digest
    stored_digest = snapshot.segment.segment_digest
    digest_match = (
        replayed_digest == stored_digest
        and stored_digest == snapshot.metadata.segment_digest
    )

    # 2. 通过检索执行层做全量宽条件召回，验证可达泊位数 == 存活泊位数且零僵尸泊位
    probe_top_k = max(1, len(snapshot.slots) + 16)
    probe_query = BerthSearchQuery(
        query_id=f"AUDIT-PROBE-E{snapshot.metadata.epoch_id}",
        required_draft_m=config.draft_min_m,
        min_cranes=config.min_cranes,
        min_reefer_plugs=0,
        require_ukc_margin=False,
        top_k=probe_top_k,
    )
    probe_resp = search_service.search_single(probe_query)
    hit_keys = {hit.slot_key for hit in probe_resp.hits}

    ghost_in_search = len(hit_keys - live_keys) + len(hit_keys & tomb_keys)
    ghost_in_segment = len(set(snapshot.segment.doc_lengths) & tomb_keys)
    ghost_berth_count = ghost_in_search + ghost_in_segment

    # 3. 核验可泊窗口守恒关系与同泊位不重叠不变式
    conservation_delta = (
        abs(len(live_slots) - snapshot.metadata.slot_count)
        + abs(len(tomb_slots) - snapshot.metadata.tombstone_count)
        + abs(len(live_slots) - snapshot.segment.doc_count)
        + abs(len(live_slots) - len(hit_keys))
    )
    overlap_violations = _count_berth_overlap_violations(
        live_slots,
        allow_exact_adjacency=config.allow_exact_adjacency,
    )
    conservation_ok = (
        conservation_delta == 0
        and ghost_berth_count == 0
        and overlap_violations == 0
    )
    conservation = ConservationCheck(
        epoch_id=snapshot.metadata.epoch_id,
        total_records=len(snapshot.slots),
        live_slots=len(live_slots),
        tombstoned_slots=len(tomb_slots),
        metadata_slot_count=snapshot.metadata.slot_count,
        metadata_tombstone_count=snapshot.metadata.tombstone_count,
        segment_doc_count=snapshot.segment.doc_count,
        search_reachable_live=len(hit_keys),
        conservation_delta=conservation_delta,
        ghost_berth_count=ghost_berth_count,
        overlap_violation_count=overlap_violations,
        passed=conservation_ok,
    )

    # 4. 校验所有历史封港/撤船凭证的 SHA-256 签名完整性
    voucher_items: list[VoucherVerificationItem] = []
    for voucher in withdraw_service.list_vouchers():
        valid = withdraw_service.verify_voucher(voucher)
        voucher_items.append(
            VoucherVerificationItem(
                voucher_id=voucher.voucher_id,
                storm_notice_id=voucher.storm_notice_id,
                action_kind=voucher.action_kind,
                signature_valid=valid,
            )
        )
    all_vouchers_valid = all(item.signature_valid for item in voucher_items)

    anomalies: list[str] = []
    if not digest_match:
        anomalies.append(
            f"segment digest mismatch: stored={stored_digest[:12]} replayed={replayed_digest[:12]}"
        )
    if conservation_delta != 0:
        anomalies.append(f"slot conservation delta={conservation_delta}")
    if ghost_berth_count > 0:
        anomalies.append(f"ghost berths detected={ghost_berth_count}")
    if overlap_violations > 0:
        anomalies.append(f"berth window overlap violations={overlap_violations}")
    if not all_vouchers_valid:
        bad_ids = [item.voucher_id for item in voucher_items if not item.signature_valid]
        anomalies.append(f"invalid voucher signatures: {', '.join(bad_ids)}")

    passed = digest_match and conservation_ok and all_vouchers_valid
    now_utc = utc_now_iso()
    replay_id = f"RPL-E{snapshot.metadata.epoch_id}-L{pointer.lock_version}-{sha256_canonical([snapshot.metadata.epoch_id, replayed_digest, now_utc, len(voucher_items)])[:10].upper()}"

    preliminary_report = ReplayAuditReport(
        replay_id=replay_id,
        checked_epoch_id=snapshot.metadata.epoch_id,
        active_lock_version=pointer.lock_version,
        passed=passed,
        stored_segment_digest=stored_digest,
        replayed_segment_digest=replayed_digest,
        digest_match=digest_match,
        conservation=conservation,
        voucher_checks=tuple(voucher_items),
        all_vouchers_valid=all_vouchers_valid,
        anomalies=tuple(anomalies),
        verified_utc=now_utc,
        exported_evidence_path=None,
    )

    exported_path: str | None = None
    if evidence_output_path:
        dest = write_json_atomic(evidence_output_path, preliminary_report.to_dict())
        exported_path = str(dest)

    final_report = ReplayAuditReport(
        replay_id=preliminary_report.replay_id,
        checked_epoch_id=preliminary_report.checked_epoch_id,
        active_lock_version=preliminary_report.active_lock_version,
        passed=preliminary_report.passed,
        stored_segment_digest=preliminary_report.stored_segment_digest,
        replayed_segment_digest=preliminary_report.replayed_segment_digest,
        digest_match=preliminary_report.digest_match,
        conservation=preliminary_report.conservation,
        voucher_checks=preliminary_report.voucher_checks,
        all_vouchers_valid=preliminary_report.all_vouchers_valid,
        anomalies=preliminary_report.anomalies,
        verified_utc=preliminary_report.verified_utc,
        exported_evidence_path=exported_path,
    )

    with store.write_transaction() as conn:
        conn.execute(
            """
            INSERT INTO audit_replays (
                replay_id, checked_epoch_id, passed, conservation_delta,
                ghost_berth_count, digest_match, report_json, verified_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                final_report.replay_id,
                final_report.checked_epoch_id,
                1 if final_report.passed else 0,
                final_report.conservation.conservation_delta,
                final_report.conservation.ghost_berth_count,
                1 if final_report.digest_match else 0,
                json.dumps(final_report.to_dict(), ensure_ascii=False, sort_keys=True),
                final_report.verified_utc,
            ),
        )

    return final_report


def list_audit_history(store: QuayWalStore) -> list[dict[str, object]]:
    with store.read_connection() as conn:
        rows = conn.execute(
            "SELECT replay_id, checked_epoch_id, passed, conservation_delta, ghost_berth_count, digest_match, verified_utc FROM audit_replays ORDER BY verified_utc ASC, replay_id ASC"
        ).fetchall()
    return [
        {
            "replay_id": str(row["replay_id"]),
            "checked_epoch_id": int(row["checked_epoch_id"]),
            "passed": bool(int(row["passed"])),
            "conservation_delta": int(row["conservation_delta"]),
            "ghost_berth_count": int(row["ghost_berth_count"]),
            "digest_match": bool(int(row["digest_match"])),
            "verified_utc": str(row["verified_utc"]),
        }
        for row in rows
    ]
