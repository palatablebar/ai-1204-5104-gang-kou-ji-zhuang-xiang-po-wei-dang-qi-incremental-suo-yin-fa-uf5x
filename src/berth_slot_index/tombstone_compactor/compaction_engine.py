"""M6 合并回收引擎：墓碑过滤、无僵尸泊位新世代发布与历史旧段空间回收。"""

from __future__ import annotations

import json
from typing import Iterable

from berth_slot_index.core.quay_wal_store import (
    QuayWalStore,
    TerminalIndexConfig,
    sha256_canonical,
    utc_now_iso,
)
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.quay_epoch_catalog.contracts import EpochNotFoundError
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from .contracts import CompactionPlan, CompactionReport, TombstoneEntry


def fetch_tombstones(store: QuayWalStore, only_uncompacted: bool = False) -> list[TombstoneEntry]:
    sql = "SELECT * FROM tombstone_registry"
    if only_uncompacted:
        sql += " WHERE compacted = 0"
    sql += " ORDER BY marked_utc ASC, tombstone_id ASC"
    with store.read_connection() as conn:
        rows = conn.execute(sql).fetchall()
    return [
        TombstoneEntry(
            tombstone_id=str(row["tombstone_id"]),
            epoch_id=int(row["epoch_id"]),
            slot_key=str(row["slot_key"]),
            vessel_imo=str(row["vessel_imo"]),
            reason=str(row["reason"]),
            compacted=bool(int(row["compacted"])),
            marked_utc=str(row["marked_utc"]),
        )
        for row in rows
    ]


def fetch_voucher_baseline_epoch_ids(store: QuayWalStore) -> frozenset[int]:
    """收集全部撤单凭证引用的基线世代（回滚来源/恢复目标与撤船来源/新世代）。

    这些世代是撤单凭证可追溯、可回退的锚点，任何清理回收都不得删除其数据。
    """
    with store.read_connection() as conn:
        rows = conn.execute(
            "SELECT rolled_back_from_epoch, restored_epoch_id FROM withdrawal_vouchers"
        ).fetchall()
    pinned: set[int] = set()
    for row in rows:
        pinned.add(int(row["rolled_back_from_epoch"]))
        pinned.add(int(row["restored_epoch_id"]))
    return frozenset(pinned)


def evaluate_compaction_plan(
    store: QuayWalStore,
    catalog: QuayEpochCatalogService,
    config: TerminalIndexConfig,
    pinned_epoch_ids: Iterable[int] = (),
) -> CompactionPlan:
    """评估活跃世代的墓碑占比与可回收旧世代列表。"""
    snapshot = catalog.load_active_snapshot()
    live_count = len(snapshot.live_slots())
    tomb_count = len(snapshot.tombstoned_slots())
    total = live_count + tomb_count
    ratio = (tomb_count / total) if total > 0 else 0.0

    uncompacted = fetch_tombstones(store, only_uncompacted=True)
    voucher_pinned = fetch_voucher_baseline_epoch_ids(store)
    epochs = catalog.list_epochs()
    pinned = set(int(e) for e in pinned_epoch_ids) | {snapshot.metadata.epoch_id} | set(voucher_pinned)
    ordered_desc = sorted(epochs, key=lambda ep: ep.epoch_id, reverse=True)
    keep = {ep.epoch_id for ep in ordered_desc[: config.retain_recent_epochs]} | pinned
    reclaimable = tuple(
        sorted(
            ep.epoch_id
            for ep in epochs
            if ep.epoch_id not in keep and ep.status != "RECLAIMED"
        )
    )
    should_compact = (
        tomb_count > 0
        or ratio >= config.tombstone_ratio_trigger
        or len(uncompacted) > 0
        or len(reclaimable) > 0
    )
    return CompactionPlan(
        active_epoch_id=snapshot.metadata.epoch_id,
        live_slot_count=live_count,
        tombstone_slot_count=tomb_count,
        uncompacted_registry_count=len(uncompacted),
        tombstone_ratio=ratio,
        should_compact=should_compact,
        reclaimable_epoch_ids=reclaimable,
        voucher_protected_epoch_ids=tuple(sorted(voucher_pinned)),
    )


def run_tombstone_compaction(
    store: QuayWalStore,
    catalog: QuayEpochCatalogService,
    seg_service: DraftInvertedSegService,
    config: TerminalIndexConfig,
    retain_recent_epochs: int | None = None,
    pinned_epoch_ids: Iterable[int] = (),
    version_tag: str | None = None,
    expected_lock_version: int | None = None,
) -> CompactionReport:
    """清理活跃世代中的撤船墓碑，发布零僵尸泊位合并世代并回收历史旧段。"""
    pointer = catalog.get_active_pointer()
    if pointer is None:
        raise EpochNotFoundError("cannot compact: no active epoch exists")

    source_snapshot = catalog.load_active_snapshot()
    source_epoch_id = source_snapshot.metadata.epoch_id
    lock_ver = (
        expected_lock_version
        if expected_lock_version is not None
        else pointer.lock_version
    )

    live_slots = list(source_snapshot.live_slots())
    purged_slot_keys = {slot.slot_key for slot in source_snapshot.tombstoned_slots()}

    # 即使在极少数情况下出现同名墓碑与存活记录，也要按 slot_key 去重并彻底滤除墓碑
    surviving_slots = sorted(
        (slot for slot in live_slots if not slot.is_tombstone and slot.slot_key not in purged_slot_keys),
        key=lambda s: (s.quay_code, s.berth_no, s.start_ts_utc, s.slot_key),
    )

    seg_report = seg_service.build_segment(surviving_slots)
    ver_tag = version_tag or f"compact-e{source_epoch_id}-v{lock_ver + 1}"
    new_meta, _ = catalog.publish_epoch(
        version_tag=ver_tag,
        slots=surviving_slots,
        segment=seg_report.snapshot,
        expected_lock_version=lock_ver,
        status="ACTIVE",
        note=f"compacted from epoch {source_epoch_id}, purged {len(purged_slot_keys)} tombstones",
    )

    # 校验合并后的倒排段不包含任何被清理的墓碑槽位（零僵尸泊位）
    live_posted_keys = set(seg_report.snapshot.doc_lengths)
    ghost_remaining = len(live_posted_keys & purged_slot_keys)

    retain = (
        max(1, int(retain_recent_epochs))
        if retain_recent_epochs is not None
        else config.retain_recent_epochs
    )
    # 被撤船/回滚凭证引用的基线世代不进入清理回收，保留完整回退余地与凭证可追溯性。
    voucher_pinned = fetch_voucher_baseline_epoch_ids(store)
    pinned_set = (
        set(int(e) for e in pinned_epoch_ids)
        | {new_meta.epoch_id}
        | set(voucher_pinned)
    )
    reclaimed_ids = catalog.reclaim_old_epochs(
        retain_recent=retain,
        pinned_epoch_ids=pinned_set,
    )

    now_utc = utc_now_iso()
    run_id = f"CMP-{source_epoch_id}TO{new_meta.epoch_id}-{sha256_canonical([source_epoch_id, new_meta.epoch_id, seg_report.snapshot.segment_digest, now_utc])[:10].upper()}"

    with store.write_transaction() as conn:
        cur = conn.execute(
            "UPDATE tombstone_registry SET compacted = 1 WHERE compacted = 0"
        )
        compacted_rows = int(cur.rowcount)
        conn.execute(
            """
            INSERT INTO compaction_runs (
                run_id, source_epoch_id, target_epoch_id,
                purged_tombstones, reclaimed_epochs_json,
                surviving_slots, executed_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                source_epoch_id,
                new_meta.epoch_id,
                len(purged_slot_keys),
                json.dumps(reclaimed_ids),
                len(surviving_slots),
                now_utc,
            ),
        )

    return CompactionReport(
        run_id=run_id,
        source_epoch_id=source_epoch_id,
        target_epoch_id=new_meta.epoch_id,
        purged_tombstone_slots=len(purged_slot_keys),
        compacted_registry_rows=compacted_rows,
        surviving_live_slots=len(surviving_slots),
        reclaimed_epoch_ids=tuple(reclaimed_ids),
        new_segment_digest=seg_report.snapshot.segment_digest,
        ghost_berths_remaining=ghost_remaining,
        executed_utc=now_utc,
    )


def list_compaction_history(store: QuayWalStore) -> list[dict[str, object]]:
    with store.read_connection() as conn:
        rows = conn.execute(
            "SELECT * FROM compaction_runs ORDER BY executed_utc ASC, run_id ASC"
        ).fetchall()
    return [
        {
            "run_id": str(row["run_id"]),
            "source_epoch_id": int(row["source_epoch_id"]),
            "target_epoch_id": int(row["target_epoch_id"]),
            "purged_tombstones": int(row["purged_tombstones"]),
            "reclaimed_epoch_ids": json.loads(str(row["reclaimed_epochs_json"])),
            "surviving_slots": int(row["surviving_slots"]),
            "executed_utc": str(row["executed_utc"]),
        }
        for row in rows
    ]
