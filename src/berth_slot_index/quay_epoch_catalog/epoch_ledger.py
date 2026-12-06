"""M3 世代账本引擎：SQLite WAL 事务发布、CAS 乐观锁指针推进与原子回退。"""

from __future__ import annotations

import json
import sqlite3
from typing import Iterable

from berth_slot_index.core.quay_wal_store import QuayWalStore, utc_now_iso
from berth_slot_index.draft_inverted_seg.contracts import InvertedSegmentSnapshot
from berth_slot_index.vessel_delta_ingest.contracts import BerthSlotSpec
from .contracts import (
    ActiveEpochPointer,
    EpochConflictError,
    EpochMetadata,
    EpochNotFoundError,
    EpochSnapshot,
)


def _row_to_metadata(row: sqlite3.Row) -> EpochMetadata:
    return EpochMetadata(
        epoch_id=int(row["epoch_id"]),
        version_tag=str(row["version_tag"]),
        parent_epoch_id=int(row["parent_epoch_id"]) if row["parent_epoch_id"] is not None else None,
        status=str(row["status"]),
        slot_count=int(row["slot_count"]),
        tombstone_count=int(row["tombstone_count"]),
        segment_digest=str(row["segment_digest"]),
        created_utc=str(row["created_utc"]),
        note=str(row["note"]),
    )


def _row_to_slot(row: sqlite3.Row) -> BerthSlotSpec:
    tags = tuple(json.loads(str(row["cargo_tags_json"])))
    return BerthSlotSpec(
        slot_key=str(row["slot_key"]),
        quay_code=str(row["quay_code"]),
        berth_no=str(row["berth_no"]),
        vessel_imo=str(row["vessel_imo"]),
        voyage_code=str(row["voyage_code"]),
        start_ts_utc=str(row["start_ts_utc"]),
        end_ts_utc=str(row["end_ts_utc"]),
        draft_depth_m=float(row["draft_depth_m"]),
        crane_count=int(row["crane_count"]),
        reefer_plugs=int(row["reefer_plugs"]),
        cargo_tags=tags,
        is_tombstone=bool(int(row["is_tombstone"])),
    )


# 不允许作为回滚目标的世代状态：回滚废弃尖峰、旁支废弃世代与已回收世代。
UNSAFE_EPOCH_STATUSES = frozenset({"ROLLED_BACK", "ABANDONED", "RECLAIMED"})


def _walk_parent_chain(conn: sqlite3.Connection, start_epoch_id: int) -> list[int]:
    """沿 parent_epoch_id 血缘从给定世代向上回溯，返回包含起点的有序世代 ID 列表。"""
    lineage_ids: list[int] = []
    current: int | None = int(start_epoch_id)
    seen: set[int] = set()
    while current is not None and current not in seen:
        seen.add(current)
        lineage_ids.append(current)
        row = conn.execute(
            "SELECT parent_epoch_id FROM index_epochs WHERE epoch_id = ?",
            (current,),
        ).fetchone()
        if row is None:
            break
        parent = row["parent_epoch_id"]
        current = int(parent) if parent is not None else None
    return lineage_ids


def fetch_epoch_lineage(store: QuayWalStore, epoch_id: int) -> list[EpochMetadata]:
    """读取某世代沿 parent_epoch_id 向上的完整血缘（首元素为该世代本身）。"""
    with store.read_connection() as conn:
        lineage_ids = _walk_parent_chain(conn, epoch_id)
        if not lineage_ids:
            return []
        placeholders = ",".join("?" for _ in lineage_ids)
        rows = conn.execute(
            f"SELECT * FROM index_epochs WHERE epoch_id IN ({placeholders})",
            tuple(lineage_ids),
        ).fetchall()
    row_by_id = {int(row["epoch_id"]): row for row in rows}
    return [_row_to_metadata(row_by_id[eid]) for eid in lineage_ids if eid in row_by_id]


def fetch_active_pointer(store: QuayWalStore) -> ActiveEpochPointer | None:
    with store.read_connection() as conn:
        row = conn.execute(
            "SELECT active_epoch_id, lock_version, updated_utc FROM active_pointer WHERE singleton_id = 1"
        ).fetchone()
        if row is None:
            return None
        return ActiveEpochPointer(
            active_epoch_id=int(row["active_epoch_id"]),
            lock_version=int(row["lock_version"]),
            updated_utc=str(row["updated_utc"]),
        )


def publish_epoch_cas(
    store: QuayWalStore,
    version_tag: str,
    slots: Iterable[BerthSlotSpec],
    segment: InvertedSegmentSnapshot,
    expected_lock_version: int | None = None,
    status: str = "ACTIVE",
    note: str = "",
) -> tuple[EpochMetadata, ActiveEpochPointer]:
    """在 SQLite WAL 独占写事务中原子发布新世代并校验 CAS 乐观锁（TRAP-26）。"""
    slot_list = sorted(list(slots), key=lambda s: s.slot_key)
    live_count = sum(1 for s in slot_list if not s.is_tombstone)
    tomb_count = len(slot_list) - live_count
    now_utc = utc_now_iso()
    posting_payload, stats_payload = segment.to_storage_dicts()
    posting_json = json.dumps(posting_payload, ensure_ascii=False, sort_keys=True)
    stats_json = json.dumps(stats_payload, ensure_ascii=False, sort_keys=True)

    with store.write_transaction() as conn:
        ptr_row = conn.execute(
            "SELECT active_epoch_id, lock_version FROM active_pointer WHERE singleton_id = 1"
        ).fetchone()

        if ptr_row is None:
            if expected_lock_version is not None and expected_lock_version != 0:
                raise EpochConflictError(
                    f"CAS mismatch on initial publish: expected lock_version={expected_lock_version}, actual=0",
                    expected_lock_version=expected_lock_version,
                    actual_lock_version=0,
                )
            parent_epoch_id: int | None = None
            new_lock_version = 1
        else:
            current_epoch_id = int(ptr_row["active_epoch_id"])
            current_lock = int(ptr_row["lock_version"])
            if expected_lock_version is not None and expected_lock_version != current_lock:
                raise EpochConflictError(
                    f"CAS optimistic lock rejected: expected lock_version={expected_lock_version}, actual={current_lock}",
                    expected_lock_version=expected_lock_version,
                    actual_lock_version=current_lock,
                )
            parent_epoch_id = current_epoch_id
            new_lock_version = current_lock + 1

        try:
            cur = conn.execute(
                """
                INSERT INTO index_epochs (
                    version_tag, parent_epoch_id, status, slot_count,
                    tombstone_count, segment_digest, created_utc, note
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    version_tag,
                    parent_epoch_id,
                    status,
                    live_count,
                    tomb_count,
                    segment.segment_digest,
                    now_utc,
                    note,
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise EpochConflictError(f"duplicate version_tag {version_tag!r}: {exc}") from exc

        new_epoch_id = int(cur.lastrowid)

        conn.executemany(
            """
            INSERT INTO berth_slot_records (
                epoch_id, slot_key, quay_code, berth_no, vessel_imo, voyage_code,
                start_ts_utc, end_ts_utc, draft_depth_m, crane_count, reefer_plugs,
                cargo_tags_json, is_tombstone
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    new_epoch_id,
                    slot.slot_key,
                    slot.quay_code,
                    slot.berth_no,
                    slot.vessel_imo,
                    slot.voyage_code,
                    slot.start_ts_utc,
                    slot.end_ts_utc,
                    slot.draft_depth_m,
                    slot.crane_count,
                    slot.reefer_plugs,
                    json.dumps(list(slot.cargo_tags), ensure_ascii=False),
                    1 if slot.is_tombstone else 0,
                )
                for slot in slot_list
            ],
        )

        conn.execute(
            """
            INSERT INTO inverted_segment_blobs (
                epoch_id, segment_digest, posting_json, stats_json, built_utc
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (new_epoch_id, segment.segment_digest, posting_json, stats_json, segment.built_utc),
        )

        if ptr_row is None:
            conn.execute(
                """
                INSERT INTO active_pointer (singleton_id, active_epoch_id, lock_version, updated_utc)
                VALUES (1, ?, ?, ?)
                """,
                (new_epoch_id, new_lock_version, now_utc),
            )
        else:
            current_lock = int(ptr_row["lock_version"])
            updated = conn.execute(
                """
                UPDATE active_pointer
                SET active_epoch_id = ?, lock_version = ?, updated_utc = ?
                WHERE singleton_id = 1 AND lock_version = ?
                """,
                (new_epoch_id, new_lock_version, now_utc, current_lock),
            )
            if updated.rowcount != 1:
                raise EpochConflictError(
                    "CAS active_pointer update affected 0 rows",
                    expected_lock_version=current_lock,
                )
            conn.execute(
                "UPDATE index_epochs SET status = 'SUPERSEDED' WHERE epoch_id = ? AND status = 'ACTIVE'",
                (parent_epoch_id,),
            )

        meta_row = conn.execute(
            "SELECT * FROM index_epochs WHERE epoch_id = ?",
            (new_epoch_id,),
        ).fetchone()
        assert meta_row is not None

    return (
        _row_to_metadata(meta_row),
        ActiveEpochPointer(
            active_epoch_id=new_epoch_id,
            lock_version=new_lock_version,
            updated_utc=now_utc,
        ),
    )


def switch_active_epoch_cas(
    store: QuayWalStore,
    target_epoch_id: int,
    expected_lock_version: int,
    mark_aborted_status: str = "ROLLED_BACK",
) -> tuple[EpochMetadata, ActiveEpochPointer, int]:
    """原子切换活跃世代指针到历史安全世代（用于封港回滚，受 CAS 乐观锁保护，TRAP-26）。"""
    now_utc = utc_now_iso()
    with store.write_transaction() as conn:
        ptr_row = conn.execute(
            "SELECT active_epoch_id, lock_version FROM active_pointer WHERE singleton_id = 1"
        ).fetchone()
        if ptr_row is None:
            raise EpochNotFoundError("no active epoch pointer initialized")

        previous_epoch_id = int(ptr_row["active_epoch_id"])
        current_lock = int(ptr_row["lock_version"])
        if expected_lock_version != current_lock:
            raise EpochConflictError(
                f"rollback CAS lock conflict: expected={expected_lock_version}, actual={current_lock}",
                expected_lock_version=expected_lock_version,
                actual_lock_version=current_lock,
            )

        target_row = conn.execute(
            "SELECT * FROM index_epochs WHERE epoch_id = ?",
            (target_epoch_id,),
        ).fetchone()
        if target_row is None:
            raise EpochNotFoundError(f"target rollback epoch {target_epoch_id} does not exist")

        if str(target_row["status"]) == "RECLAIMED":
            raise EpochNotFoundError(f"target epoch {target_epoch_id} was already reclaimed")

        # 血缘护栏：回滚目标必须位于当前活跃世代的 parent_epoch_id 血缘链上，
        # 杜绝误用旁支世代（TRAP 防线：回滚不得跳血缘）。
        lineage_ids = set(_walk_parent_chain(conn, previous_epoch_id))
        if target_epoch_id not in lineage_ids:
            raise EpochNotFoundError(
                f"target epoch {target_epoch_id} is not on the active lineage rooted at "
                f"epoch {previous_epoch_id}; side-branch rollback is forbidden"
            )

        new_lock = current_lock + 1
        updated = conn.execute(
            """
            UPDATE active_pointer
            SET active_epoch_id = ?, lock_version = ?, updated_utc = ?
            WHERE singleton_id = 1 AND lock_version = ?
            """,
            (target_epoch_id, new_lock, now_utc, current_lock),
        )
        if updated.rowcount != 1:
            raise EpochConflictError("atomic rollback CAS failed to update pointer")

        if previous_epoch_id != target_epoch_id:
            # 旁支废弃：不在目标世代血缘上、且尚未回收的历史世代一律标记 ABANDONED，
            # 使其在当前检索与后续自动回滚目标选择中立即失效。
            placeholders = ",".join("?" for _ in lineage_ids)
            conn.execute(
                f"""
                UPDATE index_epochs
                SET status = 'ABANDONED'
                WHERE epoch_id NOT IN ({placeholders})
                  AND status NOT IN ('RECLAIMED', 'ABANDONED')
                """,
                tuple(lineage_ids),
            )
            # 当前活跃尖峰标记为回滚废弃（其同时不在目标血缘集合内，ABANDONED 覆盖以 ROLLED_BACK 为准）。
            conn.execute(
                "UPDATE index_epochs SET status = ? WHERE epoch_id = ?",
                (mark_aborted_status, previous_epoch_id),
            )
        conn.execute(
            "UPDATE index_epochs SET status = 'ACTIVE' WHERE epoch_id = ?",
            (target_epoch_id,),
        )
        refreshed = conn.execute(
            "SELECT * FROM index_epochs WHERE epoch_id = ?",
            (target_epoch_id,),
        ).fetchone()
        assert refreshed is not None

    return (
        _row_to_metadata(refreshed),
        ActiveEpochPointer(
            active_epoch_id=target_epoch_id,
            lock_version=new_lock,
            updated_utc=now_utc,
        ),
        previous_epoch_id,
    )


def read_epoch_snapshot(store: QuayWalStore, epoch_id: int) -> EpochSnapshot:
    with store.read_connection() as conn:
        meta_row = conn.execute(
            "SELECT * FROM index_epochs WHERE epoch_id = ?",
            (epoch_id,),
        ).fetchone()
        if meta_row is None:
            raise EpochNotFoundError(f"epoch {epoch_id} not found")

        seg_row = conn.execute(
            "SELECT posting_json, stats_json FROM inverted_segment_blobs WHERE epoch_id = ?",
            (epoch_id,),
        ).fetchone()
        if seg_row is None:
            raise EpochNotFoundError(f"inverted segment missing for epoch {epoch_id}")

        slot_rows = conn.execute(
            """
            SELECT * FROM berth_slot_records
            WHERE epoch_id = ?
            ORDER BY quay_code, berth_no, start_ts_utc, slot_key
            """,
            (epoch_id,),
        ).fetchall()

    segment = InvertedSegmentSnapshot.from_storage_dicts(
        posting_payload=json.loads(str(seg_row["posting_json"])),
        stats_payload=json.loads(str(seg_row["stats_json"])),
    )
    return EpochSnapshot(
        metadata=_row_to_metadata(meta_row),
        slots=tuple(_row_to_slot(row) for row in slot_rows),
        segment=segment,
    )


def list_all_epochs(store: QuayWalStore) -> list[EpochMetadata]:
    with store.read_connection() as conn:
        rows = conn.execute(
            "SELECT * FROM index_epochs ORDER BY epoch_id ASC"
        ).fetchall()
    return [_row_to_metadata(row) for row in rows]


def delete_reclaimable_epochs(
    store: QuayWalStore,
    retain_recent: int,
    pinned_epoch_ids: Iterable[int] = (),
) -> list[int]:
    """回收超出保留窗口且非活跃、非锚定的历史旧世代段数据。"""
    pinned = set(int(e) for e in pinned_epoch_ids)
    reclaimed: list[int] = []
    with store.write_transaction() as conn:
        ptr = conn.execute(
            "SELECT active_epoch_id FROM active_pointer WHERE singleton_id = 1"
        ).fetchone()
        if ptr is not None:
            pinned.add(int(ptr["active_epoch_id"]))

        rows = conn.execute(
            "SELECT epoch_id, status FROM index_epochs ORDER BY epoch_id DESC"
        ).fetchall()
        keep_ids = {int(row["epoch_id"]) for row in rows[: max(1, retain_recent)]} | pinned

        for row in rows:
            eid = int(row["epoch_id"])
            status = str(row["status"])
            if eid in keep_ids or status == "RECLAIMED":
                continue
            conn.execute("DELETE FROM berth_slot_records WHERE epoch_id = ?", (eid,))
            conn.execute("DELETE FROM inverted_segment_blobs WHERE epoch_id = ?", (eid,))
            conn.execute(
                "UPDATE index_epochs SET status = 'RECLAIMED', slot_count = 0, tombstone_count = 0 WHERE epoch_id = ?",
                (eid,),
            )
            reclaimed.append(eid)

    reclaimed.sort()
    return reclaimed
