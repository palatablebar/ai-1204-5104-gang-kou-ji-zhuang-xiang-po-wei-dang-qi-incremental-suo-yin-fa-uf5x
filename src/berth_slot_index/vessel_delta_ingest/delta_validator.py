"""M1 校验引擎：半开时间窗 [start, end) 重叠判定、物理界限校验与脏数据幂等隔离。"""

from __future__ import annotations

import math
import re
from datetime import datetime
from typing import Any, Iterable

from berth_slot_index.core.quay_wal_store import (
    TerminalIndexConfig,
    format_utc_timestamp,
    parse_utc_timestamp,
    sha256_canonical,
)
from .contracts import BerthSlotSpec, DeltaBatchResult, QuarantinedEvent, VesselDeltaEvent

IMO_PATTERN = re.compile(r"^IMO\d{7}$")
VALID_OPS = frozenset({"UPSERT", "WITHDRAW"})


def half_open_windows_overlap(
    start_a: datetime,
    end_a: datetime,
    start_b: datetime,
    end_b: datetime,
    allow_exact_adjacency: bool = True,
) -> bool:
    """半开时间窗 [start, end) 重叠检测（TRAP-23）。

    精确邻接 end_a == start_b 或 end_b == start_a 在半开区间下不重叠；
    仅当 start_a < end_b 且 start_b < end_a 时视为泊位时间窗冲突。
    """
    if allow_exact_adjacency:
        return start_a < end_b and start_b < end_a
    return start_a <= end_b and start_b <= end_a


def _clean_tags(raw_tags: Any) -> tuple[str, ...]:
    if raw_tags is None:
        return ()
    if isinstance(raw_tags, str):
        items = re.split(r"[,;\s]+", raw_tags)
    elif isinstance(raw_tags, (list, tuple, set)):
        items = [str(item) for item in raw_tags]
    else:
        return ()
    normalized = {item.strip().lower() for item in items if item and item.strip()}
    return tuple(sorted(normalized))


def _coerce_finite_float(raw: Any, field_name: str) -> float:
    if isinstance(raw, bool) or raw is None:
        raise ValueError(f"{field_name} must be a finite number")
    try:
        val = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} is not numeric: {raw!r}") from exc
    if not math.isfinite(val):
        raise ValueError(f"{field_name} must be finite, got {raw!r}")
    return val


def _coerce_int(raw: Any, field_name: str) -> int:
    if isinstance(raw, bool) or raw is None:
        raise ValueError(f"{field_name} must be an integer")
    if isinstance(raw, float) and (not math.isfinite(raw) or not raw.is_integer()):
        raise ValueError(f"{field_name} must be an exact integer, got {raw!r}")
    try:
        return int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} is not an integer: {raw!r}") from exc


def parse_and_validate_event(
    raw_event: Any,
    config: TerminalIndexConfig,
) -> tuple[VesselDeltaEvent | None, QuarantinedEvent | None]:
    """解析并校验单条船舶增量事件（覆盖 TRAP-23 与 TRAP-25）。"""
    if not isinstance(raw_event, dict):
        return None, QuarantinedEvent(
            event_id="UNKNOWN",
            slot_key="",
            code="MALFORMED_RECORD",
            reason="event payload must be a JSON object",
            raw_snippet={"type": type(raw_event).__name__},
        )

    event_id = str(raw_event.get("event_id") or "").strip() or "UNNAMED"
    slot_key = str(raw_event.get("slot_key") or "").strip()
    op = str(raw_event.get("op") or "UPSERT").strip().upper()
    snippet = {
        "event_id": event_id,
        "op": op,
        "slot_key": slot_key,
        "berth_no": raw_event.get("berth_no"),
        "vessel_imo": raw_event.get("vessel_imo"),
    }

    if op not in VALID_OPS:
        return None, QuarantinedEvent(
            event_id=event_id,
            slot_key=slot_key,
            code="INVALID_OP",
            reason=f"unsupported delta op {op!r}; expected UPSERT or WITHDRAW",
            raw_snippet=snippet,
        )

    if not slot_key:
        return None, QuarantinedEvent(
            event_id=event_id,
            slot_key="",
            code="MISSING_SLOT_KEY",
            reason="slot_key is required for delta processing",
            raw_snippet=snippet,
        )

    if op == "WITHDRAW":
        quay = str(raw_event.get("quay_code") or "").strip().upper()
        berth = str(raw_event.get("berth_no") or "").strip().upper()
        imo = str(raw_event.get("vessel_imo") or "").strip().upper()
        voyage = str(raw_event.get("voyage_code") or "").strip().upper()
        placeholder = BerthSlotSpec(
            slot_key=slot_key,
            quay_code=quay,
            berth_no=berth,
            vessel_imo=imo,
            voyage_code=voyage,
            start_ts_utc="",
            end_ts_utc="",
            draft_depth_m=0.0,
            crane_count=0,
            reefer_plugs=0,
            cargo_tags=(),
            is_tombstone=True,
        )
        fp = sha256_canonical({"op": "WITHDRAW", "slot_key": slot_key})
        return VesselDeltaEvent(event_id=event_id, op="WITHDRAW", slot=placeholder, fingerprint=fp), None

    quay_code = str(raw_event.get("quay_code") or "").strip().upper()
    berth_no = str(raw_event.get("berth_no") or "").strip().upper()
    vessel_imo = str(raw_event.get("vessel_imo") or "").strip().upper()
    voyage_code = str(raw_event.get("voyage_code") or "").strip().upper()
    if not quay_code or not berth_no or not vessel_imo or not voyage_code:
        return None, QuarantinedEvent(
            event_id=event_id,
            slot_key=slot_key,
            code="MISSING_IDENTIFIER",
            reason="quay_code, berth_no, vessel_imo, and voyage_code are mandatory",
            raw_snippet=snippet,
        )

    if not IMO_PATTERN.match(vessel_imo):
        return None, QuarantinedEvent(
            event_id=event_id,
            slot_key=slot_key,
            code="INVALID_IMO",
            reason=f"vessel_imo must match IMO + 7 digits, got {vessel_imo!r}",
            raw_snippet=snippet,
        )

    try:
        start_dt = parse_utc_timestamp(raw_event.get("start_ts") or raw_event.get("start_ts_utc"))
        end_dt = parse_utc_timestamp(raw_event.get("end_ts") or raw_event.get("end_ts_utc"))
    except ValueError as exc:
        return None, QuarantinedEvent(
            event_id=event_id,
            slot_key=slot_key,
            code="INVALID_TIMESTAMP",
            reason=str(exc),
            raw_snippet=snippet,
        )

    duration_sec = (end_dt - start_dt).total_seconds()
    if duration_sec <= 0:
        return None, QuarantinedEvent(
            event_id=event_id,
            slot_key=slot_key,
            code="EMPTY_OR_REVERSED_WINDOW",
            reason=f"half-open window requires start < end, got [{start_dt.isoformat()}, {end_dt.isoformat()})",
            raw_snippet=snippet,
        )

    min_sec = config.min_duration_minutes * 60
    max_sec = config.max_duration_hours * 3600
    if duration_sec < min_sec or duration_sec > max_sec:
        return None, QuarantinedEvent(
            event_id=event_id,
            slot_key=slot_key,
            code="WINDOW_DURATION_OUT_OF_RANGE",
            reason=f"window duration {duration_sec / 60:.1f}m outside [{config.min_duration_minutes}m, {config.max_duration_hours}h]",
            raw_snippet=snippet,
        )

    try:
        draft_m = _coerce_finite_float(raw_event.get("draft_depth_m"), "draft_depth_m")
        cranes = _coerce_int(raw_event.get("crane_count"), "crane_count")
        reefer = _coerce_int(raw_event.get("reefer_plugs", 0), "reefer_plugs")
    except ValueError as exc:
        return None, QuarantinedEvent(
            event_id=event_id,
            slot_key=slot_key,
            code="INVALID_NUMERIC_FIELD",
            reason=str(exc),
            raw_snippet=snippet,
        )

    if not (config.draft_min_m <= draft_m <= config.draft_max_m):
        return None, QuarantinedEvent(
            event_id=event_id,
            slot_key=slot_key,
            code="DRAFT_OUT_OF_RANGE",
            reason=f"draft_depth_m={draft_m} outside [{config.draft_min_m}, {config.draft_max_m}]",
            raw_snippet=snippet,
        )

    if not (config.min_cranes <= cranes <= config.max_cranes):
        return None, QuarantinedEvent(
            event_id=event_id,
            slot_key=slot_key,
            code="CRANE_COUNT_OUT_OF_RANGE",
            reason=f"crane_count={cranes} outside [{config.min_cranes}, {config.max_cranes}]",
            raw_snippet=snippet,
        )

    if not (config.min_reefer_plugs <= reefer <= config.max_reefer_plugs):
        return None, QuarantinedEvent(
            event_id=event_id,
            slot_key=slot_key,
            code="REEFER_OUT_OF_RANGE",
            reason=f"reefer_plugs={reefer} outside [{config.min_reefer_plugs}, {config.max_reefer_plugs}]",
            raw_snippet=snippet,
        )

    start_utc = format_utc_timestamp(start_dt)
    end_utc = format_utc_timestamp(end_dt)
    tags = _clean_tags(raw_event.get("cargo_tags"))
    slot = BerthSlotSpec(
        slot_key=slot_key,
        quay_code=quay_code,
        berth_no=berth_no,
        vessel_imo=vessel_imo,
        voyage_code=voyage_code,
        start_ts_utc=start_utc,
        end_ts_utc=end_utc,
        draft_depth_m=round(draft_m, 3),
        crane_count=cranes,
        reefer_plugs=reefer,
        cargo_tags=tags,
        is_tombstone=False,
    )
    fingerprint = sha256_canonical({"op": "UPSERT", "slot": slot.to_dict()})
    return VesselDeltaEvent(event_id=event_id, op="UPSERT", slot=slot, fingerprint=fingerprint), None


def reconcile_delta_batch(
    batch_id: str,
    raw_events: Iterable[Any],
    existing_live_slots: Iterable[BerthSlotSpec],
    config: TerminalIndexConfig,
) -> DeltaBatchResult:
    """对增量批次执行去重、边界校验、撤单移除与同泊位时间窗冲突检测。"""
    live_by_key: dict[str, BerthSlotSpec] = {
        slot.slot_key: slot
        for slot in existing_live_slots
        if not slot.is_tombstone
    }
    seen_fingerprints: set[str] = {
        sha256_canonical({"op": "UPSERT", "slot": slot.to_dict()})
        for slot in live_by_key.values()
    }

    accepted_upserts: list[BerthSlotSpec] = []
    accepted_withdrawals: list[str] = []
    duplicate_ids: list[str] = []
    quarantined: list[QuarantinedEvent] = []

    for raw_event in raw_events:
        parsed, bad = parse_and_validate_event(raw_event, config)
        if bad is not None:
            quarantined.append(bad)
            continue
        assert parsed is not None

        if parsed.fingerprint in seen_fingerprints:
            duplicate_ids.append(parsed.event_id)
            continue

        if parsed.op == "WITHDRAW":
            seen_fingerprints.add(parsed.fingerprint)
            if parsed.slot.slot_key in live_by_key:
                del live_by_key[parsed.slot.slot_key]
                accepted_withdrawals.append(parsed.slot.slot_key)
            else:
                quarantined.append(
                    QuarantinedEvent(
                        event_id=parsed.event_id,
                        slot_key=parsed.slot.slot_key,
                        code="WITHDRAW_TARGET_MISSING",
                        reason=f"slot_key {parsed.slot.slot_key!r} not present in active live slots",
                        raw_snippet={"slot_key": parsed.slot.slot_key},
                    )
                )
            continue

        cand = parsed.slot
        cand_start = parse_utc_timestamp(cand.start_ts_utc)
        cand_end = parse_utc_timestamp(cand.end_ts_utc)

        conflict_slot: BerthSlotSpec | None = None
        for other_key, other in live_by_key.items():
            if other_key == cand.slot_key:
                continue
            if other.berth_uid() != cand.berth_uid():
                continue
            other_start = parse_utc_timestamp(other.start_ts_utc)
            other_end = parse_utc_timestamp(other.end_ts_utc)
            if half_open_windows_overlap(
                cand_start,
                cand_end,
                other_start,
                other_end,
                allow_exact_adjacency=config.allow_exact_adjacency,
            ):
                conflict_slot = other
                break

        if conflict_slot is not None:
            quarantined.append(
                QuarantinedEvent(
                    event_id=parsed.event_id,
                    slot_key=cand.slot_key,
                    code="BERTH_WINDOW_OVERLAP",
                    reason=(
                        f"berth {cand.berth_uid()} window [{cand.start_ts_utc}, {cand.end_ts_utc}) "
                        f"overlaps {conflict_slot.slot_key} [{conflict_slot.start_ts_utc}, {conflict_slot.end_ts_utc})"
                    ),
                    raw_snippet={
                        "berth": cand.berth_uid(),
                        "conflict_with": conflict_slot.slot_key,
                    },
                )
            )
            continue

        seen_fingerprints.add(parsed.fingerprint)
        live_by_key[cand.slot_key] = cand
        accepted_upserts.append(cand)

    merged_sorted = tuple(
        sorted(
            live_by_key.values(),
            key=lambda s: (s.quay_code, s.berth_no, s.start_ts_utc, s.slot_key),
        )
    )
    return DeltaBatchResult(
        batch_id=batch_id,
        accepted_upserts=tuple(accepted_upserts),
        accepted_withdrawals=tuple(accepted_withdrawals),
        duplicate_event_ids=tuple(duplicate_ids),
        quarantined=tuple(quarantined),
        merged_live_slots=merged_sorted,
    )
