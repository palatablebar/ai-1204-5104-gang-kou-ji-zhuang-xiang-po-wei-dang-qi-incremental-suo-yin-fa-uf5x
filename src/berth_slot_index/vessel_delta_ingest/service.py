"""M1 服务门面：船舶靠泊增量批次解析、校验与文件加载入口。"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterable

from berth_slot_index.core.quay_wal_store import TerminalIndexConfig, load_terminal_config
from .contracts import BerthSlotSpec, DeltaBatchResult
from .delta_validator import half_open_windows_overlap, parse_and_validate_event, reconcile_delta_batch


class VesselDeltaIngestService:
    """对外提供船舶档期增量流解析、去重隔离与同泊位时间窗校验。"""

    def __init__(self, config: TerminalIndexConfig | None = None) -> None:
        self.config = config or load_terminal_config()

    def validate_single(self, raw_event: dict[str, Any]) -> dict[str, Any]:
        parsed, quarantined = parse_and_validate_event(raw_event, self.config)
        if quarantined is not None:
            return {"valid": False, "quarantined": quarantined.to_dict()}
        assert parsed is not None
        return {"valid": True, "event": parsed.to_dict()}

    def ingest_batch(
        self,
        batch_id: str,
        raw_events: Iterable[Any],
        existing_live_slots: Iterable[BerthSlotSpec] = (),
    ) -> DeltaBatchResult:
        return reconcile_delta_batch(
            batch_id=batch_id,
            raw_events=raw_events,
            existing_live_slots=existing_live_slots,
            config=self.config,
        )

    def ingest_payload(
        self,
        payload: dict[str, Any],
        existing_live_slots: Iterable[BerthSlotSpec] = (),
    ) -> DeltaBatchResult:
        if not isinstance(payload, dict):
            raise ValueError("delta payload must be a JSON object")
        batch_id = str(payload.get("batch_id") or "DELTA-ADHOC").strip()
        raw_events = payload.get("events")
        if not isinstance(raw_events, list):
            raise ValueError("delta payload must contain an 'events' list")
        return self.ingest_batch(
            batch_id=batch_id,
            raw_events=raw_events,
            existing_live_slots=existing_live_slots,
        )

    def ingest_json_file(
        self,
        file_path: str | Path,
        existing_live_slots: Iterable[BerthSlotSpec] = (),
    ) -> DeltaBatchResult:
        raw = json.loads(Path(file_path).read_text(encoding="utf-8"))
        return self.ingest_payload(raw, existing_live_slots=existing_live_slots)

    def check_overlap(self, slot_a: BerthSlotSpec, slot_b: BerthSlotSpec) -> bool:
        from berth_slot_index.core.quay_wal_store import parse_utc_timestamp

        if slot_a.berth_uid() != slot_b.berth_uid():
            return False
        return half_open_windows_overlap(
            parse_utc_timestamp(slot_a.start_ts_utc),
            parse_utc_timestamp(slot_a.end_ts_utc),
            parse_utc_timestamp(slot_b.start_ts_utc),
            parse_utc_timestamp(slot_b.end_ts_utc),
            allow_exact_adjacency=self.config.allow_exact_adjacency,
        )
