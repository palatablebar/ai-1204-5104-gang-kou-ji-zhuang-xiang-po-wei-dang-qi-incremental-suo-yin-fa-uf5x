"""SQLite WAL 泊位索引持久化、配置加载与原子 JSON 证据写入。"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

DEFAULT_TERMINAL_CONFIG: dict[str, Any] = {
    "terminal_id": "CNSHA-YANGSHAN-P4",
    "terminal_name": "洋山四期自动化集装箱码头",
    "draft_limits_m": {
        "min_m": 6.0,
        "max_m": 22.0,
        "bucket_step_m": 0.5,
        "under_keel_safety_m": 0.8,
    },
    "crane_limits": {
        "min_cranes": 1,
        "max_cranes": 16,
        "bucket_thresholds": [2, 4, 6, 8, 10],
    },
    "reefer_limits": {
        "min_plugs": 0,
        "max_plugs": 2400,
        "bucket_thresholds": [50, 150, 300, 600, 1000],
    },
    "window_policy": {
        "min_duration_minutes": 30,
        "max_duration_hours": 168,
        "allow_exact_adjacency": True,
    },
    "bm25": {"k1": 1.35, "b": 0.72},
    "fusion_weights": {
        "bm25_text": 0.34,
        "draft_margin": 0.28,
        "crane_fit": 0.18,
        "reefer_headroom": 0.10,
        "window_overlap": 0.10,
    },
    "softmax_temperature": 1.0,
    "compaction": {
        "retain_recent_epochs": 4,
        "tombstone_ratio_trigger": 0.20,
    },
    "voucher_signing_salt": "CNSHA-BERTH-EPOCH-V1",
}


@dataclass(frozen=True)
class TerminalIndexConfig:
    terminal_id: str
    terminal_name: str
    draft_min_m: float
    draft_max_m: float
    draft_bucket_step_m: float
    under_keel_safety_m: float
    min_cranes: int
    max_cranes: int
    crane_bucket_thresholds: tuple[int, ...]
    min_reefer_plugs: int
    max_reefer_plugs: int
    reefer_bucket_thresholds: tuple[int, ...]
    min_duration_minutes: int
    max_duration_hours: int
    allow_exact_adjacency: bool
    bm25_k1: float
    bm25_b: float
    weight_bm25: float
    weight_draft: float
    weight_crane: float
    weight_reefer: float
    weight_window: float
    softmax_temperature: float
    retain_recent_epochs: int
    tombstone_ratio_trigger: float
    voucher_signing_salt: str

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "TerminalIndexConfig":
        merged = dict(DEFAULT_TERMINAL_CONFIG)
        merged.update(raw or {})
        draft = {**DEFAULT_TERMINAL_CONFIG["draft_limits_m"], **(merged.get("draft_limits_m") or {})}
        crane = {**DEFAULT_TERMINAL_CONFIG["crane_limits"], **(merged.get("crane_limits") or {})}
        reefer = {**DEFAULT_TERMINAL_CONFIG["reefer_limits"], **(merged.get("reefer_limits") or {})}
        win = {**DEFAULT_TERMINAL_CONFIG["window_policy"], **(merged.get("window_policy") or {})}
        bm25 = {**DEFAULT_TERMINAL_CONFIG["bm25"], **(merged.get("bm25") or {})}
        weights = {**DEFAULT_TERMINAL_CONFIG["fusion_weights"], **(merged.get("fusion_weights") or {})}
        comp = {**DEFAULT_TERMINAL_CONFIG["compaction"], **(merged.get("compaction") or {})}
        return cls(
            terminal_id=str(merged["terminal_id"]),
            terminal_name=str(merged["terminal_name"]),
            draft_min_m=float(draft["min_m"]),
            draft_max_m=float(draft["max_m"]),
            draft_bucket_step_m=float(draft["bucket_step_m"]),
            under_keel_safety_m=float(draft["under_keel_safety_m"]),
            min_cranes=int(crane["min_cranes"]),
            max_cranes=int(crane["max_cranes"]),
            crane_bucket_thresholds=tuple(int(v) for v in crane["bucket_thresholds"]),
            min_reefer_plugs=int(reefer["min_plugs"]),
            max_reefer_plugs=int(reefer["max_plugs"]),
            reefer_bucket_thresholds=tuple(int(v) for v in reefer["bucket_thresholds"]),
            min_duration_minutes=int(win["min_duration_minutes"]),
            max_duration_hours=int(win["max_duration_hours"]),
            allow_exact_adjacency=bool(win["allow_exact_adjacency"]),
            bm25_k1=float(bm25["k1"]),
            bm25_b=float(bm25["b"]),
            weight_bm25=float(weights["bm25_text"]),
            weight_draft=float(weights["draft_margin"]),
            weight_crane=float(weights["crane_fit"]),
            weight_reefer=float(weights["reefer_headroom"]),
            weight_window=float(weights["window_overlap"]),
            softmax_temperature=max(1e-6, float(merged.get("softmax_temperature", 1.0))),
            retain_recent_epochs=max(1, int(comp["retain_recent_epochs"])),
            tombstone_ratio_trigger=float(comp["tombstone_ratio_trigger"]),
            voucher_signing_salt=str(merged.get("voucher_signing_salt", "CNSHA-BERTH-EPOCH-V1")),
        )


def load_terminal_config(path: str | Path | None = None) -> TerminalIndexConfig:
    if path is None:
        return TerminalIndexConfig.from_dict(DEFAULT_TERMINAL_CONFIG)
    cfg_path = Path(path)
    if not cfg_path.is_file():
        return TerminalIndexConfig.from_dict(DEFAULT_TERMINAL_CONFIG)
    raw = json.loads(cfg_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"terminal config must be a JSON object: {cfg_path}")
    return TerminalIndexConfig.from_dict(raw)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_utc_timestamp(raw: Any) -> datetime:
    if not isinstance(raw, str):
        raise ValueError("timestamp must be an ISO-8601 string")
    text = raw.strip()
    if not text:
        raise ValueError("timestamp cannot be empty")
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"invalid ISO-8601 timestamp: {raw!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def format_utc_timestamp(dt: datetime) -> str:
    utc_dt = dt.astimezone(timezone.utc)
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def canonical_json_bytes(payload: Any) -> bytes:
    return json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def sha256_canonical(payload: Any) -> str:
    return hashlib.sha256(canonical_json_bytes(payload)).hexdigest()


def write_json_atomic(target_path: str | Path, payload: Any) -> Path:
    dest = Path(target_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{dest.name}.",
        suffix=".tmp",
        dir=str(dest.parent),
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, dest)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return dest


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS index_epochs (
    epoch_id INTEGER PRIMARY KEY AUTOINCREMENT,
    version_tag TEXT UNIQUE NOT NULL,
    parent_epoch_id INTEGER,
    status TEXT NOT NULL,
    slot_count INTEGER NOT NULL,
    tombstone_count INTEGER NOT NULL DEFAULT 0,
    segment_digest TEXT NOT NULL,
    created_utc TEXT NOT NULL,
    note TEXT NOT NULL,
    FOREIGN KEY (parent_epoch_id) REFERENCES index_epochs(epoch_id)
);

CREATE TABLE IF NOT EXISTS active_pointer (
    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    active_epoch_id INTEGER NOT NULL,
    lock_version INTEGER NOT NULL,
    updated_utc TEXT NOT NULL,
    FOREIGN KEY (active_epoch_id) REFERENCES index_epochs(epoch_id)
);

CREATE TABLE IF NOT EXISTS berth_slot_records (
    epoch_id INTEGER NOT NULL,
    slot_key TEXT NOT NULL,
    quay_code TEXT NOT NULL,
    berth_no TEXT NOT NULL,
    vessel_imo TEXT NOT NULL,
    voyage_code TEXT NOT NULL,
    start_ts_utc TEXT NOT NULL,
    end_ts_utc TEXT NOT NULL,
    draft_depth_m REAL NOT NULL,
    crane_count INTEGER NOT NULL,
    reefer_plugs INTEGER NOT NULL,
    cargo_tags_json TEXT NOT NULL,
    is_tombstone INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (epoch_id, slot_key),
    FOREIGN KEY (epoch_id) REFERENCES index_epochs(epoch_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_berth_slots_epoch_live
    ON berth_slot_records(epoch_id, is_tombstone, quay_code, berth_no);

CREATE TABLE IF NOT EXISTS inverted_segment_blobs (
    epoch_id INTEGER PRIMARY KEY,
    segment_digest TEXT NOT NULL,
    posting_json TEXT NOT NULL,
    stats_json TEXT NOT NULL,
    built_utc TEXT NOT NULL,
    FOREIGN KEY (epoch_id) REFERENCES index_epochs(epoch_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS withdrawal_vouchers (
    voucher_id TEXT PRIMARY KEY,
    storm_notice_id TEXT NOT NULL,
    action_kind TEXT NOT NULL,
    rolled_back_from_epoch INTEGER NOT NULL,
    restored_epoch_id INTEGER NOT NULL,
    affected_vessels_json TEXT NOT NULL,
    affected_slots_json TEXT NOT NULL,
    reason TEXT NOT NULL,
    issued_utc TEXT NOT NULL,
    signature_sha256 TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tombstone_registry (
    tombstone_id TEXT PRIMARY KEY,
    epoch_id INTEGER NOT NULL,
    slot_key TEXT NOT NULL,
    vessel_imo TEXT NOT NULL,
    reason TEXT NOT NULL,
    compacted INTEGER NOT NULL DEFAULT 0,
    marked_utc TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tombstone_compacted
    ON tombstone_registry(compacted, epoch_id);

CREATE TABLE IF NOT EXISTS compaction_runs (
    run_id TEXT PRIMARY KEY,
    source_epoch_id INTEGER NOT NULL,
    target_epoch_id INTEGER NOT NULL,
    purged_tombstones INTEGER NOT NULL,
    reclaimed_epochs_json TEXT NOT NULL,
    surviving_slots INTEGER NOT NULL,
    executed_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_replays (
    replay_id TEXT PRIMARY KEY,
    checked_epoch_id INTEGER NOT NULL,
    passed INTEGER NOT NULL,
    conservation_delta INTEGER NOT NULL,
    ghost_berth_count INTEGER NOT NULL,
    digest_match INTEGER NOT NULL,
    report_json TEXT NOT NULL,
    verified_utc TEXT NOT NULL
);
"""


class QuayWalStore:
    """SQLite WAL 事务存储引擎，管理泊位档期世代、倒排段、撤船凭证与重放审计。"""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        if str(self.db_path) != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.initialize()

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            str(self.db_path),
            timeout=10.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def initialize(self) -> None:
        with self.connect() as conn:
            conn.executescript(SCHEMA_SQL)

    def journal_mode(self) -> str:
        with self.connect() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else "unknown"

    @contextmanager
    def read_connection(self) -> Iterator[sqlite3.Connection]:
        conn = self.connect()
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def write_transaction(self) -> Iterator[sqlite3.Connection]:
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            yield conn
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()
