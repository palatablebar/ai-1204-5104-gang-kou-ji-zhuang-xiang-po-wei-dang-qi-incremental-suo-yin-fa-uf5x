"""命令行入口：支持 demo、degraded、publish、rollback、withdraw、search、compact 与 verify。"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

from berth_slot_index.berth_search_exec.contracts import BerthSearchQuery
from berth_slot_index.berth_search_exec.service import BerthSearchExecService
from berth_slot_index.core.quay_wal_store import (
    QuayWalStore,
    TerminalIndexConfig,
    load_terminal_config,
)
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.port_replay_verifier.service import PortReplayVerifierService
from berth_slot_index.quay_epoch_catalog.contracts import EpochNotFoundError
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from berth_slot_index.storm_withdraw_mgr.contracts import (
    StormRollbackRequest,
    VesselWithdrawalRequest,
)
from berth_slot_index.storm_withdraw_mgr.service import StormWithdrawMgrService
from berth_slot_index.tombstone_compactor.service import TombstoneCompactorService
from berth_slot_index.vessel_delta_ingest.service import VesselDeltaIngestService


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _default_config_path() -> Path:
    env_cfg = os.environ.get("BERTH_INDEX_CONFIG_PATH")
    if env_cfg:
        return Path(env_cfg)
    return _project_root() / "configs" / "terminal_index_cfg.json"


def _default_db_path() -> Path:
    env_db = os.environ.get("BERTH_INDEX_DB_PATH")
    if env_db:
        return Path(env_db)
    return Path(tempfile.gettempdir()) / "berth_slot_index_cli.db"


def _publish_file_into_catalog(
    store: QuayWalStore,
    config: TerminalIndexConfig,
    input_path: Path,
    version_tag: str | None = None,
    expected_lock_version: int | None = None,
    note: str = "",
) -> dict[str, Any]:
    ingest = VesselDeltaIngestService(config)
    seg_svc = DraftInvertedSegService(config)
    catalog = QuayEpochCatalogService(store)

    try:
        active_snap = catalog.load_active_snapshot()
        existing_live = active_snap.live_slots()
    except EpochNotFoundError:
        existing_live = ()

    batch = ingest.ingest_json_file(input_path, existing_live_slots=existing_live)
    seg_report = seg_svc.build_segment(batch.merged_live_slots)
    ptr = catalog.get_active_pointer()
    next_ver = (ptr.lock_version + 1) if ptr else 1
    tag = version_tag or f"{batch.batch_id}-v{next_ver}"
    meta, new_ptr = catalog.publish_epoch(
        version_tag=tag,
        slots=batch.merged_live_slots,
        segment=seg_report.snapshot,
        expected_lock_version=expected_lock_version,
        note=note or f"published from {input_path.name}",
    )
    return {
        "epoch": meta.to_dict(),
        "pointer": new_ptr.to_dict(),
        "ingest": {
            "batch_id": batch.batch_id,
            "accepted_upsert_count": len(batch.accepted_upserts),
            "accepted_withdrawal_count": len(batch.accepted_withdrawals),
            "duplicate_count": len(batch.duplicate_event_ids),
            "quarantined_count": len(batch.quarantined),
            "quarantined": [q.to_dict() for q in batch.quarantined],
        },
        "segment": seg_report.to_dict(),
    }


def run_demo_scenario(config_path: Path | None = None) -> dict[str, Any]:
    """端到端演示：正常批次发布 -> 台风前增发 -> 封港原子回滚 -> 定向撤船 -> 墓碑合并 -> 重放审计。"""
    root = _project_root()
    cfg = load_terminal_config(config_path or _default_config_path())
    normal_file = root / "sample_data" / "berth_schedule_normal.json"
    storm_file = root / "sample_data" / "berth_schedule_delta_storm.json"

    with tempfile.TemporaryDirectory(prefix="berth_demo_") as tmp_dir:
        tmp_path = Path(tmp_dir)
        store = QuayWalStore(tmp_path / "demo_wal.db")
        catalog = QuayEpochCatalogService(store)
        search_svc = BerthSearchExecService(catalog=catalog, config=cfg)
        withdraw_svc = StormWithdrawMgrService(store=store, catalog=catalog, config=cfg)
        compactor_svc = TombstoneCompactorService(store=store, catalog=catalog, config=cfg)
        verifier_svc = PortReplayVerifierService(store=store, catalog=catalog, config=cfg)

        pub1 = _publish_file_into_catalog(store, cfg, normal_file, version_tag="demo-epoch-1")
        pub2 = _publish_file_into_catalog(store, cfg, storm_file, version_tag="demo-epoch-2")

        q_reefer = BerthSearchQuery(
            query_id="DEMO-Q-REEFER",
            required_draft_m=13.0,
            min_cranes=4,
            min_reefer_plugs=200,
            cargo_keywords=("reefer", "ulcv"),
            top_k=5,
        )
        search_before_rollback = search_svc.search_single(q_reefer)

        voucher_file = tmp_path / "storm_rollback_voucher.json"
        rollback_out = withdraw_svc.rollback_for_storm(
            StormRollbackRequest(
                storm_notice_id="TYPHOON-DEMO-RED",
                target_epoch_id=pub1["epoch"]["epoch_id"],
                reason="台风外围阵风超9级临时封港，原子回滚增发批次",
                voucher_output_path=str(voucher_file),
            )
        )
        search_after_rollback = search_svc.search_single(q_reefer)

        targeted_out = withdraw_svc.withdraw_vessels(
            VesselWithdrawalRequest(
                storm_notice_id="GUST-Q2-WARN",
                quay_codes=("Q2",),
                reason="二期岸线短时阵风撤船",
                version_tag="demo-epoch-3-withdraw-q2",
            )
        )
        compact_report = compactor_svc.compact_active_epoch(
            retain_recent_epochs=2,
            version_tag="demo-epoch-4-compacted",
        )

        audit_file = tmp_path / "replay_audit_evidence.json"
        audit_report = verifier_svc.verify_active_epoch(evidence_output_path=str(audit_file))

        return {
            "scenario": "demo",
            "wal_journal_mode": store.journal_mode(),
            "publish_epoch_1": pub1["epoch"],
            "publish_epoch_2": pub2["epoch"],
            "search_before_rollback_hits": [h.slot_key for h in search_before_rollback.hits],
            "storm_rollback": rollback_out.to_dict(),
            "search_after_rollback_hits": [h.slot_key for h in search_after_rollback.hits],
            "targeted_withdrawal": targeted_out.to_dict(),
            "compaction": compact_report.to_dict(),
            "replay_audit": audit_report.to_dict(),
            "evidence_files_written": {
                "voucher_exists": voucher_file.is_file(),
                "audit_exists": audit_file.is_file(),
            },
        }


def run_degraded_scenario(config_path: Path | None = None) -> dict[str, Any]:
    """降级与脏数据演示：去重、时间窗重叠/零长度/负水深/坏时间拦截、超深空命中保护与审计。"""
    root = _project_root()
    cfg = load_terminal_config(config_path or _default_config_path())
    dirty_file = root / "sample_data" / "berth_schedule_degraded.json"

    with tempfile.TemporaryDirectory(prefix="berth_degraded_") as tmp_dir:
        tmp_path = Path(tmp_dir)
        store = QuayWalStore(tmp_path / "degraded_wal.db")
        catalog = QuayEpochCatalogService(store)
        search_svc = BerthSearchExecService(catalog=catalog, config=cfg)
        verifier_svc = PortReplayVerifierService(store=store, catalog=catalog, config=cfg)

        pub = _publish_file_into_catalog(store, cfg, dirty_file, version_tag="degraded-epoch-1")
        q_ok = BerthSearchQuery(
            query_id="DEG-Q-OK",
            required_draft_m=14.0,
            min_cranes=5,
            cargo_keywords=("reefer",),
            top_k=5,
        )
        q_impossible = BerthSearchQuery(
            query_id="DEG-Q-EMPTY",
            required_draft_m=21.5,
            min_cranes=8,
            cargo_keywords=("ulcv",),
            top_k=5,
        )
        batch_resp = search_svc.search_batch([q_ok, q_impossible])
        audit_report = verifier_svc.verify_active_epoch()

        return {
            "scenario": "degraded",
            "wal_journal_mode": store.journal_mode(),
            "publish": pub,
            "batch_search": batch_resp.to_dict(),
            "replay_audit": audit_report.to_dict(),
        }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="berth-slot-index",
        description="港口集装箱泊位档期增量索引发布、检索与封港撤船回滚命令行工具",
    )
    parser.add_argument("--db", default=None, help="SQLite WAL 数据库路径")
    parser.add_argument("--config", default=None, help="码头索引 JSON 配置文件路径")

    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("demo", help="运行完整正常+封港回滚+撤船+合并+审计演示")
    sub.add_parser("degraded", help="运行脏数据隔离+空命中保护降级演示")

    p_pub = sub.add_parser("publish", help="导入增量 JSON 批次并发布新索引世代")
    p_pub.add_argument("--input", required=True, help="增量批次 JSON 文件路径")
    p_pub.add_argument("--version-tag", default=None, help="世代版本标签")
    p_pub.add_argument("--expected-lock", type=int, default=None, help="CAS 预期锁版本号")

    p_rb = sub.add_parser("rollback", help="执行临时封港全世代原子回滚并签发凭证")
    p_rb.add_argument("--storm-notice", required=True, help="封港预警编号")
    p_rb.add_argument("--target-epoch", type=int, default=None, help="目标安全世代 ID")
    p_rb.add_argument("--reason", default="气象封港应急回滚", help="回滚原因说明")
    p_rb.add_argument("--voucher-out", default=None, help="原子 JSON 撤单凭证输出路径")
    p_rb.add_argument("--at-risk-imo", action="append", default=[], help="涉险船舶 IMO（自动回滚跳过仍含该船期的世代，可多次传入）")
    p_rb.add_argument("--at-risk-quay", action="append", default=[], help="涉险泊区代码（自动回滚跳过仍含该泊区船期的世代，可多次传入）")

    p_wd = sub.add_parser("withdraw", help="按船舶 IMO 或泊区定向撤船标墓碑")
    p_wd.add_argument("--storm-notice", required=True, help="预警或撤单通知编号")
    p_wd.add_argument("--imo", action="append", default=[], help="待撤船舶 IMO（可多次传入）")
    p_wd.add_argument("--quay", action="append", default=[], help="待撤泊区代码（可多次传入）")
    p_wd.add_argument("--reason", default="临港风浪定向撤船", help="撤船原因")
    p_wd.add_argument("--voucher-out", default=None, help="原子 JSON 撤单凭证输出路径")

    p_srch = sub.add_parser("search", help="在当前活跃世代中检索可泊窗口")
    p_srch.add_argument("--draft", type=float, required=True, help="船舶吃水需求（米）")
    p_srch.add_argument("--cranes", type=int, default=1, help="最少岸桥数量")
    p_srch.add_argument("--reefer", type=int, default=0, help="最少冷箱插口数")
    p_srch.add_argument("--quay", default=None, help="限定泊区代码")
    p_srch.add_argument("--start", default=None, help="目标靠泊开始 UTC 时间")
    p_srch.add_argument("--end", default=None, help="目标靠泊结束 UTC 时间")
    p_srch.add_argument("--keywords", default="", help="空格分隔的货类/航线关键词")
    p_srch.add_argument("--top-k", type=int, default=5, help="返回前 K 个可泊窗口")

    p_cmp = sub.add_parser("compact", help="执行撤船墓碑清零合并与旧段回收")
    p_cmp.add_argument("--retain", type=int, default=None, help="保留最近世代数量")

    p_ver = sub.add_parser("verify", help="执行全量重放对账并导出原子 JSON 证据")
    p_ver.add_argument("--evidence-out", default=None, help="原子 JSON 证据输出路径")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    cfg_path = Path(args.config) if args.config else _default_config_path()

    if args.command == "demo":
        result = run_demo_scenario(config_path=cfg_path)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

    if args.command == "degraded":
        result = run_degraded_scenario(config_path=cfg_path)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

    db_path = Path(args.db) if args.db else _default_db_path()
    cfg = load_terminal_config(cfg_path)
    store = QuayWalStore(db_path)
    catalog = QuayEpochCatalogService(store)

    if args.command == "publish":
        result = _publish_file_into_catalog(
            store=store,
            config=cfg,
            input_path=Path(args.input),
            version_tag=args.version_tag,
            expected_lock_version=args.expected_lock,
        )
    elif args.command == "rollback":
        mgr = StormWithdrawMgrService(store=store, catalog=catalog, config=cfg)
        outcome = mgr.rollback_for_storm(
            StormRollbackRequest(
                storm_notice_id=args.storm_notice,
                target_epoch_id=args.target_epoch,
                reason=args.reason,
                voucher_output_path=args.voucher_out,
                affected_vessel_imos=tuple(args.at_risk_imo),
                affected_quay_codes=tuple(args.at_risk_quay),
            )
        )
        result = outcome.to_dict()
    elif args.command == "withdraw":
        mgr = StormWithdrawMgrService(store=store, catalog=catalog, config=cfg)
        outcome = mgr.withdraw_vessels(
            VesselWithdrawalRequest(
                storm_notice_id=args.storm_notice,
                vessel_imos=tuple(args.imo),
                quay_codes=tuple(args.quay),
                reason=args.reason,
                voucher_output_path=args.voucher_out,
            )
        )
        result = outcome.to_dict()
    elif args.command == "search":
        search_svc = BerthSearchExecService(catalog=catalog, config=cfg)
        kws = tuple(tok.strip().lower() for tok in args.keywords.split() if tok.strip())
        resp = search_svc.search_single(
            BerthSearchQuery(
                query_id="CLI-SEARCH",
                required_draft_m=args.draft,
                min_cranes=args.cranes,
                min_reefer_plugs=args.reefer,
                quay_filter=args.quay,
                window_start_utc=args.start,
                window_end_utc=args.end,
                cargo_keywords=kws,
                top_k=args.top_k,
            )
        )
        result = resp.to_dict()
    elif args.command == "compact":
        compactor = TombstoneCompactorService(store=store, catalog=catalog, config=cfg)
        report = compactor.compact_active_epoch(retain_recent_epochs=args.retain)
        result = report.to_dict()
    elif args.command == "verify":
        verifier = PortReplayVerifierService(store=store, catalog=catalog, config=cfg)
        report = verifier.verify_active_epoch(evidence_output_path=args.evidence_out)
        result = report.to_dict()
    else:
        parser.error(f"unknown command {args.command}")
        return 2

    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
