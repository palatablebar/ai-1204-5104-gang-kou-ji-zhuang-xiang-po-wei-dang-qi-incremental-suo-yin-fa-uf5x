"""端到端集成测试：CLI、ThreadingHTTPServer（端口 0）、跨模块 WAL 状态传播与反天真反例验证。"""

from __future__ import annotations

import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path

from berth_slot_index.berth_search_exec.contracts import BerthSearchQuery
from berth_slot_index.berth_search_exec.service import BerthSearchExecService
from berth_slot_index.cli import main as cli_main
from berth_slot_index.core.quay_wal_store import QuayWalStore, load_terminal_config
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.port_replay_verifier.service import PortReplayVerifierService
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from berth_slot_index.server import create_http_server
from berth_slot_index.storm_withdraw_mgr.contracts import (
    StormRollbackRequest,
    VesselWithdrawalRequest,
)
from berth_slot_index.storm_withdraw_mgr.service import StormWithdrawMgrService
from berth_slot_index.tombstone_compactor.service import TombstoneCompactorService
from berth_slot_index.vessel_delta_ingest.service import VesselDeltaIngestService


def _http_json(
    base_url: str,
    path: str,
    method: str = "GET",
    payload: dict[str, object] | None = None,
) -> tuple[int, dict[str, object]]:
    data = None
    headers: dict[str, str] = {}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(f"{base_url}{path}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class TestEndToEndWorkflow(unittest.TestCase):
    def setUp(self) -> None:
        self.repo_root = Path(__file__).resolve().parents[1]
        self.cfg_path = self.repo_root / "configs" / "terminal_index_cfg.json"
        self.normal_sample = self.repo_root / "sample_data" / "berth_schedule_normal.json"
        self.storm_sample = self.repo_root / "sample_data" / "berth_schedule_delta_storm.json"
        self.degraded_sample = self.repo_root / "sample_data" / "berth_schedule_degraded.json"

    def test_cli_demo_returns_valid_json_and_passes_audit(self) -> None:
        """CLI demo 完整串通发布 -> 增发 -> 封港回滚 -> 定向撤船 -> 合并 -> 审计。"""
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["demo"])
        self.assertEqual(code, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["wal_journal_mode"], "wal")
        self.assertTrue(payload["replay_audit"]["passed"])
        self.assertEqual(payload["replay_audit"]["conservation"]["ghost_berth_count"], 0)
        self.assertTrue(payload["evidence_files_written"]["voucher_exists"])
        self.assertTrue(payload["evidence_files_written"]["audit_exists"])

    def test_cli_degraded_isolates_dirty_records_and_protects_empty_query(self) -> None:
        """CLI degraded 隔离脏事件与重叠窗，并验证超深空命中保护不崩溃。"""
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["degraded"])
        self.assertEqual(code, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["publish"]["ingest"]["accepted_upsert_count"], 2)
        self.assertEqual(payload["publish"]["ingest"]["duplicate_count"], 1)
        self.assertEqual(payload["publish"]["ingest"]["quarantined_count"], 4)
        batch_resps = payload["batch_search"]["responses"]
        self.assertEqual(batch_resps[0]["hit_count"], 2)
        self.assertEqual(batch_resps[1]["hit_count"], 0)
        self.assertIsNotNone(batch_resps[1]["empty_reason"])
        self.assertTrue(payload["replay_audit"]["passed"])

    def test_http_server_full_lifecycle_on_ephemeral_port(self) -> None:
        """纯标准库 ThreadingHTTPServer 绑定端口 0 验证 /healthz、/routes 及全套发布/检索/回滚/合并/审计 API。"""
        with tempfile.TemporaryDirectory() as tmp_dir:
            db_path = Path(tmp_dir) / "http_wal.db"
            httpd = create_http_server(
                host="127.0.0.1",
                port=0,
                db_path=db_path,
                config_path=self.cfg_path,
            )
            port = httpd.server_address[1]
            base_url = f"http://127.0.0.1:{port}"
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            try:
                st, health = _http_json(base_url, "/healthz")
                self.assertEqual(st, 200)
                self.assertEqual(health["journal_mode"], "wal")

                st, routes = _http_json(base_url, "/routes")
                self.assertEqual(st, 200)
                self.assertGreaterEqual(len(routes["routes"]), 10)  # type: ignore[arg-type]

                normal_body = json.loads(self.normal_sample.read_text(encoding="utf-8"))
                normal_body["version_tag"] = "http-ep1"
                st, pub1 = _http_json(base_url, "/api/publish", method="POST", payload=normal_body)
                self.assertEqual(st, 200)
                self.assertEqual(pub1["epoch"]["slot_count"], 6)  # type: ignore[index]

                storm_body = json.loads(self.storm_sample.read_text(encoding="utf-8"))
                storm_body["version_tag"] = "http-ep2"
                st, pub2 = _http_json(base_url, "/api/publish", method="POST", payload=storm_body)
                self.assertEqual(st, 200)
                self.assertEqual(pub2["epoch"]["slot_count"], 8)  # type: ignore[index]

                # 模拟并发过期 CAS 锁返回 409 Conflict
                stale_body = dict(storm_body)
                stale_body["version_tag"] = "http-stale"
                stale_body["expected_lock_version"] = 1
                st_conflict, _ = _http_json(base_url, "/api/publish", method="POST", payload=stale_body)
                self.assertEqual(st_conflict, 409)

                # 批量检索
                st, search_res = _http_json(
                    base_url,
                    "/api/search",
                    method="POST",
                    payload={
                        "queries": [
                            {"query_id": "HTTP-Q1", "required_draft_m": 15.0, "min_cranes": 6, "cargo_keywords": ["ulcv", "reefer"]},
                            {"query_id": "HTTP-Q2", "required_draft_m": 21.8, "min_cranes": 8},
                        ]
                    },
                )
                self.assertEqual(st, 200)
                self.assertEqual(search_res["query_count"], 2)

                # 封港回滚回 ep1
                st, rb = _http_json(
                    base_url,
                    "/api/rollback",
                    method="POST",
                    payload={"storm_notice_id": "HTTP-STORM-01", "target_epoch_id": 1},
                )
                self.assertEqual(st, 200)
                self.assertEqual(rb["new_active_epoch_id"], 1)

                # 定向撤船 + 合并 + 重放审计
                st, wd = _http_json(
                    base_url,
                    "/api/withdraw",
                    method="POST",
                    payload={"storm_notice_id": "HTTP-GUST-Q2", "quay_codes": ["Q2"]},
                )
                self.assertEqual(st, 200)
                self.assertEqual(wd["tombstones_recorded"], 2)

                st, cmp_res = _http_json(base_url, "/api/compact", method="POST", payload={"retain_recent_epochs": 2})
                self.assertEqual(st, 200)
                self.assertEqual(cmp_res["ghost_berths_remaining"], 0)

                ev_path = Path(tmp_dir) / "http_audit.json"
                st, ver_res = _http_json(
                    base_url,
                    "/api/verify",
                    method="POST",
                    payload={"evidence_output_path": str(ev_path)},
                )
                self.assertEqual(st, 200)
                self.assertTrue(ver_res["passed"])
                self.assertTrue(ev_path.is_file())

                st, vouchers = _http_json(base_url, "/api/vouchers")
                self.assertEqual(st, 200)
                self.assertEqual(vouchers["voucher_count"], 2)
            finally:
                httpd.shutdown()
                httpd.server_close()
                thread.join(timeout=3)

    def test_cross_module_wal_propagation_and_anti_naive_ghost_check(self) -> None:
        """跨全部 7 模块的 SQLite WAL 世代传播与反天真校验：回滚后增发泊位零幽灵残留且可泊窗口守恒。"""
        with tempfile.TemporaryDirectory() as tmp_dir:
            store = QuayWalStore(Path(tmp_dir) / "prop_wal.db")
            cfg = load_terminal_config(self.cfg_path)
            ingest = VesselDeltaIngestService(cfg)
            seg_svc = DraftInvertedSegService(cfg)
            catalog = QuayEpochCatalogService(store)
            search = BerthSearchExecService(catalog, cfg)
            withdraw = StormWithdrawMgrService(store, catalog, cfg)
            compactor = TombstoneCompactorService(store, catalog, cfg)
            verifier = PortReplayVerifierService(store, catalog, cfg)

            b1 = ingest.ingest_json_file(self.normal_sample)
            m1, _ = catalog.publish_epoch("p1", b1.merged_live_slots, seg_svc.build_segment(b1.merged_live_slots).snapshot)

            b2 = ingest.ingest_json_file(self.storm_sample, existing_live_slots=b1.merged_live_slots)
            catalog.publish_epoch("p2", b2.merged_live_slots, seg_svc.build_segment(b2.merged_live_slots).snapshot)

            # 反天真检查：封港回滚后，p2 增发的两艘船 IMO9888907 / IMO9888908 绝不能出现在检索视图中
            withdraw.rollback_for_storm(StormRollbackRequest(storm_notice_id="STORM-PROP", target_epoch_id=m1.epoch_id))
            broad = search.search_single(
                BerthSearchQuery(query_id="BROAD", required_draft_m=6.0, min_cranes=1, require_ukc_margin=False, top_k=20)
            )
            returned_imos = {h.vessel_imo for h in broad.hits}
            self.assertNotIn("IMO9888907", returned_imos)
            self.assertNotIn("IMO9888908", returned_imos)
            self.assertEqual(len(broad.hits), 6)

            # 定向撤船 + 合并 + 重放守恒
            withdraw.withdraw_vessels(VesselWithdrawalRequest(storm_notice_id="WD-1", vessel_imos=("IMO9760105",)))
            cmp_rep = compactor.compact_active_epoch()
            self.assertEqual(cmp_rep.surviving_live_slots, 5)
            audit = verifier.verify_active_epoch()
            self.assertTrue(audit.passed)
            self.assertEqual(audit.conservation.search_reachable_live, 5)

    def test_anti_naive_batch_invariance_under_adversarial_queries(self) -> None:
        """反天真反例（TRAP-43）：若采用跨查询 min-max 批内归一化则会破坏拼批不变性，本系统严格逐条不变。"""
        with tempfile.TemporaryDirectory() as tmp_dir:
            store = QuayWalStore(Path(tmp_dir) / "inv_wal.db")
            cfg = load_terminal_config(self.cfg_path)
            ingest = VesselDeltaIngestService(cfg)
            seg_svc = DraftInvertedSegService(cfg)
            catalog = QuayEpochCatalogService(store)
            search = BerthSearchExecService(catalog, cfg)

            b1 = ingest.ingest_json_file(self.normal_sample)
            catalog.publish_epoch("inv-1", b1.merged_live_slots, seg_svc.build_segment(b1.merged_live_slots).snapshot)

            q_main = BerthSearchQuery(
                query_id="MAIN",
                required_draft_m=14.5,
                min_cranes=5,
                cargo_keywords=("ulcv", "reefer"),
                top_k=5,
            )
            q_extreme = BerthSearchQuery(
                query_id="ADVERSARIAL-SCALE",
                required_draft_m=10.0,
                min_cranes=2,
                score_scale=1e5,
                top_k=5,
            )
            solo = search.search_single(q_main)
            batched = search.search_batch([q_extreme, q_main])
            self.assertEqual(solo.to_dict(), batched.responses[1].to_dict())

    def test_cli_publish_search_rollback_verify_subcommands(self) -> None:
        """验证 CLI publish / search / rollback / verify 子命令共享同一 SQLite WAL 状态文件。"""
        with tempfile.TemporaryDirectory() as tmp_dir:
            db = str(Path(tmp_dir) / "cli_shared.db")
            voucher_out = str(Path(tmp_dir) / "cli_voucher.json")
            audit_out = str(Path(tmp_dir) / "cli_audit.json")

            for argv in (
                ["--db", db, "publish", "--input", str(self.normal_sample), "--version-tag", "cli-e1"],
                ["--db", db, "publish", "--input", str(self.storm_sample), "--version-tag", "cli-e2"],
                ["--db", db, "search", "--draft", "14.0", "--cranes", "5", "--keywords", "reefer ulcv"],
                ["--db", db, "rollback", "--storm-notice", "CLI-STORM", "--target-epoch", "1", "--voucher-out", voucher_out],
                ["--db", db, "verify", "--evidence-out", audit_out],
            ):
                buf = io.StringIO()
                with redirect_stdout(buf):
                    rc = cli_main(argv)
                self.assertEqual(rc, 0)
                parsed = json.loads(buf.getvalue())
                self.assertIsInstance(parsed, dict)

            self.assertTrue(Path(voucher_out).is_file())
            self.assertTrue(Path(audit_out).is_file())


if __name__ == "__main__":
    unittest.main()
