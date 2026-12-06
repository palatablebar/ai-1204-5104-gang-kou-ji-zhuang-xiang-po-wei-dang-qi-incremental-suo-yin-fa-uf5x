"""纯标准库 ThreadingHTTPServer 诊断与业务 API 服务。"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from berth_slot_index.berth_search_exec.contracts import BerthSearchQuery
from berth_slot_index.berth_search_exec.service import BerthSearchExecService
from berth_slot_index.core.quay_wal_store import (
    QuayWalStore,
    TerminalIndexConfig,
    load_terminal_config,
)
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.port_replay_verifier.service import PortReplayVerifierService
from berth_slot_index.quay_epoch_catalog.contracts import (
    EpochConflictError,
    EpochNotFoundError,
)
from berth_slot_index.quay_epoch_catalog.service import QuayEpochCatalogService
from berth_slot_index.storm_withdraw_mgr.contracts import (
    StormRollbackRequest,
    VesselWithdrawalRequest,
)
from berth_slot_index.storm_withdraw_mgr.service import StormWithdrawMgrService
from berth_slot_index.tombstone_compactor.service import TombstoneCompactorService
from berth_slot_index.vessel_delta_ingest.service import VesselDeltaIngestService

ROUTE_TABLE: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "summary": "服务健康状态、SQLite WAL 模式与当前活跃世代"},
    {"method": "GET", "path": "/routes", "summary": "列出全部可用 HTTP API 路由"},
    {"method": "GET", "path": "/api/epochs", "summary": "查询索引世代历史与当前活跃指针"},
    {"method": "GET", "path": "/api/vouchers", "summary": "查询已签发的封港回滚与撤船凭证"},
    {"method": "GET", "path": "/api/tombstones", "summary": "查询撤船墓碑与待合并回收评估计划"},
    {"method": "GET", "path": "/api/audits", "summary": "查询历史全量重放对账记录"},
    {"method": "POST", "path": "/api/publish", "summary": "接入船舶档期增量流、构建倒排段并 CAS 发布新世代"},
    {"method": "POST", "path": "/api/search", "summary": "执行单条或批量拼批可泊窗口多特征秩融合检索"},
    {"method": "POST", "path": "/api/rollback", "summary": "执行临时封港全世代原子回滚并签发撤单凭证"},
    {"method": "POST", "path": "/api/withdraw", "summary": "按船舶 IMO 或泊区定向撤船标墓碑"},
    {"method": "POST", "path": "/api/compact", "summary": "执行墓碑清零合并与旧段回收"},
    {"method": "POST", "path": "/api/verify", "summary": "执行发布/回滚全量重放对账与可选原子 JSON 证据导出"},
]


class BerthRuntimeContext:
    """持有单实例 SQLite WAL 存储与各领域服务门面。"""

    def __init__(self, db_path: str | Path, config_path: str | Path | None = None) -> None:
        self.config: TerminalIndexConfig = load_terminal_config(config_path)
        self.store = QuayWalStore(db_path)
        self.ingest = VesselDeltaIngestService(self.config)
        self.seg_svc = DraftInvertedSegService(self.config)
        self.catalog = QuayEpochCatalogService(self.store)
        self.search = BerthSearchExecService(catalog=self.catalog, config=self.config)
        self.withdraw = StormWithdrawMgrService(
            store=self.store,
            catalog=self.catalog,
            config=self.config,
        )
        self.compactor = TombstoneCompactorService(
            store=self.store,
            catalog=self.catalog,
            config=self.config,
        )
        self.verifier = PortReplayVerifierService(
            store=self.store,
            catalog=self.catalog,
            config=self.config,
        )


class BerthSlotHttpServer(ThreadingHTTPServer):
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        runtime: BerthRuntimeContext,
    ) -> None:
        self.runtime = runtime
        super().__init__(server_address, BerthSlotRequestHandler)


class BerthSlotRequestHandler(BaseHTTPRequestHandler):
    server: BerthSlotHttpServer  # type: ignore[assignment]

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        # 避免单元测试期间向 stderr 刷屏，保留可覆盖入口
        return

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = (json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        raw_len = int(self.headers.get("Content-Length", "0") or "0")
        if raw_len <= 0:
            return {}
        raw_bytes = self.rfile.read(raw_len)
        parsed = json.loads(raw_bytes.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("HTTP JSON request body must be an object")
        return parsed

    def do_GET(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/") or "/"
        rt = self.server.runtime
        try:
            if path == "/healthz":
                ptr = rt.catalog.get_active_pointer()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "terminal_id": rt.config.terminal_id,
                        "journal_mode": rt.store.journal_mode(),
                        "active_pointer": ptr.to_dict() if ptr else None,
                    },
                )
            elif path in {"/routes", "/"}:
                self._send_json(
                    HTTPStatus.OK,
                    {"terminal_id": rt.config.terminal_id, "routes": ROUTE_TABLE},
                )
            elif path == "/api/epochs":
                ptr = rt.catalog.get_active_pointer()
                epochs = [ep.to_dict() for ep in rt.catalog.list_epochs()]
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "active_pointer": ptr.to_dict() if ptr else None,
                        "epoch_count": len(epochs),
                        "epochs": epochs,
                    },
                )
            elif path == "/api/vouchers":
                vouchers = [v.to_dict() for v in rt.withdraw.list_vouchers()]
                self._send_json(
                    HTTPStatus.OK,
                    {"voucher_count": len(vouchers), "vouchers": vouchers},
                )
            elif path == "/api/tombstones":
                tombstones = [t.to_dict() for t in rt.compactor.list_tombstones()]
                try:
                    plan = rt.compactor.inspect_plan().to_dict()
                except EpochNotFoundError:
                    plan = None
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "tombstone_count": len(tombstones),
                        "tombstones": tombstones,
                        "compaction_plan": plan,
                    },
                )
            elif path == "/api/audits":
                audits = rt.verifier.list_replays()
                self._send_json(
                    HTTPStatus.OK,
                    {"audit_count": len(audits), "audits": audits},
                )
            else:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": f"unknown route: {path}"})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/") or "/"
        rt = self.server.runtime
        try:
            body = self._read_json_body()
            if path == "/api/publish":
                try:
                    existing = rt.catalog.load_active_snapshot().live_slots()
                except EpochNotFoundError:
                    existing = ()
                batch = rt.ingest.ingest_payload(body, existing_live_slots=existing)
                seg_report = rt.seg_svc.build_segment(batch.merged_live_slots)
                ptr = rt.catalog.get_active_pointer()
                next_seq = (ptr.lock_version + 1) if ptr else 1
                ver_tag = str(body.get("version_tag") or f"{batch.batch_id}-v{next_seq}")
                exp_lock = body.get("expected_lock_version")
                meta, new_ptr = rt.catalog.publish_epoch(
                    version_tag=ver_tag,
                    slots=batch.merged_live_slots,
                    segment=seg_report.snapshot,
                    expected_lock_version=(int(exp_lock) if exp_lock is not None else None),
                    note=str(body.get("note") or f"api publish {batch.batch_id}"),
                )
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "epoch": meta.to_dict(),
                        "pointer": new_ptr.to_dict(),
                        "ingest": batch.to_dict(),
                        "segment": seg_report.to_dict(),
                    },
                )
            elif path == "/api/search":
                if isinstance(body.get("queries"), list):
                    queries = [BerthSearchQuery.from_dict(item) for item in body["queries"]]
                    resp = rt.search.search_batch(queries)
                    self._send_json(HTTPStatus.OK, resp.to_dict())
                else:
                    query = BerthSearchQuery.from_dict(body)
                    resp = rt.search.search_single(query)
                    self._send_json(HTTPStatus.OK, resp.to_dict())
            elif path == "/api/rollback":
                req = StormRollbackRequest.from_dict(body)
                out = rt.withdraw.rollback_for_storm(req)
                self._send_json(HTTPStatus.OK, out.to_dict())
            elif path == "/api/withdraw":
                req = VesselWithdrawalRequest.from_dict(body)
                out = rt.withdraw.withdraw_vessels(req)
                self._send_json(HTTPStatus.OK, out.to_dict())
            elif path == "/api/compact":
                retain = body.get("retain_recent_epochs")
                pinned = body.get("pinned_epoch_ids") or ()
                ver_tag = body.get("version_tag")
                exp_lock = body.get("expected_lock_version")
                report = rt.compactor.compact_active_epoch(
                    retain_recent_epochs=(int(retain) if retain is not None else None),
                    pinned_epoch_ids=tuple(int(e) for e in pinned),
                    version_tag=(str(ver_tag) if ver_tag else None),
                    expected_lock_version=(int(exp_lock) if exp_lock is not None else None),
                )
                self._send_json(HTTPStatus.OK, report.to_dict())
            elif path == "/api/verify":
                out_path = body.get("evidence_output_path")
                report = rt.verifier.verify_active_epoch(
                    evidence_output_path=(str(out_path) if out_path else None)
                )
                self._send_json(HTTPStatus.OK, report.to_dict())
            else:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": f"unknown route: {path}"})
        except EpochConflictError as exc:
            self._send_json(HTTPStatus.CONFLICT, {"error": str(exc), "code": "EPOCH_CAS_CONFLICT"})
        except EpochNotFoundError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc), "code": "EPOCH_NOT_FOUND"})
        except (ValueError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc), "code": "BAD_REQUEST"})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})


def create_http_server(
    host: str = "127.0.0.1",
    port: int = 8000,
    db_path: str | Path | None = None,
    config_path: str | Path | None = None,
) -> BerthSlotHttpServer:
    resolved_db = (
        Path(db_path)
        if db_path is not None
        else Path(os.environ.get("BERTH_INDEX_DB_PATH") or (Path(tempfile.gettempdir()) / "berth_slot_index_srv.db"))
    )
    resolved_cfg = (
        Path(config_path)
        if config_path is not None
        else Path(os.environ.get("BERTH_INDEX_CONFIG_PATH") or (Path(__file__).resolve().parents[2] / "configs" / "terminal_index_cfg.json"))
    )
    runtime = BerthRuntimeContext(db_path=resolved_db, config_path=resolved_cfg)
    return BerthSlotHttpServer((host, port), runtime=runtime)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="港口集装箱泊位档期索引 HTTP API 服务")
    parser.add_argument("--host", default=os.environ.get("BERTH_INDEX_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("BERTH_INDEX_PORT", "8000")))
    parser.add_argument("--db", default=None)
    parser.add_argument("--config", default=None)
    args = parser.parse_args(argv)

    httpd = create_http_server(
        host=args.host,
        port=args.port,
        db_path=args.db,
        config_path=args.config,
    )
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
