"""纯标准库骨科跟台备包诊断与配发 HTTP 接口（ThreadingHTTPServer）。"""

from __future__ import annotations

import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable
from urllib.parse import parse_qs, urlparse

from surgical_kit_recall.dispatch_workflow import SurgicalKitWorkflow

ENDPOINTS_SPEC: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "desc": "运行健康探针与当前注册证停售快照版本"},
    {"method": "GET", "path": "/routes", "desc": "列出全部配包检索与禁售联动 API 路由"},
    {"method": "GET", "path": "/v1/bans", "desc": "查看当前生效的注册证停售快照与重叠冲突"},
    {"method": "POST", "path": "/v1/bans", "desc": "发布新版注册证停售黑名单规则集"},
    {"method": "POST", "path": "/v1/dispatch", "desc": "单条或批量手术申请单接单、多路召回、停售拦截与配包留痕（幂等）"},
    {"method": "GET", "path": "/v1/ledger", "desc": "查询历史无菌配包台账与原子 JSON 凭证完整性审计"},
    {"method": "GET", "path": "/v1/tray-pool", "desc": "查询灭菌周转窗内复用托盘档期占用与可用名额"},
    {"method": "POST", "path": "/v1/cancellations", "desc": "术前撤单释盘：原凭证留存标释放态，名额回归排台"},
    {"method": "POST", "path": "/v1/emergency-rulings", "desc": "急诊开台前裁定收回择期占用或急诊改配并留可核验凭证"},
    {"method": "GET", "path": "/v1/emergency-rulings", "desc": "查询急诊裁定记录与凭证核验结果"},
)


class KitRecallHTTPServer(ThreadingHTTPServer):
    """绑定骨科配包编排工作流的多线程 HTTP 服务器。"""

    allow_reuse_address = True

    def __init__(self, bind_addr: tuple[str, int], workflow: SurgicalKitWorkflow) -> None:
        self.workflow = workflow
        super().__init__(bind_addr, KitRecallRequestHandler)


class KitRecallRequestHandler(BaseHTTPRequestHandler):
    """基于路由表分发的 JSON API 请求处理器。"""

    server: KitRecallHTTPServer

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _write_json(self, code: int, body: dict[str, Any]) -> None:
        raw = json.dumps(body, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _parse_body(self) -> dict[str, Any]:
        length_hdr = self.headers.get("Content-Length", "0")
        length = int(length_hdr) if length_hdr.isdigit() else 0
        if length <= 0:
            return {}
        parsed = json.loads(self.rfile.read(length).decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("REQUEST_BODY_MUST_BE_JSON_OBJECT")
        return parsed

    def _handle_get_health(self, _params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
        return HTTPStatus.OK, self.server.workflow.runtime_probe()

    def _handle_get_routes(self, _params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
        return HTTPStatus.OK, {"endpoints": list(ENDPOINTS_SPEC)}

    def _handle_get_bans(self, _params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
        snap = self.server.workflow.current_ban_snapshot()
        return HTTPStatus.OK, {
            "snapshot": snap.to_summary(),
            "rules": [rule.to_dict() for rule in snap.rules],
        }

    def _handle_get_ledger(self, params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
        order_id = params.get("order_id", [None])[0]
        ban_hash = params.get("ban_snapshot_hash", [None])[0]
        limit = int(params.get("limit", ["30"])[0])
        rows = self.server.workflow.dispatch_log.list_dispatches(
            order_id=order_id,
            ban_snapshot_hash=ban_hash,
            limit=limit,
        )
        return HTTPStatus.OK, {
            "audit": self.server.workflow.dispatch_log.audit_ledger().to_dict(),
            "dispatches": [entry.to_dict() for entry in rows],
        }

    def _handle_post_bans(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        rules = body.get("rules")
        if not isinstance(rules, list):
            raise ValueError("RULES_FIELD_MUST_BE_LIST")
        policy_ver = body.get("policy_version")
        reject_overlap = body.get("reject_on_overlap")
        summary = self.server.workflow.load_ban_rules(
            rules,
            policy_version=str(policy_ver) if policy_ver else None,
            reject_on_overlap=bool(reject_overlap) if reject_overlap is not None else None,
        )
        return HTTPStatus.OK, {"snapshot": summary}

    def _handle_get_tray_pool(self, params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
        window_key = params.get("window_key", [None])[0]
        tray_group = params.get("tray_group", [None])[0]
        return HTTPStatus.OK, self.server.workflow.tray_pool_status(
            window_key=window_key,
            tray_group=tray_group,
        )

    def _handle_get_emergency_rulings(self, params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
        ruling_id = params.get("ruling_id", [None])[0]
        if ruling_id:
            ruling = self.server.workflow.tray_pool.find_ruling(ruling_id)
            if ruling is None:
                return HTTPStatus.NOT_FOUND, {"error": f"RULING_NOT_FOUND:{ruling_id}"}
            return HTTPStatus.OK, {
                "ruling": ruling.to_dict(),
                "verification": self.server.workflow.tray_pool.verify_ruling(ruling_id).to_dict(),
            }
        limit = int(params.get("limit", ["30"])[0])
        rulings = self.server.workflow.tray_pool.list_rulings(limit=limit)
        return HTTPStatus.OK, {"rulings": [item.to_dict() for item in rulings]}

    def _handle_post_cancellations(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        dispatch_id = body.get("dispatch_id")
        order_id = body.get("order_id")
        if not dispatch_id and not order_id:
            raise ValueError("PROVIDE_DISPATCH_ID_OR_ORDER_ID")
        result = self.server.workflow.cancel_dispatch(
            dispatch_id=str(dispatch_id) if dispatch_id else None,
            order_id=str(order_id) if order_id else None,
            reason=str(body.get("reason") or ""),
            cancelled_by=str(body.get("cancelled_by") or "or_scheduler"),
        )
        return HTTPStatus.OK, result

    def _handle_post_emergency_rulings(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        emergency_order_id = str(body.get("emergency_order_id") or "").strip()
        tray_group = str(body.get("tray_group") or "").strip()
        window_key = str(body.get("window_key") or "").strip()
        if not emergency_order_id or not tray_group or not window_key:
            raise ValueError("EMERGENCY_RULING_FIELDS_REQUIRED")
        voucher = body.get("cancellation_voucher")
        result = self.server.workflow.adjudicate_emergency(
            emergency_order_id=emergency_order_id,
            tray_group=tray_group,
            window_key=window_key,
            elective_dispatch_id=(
                str(body["elective_dispatch_id"]) if body.get("elective_dispatch_id") else None
            ),
            cancellation_voucher=voucher if isinstance(voucher, dict) else None,
        )
        return HTTPStatus.OK, result

    def _handle_post_dispatch(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        packer = str(body.get("packer_name") or "api_packer")
        if isinstance(body.get("orders"), list):
            result = self.server.workflow.process_order_records(
                body["orders"],
                packer_name=packer,
            )
            return HTTPStatus.OK, result
        if isinstance(body.get("order"), dict):
            batch = self.server.workflow.intake.intake_records([body["order"]])
            if batch.rejected:
                return HTTPStatus.BAD_REQUEST, {
                    "error": "ORDER_REJECTED",
                    "rejected": batch.rejected[0].to_dict(),
                }
            return HTTPStatus.OK, self.server.workflow.plan_single_order(
                batch.accepted[0],
                packer_name=packer,
            )
        raise ValueError("PROVIDE_ORDER_OR_ORDERS_PAYLOAD")

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        route = parsed.path.rstrip("/") or "/"
        params = parse_qs(parsed.query)
        get_table: dict[str, Callable[[dict[str, list[str]]], tuple[int, dict[str, Any]]]] = {
            "/healthz": self._handle_get_health,
            "/routes": self._handle_get_routes,
            "/v1/bans": self._handle_get_bans,
            "/v1/ledger": self._handle_get_ledger,
            "/v1/tray-pool": self._handle_get_tray_pool,
            "/v1/emergency-rulings": self._handle_get_emergency_rulings,
        }
        handler = get_table.get(route)
        if handler is None:
            self._write_json(HTTPStatus.NOT_FOUND, {"error": f"UNKNOWN_ENDPOINT:{route}"})
            return
        try:
            status, payload = handler(params)
            self._write_json(status, payload)
        except Exception as exc:
            self._write_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        route = parsed.path.rstrip("/") or "/"
        post_table: dict[str, Callable[[dict[str, Any]], tuple[int, dict[str, Any]]]] = {
            "/v1/bans": self._handle_post_bans,
            "/v1/dispatch": self._handle_post_dispatch,
            "/v1/cancellations": self._handle_post_cancellations,
            "/v1/emergency-rulings": self._handle_post_emergency_rulings,
        }
        handler = post_table.get(route)
        if handler is None:
            self._write_json(HTTPStatus.NOT_FOUND, {"error": f"UNKNOWN_ENDPOINT:{route}"})
            return
        try:
            body = self._parse_body()
            status, payload = handler(body)
            self._write_json(status, payload)
        except (ValueError, KeyError, json.JSONDecodeError) as exc:
            self._write_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
        except Exception as exc:
            self._write_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})


def serve_kit_api(workflow: SurgicalKitWorkflow, host: str = "0.0.0.0", port: int = 8000) -> None:
    """启动阻塞式骨科备包 HTTP 诊断与配发服务。"""
    httpd = KitRecallHTTPServer((host, int(port)), workflow)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
