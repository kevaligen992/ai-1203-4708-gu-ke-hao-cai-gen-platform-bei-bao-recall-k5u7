"""骨科耗材跟台备包召回命令行工具（纯标准库 argparse）。"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Sequence

from surgical_kit_recall.dispatch_workflow import SurgicalKitWorkflow
from surgical_kit_recall.kit_http_api import serve_kit_api


def _construct_workflow(args: argparse.Namespace) -> SurgicalKitWorkflow:
    data_root = Path(args.data_dir)
    vault_db = args.vault_db or os.environ.get("KIT_VAULT_DB", "var/sterile_dispatch.sqlite3")
    export_dir = args.export_dir or os.environ.get("KIT_EXPORT_DIR", "var/dispatch_receipts")
    ban_policy = args.ban_policy or os.environ.get("KIT_BAN_POLICY_PATH", "configs/ban_policy.json")
    fusion_cfg = args.fusion_cfg or os.environ.get("KIT_FUSION_CFG_PATH", "configs/fusion_calibration.json")
    tray_pool = args.tray_pool or os.environ.get("KIT_TRAY_POOL_PATH", "configs/tray_pool.json")
    return SurgicalKitWorkflow(
        vault_db=vault_db,
        export_dir=export_dir,
        catalog_path=data_root / "implant_catalog.json",
        history_path=data_root / "surgical_cases_history.jsonl",
        ban_policy_path=ban_policy,
        fusion_cfg_path=fusion_cfg,
        initial_bans_path=data_root / "license_bans_2026.json",
        tray_pool_path=tray_pool if Path(tray_pool).is_file() else None,
    )


def create_cli_parser() -> argparse.ArgumentParser:
    """定义骨科跟台备包 CLI 命令与参数选项。"""
    parser = argparse.ArgumentParser(
        prog="surgical-kit-recall",
        description="骨科耗材跟台备包多路召回、停售强拦截与无菌配包台账工具",
    )
    parser.add_argument("--vault-db", default="", help="SQLite WAL 台账数据库路径")
    parser.add_argument("--export-dir", default="", help="无菌配包原子 JSON 凭证导出目录")
    parser.add_argument("--data-dir", default="sample_data", help="目录、历史与规则数据目录")
    parser.add_argument("--ban-policy", default="", help="停售策略 JSON 配置文件")
    parser.add_argument("--fusion-cfg", default="", help="融合与校准 JSON 配置文件")
    parser.add_argument("--tray-pool", default="", help="复用托盘档期池 JSON 配置文件")

    subparsers = parser.add_subparsers(dest="action", required=True)

    srv = subparsers.add_parser("run-server", help="启动 HTTP 诊断与配包服务")
    srv.add_argument("--host", default="0.0.0.0", help="绑定主机地址")
    srv.add_argument("--port", type=int, default=int(os.environ.get("KIT_API_PORT", "8000")), help="监听端口")

    bans = subparsers.add_parser("load-bans", help="导入注册证停售黑名单规则集并检测版本重叠")
    bans.add_argument("--rules", required=True, help="停售规则 JSON 文件路径")
    bans.add_argument("--policy-version", default="", help="可选策略版本标识")

    intake = subparsers.add_parser("intake-orders", help="解析手术排台 CSV 申请单，展示前导零保形与脏单隔离")
    intake.add_argument("--csv", required=True, help="跟台申请单 CSV 文件路径")

    plan = subparsers.add_parser("plan-kit", help="对 CSV 申请单执行多路召回、停售强拦截并生成无菌配包凭证")
    plan.add_argument("--csv", required=True, help="跟台申请单 CSV 文件路径")
    plan.add_argument("--packer", default="center_packer", help="配包员标识")

    audit = subparsers.add_parser("audit-ledger", help="审计历史配包台账与磁盘原子 JSON 凭证完整性")
    audit.add_argument("--limit", type=int, default=20, help="返回最近配包条数")

    walk = subparsers.add_parser("walkthrough", help="一键运行正常单+前导零+停售拦截+OOD拒识+脏单隔离完整演示")
    walk.add_argument("--packer", default="lead_packer_wang", help="演示配包员标识")

    pool = subparsers.add_parser("tray-pool-status", help="查询灭菌周转窗内复用托盘档期占用与可用名额")
    pool.add_argument("--window-key", default="", help="灭菌周转窗键（默认取手术日期，如 2026-12-03）")
    pool.add_argument("--tray-group", default="", help="托盘组编码，如 TRAY-FEMUR-LCP")

    cancel = subparsers.add_parser("cancel-dispatch", help="术前撤单释盘：原凭证留存标释放态，名额回归排台")
    cancel.add_argument("--dispatch-id", default="", help="配包凭证号（与 --order-id 二选一）")
    cancel.add_argument("--order-id", default="", help="手术申请单号")
    cancel.add_argument("--reason", default="PRE_OP_CANCEL", help="撤单原因")
    cancel.add_argument("--cancelled-by", default="or_scheduler", help="撤单发起人")

    emerg = subparsers.add_parser("adjudicate-emergency", help="急诊开台前裁定：收回择期占用或急诊改配并留可核验凭证")
    emerg.add_argument("--emergency-order-id", required=True, help="急诊申请单号")
    emerg.add_argument("--tray-group", required=True, help="争用的托盘组编码")
    emerg.add_argument("--window-key", required=True, help="灭菌周转窗键（手术日期）")
    emerg.add_argument("--elective-dispatch-id", default="", help="指定择期配包号（缺省取最早锁台）")
    emerg.add_argument("--voucher-json", default="", help="随请求出示的撤单凭证 JSON 文件路径")

    return parser


def _print_json(data: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def main(argv: Sequence[str] | None = None) -> int:
    """命令行统一入口，成功返回 0。"""
    parser = create_cli_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    workflow = _construct_workflow(args)

    if args.action == "run-server":
        serve_kit_api(workflow, host=args.host, port=args.port)
        return 0

    if args.action == "load-bans":
        raw_rules = json.loads(Path(args.rules).read_text(encoding="utf-8"))
        summary = workflow.load_ban_rules(
            raw_rules,
            policy_version=args.policy_version or None,
        )
        _print_json({"ban_snapshot": summary})
        return 0

    if args.action == "intake-orders":
        rows = workflow.intake.load_csv_rows(args.csv)
        batch = workflow.intake.intake_records(rows)
        _print_json(batch.to_dict())
        return 0

    if args.action == "plan-kit":
        result = workflow.process_orders_csv(args.csv, packer_name=args.packer)
        _print_json(result)
        return 0

    if args.action == "audit-ledger":
        entries = workflow.dispatch_log.list_dispatches(limit=args.limit)
        _print_json(
            {
                "audit": workflow.dispatch_log.audit_ledger().to_dict(),
                "dispatches": [entry.to_dict() for entry in entries],
            }
        )
        return 0

    if args.action == "walkthrough":
        csv_file = Path(args.data_dir) / "orthopedic_orders_mixed.csv"
        result = workflow.process_orders_csv(csv_file, packer_name=args.packer)
        _print_json(result)
        return 0

    if args.action == "tray-pool-status":
        _print_json(
            workflow.tray_pool_status(
                window_key=args.window_key or None,
                tray_group=args.tray_group or None,
            )
        )
        return 0

    if args.action == "cancel-dispatch":
        if not args.dispatch_id and not args.order_id:
            parser.error("cancel-dispatch 需要 --dispatch-id 或 --order-id")
        _print_json(
            workflow.cancel_dispatch(
                dispatch_id=args.dispatch_id or None,
                order_id=args.order_id or None,
                reason=args.reason,
                cancelled_by=args.cancelled_by,
            )
        )
        return 0

    if args.action == "adjudicate-emergency":
        voucher = None
        if args.voucher_json:
            voucher = json.loads(Path(args.voucher_json).read_text(encoding="utf-8"))
        _print_json(
            workflow.adjudicate_emergency(
                emergency_order_id=args.emergency_order_id,
                tray_group=args.tray_group,
                window_key=args.window_key,
                elective_dispatch_id=args.elective_dispatch_id or None,
                cancellation_voucher=voucher,
            )
        )
        return 0

    parser.error(f"UNSUPPORTED_ACTION:{args.action}")
    return 2
