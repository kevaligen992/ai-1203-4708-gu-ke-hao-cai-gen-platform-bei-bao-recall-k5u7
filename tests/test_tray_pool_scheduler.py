"""M8 复用托盘档期、派单幂等、术前撤单释盘与急诊裁定单元/集成测试。"""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.request
from pathlib import Path

from surgical_kit_recall.dispatch_workflow import SurgicalKitWorkflow
from surgical_kit_recall.kit_http_api import KitRecallHTTPServer
from surgical_kit_recall.tray_pool_scheduler import (
    DECISION_DIRECT_ASSIGN,
    DECISION_EMERGENCY_REPLAN,
    DECISION_RECLAIM_ELECTIVE,
    EMERGENCY_RESERVATION_PREFIX,
    LOCK_STATUS_LOCKED,
    LOCK_STATUS_RECLAIMED,
    LOCK_STATUS_RELEASED,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = PROJECT_ROOT / "sample_data"
CONFIG_DIR = PROJECT_ROOT / "configs"

POOL_CFG_ONE_EACH = {
    "pool_version": "tray-pool-test",
    "default_turnover_sets": 1,
    "tray_groups": {
        "TRAY-FEMUR-LCP": {"turnover_sets": 1},
        "TRAY-TIBIA-PLT": {"turnover_sets": 1},
        "TRAY-SPINE-PED": {"turnover_sets": 1},
    },
}


def _femur_order(order_id: str, surgery_date: str = "2026-12-03") -> dict[str, str]:
    return {
        "order_id": order_id,
        "surgery_date": surgery_date,
        "hospital_code": "00105",
        "anatomy": "distal_femur",
        "approach": "lateral",
        "requested_sku": "008412",
        "requested_license": "000931",
        "target_diameter_mm": "4.5",
        "target_length_mm": "216.0",
        "quantity": "1",
        "clinical_note": "股骨远端锁定板跟台",
    }


def _presented_voucher(dispatch_id: str, order_id: str) -> dict[str, str]:
    return {
        "cancel_id": "CXL-EXT-0001",
        "dispatch_id": dispatch_id,
        "order_id": order_id,
        "reason": "患者术前发热，择期手术延期",
        "cancelled_by": "or_scheduler_li",
        "cancelled_utc": "2026-12-03T07:55:00+00:00",
    }


class TestTrayPoolScheduler(unittest.TestCase):
    """验证同日灭菌周转窗容量约束、派单幂等、撤单释盘与急诊裁定留证。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        tmp = Path(self._tmp.name)
        pool_path = tmp / "tray_pool.json"
        pool_path.write_text(json.dumps(POOL_CFG_ONE_EACH), encoding="utf-8")
        self.export_dir = tmp / "receipts"
        self.workflow = SurgicalKitWorkflow(
            vault_db=tmp / "kit.sqlite3",
            export_dir=self.export_dir,
            catalog_path=SAMPLE_DIR / "implant_catalog.json",
            history_path=SAMPLE_DIR / "surgical_cases_history.jsonl",
            ban_policy_path=CONFIG_DIR / "ban_policy.json",
            fusion_cfg_path=CONFIG_DIR / "fusion_calibration.json",
            initial_bans_path=SAMPLE_DIR / "license_bans_2026.json",
            tray_pool_path=pool_path,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _accepted_order(self, raw: dict[str, str]):
        batch = self.workflow.intake.intake_records([raw])
        self.assertEqual(len(batch.accepted), 1, batch.rejected)
        return batch.accepted[0]

    def _plan_femur(self, order_id: str, surgery_date: str = "2026-12-03") -> dict:
        order = self._accepted_order(_femur_order(order_id, surgery_date))
        return self.workflow.plan_single_order(order, packer_name="packer_qa")

    def _locked_count(self, window_key: str = "2026-12-03", tray_group: str = "TRAY-FEMUR-LCP") -> int:
        statuses = self.workflow.tray_pool_status(window_key=window_key, tray_group=tray_group)
        return sum(item["locked_count"] for item in statuses["windows"])

    # ---------- 复用托盘档期：并发争抢不超可周转套数 ----------

    def test_concurrent_orders_never_exceed_turnover_capacity(self) -> None:
        results: list[dict] = []
        barrier = threading.Barrier(6)

        def worker(idx: int) -> None:
            order = self._accepted_order(_femur_order(f"0043{idx:02d}"))
            barrier.wait(timeout=10)
            results.append(self.workflow.plan_single_order(order, packer_name=f"packer_{idx}"))

        threads = [threading.Thread(target=worker, args=(idx,)) for idx in range(6)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)

        locked = [item for item in results if item["tray_pool"]["status"] == "LOCKED"]
        exhausted = [item for item in results if item["tray_pool"]["status"] == "TRAY_POOL_EXHAUSTED"]
        self.assertEqual(len(locked), 1, "可周转套数=1 时同窗只能锁出一套")
        self.assertEqual(len(exhausted), 5)
        self.assertEqual(self._locked_count(), 1)
        audit = self.workflow.dispatch_log.audit_ledger()
        self.assertEqual(audit.total_dispatches, 1, "未锁到托盘的排台不得落账发包")
        self.assertEqual(exhausted[0]["dispatch"], None)

    def test_same_window_capacity_is_per_tray_group_and_per_day(self) -> None:
        first = self._plan_femur("004310", "2026-12-03")
        self.assertEqual(first["tray_pool"]["status"], "LOCKED")
        same_window = self._plan_femur("004311", "2026-12-03")
        self.assertEqual(same_window["tray_pool"]["status"], "TRAY_POOL_EXHAUSTED")
        next_day = self._plan_femur("004312", "2026-12-04")
        self.assertEqual(next_day["tray_pool"]["status"], "LOCKED", "次日为新灭菌周转窗，名额独立")
        self.assertEqual(self._locked_count("2026-12-03"), 1)
        self.assertEqual(self._locked_count("2026-12-04"), 1)

    # ---------- 派单幂等：同单重发 / 批表重复导入 ----------

    def test_timeout_resend_is_idempotent_no_double_ledger_no_double_lock(self) -> None:
        order = self._accepted_order(_femur_order("004320"))
        first = self.workflow.plan_single_order(order, packer_name="packer_qa")
        second = self.workflow.plan_single_order(order, packer_name="packer_qa")

        self.assertFalse(first["dispatch"]["idempotent_replay"])
        self.assertTrue(second["dispatch"]["idempotent_replay"])
        self.assertEqual(first["dispatch"]["dispatch_id"], second["dispatch"]["dispatch_id"])
        self.assertEqual(first["dispatch"]["receipt_path"], second["dispatch"]["receipt_path"])

        audit = self.workflow.dispatch_log.audit_ledger()
        self.assertEqual(audit.total_dispatches, 1, "同单超时重发不得重复落账")
        self.assertEqual(self._locked_count(), 1, "同单重发不得二次锁盘")
        check = self.workflow.dispatch_log.verify_receipt(first["dispatch"]["dispatch_id"])
        self.assertTrue(check.valid)

    def test_concurrent_resend_of_same_order_yields_single_dispatch_and_lock(self) -> None:
        order = self._accepted_order(_femur_order("004321"))
        barrier = threading.Barrier(5)
        results: list[dict] = []

        def worker() -> None:
            barrier.wait(timeout=10)
            results.append(self.workflow.plan_single_order(order, packer_name="packer_qa"))

        threads = [threading.Thread(target=worker) for _ in range(5)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)

        dispatch_ids = {item["dispatch"]["dispatch_id"] for item in results}
        self.assertEqual(len(dispatch_ids), 1, "并发同单重发必须收敛到同一笔台账")
        fresh = [item for item in results if not item["dispatch"]["idempotent_replay"]]
        self.assertEqual(len(fresh), 1)
        self.assertEqual(self.workflow.dispatch_log.audit_ledger().total_dispatches, 1)
        self.assertEqual(self._locked_count(), 1)
        receipt_files = list(self.export_dir.glob("2026-12-03_004321_*.json"))
        self.assertEqual(len(receipt_files), 1, "重放不得留下孤儿凭证文件")

    def test_duplicate_batch_import_is_idempotent(self) -> None:
        rows = self.workflow.intake.load_csv_rows(SAMPLE_DIR / "orthopedic_orders_mixed.csv")
        first = self.workflow.process_order_records(rows, packer_name="packer_batch")
        self.assertEqual(first["ledger_audit"]["total_dispatches"], 4)
        self.assertEqual(
            sum(len(item["tray_locks"]) for item in first["dispatches"]),
            3,
            "OOD 拒识单不占托盘名额",
        )

        second = self.workflow.process_order_records(rows, packer_name="packer_batch")
        self.assertTrue(all(item["idempotent_replay"] for item in second["dispatches"]))
        self.assertEqual(second["ledger_audit"]["total_dispatches"], 4, "批表重复导入不得重复落账")
        self.assertEqual(
            [item["dispatch_id"] for item in second["dispatches"]],
            [item["dispatch_id"] for item in first["dispatches"]],
        )
        total_locked = sum(
            window["locked_count"] for window in self.workflow.tray_pool_status()["windows"]
        )
        self.assertEqual(total_locked, 3, "重复导入不得二次锁盘")

    # ---------- 术前撤单释盘 ----------

    def test_cancel_releases_lock_keeps_original_receipt_and_returns_capacity(self) -> None:
        planned = self._plan_femur("004330")
        dispatch_id = planned["dispatch"]["dispatch_id"]
        blocked_peer = self._plan_femur("004331")
        self.assertEqual(blocked_peer["tray_pool"]["status"], "TRAY_POOL_EXHAUSTED")

        cancelled = self.workflow.cancel_dispatch(
            dispatch_id=dispatch_id,
            reason="患者术前评估未通过",
            cancelled_by="or_scheduler_li",
        )
        self.assertFalse(cancelled["idempotent_replay"])
        self.assertTrue(cancelled["voucher_verification"]["valid"])
        self.assertTrue(cancelled["original_receipt_intact"], "原配包凭证必须原样留存且可核验")

        locks = self.workflow.tray_pool.locks_for_dispatch(dispatch_id)
        self.assertTrue(locks)
        self.assertTrue(all(lock.status == LOCK_STATUS_RELEASED for lock in locks))
        self.assertTrue(all(lock.release_voucher_sha256 for lock in locks))

        receipt_check = self.workflow.dispatch_log.verify_receipt(dispatch_id)
        self.assertTrue(receipt_check.valid, "释盘标记不得改写原凭证文件")

        peer_retry = self._plan_femur("004331")
        self.assertEqual(peer_retry["tray_pool"]["status"], "LOCKED", "释盘名额必须回归排台")

        replay = self.workflow.cancel_dispatch(dispatch_id=dispatch_id, reason="重复撤单")
        self.assertTrue(replay["idempotent_replay"], "重复撤单幂等，不二次释盘")
        self.assertEqual(
            replay["cancellation"]["cancel_id"], cancelled["cancellation"]["cancel_id"]
        )

    def test_cancellation_voucher_tampering_is_detected(self) -> None:
        planned = self._plan_femur("004332")
        dispatch_id = planned["dispatch"]["dispatch_id"]
        cancelled = self.workflow.cancel_dispatch(dispatch_id=dispatch_id, reason="术式调整")
        voucher_path = Path(cancelled["cancellation"]["voucher_path"])

        doc = json.loads(voucher_path.read_text(encoding="utf-8"))
        doc["payload"]["reason"] = "篡改撤单原因"
        voucher_path.write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")

        check = self.workflow.tray_pool.verify_cancellation(dispatch_id)
        self.assertFalse(check.valid)
        self.assertFalse(check.sha256_matched)

    # ---------- 急诊开台前裁定 ----------

    def test_emergency_reclaims_elective_when_voucher_complete_and_no_handover(self) -> None:
        elective = self._plan_femur("004340")
        elective_dispatch = elective["dispatch"]["dispatch_id"]
        voucher = _presented_voucher(elective_dispatch, "004340")

        result = self.workflow.adjudicate_emergency(
            emergency_order_id="00E901",
            tray_group="TRAY-FEMUR-LCP",
            window_key="2026-12-03",
            cancellation_voucher=voucher,
        )
        ruling = result["ruling"]
        self.assertEqual(ruling["decision"], DECISION_RECLAIM_ELECTIVE)
        self.assertEqual(ruling["rationale"], "VOUCHER_VERIFIED_NO_HANDOVER")
        self.assertTrue(ruling["voucher_complete"])
        self.assertFalse(ruling["handover_started"])
        self.assertTrue(result["verification"]["valid"], "裁定结果必须可核验")

        elective_locks = self.workflow.tray_pool.locks_for_dispatch(elective_dispatch)
        self.assertEqual(elective_locks[0].status, LOCK_STATUS_RECLAIMED)
        reservation = self.workflow.tray_pool.locks_for_order("00E901")
        self.assertEqual(len(reservation), 1)
        self.assertTrue(reservation[0].dispatch_id.startswith(EMERGENCY_RESERVATION_PREFIX))
        self.assertEqual(self._locked_count(), 1, "收回后名额预留给急诊，占用总额不变")

        receipt_check = self.workflow.dispatch_log.verify_receipt(elective_dispatch)
        self.assertTrue(receipt_check.valid, "择期原凭证仍原样留存")

        emergency_plan = self._plan_femur("00E901")
        self.assertEqual(emergency_plan["tray_pool"]["status"], "LOCKED")
        adopted = self.workflow.tray_pool.locks_for_dispatch(
            emergency_plan["dispatch"]["dispatch_id"]
        )
        self.assertEqual(len(adopted), 1)
        self.assertEqual(adopted[0].lock_id, reservation[0].lock_id, "急诊正式发包应收养预留锁")
        self.assertEqual(self._locked_count(), 1, "收养预留锁不得重复占用名额")

    def test_emergency_replans_when_voucher_incomplete(self) -> None:
        elective = self._plan_femur("004341")
        elective_dispatch = elective["dispatch"]["dispatch_id"]

        result = self.workflow.adjudicate_emergency(
            emergency_order_id="00E902",
            tray_group="TRAY-FEMUR-LCP",
            window_key="2026-12-03",
            cancellation_voucher={"cancel_id": "CXL-EXT-ONLY"},
        )
        self.assertEqual(result["ruling"]["decision"], DECISION_EMERGENCY_REPLAN)
        self.assertEqual(result["ruling"]["rationale"], "VOUCHER_INCOMPLETE")
        elective_locks = self.workflow.tray_pool.locks_for_dispatch(elective_dispatch)
        self.assertEqual(elective_locks[0].status, LOCK_STATUS_LOCKED, "凭证不全不得动择期占用")
        self.assertEqual(self.workflow.tray_pool.locks_for_order("00E902"), [])

    def test_emergency_replans_when_handover_already_started(self) -> None:
        elective = self._plan_femur("004342")
        elective_dispatch = elective["dispatch"]["dispatch_id"]
        updated = self.workflow.tray_pool.mark_handover_started(elective_dispatch)
        self.assertEqual(updated, 1)

        voucher = _presented_voucher(elective_dispatch, "004342")
        result = self.workflow.adjudicate_emergency(
            emergency_order_id="00E903",
            tray_group="TRAY-FEMUR-LCP",
            window_key="2026-12-03",
            cancellation_voucher=voucher,
        )
        self.assertEqual(result["ruling"]["decision"], DECISION_EMERGENCY_REPLAN)
        self.assertEqual(result["ruling"]["rationale"], "HANDOVER_ALREADY_STARTED")
        self.assertTrue(result["ruling"]["handover_started"])
        elective_locks = self.workflow.tray_pool.locks_for_dispatch(elective_dispatch)
        self.assertEqual(elective_locks[0].status, LOCK_STATUS_LOCKED, "交接已开始不得收回")

    def test_emergency_replans_when_voucher_absent(self) -> None:
        elective = self._plan_femur("004343")
        elective_dispatch = elective["dispatch"]["dispatch_id"]
        result = self.workflow.adjudicate_emergency(
            emergency_order_id="00E904",
            tray_group="TRAY-FEMUR-LCP",
            window_key="2026-12-03",
            elective_dispatch_id=elective_dispatch,
        )
        self.assertEqual(result["ruling"]["decision"], DECISION_EMERGENCY_REPLAN)
        self.assertEqual(result["ruling"]["rationale"], "VOUCHER_INCOMPLETE")
        self.assertEqual(self._locked_count(), 1)

    def test_emergency_direct_assign_when_capacity_free(self) -> None:
        result = self.workflow.adjudicate_emergency(
            emergency_order_id="00E905",
            tray_group="TRAY-FEMUR-LCP",
            window_key="2026-12-03",
        )
        self.assertEqual(result["ruling"]["decision"], DECISION_DIRECT_ASSIGN)
        self.assertEqual(result["ruling"]["rationale"], "FREE_CAPACITY_AVAILABLE")
        self.assertTrue(result["verification"]["valid"])

    def test_registered_cancellation_frees_slot_for_emergency(self) -> None:
        elective = self._plan_femur("004344")
        elective_dispatch = elective["dispatch"]["dispatch_id"]
        self.workflow.cancel_dispatch(dispatch_id=elective_dispatch, reason="择期改期")

        result = self.workflow.adjudicate_emergency(
            emergency_order_id="00E906",
            tray_group="TRAY-FEMUR-LCP",
            window_key="2026-12-03",
        )
        self.assertEqual(
            result["ruling"]["decision"],
            DECISION_DIRECT_ASSIGN,
            "撤单释盘后名额已回归，急诊直接排台",
        )

    def test_ruling_tampering_is_detected(self) -> None:
        elective = self._plan_femur("004345")
        voucher = _presented_voucher(elective["dispatch"]["dispatch_id"], "004345")
        result = self.workflow.adjudicate_emergency(
            emergency_order_id="00E907",
            tray_group="TRAY-FEMUR-LCP",
            window_key="2026-12-03",
            cancellation_voucher=voucher,
        )
        ruling_path = Path(result["ruling"]["ruling_path"])
        doc = json.loads(ruling_path.read_text(encoding="utf-8"))
        doc["payload"]["decision"] = DECISION_EMERGENCY_REPLAN
        ruling_path.write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")

        check = self.workflow.tray_pool.verify_ruling(result["ruling"]["ruling_id"])
        self.assertFalse(check.valid)
        self.assertFalse(check.sha256_matched)

    # ---------- HTTP 端点 ----------

    def test_http_tray_pool_cancellation_and_emergency_ruling_endpoints(self) -> None:
        httpd = KitRecallHTTPServer(("127.0.0.1", 0), self.workflow)
        port = httpd.server_address[1]
        worker = threading.Thread(target=httpd.serve_forever, daemon=True)
        worker.start()
        base = f"http://127.0.0.1:{port}"

        def post(path: str, payload: dict) -> dict:
            req = urllib.request.Request(
                f"{base}{path}",
                data=json.dumps(payload).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=5) as resp:
                return json.loads(resp.read().decode("utf-8"))

        try:
            dispatched = post("/v1/dispatch", {"order": _femur_order("004350")})
            self.assertEqual(dispatched["tray_pool"]["status"], "LOCKED")
            dispatch_id = dispatched["dispatch"]["dispatch_id"]

            with urllib.request.urlopen(
                f"{base}/v1/tray-pool?window_key=2026-12-03&tray_group=TRAY-FEMUR-LCP", timeout=5
            ) as resp:
                pool = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(pool["windows"][0]["locked_count"], 1)
            self.assertEqual(pool["windows"][0]["available_count"], 0)

            cancelled = post(
                "/v1/cancellations",
                {"dispatch_id": dispatch_id, "reason": "HTTP 撤单", "cancelled_by": "api_caller"},
            )
            self.assertTrue(cancelled["voucher_verification"]["valid"])
            self.assertTrue(cancelled["original_receipt_intact"])

            ruled = post(
                "/v1/emergency-rulings",
                {
                    "emergency_order_id": "00E950",
                    "tray_group": "TRAY-FEMUR-LCP",
                    "window_key": "2026-12-03",
                },
            )
            self.assertEqual(ruled["ruling"]["decision"], DECISION_DIRECT_ASSIGN)
            self.assertTrue(ruled["verification"]["valid"])

            ruling_id = ruled["ruling"]["ruling_id"]
            with urllib.request.urlopen(
                f"{base}/v1/emergency-rulings?ruling_id={ruling_id}", timeout=5
            ) as resp:
                fetched = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(fetched["ruling"]["ruling_id"], ruling_id)
            self.assertTrue(fetched["verification"]["valid"])
        finally:
            httpd.shutdown()
            httpd.server_close()
            worker.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
