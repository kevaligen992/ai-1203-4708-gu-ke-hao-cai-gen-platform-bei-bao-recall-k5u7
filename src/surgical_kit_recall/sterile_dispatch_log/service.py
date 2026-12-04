"""M7 无菌配包台账持久化与原子 JSON 导出服务。"""

from __future__ import annotations

import json
import sqlite3
import uuid
from pathlib import Path
from typing import Any

from surgical_kit_recall.kit_rank_fuser import FusedKitPlan
from surgical_kit_recall.license_ban_enforcer import LicenseBanSnapshot
from surgical_kit_recall.sterile_dispatch_log.schemas import (
    DispatchLedgerAudit,
    DispatchReceiptVerification,
    PreparedDispatch,
    SterileDispatchEntry,
)
from surgical_kit_recall.vault_storage import (
    SterileVault,
    atomic_export_json,
    canonical_sha256,
    utc_iso_now,
)


def dispatch_fingerprint(plan: FusedKitPlan) -> str:
    """对融合配包计划计算请求指纹，作为派单幂等键的业务内容维度。"""
    return canonical_sha256({"order_id": plan.order_id, "plan": plan.to_dict()})


class SterileDispatchLogService:
    """持久化每次跟台配包结果、固化停售快照哈希并原子导出无菌配包 JSON 凭证。"""

    def __init__(self, vault: SterileVault, export_dir: str | Path) -> None:
        self.vault = vault
        self.export_dir = Path(export_dir)
        self.export_dir.mkdir(parents=True, exist_ok=True)

    def prepare_dispatch(
        self,
        plan: FusedKitPlan,
        ban_snapshot: LicenseBanSnapshot,
        packer_name: str = "center_packer",
        dispatch_id: str | None = None,
    ) -> PreparedDispatch:
        """校验停售快照绑定并原子落盘 JSON 凭证，返回待入库的配包记录（不写台账）。"""
        if plan.ban_snapshot_hash != ban_snapshot.snapshot_hash:
            raise ValueError(
                f"BAN_SNAPSHOT_HASH_MISMATCH:{plan.ban_snapshot_hash}!={ban_snapshot.snapshot_hash}"
            )

        final_dispatch_id = dispatch_id or f"DSP-{uuid.uuid4().hex[:12].upper()}"
        dispatched_utc = utc_iso_now()
        body_payload: dict[str, Any] = {
            "packer_name": packer_name.strip() or "center_packer",
            "plan": plan.to_dict(),
            "ban_snapshot_meta": {
                "snapshot_id": ban_snapshot.snapshot_id,
                "snapshot_hash": ban_snapshot.snapshot_hash,
                "policy_version": ban_snapshot.policy_version,
                "rule_count": len(ban_snapshot.rules),
                "overlap_count": len(ban_snapshot.overlaps),
            },
        }
        receipt_sha = canonical_sha256(body_payload)

        envelope = {
            "dispatch_id": final_dispatch_id,
            "order_id": plan.order_id,
            "hospital_code": plan.hospital_code,
            "surgery_date": plan.surgery_date,
            "ban_snapshot_hash": plan.ban_snapshot_hash,
            "ban_policy_version": plan.ban_policy_version,
            "fusion_config_digest": plan.fusion_config_digest,
            "receipt_sha256": receipt_sha,
            "dispatched_utc": dispatched_utc,
            "payload": body_payload,
        }
        out_file = self.export_dir / f"{plan.surgery_date}_{plan.order_id}_{final_dispatch_id}.json"
        written_path = atomic_export_json(out_file, envelope)

        return PreparedDispatch(
            dispatch_id=final_dispatch_id,
            order_id=plan.order_id,
            hospital_code=plan.hospital_code,
            surgery_date=plan.surgery_date,
            ban_snapshot_hash=plan.ban_snapshot_hash,
            ban_policy_version=plan.ban_policy_version,
            fusion_config_digest=plan.fusion_config_digest,
            ood_rejected=plan.ood_rejected,
            approved_count=len(plan.approved_items),
            blocked_count=len(plan.blocked_items),
            receipt_path=str(written_path),
            receipt_sha256=receipt_sha,
            payload=body_payload,
            dispatched_utc=dispatched_utc,
        )

    def find_by_idempotency(
        self,
        idempotency_key: str,
        request_fingerprint: str,
    ) -> SterileDispatchEntry | None:
        """按幂等键与请求指纹查询既有配包台账，命中即视为同单重发。"""
        row = self.vault.fetch_one(
            """
            SELECT d.* FROM dispatch_idempotency i
            JOIN sterile_dispatches d ON d.dispatch_id = i.dispatch_id
            WHERE i.idempotency_key = ? AND i.request_fingerprint = ?
            """,
            (idempotency_key.strip(), request_fingerprint.strip()),
        )
        return self._row_to_entry(row) if row is not None else None

    def _entry_from_prepared(self, prepared: PreparedDispatch) -> SterileDispatchEntry:
        return SterileDispatchEntry(
            dispatch_id=prepared.dispatch_id,
            order_id=prepared.order_id,
            hospital_code=prepared.hospital_code,
            surgery_date=prepared.surgery_date,
            ban_snapshot_hash=prepared.ban_snapshot_hash,
            ban_policy_version=prepared.ban_policy_version,
            fusion_config_digest=prepared.fusion_config_digest,
            ood_rejected=prepared.ood_rejected,
            approved_count=prepared.approved_count,
            blocked_count=prepared.blocked_count,
            receipt_path=prepared.receipt_path,
            receipt_sha256=prepared.receipt_sha256,
            payload=prepared.payload,
            dispatched_utc=prepared.dispatched_utc,
        )

    def insert_prepared(
        self,
        conn: sqlite3.Connection,
        prepared: PreparedDispatch,
        idempotency_key: str,
        request_fingerprint: str,
    ) -> tuple[SterileDispatchEntry, bool]:
        """在调用方提供的事务连接内写入台账与幂等映射；同键同指纹命中时直接重放既有记录。"""
        key = idempotency_key.strip()
        fingerprint = request_fingerprint.strip()
        hit = conn.execute(
            """
            SELECT d.* FROM dispatch_idempotency i
            JOIN sterile_dispatches d ON d.dispatch_id = i.dispatch_id
            WHERE i.idempotency_key = ? AND i.request_fingerprint = ?
            """,
            (key, fingerprint),
        ).fetchone()
        if hit is not None:
            return self._row_to_entry(dict(hit)), True

        conn.execute(
            """
            INSERT INTO sterile_dispatches
            (dispatch_id, order_id, hospital_code, surgery_date,
             ban_snapshot_hash, ban_policy_version, fusion_config_digest,
             ood_rejected, approved_count, blocked_count,
             receipt_path, receipt_sha256, payload_json, dispatched_utc)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                prepared.dispatch_id,
                prepared.order_id,
                prepared.hospital_code,
                prepared.surgery_date,
                prepared.ban_snapshot_hash,
                prepared.ban_policy_version,
                prepared.fusion_config_digest,
                1 if prepared.ood_rejected else 0,
                prepared.approved_count,
                prepared.blocked_count,
                prepared.receipt_path,
                prepared.receipt_sha256,
                json.dumps(prepared.payload, ensure_ascii=False),
                prepared.dispatched_utc,
            ),
        )
        conn.execute(
            """
            INSERT INTO dispatch_idempotency
            (idempotency_key, request_fingerprint, dispatch_id, created_utc)
            VALUES (?, ?, ?, ?)
            """,
            (key, fingerprint, prepared.dispatch_id, utc_iso_now()),
        )
        return self._entry_from_prepared(prepared), False

    @staticmethod
    def _cleanup_orphan_receipt(receipt_path: str) -> None:
        """清理事务回滚或幂等重放后未被台账引用的孤儿凭证文件。"""
        try:
            Path(receipt_path).unlink(missing_ok=True)
        except OSError:
            pass

    def record_dispatch_idempotent(
        self,
        plan: FusedKitPlan,
        ban_snapshot: LicenseBanSnapshot,
        packer_name: str = "center_packer",
        idempotency_key: str | None = None,
        request_fingerprint: str | None = None,
    ) -> tuple[SterileDispatchEntry, bool]:
        """幂等落账：同单同内容重发直接返回首笔台账与凭证，不重复写库也不改写原凭证文件。"""
        key = (idempotency_key or plan.order_id).strip()
        fingerprint = (request_fingerprint or dispatch_fingerprint(plan)).strip()

        existing = self.find_by_idempotency(key, fingerprint)
        if existing is not None:
            return existing, True

        prepared = self.prepare_dispatch(plan, ban_snapshot, packer_name=packer_name)
        replayed = False
        try:
            with self.vault.transaction() as conn:
                entry, replayed = self.insert_prepared(conn, prepared, key, fingerprint)
        except Exception:
            self._cleanup_orphan_receipt(prepared.receipt_path)
            raise
        if replayed:
            # 并发下同键同指纹已被其他线程抢先落账，本次写出的凭证文件无人引用，原凭证保持原样
            self._cleanup_orphan_receipt(prepared.receipt_path)
        return entry, replayed

    def record_dispatch(
        self,
        plan: FusedKitPlan,
        ban_snapshot: LicenseBanSnapshot,
        packer_name: str = "center_packer",
    ) -> SterileDispatchEntry:
        """将配包计划写入 SQLite 台账并原子落盘 JSON 凭证（幂等键默认取申请单号）。"""
        entry, _replayed = self.record_dispatch_idempotent(
            plan,
            ban_snapshot,
            packer_name=packer_name,
        )
        return entry

    def _row_to_entry(self, row: dict[str, Any]) -> SterileDispatchEntry:
        return SterileDispatchEntry(
            dispatch_id=str(row["dispatch_id"]),
            order_id=str(row["order_id"]),
            hospital_code=str(row["hospital_code"]),
            surgery_date=str(row["surgery_date"]),
            ban_snapshot_hash=str(row["ban_snapshot_hash"]),
            ban_policy_version=str(row["ban_policy_version"]),
            fusion_config_digest=str(row["fusion_config_digest"]),
            ood_rejected=bool(int(row["ood_rejected"])),
            approved_count=int(row["approved_count"]),
            blocked_count=int(row["blocked_count"]),
            receipt_path=str(row["receipt_path"]),
            receipt_sha256=str(row["receipt_sha256"]),
            payload=json.loads(str(row["payload_json"])),
            dispatched_utc=str(row["dispatched_utc"]),
        )

    def find_dispatch(self, dispatch_id: str) -> SterileDispatchEntry | None:
        """按配包凭证编号查询单条台账。"""
        row = self.vault.fetch_one(
            "SELECT * FROM sterile_dispatches WHERE dispatch_id = ?",
            (dispatch_id,),
        )
        return self._row_to_entry(row) if row is not None else None

    def list_dispatches(
        self,
        order_id: str | None = None,
        ban_snapshot_hash: str | None = None,
        limit: int = 50,
    ) -> list[SterileDispatchEntry]:
        """按申请单号或停售快照哈希筛选历史配包台账。"""
        predicates: list[str] = []
        params: list[Any] = []
        if order_id:
            predicates.append("order_id = ?")
            params.append(order_id.strip())
        if ban_snapshot_hash:
            predicates.append("ban_snapshot_hash = ?")
            params.append(ban_snapshot_hash.strip())
        sql = "SELECT * FROM sterile_dispatches"
        if predicates:
            sql += " WHERE " + " AND ".join(predicates)
        sql += " ORDER BY rowid DESC LIMIT ?"
        params.append(max(1, int(limit)))
        return [self._row_to_entry(item) for item in self.vault.fetch_all(sql, tuple(params))]

    def verify_receipt(self, dispatch_id: str) -> DispatchReceiptVerification:
        """核验磁盘原子 JSON 凭证文件存在、未被篡改且停售快照哈希与数据库完全一致。"""
        entry = self.find_dispatch(dispatch_id)
        if entry is None:
            return DispatchReceiptVerification(
                dispatch_id=dispatch_id,
                receipt_path="",
                valid=False,
                file_present=False,
                json_readable=False,
                sha256_matched=False,
                ban_hash_matched=False,
                diagnostic="DISPATCH_NOT_FOUND",
            )

        path = Path(entry.receipt_path)
        if not path.is_file():
            return DispatchReceiptVerification(
                dispatch_id=dispatch_id,
                receipt_path=entry.receipt_path,
                valid=False,
                file_present=False,
                json_readable=False,
                sha256_matched=False,
                ban_hash_matched=False,
                diagnostic="RECEIPT_FILE_MISSING",
            )

        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            return DispatchReceiptVerification(
                dispatch_id=dispatch_id,
                receipt_path=entry.receipt_path,
                valid=False,
                file_present=True,
                json_readable=False,
                sha256_matched=False,
                ban_hash_matched=False,
                diagnostic=f"RECEIPT_CORRUPT_JSON:{exc}",
            )

        payload = doc.get("payload") if isinstance(doc, dict) else None
        if not isinstance(payload, dict):
            return DispatchReceiptVerification(
                dispatch_id=dispatch_id,
                receipt_path=entry.receipt_path,
                valid=False,
                file_present=True,
                json_readable=True,
                sha256_matched=False,
                ban_hash_matched=False,
                diagnostic="RECEIPT_MISSING_PAYLOAD",
            )

        recomputed_sha = canonical_sha256(payload)
        sha_ok = recomputed_sha == entry.receipt_sha256 and doc.get("receipt_sha256") == entry.receipt_sha256
        ban_ok = str(doc.get("ban_snapshot_hash", "")) == entry.ban_snapshot_hash
        valid = sha_ok and ban_ok
        return DispatchReceiptVerification(
            dispatch_id=dispatch_id,
            receipt_path=entry.receipt_path,
            valid=valid,
            file_present=True,
            json_readable=True,
            sha256_matched=sha_ok,
            ban_hash_matched=ban_ok,
            diagnostic="OK" if valid else "RECEIPT_DIGEST_OR_BAN_HASH_MISMATCH",
        )

    def audit_ledger(self) -> DispatchLedgerAudit:
        """对全部历史配包台账与原子 JSON 凭证执行批量一致性审计。"""
        entries = self.list_dispatches(limit=1000)
        ready = sum(1 for item in entries if not item.ood_rejected and item.approved_count > 0)
        ood_cnt = sum(1 for item in entries if item.ood_rejected)
        blocked_sum = sum(item.blocked_count for item in entries)
        ban_hashes = {item.ban_snapshot_hash for item in entries}

        intact = 0
        broken = 0
        for item in entries:
            check = self.verify_receipt(item.dispatch_id)
            if check.valid:
                intact += 1
            else:
                broken += 1

        return DispatchLedgerAudit(
            total_dispatches=len(entries),
            ready_dispatches=ready,
            ood_rejected_dispatches=ood_cnt,
            total_blocked_skus=blocked_sum,
            distinct_ban_snapshots=len(ban_hashes),
            intact_receipts=intact,
            broken_receipts=broken,
        )
