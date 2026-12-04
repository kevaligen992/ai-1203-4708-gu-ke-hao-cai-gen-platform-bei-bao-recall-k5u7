"""M8 复用托盘档期调度：容量约束锁台、术前撤单释盘与急诊开台前裁定。"""

from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping, Sequence

from surgical_kit_recall.sterile_dispatch_log import SterileDispatchLogService
from surgical_kit_recall.tray_pool_scheduler.schemas import (
    DECISION_DIRECT_ASSIGN,
    DECISION_EMERGENCY_REPLAN,
    DECISION_RECLAIM_ELECTIVE,
    EMERGENCY_RESERVATION_PREFIX,
    LOCK_STATUS_LOCKED,
    LOCK_STATUS_RECLAIMED,
    LOCK_STATUS_RELEASED,
    CancellationVerification,
    CancellationVoucher,
    EmergencyRuling,
    RulingVerification,
    TrayLockEntry,
    TrayPoolWindowStatus,
)
from surgical_kit_recall.vault_storage import (
    SterileVault,
    atomic_export_json,
    canonical_sha256,
    utc_iso_now,
)

DEFAULT_POOL_CFG: dict[str, Any] = {
    "pool_version": "builtin-default",
    "default_turnover_sets": 4,
    "tray_groups": {},
}

_CANCELLATION_REQUIRED_FIELDS = (
    "cancel_id",
    "dispatch_id",
    "order_id",
    "reason",
    "cancelled_by",
    "cancelled_utc",
)


class TrayPoolExhausted(RuntimeError):
    """同一灭菌周转窗内托盘组占用已达可周转套数上限，拒绝继续发包锁台。"""

    def __init__(self, tray_group: str, window_key: str, capacity: int) -> None:
        self.tray_group = tray_group
        self.window_key = window_key
        self.capacity = capacity
        super().__init__(f"TRAY_POOL_EXHAUSTED:{tray_group}@{window_key}:capacity={capacity}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "error": "TRAY_POOL_EXHAUSTED",
            "tray_group": self.tray_group,
            "window_key": self.window_key,
            "capacity": self.capacity,
        }


class TrayPoolScheduler:
    """同日灭菌周转窗内的复用托盘档期管理：并发安全锁台、撤单释盘与急诊裁定留证。"""

    def __init__(
        self,
        vault: SterileVault,
        export_dir: str | Path,
        pool_cfg: Mapping[str, Any] | None = None,
    ) -> None:
        self.vault = vault
        self.export_dir = Path(export_dir)
        self.export_dir.mkdir(parents=True, exist_ok=True)
        cfg = dict(pool_cfg or {})
        self.pool_version = str(cfg.get("pool_version") or DEFAULT_POOL_CFG["pool_version"])
        self.default_turnover_sets = max(
            1, int(cfg.get("default_turnover_sets", DEFAULT_POOL_CFG["default_turnover_sets"]))
        )
        self._group_caps: dict[str, int] = {}
        for group, spec in dict(cfg.get("tray_groups") or {}).items():
            self._group_caps[str(group).strip()] = max(
                1, int(dict(spec).get("turnover_sets", self.default_turnover_sets))
            )

    @staticmethod
    def window_key_for(surgery_date: str) -> str:
        """同日灭菌周转窗键：同一手术日期的排台共享同一窗内可周转托盘套数。"""
        return surgery_date.strip()

    def capacity_for(self, tray_group: str) -> int:
        """查询托盘组在单个灭菌周转窗内的可周转套数上限。"""
        return self._group_caps.get(tray_group.strip(), self.default_turnover_sets)

    @staticmethod
    def _row_to_lock(row: Mapping[str, Any]) -> TrayLockEntry:
        return TrayLockEntry(
            lock_id=str(row["lock_id"]),
            dispatch_id=str(row["dispatch_id"]),
            order_id=str(row["order_id"]),
            tray_group=str(row["tray_group"]),
            window_key=str(row["window_key"]),
            status=str(row["status"]),
            handover_started=bool(int(row["handover_started"])),
            locked_utc=str(row["locked_utc"]),
            released_utc=str(row["released_utc"]) if row["released_utc"] is not None else None,
            release_reason=str(row["release_reason"]),
            release_voucher_sha256=str(row["release_voucher_sha256"]),
        )

    @staticmethod
    def _count_locked(conn: sqlite3.Connection, window_key: str, tray_group: str) -> int:
        row = conn.execute(
            """
            SELECT COUNT(*) AS cnt FROM tray_locks
            WHERE window_key = ? AND tray_group = ? AND status = ?
            """,
            (window_key, tray_group, LOCK_STATUS_LOCKED),
        ).fetchone()
        return int(row["cnt"]) if row is not None else 0

    def acquire_locks(
        self,
        conn: sqlite3.Connection,
        dispatch_id: str,
        order_id: str,
        tray_groups: Sequence[str],
        window_key: str,
        locked_utc: str | None = None,
    ) -> list[TrayLockEntry]:
        """在调用方事务内为一次配包锁定各托盘组名额；占用达到可周转套数即整体回滚拒绝。

        并发安全依赖 SterileVault 事务互斥锁与 (dispatch_id, tray_group) 唯一约束：
        同窗同组的占用清点与锁台插入在同一事务临界区内完成，不会超发。
        急诊裁定预留（EMGRES- 前缀）的锁在正式发包时按单号收养改挂，不重复占用名额。
        """
        stamp = locked_utc or utc_iso_now()
        acquired: list[TrayLockEntry] = []
        for tray_group in dict.fromkeys(g.strip() for g in tray_groups if g and g.strip()):
            reservation = conn.execute(
                """
                SELECT * FROM tray_locks
                WHERE order_id = ? AND tray_group = ? AND window_key = ?
                  AND status = ? AND dispatch_id LIKE ?
                ORDER BY locked_utc ASC LIMIT 1
                """,
                (
                    order_id,
                    tray_group,
                    window_key,
                    LOCK_STATUS_LOCKED,
                    f"{EMERGENCY_RESERVATION_PREFIX}%",
                ),
            ).fetchone()
            if reservation is not None:
                conn.execute(
                    "UPDATE tray_locks SET dispatch_id = ? WHERE lock_id = ?",
                    (dispatch_id, str(reservation["lock_id"])),
                )
                adopted = dict(reservation)
                adopted["dispatch_id"] = dispatch_id
                acquired.append(self._row_to_lock(adopted))
                continue

            capacity = self.capacity_for(tray_group)
            if self._count_locked(conn, window_key, tray_group) >= capacity:
                raise TrayPoolExhausted(tray_group, window_key, capacity)

            lock_id = f"LCK-{uuid.uuid4().hex[:12].upper()}"
            conn.execute(
                """
                INSERT INTO tray_locks
                (lock_id, dispatch_id, order_id, tray_group, window_key, status,
                 handover_started, locked_utc, released_utc, release_reason, release_voucher_sha256)
                VALUES (?, ?, ?, ?, ?, ?, 0, ?, NULL, '', '')
                """,
                (lock_id, dispatch_id, order_id, tray_group, window_key, LOCK_STATUS_LOCKED, stamp),
            )
            acquired.append(
                TrayLockEntry(
                    lock_id=lock_id,
                    dispatch_id=dispatch_id,
                    order_id=order_id,
                    tray_group=tray_group,
                    window_key=window_key,
                    status=LOCK_STATUS_LOCKED,
                    handover_started=False,
                    locked_utc=stamp,
                    released_utc=None,
                    release_reason="",
                    release_voucher_sha256="",
                )
            )
        return acquired

    def locks_for_dispatch(self, dispatch_id: str) -> list[TrayLockEntry]:
        """查询单次配包持有的全部托盘锁。"""
        rows = self.vault.fetch_all(
            "SELECT * FROM tray_locks WHERE dispatch_id = ? ORDER BY locked_utc ASC, lock_id ASC",
            (dispatch_id.strip(),),
        )
        return [self._row_to_lock(row) for row in rows]

    def locks_for_order(self, order_id: str) -> list[TrayLockEntry]:
        """查询申请单在全部周转窗内的托盘锁。"""
        rows = self.vault.fetch_all(
            "SELECT * FROM tray_locks WHERE order_id = ? ORDER BY locked_utc ASC, lock_id ASC",
            (order_id.strip(),),
        )
        return [self._row_to_lock(row) for row in rows]

    def pool_status(
        self,
        window_key: str | None = None,
        tray_group: str | None = None,
    ) -> list[TrayPoolWindowStatus]:
        """输出灭菌周转窗 × 托盘组档期快照：可周转套数、已锁占用与可用名额。"""
        predicates: list[str] = []
        params: list[Any] = []
        if window_key:
            predicates.append("window_key = ?")
            params.append(window_key.strip())
        if tray_group:
            predicates.append("tray_group = ?")
            params.append(tray_group.strip())
        sql = "SELECT * FROM tray_locks"
        if predicates:
            sql += " WHERE " + " AND ".join(predicates)
        sql += " ORDER BY locked_utc ASC, lock_id ASC"
        rows = self.vault.fetch_all(sql, tuple(params))

        grouped: dict[tuple[str, str], list[TrayLockEntry]] = {}
        for row in rows:
            lock = self._row_to_lock(row)
            grouped.setdefault((lock.window_key, lock.tray_group), []).append(lock)

        if not grouped and window_key and tray_group:
            grouped[(window_key.strip(), tray_group.strip())] = []

        statuses: list[TrayPoolWindowStatus] = []
        for (win, group), locks in sorted(grouped.items()):
            capacity = self.capacity_for(group)
            locked_cnt = sum(1 for lock in locks if lock.status == LOCK_STATUS_LOCKED)
            statuses.append(
                TrayPoolWindowStatus(
                    tray_group=group,
                    window_key=win,
                    capacity=capacity,
                    locked_count=locked_cnt,
                    available_count=max(0, capacity - locked_cnt),
                    locks=tuple(locks),
                )
            )
        return statuses

    def cancellation_for(self, dispatch_id: str) -> dict[str, Any] | None:
        """按配包号查询撤单登记记录。"""
        return self.vault.fetch_one(
            "SELECT * FROM dispatch_cancellations WHERE dispatch_id = ?",
            (dispatch_id.strip(),),
        )

    def cancel_dispatch(
        self,
        dispatch_log: SterileDispatchLogService,
        dispatch_id: str | None = None,
        order_id: str | None = None,
        reason: str = "",
        cancelled_by: str = "or_scheduler",
    ) -> tuple[CancellationVoucher, bool]:
        """术前撤单释盘：原配包凭证原样留存，托盘锁标释放态，名额回归排台。

        撤单本身幂等：同一配包重复撤单直接返回首份撤单凭证，不重复释盘。
        """
        entry = None
        if dispatch_id:
            entry = dispatch_log.find_dispatch(dispatch_id.strip())
        if entry is None and order_id:
            candidates = dispatch_log.list_dispatches(order_id=order_id.strip(), limit=1)
            entry = candidates[0] if candidates else None
        if entry is None:
            raise ValueError(f"DISPATCH_NOT_FOUND:{dispatch_id or order_id}")

        existing = self.cancellation_for(entry.dispatch_id)
        if existing is not None:
            return self._voucher_from_row(existing), True

        locks = self.locks_for_dispatch(entry.dispatch_id)
        cancel_id = f"CXL-{uuid.uuid4().hex[:12].upper()}"
        cancelled_utc = utc_iso_now()
        payload: dict[str, Any] = {
            "cancel_id": cancel_id,
            "dispatch_id": entry.dispatch_id,
            "order_id": entry.order_id,
            "hospital_code": entry.hospital_code,
            "surgery_date": entry.surgery_date,
            "reason": reason.strip() or "PRE_OP_CANCEL",
            "cancelled_by": cancelled_by.strip() or "or_scheduler",
            "cancelled_utc": cancelled_utc,
            "released_lock_ids": [lock.lock_id for lock in locks],
            "released_tray_groups": sorted({lock.tray_group for lock in locks}),
            "window_keys": sorted({lock.window_key for lock in locks}),
        }
        voucher_sha = canonical_sha256(payload)
        envelope = {
            "cancel_id": cancel_id,
            "dispatch_id": entry.dispatch_id,
            "order_id": entry.order_id,
            "voucher_sha256": voucher_sha,
            "cancelled_utc": cancelled_utc,
            "payload": payload,
        }
        voucher_file = self.export_dir / f"cancel_{entry.surgery_date}_{entry.order_id}_{cancel_id}.json"
        written_path = atomic_export_json(voucher_file, envelope)

        replayed = False
        try:
            with self.vault.transaction() as conn:
                race = conn.execute(
                    "SELECT * FROM dispatch_cancellations WHERE dispatch_id = ?",
                    (entry.dispatch_id,),
                ).fetchone()
                if race is not None:
                    replayed = True
                    existing_row = dict(race)
                else:
                    conn.execute(
                        """
                        INSERT INTO dispatch_cancellations
                        (cancel_id, dispatch_id, order_id, reason, cancelled_by,
                         voucher_path, voucher_sha256, cancelled_utc)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            cancel_id,
                            entry.dispatch_id,
                            entry.order_id,
                            payload["reason"],
                            payload["cancelled_by"],
                            str(written_path),
                            voucher_sha,
                            cancelled_utc,
                        ),
                    )
                    conn.execute(
                        """
                        UPDATE tray_locks
                        SET status = ?, released_utc = ?, release_reason = ?, release_voucher_sha256 = ?
                        WHERE dispatch_id = ? AND status = ?
                        """,
                        (
                            LOCK_STATUS_RELEASED,
                            cancelled_utc,
                            payload["reason"],
                            voucher_sha,
                            entry.dispatch_id,
                            LOCK_STATUS_LOCKED,
                        ),
                    )
                    existing_row = {}
        except Exception:
            try:
                written_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise

        if replayed:
            try:
                written_path.unlink(missing_ok=True)
            except OSError:
                pass
            return self._voucher_from_row(existing_row), True

        voucher = CancellationVoucher(
            cancel_id=cancel_id,
            dispatch_id=entry.dispatch_id,
            order_id=entry.order_id,
            reason=payload["reason"],
            cancelled_by=payload["cancelled_by"],
            cancelled_utc=cancelled_utc,
            voucher_path=str(written_path),
            voucher_sha256=voucher_sha,
            released_locks=tuple(self.locks_for_dispatch(entry.dispatch_id)),
        )
        return voucher, False

    def _voucher_from_row(self, row: Mapping[str, Any]) -> CancellationVoucher:
        return CancellationVoucher(
            cancel_id=str(row["cancel_id"]),
            dispatch_id=str(row["dispatch_id"]),
            order_id=str(row["order_id"]),
            reason=str(row["reason"]),
            cancelled_by=str(row["cancelled_by"]),
            cancelled_utc=str(row["cancelled_utc"]),
            voucher_path=str(row["voucher_path"]),
            voucher_sha256=str(row["voucher_sha256"]),
            released_locks=tuple(self.locks_for_dispatch(str(row["dispatch_id"]))),
        )

    def verify_cancellation(self, dispatch_id: str) -> CancellationVerification:
        """核验撤单凭证文件存在、摘要一致且确属该配包，作为急诊裁定的凭证完整性依据。"""
        row = self.cancellation_for(dispatch_id)
        if row is None:
            return CancellationVerification(
                cancel_id="",
                dispatch_id=dispatch_id,
                voucher_path="",
                valid=False,
                file_present=False,
                json_readable=False,
                sha256_matched=False,
                dispatch_matched=False,
                diagnostic="CANCELLATION_NOT_FOUND",
            )

        cancel_id = str(row["cancel_id"])
        voucher_path = str(row["voucher_path"])
        stored_sha = str(row["voucher_sha256"])
        path = Path(voucher_path)
        if not path.is_file():
            return CancellationVerification(
                cancel_id, dispatch_id, voucher_path, False, False, False, False, False,
                "VOUCHER_FILE_MISSING",
            )
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            return CancellationVerification(
                cancel_id, dispatch_id, voucher_path, False, True, False, False, False,
                f"VOUCHER_CORRUPT_JSON:{exc}",
            )

        payload = doc.get("payload") if isinstance(doc, dict) else None
        if not isinstance(payload, dict):
            return CancellationVerification(
                cancel_id, dispatch_id, voucher_path, False, True, True, False, False,
                "VOUCHER_MISSING_PAYLOAD",
            )
        sha_ok = canonical_sha256(payload) == stored_sha and doc.get("voucher_sha256") == stored_sha
        dispatch_ok = str(payload.get("dispatch_id", "")) == dispatch_id
        valid = sha_ok and dispatch_ok
        return CancellationVerification(
            cancel_id=cancel_id,
            dispatch_id=dispatch_id,
            voucher_path=voucher_path,
            valid=valid,
            file_present=True,
            json_readable=True,
            sha256_matched=sha_ok,
            dispatch_matched=dispatch_ok,
            diagnostic="OK" if valid else "VOUCHER_DIGEST_OR_DISPATCH_MISMATCH",
        )

    def mark_handover_started(self, dispatch_id: str) -> int:
        """标记配包实物交接已开始（出库流程启动），返回更新的锁条数。"""
        with self.vault.transaction() as conn:
            cursor = conn.execute(
                """
                UPDATE tray_locks SET handover_started = 1
                WHERE dispatch_id = ? AND status = ?
                """,
                (dispatch_id.strip(), LOCK_STATUS_LOCKED),
            )
            return int(cursor.rowcount)

    @staticmethod
    def _assess_presented_voucher(
        voucher: Mapping[str, Any],
        elective_dispatch_id: str,
        elective_order_id: str,
    ) -> tuple[bool, str, str]:
        """校验随急诊请求出示的撤单凭证字段完整性与归属一致性。"""
        missing = [field for field in _CANCELLATION_REQUIRED_FIELDS if not str(voucher.get(field) or "").strip()]
        if missing:
            return False, "", f"VOUCHER_FIELDS_MISSING:{','.join(missing)}"
        if str(voucher["dispatch_id"]).strip() != elective_dispatch_id:
            return False, "", "VOUCHER_DISPATCH_MISMATCH"
        if str(voucher["order_id"]).strip() != elective_order_id:
            return False, "", "VOUCHER_ORDER_MISMATCH"
        stamp_text = str(voucher["cancelled_utc"]).strip()
        try:
            datetime.fromisoformat(stamp_text.replace("Z", "+00:00"))
        except ValueError:
            return False, "", "VOUCHER_TIMESTAMP_ILLEGAL"
        return True, canonical_sha256(dict(voucher)), "OK"

    def adjudicate_emergency(
        self,
        emergency_order_id: str,
        tray_group: str,
        window_key: str,
        elective_dispatch_id: str | None = None,
        cancellation_voucher: Mapping[str, Any] | None = None,
    ) -> EmergencyRuling:
        """急诊开台前托盘争用裁定：依据撤单凭证完整性与实物交接状态，裁定收回择期占用或急诊改配。

        裁定矩阵（同一事务内清点并落证，结论可经 verify_ruling 独立核验）：
        - 窗内仍有空闲名额 → DIRECT_ASSIGN（直接排台，不动择期）；
        - 撤单凭证完整 且 实物交接未开始 → RECLAIM_ELECTIVE（收回择期占用并预留急诊名额）；
        - 撤单凭证缺失/不完整 或 实物交接已开始 → EMERGENCY_REPLAN（急诊改配，择期占用不动）。
        """
        emergency_order = emergency_order_id.strip()
        group = tray_group.strip()
        window = window_key.strip()
        if not emergency_order or not group or not window:
            raise ValueError("EMERGENCY_RULING_FIELDS_REQUIRED")

        ruling_id = f"RUL-{uuid.uuid4().hex[:12].upper()}"
        ruled_utc = utc_iso_now()
        capacity = self.capacity_for(group)

        elective_dispatch = ""
        elective_order = ""
        voucher_complete = False
        handover_started = False
        voucher_sha = ""
        voucher_note = ""
        reclaimed_lock_ids: list[str] = []
        reservation_lock_id = ""

        with self.vault.transaction() as conn:
            locked_cnt = self._count_locked(conn, window, group)
            available = capacity - locked_cnt

            if available > 0:
                decision = DECISION_DIRECT_ASSIGN
                rationale = "FREE_CAPACITY_AVAILABLE"
            else:
                if elective_dispatch_id:
                    elective_rows = conn.execute(
                        """
                        SELECT * FROM tray_locks
                        WHERE dispatch_id = ? AND window_key = ? AND tray_group = ? AND status = ?
                        ORDER BY locked_utc ASC
                        """,
                        (elective_dispatch_id.strip(), window, group, LOCK_STATUS_LOCKED),
                    ).fetchall()
                else:
                    elective_rows = conn.execute(
                        """
                        SELECT * FROM tray_locks
                        WHERE window_key = ? AND tray_group = ? AND status = ?
                        ORDER BY handover_started ASC, locked_utc ASC
                        """,
                        (window, group, LOCK_STATUS_LOCKED),
                    ).fetchall()

                if not elective_rows:
                    decision = DECISION_EMERGENCY_REPLAN
                    rationale = (
                        "ELECTIVE_LOCK_NOT_HELD_IN_WINDOW"
                        if elective_dispatch_id
                        else "NO_RECLAIMABLE_ELECTIVE"
                    )
                else:
                    elective_locks = [self._row_to_lock(dict(row)) for row in elective_rows]
                    elective_dispatch = elective_locks[0].dispatch_id
                    elective_order = elective_locks[0].order_id
                    handover_started = any(lock.handover_started for lock in elective_locks)

                    registered = conn.execute(
                        "SELECT * FROM dispatch_cancellations WHERE dispatch_id = ?",
                        (elective_dispatch,),
                    ).fetchone()
                    if registered is not None:
                        check = self.verify_cancellation(elective_dispatch)
                        voucher_complete = check.valid
                        voucher_sha = str(registered["voucher_sha256"])
                        voucher_note = check.diagnostic
                    elif cancellation_voucher is not None:
                        voucher_complete, voucher_sha, voucher_note = self._assess_presented_voucher(
                            cancellation_voucher, elective_dispatch, elective_order
                        )
                    else:
                        voucher_note = "VOUCHER_ABSENT"

                    if voucher_complete and not handover_started:
                        decision = DECISION_RECLAIM_ELECTIVE
                        rationale = "VOUCHER_VERIFIED_NO_HANDOVER"
                        reservation_lock_id = f"LCK-{uuid.uuid4().hex[:12].upper()}"
                        for lock in elective_locks:
                            conn.execute(
                                """
                                UPDATE tray_locks
                                SET status = ?, released_utc = ?, release_reason = ?, release_voucher_sha256 = ?
                                WHERE lock_id = ? AND status = ?
                                """,
                                (
                                    LOCK_STATUS_RECLAIMED,
                                    ruled_utc,
                                    f"EMERGENCY_RECLAIM:{ruling_id}",
                                    voucher_sha,
                                    lock.lock_id,
                                    LOCK_STATUS_LOCKED,
                                ),
                            )
                            reclaimed_lock_ids.append(lock.lock_id)
                        conn.execute(
                            """
                            INSERT INTO tray_locks
                            (lock_id, dispatch_id, order_id, tray_group, window_key, status,
                             handover_started, locked_utc, released_utc, release_reason, release_voucher_sha256)
                            VALUES (?, ?, ?, ?, ?, ?, 0, ?, NULL, ?, ?)
                            """,
                            (
                                reservation_lock_id,
                                f"{EMERGENCY_RESERVATION_PREFIX}{ruling_id}",
                                emergency_order,
                                group,
                                window,
                                LOCK_STATUS_LOCKED,
                                ruled_utc,
                                f"EMERGENCY_RESERVATION:{ruling_id}",
                                voucher_sha,
                            ),
                        )
                    else:
                        decision = DECISION_EMERGENCY_REPLAN
                        rationale = "HANDOVER_ALREADY_STARTED" if handover_started else "VOUCHER_INCOMPLETE"

            payload: dict[str, Any] = {
                "ruling_id": ruling_id,
                "emergency_order_id": emergency_order,
                "elective_dispatch_id": elective_dispatch,
                "elective_order_id": elective_order,
                "tray_group": group,
                "window_key": window,
                "pool_capacity": capacity,
                "pool_locked_before": locked_cnt,
                "voucher_complete": voucher_complete,
                "voucher_note": voucher_note,
                "handover_started": handover_started,
                "decision": decision,
                "rationale": rationale,
                "cancellation_voucher_sha256": voucher_sha,
                "reclaimed_lock_ids": reclaimed_lock_ids,
                "emergency_reservation_lock_id": reservation_lock_id,
                "ruled_utc": ruled_utc,
            }
            ruling_sha = canonical_sha256(payload)
            envelope = {
                "ruling_id": ruling_id,
                "emergency_order_id": emergency_order,
                "decision": decision,
                "ruling_sha256": ruling_sha,
                "ruled_utc": ruled_utc,
                "payload": payload,
            }
            ruling_file = self.export_dir / f"ruling_{window}_{emergency_order}_{ruling_id}.json"
            written_path = atomic_export_json(ruling_file, envelope)
            try:
                conn.execute(
                    """
                    INSERT INTO emergency_rulings
                    (ruling_id, emergency_order_id, elective_dispatch_id, elective_order_id,
                     tray_group, window_key, voucher_complete, handover_started,
                     decision, rationale, ruling_path, ruling_sha256, ruled_utc)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        ruling_id,
                        emergency_order,
                        elective_dispatch,
                        elective_order,
                        group,
                        window,
                        1 if voucher_complete else 0,
                        1 if handover_started else 0,
                        decision,
                        rationale,
                        str(written_path),
                        ruling_sha,
                        ruled_utc,
                    ),
                )
            except Exception:
                written_path.unlink(missing_ok=True)
                raise

        return EmergencyRuling(
            ruling_id=ruling_id,
            emergency_order_id=emergency_order,
            elective_dispatch_id=elective_dispatch,
            elective_order_id=elective_order,
            tray_group=group,
            window_key=window,
            voucher_complete=voucher_complete,
            handover_started=handover_started,
            decision=decision,
            rationale=rationale,
            ruling_path=str(written_path),
            ruling_sha256=ruling_sha,
            ruled_utc=ruled_utc,
        )

    def find_ruling(self, ruling_id: str) -> EmergencyRuling | None:
        """按裁定号查询急诊裁定记录。"""
        row = self.vault.fetch_one(
            "SELECT * FROM emergency_rulings WHERE ruling_id = ?",
            (ruling_id.strip(),),
        )
        if row is None:
            return None
        return EmergencyRuling(
            ruling_id=str(row["ruling_id"]),
            emergency_order_id=str(row["emergency_order_id"]),
            elective_dispatch_id=str(row["elective_dispatch_id"]),
            elective_order_id=str(row["elective_order_id"]),
            tray_group=str(row["tray_group"]),
            window_key=str(row["window_key"]),
            voucher_complete=bool(int(row["voucher_complete"])),
            handover_started=bool(int(row["handover_started"])),
            decision=str(row["decision"]),
            rationale=str(row["rationale"]),
            ruling_path=str(row["ruling_path"]),
            ruling_sha256=str(row["ruling_sha256"]),
            ruled_utc=str(row["ruled_utc"]),
        )

    def list_rulings(self, limit: int = 50) -> list[EmergencyRuling]:
        """按时间倒序列出近期急诊裁定。"""
        rows = self.vault.fetch_all(
            "SELECT ruling_id FROM emergency_rulings ORDER BY rowid DESC LIMIT ?",
            (max(1, int(limit)),),
        )
        rulings: list[EmergencyRuling] = []
        for row in rows:
            ruling = self.find_ruling(str(row["ruling_id"]))
            if ruling is not None:
                rulings.append(ruling)
        return rulings

    def verify_ruling(self, ruling_id: str) -> RulingVerification:
        """核验急诊裁定凭证文件存在、摘要一致且裁定结论与台账一致。"""
        ruling = self.find_ruling(ruling_id)
        if ruling is None:
            return RulingVerification(
                ruling_id=ruling_id,
                ruling_path="",
                valid=False,
                file_present=False,
                json_readable=False,
                sha256_matched=False,
                decision_matched=False,
                diagnostic="RULING_NOT_FOUND",
            )

        path = Path(ruling.ruling_path)
        if not path.is_file():
            return RulingVerification(
                ruling_id, ruling.ruling_path, False, False, False, False, False,
                "RULING_FILE_MISSING",
            )
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            return RulingVerification(
                ruling_id, ruling.ruling_path, False, True, False, False, False,
                f"RULING_CORRUPT_JSON:{exc}",
            )

        payload = doc.get("payload") if isinstance(doc, dict) else None
        if not isinstance(payload, dict):
            return RulingVerification(
                ruling_id, ruling.ruling_path, False, True, True, False, False,
                "RULING_MISSING_PAYLOAD",
            )
        sha_ok = canonical_sha256(payload) == ruling.ruling_sha256 and doc.get("ruling_sha256") == ruling.ruling_sha256
        decision_ok = str(doc.get("decision", "")) == ruling.decision and str(payload.get("decision", "")) == ruling.decision
        valid = sha_ok and decision_ok
        return RulingVerification(
            ruling_id=ruling_id,
            ruling_path=ruling.ruling_path,
            valid=valid,
            file_present=True,
            json_readable=True,
            sha256_matched=sha_ok,
            decision_matched=decision_ok,
            diagnostic="OK" if valid else "RULING_DIGEST_OR_DECISION_MISMATCH",
        )
