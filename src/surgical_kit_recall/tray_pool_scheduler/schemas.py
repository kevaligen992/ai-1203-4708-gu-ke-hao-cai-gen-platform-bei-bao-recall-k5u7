"""M8 复用托盘档期调度、撤单释盘与急诊裁定的数据契约定义。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

# 托盘锁状态机
LOCK_STATUS_LOCKED = "LOCKED"  # 已锁台占用档期名额
LOCK_STATUS_RELEASED = "RELEASED"  # 术前撤单正常释盘，名额回归排台
LOCK_STATUS_RECLAIMED = "RECLAIMED"  # 急诊裁定收回择期占用

# 急诊裁定结论
DECISION_DIRECT_ASSIGN = "DIRECT_ASSIGN"  # 档期尚有空闲名额，急诊直接排台
DECISION_RECLAIM_ELECTIVE = "RECLAIM_ELECTIVE"  # 收回择期占用并预留急诊名额
DECISION_EMERGENCY_REPLAN = "EMERGENCY_REPLAN"  # 急诊改配（不动择期占用）

# 急诊预留锁的占位配包号前缀，急诊正式发包时按单号收养改挂
EMERGENCY_RESERVATION_PREFIX = "EMGRES-"


@dataclass(frozen=True)
class TrayLockEntry:
    """同一灭菌周转窗内单套复用托盘的占用/释放台账记录。"""

    lock_id: str
    dispatch_id: str
    order_id: str
    tray_group: str
    window_key: str
    status: str
    handover_started: bool
    locked_utc: str
    released_utc: str | None
    release_reason: str
    release_voucher_sha256: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "lock_id": self.lock_id,
            "dispatch_id": self.dispatch_id,
            "order_id": self.order_id,
            "tray_group": self.tray_group,
            "window_key": self.window_key,
            "status": self.status,
            "handover_started": self.handover_started,
            "locked_utc": self.locked_utc,
            "released_utc": self.released_utc,
            "release_reason": self.release_reason,
            "release_voucher_sha256": self.release_voucher_sha256,
        }


@dataclass(frozen=True)
class TrayPoolWindowStatus:
    """单个灭菌周转窗 × 托盘组的档期快照：可周转套数、占用与可用名额。"""

    tray_group: str
    window_key: str
    capacity: int
    locked_count: int
    available_count: int
    locks: tuple[TrayLockEntry, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "tray_group": self.tray_group,
            "window_key": self.window_key,
            "capacity": self.capacity,
            "locked_count": self.locked_count,
            "available_count": self.available_count,
            "locks": [lock.to_dict() for lock in self.locks],
        }


@dataclass(frozen=True)
class CancellationVoucher:
    """术前撤单释盘凭证：原配包凭证原样留存，撤单事实独立落证并标释放态。"""

    cancel_id: str
    dispatch_id: str
    order_id: str
    reason: str
    cancelled_by: str
    cancelled_utc: str
    voucher_path: str
    voucher_sha256: str
    released_locks: tuple[TrayLockEntry, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "cancel_id": self.cancel_id,
            "dispatch_id": self.dispatch_id,
            "order_id": self.order_id,
            "reason": self.reason,
            "cancelled_by": self.cancelled_by,
            "cancelled_utc": self.cancelled_utc,
            "voucher_path": self.voucher_path,
            "voucher_sha256": self.voucher_sha256,
            "released_locks": [lock.to_dict() for lock in self.released_locks],
        }


@dataclass(frozen=True)
class CancellationVerification:
    """撤单凭证完整性核验结果（急诊裁定据此判断撤单凭证是否完整）。"""

    cancel_id: str
    dispatch_id: str
    voucher_path: str
    valid: bool
    file_present: bool
    json_readable: bool
    sha256_matched: bool
    dispatch_matched: bool
    diagnostic: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "cancel_id": self.cancel_id,
            "dispatch_id": self.dispatch_id,
            "voucher_path": self.voucher_path,
            "valid": self.valid,
            "file_present": self.file_present,
            "json_readable": self.json_readable,
            "sha256_matched": self.sha256_matched,
            "dispatch_matched": self.dispatch_matched,
            "diagnostic": self.diagnostic,
        }


@dataclass(frozen=True)
class EmergencyRuling:
    """急诊开台前托盘争用裁定记录，结论与证据链可独立核验。"""

    ruling_id: str
    emergency_order_id: str
    elective_dispatch_id: str
    elective_order_id: str
    tray_group: str
    window_key: str
    voucher_complete: bool
    handover_started: bool
    decision: str
    rationale: str
    ruling_path: str
    ruling_sha256: str
    ruled_utc: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "ruling_id": self.ruling_id,
            "emergency_order_id": self.emergency_order_id,
            "elective_dispatch_id": self.elective_dispatch_id,
            "elective_order_id": self.elective_order_id,
            "tray_group": self.tray_group,
            "window_key": self.window_key,
            "voucher_complete": self.voucher_complete,
            "handover_started": self.handover_started,
            "decision": self.decision,
            "rationale": self.rationale,
            "ruling_path": self.ruling_path,
            "ruling_sha256": self.ruling_sha256,
            "ruled_utc": self.ruled_utc,
        }


@dataclass(frozen=True)
class RulingVerification:
    """急诊裁定凭证的防篡改核验结果。"""

    ruling_id: str
    ruling_path: str
    valid: bool
    file_present: bool
    json_readable: bool
    sha256_matched: bool
    decision_matched: bool
    diagnostic: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "ruling_id": self.ruling_id,
            "ruling_path": self.ruling_path,
            "valid": self.valid,
            "file_present": self.file_present,
            "json_readable": self.json_readable,
            "sha256_matched": self.sha256_matched,
            "decision_matched": self.decision_matched,
            "diagnostic": self.diagnostic,
        }
