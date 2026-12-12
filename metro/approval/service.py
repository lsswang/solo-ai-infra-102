"""牵引送电审批裁决服务。

裁决只依据三类事实，且优先级固定（高优先级先判）：

1. **上游录波故障**：最新（或指定版次）录波出现短路尖峰
   （峰值电流 ≥ ``PEAK_FAULT_A``）或绝缘骤降（< ``INSULATION_MIN_MOHM``）
   → ``FAULT_LOCK`` 故障闭锁，审批意见即刻由准许切换为闭锁；
2. **本地检修挂牌接地锁已合** → ``GROUND_LOCKED`` 检修接地闭锁；
3. **所属片区送电配额已用尽**（已用 ≥ 总额）→ ``QUOTA_DEFER`` 暂缓送电；
4. 以上皆无 → ``APPROVED`` 准许送电。

隔壁馈线在自己的锁态/配额上下文里独立裁决，互不株连。

出票 :func:`issue_ticket` 把裁决所依据的**版号与全部状态值**快照进
``tickets`` 表；之后上游翻盘、锁态/配额变化都不影响已签出旧票，
且数据库触发器禁止改删。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .db import ApprovalDB

# ---- 判定阈值（牵引变电所保守整定，可按现场整定单覆盖） -------------------

PEAK_FAULT_A: float = 1500.0          # 馈线短路尖峰阈值（A）
INSULATION_MIN_MOHM: float = 1.0      # 绝缘电阻下限（MΩ），低于即骤降故障

APPROVED = "APPROVED"
FAULT_LOCK = "FAULT_LOCK"
GROUND_LOCKED = "GROUND_LOCKED"
QUOTA_DEFER = "QUOTA_DEFER"
NO_RECORD = "NO_RECORD"

DECISION_CN: dict[str, str] = {
    APPROVED: "准许送电",
    FAULT_LOCK: "故障闭锁",
    GROUND_LOCKED: "检修接地闭锁",
    QUOTA_DEFER: "配额暂缓送电",
    NO_RECORD: "无录波不予送电",
}

# 审批台对外的状态灯（便于 CLI / 报告渲染）
BLOCKING_DECISIONS = {FAULT_LOCK, GROUND_LOCKED, QUOTA_DEFER, NO_RECORD}


@dataclass(frozen=True, slots=True)
class Ruling:
    feeder_id: str
    decision: str
    decision_cn: str
    reasons: tuple[str, ...]
    recording_id: int | None
    version: int | None
    peak_current_a: float | None
    insulation_mohm: float | None
    ground_locked: bool
    lock_no: str | None
    area_id: str | None
    area_name: str | None
    quota_total_kw: float | None
    quota_used_kw: float | None

    @property
    def approved(self) -> bool:
        return self.decision == APPROVED

    def one_line(self) -> str:
        return f"{self.feeder_id} -> {self.decision_cn}（{self.decision}）：" + "；".join(
            self.reasons
        )

    def to_ticket_snapshot(self, ticket_no: str) -> dict[str, Any]:
        return {
            "ticket_no": ticket_no,
            "feeder_id": self.feeder_id,
            "recording_id": self.recording_id,
            "version": self.version if self.version is not None else -1,
            "peak_current_a": self.peak_current_a if self.peak_current_a is not None else -1.0,
            "insulation_mohm": self.insulation_mohm if self.insulation_mohm is not None else -1.0,
            "ground_locked": 1 if self.ground_locked else 0,
            "area_id": self.area_id,
            "quota_total_kw": self.quota_total_kw,
            "quota_used_kw": self.quota_used_kw,
            "decision": self.decision,
            "reason": "；".join(self.reasons),
        }


def evaluate(
    db: ApprovalDB,
    feeder_id: str,
    *,
    recording: Any | None = None,
    peak_fault_a: float = PEAK_FAULT_A,
    insulation_min_mohm: float = INSULATION_MIN_MOHM,
) -> Ruling:
    """对单一馈线做一次多场景核查。

    ``recording`` 可传入指定录波行（例如回读某个旧版次录波做复核）；
    默认取该馈线最新一条上游录波。
    """
    rec = recording if recording is not None else db.latest_recording(feeder_id)
    lock = db.get_ground_lock(feeder_id)
    ctx = db.feeder_context(feeder_id)

    ground_locked = bool(lock and lock["locked"])
    lock_no = lock["lock_no"] if lock is not None else None
    area_id = ctx["area_id"] if ctx is not None else None
    area_name = ctx["area_name"] if ctx is not None else None
    quota_total = float(ctx["quota_total_kw"]) if ctx is not None else None
    quota_used = float(ctx["quota_used_kw"]) if ctx is not None else None

    if rec is None:
        return Ruling(
            feeder_id=feeder_id,
            decision=NO_RECORD,
            decision_cn=DECISION_CN[NO_RECORD],
            reasons=("上游无录波，安全侧闭锁",),
            recording_id=None, version=None, peak_current_a=None,
            insulation_mohm=None, ground_locked=ground_locked, lock_no=lock_no,
            area_id=area_id, area_name=area_name,
            quota_total_kw=quota_total, quota_used_kw=quota_used,
        )

    peak = float(rec["peak_current_a"])
    insulation = float(rec["insulation_mohm"])
    version = int(rec["version"])
    rec_id = int(rec["id"])

    # 1) 上游录波安全红线：短路尖峰 / 绝缘骤降
    fault_reasons: list[str] = []
    if peak >= peak_fault_a:
        fault_reasons.append(
            f"新版/上游录波 v{version} 捕获短路尖峰 {peak:.0f}A "
            f"≥ 整定阈值 {peak_fault_a:.0f}A"
        )
    if insulation < insulation_min_mohm:
        fault_reasons.append(
            f"绝缘阻值骤降至 {insulation:.2f}MΩ "
            f"< 下限 {insulation_min_mohm:.1f}MΩ"
        )
    if fault_reasons:
        return Ruling(
            feeder_id=feeder_id, decision=FAULT_LOCK,
            decision_cn=DECISION_CN[FAULT_LOCK], reasons=tuple(fault_reasons),
            recording_id=rec_id, version=version, peak_current_a=peak,
            insulation_mohm=insulation, ground_locked=ground_locked,
            lock_no=lock_no, area_id=area_id, area_name=area_name,
            quota_total_kw=quota_total, quota_used_kw=quota_used,
        )

    # 2) 本地检修挂牌接地锁（即使上游是正常旧版录波也必须闭锁）
    if ground_locked:
        return Ruling(
            feeder_id=feeder_id, decision=GROUND_LOCKED,
            decision_cn=DECISION_CN[GROUND_LOCKED],
            reasons=(f"检修挂牌接地锁已闭合（锁具 {lock_no or '未编号'}），禁止送电",),
            recording_id=rec_id, version=version, peak_current_a=peak,
            insulation_mohm=insulation, ground_locked=True, lock_no=lock_no,
            area_id=area_id, area_name=area_name,
            quota_total_kw=quota_total, quota_used_kw=quota_used,
        )

    # 3) 片区配额用尽 -> 暂缓（不是故障，容量约束）
    if ctx is not None and quota_used + 1e-9 >= quota_total:
        return Ruling(
            feeder_id=feeder_id, decision=QUOTA_DEFER,
            decision_cn=DECISION_CN[QUOTA_DEFER],
            reasons=(
                f"所属片区 {area_name}（{area_id}）送电配额已用尽 "
                f"{quota_used:.0f}/{quota_total:.0f} kW，暂缓送电",
            ),
            recording_id=rec_id, version=version, peak_current_a=peak,
            insulation_mohm=insulation, ground_locked=False, lock_no=lock_no,
            area_id=area_id, area_name=area_name,
            quota_total_kw=quota_total, quota_used_kw=quota_used,
        )

    # 4) 全部正常
    quota_txt = (
        f"片区配额 {quota_used:.0f}/{quota_total:.0f} kW 充裕"
        if ctx is not None
        else "未配置片区配额"
    )
    return Ruling(
        feeder_id=feeder_id, decision=APPROVED,
        decision_cn=DECISION_CN[APPROVED],
        reasons=(
            f"上游录波 v{version} 正常（峰值 {peak:.0f}A，绝缘 {insulation:.1f}MΩ）；"
            f"接地锁未合；{quota_txt}",
        ),
        recording_id=rec_id, version=version, peak_current_a=peak,
        insulation_mohm=insulation, ground_locked=False, lock_no=lock_no,
        area_id=area_id, area_name=area_name,
        quota_total_kw=quota_total, quota_used_kw=quota_used,
    )


def issue_ticket(
    db: ApprovalDB,
    ticket_no: str,
    feeder_id: str,
    *,
    recording_id: int | None = None,
) -> dict[str, Any]:
    """按当前事实裁决并签出操作票；票内永久固化出票时刻版号与结果快照。"""
    if db.get_ticket(ticket_no) is not None:
        raise ValueError(f"操作票号已存在，票号不可复用: {ticket_no}")
    recording = (
        db.get_recording(recording_id) if recording_id is not None
        else db.latest_recording(feeder_id)
    )
    ruling = evaluate(db, feeder_id, recording=recording)
    snapshot = ruling.to_ticket_snapshot(ticket_no)
    db.insert_ticket(snapshot)
    return dict(db.get_ticket(ticket_no))  # type: ignore[arg-type]


def ticket_as_dict(row) -> dict[str, Any]:
    return dict(row)
