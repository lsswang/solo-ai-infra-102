"""牵引送电审批台命令行::

    python3 -m metro.approval.cli init   --db runtime/approval.db [--demo]
    python3 -m metro.approval.cli ingest  --db ... --feeder F01 --version 2 \
        --peak 6400 --insulation 30.2 --seq 2001
    python3 -m metro.approval.cli lock   --db ... --feeder F01 --on --lock-no G-F01-07
    python3 -m metro.approval.cli quota  --db ... --area AREA_A --consume 5000
    python3 -m metro.approval.cli eval   --db ... --feeder F01
    python3 -m metro.approval.cli issue  --db ... --ticket OP-0001 --feeder F01
    python3 -m metro.approval.cli ticket --db ... --no OP-0001
    python3 -m metro.approval.cli tickets --db ...
    python3 -m metro.approval.cli demo    --db runtime/approval_demo.db
"""

from __future__ import annotations

import argparse
import json
import sys

from .db import ApprovalDB
from .seed import (
    AREA_A,
    AREA_B,
    FEEDER_F1,
    FEEDER_F2,
    NEW_INSULATION_DROP,
    NEW_SHORT,
    OLD_NORMAL,
    seed_topology,
    ingest_waveform,
)
from .service import evaluate, issue_ticket, DECISION_CN


def _print_ruling(r) -> None:
    print(f"[{r.feeder_id}] {r.decision_cn} ({r.decision})")
    for why in r.reasons:
        print(f"    - {why}")
    print(
        f"    快照: 录波v{r.version} 峰值{r.peak_current_a}A "
        f"绝缘{r.insulation_mohm}MΩ 接地锁={int(r.ground_locked)} "
        f"片区={r.area_id} 配额={r.quota_used_kw}/{r.quota_total_kw}kW"
    )


def cmd_init(args) -> int:
    db = ApprovalDB(args.db)
    if args.demo:
        seed_topology(db)
        ingest_waveform(db, FEEDER_F1, OLD_NORMAL, station=1)
        print(f"已初始化演示库: {args.db}")
        print("拓扑: F01->AREA_A(旧版正常录波) F02->AREA_B(正常)；接地锁均分")
    else:
        print(f"已初始化空库: {args.db}，表: {', '.join(db.table_names())}")
    db.close()
    return 0


def cmd_ingest(args) -> int:
    with ApprovalDB(args.db) as db:
        rid = db.insert_recording(
            feeder_id=args.feeder, version=args.version,
            peak_current_a=args.peak, insulation_mohm=args.insulation,
            seq=args.seq, station_id=args.station,
        )
        print(f"已写入录波 id={rid} feeder={args.feeder} v{args.version} "
              f"peak={args.peak}A insulation={args.insulation}MΩ")
    return 0


def cmd_lock(args) -> int:
    with ApprovalDB(args.db) as db:
        db.set_ground_lock(args.feeder, args.on, args.lock_no)
        print(f"馈线 {args.feeder} 检修接地锁 -> {'闭合挂牌' if args.on else '分闸解锁'}"
              f"（锁具 {args.lock_no or '未指定'}）")
    return 0


def cmd_quota(args) -> int:
    with ApprovalDB(args.db) as db:
        if args.set_used is not None:
            used = db.set_quota_used(args.area, args.set_used)
        else:
            used = db.consume_quota(args.area, args.consume or 0.0)
        area = db.get_area(args.area)
        print(f"片区 {args.area} 配额已用 {used:.1f}/{area['quota_total_kw']:.1f} kW")
    return 0


def cmd_eval(args) -> int:
    with ApprovalDB(args.db) as db:
        rec = db.get_recording(args.recording_id) if args.recording_id else None
        ruling = evaluate(db, args.feeder, recording=rec)
        _print_ruling(ruling)
        return 0 if ruling.approved else 2  # 2 = 存在闭锁/暂缓，便于脚本判断


def cmd_issue(args) -> int:
    with ApprovalDB(args.db) as db:
        ticket = issue_ticket(db, args.ticket, args.feeder,
                              recording_id=args.recording_id)
        print(f"操作票 {ticket['ticket_no']} 已签出: {ticket['feeder_id']} "
              f"v{ticket['version']} -> {ticket['decision']}（{DECISION_CN[ticket['decision']]}）")
        print(f"    依据: {ticket['reason']}")
    return 0


def cmd_ticket(args) -> int:
    with ApprovalDB(args.db) as db:
        row = db.get_ticket(args.no)
        if row is None:
            print(f"未找到操作票: {args.no}", file=sys.stderr)
            return 1
        print(json.dumps(dict(row), ensure_ascii=False, indent=2))
    return 0


def cmd_tickets(args) -> int:
    with ApprovalDB(args.db) as db:
        rows = db.list_tickets()
        if not rows:
            print("（暂无操作票）")
        for r in rows:
            print(f"{r['ticket_no']}  {r['feeder_id']}  v{r['version']}  "
                  f"{r['decision']:<13}  {r['issued_at']}  {r['reason']}")
    return 0


def cmd_demo(args) -> int:
    """一键跑完整多场景裁决剧本并打印（不做断言；断言在 acceptance.py）。"""
    import os
    if os.path.exists(args.db):
        os.remove(args.db)
    db = ApprovalDB(args.db)
    seed_topology(db)
    rid_old = ingest_waveform(db, FEEDER_F1, OLD_NORMAL)
    t1 = issue_ticket(db, "OP-DEMO-0001", FEEDER_F1, recording_id=rid_old)
    print("== 场景0：F01 旧版正常 -> 出票 ==")
    _print_ruling(evaluate(db, FEEDER_F1))
    print(f"   票 {t1['ticket_no']} 固化 v{t1['version']} {t1['decision']}\n")

    rid_short = ingest_waveform(db, FEEDER_F1, NEW_SHORT)
    print("== 场景1：上游新版短路尖峰翻盘 ==")
    _print_ruling(evaluate(db, FEEDER_F1))
    t2 = issue_ticket(db, "OP-DEMO-0002", FEEDER_F1, recording_id=rid_short)
    print(f"   票 {t2['ticket_no']} -> {t2['decision']}\n")

    rid_ins = ingest_waveform(db, FEEDER_F1, NEW_INSULATION_DROP)
    print("== 场景2：绝缘骤降 ==")
    _print_ruling(evaluate(db, FEEDER_F1))
    print()

    db.set_ground_lock(FEEDER_F1, True, "G-F01-07")
    print("== 场景3：维持正常录波(回退旧版复核) + 本地单合接地锁 ==")
    _print_ruling(evaluate(db, FEEDER_F1, recording=db.get_recording(rid_old)))
    t3 = issue_ticket(db, "OP-DEMO-0003", FEEDER_F1, recording_id=rid_old)
    print(f"   票 {t3['ticket_no']} -> {t3['decision']}\n")

    db.set_ground_lock(FEEDER_F1, False)
    db.set_quota_used(AREA_A, 12000.0)
    print("== 场景4：耗空甲片区配额（录波仍为旧版正常） ==")
    _print_ruling(evaluate(db, FEEDER_F1, recording=db.get_recording(rid_old)))
    t4 = issue_ticket(db, "OP-DEMO-0004", FEEDER_F1, recording_id=rid_old)
    print(f"   票 {t4['ticket_no']} -> {t4['decision']}\n")

    print("== 对照：隔壁 F02 无锁且乙片区配额充裕 ==")
    _print_ruling(evaluate(db, FEEDER_F2))
    t5 = issue_ticket(db, "OP-DEMO-0005", FEEDER_F2)
    print(f"   票 {t5['ticket_no']} -> {t5['decision']}\n")

    print("== 旧票按号回读（上游当前已是短路故障，旧票结果不变） ==")
    for no in ("OP-DEMO-0001", "OP-DEMO-0003", "OP-DEMO-0004", "OP-DEMO-0005"):
        row = db.get_ticket(no)
        print(f"   {no}: F={row['feeder_id']} v{row['version']} "
              f"peak={row['peak_current_a']} ins={row['insulation_mohm']} "
              f"lock={row['ground_locked']} decision={row['decision']}")
    db.close()
    print(f"\n演示库已保存: {args.db}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="metro.approval.cli", description="牵引送电审批台")
    sub = p.add_subparsers(dest="cmd", required=True)

    q = sub.add_parser("init", help="初始化本地 SQLite 审批库")
    q.add_argument("--db", default="runtime/approval.db")
    q.add_argument("--demo", action="store_true")
    q.set_defaults(func=cmd_init)

    q = sub.add_parser("ingest", help="写入一条上游录波摘要")
    q.add_argument("--db", default="runtime/approval.db")
    q.add_argument("--feeder", required=True)
    q.add_argument("--version", type=int, default=2)
    q.add_argument("--peak", type=float, required=True)
    q.add_argument("--insulation", type=float, required=True)
    q.add_argument("--seq", type=int)
    q.add_argument("--station", type=int)
    q.set_defaults(func=cmd_ingest)

    q = sub.add_parser("lock", help="合/分检修接地锁")
    q.add_argument("--db", default="runtime/approval.db")
    q.add_argument("--feeder", required=True)
    g = q.add_mutually_exclusive_group(required=True)
    g.add_argument("--on", action="store_true", help="闭合挂牌接地锁")
    g.add_argument("--off", action="store_true", help="分闸解锁")
    q.add_argument("--lock-no", default=None)
    q.set_defaults(func=lambda a: cmd_lock(a))

    q = sub.add_parser("quota", help="调整片区配额占用")
    q.add_argument("--db", default="runtime/approval.db")
    q.add_argument("--area", required=True)
    q.add_argument("--consume", type=float, default=0.0)
    q.add_argument("--set-used", type=float)
    q.set_defaults(func=cmd_quota)

    q = sub.add_parser("eval", help="裁决单一馈线当前状态")
    q.add_argument("--db", default="runtime/approval.db")
    q.add_argument("--feeder", required=True)
    q.add_argument("--recording-id", type=int)
    q.set_defaults(func=cmd_eval)

    q = sub.add_parser("issue", help="签出操作票（快照）")
    q.add_argument("--db", default="runtime/approval.db")
    q.add_argument("--ticket", required=True)
    q.add_argument("--feeder", required=True)
    q.add_argument("--recording-id", type=int)
    q.set_defaults(func=cmd_issue)

    q = sub.add_parser("ticket", help="按票号回读旧票")
    q.add_argument("--db", default="runtime/approval.db")
    q.add_argument("--no", required=True)
    q.set_defaults(func=cmd_ticket)

    q = sub.add_parser("tickets", help="列出全部操作票")
    q.add_argument("--db", default="runtime/approval.db")
    q.set_defaults(func=cmd_tickets)

    q = sub.add_parser("demo", help="一键跑完整多场景剧本")
    q.add_argument("--db", default="runtime/approval_demo.db")
    q.set_defaults(func=cmd_demo)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.cmd == "lock":
        args.on = bool(args.on)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
