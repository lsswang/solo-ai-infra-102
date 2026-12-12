"""审批台演示/验收场景种子与「录波帧 -> 解码摘要 -> 入库」端到端辅助。"""

from __future__ import annotations

import hashlib

from ..decoder_fast import FastFrameDecoder
from ..protocol import VERSION_CURRENT, VERSION_LEGACY, build_frame
from ..waveform import build_waveform_payload, summarize_payload
from .db import ApprovalDB

# ---- 标准场景拓扑 ---------------------------------------------------------

AREA_A = "AREA_A"  # 甲供电片区（F01 所属，配额可被耗空）
AREA_A_NAME = "甲片区（牵引 I 段）"
AREA_B = "AREA_B"  # 乙供电片区（F02 隔壁馈线，配额充裕）
AREA_B_NAME = "乙片区（牵引 II 段）"

FEEDER_F1 = "F01"  # 受核查的单一牵引馈线
FEEDER_F2 = "F02"  # 隔壁对照馈线

# 正常旧版录波：峰值 780A、绝缘 28.5MΩ
OLD_NORMAL = dict(
    version=VERSION_LEGACY, seq=1001, peak=780.0, insulation=28.5, n=128
)
# 新版短路尖峰：峰值 6400A
NEW_SHORT = dict(
    version=VERSION_CURRENT, seq=2001, peak=6400.0, insulation=30.2, n=128
)
# 新版绝缘骤降：电流正常但绝缘 0.42MΩ
NEW_INSULATION_DROP = dict(
    version=VERSION_CURRENT, seq=2002, peak=820.0, insulation=0.42, n=128
)
# 隔壁馈线正常新版
NEIGHBOR_NORMAL = dict(
    version=VERSION_CURRENT, seq=3001, peak=760.0, insulation=31.0, n=128
)


def seed_topology(db: ApprovalDB, *, area_a_quota=12000.0, area_a_used=4200.0,
                  area_b_quota=12000.0, area_b_used=2600.0) -> None:
    """建立片区、馈线归属、接地锁（默认全分）与隔壁 F02 正常录波。

    F01 的录波由验收脚本按场景阶段动态写入（旧版正常 -> 新版翻盘），
    以便精确演示审批意见的即时切换。
    """
    db.upsert_area(AREA_A, AREA_A_NAME, area_a_quota, area_a_used)
    db.upsert_area(AREA_B, AREA_B_NAME, area_b_quota, area_b_used)
    db.assign_feeder_area(FEEDER_F1, AREA_A)
    db.assign_feeder_area(FEEDER_F2, AREA_B)
    db.set_ground_lock(FEEDER_F1, False)
    db.set_ground_lock(FEEDER_F2, False, lock_no="G-F02-00")
    # 隔壁对照馈线始终正常
    ingest_waveform(db, FEEDER_F2, NEIGHBOR_NORMAL, station=2)


def build_scenario_wire(spec: dict, station: int = 1) -> bytes:
    """把场景指标编码成一帧真实协议波形帧（含波形体前缀与采样）。"""
    payload = build_waveform_payload(
        peak_current_a=spec["peak"],
        insulation_mohm=spec["insulation"],
        n_samples=spec["n"],
    )
    return build_frame(
        version=spec["version"],
        flags=0,
        station=station,
        seq=spec["seq"],
        payload=payload,
    )


def ingest_waveform(
    db: ApprovalDB,
    feeder_id: str,
    spec: dict,
    *,
    station: int = 1,
    decoder: FastFrameDecoder | None = None,
) -> int:
    """构造场景帧 -> 走真实解包器 -> 解析波形摘要 -> 写入本地库。

    返回 recordings 行 id。这条链路保证审批台读到的确实是
    「上游录波解码出的峰值电流与绝缘阻值」。
    """
    wire = build_scenario_wire(spec, station=station)
    dec = decoder or FastFrameDecoder()
    frames = dec.feed(wire) + dec.flush()
    if len(frames) != 1:
        raise RuntimeError(f"场景帧解包异常: got {len(frames)} frames, events={dec.events}")
    summary = summarize_payload(frames[0].payload)
    if abs(summary.peak_current_a - spec["peak"]) > max(2.0, spec["peak"] * 0.02):
        raise RuntimeError(
            f"峰值还原偏差过大: {summary.peak_current_a} vs {spec['peak']}"
        )
    sha = hashlib.sha256(wire).hexdigest()
    return db.insert_recording(
        feeder_id=feeder_id,
        version=frames[0].version,
        peak_current_a=summary.peak_current_a,
        insulation_mohm=summary.insulation_mohm,
        station_id=frames[0].station,
        seq=frames[0].seq,
        sample_count=summary.sample_count,
        payload_sha256=sha,
    )
