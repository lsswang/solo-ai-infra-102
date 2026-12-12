#!/usr/bin/env python3
"""地铁牵引录波抗伪同步解包器 + 牵引送电审批台 —— 三项独立红线总验收。

运行：``python3 acceptance.py``（退出码 0 = 三条红线全部通过）。

红线 1：空包 / 逐字节滴流 / 360+ 随机切口 / 载荷伪魔数免疫 /
        坏头单字节步进重同步（含对抗性内嵌合法帧）/ 重叠续传，
        两条解包路线与整块直解逐字节一致；并再现旧魔数盲切撕毁半数帧事故。
红线 2：审批台上游短路翻盘、绝缘骤降、回读过时版本、本地单合接地锁、
        耗空片区配额、隔壁馈线对照、旧票按号回读且数据库层只读。
红线 3：子进程跑 35000 帧基准，单核 < 600ms、内存高点 < 128MiB、
        寻头/CRC 耗时拆分、三路径产物摘要一致。

产物：``runtime/acceptance_result.json`` 与 ``runtime/ACCEPTANCE_REPORT.md``。
"""

from __future__ import annotations

import json
import os
import random
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from metro.approval.db import ApprovalDB  # noqa: E402
from metro.approval.seed import (  # noqa: E402
    AREA_A,
    AREA_B,
    FEEDER_F1,
    FEEDER_F2,
    NEW_INSULATION_DROP,
    NEW_SHORT,
    OLD_NORMAL,
    ingest_waveform,
    seed_topology,
)
from metro.approval.service import (  # noqa: E402
    APPROVED,
    FAULT_LOCK,
    GROUND_LOCKED,
    QUOTA_DEFER,
    evaluate,
    issue_ticket,
)
from metro.corpus import (  # noqa: E402
    build_accident_corpus,
    build_correct_corpus,
    fixed_chunks,
    overlap_feeds,
    random_cut_chunks,
    make_payload,
    WireBuilder,
)
from metro.decoder_fast import FastFrameDecoder, decode_block  # noqa: E402
from metro.decoder_pipeline import IncrementalCrcDecoder  # noqa: E402
from metro.naive import blind_trust_length_decode, reproduce_accident  # noqa: E402
from metro.protocol import MAGIC, pack_header, build_frame  # noqa: E402
from metro.resumable import OverlapSession  # noqa: E402

RUNTIME = ROOT / "runtime"
RUNTIME.mkdir(exist_ok=True)


# ---------------------------------------------------------------------------
# 验收记录器
# ---------------------------------------------------------------------------


class Acceptance:
    def __init__(self) -> None:
        self.checks: list[dict] = []
        self.md: list[str] = []
        self.metrics: dict = {"redline1": {}, "redline2": {}, "redline3": {}}
        self.t0 = time.perf_counter()
        self.md.append("# 地铁牵引录波解包器与送电审批台 · 三项红线验收报告\n")
        self.md.append(f"- 生成时间：{time.strftime('%Y-%m-%d %H:%M:%S')}")
        self.md.append(f"- Python：{sys.version.split()[0]}；平台：{sys.platform}")
        self.md.append("")

    def section(self, title: str) -> None:
        line = f"\n## {title}\n"
        print("\n" + "=" * 78)
        print(title)
        print("=" * 78)
        self.md.append(line)

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        mark = "PASS" if ok else "FAIL"
        print(f"  [{mark}] {name}" + (f" — {detail}" if detail else ""))
        self.md.append(f"- [{mark}] **{name}**" + (f"：{detail}" if detail else ""))
        return bool(ok)

    def md_table(self, headers: list[str], rows: list[list]) -> None:
        self.md.append("")
        self.md.append("| " + " | ".join(headers) + " |")
        self.md.append("| " + " | ".join(["---"] * len(headers)) + " |")
        for row in rows:
            self.md.append("| " + " | ".join(str(x) for x in row) + " |")
        self.md.append("")

    def verdict(self) -> bool:
        passed = sum(1 for c in self.checks if c["ok"])
        total = len(self.checks)
        elapsed = time.perf_counter() - self.t0
        all_ok = all(c["ok"] for c in self.checks)
        self.md.append("\n## 最终裁决\n")
        self.md.append(
            f"- 检查项：{passed}/{total} 通过；验收脚本总耗时 {elapsed:.2f}s"
        )
        self.md.append(f"- **三条独立红线：{'全部通过 ✅' if all_ok else '存在失败 ❌'}**")
        (RUNTIME / "acceptance_result.json").write_text(
            json.dumps(
                {
                    "all_pass": all_ok,
                    "passed": passed,
                    "total": total,
                    "elapsed_s": round(elapsed, 3),
                    "checks": self.checks,
                    "metrics": self.metrics,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        (RUNTIME / "ACCEPTANCE_REPORT.md").write_text(
            "\n".join(self.md), encoding="utf-8"
        )
        print("\n" + "#" * 78)
        print(
            f"验收结束：{passed}/{total} 项通过；"
            f"{'三条红线全部 PASS' if all_ok else '存在 FAIL，请查看 runtime/ACCEPTANCE_REPORT.md'}"
        )
        print(f"报告：{RUNTIME / 'ACCEPTANCE_REPORT.md'}")
        return all_ok


def records(frames) -> list[tuple]:
    return [
        (f.version, f.flags, f.station, f.seq, bytes(f.payload)) for f in frames
    ]


def specs_records(corpus) -> list[tuple]:
    return [s.record() for s in corpus.specs]


def feed_all_chunks(decoder, chunks) -> list:
    out: list = []
    for ch in chunks:
        out.extend(decoder.feed(ch))
    decoder.flush()
    return out


# ---------------------------------------------------------------------------
# 红线 1：抗伪同步解包一致性 + 事故再现
# ---------------------------------------------------------------------------


def run_redline_1(acc: Acceptance) -> None:
    acc.section("红线 1 · 抗伪同步头二进制流式解包（一致性 / 重同步 / 事故再现）")
    r1 = acc.metrics["redline1"]

    # ---- 1.0 空包 / 零长哑帧 ---------------------------------------------
    empty_batch = decode_block(b"")
    acc.check(
        "空字节块整块直解返回 0 帧 0 事件",
        len(empty_batch.frames) == 0 and len(empty_batch.events) == 0,
        f"frames={len(empty_batch.frames)} events={len(empty_batch.events)}",
    )
    acc.check(
        "两条流式解包器 feed(b'') 零产出且不报错",
        FastFrameDecoder().feed(b"") == []
        and IncrementalCrcDecoder().feed(b"") == [],
    )
    zero_wire = b"".join(
        build_frame(version=1, station=7, seq=i, payload=b"") for i in range(7)
    )
    zf = FastFrameDecoder().feed(zero_wire)
    zp = IncrementalCrcDecoder().feed(zero_wire)
    zref = decode_block(zero_wire).frames
    acc.check(
        "零长载荷哑帧（length=0）三路均解出 7 帧且载荷为空",
        len(zf) == len(zp) == len(zref) == 7
        and all(f.payload_bytes() == b"" for f in zf + zp + zref),
        f"fast={len(zf)} pipeline={len(zp)} batch={len(zref)}",
    )

    # ---- 1.1 主语料 + 全喂法矩阵，全部对齐 ground truth --------------------
    corpus = build_correct_corpus(n=1200, seed=20261211)
    stream = corpus.stream
    truth = specs_records(corpus)
    r1["corpus"] = {
        "frames": corpus.n_frames,
        "wire_bytes": len(stream),
        "pseudo_magic_frames": corpus.n_pseudo_magic_frames,
        "pseudo_magic_occurrences": corpus.pseudo_magic_occurrences,
        "bad_events": len(corpus.bad_events),
    }
    print(
        f"  主语料：{corpus.n_frames} 合法帧 / {len(stream)} 字节 / "
        f"{corpus.n_pseudo_magic_frames} 帧含伪魔数 / "
        f"{corpus.pseudo_magic_occurrences} 次伪魔数 / {len(corpus.bad_events)} 坏帧"
    )

    ref = decode_block(stream)
    ref_rec = records(ref.frames)
    acc.check(
        "整块零拷贝直解与生成标准答案逐字节一致（含全部伪魔数载荷）",
        len(ref.frames) == corpus.n_frames and ref_rec == truth,
        f"解出 {len(ref.frames)}/{corpus.n_frames}，重同步事件 {len(ref.events)}",
    )
    acc.check(
        "整块直解的每条重同步轨迹均为失败魔数后 +1 字节",
        all(nxt == pos + 1 for pos, nxt, _ in ref.step_trace),
        f"轨迹 {len(ref.step_trace)} 条",
    )

    cut_chunks = list(random_cut_chunks(stream, 360, seed=9901))
    n_cuts = len(cut_chunks) - 1
    r1["random_cuts"] = n_cuts
    acc.check("随机切口数量 ≥ 300（实际 %d 个切口）" % n_cuts, n_cuts >= 300,
              f"分片 {len(cut_chunks)} 段")

    matrices: dict[str, list[tuple]] = {}
    matrices["A-单次整块feed"] = records(FastFrameDecoder().feed(stream))
    matrices["A-逐字节滴流"] = records(
        feed_all_chunks(FastFrameDecoder(), (bytes([b]) for b in stream))
    )
    matrices["A-360随机切口"] = records(feed_all_chunks(FastFrameDecoder(), cut_chunks))
    matrices["A-13字节定长切包"] = records(
        feed_all_chunks(FastFrameDecoder(), fixed_chunks(stream, 13))
    )
    matrices["B-单次整块feed"] = records(IncrementalCrcDecoder().feed(stream))
    matrices["B-逐字节滴流"] = records(
        feed_all_chunks(IncrementalCrcDecoder(), (bytes([b]) for b in stream))
    )
    matrices["B-360随机切口"] = records(
        feed_all_chunks(IncrementalCrcDecoder(), cut_chunks)
    )
    matrices["B-1024字节分片"] = records(
        feed_all_chunks(IncrementalCrcDecoder(), fixed_chunks(stream, 1024))
    )

    matrix_rows = []
    all_matrix_ok = True
    for name, rec in matrices.items():
        ok = rec == truth
        all_matrix_ok &= ok
        matrix_rows.append([name, len(rec), "一致" if ok else "不一致"])
        acc.check(f"喂法矩阵【{name}】与整块直解/标准答案逐字节相同", ok,
                  f"{len(rec)}/{corpus.n_frames} 帧")
    acc.md_table(["喂法", "解出帧数", "结果"], matrix_rows)

    # ---- 1.2 敏感位置定点下刀（魔数/长度/CRC 内部） -----------------------
    clean = WireBuilder(seed=31337)
    clean_specs = []
    for i in range(48):
        clean_specs.append(
            clean.add_good(seq=i, inject_magic=clean.rng.randint(1, 4))
        )
    clean_corpus = clean.build()
    clean_stream = clean_corpus.stream
    clean_truth = specs_records(clean_corpus)

    sensitive_offsets: set[int] = set()
    cursor_off = 0
    for spec in clean_specs:
        w = spec.wire
        L = len(spec.payload)
        start = cursor_off
        # 魔数内部边界（start+1 切在 A5/5A 之间）
        sensitive_offsets.add(start + 1)
        # 长度字段 [start+8, start+12) 的所有字节边界（含字段前后边界）
        sensitive_offsets.update(range(start + 8, start + 13))
        # 头/体边界 start+12 已由上面的 range 覆盖；显式再登记
        sensitive_offsets.add(start + 12)
        # 体/CRC 边界
        body_end = start + 12 + L
        sensitive_offsets.add(body_end)
        # CRC 四字节内部边界
        crc_end = body_end + 4
        sensitive_offsets.update(range(body_end + 1, crc_end))
        cursor_off += len(w)
    n_sensitive = len(sensitive_offsets)
    r1["sensitive_cuts"] = n_sensitive

    sens_failures = []
    for off in sorted(sensitive_offsets):
        if not (0 < off < len(clean_stream)):
            continue
        for cls, tag in ((FastFrameDecoder, "A"), (IncrementalCrcDecoder, "B")):
            dec = cls()
            out = dec.feed(clean_stream[:off])
            out.extend(dec.feed(clean_stream[off:]))
            dec.flush()
            if records(out) != clean_truth:
                sens_failures.append((off, tag, len(out)))
    acc.check(
        f"魔数/长度字段/CRC 内部 {n_sensitive} 个敏感切口 × 两路解包全部一致",
        not sens_failures,
        f"失败 {len(sens_failures)} 处" + (f" 例:{sens_failures[:3]}" if sens_failures else ""),
    )

    # ---- 1.3 坏帧单字节步进重同步（四个对抗用例） -------------------------
    resync_rows = []

    # R1：CRC 坏帧紧贴合法帧，坏帧正文无伪魔数 -> 事件唯一且步进 1
    g0 = build_frame(version=2, station=1, seq=0, payload=b"G0-payload")
    bad_crc = bytearray(
        build_frame(version=2, station=9, seq=7,
                    payload=make_payload(random.Random(1), 32,
                                         magic_free_fill=True))
    )
    bad_crc[len(bad_crc) - 4 :] = b"\xDE\xAD\xBE\xEF"
    bad_crc = bytes(bad_crc)
    g1 = build_frame(version=2, station=2, seq=1, payload=b"G1-after-bad")
    tight_stream = g0 + bad_crc + g1
    rt = decode_block(tight_stream)
    tight_ok = (
        [f.seq for f in rt.frames] == [0, 1]
        and rt.frames[1].offset == len(g0) + len(bad_crc)
        and rt.step_trace == [(len(g0), len(g0) + 1, "crc_mismatch")]
    )
    acc.check("R1 CRC 坏帧紧贴合法帧：唯一 crc_mismatch 事件 + 精确 +1 轨迹 + 后帧归位",
              tight_ok,
              f"seqs={[f.seq for f in rt.frames]} trace={rt.step_trace}")
    resync_rows.append(["R1 CRC坏帧紧贴", "单字节重锁", "G0,G1 全收", "PASS" if tight_ok else "FAIL"])

    # R2：坏头声明 256 长度但 CRC 错，其声明跨度内部嵌着一帧合法 G1；
    #     盲信长度整段跳过会错杀内嵌帧，单字节重锁必须救出。
    g0r2 = build_frame(version=2, station=1, seq=0, payload=b"zero")
    inner_g1 = build_frame(version=2, station=2, seq=1,
                           payload=b"INNER-G1-PAYLOAD" * 2)
    g2 = build_frame(version=2, station=3, seq=2, payload=b"G2-tail")
    rng2 = random.Random(2)
    body256 = bytearray(make_payload(rng2, 256, magic_free_fill=True))
    body256[40 : 40 + len(inner_g1)] = inner_g1
    bad_span = pack_header(2, 0, 9, 7, 256) + bytes(body256) + b"\xDE\xAD\xBE\xEF"
    adversarial = g0r2 + bad_span + g2
    ra = decode_block(adversarial)
    our_seqs = [f.seq for f in ra.frames]
    blind_seqs = blind_trust_length_decode(adversarial)
    r2_ok = our_seqs == [0, 1, 2] and blind_seqs == [0, 2]
    acc.check(
        "R2 坏帧声明跨度内嵌合法帧：单字节重锁救出 [0,1,2]；"
        "盲信长度跳段的危险策略仅得 %s（错杀内嵌 G1）" % blind_seqs,
        r2_ok,
        f"本解包器={our_seqs}；盲跳策略={blind_seqs}",
    )
    resync_rows.append(["R2 坏跨度内嵌合法帧", "逐字节重搜",
                        f"本器{our_seqs} / 盲跳{blind_seqs}",
                        "PASS" if r2_ok else "FAIL"])

    # R3：长度越界（u32 最大值）坏头 + 含伪魔数填料，紧随合法帧
    g0r3 = build_frame(seq=0, payload=b"pre")
    over_bad = pack_header(2, 0, 9, 7, 0xFFFFFFFF) + b"\x00" * 24 + MAGIC + b"\x10\x20"
    g1r3 = build_frame(station=2, seq=1, payload=b"after-overrun")
    over_stream = g0r3 + over_bad + g1r3
    ro = decode_block(over_stream)
    r3_ok = (
        [f.seq for f in ro.frames] == [0, 1]
        and any(e.reason == "length_overrun" and e.declared_length == 0xFFFFFFFF
                for e in ro.events)
        and all(nxt == pos + 1 for pos, nxt, _ in ro.step_trace)
    )
    acc.check("R3 长度越界坏头（0xFFFFFFFF）：不分配不跳段，+1 重锁救出后续帧",
              r3_ok, f"seqs={[f.seq for f in ro.frames]} events={[e.reason for e in ro.events]}")
    resync_rows.append(["R3 长度越界坏头", "+1 重锁", "G0,G1 全收", "PASS" if r3_ok else "FAIL"])

    # R4：非法版本号坏头
    g0r4 = build_frame(seq=0, payload=b"pre-v")
    bad_ver = pack_header(9, 0, 9, 7, 8) + make_payload(rng2, 8, inject_magic=1) + b"\0\0\0\0"
    g1r4 = build_frame(station=2, seq=1, payload=b"after-badver")
    rv = decode_block(g0r4 + bad_ver + g1r4)
    r4_ok = [f.seq for f in rv.frames] == [0, 1] and any(
        e.reason == "bad_version" for e in rv.events
    )
    acc.check("R4 非法版本坏头：头合法性核验拦截并 +1 重锁", r4_ok,
              f"seqs={[f.seq for f in rv.frames]}")
    resync_rows.append(["R4 非法版本头", "+1 重锁", "G0,G1 全收", "PASS" if r4_ok else "FAIL"])
    acc.md_table(["对抗用例", "重同步规则", "结果", "判定"], resync_rows)

    # 流式解码器在同一对抗流上的轨迹也必须 +1
    ds = FastFrameDecoder()
    ds_out = feed_all_chunks(ds, (bytes([b]) for b in adversarial))
    acc.check(
        "流式 A 逐字节处理 R2 对抗流同样救出全部内嵌/后续帧且轨迹 +1",
        [f.seq for f in ds_out] == [0, 1, 2]
        and all(nxt == pos + 1 for pos, nxt, _ in ds.step_trace),
        f"seqs={[f.seq for f in ds_out]}",
    )
    dp = IncrementalCrcDecoder()
    dp_out = feed_all_chunks(dp, fixed_chunks(adversarial, 37))
    acc.check(
        "流水线 B 在 R2 对抗流 37 字节切包下救出全部帧（失败回卷单字节重搜）",
        [f.seq for f in dp_out] == [0, 1, 2],
        f"seqs={[f.seq for f in dp_out]} events={len(dp.events)}",
    )

    # ---- 1.4 断链重叠续传（两路线 + 两种种子/重叠半径） ------------------
    overlap_summary = []
    overlap_ok_all = True
    for seed, max_ov, tag in ((2026, 128, "ov128"), (4242, 256, "ov256")):
        feeds = overlap_feeds(stream, seed=seed, max_overlap=max_ov)
        for cls, path in ((FastFrameDecoder, "A"), (IncrementalCrcDecoder, "B")):
            sess = OverlapSession(cls())
            out: list = []
            for off, ch in feeds:
                out.extend(sess.feed_at(off, ch))
            keys = [(f.station, f.seq) for f in out]
            ok = records(out) == truth and len(set(keys)) == len(keys)
            overlap_ok_all &= ok
            overlap_summary.append(
                [tag, path, len(feeds), sess.overlap_bytes_skipped,
                 len(out), "无重无漏一致" if ok else "异常"]
            )
            acc.check(
                f"重叠续传 {tag} / 路线{path}：重叠 {sess.overlap_bytes_skipped} 字节去重，"
                f"{len(out)} 帧与整块直解逐字节相同且键无重复",
                ok,
                f"feed 片段 {len(feeds)}",
            )
    acc.md_table(["重叠场景", "路线", "续传分片", "跳过重叠字节", "解出帧", "结果"],
                 overlap_summary)
    r1["overlap"] = overlap_summary

    # ---- 1.5 旧魔数盲切事故再现 ------------------------------------------
    accident = build_accident_corpus(n=2000, seed=11011)
    rep = reproduce_accident(accident)
    our_acc = decode_block(accident.stream)
    accident_ok = (
        rep.frames_with_pseudo_magic == 1000
        and 0 < rep.naive_crc_ok <= 1005
        and rep.naive_fragments_or_bad > 1500
        and len(our_acc.frames) == 2000
        and records(our_acc.frames) == specs_records(accident)
    )
    r1["accident"] = {
        "total": rep.total_frames,
        "frames_with_pseudo_magic": rep.frames_with_pseudo_magic,
        "pseudo_occurrences": rep.pseudo_magic_occurrences,
        "magic_total": rep.magic_occurrences_total,
        "split_segments": rep.split_segments,
        "naive_crc_ok": rep.naive_crc_ok,
        "naive_fragments": rep.naive_fragments_or_bad,
        "our_decoded": len(our_acc.frames),
    }
    print("  " + rep.summary())
    acc.md_table(
        ["指标", "旧魔数盲切前置机", "本方案抗伪同步解包器"],
        [
            ["合法帧总数", rep.total_frames, rep.total_frames],
            ["正文含伪魔数的帧（应被撕毁）", rep.frames_with_pseudo_magic,
             f"{accident.n_pseudo_magic_frames}（全部免疫）"],
            ["流内魔数出现总数", rep.magic_occurrences_total, "仅帧首魔数被采信"],
            ["切分/碎片段数", rep.split_segments, "按声明长度成帧"],
            ["完整还原合法帧数", rep.naive_crc_ok, len(our_acc.frames)],
            ["撕裂/拒收碎片段", rep.naive_fragments_or_bad,
             f"0（{len(our_acc.events)} 次重同步事件）"],
        ],
    )
    acc.check(
        "事故再现：恰好半数（1000/2000）合法帧正文撞魔数被旧盲切撕毁，"
        "旧机仅完整救回无伪魔数帧；本方案 2000/2000 全收",
        accident_ok,
        f"旧机完整={rep.naive_crc_ok} 碎片={rep.naive_fragments_or_bad}；"
        f"本方案={len(our_acc.frames)}",
    )


# ---------------------------------------------------------------------------
# 红线 2：牵引送电审批台
# ---------------------------------------------------------------------------


def run_redline_2(acc: Acceptance) -> None:
    acc.section("红线 2 · 牵引送电审批台（SQLite 本地库 / 多场景裁决 / 旧票只读）")
    r2 = acc.metrics["redline2"]
    db_path = RUNTIME / "acceptance_approval.db"
    for suffix in ("", "-wal", "-shm"):
        p = Path(str(db_path) + suffix)
        if p.exists():
            p.unlink()

    db = ApprovalDB(db_path)
    seed_topology(db)
    rulings_log = []

    def ruling_row(tag: str, r) -> list:
        row = [tag, r.feeder_id, r.version,
               f"{r.peak_current_a:.1f}" if r.peak_current_a is not None else "-",
               f"{r.insulation_mohm:.2f}" if r.insulation_mohm is not None else "-",
               int(r.ground_locked),
               f"{r.quota_used_kw:.0f}/{r.quota_total_kw:.0f}"
               if r.quota_total_kw is not None else "-",
               r.decision]
        rulings_log.append(row)
        print(f"  [{tag}] {r.one_line()}")
        return row

    # 场景 0：F01 仅有正常旧版录波 -> 准许，签第一张旧票
    rid_old = ingest_waveform(db, FEEDER_F1, OLD_NORMAL)
    r0 = evaluate(db, FEEDER_F1)
    ruling_row("S0 旧版正常基线", r0)
    t1 = issue_ticket(db, "T-AC-0001", FEEDER_F1, recording_id=rid_old)
    c0_ok = r0.decision == APPROVED and t1["version"] == 1 and t1["decision"] == APPROVED
    acc.check("S0 上游维持正常旧版 v1：F01 准许送电，旧票 T-AC-0001 固化 v1/APPROVED",
              c0_ok, f"ruling={r0.decision} ticket_v={t1['version']}")

    # 场景 1：上游新版短路尖峰翻盘 -> 即刻故障闭锁 + 出票
    rid_short = ingest_waveform(db, FEEDER_F1, NEW_SHORT)
    r1 = evaluate(db, FEEDER_F1)
    ruling_row("S1 新版短路尖峰", r1)
    t2 = issue_ticket(db, "T-AC-0002", FEEDER_F1, recording_id=rid_short)
    c1_ok = (
        r1.decision == FAULT_LOCK and r1.version == 2
        and r1.peak_current_a >= 1500 and "短路尖峰" in r1.reasons[0]
        and t2["decision"] == FAULT_LOCK and t2["version"] == 2
    )
    acc.check("S1 上游新录波暴露短路尖峰：审批即刻由准许切换为故障闭锁并出票",
              c1_ok, f"peak={r1.peak_current_a:.0f}A decision={r1.decision}")

    # 场景 2：绝缘骤降（电流正常）-> 故障闭锁
    rid_ins = ingest_waveform(db, FEEDER_F1, NEW_INSULATION_DROP)
    r2r = evaluate(db, FEEDER_F1)
    ruling_row("S2 绝缘骤降", r2r)
    c2_ok = r2r.decision == FAULT_LOCK and r2r.insulation_mohm < 1.0 and any(
        "绝缘" in x for x in r2r.reasons
    )
    acc.check("S2 上游绝缘阻值骤降：独立触发故障闭锁",
              c2_ok, f"insulation={r2r.insulation_mohm:.2f}MΩ")

    # 场景 3：按号回读旧票 + 回读过时版本复核
    old_ticket = db.get_ticket("T-AC-0001")
    old_rec = db.get_recording(rid_old)
    r_old_recheck = evaluate(db, FEEDER_F1, recording=old_rec)
    t3 = issue_ticket(db, "T-AC-0003", FEEDER_F1, recording_id=rid_old)
    readback_ok = (
        old_ticket["decision"] == APPROVED
        and old_ticket["version"] == 1
        and abs(old_ticket["peak_current_a"] - old_rec["peak_current_a"]) < 1e-6
        and abs(old_ticket["insulation_mohm"] - old_rec["insulation_mohm"]) < 1e-6
        and t3["decision"] == APPROVED and t3["version"] == 1
        and r_old_recheck.decision == APPROVED
        # 当前最新已是 v2 故障，但旧票/旧版复核结果不受影响
        and db.latest_recording(FEEDER_F1)["version"] == 2
    )
    acc.check("S3 按号回读 T-AC-0001 永远维持出票时刻 v1 与 APPROVED；"
               "回读过时旧版录波复核仍为准许（最新 v2 故障不污染旧票）",
              readback_ok,
              f"旧票 v{old_ticket['version']} {old_ticket['decision']} "
              f"peak={old_ticket['peak_current_a']:.1f}；旧版复核={r_old_recheck.decision}")

    # 场景 4：仅本地单合 F01 检修接地锁（录波钉在正常旧版，配额未用尽）
    db.set_ground_lock(FEEDER_F1, True, "G-F01-AC-01")
    r3 = evaluate(db, FEEDER_F1, recording=old_rec)
    ruling_row("S4 单合接地锁(旧版正常录波)", r3)
    t4 = issue_ticket(db, "T-AC-0004", FEEDER_F1, recording_id=rid_old)
    c4_ok = (
        r3.decision == GROUND_LOCKED and r3.ground_locked is True
        and t4["decision"] == GROUND_LOCKED and t4["ground_locked"] == 1
        and t4["version"] == 1
    )
    acc.check("S4 上游维持正常旧版，仅审批台单合 F01 检修接地锁：馈线被接地闭锁",
              c4_ok, f"decision={r3.decision} lock={r3.lock_no}")

    # 场景 5：隔壁 F02 无锁 + 乙片区配额充裕 -> 照样获批（对照）
    rf2 = evaluate(db, FEEDER_F2)
    ruling_row("S5 隔壁 F02 对照", rf2)
    t5 = issue_ticket(db, "T-AC-0005", FEEDER_F2)
    c5_ok = (
        rf2.decision == APPROVED and rf2.ground_locked is False
        and rf2.quota_used_kw < rf2.quota_total_kw
        and t5["decision"] == APPROVED
    )
    acc.check("S5 隔壁馈线 F02 无接地锁且配额充裕：精准获批，不被 F01 株连",
              c5_ok, f"F02={rf2.decision} quota={rf2.quota_used_kw}/{rf2.quota_total_kw}")

    # 场景 6：分锁后仅耗空甲片区配额（录波仍钉正常旧版）-> 暂缓
    db.set_ground_lock(FEEDER_F1, False)
    used = db.set_quota_used(AREA_A, 12000.0)
    r4 = evaluate(db, FEEDER_F1, recording=old_rec)
    ruling_row("S6 耗空甲片区配额(旧版正常录波)", r4)
    t6 = issue_ticket(db, "T-AC-0006", FEEDER_F1, recording_id=rid_old)
    c6_ok = (
        r4.decision == QUOTA_DEFER and abs(used - 12000.0) < 1e-9
        and t6["decision"] == QUOTA_DEFER and t6["quota_used_kw"] == 12000.0
        and t6["quota_total_kw"] == 12000.0
    )
    acc.check("S6 仅耗空 F01 所属 AREA_A 配额：F01 暂缓送电（非故障）",
              c6_ok, f"decision={r4.decision} quota={used:.0f}/12000")

    # 场景 7：F02 在 F01 锁/配额连环变化期间始终获批（二次对照）
    rf2b = evaluate(db, FEEDER_F2)
    c7_ok = rf2b.decision == APPROVED
    acc.check("S7 隔壁 F02 在 F01 闭锁/配额耗尽期间维持获批（隔离性）", c7_ok,
              rf2b.one_line())

    # 场景 8：优先级——最新上游绝缘故障 + 接地锁 + 配额耗尽同时存在
    db.set_ground_lock(FEEDER_F1, True, "G-F01-AC-01")
    rp = evaluate(db, FEEDER_F1)  # 默认取最新录波 = 绝缘骤降 v2
    c8_ok = rp.decision == FAULT_LOCK
    acc.check("S8 故障/接地锁/配额三重叠加时优先级：上游故障闭锁 FAULT_LOCK 优先",
              c8_ok, rp.decision)

    # 场景 9：旧票数据库层只读——触发器拒绝 UPDATE/DELETE，且篡改后原值不变
    update_blocked = False
    delete_blocked = False
    err_msg = ""
    try:
        db.execute_raw(
            "UPDATE tickets SET decision=? WHERE ticket_no=?",
            (APPROVED, "T-AC-0002"),
        )
    except sqlite3.IntegrityError as e:
        update_blocked = True
        err_msg = str(e)
    try:
        db.execute_raw("DELETE FROM tickets WHERE ticket_no=?", ("T-AC-0001",))
    except sqlite3.IntegrityError as e:
        delete_blocked = True
        err_msg = (err_msg + " | " + str(e)).strip(" |")
    t2_after = db.get_ticket("T-AC-0002")
    t1_after = db.get_ticket("T-AC-0001")
    readonly_ok = (
        update_blocked and delete_blocked
        and t2_after["decision"] == FAULT_LOCK and t2_after["version"] == 2
        and t1_after["decision"] == APPROVED and t1_after["version"] == 1
        and len(db.list_tickets()) == 6
    )
    acc.check("S9 旧票只读：SQLite 触发器拒绝 UPDATE/DELETE，回读快照原样",
              readonly_ok, f"触发器信息：{err_msg[:80]}；票总数={len(db.list_tickets())}")

    # 配额恢复 + 解锁后，旧版复核回到准许（审批台状态可随现场恢复动态翻转）
    db.set_ground_lock(FEEDER_F1, False)
    db.set_quota_used(AREA_A, 4200.0)
    r_recover = evaluate(db, FEEDER_F1, recording=old_rec)
    acc.check("S10 现场条件恢复后，对正常旧版录波的复核重新为准许送电",
              r_recover.decision == APPROVED, r_recover.decision)

    acc.md_table(
        ["场景", "馈线", "版号", "峰值A", "绝缘MΩ", "接地锁", "配额kW", "裁决"],
        rulings_log,
    )
    tickets_rows = []
    for row in db.list_tickets():
        tickets_rows.append([
            row["ticket_no"], row["feeder_id"], f"v{row['version']}",
            f"{row['peak_current_a']:.1f}", f"{row['insulation_mohm']:.2f}",
            int(row["ground_locked"]), row["decision"], row["issued_at"],
        ])
    acc.md_table(
        ["票号", "馈线", "所据版号", "出票峰值A", "出票绝缘MΩ", "锁态", "审定结果", "签出时间"],
        tickets_rows,
    )

    r2.update({
        "db_path": str(db_path),
        "ticket_count": len(db.list_tickets()),
        "rulings": rulings_log,
        "ticket_readback": [
            {
                "ticket_no": r["ticket_no"], "feeder": r["feeder_id"],
                "version": r["version"], "decision": r["decision"],
                "peak": r["peak_current_a"], "insulation": r["insulation_mohm"],
                "ground_locked": r["ground_locked"],
                "quota_total": r["quota_total_kw"], "quota_used": r["quota_used_kw"],
                "reason": r["reason"],
            }
            for r in db.list_tickets()
        ],
        "trigger_blocks_update_delete": readonly_ok,
    })
    db.close()


# ---------------------------------------------------------------------------
# 红线 3：性能 / 内存 / 耗时拆分（独立子进程，ru_maxrss 口径干净）
# ---------------------------------------------------------------------------


def run_redline_3(acc: Acceptance) -> None:
    acc.section("红线 3 · 单核 600ms / 128MiB 内解完 35000 帧（含密集伪魔数+坏帧）")
    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT)
    env["PYTHONHASHSEED"] = "0"
    cmd = [sys.executable, "-m", "metro.bench", "--frames", "35000",
           "--chunk", "4096", "--out", str(RUNTIME)]
    print("  执行：" + " ".join(cmd) + "（独立子进程，测量真实 ru_maxrss）")
    t0 = time.perf_counter()
    proc = subprocess.run(
        cmd, cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=180
    )
    bench_elapsed = time.perf_counter() - t0
    print(proc.stdout)
    if proc.returncode != 0:
        print(proc.stderr)
    report_path = RUNTIME / "bench_report.json"
    metrics = json.loads(report_path.read_text(encoding="utf-8")) if report_path.exists() else {}
    r3 = acc.metrics["redline3"] = metrics
    r3["subprocess_wall_s"] = round(bench_elapsed, 3)

    a = metrics.get("path_A_batch_zerocopy", {})
    sa = metrics.get("path_A_stream_64k_chunks", {})
    b = metrics.get("path_B_incremental_pipeline", {})
    mem = metrics.get("memory", {})
    lim = metrics.get("redline_limits", {})

    acc.check("基准子进程退出码为 0", proc.returncode == 0,
              f"rc={proc.returncode}，子进程墙钟 {bench_elapsed:.2f}s（含造语料）")
    acc.check("35000 合法帧全部解出（A整块/A流式/B流水线计数均=35000）",
              lim.get("frame_count_ok") is True,
              f"A={a.get('decoded_frames')} 流式={sa.get('decoded_frames')} B={b.get('decoded_frames')}")
    acc.check(
        "单核解包墙钟 < 600ms（路线A整块，仅计解码）",
        lim.get("batch_within_600ms") is True,
        f"实测 {a.get('wall_ms')} ms；寻头 {a.get('search_sync_ms')} ms + "
        f"CRC {a.get('crc_compute_ms')} ms",
    )
    acc.check(
        "实占内存高点 ru_maxrss < 128 MiB",
        lim.get("memory_within_128mib") is True,
        f"峰值 {mem.get('ru_maxrss_mib')} MiB（{mem.get('ru_maxrss_kb')} KB）",
    )
    acc.check("三路径解码产物 SHA256 摘要逐字节一致",
              lim.get("digests_identical_all_paths") is True,
              f"A={str(a.get('digest_sha256'))[:16]}… B={str(b.get('digest_sha256'))[:16]}…")
    acc.check("性能语料确实含密集伪魔数与坏帧干扰",
              metrics.get("corpus", {}).get("pseudo_magic_occurrences", 0) > 100000
              and metrics.get("corpus", {}).get("bad_events_in_stream", 0) >= 500,
              f"伪魔数 {metrics.get('corpus', {}).get('pseudo_magic_occurrences')} 次；"
              f"坏帧 {metrics.get('corpus', {}).get('bad_events_in_stream')} 个")
    acc.check("重同步轨迹全部为单字节步进（性能语料 1599+ 次事件）",
              lim.get("step_trace_one_byte_ok") is True,
              f"台账={a.get('resync_reason_counts')}")

    acc.md_table(
        ["实现路径", "帧数", "解码墙钟ms", "寻头同步ms", "CRC计算ms", "吞吐 帧/s", "产物摘要"],
        [
            ["A 整块零拷贝", a.get("decoded_frames"), a.get("wall_ms"),
             a.get("search_sync_ms"), a.get("crc_compute_ms"),
             f"{a.get('throughput_frames_per_s', 0):,.0f}",
             str(a.get("digest_sha256"))[:24] + "…"],
            ["A 64KiB 流式", sa.get("decoded_frames"), sa.get("wall_ms"),
             sa.get("search_sync_ms"), sa.get("crc_compute_ms"), "-",
             str(sa.get("digest_sha256"))[:24] + "…"],
            ["B 4KiB 增量流水线", b.get("decoded_frames"), b.get("wall_ms"),
             "-", b.get("crc_compute_ms"), "-",
             str(b.get("digest_sha256"))[:24] + "…"],
        ],
    )
    acc.md_table(
        ["资源/红线", "实测", "上限/目标", "判定"],
        [
            ["路线A 解码耗时", f"{a.get('wall_ms')} ms", "600 ms",
             "PASS" if lim.get("batch_within_600ms") else "FAIL"],
            ["内存高点", f"{mem.get('ru_maxrss_mib')} MiB", "128 MiB",
             "PASS" if lim.get("memory_within_128mib") else "FAIL"],
            ["CPU 亲和", metrics.get("environment", {}).get("cpu"), "单核", "已钉 cpu0"],
            ["伪魔数密度", f"{metrics.get('corpus', {}).get('pseudo_magic_occurrences')} 次",
             "密集", "OK"],
            ["坏帧干扰", f"{metrics.get('corpus', {}).get('bad_events_in_stream')} 个", "≥500", "OK"],
        ],
    )


def main() -> int:
    acc = Acceptance()
    try:
        run_redline_1(acc)
        run_redline_2(acc)
        run_redline_3(acc)
    except Exception as exc:  # 验收脚本自身异常也要落报告
        import traceback
        traceback.print_exc()
        acc.check("验收脚本无异常完成", False, repr(exc))
    return 0 if acc.verdict() else 1


if __name__ == "__main__":
    raise SystemExit(main())
