"""红线 3 性能/资源基准：

    python3 -m metro.bench [--frames 35000] [--chunk 4096] [--out runtime]

验收口径：
* 单核完成 35000 帧（含每帧 2~5 个密集伪魔数 + 525 个坏帧干扰）；
* 总墙钟 < 600 ms（本进程只跑一个解码线程，zlib/find 均为 C 调用）；
* 进程实占内存高点（ru_maxrss）< 128 MiB；
* 拆分「寻头同步」与「CRC 计算」耗时；
* 路线 A 整块零拷贝 vs 路线 B 分块增量流水线的产物摘要逐字节一致。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import resource
import time

from .corpus import build_bench_corpus
from .decoder_fast import decode_block, FastFrameDecoder
from .decoder_pipeline import IncrementalCrcDecoder


def _try_pin_single_core() -> str:
    """尽量把进程钉到 0 号核，模拟「无加速卡普通工控机单核」。"""
    try:
        before = len(os.sched_getaffinity(0))  # type: ignore[attr-defined]
        os.sched_setaffinity(0, {0})  # type: ignore[attr-defined]
        after = len(os.sched_getaffinity(0))  # type: ignore[attr-defined]
        return f"pinned-to-cpu0(affinity {before}->{after})"
    except (AttributeError, OSError):
        return f"affinity-unchanged(cpu_count={os.cpu_count()})"


def digest_frames(frames) -> str:
    h = hashlib.sha256()
    for f in frames:
        h.update(
            b"|".join(
                [
                    str(f.version).encode(),
                    str(f.flags).encode(),
                    str(f.station).encode(),
                    str(f.seq).encode(),
                    str(f.crc).encode(),
                    f.payload_bytes(),
                ]
            )
        )
        h.update(b"\n")
    return h.hexdigest()


def run_bench(n_frames: int = 35000, chunk: int = 4096, out_dir: str = "runtime") -> dict:
    pin = _try_pin_single_core()
    os.makedirs(out_dir, exist_ok=True)

    t_build0 = time.perf_counter_ns()
    corpus = build_bench_corpus(n_good=n_frames)
    stream = corpus.stream
    corpus_counts = {
        "wire_bytes": len(stream),
        "pseudo_magic_frames": corpus.n_pseudo_magic_frames,
        "pseudo_magic_occurrences": corpus.pseudo_magic_occurrences,
        "bad_events": len(corpus.bad_events),
    }
    build_ms = (time.perf_counter_ns() - t_build0) / 1e6
    # 语料标准答案规格在性能路径上不再需要，立即释放，压低内存高点
    del corpus

    rss_before_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

    # ---- 路线 A：整块零拷贝批量解包（计时主体） ---------------------------
    t0 = time.perf_counter_ns()
    result = decode_block(stream, timing=True)
    wall_ms = (time.perf_counter_ns() - t0) / 1e6

    frames_a = result.frames
    batch_frames = len(frames_a)
    digest_a = digest_frames(frames_a)
    report_a = result.timing_report()
    reason_counts: dict[str, int] = {}
    for ev in result.events:
        reason_counts[ev.reason] = reason_counts.get(ev.reason, 0) + 1
    step_trace_ok = all(nxt == pos + 1 for pos, nxt, _ in result.step_trace)
    # 帧视图/结果对象用完即放（digest 已固化）
    del frames_a, result

    # ---- 路线 A 流式形态：64KiB 块喂入（验证流式也达标，附带） -------------
    t0 = time.perf_counter_ns()
    fa = FastFrameDecoder(timing=True)
    produced_stream: list = []
    for i in range(0, len(stream), 65536):
        produced_stream.extend(fa.feed(stream[i : i + 65536]))
    fa.flush()
    stream_wall_ms = (time.perf_counter_ns() - t0) / 1e6
    digest_stream = digest_frames(produced_stream)
    stream_steps_ok = all(nxt == pos + 1 for pos, nxt, _ in fa.step_trace)
    stream_search_ms = fa.t_search_ns / 1e6
    stream_crc_ms = fa.t_crc_ns / 1e6
    stream_frames = len(produced_stream)
    del produced_stream, fa

    # ---- 路线 B：跨块增量 CRC 流水线（4KiB 分片） -------------------------
    t0 = time.perf_counter_ns()
    pb = IncrementalCrcDecoder(timing=True)
    produced_b: list = []
    for i in range(0, len(stream), chunk):
        produced_b.extend(pb.feed(stream[i : i + chunk]))
    pb.flush()
    pipe_wall_ms = (time.perf_counter_ns() - t0) / 1e6
    digest_b = digest_frames(produced_b)
    report_b = pb.timing_report()
    pipe_events = len(pb.events)
    pipe_frames = len(produced_b)
    del produced_b, pb

    rss_peak_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_peak_mib = rss_peak_kb / 1024.0

    total_bytes = corpus_counts["wire_bytes"]
    metrics = {
        "environment": {
            "python": os.sys.version.split()[0],
            "cpu": pin,
            "cpu_count_visible": os.cpu_count(),
        },
        "corpus": {
            "good_frames_expected": n_frames,
            "wire_bytes": total_bytes,
            "wire_mib": round(total_bytes / 1024 / 1024, 3),
            "pseudo_magic_frames": corpus_counts["pseudo_magic_frames"],
            "pseudo_magic_occurrences": corpus_counts["pseudo_magic_occurrences"],
            "bad_events_in_stream": corpus_counts["bad_events"],
            "build_ms": round(build_ms, 2),
        },
        "path_A_batch_zerocopy": {
            "decoded_frames": batch_frames,
            "wall_ms": round(wall_ms, 3),
            "search_sync_ms": round(report_a["search_ms"], 3),
            "crc_compute_ms": round(report_a["crc_ms"], 3),
            "search_share_pct": round(report_a["search_share_pct"], 2),
            "crc_share_pct": round(report_a["crc_share_pct"], 2),
            "throughput_frames_per_s": round(batch_frames / (wall_ms / 1000.0), 1),
            "throughput_mib_per_s": round((total_bytes / 1024 / 1024) / (wall_ms / 1000.0), 2),
            "digest_sha256": digest_a,
            "resync_reason_counts": reason_counts,
            "step_trace_all_one_byte": step_trace_ok,
        },
        "path_A_stream_64k_chunks": {
            "decoded_frames": stream_frames,
            "wall_ms": round(stream_wall_ms, 3),
            "search_sync_ms": round(stream_search_ms, 3),
            "crc_compute_ms": round(stream_crc_ms, 3),
            "digest_sha256": digest_stream,
            "step_trace_all_one_byte": stream_steps_ok,
        },
        "path_B_incremental_pipeline": {
            "chunk_bytes": chunk,
            "decoded_frames": pipe_frames,
            "wall_ms": round(pipe_wall_ms, 3),
            "crc_compute_ms": round(report_b["crc_ms"], 3),
            "crc_update_calls": report_b["crc_calls"],
            "events": pipe_events,
            "digest_sha256": digest_b,
        },
        "memory": {
            "ru_maxrss_kb": rss_peak_kb,
            "ru_maxrss_mib": round(rss_peak_mib, 2),
            "limit_mib": 128,
            "rss_before_decode_mib": round(rss_before_kb / 1024.0, 2),
        },
        "redline_limits": {
            "wall_limit_ms": 600,
            "memory_limit_mib": 128,
            "batch_within_600ms": wall_ms < 600.0,
            "memory_within_128mib": rss_peak_mib < 128.0,
            "frame_count_ok": batch_frames == n_frames
            and stream_frames == n_frames
            and pipe_frames == n_frames,
            "step_trace_one_byte_ok": step_trace_ok and stream_steps_ok,
            "digests_identical_all_paths": digest_a == digest_stream == digest_b,
        },
    }

    out_path = os.path.join(out_dir, "bench_report.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(metrics, f, ensure_ascii=False, indent=2)
    return metrics


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="35k 帧性能/内存基准")
    p.add_argument("--frames", type=int, default=35000)
    p.add_argument("--chunk", type=int, default=4096)
    p.add_argument("--out", default="runtime")
    args = p.parse_args(argv)

    m = run_bench(args.frames, args.chunk, args.out)
    a = m["path_A_batch_zerocopy"]
    b = m["path_B_incremental_pipeline"]
    mem = m["memory"]
    lim = m["redline_limits"]
    print("=" * 72)
    print("红线 3 · 35000 帧密集伪魔数+坏帧干扰 性能/资源基准")
    print("=" * 72)
    print(f"环境: {m['environment']['python']} / {m['environment']['cpu']}")
    c = m["corpus"]
    print(
        f"语料: {c['good_frames_expected']} 合法帧, {c['wire_mib']} MiB, "
        f"伪魔数帧 {c['pseudo_magic_frames']} / 伪魔数 {c['pseudo_magic_occurrences']} 次, "
        f"坏帧 {c['bad_events_in_stream']} 个"
    )
    print("-" * 72)
    print(
        f"路线A 整块零拷贝 : {a['decoded_frames']} 帧 / {a['wall_ms']} ms "
        f"({a['throughput_frames_per_s']:,.0f} 帧/s, {a['throughput_mib_per_s']} MiB/s)"
    )
    print(
        f"  耗时拆分        : 寻头同步 {a['search_sync_ms']} ms "
        f"({a['search_share_pct']}%) | CRC计算 {a['crc_compute_ms']} ms "
        f"({a['crc_share_pct']}%)"
    )
    print(f"  重同步事件台账  : {a['resync_reason_counts']}")
    sa = m["path_A_stream_64k_chunks"]
    print(
        f"路线A 64KiB流式  : {sa['decoded_frames']} 帧 / {sa['wall_ms']} ms "
        f"(寻头 {sa['search_sync_ms']} + CRC {sa['crc_compute_ms']} ms)"
    )
    print(
        f"路线B 增量流水线 : {b['decoded_frames']} 帧 / {b['wall_ms']} ms, "
        f"CRC 分片更新 {b['crc_update_calls']} 次 / CRC 累计 {b['crc_compute_ms']} ms"
    )
    print("-" * 72)
    print(f"内存高点 ru_maxrss: {mem['ru_maxrss_mib']} MiB / 上限 {mem['limit_mib']} MiB")
    print(f"三路径产物摘要一致: {lim['digests_identical_all_paths']}")
    print(
        f"红线判定: 600ms={'PASS' if lim['batch_within_600ms'] else 'FAIL'} "
        f"({a['wall_ms']}ms) | 128MiB={'PASS' if lim['memory_within_128mib'] else 'FAIL'} "
        f"({mem['ru_maxrss_mib']}MiB) | 35000帧={'PASS' if lim['frame_count_ok'] else 'FAIL'}"
    )
    print(f"报告已写入: {os.path.join(args.out, 'bench_report.json')}")
    return 0 if all(
        [
            lim["batch_within_600ms"],
            lim["memory_within_128mib"],
            lim["frame_count_ok"],
            lim["digests_identical_all_paths"],
        ]
    ) else 1


if __name__ == "__main__":
    raise SystemExit(main())
