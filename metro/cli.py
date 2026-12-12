"""录波解包器命令行::

    python3 -m metro.cli selftest                 # 内置小规模一致性自检
    python3 -m metro.cli decode <capture.bin>      # 解包真实/样例整块录波文件
        [--json] [--dump-payloads DIR]
    python3 -m metro.cli bench [--frames 35000]  # 35k 性能/资源基准（转发 metro.bench）
    python3 -m metro.cli acceptance                # 运行三项红线总验收
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

from .corpus import build_correct_corpus, fixed_chunks
from .decoder_fast import FastFrameDecoder, decode_block
from .decoder_pipeline import IncrementalCrcDecoder


def cmd_selftest(_args) -> int:
    corpus = build_correct_corpus(n=300, seed=20261211)
    truth = [s.record() for s in corpus.specs]
    ref = decode_block(corpus.stream)
    ok_batch = [
        (f.version, f.flags, f.station, f.seq, f.payload_bytes()) for f in ref.frames
    ] == truth

    dec = FastFrameDecoder()
    fast_out = []
    for ch in fixed_chunks(corpus.stream, 37):
        fast_out.extend(dec.feed(ch))
    ok_fast = [
        (f.version, f.flags, f.station, f.seq, f.payload_bytes()) for f in fast_out
    ] == truth

    pipe = IncrementalCrcDecoder()
    pipe_out = []
    for b in corpus.stream:
        pipe_out.extend(pipe.feed(bytes([b])))
    ok_pipe = [
        (f.version, f.flags, f.station, f.seq, f.payload_bytes()) for f in pipe_out
    ] == truth

    print(f"语料 {corpus.n_frames} 帧 / {len(corpus.stream)} 字节，"
          f"伪魔数帧 {corpus.n_pseudo_magic_frames}，坏帧 {len(corpus.bad_events)}")
    print(f"整块零拷贝直解 : {'PASS' if ok_batch else 'FAIL'} "
          f"({len(ref.frames)} 帧, {len(ref.events)} 次重同步, "
          f"寻头 {ref.search_ns/1e6:.3f}ms / CRC {ref.crc_ns/1e6:.3f}ms)")
    print(f"路线A 37字节切包: {'PASS' if ok_fast else 'FAIL'} ({len(fast_out)} 帧)")
    print(f"路线B 逐字节流水: {'PASS' if ok_pipe else 'FAIL'} ({len(pipe_out)} 帧)")
    return 0 if (ok_batch and ok_fast and ok_pipe) else 1


def cmd_decode(args) -> int:
    path = Path(args.file)
    data = path.read_bytes()
    result = decode_block(data)

    meta = []
    for f in result.frames:
        payload = f.payload_bytes()
        item = {
            "offset": f.offset,
            "version": f.version,
            "flags": f.flags,
            "station": f.station,
            "seq": f.seq,
            "payload_len": len(payload),
            "crc32": f"0x{f.crc:08X}",
            "payload_sha256": hashlib.sha256(payload).hexdigest(),
        }
        meta.append(item)
        if args.dump_payloads:
            out_dir = Path(args.dump_payloads)
            out_dir.mkdir(parents=True, exist_ok=True)
            (out_dir / f"station{f.station}_seq{f.seq:05d}_off{f.offset}.bin").write_bytes(
                payload
            )

    if args.json:
        print(json.dumps(
            {
                "file": str(path),
                "bytes": len(data),
                "frames": len(result.frames),
                "events": [
                    {"reason": e.reason, "offset": e.magic_offset,
                     "declared_length": e.declared_length, "step": e.step,
                     "version": e.version}
                    for e in result.events
                ],
                "search_ms": round(result.search_ns / 1e6, 4),
                "crc_ms": round(result.crc_ns / 1e6, 4),
                "frames_meta": meta,
            },
            ensure_ascii=False, indent=2,
        ))
    else:
        print(f"文件 {path}：{len(data)} 字节 -> 合法帧 {len(result.frames)}，"
              f"重同步事件 {len(result.events)}")
        print(f"耗时拆分：寻头同步 {result.search_ns/1e6:.3f} ms，"
              f"CRC 计算 {result.crc_ns/1e6:.3f} ms，"
              f"总墙钟 {result.total_ns/1e6:.3f} ms")
        for item in meta[: args.limit]:
            print(
                f"  off={item['offset']:>8} v{item['version']} "
                f"站={item['station']:>3} 序={item['seq']:>5} "
                f"体={item['payload_len']:>5}B crc={item['crc32']} "
                f"sha={item['payload_sha256'][:16]}"
            )
        if len(meta) > args.limit:
            print(f"  … 其余 {len(meta) - args.limit} 帧用 --json 查看")
        if result.events:
            reasons: dict[str, int] = {}
            for e in result.events:
                reasons[e.reason] = reasons.get(e.reason, 0) + 1
            print(f"重同步台账：{reasons}（每次均从失败魔数后 +1 字节重搜）")
        if args.dump_payloads:
            print(f"载荷已导出到 {args.dump_payloads}/")
    return 0 if result.frames else (0 if not data else 2)


def cmd_acceptance(_args) -> int:
    import runpy
    script = Path(__file__).resolve().parent.parent / "acceptance.py"
    return runpy.run_path(str(script), run_name="__main__") and 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python3 -m metro.cli",
        description="地铁牵引录波抗伪同步二进制流式解包器",
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    q = sub.add_parser("selftest", help="内置一致性自检")
    q.set_defaults(func=cmd_selftest)

    q = sub.add_parser("decode", help="解包一个录波字节文件")
    q.add_argument("file", help="录波二进制文件路径")
    q.add_argument("--json", action="store_true", help="输出 JSON 元数据")
    q.add_argument("--limit", type=int, default=20, help="人类视图最多打印帧数")
    q.add_argument("--dump-payloads", metavar="DIR", help="把每帧载荷导出为 .bin")
    q.set_defaults(func=cmd_decode)

    q = sub.add_parser("bench", help="35000 帧性能/内存基准")
    q.add_argument("bench_args", nargs=argparse.REMAINDER)
    q.set_defaults(func=lambda a: _run_bench(a.bench_args))

    q = sub.add_parser("acceptance", help="运行三项红线总验收")
    q.set_defaults(func=cmd_acceptance)
    return p


def _run_bench(remainder: list[str]) -> int:
    from .bench import main as bench_main
    if remainder and remainder[0] == "--":
        remainder = remainder[1:]
    return bench_main(remainder)


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
