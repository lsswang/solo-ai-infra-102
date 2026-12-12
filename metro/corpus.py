"""确定性验收/性能语料生成。

所有随机都走固定种子，保证红线验收可复现：

* :class:`SpecFrame` 记录每一帧「应当被解出」的 ground truth；
* :class:`WireBuilder` 按线上顺序拼接合法帧与各类坏帧干扰；
* 伪魔数通过在载荷指定位置覆写 ``A5 5A`` 注入，可精确控制密度与数量；
* 提供随机切口、逐字节、重叠续传等喂法的分块工具。
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

from .protocol import (
    CRC_SIZE,
    MAGIC,
    MAX_PAYLOAD_LEN,
    VERSION_CURRENT,
    VERSION_LEGACY,
    build_frame,
    pack_header,
)


@dataclass(frozen=True, slots=True)
class SpecFrame:
    """一帧合法录波的标准答案。"""

    version: int
    flags: int
    station: int
    seq: int
    payload: bytes
    wire: bytes

    @property
    def has_pseudo_magic(self) -> bool:
        return MAGIC in self.payload

    def record(self) -> tuple:
        return (
            self.version,
            self.flags,
            self.station,
            self.seq,
            self.payload,
        )


@dataclass
class Corpus:
    specs: list[SpecFrame]
    stream: bytes
    bad_events: list[dict] = field(default_factory=list)

    @property
    def n_frames(self) -> int:
        return len(self.specs)

    @property
    def n_pseudo_magic_frames(self) -> int:
        return sum(1 for s in self.specs if s.has_pseudo_magic)

    @property
    def pseudo_magic_occurrences(self) -> int:
        return sum(s.payload.count(MAGIC) for s in self.specs)


def make_payload(
    rng: random.Random,
    length: int,
    *,
    inject_magic: int = 0,
    magic_free_fill: bool = False,
) -> bytes:
    """生成载荷；``inject_magic`` 为在载荷中覆写注入的伪魔数个数。

    ``magic_free_fill=True`` 时填充字节只取 ``0x40..0x6F``（永不出现
    0xA5），从而伪魔数数量完全等于注入数，便于事故复现的精确计数。
    """
    if magic_free_fill:
        payload = bytearray(
            bytes(0x40 + ((i * 31 + length) & 0x2F) for i in range(length))
        )
    else:
        payload = bytearray(rng.randbytes(length))

    for _ in range(inject_magic):
        if length < 2:
            payload.extend(MAGIC)  # 零/一字节载荷直接追加（长度随之变化由调用方按最终长度组帧）
            continue
        pos = rng.randrange(0, length - 1)
        payload[pos : pos + 2] = MAGIC
    return bytes(payload)


class WireBuilder:
    """按时间顺序构造线上字节流，同时保留合法帧标准答案与坏帧台账。"""

    def __init__(self, seed: int = 20261211) -> None:
        self.rng = random.Random(seed)
        self.parts: list[bytes] = []
        self.specs: list[SpecFrame] = []
        self.bad_events: list[dict] = []
        self._stream_len = 0

    def _append(self, chunk: bytes, kind: str, **meta) -> int:
        offset = self._stream_len
        self.parts.append(chunk)
        self._stream_len += len(chunk)
        if kind != "good":
            self.bad_events.append({"kind": kind, "offset": offset, "len": len(chunk), **meta})
        return offset

    def add_good(
        self,
        *,
        version: int | None = None,
        flags: int = 0,
        station: int | None = None,
        seq: int,
        payload: bytes | None = None,
        length: int | None = None,
        inject_magic: int | None = None,
        magic_free_fill: bool = False,
    ) -> SpecFrame:
        rng = self.rng
        if version is None:
            version = rng.choice([VERSION_LEGACY, VERSION_CURRENT, VERSION_CURRENT])
        if station is None:
            station = rng.choice([1, 2, 3, 4])
        if payload is None:
            if length is None:
                length = rng.choice(
                    [0, 1, 2, 3, 7, 16, 32, 64, 127, 128, 129, 200, 256,
                     rng.randint(0, 300)]
                )
            if inject_magic is None:
                inject_magic = rng.choice([0, 0, 0, 1, 2, 4, 6])
            payload = make_payload(
                rng,
                length,
                inject_magic=inject_magic,
                magic_free_fill=magic_free_fill,
            )
        wire = build_frame(
            version=version, flags=flags, station=station, seq=seq, payload=payload
        )
        spec = SpecFrame(version, flags, station, seq, payload, wire)
        self.specs.append(spec)
        self._append(wire, "good", seq=seq, station=station)
        return spec

    def add_crc_bad(
        self, *, seq: int = 9000, station: int = 9, flip_target: str = "payload"
    ) -> dict:
        """结构完整但 CRC 不符的真坏帧（翻转一个字节后不重算 CRC）。"""
        payload = make_payload(self.rng, self.rng.randint(16, 128), inject_magic=2)
        wire = bytearray(
            build_frame(
                version=VERSION_CURRENT, flags=0, station=station, seq=seq, payload=payload
            )
        )
        if flip_target == "crc":
            idx = len(wire) - 1 - self.rng.randrange(0, CRC_SIZE)
        elif flip_target == "header":
            idx = self.rng.randrange(2, 12)
        else:
            idx = 12 + self.rng.randrange(0, len(payload))
        wire[idx] ^= 0xFF
        return self._append(bytes(wire), "crc_bad", seq=seq, flip_index=idx)

    def add_length_overrun(
        self, *, declared: int | None = None, filler_len: int | None = None,
        station: int = 9, seq: int = 9001,
    ) -> dict:
        """魔数 + 合法外观头，但声明长度越过 64KiB 上限（含 u32 最大值）。"""
        if declared is None:
            declared = self.rng.choice(
                [MAX_PAYLOAD_LEN + 1, MAX_PAYLOAD_LEN + 1024, 0xFFFF_FFFF, 0x8000_0000]
            )
        if filler_len is None:
            filler_len = self.rng.randint(0, 48)
        header = pack_header(
            VERSION_CURRENT, 0, station, seq, declared
        )  # pack_header 已含 2 字节魔数
        filler = make_payload(self.rng, filler_len, inject_magic=self.rng.randint(0, 3))
        return self._append(header + filler, "length_overrun", declared=declared)

    def add_bad_version(
        self, *, bad_version: int = 9, station: int = 9, seq: int = 9002
    ) -> dict:
        # pack_header 已含魔数；版本号非法，解包器应在头核验阶段单字节重锁
        header = pack_header(bad_version, 0, station, seq, 8)
        body = make_payload(self.rng, 8, inject_magic=1)
        # 不给正确 CRC（版本先被拒，CRC 根本不会被核验）
        return self._append(header + body + b"\x00\x00\x00\x00", "bad_version")

    def build(self) -> Corpus:
        return Corpus(self.specs, b"".join(self.parts), list(self.bad_events))


def build_correct_corpus(
    n: int = 1200, seed: int = 20261211, pseudo_ratio: float = 0.5
) -> Corpus:
    """红线 1 通用正确性语料：随机长度 + 密集伪魔数 + 少量坏帧干扰。"""
    b = WireBuilder(seed=seed)
    rng = random.Random(seed ^ 0x5EED)
    for i in range(n):
        if rng.random() < pseudo_ratio:
            inject = rng.randint(1, 6)
        else:
            inject = rng.choice([0, 0, 0, 1])
        b.add_good(seq=i, inject_magic=inject)
        if i % 97 == 42:
            b.add_crc_bad(seq=8000 + i)
        if i % 131 == 77:
            b.add_length_overrun()
        if i % 211 == 100:
            b.add_bad_version()
    return b.build()


def build_accident_corpus(n: int = 2000, seed: int = 11011) -> Corpus:
    """事故复现专用：恰好约一半合法帧的正文被注入伪魔数，填充无自然魔数。"""
    b = WireBuilder(seed=seed)
    rng = random.Random(seed)
    for i in range(n):
        if i % 2 == 0:  # 偶数帧（恰 N/2）正文含 1~4 个伪魔数
            b.add_good(
                version=VERSION_CURRENT if i % 4 else VERSION_LEGACY,
                station=1 + (i % 3),
                seq=i,
                length=rng.choice([64, 128, 180, 256]),
                inject_magic=rng.randint(1, 4),
                magic_free_fill=True,
            )
        else:
            b.add_good(
                version=VERSION_CURRENT,
                station=1 + (i % 3),
                seq=i,
                length=rng.choice([64, 128, 180, 256]),
                inject_magic=0,
                magic_free_fill=True,
            )
    return b.build()


def build_bench_corpus(n_good: int = 35000, seed: int = 350002026) -> Corpus:
    """性能红线语料：35000 合法帧 + 密集伪魔数 + 525 个坏帧干扰。"""
    b = WireBuilder(seed=seed)
    rng = random.Random(seed ^ 0xBEEF)
    for i in range(n_good):
        length = rng.randint(96, 224)
        b.add_good(
            version=VERSION_LEGACY if i % 5 == 0 else VERSION_CURRENT,
            flags=0,
            station=1 + (i % 4),
            seq=i & 0xFFFF,
            length=length,
            inject_magic=rng.randint(2, 5),  # 每帧 2~5 个密集伪魔数
        )
        if i % 100 == 99:
            b.add_crc_bad(seq=90000 + i)      # 350 个 CRC 坏帧
        if i % 200 == 199:
            b.add_length_overrun()            # 175 个长度越界坏头
    return b.build()


# ---- 喂法分块工具 --------------------------------------------------------


def byte_chunks(stream: bytes):
    """逐字节渗流。"""
    for x in stream:
        yield bytes([x])


def fixed_chunks(stream: bytes, size: int):
    for i in range(0, len(stream), size):
        yield stream[i : i + size]


def random_cut_chunks(stream: bytes, n_cuts: int, seed: int):
    """生成 ``n_cuts`` 个随机切口对应的顺序分片（切口数 = 分片数-1）。"""
    rng = random.Random(seed)
    cuts = sorted(rng.randrange(1, len(stream)) for _ in range(n_cuts))
    # 去重并保证严格递增
    uniq = sorted(set(cuts))
    prev = 0
    for cut in uniq:
        yield stream[prev:cut]
        prev = cut
    yield stream[prev:]


def sensitive_cut_chunks(stream: bytes, sensitive_offsets: set[int]):
    """在指定敏感偏移集合处下刀：每个偏移单独切成两段喂入（用于定点包络）。"""
    for off in sorted(sensitive_offsets):
        if 0 < off < len(stream):
            yield [(0, stream[:off]), (off, stream[off:])]


def overlap_feeds(
    stream: bytes,
    *,
    max_chunk: int = 420,
    max_overlap: int = 128,
    seed: int = 777,
    overlap_every: int = 1,
):
    """模拟断链重连 + 重叠重读，产出覆盖整条流的 ``(offset, chunk)`` 序列。

    每个前读周期后按 ``overlap_every`` 决定是否制造一次断链：重连时读指针
    回退 ``1..max_overlap`` 字节，重读段延伸到超过上次断点的新位置。
    序列的偏移区间并集严格覆盖 ``[0, len(stream))``。
    """
    rng = random.Random(seed)
    feeds: list[tuple[int, bytes]] = []
    pos = 0
    cycle = 0
    while pos < len(stream):
        cut = min(len(stream), pos + rng.randint(32, max_chunk))
        feeds.append((pos, stream[pos:cut]))
        pos = cut
        if pos >= len(stream):
            break
        cycle += 1
        if cycle % overlap_every == 0:
            overlap = rng.randint(1, max_overlap)
            resume = max(0, pos - overlap)
            nxt = min(len(stream), pos + rng.randint(32, max_chunk))
            feeds.append((resume, stream[resume:nxt]))
            pos = nxt
    return feeds
