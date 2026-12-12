"""旧前置机「按同步魔数粗暴切分」逻辑的忠实模型与事故复现。

旧机把每个 ``0xA5 0x5A`` 都当作帧界，``bytes.split(MAGIC)`` 后逐段按
魔数后 10 字节头尝试成帧。真实波形正文里的伪魔数会在载荷内部制造额外
切刀，把合法帧撕成多段；被撕开的段其「长度字段」其实是采样字节，
几乎必然无法通过长度/CRC 核验。

本模块只用于红线 1 的事故再现与对照，生产解包请使用
:mod:`metro.decoder_fast` / :mod:`metro.decoder_pipeline`。
"""

from __future__ import annotations

from dataclasses import dataclass

from .protocol import (
    CRC_STRUCT,
    HEADER_SIZE,
    MAGIC,
    MAX_PAYLOAD_LEN,
    POST_MAGIC_HEADER_STRUCT,
    crc32_ieee,
)


@dataclass
class NaiveReport:
    total_frames: int
    frames_with_pseudo_magic: int
    pseudo_magic_occurrences: int
    magic_occurrences_total: int
    split_segments: int
    naive_crc_ok: int
    naive_fragments_or_bad: int
    torn_frames_estimate: int

    def summary(self) -> str:
        return (
            f"合法帧总数={self.total_frames}；正文含伪魔数的帧="
            f"{self.frames_with_pseudo_magic}（约 "
            f"{100.0 * self.frames_with_pseudo_magic / max(1, self.total_frames):.1f}%）；"
            f"流中魔数出现={self.magic_occurrences_total}（其中伪魔数 "
            f"{self.pseudo_magic_occurrences} 次）；盲切后段数="
            f"{self.split_segments}；旧机仅凭魔数切分后 CRC 侥幸完整收帧="
            f"{self.naive_crc_ok}；被撕裂/拒收碎片段="
            f"{self.naive_fragments_or_bad}。"
        )


def naive_blind_split(stream: bytes) -> list[bytes]:
    """旧机切分动作：对 every 魔数出现处下刀。"""
    return stream.split(MAGIC)


def naive_recover(stream: bytes, max_payload: int = MAX_PAYLOAD_LEN) -> list[dict]:
    """模拟旧机对每个魔数切段的处理结果。

    每段以魔数之后的 10 字节为头（version/flags/station/seq/length），
    按声明长度取体与尾 CRC 并核验；任何长度越界/截断/CRC 不符都记为碎片。
    """
    outcomes: list[dict] = []
    for seg in stream.split(MAGIC)[1:]:  # 首段是首个魔数之前的噪声
        if len(seg) < POST_MAGIC_HEADER_STRUCT.size:
            outcomes.append({"kind": "too_short", "ok": False})
            continue
        version, flags, station, seq, length = POST_MAGIC_HEADER_STRUCT.unpack_from(
            seg, 0
        )
        if length > max_payload:
            outcomes.append({"kind": "length_overrun", "ok": False, "length": length})
            continue
        need = POST_MAGIC_HEADER_STRUCT.size + length + 4
        if len(seg) < need:
            outcomes.append({"kind": "truncated_fragment", "ok": False, "length": length})
            continue
        body = seg[POST_MAGIC_HEADER_STRUCT.size : POST_MAGIC_HEADER_STRUCT.size + length]
        stored = CRC_STRUCT.unpack_from(
            seg, POST_MAGIC_HEADER_STRUCT.size + length
        )[0]
        calc = crc32_ieee(MAGIC + seg[: POST_MAGIC_HEADER_STRUCT.size + length])
        if calc == stored:
            outcomes.append(
                {
                    "kind": "frame",
                    "ok": True,
                    "version": version,
                    "station": station,
                    "seq": seq,
                    "payload": body,
                }
            )
        else:
            outcomes.append({"kind": "crc_bad_fragment", "ok": False, "length": length})
    return outcomes


def reproduce_accident(corpus) -> NaiveReport:
    """对 :class:`metro.corpus.Corpus` 运行旧机盲切并量化撕毁规模。"""
    stream = corpus.stream
    outcomes = naive_recover(stream)
    ok = sum(1 for o in outcomes if o.get("ok"))
    bad = sum(1 for o in outcomes if not o.get("ok"))
    return NaiveReport(
        total_frames=corpus.n_frames,
        frames_with_pseudo_magic=corpus.n_pseudo_magic_frames,
        pseudo_magic_occurrences=corpus.pseudo_magic_occurrences,
        magic_occurrences_total=stream.count(MAGIC),
        split_segments=len(stream.split(MAGIC)),
        naive_crc_ok=ok,
        naive_fragments_or_bad=bad,
        torn_frames_estimate=corpus.n_pseudo_magic_frames,
    )


def blind_trust_length_decode(stream: bytes, max_payload: int = MAX_PAYLOAD_LEN) -> list[int]:
    """危险对照策略：候选头一旦 CRC 不符，就按坏头声明长度整段跳过。

    仅用于验收对照。返回成功解出帧的 seq 列表。当坏帧声明跨度内/附近
    紧贴着合法帧时，这种跳法会直接错杀合法录波——本函数在红线 1 的
    对抗用例中应当少帧，而单字节重锁解包器应当全收。
    """
    from .protocol import HEADER_STRUCT

    n = len(stream)
    cursor = 0
    seqs: list[int] = []
    while cursor < n:
        mi = stream.find(MAGIC, cursor)
        if mi < 0 or n - mi < HEADER_SIZE:
            break
        _mu, ver, _flags, station, seq, length = HEADER_STRUCT.unpack_from(stream, mi)
        if ver not in (1, 2) or length > max_payload:
            cursor = mi + 1  # 头都不可信时仍只能挪一字节（这一步与正确实现相同）
            continue
        total = HEADER_SIZE + length + 4
        if mi + total > n:
            break
        calc = crc32_ieee(stream[mi : mi + HEADER_SIZE + length])
        stored = CRC_STRUCT.unpack_from(stream, mi + HEADER_SIZE + length)[0]
        if calc == stored:
            seqs.append(seq)
            cursor = mi + total
        else:
            # 危险动作：盲信坏头长度，整段跳过坏帧声明的全部字节
            cursor = mi + total
    return seqs
