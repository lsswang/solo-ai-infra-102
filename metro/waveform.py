"""录波波形体的业务摘要编解码。

解包器只把载荷当不透明字节；审批台需要的「馈线峰值电流 / 绝缘阻值」由本模块
从波形体中还原。波形体约定（与帧协议正交，v1/v2 帧均可携带）::

    [0:2]   sample_count  u16 大端   电流采样点数 N
    [2:6]   insulation    float32 大端 绝缘电阻，单位 MΩ
    [6:6+2N] samples     int16 大端 × N，单位 1 A/LSB（真实模数采样）

采样序列本身是高频自然字节流，``0xA5 0x5A`` 伪魔数会随机出现，
这正是解包器必须按声明长度吃满载荷、而不能按魔数切分的原因。
"""

from __future__ import annotations

import math
import struct
from dataclasses import dataclass

PREFIX_STRUCT = struct.Struct(">Hf")  # N, insulation_mohm
SAMPLE_STRUCT = struct.Struct(">h")
PREFIX_SIZE = PREFIX_STRUCT.size  # 6


@dataclass(frozen=True, slots=True)
class WaveformSummary:
    sample_count: int
    peak_current_a: float
    insulation_mohm: float
    payload_len: int

    def as_row(self) -> tuple[int, float, float]:
        return (self.sample_count, self.peak_current_a, self.insulation_mohm)


def build_waveform_payload(
    peak_current_a: float,
    insulation_mohm: float,
    n_samples: int = 128,
    *,
    rng=None,
    noise_ratio: float = 0.03,
    phase_cycles: float = 2.0,
) -> bytes:
    """构造一段带工频正弦包络的 int16 电流采样波形体。

    ``peak_current_a`` 即期望峰值（A，1 LSB = 1 A），短路尖峰给数千安即可。
    """
    if n_samples < 1:
        raise ValueError("n_samples must be >= 1")
    samples = []
    for i in range(n_samples):
        phase = 2.0 * math.pi * phase_cycles * i / n_samples
        # 起振包络，避免首点即最大值的不自然感
        envelope = 0.85 + 0.15 * math.sin(math.pi * i / max(1, n_samples - 1))
        value = peak_current_a * envelope * math.sin(phase)
        if rng is not None and noise_ratio:
            value += rng.uniform(-peak_current_a * noise_ratio, peak_current_a * noise_ratio)
        samples.append(int(max(-32767, min(32767, round(value)))))
    prefix = PREFIX_STRUCT.pack(n_samples, float(insulation_mohm))
    return prefix + b"".join(SAMPLE_STRUCT.pack(s) for s in samples)


def summarize_payload(payload: bytes | bytearray | memoryview) -> WaveformSummary:
    """从波形体提取峰值电流（采样绝对值最大）与绝缘阻值。

    对截断/畸形体采取保守策略：能解多少采样算多少，绝不抛异常打断入库。
    """
    data = bytes(payload)
    if len(data) < PREFIX_SIZE:
        return WaveformSummary(0, 0.0, float("nan"), len(data))
    n_samples, insulation = PREFIX_STRUCT.unpack_from(data, 0)
    available = min(n_samples, (len(data) - PREFIX_SIZE) // 2)
    peak = 0
    for i in range(available):
        sample = SAMPLE_STRUCT.unpack_from(data, PREFIX_SIZE + 2 * i)[0]
        if abs(sample) > peak:
            peak = abs(sample)
    return WaveformSummary(
        sample_count=available,
        peak_current_a=float(peak),
        insulation_mohm=float(insulation),
        payload_len=len(data),
    )
