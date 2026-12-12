"""地铁牵引录波帧协议（解包器 / 录波摘要 / 送电审批台共用的唯一事实源）。

帧布局（全部多字节整数均为大端）::

    偏移  长度  字段
    0     2    同步魔数      0xA5 0x5A（线上字节 ``\\xa5\\x5a``）
    2     1    版本号        1 = 旧版录波，2 = 新版录波（操作票按出票版号快照）
    3     1    标志位        保留位为 0，低 8 位透传
    4     2    站号          u16
    6     2    帧序号        u16，站内滚动（35000 帧以内不回绕）
    8     4    载荷长度      u32 大端，波形体字节数
    12    L    波形载荷      变长真实 ADC 采样，内容任意，允许出现伪同步魔数
    12+L  4    CRC32-IEEE    覆盖「12 字节头 + L 字节载荷」，大端存放

定长头恰好 12 字节，尾部 CRC 恰好 4 字节。
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass
from typing import Iterable, Union

# ---- 协议常量 -----------------------------------------------------------

MAGIC: bytes = b"\xA5\x5A"
MAGIC_U16: int = 0xA55A
MAGIC_FIRST: int = MAGIC[0]  # 0xA5，跨块魔数拼包时唯一需要保留的尾字节

HEADER_SIZE: int = 12
CRC_SIZE: int = 4

# ">HBBHHI" = 魔数u16 + 版本u8 + 标志u8 + 站号u16 + 帧序u16 + 长度u32 = 12
HEADER_STRUCT = struct.Struct(">HBBHHI")
# 魔数之后的 10 字节头（旧前置机按魔数切段时使用）
POST_MAGIC_HEADER_STRUCT = struct.Struct(">BBHHI")
CRC_STRUCT = struct.Struct(">I")

assert HEADER_STRUCT.size == HEADER_SIZE
assert POST_MAGIC_HEADER_STRUCT.size == HEADER_SIZE - len(MAGIC)
assert CRC_STRUCT.size == CRC_SIZE

VERSION_LEGACY: int = 1
VERSION_CURRENT: int = 2
SUPPORTED_VERSIONS: tuple[int, ...] = (VERSION_LEGACY, VERSION_CURRENT)

#: 协议策略上限：单帧载荷不得超过 64 KiB。
#: 解包器在长度通过上限校验前绝不按声明长度分配/等待海量字节。
MAX_PAYLOAD_LEN: int = 64 * 1024

CRC_MASK: int = 0xFFFFFFFF

BytesLike = Union[bytes, bytearray, memoryview]


# ---- 数据模型 -----------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Frame:
    """一帧成功通过头合法性 + 长度上限 + CRC 三重核验的录波帧。

    ``payload`` 在批量零拷贝路径下可能是指向原始整块的 ``memoryview``，
    流式路径下为独立 ``bytes``；需要字节比较时一律用 :meth:`payload_bytes`。
    """

    version: int
    flags: int
    station: int
    seq: int
    payload: BytesLike
    crc: int
    offset: int = -1

    def payload_bytes(self) -> bytes:
        return bytes(self.payload)

    def wire_key(self) -> tuple[int, int]:
        """(站号, 帧序号) 业务唯一键。"""
        return (self.station, self.seq)

    def digest_parts(self) -> tuple:
        """用于两路解码器逐字节对账的规范化指纹。"""
        return (
            self.version,
            self.flags,
            self.station,
            self.seq,
            self.crc,
            self.payload_bytes(),
        )


@dataclass(frozen=True, slots=True)
class ResyncEvent:
    """一次坏候选触发的重同步记录。

    铁律：无论坏在版本/长度还是 CRC，都只从失败魔数起点推进 ``step``
    （协议实现恒为 1）个字节后重新搜寻，绝不按坏头声明长度整段跳过。
    """

    reason: str               # bad_version | length_overrun | crc_mismatch | truncated_*
    magic_offset: int         # 失败魔数在规范流中的绝对偏移（不可知时为 -1）
    declared_length: int | None = None
    step: int = 1
    version: int | None = None


# ---- 编解码工具 ----------------------------------------------------------


def crc32_ieee(data: BytesLike, value: int = 0) -> int:
    """CRC32-IEEE（与 zlib.crc32 一致），返回无符号 32 位值。"""
    return zlib.crc32(data, value) & CRC_MASK


def pack_header(
    version: int, flags: int, station: int, seq: int, length: int
) -> bytes:
    return HEADER_STRUCT.pack(
        MAGIC_U16, version, flags, station, seq & 0xFFFF, length & 0xFFFFFFFF
    )


def parse_header(header: BytesLike, offset: int = 0) -> tuple[int, int, int, int, int, int]:
    """返回 (magic_u16, version, flags, station, seq, length)。"""
    return HEADER_STRUCT.unpack_from(header, offset)


def header_is_legal(
    version: int, length: int, max_payload: int = MAX_PAYLOAD_LEN
) -> bool:
    """长头合法性：版本受支持且声明长度不越上限（长度字段本身为 u32 恒非负）。"""
    return version in SUPPORTED_VERSIONS and 0 <= length <= max_payload


def build_frame(
    *,
    version: int = VERSION_CURRENT,
    flags: int = 0,
    station: int = 1,
    seq: int = 0,
    payload: BytesLike = b"",
    crc: int | None = None,
) -> bytes:
    """按协议序列化一帧合法帧（CRC 覆盖头 + 载荷）。"""
    body = bytes(payload)
    header = pack_header(version, flags, station, seq, len(body))
    checksum = crc32_ieee(header + body) if crc is None else crc & CRC_MASK
    return header + body + CRC_STRUCT.pack(checksum)


def iter_frame_digests(frames: Iterable[Frame]):
    """把帧序列折叠成可比对的规范记录列表（测试/性能对账用）。"""
    return [f.digest_parts() for f in frames]
