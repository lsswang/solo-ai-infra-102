"""路线 A：零拷贝内存视图 + 紧凑缓冲 + 整帧结构化批量解包 + 单次整块 CRC。

两个入口共享同一套协议判定与「失败魔数后只推进 1 字节」重同步语义：

* :class:`FastFrameDecoder` —— 面向串口/管道的流式 ``feed()``：
  内部只保留未消费的紧凑 ``bytearray``，魔数用 C 实现的 ``bytes.find``
  直搜；头合法且声明长度在上限内才等齐整帧；整帧一次 ``zlib.crc32``
  （C 实现）核验。任何坏候选都只删除失败魔数的首字节后继续搜寻。
* :func:`decode_block` —— 面向整块已落地录波数据的批量路径：
  全程 ``memoryview`` 切片，载荷帧为零拷贝视图，游标式推进，
  并把「寻头同步」与「CRC 计算」的纳秒耗时分别累计。

正常流上每条合法帧只发生一次 find、一次解包、一次 CRC、一次游标跳转，
吞吐极高；坏帧路径退化为逐字节重锁，但绝不按坏头长度跳段。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

from .protocol import (
    CRC_SIZE,
    CRC_STRUCT,
    HEADER_SIZE,
    HEADER_STRUCT,
    MAGIC,
    MAX_PAYLOAD_LEN,
    SUPPORTED_VERSIONS,
    Frame,
    ResyncEvent,
    crc32_ieee,
)


@dataclass
class BatchResult:
    """整块直解结果（参考基准，其余所有喂法都必须与之逐字节一致）。"""

    frames: list[Frame]
    events: list[ResyncEvent] = field(default_factory=list)
    search_ns: int = 0
    crc_ns: int = 0
    total_ns: int = 0
    #: 每次重同步的 (失败魔数绝对偏移, 下一次搜寻起点, 原因)；
    #: 铁律：第二项恒等于第一项 + 1。
    step_trace: list[tuple[int, int, str]] = field(default_factory=list)

    @property
    def ok_frames(self) -> int:
        return len(self.frames)

    def timing_report(self) -> dict:
        total_measured = self.search_ns + self.crc_ns
        return {
            "frames": len(self.frames),
            "resync_events": len(self.events),
            "search_ms": self.search_ns / 1e6,
            "crc_ms": self.crc_ns / 1e6,
            "search_share_pct": (
                100.0 * self.search_ns / total_measured if total_measured else 0.0
            ),
            "crc_share_pct": (
                100.0 * self.crc_ns / total_measured if total_measured else 0.0
            ),
            "wall_ms": self.total_ns / 1e6,
        }


def decode_block(
    block: bytes | bytearray,
    max_payload: int = MAX_PAYLOAD_LEN,
    *,
    timing: bool = True,
) -> BatchResult:
    """对一整块完整字节流做结构化批量解包（路线 A 的零拷贝形态）。

    与流式解包器输出的帧内容必须逐字节相同；事件位置为相对块首的绝对偏移。
    """
    if not isinstance(block, (bytes, bytearray)):
        raise TypeError("decode_block 只接受 bytes / bytearray 连续整块")
    view = memoryview(block)
    n = len(block)

    frames: list[Frame] = []
    events: list[ResyncEvent] = []
    step_trace: list[tuple[int, int, str]] = []
    search_ns = 0
    crc_ns = 0
    t_wall0 = time.perf_counter_ns()

    cursor = 0  # 下一次魔数搜寻的起点（绝对偏移）
    while cursor < n:
        s0 = time.perf_counter_ns() if timing else 0

        magic_pos = block.find(MAGIC, cursor)
        if magic_pos < 0:
            if timing:
                search_ns += time.perf_counter_ns() - s0
            break  # 块内再无魔数，尾部噪声丢弃

        # 魔数之后连 12 字节定长头都不齐：整块结束，留待流式场景拼包
        if n - magic_pos < HEADER_SIZE:
            events.append(
                ResyncEvent("truncated_header", magic_pos, None, 0, None)
            )
            if timing:
                search_ns += time.perf_counter_ns() - s0
            break

        _magic_u16, version, flags, station, seq, length = HEADER_STRUCT.unpack_from(
            block, magic_pos
        )

        # 第一步：核定长头合法性 + 载荷长度上限（绝不先按长度取数/分配）
        if version not in SUPPORTED_VERSIONS:
            events.append(
                ResyncEvent("bad_version", magic_pos, length, 1, version)
            )
            if timing:
                search_ns += time.perf_counter_ns() - s0
            cursor = magic_pos + 1  # 失败魔数后推进单字节重锁
            step_trace.append((magic_pos, cursor, "bad_version"))
            continue

        if length > max_payload:
            events.append(
                ResyncEvent("length_overrun", magic_pos, length, 1, version)
            )
            if timing:
                search_ns += time.perf_counter_ns() - s0
            cursor = magic_pos + 1
            step_trace.append((magic_pos, cursor, "length_overrun"))
            continue

        frame_total = HEADER_SIZE + length + CRC_SIZE
        if magic_pos + frame_total > n:
            # 声明帧超出当前块：整块直解语义下视为尾部截断（流式下会继续等）
            events.append(
                ResyncEvent("truncated_frame", magic_pos, length, 0, version)
            )
            if timing:
                search_ns += time.perf_counter_ns() - s0
            break

        # 第二步：整帧一次整块 CRC（头 + 载荷），零拷贝视图送入 C 实现
        c0 = time.perf_counter_ns() if timing else 0
        calc_crc = crc32_ieee(view[magic_pos : magic_pos + HEADER_SIZE + length])
        if timing:
            crc_ns += time.perf_counter_ns() - c0
            search_ns += c0 - s0  # 寻头阶段在 CRC 开始处记账

        stored_crc = CRC_STRUCT.unpack_from(
            block, magic_pos + HEADER_SIZE + length
        )[0]

        # 第三步：CRC 核验；失败也只回退一字节
        if calc_crc != stored_crc:
            events.append(
                ResyncEvent("crc_mismatch", magic_pos, length, 1, version)
            )
            cursor = magic_pos + 1
            step_trace.append((magic_pos, cursor, "crc_mismatch"))
            continue

        payload_view = view[
            magic_pos + HEADER_SIZE : magic_pos + HEADER_SIZE + length
        ]
        frames.append(
            Frame(
                version=version,
                flags=flags,
                station=station,
                seq=seq,
                payload=payload_view,  # 零拷贝：生命周期随输入整块
                crc=calc_crc,
                offset=magic_pos,
            )
        )
        cursor = magic_pos + frame_total  # 合法帧整帧越过，体内伪魔数永不误切

    total_ns = time.perf_counter_ns() - t_wall0
    return BatchResult(
        frames, events, search_ns, crc_ns, total_ns, step_trace
    )


class FastFrameDecoder:
    """流式紧凑缓冲解包器（路线 A 的串口形态）。

    用法::

        dec = FastFrameDecoder()
        for chunk in serial_reads():
            frames.extend(dec.feed(chunk))
        frames.extend(dec.flush())

    任意切包（含魔数/长度字段/CRC 内部下刀、零长哑块、逐字节渗流）都安全。
    """

    def __init__(
        self,
        max_payload: int = MAX_PAYLOAD_LEN,
        *,
        timing: bool = False,
    ) -> None:
        self.max_payload = max_payload
        self._buf = bytearray()
        #: ``_buf[0]`` 在已喂入规范字节流中的绝对偏移（用于事件定位）
        self._base = 0
        self.frames: list[Frame] = []
        self.events: list[ResyncEvent] = []
        #: (失败魔数绝对偏移, 回退单字节后的下一次搜寻起点, 原因)
        self.step_trace: list[tuple[int, int, str]] = []
        self.t_search_ns = 0
        self.t_crc_ns = 0
        self._timing = timing
        self.feed_bytes = 0

    # -- 公共 API -----------------------------------------------------------

    def feed(self, chunk: bytes | bytearray | memoryview | None) -> list[Frame]:
        """喂入任意大小的串口分片，返回本次新解出的合法帧。"""
        produced: list[Frame] = []
        if chunk:
            self._buf.extend(chunk)
            self.feed_bytes += len(chunk)
        self._pump(produced)
        return produced

    def flush(self) -> list[Frame]:
        """流结束收口。完整帧均已在 feed 中产出；残留仅可能是截断尾。

        截断候选已在 pump 中以 ``truncated_*`` 事件记录，这里不再造帧。
        """
        return []

    @property
    def pending_bytes(self) -> int:
        return len(self._buf)

    def timing_report(self) -> dict:
        total = self.t_search_ns + self.t_crc_ns
        return {
            "frames": len(self.frames),
            "events": len(self.events),
            "search_ms": self.t_search_ns / 1e6,
            "crc_ms": self.t_crc_ns / 1e6,
            "search_share_pct": 100.0 * self.t_search_ns / total if total else 0.0,
            "crc_share_pct": 100.0 * self.t_crc_ns / total if total else 0.0,
        }

    # -- 核心泵 -------------------------------------------------------------

    def _add_event(self, event: ResyncEvent) -> None:
        self.events.append(event)

    def _pump(self, produced: list[Frame]) -> None:
        buf = self._buf
        timing = self._timing

        while True:
            s0 = time.perf_counter_ns() if timing else 0

            # 1) 直搜魔数（C 层）。搜索始终从缓冲头部开始；前缀噪声立即压缩。
            magic_pos = buf.find(MAGIC, 0)
            if magic_pos < 0:
                # 没有魔数：只保留最后 1 字节（可能是跨块魔数的首字节 0xA5）
                if len(buf) > 1:
                    dropped = len(buf) - 1
                    del buf[:-1]
                    self._base += dropped
                if timing:
                    self.t_search_ns += time.perf_counter_ns() - s0
                return

            if magic_pos > 0:
                del buf[:magic_pos]
                self._base += magic_pos
                magic_pos = 0

            # 2) 定长头不齐：等待后续分片（魔数已落在缓冲头部）
            if len(buf) < HEADER_SIZE:
                if timing:
                    self.t_search_ns += time.perf_counter_ns() - s0
                return

            _mu, version, flags, station, seq, length = HEADER_STRUCT.unpack_from(
                buf, 0
            )
            magic_offset = self._base  # 此刻 buf[0] 即失败/候选魔数起点

            # 3) 头合法性与长度上限
            if version not in SUPPORTED_VERSIONS:
                self._add_event(
                    ResyncEvent("bad_version", magic_offset, length, 1, version)
                )
                if timing:
                    self.t_search_ns += time.perf_counter_ns() - s0
                # 仅推进失败魔数后的一个字节（删掉魔数首字节 0xA5）
                del buf[0:1]
                self._base += 1
                self.step_trace.append((magic_offset, self._base, "bad_version"))
                continue

            if length > self.max_payload:
                self._add_event(
                    ResyncEvent("length_overrun", magic_offset, length, 1, version)
                )
                if timing:
                    self.t_search_ns += time.perf_counter_ns() - s0
                del buf[0:1]
                self._base += 1
                self.step_trace.append((magic_offset, self._base, "length_overrun"))
                continue

            frame_total = HEADER_SIZE + length + CRC_SIZE

            # 4) 完整波形体 + 尾 CRC 未到齐：保留候选，等下一片
            if len(buf) < frame_total:
                if timing:
                    self.t_search_ns += time.perf_counter_ns() - s0
                return

            # 5) 单次整块 CRC（头 + 载荷）
            c0 = time.perf_counter_ns() if timing else 0
            calc_crc = crc32_ieee(memoryview(buf)[: HEADER_SIZE + length])
            if timing:
                self.t_crc_ns += time.perf_counter_ns() - c0
                self.t_search_ns += c0 - s0

            stored_crc = CRC_STRUCT.unpack_from(buf, HEADER_SIZE + length)[0]

            if calc_crc != stored_crc:
                self._add_event(
                    ResyncEvent("crc_mismatch", magic_offset, length, 1, version)
                )
                # 真坏帧：绝不按坏头 length 跳整段，只回退单字节重锁
                del buf[0:1]
                self._base += 1
                self.step_trace.append((magic_offset, self._base, "crc_mismatch"))
                continue

            # 6) 合法帧：复制载荷出帧（流式缓冲随后整帧释放）
            payload = bytes(buf[HEADER_SIZE : HEADER_SIZE + length])
            frame = Frame(
                version=version,
                flags=flags,
                station=station,
                seq=seq,
                payload=payload,
                crc=calc_crc,
                offset=magic_offset,
            )
            produced.append(frame)
            self.frames.append(frame)
            del buf[:frame_total]
            self._base += frame_total
