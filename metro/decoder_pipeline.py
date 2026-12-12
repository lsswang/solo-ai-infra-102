"""路线 B：跨块增量校验计算流水线 + 失败帧缓冲回卷重搜。

与路线 A 的区别：

* 不等到整帧齐了再做一次整块 CRC，而是在「头 / 载荷分片」抵达时
  用 ``zlib.crc32(chunk, acc)`` 逐片滚动累加，CRC 状态只在流水线中搬运；
* 帧状态机显式分 ``SEARCH -> HEADER -> BODY -> CRC`` 四态，
  天然容忍魔数、长度字段、CRC 内部的任意下刀切包与逐字节渗流；
* 每个候选帧保留一份紧凑 ``candidate`` 线字节缓冲。尾 CRC 失败或头非法时，
  把 ``candidate[1:]``（即失败魔数起点之后的全部字节）回卷到未消费缓冲
  头部，等价于「从失败魔数后推进 1 字节重新搜寻」，随后逐字节重锁，
  绝不盲信坏头长度整段跳过。

资源边界：单候选缓冲 <= 12 + MAX_PAYLOAD_LEN + 4（约 64 KiB），
不按不可信长度预分配；解码产物与路线 A 逐字节相同（见验收红线 1 对账）。
"""

from __future__ import annotations

import time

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

STATE_SEARCH = "search"
STATE_HEADER = "header"
STATE_BODY = "body"
STATE_CRC = "crc"


class IncrementalCrcDecoder:
    """分片增量 CRC 解包器（路线 B）。接口与 :class:`FastFrameDecoder` 对齐。"""

    def __init__(
        self,
        max_payload: int = MAX_PAYLOAD_LEN,
        *,
        timing: bool = False,
    ) -> None:
        self.max_payload = max_payload
        self._buf = bytearray()
        self._state = STATE_SEARCH

        # 当前候选帧的流水线状态
        self._candidate = bytearray()  # 已消费的候选线字节（失败时用于回卷）
        self._payload = bytearray()
        self._crc_acc = 0
        self._body_left = 0
        self._version = 0
        self._flags = 0
        self._station = 0
        self._seq = 0
        self._declared_len = 0
        self._magic_offset = -1
        self._base = 0  # 仅在正常消费/丢弃前缀时维护，事件定位用

        self.frames: list[Frame] = []
        self.events: list[ResyncEvent] = []
        self.t_crc_ns = 0
        self.crc_calls = 0
        self._timing = timing
        self.feed_bytes = 0

    # -- 公共 API -----------------------------------------------------------

    def feed(self, chunk: bytes | bytearray | memoryview | None) -> list[Frame]:
        produced: list[Frame] = []
        if chunk:
            self._buf.extend(chunk)
            self.feed_bytes += len(chunk)
        self._pump(produced)
        return produced

    def flush(self) -> list[Frame]:
        return []

    @property
    def pending_bytes(self) -> int:
        return len(self._buf)

    def timing_report(self) -> dict:
        return {
            "frames": len(self.frames),
            "events": len(self.events),
            "crc_ms": self.t_crc_ns / 1e6,
            "crc_calls": self.crc_calls,
            "state": self._state,
            "pending": len(self._buf),
        }

    # -- 失败回卷 + 单字节重锁 ----------------------------------------------

    def _rollback_candidate(self, reason: str) -> None:
        """把当前候选从失败魔数后 1 字节起的线字节回卷到缓冲头，重回 SEARCH。"""
        event = ResyncEvent(
            reason=reason,
            magic_offset=self._magic_offset,
            declared_length=self._declared_len,
            step=1,
            version=self._version or None,
        )
        self.events.append(event)
        # 回卷后 buf[0] 对应失败魔数的第二字节（绝对偏移 = magic_offset + 1）
        if self._magic_offset >= 0:
            self._base = self._magic_offset + 1
        # candidate[0] 是失败魔数首字节 0xA5，丢弃它 = 游标推进 1 字节；
        # candidate[1:] 从失败魔数第二字节 0x5A 开始，与剩余流拼接后重搜。
        rollback = self._candidate[1:]
        self._buf[0:0] = rollback
        self._reset_candidate()
        self._state = STATE_SEARCH

    def _reset_candidate(self) -> None:
        self._candidate = bytearray()
        self._payload = bytearray()
        self._crc_acc = 0
        self._body_left = 0
        self._declared_len = 0
        self._magic_offset = -1

    # -- 状态机泵 -----------------------------------------------------------

    def _pump(self, produced: list[Frame]) -> None:
        buf = self._buf

        while buf:
            if self._state == STATE_SEARCH:
                magic_pos = buf.find(MAGIC, 0)
                if magic_pos < 0:
                    # 保留最后 1 字节防跨块魔数
                    if len(buf) > 1:
                        dropped = len(buf) - 1
                        del buf[:-1]
                        self._base += dropped
                    return

                if magic_pos > 0:
                    del buf[:magic_pos]
                    self._base += magic_pos
                # 候选魔数起点即当前 buf[0]
                self._magic_offset = self._base
                self._candidate = bytearray()
                self._state = STATE_HEADER
                # 落入 HEADER 态继续处理（不 return，尽量在本次 feed 内推进）

            if self._state == STATE_HEADER:
                if len(buf) < HEADER_SIZE:
                    return  # 等头的剩余字节

                header = bytes(buf[:HEADER_SIZE])
                self._candidate.extend(header)
                _mu, version, flags, station, seq, length = HEADER_STRUCT.unpack(
                    header
                )
                self._version, self._flags = version, flags
                self._station, self._seq = station, seq
                self._declared_len = length

                # 先核头合法性与长度上限；非法即回卷单字节重锁
                if version not in SUPPORTED_VERSIONS or length > self.max_payload:
                    reason = (
                        "bad_version"
                        if version not in SUPPORTED_VERSIONS
                        else "length_overrun"
                    )
                    del buf[:HEADER_SIZE]  # 头已进入 candidate，剩余流留在 buf
                    self._base += HEADER_SIZE
                    self._rollback_candidate(reason)
                    continue

                # 合法头：以头 12 字节为 CRC 初值，进入载荷流水线
                self._crc_acc = crc32_ieee(header)
                self.crc_calls += 1
                if self._timing:
                    pass  # 头 CRC 并入首次计时口径，下面按片计时
                self._payload = bytearray()
                self._body_left = length
                del buf[:HEADER_SIZE]
                self._base += HEADER_SIZE
                self._state = STATE_BODY

            if self._state == STATE_BODY:
                if self._body_left == 0:
                    self._state = STATE_CRC
                    continue
                take = min(self._body_left, len(buf))
                if take == 0:
                    return  # 载荷分片未到齐，边收边等（CRC 状态已保留）

                chunk = memoryview(buf)[:take]
                t0 = time.perf_counter_ns() if self._timing else 0
                self._crc_acc = crc32_ieee(chunk, self._crc_acc) & 0xFFFFFFFF
                if self._timing:
                    self.t_crc_ns += time.perf_counter_ns() - t0
                self.crc_calls += 1
                del chunk  # 释放 buf 的内存视图导出，否则下方 del 无法收缩 bytearray

                self._payload.extend(buf[:take])
                self._candidate.extend(buf[:take])
                del buf[:take]
                self._base += take
                self._body_left -= take

                if self._body_left == 0:
                    self._state = STATE_CRC
                # 若 buf 已空，while 条件退出，等下一片 feed

            if self._state == STATE_CRC:
                if len(buf) < CRC_SIZE:
                    return  # 尾 CRC 分片未到齐
                crc_bytes = bytes(buf[:CRC_SIZE])
                self._candidate.extend(crc_bytes)
                stored_crc = CRC_STRUCT.unpack(crc_bytes)[0]
                del buf[:CRC_SIZE]
                self._base += CRC_SIZE

                if self._crc_acc != stored_crc:
                    # 尾校验失败：回卷整帧候选，单字节步进重搜
                    self._rollback_candidate("crc_mismatch")
                    continue

                # 校验通过：产出帧（载荷为累积的独立 bytes）
                frame = Frame(
                    version=self._version,
                    flags=self._flags,
                    station=self._station,
                    seq=self._seq,
                    payload=bytes(self._payload),
                    crc=self._crc_acc,
                    offset=self._magic_offset,
                )
                produced.append(frame)
                self.frames.append(frame)
                self._reset_candidate()
                self._state = STATE_SEARCH
                # buf 中已是下一帧字节，继续泵
