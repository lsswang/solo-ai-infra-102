"""断链后携带重叠字节续读的会话层。

真实串口/采集链路断链重连后，终端可能把「最后一段已读字节」重新上送
（读指针回退若干字节）。纯字节流解码器无法仅靠字节内容区分「重叠重读」与
「真实重复波形」，因此本会话在喂入解包器之前按**绝对偏移**做幂等合并：

* :meth:`OverlapSession.feed_at` 接收 ``(offset, chunk)``，表示该分片覆盖
  规范字节流的 ``[offset, offset+len(chunk))``；
* 与已合并规范缓冲重叠的部分必须逐字节一致（不一致即链路数据错乱，报错），
  重叠字节不会再次喂给解码器；
* 只有相对上次喂入位置的**新增连续后缀**被推给底层解包器，
  因而重叠续传保证无重（帧不重复）无漏（跨切口的半帧仍在解码器缓冲中拼合）。

底层 :class:`~metro.decoder_fast.FastFrameDecoder` /
:class:`~metro.decoder_pipeline.IncrementalCrcDecoder` 只负责干净连续字节流
上的任意切包；本会话负责断点重叠语义。
"""

from __future__ import annotations

from .protocol import BytesLike


class OverlapMismatchError(RuntimeError):
    """重叠区段与此前已收字节不一致——链路数据发生了非重读性变化。"""


class OverlapSession:
    def __init__(self, decoder) -> None:
        self._decoder = decoder
        #: 已合并的规范连续流（从偏移 0 开始）
        self._canonical = bytearray()
        #: 已经推送给底层解码器的规范流字节数
        self._fed_up_to = 0
        self.overlap_bytes_skipped = 0
        self.chunks_merged = 0

    @property
    def decoder(self):
        return self._decoder

    @property
    def canonical_len(self) -> int:
        return len(self._canonical)

    def feed_at(
        self, offset: int, chunk: BytesLike
    ) -> list:
        """合并覆盖 ``[offset, offset+len(chunk))`` 的分片，并驱动解码器。"""
        data = bytes(chunk)
        end = offset + len(data)
        if offset < 0:
            raise ValueError("offset must be non-negative")

        self.chunks_merged += 1

        # 重叠一致性校验（只比对此前已经落盘的区段）
        known_end = min(end, len(self._canonical))
        if offset < len(self._canonical):
            overlap_len = known_end - offset
            if self._canonical[offset:known_end] != data[:overlap_len]:
                raise OverlapMismatchError(
                    f"重叠区不一致: offset={offset} overlap={overlap_len}"
                )
            self.overlap_bytes_skipped += max(0, min(len(data), len(self._canonical) - offset))

        # 扩展规范缓冲并写入本分片
        if end > len(self._canonical):
            self._canonical.extend(b"\x00" * (end - len(self._canonical)))
        self._canonical[offset:end] = data

        # 仅把新增的连续后缀喂给底层解码器（重叠字节绝不二次喂入）
        new_bytes = bytes(self._canonical[self._fed_up_to :])
        self._fed_up_to = len(self._canonical)
        if new_bytes:
            return self._decoder.feed(new_bytes)
        return []

    def flush(self) -> list:
        return self._decoder.flush()
