"""解包器核心单元测试（标准库 unittest，无第三方依赖）。"""

import random
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from metro.corpus import (  # noqa: E402
    WireBuilder,
    build_accident_corpus,
    build_correct_corpus,
    fixed_chunks,
    overlap_feeds,
    random_cut_chunks,
)
from metro.decoder_fast import FastFrameDecoder, decode_block  # noqa: E402
from metro.decoder_pipeline import IncrementalCrcDecoder  # noqa: E402
from metro.naive import blind_trust_length_decode, reproduce_accident  # noqa: E402
from metro.protocol import MAGIC, build_frame, pack_header  # noqa: E402
from metro.resumable import OverlapSession  # noqa: E402
from metro.waveform import build_waveform_payload, summarize_payload  # noqa: E402


def recs(frames):
    return [(f.version, f.flags, f.station, f.seq, bytes(f.payload)) for f in frames]


class TestProtocol(unittest.TestCase):
    def test_header_size_and_magic(self):
        h = pack_header(2, 0, 1, 7, 123)
        self.assertEqual(len(h), 12)
        self.assertEqual(h[:2], MAGIC)

    def test_crc_tamper_detected(self):
        wire = bytearray(build_frame(seq=1, payload=b"hello-wave"))
        wire[20] ^= 0x01
        r = decode_block(bytes(wire))
        self.assertEqual([f.seq for f in r.frames], [])
        self.assertTrue(any(e.reason == "crc_mismatch" for e in r.events))

    def test_waveform_codec_roundtrip(self):
        payload = build_waveform_payload(6400.0, 0.42, n_samples=200,
                                          rng=random.Random(0))
        s = summarize_payload(payload)
        self.assertEqual(s.sample_count, 200)
        self.assertGreater(s.peak_current_a, 6000)
        self.assertAlmostEqual(s.insulation_mohm, 0.42, places=5)


class TestDecodersParity(unittest.TestCase):
    def setUp(self):
        self.corpus = build_correct_corpus(n=400, seed=4242)
        self.truth = [s.record() for s in self.corpus.specs]

    def assertAllMatch(self, frames, msg=None):
        self.assertEqual(recs(frames), self.truth, msg=msg)

    def test_batch_matches_truth(self):
        self.assertAllMatch(decode_block(self.corpus.stream).frames)

    def test_empty_and_zero_length(self):
        self.assertEqual(decode_block(b"").frames, [])
        dec = FastFrameDecoder()
        self.assertEqual(dec.feed(b""), [])
        wire = b"".join(build_frame(seq=i, payload=b"") for i in range(3))
        self.assertEqual(len(FastFrameDecoder().feed(wire)), 3)
        self.assertEqual(len(IncrementalCrcDecoder().feed(wire)), 3)

    def test_byte_drip_both_paths(self):
        for cls in (FastFrameDecoder, IncrementalCrcDecoder):
            dec = cls()
            out = []
            for b in self.corpus.stream:
                out.extend(dec.feed(bytes([b])))
            dec.flush()
            self.assertAllMatch(out, msg=cls.__name__)

    def test_random_cuts(self):
        chunks = list(random_cut_chunks(self.corpus.stream, 320, seed=7))
        self.assertGreaterEqual(len(chunks) - 1, 300)
        for cls in (FastFrameDecoder, IncrementalCrcDecoder):
            dec = cls()
            out = []
            for ch in chunks:
                out.extend(dec.feed(ch))
            dec.flush()
            self.assertAllMatch(out, msg=cls.__name__)

    def test_fixed_and_tiny_chunks(self):
        for size in (1, 2, 3, 7, 11, 64):
            dec = FastFrameDecoder()
            out = []
            for ch in fixed_chunks(self.corpus.stream, size):
                out.extend(dec.feed(ch))
            self.assertAllMatch(out, msg=f"size={size}")

    def test_pseudo_magic_in_payload_never_splits(self):
        # 每个含伪魔数的标准答案帧都必须按完整载荷还原
        r = decode_block(self.corpus.stream)
        pseudo_specs = [s for s in self.corpus.specs if s.has_pseudo_magic]
        self.assertGreater(len(pseudo_specs), 100)
        by_seq = {f.seq: f for f in r.frames}
        for s in pseudo_specs:
            self.assertEqual(bytes(by_seq[s.seq].payload), s.payload)

    def test_step_trace_exactly_one_byte(self):
        r = decode_block(self.corpus.stream)
        self.assertTrue(r.step_trace)
        self.assertTrue(all(nxt == pos + 1 for pos, nxt, _ in r.step_trace))
        dec = FastFrameDecoder()
        out = []
        for ch in fixed_chunks(self.corpus.stream, 5):
            out.extend(dec.feed(ch))
        self.assertAllMatch(out)
        self.assertTrue(all(nxt == pos + 1 for pos, nxt, _ in dec.step_trace))


class TestResyncAdversarial(unittest.TestCase):
    def test_embedded_valid_frame_inside_bad_span(self):
        g0 = build_frame(seq=0, payload=b"zero")
        inner = build_frame(station=2, seq=1, payload=b"INNER" * 8)
        g2 = build_frame(station=3, seq=2, payload=b"tail")
        body = bytearray(random.Random(3).randbytes(256))
        # 用无魔数填充覆盖，再把合法帧嵌进坏帧声明跨度
        for i, x in enumerate(body):
            body[i] = 0x40 + (i % 0x2F)
        body[40:40 + len(inner)] = inner
        bad = pack_header(2, 0, 9, 7, 256) + bytes(body) + b"\xDE\xAD\xBE\xEF"
        stream = g0 + bad + g2

        got = [f.seq for f in decode_block(stream).frames]
        self.assertEqual(got, [0, 1, 2])
        self.assertEqual(blind_trust_length_decode(stream), [0, 2])

        dec = IncrementalCrcDecoder()
        out = []
        for ch in fixed_chunks(stream, 29):
            out.extend(dec.feed(ch))
        self.assertEqual([f.seq for f in out], [0, 1, 2])

    def test_length_overrun_does_not_allocate_or_skip(self):
        stream = build_frame(seq=0, payload=b"pre") + pack_header(
            2, 0, 9, 7, 0xFFFFFFFF
        ) + b"\x00" * 16 + build_frame(station=2, seq=1, payload=b"post")
        r = decode_block(stream)
        self.assertEqual([f.seq for f in r.frames], [0, 1])
        self.assertTrue(any(e.reason == "length_overrun" for e in r.events))


class TestOverlap(unittest.TestCase):
    def test_overlap_session_no_dup_no_loss(self):
        corpus = build_correct_corpus(n=240, seed=55)
        feeds = overlap_feeds(corpus.stream, seed=9, max_overlap=192)
        for cls in (FastFrameDecoder, IncrementalCrcDecoder):
            sess = OverlapSession(cls())
            out = []
            for off, ch in feeds:
                out.extend(sess.feed_at(off, ch))
            self.assertEqual(recs(out), [s.record() for s in corpus.specs])
            keys = [(f.station, f.seq) for f in out]
            self.assertEqual(len(keys), len(set(keys)))
            self.assertGreater(sess.overlap_bytes_skipped, 0)

    def test_overlap_mismatch_raises(self):
        sess = OverlapSession(FastFrameDecoder())
        sess.feed_at(0, b"\x00\x01\x02\x03")
        with self.assertRaises(Exception):
            sess.feed_at(1, b"\xFF\xFF")  # 与已收 [1:3] 不一致


class TestNaiveAccident(unittest.TestCase):
    def test_half_frames_torn(self):
        corpus = build_accident_corpus(n=400, seed=11)
        rep = reproduce_accident(corpus)
        self.assertEqual(rep.frames_with_pseudo_magic, 200)
        self.assertEqual(rep.naive_crc_ok, 200)  # 仅无伪魔数的半数能盲切幸存
        self.assertEqual(len(decode_block(corpus.stream).frames), 400)


class TestWireBuilderCounts(unittest.TestCase):
    def test_builder_emits_exact_good_frames(self):
        b = WireBuilder(seed=1)
        for i in range(20):
            b.add_good(seq=i, payload=bytes([i]) * 4, inject_magic=0)
        c = b.build()
        self.assertEqual(c.n_frames, 20)
        self.assertEqual(len(decode_block(c.stream).frames), 20)


if __name__ == "__main__":
    unittest.main(verbosity=2)
