"""Tests for ``Heap.apply_corrections`` (streaming ``RCF1`` binary patches).

A calibration desk only knows the bytes that must be corrected and their
prior values, so a correction packet names page/slot/generation/offset/length
plus the old and new bytes and is applied only where the committed receipt
still matches.  These tests lock:

* framing and field validation -- bad header, out-of-range fields, conflicting
  overlaps, truncation, a wrong SHA-256 trailer and extra trailing bytes all
  raise ``PatchFormat`` and take precedence over content mismatches;
* content matching -- a stale handle, a receipt that is too short, or a wrong
  old byte raises ``StaleRecord`` and changes nothing;
* atomic, generation-preserving application -- disjoint and consistently
  overlapping fragments take effect together, unspecified bytes, handles and
  the page quota survive, and the hold quota still applies (``HoldFull``);
* the handover contract -- a view opened while a packet is paused at its tail
  reads the original receipts, keeps that snapshot through a later
  ``reclaim_space`` (including never-read receipts), while new views and later
  corrections see the new bytes;
* the load envelope -- an 8192-fragment packet over one-page 900-byte receipts
  adds under 12 MiB of peak RSS to a fresh Linux process.
"""
import hashlib
import io
import os
import json
import struct
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from record_heap import (
    Heap,
    HeapError,
    HoldFull,
    MAX_RECORD_PAYLOAD,
    PatchFormat,
    RecordID,
    StaleRecord,
    encode_page,
)

PROJECT = Path(__file__).resolve().parent


def field(page, slot, generation, offset, length):
    return struct.pack('>IHIHH', page, slot, generation, offset, length)


def fragment(record, offset, old, new):
    return field(record.page, record.slot, record.generation, offset, len(old)) + old + new


def raw_fragment(page, slot, generation, offset, old, new):
    return field(page, slot, generation, offset, len(old)) + old + new


def build_packet(fragments, count=None, magic=b'RCF1', trailer=b''):
    number = len(fragments) if count is None else count
    body = magic + struct.pack('>I', number) + b''.join(fragments)
    return body + hashlib.sha256(body).digest() + trailer


def corrupt_digest(packet):
    return packet[:-1] + bytes([packet[-1] ^ 1])


class ChunkedReader:
    """A source that only ever serves short reads (never the full request)."""

    def __init__(self, data, chunk=5):
        self.data = data
        self.chunk = chunk
        self.pos = 0

    def read(self, n):
        out = self.data[self.pos:self.pos + min(n, self.chunk)]
        self.pos += len(out)
        return out


class BlockingTail:
    """Streams the whole packet, then blocks the end-of-stream probe.

    The correction writer therefore finishes parsing every byte (and reaches
    the packet tail) while holding no database transaction, and stays parked
    until ``release()`` lets the final end-of-stream check return.  This is
    the exact "calibration desk stopped at the packet tail" state in which a
    clerk must be able to open a fresh view in another process.
    """

    def __init__(self, data):
        import threading
        self.data = data
        self.pos = 0
        self.parked = threading.Event()
        self._release = threading.Event()

    def read(self, n):
        if self.pos < len(self.data):
            out = self.data[self.pos:self.pos + min(n, 4096)]
            self.pos += len(out)
            return out
        self.parked.set()
        self._release.wait()
        return b''

    def release(self):
        self._release.set()


class CorrectionFixture(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.path = self.root / 'heap.sqlite'
        self.heap = Heap.initialize(self.path, 16)
        with self.heap.batch() as writer:
            self.first = writer.insert(b'alpha-one receipt bytes here!!')
            self.second = writer.insert(b'beta-two receipt contents!!!')
        self.first_old = b'alpha-one receipt bytes here!!'
        self.second_old = b'beta-two receipt contents!!!'

    def apply(self, fragments, **kwargs):
        return self.heap.apply_corrections(
            ChunkedReader(build_packet(fragments, **kwargs)))


class PacketFormatTests(CorrectionFixture):
    def assert_patch_format(self, packet_bytes):
        with self.assertRaises(PatchFormat):
            self.heap.apply_corrections(ChunkedReader(packet_bytes))

    def test_bad_magic_and_fragment_count(self):
        good = fragment(self.first, 0, b'alpha', b'ALPHA')
        self.assert_patch_format(build_packet([good], magic=b'XXXX'))
        self.assert_patch_format(build_packet([], count=0))
        self.assert_patch_format(build_packet([good], count=16385))

    def test_out_of_range_fields(self):
        r = self.first
        # Page beyond the heap's 16-page quota.
        self.assert_patch_format(build_packet([raw_fragment(17, 0, 1, 0, b'a', b'z')]))
        # Slot index beyond anything a page directory can name.
        self.assert_patch_format(build_packet([raw_fragment(1, 200, 1, 0, b'a', b'z')]))
        # Generation zero is never a live incarnation.
        self.assert_patch_format(build_packet([raw_fragment(1, 0, 0, 0, b'a', b'z')]))
        # A nonempty segment is mandatory.
        zero_length = field(1, 0, 1, 0, 0)
        body = b'RCF1' + struct.pack('>I', 1) + zero_length
        self.assert_patch_format(body + hashlib.sha256(body).digest())
        # Segment end beyond the representable record payload.
        over = field(1, 0, 1, MAX_RECORD_PAYLOAD - 1, 4) + b'abcd' + b'wxyz'
        body = b'RCF1' + struct.pack('>I', 1) + over
        self.assert_patch_format(body + hashlib.sha256(body).digest())

    def test_truncation_and_trailing_bytes(self):
        good = build_packet([fragment(self.first, 0, b'alpha', b'ALPHA')])
        self.assert_patch_format(good[:8])           # header cut
        self.assert_patch_format(good[:-1])          # digest cut
        self.assert_patch_format(good[:-40])         # trailer wholly missing
        self.assert_patch_format(build_packet(
            [fragment(self.first, 0, b'alpha', b'ALPHA')], trailer=b'Q'))

    def test_wrong_digest(self):
        good = build_packet([fragment(self.first, 0, b'alpha', b'ALPHA')])
        self.assert_patch_format(corrupt_digest(good))

    def test_conflicting_overlaps_are_format_errors(self):
        # Same handle, overlapping ranges whose old bytes disagree.
        f1 = raw_fragment(1, 0, 1, 0, b'0123', b'ABCD')
        f2 = raw_fragment(1, 0, 1, 2, b'XX23', b'YYZZ')
        self.assert_patch_format(build_packet([f1, f2]))
        # Agreeing old bytes but disagreeing new bytes in the overlap.
        f1 = raw_fragment(1, 0, 1, 0, b'0123', b'ABCD')
        f2 = raw_fragment(1, 0, 1, 2, b'2345', b'QQZZ')
        self.assert_patch_format(build_packet([f1, f2]))

    def test_format_error_precedes_stale_content(self):
        # Both structurally invalid (page out of range) and unmatchable: the
        # format failure must win.
        packet = build_packet([raw_fragment(99, 0, 99, 0, b'a', b'z')])
        self.assert_patch_format(packet)

    def test_source_must_be_a_byte_stream(self):
        with self.assertRaises(PatchFormat):
            self.heap.apply_corrections(12345)
        with self.assertRaises(PatchFormat):
            self.heap.apply_corrections(io.StringIO('not bytes'))

    def test_failure_changes_nothing(self):
        bad = corrupt_digest(build_packet(
            [fragment(self.first, 0, b'alpha', b'ALPHA')]))
        self.assert_patch_format(bad)
        with Heap(self.path).view() as view:
            self.assertEqual(view.get(self.first), self.first_old)
            self.assertEqual(view.get(self.second), self.second_old)


class CorrectionApplicationTests(CorrectionFixture):
    def test_disjoint_fragments_on_two_records_apply_together(self):
        f1 = fragment(self.first, 0, b'alpha-one', b'ALPHA-ONE')
        f2 = fragment(self.second, 9, b'receipt con', b'RECEIPT CON')
        self.assertIsNone(self.apply([f1, f2]))
        with Heap(self.path).view() as view:
            self.assertEqual(view.get(self.first), b'ALPHA-ONE receipt bytes here!!')
            self.assertEqual(view.get(self.second), b'beta-two RECEIPT CONtents!!!')

    def test_consistent_overlap_corrects_each_byte_once(self):
        record = self.first
        with self.heap.batch() as writer:
            writer.replace(record, b'0123456789ABCDEF')
        f1 = raw_fragment(1, 0, 1, 0, b'01234', b'abcde')
        f2 = raw_fragment(1, 0, 1, 3, b'34567', b'defgh')  # overlap '34'/'de'
        self.assertIsNone(self.apply([f1, f2]))
        with Heap(self.path).view() as view:
            self.assertEqual(view.get(record), b'abcdefgh89ABCDEF')

    def test_unspecified_bytes_handles_and_quota_are_preserved(self):
        before = (self.first.page, self.first.slot, self.first.generation)
        f = fragment(self.first, 6, b'one', b'ONE')
        self.assertIsNone(self.apply([f]))
        self.assertEqual(
            (self.first.page, self.first.slot, self.first.generation), before)
        with Heap(self.path).view() as view:
            self.assertEqual(view.get(self.first), b'alpha-ONE receipt bytes here!!')
            # The second receipt is wholly untouched.
            self.assertEqual(view.get(self.second), self.second_old)

    def test_reopen_reads_correction_through_original_handle(self):
        self.assertIsNone(self.apply(
            [fragment(self.first, 0, b'alpha-one', b'ALPHA-ONE')]))
        with Heap(self.path).view() as view:
            self.assertEqual(view.get(self.first), b'ALPHA-ONE receipt bytes here!!')

    def test_stale_handle_short_receipt_and_wrong_old_bytes(self):
        # Valid checksum, but the old bytes no longer match.
        with self.assertRaises(StaleRecord):
            self.apply([fragment(self.first, 0, b'alpha-XXX', b'zzzzzzzzz')])
        # A structurally valid but dead generation.
        with self.assertRaises(StaleRecord):
            self.apply([raw_fragment(1, 0, 4242, 0, b'alpha', b'zzzzz')])
        # Segment inside the payload envelope but past this short receipt.
        with self.assertRaises(StaleRecord):
            self.apply([raw_fragment(1, 0, 1, 28, b'abc', b'XYZ')])
        # A page the quota permits but which was never allocated.
        with self.assertRaises(StaleRecord):
            self.apply([raw_fragment(16, 0, 1, 0, b'a', b'z')])
        with Heap(self.path).view() as view:
            self.assertEqual(view.get(self.first), self.first_old)

    def test_attendant_correction_outside_segments_is_kept(self):
        # An attendant already changed the prefix; the desk's segment sits in
        # the middle and must leave the attendant's bytes alone.
        with self.heap.batch() as writer:
            writer.replace(self.second, b'beta-TWO receipt contents!!!')
        current = b'beta-TWO receipt contents!!!'
        f = fragment(self.second, 9, b'receipt con', b'RECEIPT CON')
        self.assertIsNone(self.apply([f]))
        with Heap(self.path).view() as view:
            self.assertEqual(view.get(self.second), b'beta-TWO RECEIPT CONtents!!!')

    def test_external_extent_record_is_corrected(self):
        small = Heap.initialize(self.root / 'small.sqlite', 2)
        with small.batch() as writer:
            h1 = writer.insert(b'A' * 500)
            h2 = writer.insert(b'B' * 500)
        with small.batch() as writer:
            writer.extend(h1, b'C' * 20)  # repacks h2 into slot_blob
        f = fragment(h2, 100, b'B' * 10, b'X' * 10)
        self.assertIsNone(small.apply_corrections(ChunkedReader(build_packet([f]))))
        with small.view() as view:
            self.assertEqual(view.get(h2), b'B' * 100 + b'X' * 10 + b'B' * 390)
            self.assertEqual(view.get(h1), b'A' * 500 + b'C' * 20)


class HoldQuotaCorrectionTests(CorrectionFixture):
    def test_over_quota_packet_raises_holdfull_and_rolls_back(self):
        self.heap.enable_holds(8)
        self.heap.hold('audit', [self.first])
        f = fragment(self.first, 0, b'alpha-one', b'Z' * 9)
        with self.assertRaises(HoldFull):
            self.apply([f])
        with Heap(self.path).view() as view:
            self.assertEqual(view.get(self.first), self.first_old)
        self.assertEqual(self.heap.held_get('audit', self.first), self.first_old)

    def test_patch_format_is_a_heap_error(self):
        self.assertTrue(issubclass(PatchFormat, HeapError))


def seed_one_page_receipts(path, count):
    """Write ``count`` pages, each holding one 900-byte slot-0 gen-1 record.

    The pages are encoded directly (the ordinary batch inserter is quadratic
    over the heap) so the load test stays cheap; handles are
    ``RecordID(page=i+1, slot=0, generation=1)``.
    """
    import random
    import sqlite3
    heap = Heap.initialize(path, count)
    rng = random.Random(2024)
    conn = sqlite3.connect(path)
    try:
        contents = []
        for page in range(1, count + 1):
            data = rng.randbytes(892) + (page - 1).to_bytes(8, 'little')
            contents.append(data)
            conn.execute('INSERT INTO page(id, body) VALUES (?, ?)',
                         (page, bytes(encode_page([(1, data)]))))
        conn.commit()
    finally:
        conn.close()
    return contents


class ProcessHandoverTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.path = self.root / 'handover.sqlite'
        self.heap = Heap.initialize(self.path, 16)
        with self.heap.batch() as writer:
            self.first = writer.insert(b'alpha-one receipt bytes here!!')
            self.second = writer.insert(b'beta-two receipt contents!!!')
        # The attendant previously corrected the second receipt; those bytes
        # outside the calibration segments must survive.
        with self.heap.batch() as writer:
            writer.replace(self.second, b'beta-TWO receipt contents!!!')
        self.first_old = b'alpha-one receipt bytes here!!'
        self.second_old = b'beta-TWO receipt contents!!!'

    def _packet(self):
        f1 = fragment(self.first, 0, b'alpha-one', b'ALPHA-ONE')
        f2 = fragment(self.first, 10, b'receipt byt', b'RECEIPT BYT')
        f3 = fragment(self.second, 9, b'receipt con', b'RECEIPT CON')
        return build_packet([f1, f2, f3])

    def test_view_during_paused_packet_then_reclaim_snapshot(self):
        import threading
        # 1. A packet with a wrong trailer is refused first.
        with self.assertRaises(PatchFormat):
            self.heap.apply_corrections(io.BytesIO(corrupt_digest(self._packet())))

        # 2. The writer is genuinely parked at the packet tail (all bytes
        #    parsed, nothing committed yet).  A separate process must open a
        #    fresh view and read an original receipt within two seconds.
        source = BlockingTail(self._packet())
        writer_error = []

        def run_apply():
            try:
                self.heap.apply_corrections(source)
            except BaseException as exc:  # noqa: BLE001 - reported by the test
                writer_error.append(exc)

        worker_thread = threading.Thread(target=run_apply)
        worker_thread.start()
        self.assertTrue(source.parked.wait(timeout=5), 'writer never reached the tail')

        viewer = self.root / 'viewer.py'
        result = self.root / 'view.json'
        viewer.write_text(
            "import json, sys, time\n"
            "sys.path.insert(0, %r)\n"
            "from record_heap import Heap, RecordID\n"
            "path, result = sys.argv[1:3]\n"
            "started = time.monotonic()\n"
            "with Heap(path).view() as view:\n"
            "    out = {\n"
            "        'elapsed': time.monotonic() - started,\n"
            "        'first': view.get(RecordID(%d, %d, %d)).hex(),\n"
            "        'second': view.get(RecordID(%d, %d, %d)).hex()}\n"
            "open(result, 'w').write(json.dumps(out))\n"
            % (str(PROJECT),
               self.first.page, self.first.slot, self.first.generation,
               self.second.page, self.second.slot, self.second.generation))
        completed = subprocess.run(
            [sys.executable, '-B', str(viewer), str(self.path), str(result)],
            capture_output=True, text=True, timeout=15)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        seen = json.loads(result.read_text())
        # Open + first read while the writer is parked at the tail.
        self.assertLess(seen['elapsed'], 2.0)
        self.assertEqual(bytes.fromhex(seen['first']), self.first_old)
        self.assertEqual(bytes.fromhex(seen['second']), self.second_old)

        # 3. Release the tail: the packet is then applied atomically.
        source.release()
        worker_thread.join(timeout=15)
        self.assertEqual(writer_error, [])
        with Heap(self.path).view() as view:
            self.assertEqual(view.get(self.first), b'ALPHA-ONE RECEIPT BYTes here!!')
            self.assertEqual(view.get(self.second), b'beta-TWO RECEIPT CONtents!!!')

        # 4. A view opened before reclaim keeps its opening bytes through
        #    reclaim, including a receipt it has not read yet.
        with self.heap.view() as old:
            self.heap.reclaim_space()
            self.assertEqual(old.get(self.first), b'ALPHA-ONE RECEIPT BYTes here!!')
            self.assertEqual(old.get(self.second), b'beta-TWO RECEIPT CONtents!!!')
        # 5. New views see only the corrected receipts; the attendant's
        #    out-of-segment bytes are still present.
        with Heap(self.path).view() as fresh:
            self.assertEqual(fresh.get(self.first), b'ALPHA-ONE RECEIPT BYTes here!!')
            self.assertEqual(fresh.get(self.second), b'beta-TWO RECEIPT CONtents!!!')

        # 6. A checksum-valid packet carrying stale old bytes changes nothing.
        stale = build_packet([
            fragment(self.first, 0, b'alpha-one', b'xxxxxxxxx')])
        with self.assertRaises(StaleRecord):
            self.heap.apply_corrections(io.BytesIO(stale))
        with Heap(self.path).view() as view:
            self.assertEqual(view.get(self.first), b'ALPHA-ONE RECEIPT BYTes here!!')
            self.assertEqual(view.get(self.second), b'beta-TWO RECEIPT CONtents!!!')


class LargePacketRssTests(unittest.TestCase):
    COUNT = 8192
    RSS_LIMIT_MIB = 12

    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.heap_path = self.root / 'large.sqlite'
        self.contents = seed_one_page_receipts(self.heap_path, self.COUNT)
        self.packet_path = self.root / 'patch.rcf1'
        self._write_packet()

    def _write_packet(self):
        import random
        rng_old = random.Random(2024)       # matches the seeded receipt bytes
        rng_new = random.Random(99)
        with open(self.packet_path, 'wb') as out:
            head = b'RCF1' + struct.pack('>I', self.COUNT)
            out.write(head)
            hasher = hashlib.sha256(head)
            for page in range(1, self.COUNT + 1):
                old = rng_old.randbytes(892) + (page - 1).to_bytes(8, 'little')
                self.assertEqual(old, self.contents[page - 1])
                new = rng_new.randbytes(892) + (page - 1).to_bytes(8, 'little')
                chunk = field(page, 0, 1, 0, 900) + old + new
                out.write(chunk)
                hasher.update(chunk)
            out.write(hasher.digest())

    def test_peak_rss_delta_under_budget(self):
        runner = PROJECT / '_correction_rss_runner.py'
        completed = subprocess.run(
            [sys.executable, '-B', str(runner), str(self.heap_path),
             str(self.packet_path)],
            capture_output=True, text=True, timeout=120)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        delta_mib = float(completed.stdout.strip())
        self.assertLess(delta_mib, self.RSS_LIMIT_MIB)
        # Every receipt is corrected and every original handle still resolves.
        import random
        rng_new = random.Random(99)
        with Heap(self.heap_path).view() as view:
            for page in range(1, self.COUNT + 1):
                expected = rng_new.randbytes(892) + (page - 1).to_bytes(8, 'little')
                self.assertEqual(view.get(RecordID(page, 0, 1)), expected)


if __name__ == '__main__':
    unittest.main()
