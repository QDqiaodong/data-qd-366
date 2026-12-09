"""Tests for ``Heap.reclaim_space`` and epoch-pinned views.

The capacity acceptance (4097 x 900 B receipts, two stopped handover
processes, 384 KiB / 2560 KiB budgets) is driven by an external scenario;
these tests lock the semantic contract of reclamation on small stores:
old views keep their opening bytes/generations across reclaim, later handles
stay stale, new views see the latest committed state, closed views do not
block a later reclaim, and external extents / holds keep working.
"""
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
import unittest

from record_heap import Heap, RecordID, StaleRecord

PROJECT = Path(__file__).resolve().parent


def logical_size(directory):
    root = Path(directory)
    return sum(p.stat().st_size for p in root.iterdir() if p.is_file())


class ReclaimFixture(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(__import__('tempfile').TemporaryDirectory()))
        self.path = self.root / 'heap.sqlite'
        self.heap = Heap.initialize(self.path, 64)
        rng = __import__('random').Random(4242)
        self.data = [rng.randbytes(892) + i.to_bytes(8, 'little') for i in range(24)]
        with self.heap.batch() as writer:
            self.handles = [writer.insert(blob) for blob in self.data]
        self.a = self.handles[0]   # page 1 slot 0 gen 1
        self.b = self.handles[1]   # page 2 slot 0 gen 1

    def round_corrections(self, count=24, tag=0):
        for i in range(count):
            payload = bytes([(tag + i) & 0xFF]) * 892 + (tag * 1000 + i).to_bytes(8, 'little')
            with self.heap.batch() as writer:
                writer.replace(self.a, payload)
        return payload

    def refill_b(self, payload, handle=None):
        with self.heap.batch() as writer:
            writer.delete(handle or self.b)
            new_b = writer.insert(payload)
        return new_b


class ReclaimSemanticsTests(ReclaimFixture):
    def test_reclaim_returns_none_and_is_repeatable(self):
        self.assertIsNone(self.heap.reclaim_space())
        self.assertIsNone(Heap(self.path).reclaim_space())
        with Heap(self.path).view() as view:
            self.assertEqual(view.get(self.a), self.data[0])

    def test_old_view_survives_reclaim_with_never_queried_receipts(self):
        with self.heap.view() as old:
            old_a0 = old.get(self.a)
            old_b0 = old.get(self.b)
            old_untouched = old.get(self.handles[20])
            self.round_corrections(32, tag=1)
            b1 = self.refill_b(b'B1' + b'x' * 898)  # 900 bytes
            a_final = self.round_corrections(32, tag=2)
            b2 = self.refill_b(b'B2' + b'y' * 898, b1)
            # Reclaim while the old view is open (same process).
            self.assertIsNone(self.heap.reclaim_space())
            # The old view reads exactly its opening snapshot, including a
            # receipt it had never queried before reclaim.
            self.assertEqual(old.get(self.a), old_a0)
            self.assertEqual(old.get(self.b), old_b0)
            self.assertEqual(old.get(self.handles[20]), old_untouched)
            with self.assertRaises(StaleRecord):
                old.get(b1)
            with self.assertRaises(StaleRecord):
                old.get(b2)
        # A freshly opened view sees the latest committed state.
        with Heap(self.path).view() as fresh:
            self.assertEqual(fresh.get(self.a), a_final)
            self.assertEqual(fresh.get(b2), b'B2' + b'y' * 898)
            with self.assertRaises(StaleRecord):
                fresh.get(self.b)
            with self.assertRaises(StaleRecord):
                fresh.get(b1)

    def test_reclaim_after_view_closed_succeeds_and_new_view_is_latest(self):
        with self.heap.view() as view:
            self.assertEqual(view.get(self.a), self.data[0])
        self.round_corrections(16, tag=7)
        b1 = self.refill_b(b'Z' * 900)
        self.assertIsNone(self.heap.reclaim_space())
        self.assertIsNone(Heap(self.path).reclaim_space())
        with Heap(self.path).view() as fresh:
            self.assertEqual(fresh.get(b1), b'Z' * 900)
            with self.assertRaises(StaleRecord):
                fresh.get(self.b)

    def test_reclaim_keeps_directory_small_after_wal_churn(self):
        with self.heap.view() as old:
            before = logical_size(self.root)
            self.round_corrections(120, tag=9)
            grown = logical_size(self.root)
            self.assertGreater(grown, before + 100_000)  # WAL/history churned
            self.heap.reclaim_space()
            after = logical_size(self.root)
            # The compacted directory stays close to the seeded baseline even
            # though the old view still pins the original A bytes.
            self.assertLess(after - before, 256 * 1024)
            self.assertEqual(old.get(self.a), self.data[0])

    def test_reclaim_with_external_extent_relocation(self):
        root = Path(self.enterContext(__import__('tempfile').TemporaryDirectory()))
        path = root / 'ext.sqlite'
        heap = Heap.initialize(path, 8)
        with heap.batch() as writer:
            h1 = writer.insert(b'A' * 500)
            h2 = writer.insert(b'B' * 500)  # shares page 1 slot 1 initially
        with heap.view() as old:
            self.assertEqual(old.get(h2), b'B' * 500)
            with heap.batch() as writer:
                writer.extend(h1, b'C' * 20)  # page pack relocates h2 to slot_blob
            heap.reclaim_space()
            self.assertEqual(old.get(h1), b'A' * 500)
            self.assertEqual(old.get(h2), b'B' * 500)
        with Heap(path).view() as fresh:
            self.assertEqual(fresh.get(h1), b'A' * 500 + b'C' * 20)
            self.assertEqual(fresh.get(h2), b'B' * 500)

    def test_reclaim_preserves_persistent_holds(self):
        self.heap.enable_holds(64 * 1024)
        self.assertIsNone(self.heap.hold('audit', [self.a, self.b]))
        with self.heap.view() as old:
            self.round_corrections(8, tag=3)
            self.heap.reclaim_space()
            self.assertEqual(old.get(self.a), self.data[0])
        self.assertEqual(self.heap.held_get('audit', self.a), self.data[0])
        self.assertEqual(self.heap.held_get('audit', self.b), self.data[1])


class ReclaimProcessTests(unittest.TestCase):
    """Cross-process view + independent reclaim, with the viewer SIGSTOPped."""

    def test_stopped_view_survives_maintenance_process(self):
        root = Path(self.enterContext(__import__('tempfile').TemporaryDirectory()))
        path = root / 'proc.sqlite'
        heap = Heap.initialize(path, 64)
        rng = __import__('random').Random(7)
        blobs = [rng.randbytes(892) + i.to_bytes(8, 'little') for i in range(40)]
        with heap.batch() as writer:
            handles = [writer.insert(b) for b in blobs]
        a0, b0, untouched = blobs[0], blobs[1], blobs[30]
        a = handles[0]
        b = handles[1]

        worker = root / 'worker.py'
        ready = root / 'ready.json'
        go = root / 'go'
        result = root / 'result.json'
        worker.write_text(
            "import json, sys, time\n"
            "sys.path.insert(0, %r)\n"
            "from pathlib import Path\n"
            "from record_heap import Heap, RecordID\n"
            "path, ready, go, result = sys.argv[1:5]\n"
            "with Heap(path).view() as view:\n"
            "    Path(ready).write_text(json.dumps({'pid': __import__('os').getpid()}))\n"
            "    while not Path(go).exists():\n"
            "        time.sleep(0.02)\n"
            "    out = {}\n"
            "    out['a'] = view.get(RecordID(1, 0, 1)).hex()\n"
            "    out['b0'] = view.get(RecordID(2, 0, 1)).hex()\n"
            "    out['u'] = view.get(RecordID(31, 0, 1)).hex()\n"
            "    try:\n"
            "        view.get(RecordID(2, 0, 2)); out['b1'] = 'readable'\n"
            "    except Exception as ex:\n"
            "        out['b1'] = type(ex).__name__\n"
            "    Path(result).write_text(json.dumps(out))\n" % str(PROJECT))
        proc = subprocess.Popen([sys.executable, '-B', str(worker),
                                str(path), str(ready), str(go), str(result)])
        try:
            for _ in range(250):
                if ready.exists():
                    break
                time.sleep(0.02)
            self.assertTrue(ready.exists(), 'worker did not open view')
            pid = json.loads(ready.read_text())['pid']
            proc.send_signal(signal.SIGSTOP)
            time.sleep(0.2)
            # Writer round while the viewer is frozen.
            for i in range(16):
                with heap.batch() as w:
                    w.replace(a, bytes([i]) * 900)
            with heap.batch() as w:
                w.delete(b)
                b1 = w.insert(b'B1' + b'q' * 898)
            self.assertEqual((b1.page, b1.slot, b1.generation), (2, 0, 2))
            # Independent maintenance process reclaims while the viewer is stopped.
            rec = subprocess.run(
                [sys.executable, '-B', '-c',
                 'import sys; sys.path.insert(0, %r); from record_heap import Heap; '
                 'Heap(sys.argv[1]).reclaim_space(); print("ok")' % str(PROJECT),
                 str(path)], capture_output=True, text=True, timeout=30)
            self.assertEqual(rec.returncode, 0, rec.stderr)
            self.assertIn('ok', rec.stdout)
            wal = root / 'proc.sqlite-wal'
            self.assertFalse(wal.exists() and wal.stat().st_size > 0)
            proc.send_signal(signal.SIGCONT)
            go.touch()
            for _ in range(250):
                if result.exists():
                    break
                time.sleep(0.02)
            self.assertTrue(result.exists(), 'worker did not answer')
            out = json.loads(result.read_text())
            self.assertEqual(bytes.fromhex(out['a']), a0)
            self.assertEqual(bytes.fromhex(out['b0']), b0)
            self.assertEqual(bytes.fromhex(out['u']), untouched)
            self.assertEqual(out['b1'], 'StaleRecord')
        finally:
            try:
                proc.send_signal(signal.SIGCONT)
            except (ProcessLookupError, OSError):
                pass
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)


if __name__ == '__main__':
    unittest.main()
