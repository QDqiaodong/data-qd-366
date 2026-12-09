"""Tests for ``Heap.salvage``.

The acceptance scenario is a stopped, damaged repository: two same-fingerprint
slots on one page contend for one valid inline range while only one has a
matching committed version; another slot has an out-of-bounds length and only
a same-generation but wrong old commit.  Salvage must rescue just the
verifiable slot and a healthy neighbour, leave the rest lost, then allow
ordinary writes to the freed/retired slots with generations advancing past the
pre-accident confirmed ones.  A separate load test renders 16384 one-page
900-byte receipts, supplies the catalog in reverse, and checks the peak RSS
growth of a fresh Linux process stays within 10 MiB.
"""
import hashlib
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from record_heap import (
    ENTRY,
    HEADER,
    Heap,
    HeapError,
    MAX_SALVAGE_CATALOG,
    PAGE_SIZE,
    RecordID,
    StaleRecord,
)

PROJECT = Path(__file__).resolve().parent


def fingerprint(data):
    return hashlib.sha256(data).hexdigest()


def page_body(path, page):
    conn = sqlite3.connect(path)
    try:
        raw = conn.execute('SELECT body FROM page WHERE id=?', (page,)).fetchone()[0]
    finally:
        conn.close()
    return raw


def set_page_body(path, page, raw):
    conn = sqlite3.connect(path)
    try:
        conn.execute('UPDATE page SET body=? WHERE id=?', (raw, page))
        conn.commit()
    finally:
        conn.close()


def set_entry(raw, slot, generation, offset, size):
    raw = bytearray(raw)
    ENTRY.pack_into(raw, HEADER.size + slot * ENTRY.size, generation, offset, size)
    return bytes(raw)


def set_history(path, page, slot, generation, data):
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            'UPDATE slot_hist SET data=? WHERE page=? AND slot=? AND generation=?',
            (data, page, slot, generation))
        conn.commit()
    finally:
        conn.close()


def clear_history(path):
    conn = sqlite3.connect(path)
    try:
        conn.execute('DELETE FROM slot_hist')
        conn.commit()
    finally:
        conn.close()


class SalvageFixture(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.source = self.root / 'source.sqlite'
        self.target = self.root / 'target.sqlite'
        self.heap = Heap.initialize(self.source, 16)

    def insert(self, *datas):
        with self.heap.batch() as writer:
            return [writer.insert(data) for data in datas]

    def salvage(self, catalog, target=None):
        return Heap(self.source).salvage(target or self.target, catalog)


class ContentionAcceptanceTests(SalvageFixture):
    def test_only_verifiable_contender_and_healthy_neighbour_survive(self):
        slot0, slot1, slot2, slot3 = self.insert(
            b'A' * 30, b'B' * 30, b'C' * 30, b'D' * 30)
        # A receipt that was retired before the accident (catalog says None).
        with self.heap.batch() as writer:
            retired_slot = writer.insert(b'R' * 30)
        with self.heap.batch() as writer:
            writer.delete(retired_slot)
        raw = page_body(self.source, 1)
        base = HEADER.size + 5 * ENTRY.size  # page now has 5 entries
        # Slot 0 claims slot 1's exact valid range, so that span proves neither.
        _, offset, size = ENTRY.unpack_from(raw, HEADER.size + ENTRY.size)
        raw = set_entry(raw, 0, 1, offset, size)
        # Slot 2's length runs past the page, but its healthy siblings remain.
        raw = set_entry(raw, 2, 1, base, 5000)
        set_page_body(self.source, 1, raw)
        # Only slot 0 has a matching committed version for the contested span.
        set_history(self.source, 1, 0, 1, b'B' * 30)
        set_history(self.source, 1, 1, 1, b'Q' * 30)
        set_history(self.source, 1, 2, 1, b'Y' * 30)
        catalog = [
            (slot0, fingerprint(b'B' * 30)),
            (slot1, fingerprint(b'B' * 30)),
            (slot2, fingerprint(b'C' * 30)),
            (slot3, fingerprint(b'D' * 30)),
            (retired_slot, None),
        ]
        restored, lost = self.salvage(iter(catalog))
        self.assertEqual(restored, (slot0, slot3))
        self.assertEqual(lost, (slot1, slot2))

        reopened = Heap(self.target)
        with reopened.view() as view:
            self.assertEqual(view.get(slot0), b'B' * 30)
            self.assertEqual(view.get(slot3), b'D' * 30)
            for stale in (slot1, slot2):
                with self.assertRaises(StaleRecord):
                    view.get(stale)

        # Rewrite into the lost slot *and* a retired slot: reuse advances past
        # each pre-accident confirmed generation, and the old handles stay
        # stale while a plain view reads the new handles.
        with reopened.batch() as writer:
            new_id = writer.insert(b'NEW' * 10)      # lost slot 1 -> gen 2
            new_id2 = writer.insert(b'NEW2' * 10)    # lost slot 2 -> gen 2
            retired_new = writer.insert(b'RET' * 10)  # retired slot 4 -> gen 2
        self.assertEqual(
            (new_id.page, new_id.slot, new_id.generation), (1, 1, 2))
        self.assertEqual(
            (new_id2.page, new_id2.slot, new_id2.generation), (1, 2, 2))
        self.assertEqual(
            (retired_new.page, retired_new.slot, retired_new.generation),
            (1, 4, 2))
        with reopened.view() as view:
            self.assertEqual(view.get(new_id), b'NEW' * 10)
            self.assertEqual(view.get(new_id2), b'NEW2' * 10)
            self.assertEqual(view.get(retired_new), b'RET' * 10)
            for stale in (slot1, slot2, retired_slot):
                with self.assertRaises(StaleRecord):
                    view.get(stale)

    def test_retired_slot_is_never_delivered_even_with_history(self):
        live, retired = self.insert(b'L' * 30, b'R' * 30)
        with self.heap.batch() as writer:
            writer.delete(retired)
        catalog = [(retired, None), (live, fingerprint(b'L' * 30))]
        restored, lost = self.salvage(iter(catalog))
        self.assertEqual(restored, (live,))
        self.assertEqual(lost, ())
        with Heap(self.target).view() as view:
            with self.assertRaises(StaleRecord):
                view.get(retired)

    def test_catalog_order_is_preserved(self):
        a, b, c = self.insert(b'A' * 30, b'B' * 30, b'C' * 30)
        catalog = [
            (c, fingerprint(b'C' * 30)),
            (a, fingerprint(b'A' * 30)),
            (b, fingerprint(b'B' * 30)),
        ]
        restored, lost = self.salvage(iter(catalog))
        self.assertEqual(restored, (c, a, b))
        self.assertEqual(lost, ())


class SourceEvidenceTests(SalvageFixture):
    def test_broken_header_disables_inline_but_not_history(self):
        a, b = self.insert(b'A' * 30, b'B' * 30)
        clear_history(self.source)
        raw = bytearray(page_body(self.source, 1))
        raw[0:4] = b'XXXX'
        set_page_body(self.source, 1, bytes(raw))
        catalog = [(a, fingerprint(b'A' * 30)), (b, fingerprint(b'B' * 30))]
        restored, lost = self.salvage(iter(catalog))
        self.assertEqual((restored, lost), ((), (a, b)))

        # A matching committed version still proves a slot on a broken page.
        conn = sqlite3.connect(self.source)
        conn.execute(
            'INSERT INTO slot_hist(page, slot, epoch, generation, data) '
            'VALUES (1, 0, 100, 1, ?)', (b'A' * 30,))
        conn.commit()
        conn.close()
        restored, lost = self.salvage(iter(catalog), self.root / 'target2.sqlite')
        self.assertEqual((restored, lost), ((a,), (b,)))

    def test_relocated_bytes_survive_a_broken_header(self):
        first, second = self.insert(b'X' * 500, b'Y' * 500)
        with self.heap.batch() as writer:
            writer.extend(first, b'Z' * 20)
        conn = sqlite3.connect(self.source)
        try:
            blobs = conn.execute(
                'SELECT page, slot, generation, data FROM slot_blob').fetchall()
        finally:
            conn.close()
        self.assertTrue(blobs)
        for page, _slot, _generation, _data in blobs:
            raw = bytearray(page_body(self.source, page))
            raw[0:4] = b'XXXX'
            set_page_body(self.source, page, bytes(raw))
        clear_history(self.source)
        catalog = [(RecordID(page, slot, generation), fingerprint(bytes(data)))
                   for page, slot, generation, data in blobs]
        restored, lost = self.salvage(iter(catalog))
        self.assertEqual(restored, tuple(record for record, _ in catalog))
        self.assertEqual(lost, ())
        with Heap(self.target).view() as view:
            for page, slot, generation, data in blobs:
                self.assertEqual(
                    view.get(RecordID(page, slot, generation)), bytes(data))

    def test_same_generation_wrong_bytes_stay_lost(self):
        a = self.insert(b'A' * 30)[0]
        raw = set_entry(page_body(self.source, 1), 0, 1,
                        HEADER.size + ENTRY.size, 5000)
        set_page_body(self.source, 1, raw)
        set_history(self.source, 1, 0, 1, b'X' * 30)  # wrong same-gen bytes
        restored, lost = self.salvage(iter([(a, fingerprint(b'A' * 30))]))
        self.assertEqual((restored, lost), ((), (a,)))

    def test_source_persistent_content_is_untouched(self):
        a, b = self.insert(b'A' * 30, b'B' * 30)

        def digest(path):
            return hashlib.sha256(Path(path).read_bytes()).hexdigest()

        before = {p.name: digest(p) for p in self.root.iterdir()
                  if p.name.startswith('source')}
        self.salvage(iter([(a, fingerprint(b'A' * 30)),
                           (b, fingerprint(b'B' * 30))]))
        after = {p.name: digest(p) for p in self.root.iterdir()
                 if p.name.startswith('source')}
        self.assertEqual(before, after)


class ValidationTests(SalvageFixture):
    def test_rejects_bad_catalogs_and_targets(self):
        a, b = self.insert(b'A' * 30, b'B' * 30)
        cases = [
            iter([]),
            iter([(a, fingerprint(b'A' * 30)), (a, fingerprint(b'A' * 30))]),
            iter([(RecordID(1, 0, 0), fingerprint(b'A' * 30))]),
            iter([(a, 'not-a-fingerprint')]),
            iter([(a, 'AB' * 32)]),
            iter([(RecordID(1, i, 1), None)
                  for i in range(MAX_SALVAGE_CATALOG + 1)]),
        ]
        for catalog in cases:
            with self.assertRaises(HeapError):
                self.salvage(catalog, self.root / 'reject.sqlite')
        with self.assertRaises(HeapError):
            self.salvage(iter([(a, fingerprint(b'A' * 30))]), self.source)
        official = self.root / 'official.sqlite'
        Heap.initialize(official, 4)
        with self.assertRaises(HeapError):
            self.salvage(iter([(a, fingerprint(b'A' * 30))]), official)

    def test_empty_catalog_and_missing_handle_type(self):
        self.insert(b'A' * 10)
        with self.assertRaises(HeapError):
            self.salvage(iter([]))
        with self.assertRaises(HeapError):
            self.salvage(iter([(b'not-a-handle', None)]), self.root / 'x.sqlite')


class InterruptedBuildTests(SalvageFixture):
    def _make_building_target(self):
        conn = sqlite3.connect(self.target)
        conn.executescript(
            'CREATE TABLE geometry (id INTEGER PRIMARY KEY CHECK(id=1), max_pages INTEGER NOT NULL);'
            'CREATE TABLE page (id INTEGER PRIMARY KEY, body BLOB NOT NULL);'
            'CREATE TABLE slot_blob (page INTEGER NOT NULL, slot INTEGER NOT NULL, generation INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY(page,slot));'
            'CREATE TABLE heap_meta (id INTEGER PRIMARY KEY CHECK(id=1), epoch INTEGER NOT NULL DEFAULT 0);'
            'CREATE TABLE slot_hist (page INTEGER NOT NULL, slot INTEGER NOT NULL, epoch INTEGER NOT NULL, generation INTEGER NOT NULL, data BLOB, PRIMARY KEY(page,slot,epoch));'
            'CREATE TABLE view_session (view_id TEXT PRIMARY KEY, epoch INTEGER NOT NULL, pid INTEGER NOT NULL);'
            'CREATE TABLE salvage_state (id INTEGER PRIMARY KEY CHECK(id=1), phase TEXT NOT NULL);'
            'INSERT INTO geometry VALUES (1, 16);'
            'INSERT INTO heap_meta(id, epoch) VALUES (1, 1);'
            "INSERT INTO salvage_state VALUES (1, 'building');")
        conn.commit()
        conn.close()

    def test_incomplete_target_is_refused_then_retried(self):
        a, b = self.insert(b'A' * 30, b'B' * 30)
        self._make_building_target()
        with self.assertRaises(HeapError):
            with Heap(self.target).view() as view:
                view.get(a)
        with self.assertRaises(HeapError):
            with Heap(self.target).batch() as writer:
                writer.insert(b'x')
        catalog = [(a, fingerprint(b'A' * 30)), (b, fingerprint(b'B' * 30))]
        restored, lost = self.salvage(iter(catalog))
        self.assertEqual((restored, lost), ((a, b), ()))
        with Heap(self.target).view() as view:
            self.assertEqual(view.get(a), b'A' * 30)

    def test_successful_build_exits_and_reopens(self):
        code = (
            "import hashlib, sys\n"
            "sys.path.insert(0, %r)\n"
            "from record_heap import Heap, RecordID\n"
            "Heap(sys.argv[1]).salvage(sys.argv[2], iter([\n"
            "    (RecordID(1, 0, 1), hashlib.sha256(b'A' * 30).hexdigest()),\n"
            "    (RecordID(1, 1, 1), hashlib.sha256(b'B' * 30).hexdigest()),\n"
            "]))\n" % str(PROJECT))
        self.insert(b'A' * 30, b'B' * 30)
        result = subprocess.run(
            [sys.executable, '-B', '-c', code, str(self.source), str(self.target)],
            capture_output=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr)
        with Heap(self.target).batch() as writer:
            new_id = writer.insert(b'N' * 30)
        with Heap(self.target).view() as view:
            self.assertEqual(view.get(new_id), b'N' * 30)
            self.assertEqual(view.get(RecordID(1, 0, 1)), b'A' * 30)


class LoadTests(unittest.TestCase):
    """16384 one-page 900-byte receipts, reverse catalog, 10 MiB RSS budget."""

    COUNT = 16384
    RECEIPT = 900

    @staticmethod
    def _data_for(index):
        return index.to_bytes(4, 'little') * (LoadTests.RECEIPT // 4)

    def test_reverse_catalog_and_rss_budget(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        source = root / 'source.sqlite'
        target = root / 'target.sqlite'
        heap = Heap.initialize(source, self.COUNT)
        conn = sqlite3.connect(source)
        try:
            conn.execute('BEGIN IMMEDIATE')
            for index in range(self.COUNT):
                data = self._data_for(index)
                raw = bytearray(PAGE_SIZE)
                HEADER.pack_into(raw, 0, b'HP01', 1)
                ENTRY.pack_into(raw, HEADER.size, 1,
                                HEADER.size + ENTRY.size, len(data))
                raw[HEADER.size + ENTRY.size:] = data
                conn.execute('INSERT INTO page VALUES (?,?)',
                             (index + 1, bytes(raw)))
                conn.execute(
                    'INSERT INTO slot_hist(page, slot, epoch, generation, data) '
                    'VALUES (?,?,?,?,?)', (index + 1, 0, 1, 1, data))
            conn.execute('UPDATE heap_meta SET epoch=1 WHERE id=1')
            conn.commit()
        finally:
            conn.close()

        worker = root / 'worker.py'
        worker.write_text(
            "import hashlib, json, sys\n"
            "sys.path.insert(0, %r)\n"
            "from pathlib import Path\n"
            "from record_heap import Heap, RecordID\n"
            "COUNT, RECEIPT = %d, %d\n"
            "root = Path(sys.argv[1])\n"
            "def data_for(i):\n"
            "    return i.to_bytes(4, 'little') * (RECEIPT // 4)\n"
            "def peak():\n"
            "    with open('/proc/self/status') as f:\n"
            "        for line in f:\n"
            "            if line.startswith('VmHWM:'):\n"
            "                return int(line.split()[1])\n"
            "    return 0\n"
            "def catalog():\n"
            "    for p in range(COUNT, 0, -1):\n"
            "        yield (RecordID(p, 0, 1), hashlib.sha256(data_for(p - 1)).hexdigest())\n"
            "before = peak()\n"
            "restored, lost = Heap(root / 'source.sqlite').salvage(\n"
            "    root / 'target.sqlite', catalog())\n"
            "after = peak()\n"
            "verified = 0\n"
            "with Heap(root / 'target.sqlite').view() as view:\n"
            "    for rec in restored:\n"
            "        assert view.get(rec) == data_for(rec.page - 1)\n"
            "        verified += 1\n"
            "print(json.dumps({'restored': len(restored), 'lost': len(lost),\n"
            "                  'delta_kb': after - before, 'verified': verified}))\n"
            % (str(PROJECT), self.COUNT, self.RECEIPT))
        result = subprocess.run(
            [sys.executable, '-B', str(worker), str(root)],
            capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, 0, result.stderr)
        import json
        report = json.loads(result.stdout)
        self.assertEqual(report['restored'], self.COUNT)
        self.assertEqual(report['lost'], 0)
        self.assertEqual(report['verified'], self.COUNT)
        self.assertLessEqual(report['delta_kb'], 10 * 1024)


if __name__ == '__main__':
    unittest.main()
