import random
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from record_heap import (
    ENTRY,
    HEADER,
    Heap,
    HeapError,
    HoldFull,
    PAGE_SIZE,
    StaleRecord,
)
from scenario import commit_replace_then_exit, stage_replace_then_kill

HOLD_BUDGET = 512 * 1024


def logical_size(directory):
    """Total logical size of every file inside the heap directory."""
    root = Path(directory)
    return sum(path.stat().st_size for path in root.iterdir() if path.is_file())


class HoldFixture(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.path = self.root / 'holds.sqlite'
        self.heap = Heap.initialize(self.path, 64)
        with self.heap.batch() as writer:
            self.a = writer.insert(b'A' * 48)
            self.b = writer.insert(b'B' * 48)
        self.a0, self.b0 = b'A' * 48, b'B' * 48

    def enable(self, limit=80):
        self.assertEqual(self.heap.enable_holds(limit), None)


class HoldConfigurationTests(HoldFixture):
    def test_limit_validation_and_persistence(self):
        for bad in (0, 64 * 1024 * 1024 + 1, -1, 1.5, '80', b'80', True):
            with self.assertRaises(HeapError):
                self.heap.enable_holds(bad)
        self.enable()
        # Reopening keeps the enabled state and the quota.
        self.assertEqual(Heap(self.path).enable_holds(80), None)
        with self.assertRaisesRegex(HeapError, 'different byte limit'):
            Heap(self.path).enable_holds(81)
        # Holds APIs on a heap that never enabled them.
        other = self.root / 'plain.sqlite'
        plain = Heap.initialize(other, 8)
        with plain.batch() as writer:
            record = writer.insert(b'x')
        with self.assertRaisesRegex(HeapError, 'not enabled'):
            plain.hold('n', [record])
        with self.assertRaises(StaleRecord):
            plain.held_get('n', record)
        self.assertIs(plain.release_hold('n'), False)

    def test_name_validation_on_every_entry(self):
        self.enable()
        good = ('a', 'A-Z_0', 'x' * 32)
        for name in good:
            self.assertIsNone(self.heap.hold(name, [self.a]))
        bad = ('', 'x' * 33, 'has space', 'a/b', 'dot.name', 'name:1', 7, None)
        for name in bad:
            with self.assertRaises(HeapError):
                self.heap.hold(name, [self.a])
            with self.assertRaises(HeapError):
                self.heap.held_get(name, self.a)
            with self.assertRaises(HeapError):
                self.heap.release_hold(name)

    def test_eight_name_limit(self):
        self.enable(4096)
        for index in range(8):
            self.assertIsNone(self.heap.hold('n%d' % index, [self.a]))
        with self.assertRaisesRegex(HeapError, 'eight named holds'):
            self.heap.hold('n8', [self.a])
        # Releasing one name frees a slot for a new one.
        self.assertTrue(self.heap.release_hold('n3'))
        self.assertIsNone(self.heap.hold('n8', [self.a]))


class HoldCreationTests(HoldFixture):
    def test_record_count_handle_and_type_validation(self):
        self.enable()
        with self.assertRaises(HeapError):
            self.heap.hold('empty', [])
        with self.assertRaises(HeapError):
            self.heap.hold('dup', [self.a, self.a])
        with self.assertRaises(HeapError):
            self.heap.hold('bad', [b'not-a-handle'])
        with self.assertRaises(HeapError):
            self.heap.hold('bad', [None])
        with self.assertRaises(HeapError):
            self.heap.hold('iter', object())

    def test_four_thousand_ninety_six_record_limit(self):
        heap = Heap.initialize(self.root / 'many.sqlite', 512)
        handles = []
        with heap.batch() as writer:
            for index in range(4097):
                # 20-byte receipts: twelve per page keep every page under both
                # the 900-byte group envelope and the slotted-page limit.
                handles.append(writer.insert(b'r%018d' % index))
        heap.enable_holds(1 << 20)
        with self.assertRaisesRegex(HeapError, '1 and 4096'):
            heap.hold('too-many', handles)
        self.assertIsNone(heap.hold('exact', handles[:4096]))
        # The held set excludes the final handle.
        with self.assertRaises(StaleRecord):
            heap.held_get('exact', handles[-1])
        self.assertEqual(heap.held_get('exact', handles[0]), b'r%018d' % 0)

    def test_stale_handle_makes_whole_name_invisible(self):
        self.enable()
        with self.heap.batch() as writer:
            writer.delete(self.a)
            fresh = writer.insert(b'new')
        with self.assertRaises(StaleRecord):
            self.heap.hold('mixed', [fresh, self.a])
        with self.assertRaises(StaleRecord):
            self.heap.held_get('mixed', fresh)
        # The rejected name did not consume one of the eight slots.
        for index in range(8):
            self.assertIsNone(self.heap.hold('n%d' % index, [fresh]))

    def test_retry_keeps_original_bytes_after_handles_go_stale(self):
        self.enable(256)
        self.assertIsNone(self.heap.hold('audit', [self.a, self.b]))
        with self.heap.batch() as writer:
            writer.delete(self.a)
            writer.delete(self.b)
        # Same set, any order, is a retry even though both handles are stale.
        self.assertIsNone(self.heap.hold('audit', [self.b, self.a]))
        self.assertEqual(self.heap.held_get('audit', self.a), self.a0)
        self.assertEqual(self.heap.held_get('audit', self.b), self.b0)
        with self.assertRaisesRegex(HeapError, 'different handle set'):
            self.heap.hold('audit', [self.a])


class HeldReadTests(HoldFixture):
    def test_live_incarnation_costs_nothing_and_reads_through(self):
        self.enable(1)  # quota of one byte; live-only holds charge nothing
        self.assertIsNone(self.heap.hold('audit', [self.a, self.b]))
        self.assertEqual(self.heap.held_get('audit', self.a), self.a0)
        # A handle not part of the name and a missing name both raise StaleRecord.
        with self.assertRaises(StaleRecord):
            self.heap.held_get('audit', self.b.__class__(self.b.page, self.b.slot, self.b.generation + 1))
        with self.assertRaises(StaleRecord):
            self.heap.held_get('missing', self.a)

    def test_historical_bytes_remain_readable_after_replace_and_reuse(self):
        self.enable(256)
        self.assertIsNone(self.heap.hold('audit', [self.a, self.b]))
        with self.heap.batch() as writer:
            writer.replace(self.a, b'C' * 48)
        self.assertEqual(self.heap.held_get('audit', self.a), self.a0)
        with self.heap.view() as reader:
            self.assertEqual(reader.get(self.a), b'C' * 48)
        with self.heap.batch() as writer:
            writer.delete(self.b)
            new_id = writer.insert(b'N' * 48)
        self.assertEqual(self.heap.held_get('audit', self.b), self.b0)
        with self.heap.view() as reader:
            self.assertEqual(reader.get(new_id), b'N' * 48)
            with self.assertRaises(StaleRecord):
                reader.get(self.b)

    def test_shared_incarnation_charged_once_and_kept_until_last_release(self):
        self.enable()
        self.assertIsNone(self.heap.hold('audit', [self.a]))
        self.assertIsNone(self.heap.hold('copy', [self.a]))
        with self.heap.batch() as writer:
            writer.replace(self.a, b'C' * 48)  # one 48-byte history copy
        self.assertEqual(self.heap.held_get('audit', self.a), self.a0)
        self.assertEqual(self.heap.held_get('copy', self.a), self.a0)
        self.assertTrue(self.heap.release_hold('copy'))
        # The shared quota share survives the first release.
        self.assertEqual(self.heap.held_get('audit', self.a), self.a0)
        self.assertTrue(self.heap.release_hold('audit'))
        with self.assertRaises(StaleRecord):
            self.heap.held_get('audit', self.a)
        self.assertFalse(self.heap.release_hold('audit'))


class QuotaCommitTests(HoldFixture):
    def test_change_then_restore_makes_no_history(self):
        self.enable()
        self.assertIsNone(self.heap.hold('audit', [self.a, self.b]))
        with self.heap.batch() as writer:
            writer.replace(self.b, b'Z' * 48)
            writer.replace(self.b, self.b0)
        self.assertEqual(self.heap.held_get('audit', self.b), self.b0)

    def test_over_quota_batch_rolls_back_records_and_holds(self):
        self.enable()
        self.assertIsNone(self.heap.hold('audit', [self.a, self.b]))
        # First harvest: A's 48 original bytes.
        with self.heap.batch() as writer:
            writer.replace(self.a, b'C' * 48)
        # Deleting B would harvest another 48 bytes -> 96 > 80.
        with self.assertRaises(HoldFull):
            with self.heap.batch() as writer:
                writer.delete(self.b)
                writer.insert(b'N' * 48)
        with self.heap.view() as reader:
            self.assertEqual(reader.get(self.b), self.b0)
        self.assertEqual(self.heap.held_get('audit', self.b), self.b0)
        # Releasing one of two shared names does not free A's single copy.
        self.assertIsNone(self.heap.hold('copy', [self.a]))
        self.assertTrue(self.heap.release_hold('copy'))
        with self.assertRaises(HoldFull):
            with self.heap.batch() as writer:
                writer.delete(self.b)
                writer.insert(b'N' * 48)
        # Releasing the last reference frees the quota; the retry succeeds.
        self.assertTrue(self.heap.release_hold('audit'))
        with self.heap.batch() as writer:
            writer.delete(self.b)
            new_id = writer.insert(b'N' * 48)
        with self.heap.view() as reader:
            self.assertEqual(reader.get(new_id), b'N' * 48)

    def test_extend_and_recycle_also_harvest_at_commit(self):
        # Extend keeps the handle but changes its bytes: five historical bytes
        # fit an 8-byte quota and remain readable afterwards.
        heap = Heap.initialize(self.root / 'ops.sqlite', 16)
        with heap.batch() as writer:
            target = writer.insert(b'hello')
        heap.enable_holds(8)
        self.assertIsNone(heap.hold('h', [target]))
        with heap.batch() as writer:
            writer.extend(target, b'world')
        self.assertEqual(heap.held_get('h', target), b'hello')
        with heap.view() as reader:
            self.assertEqual(reader.get(target), b'helloworld')

        # A quota smaller than the frozen bytes rejects the next divergence.
        tight = Heap.initialize(self.root / 'tight.sqlite', 16)
        with tight.batch() as writer:
            target = writer.insert(b'hello')
        tight.enable_holds(4)
        self.assertIsNone(tight.hold('h', [target]))
        with self.assertRaises(HoldFull):
            with tight.batch() as writer:
                writer.extend(target, b'world')
        with tight.view() as reader:
            self.assertEqual(reader.get(target), b'hello')

        # recycle purges the held incarnation: the same five-byte harvest is
        # rejected by a 4-byte quota and the enclosing batch rolls back.
        heap2 = Heap.initialize(self.root / 'ops2.sqlite', 16)
        with heap2.batch() as writer:
            target = writer.insert(b'hello')
        heap2.enable_holds(4)
        self.assertIsNone(heap2.hold('h', [target]))
        with self.assertRaises(HoldFull):
            with heap2.batch() as writer:
                writer.recycle([(target, b'hello')], b'incoming!!')
        self.assertEqual(heap2.held_get('h', target), b'hello')
        with heap2.view() as reader:
            self.assertEqual(reader.get(target), b'hello')

        # With room for the harvest, recycle succeeds yet retention survives.
        heap3 = Heap.initialize(self.root / 'ops3.sqlite', 16)
        with heap3.batch() as writer:
            target = writer.insert(b'hello')
        heap3.enable_holds(8)
        self.assertIsNone(heap3.hold('h', [target]))
        with heap3.batch() as writer:
            new_id = writer.recycle([(target, b'hello')], b'incoming!!')
        self.assertEqual(heap3.held_get('h', target), b'hello')
        with heap3.view() as reader:
            self.assertEqual(reader.get(new_id), b'incoming!!')
            with self.assertRaises(StaleRecord):
                reader.get(target)


class ProcessBoundaryTests(HoldFixture):
    def test_uncommitted_and_committed_replacements_across_processes(self):
        self.enable()
        self.assertIsNone(self.heap.hold('audit', [self.a, self.b]))
        self.assertIsNone(self.heap.hold('copy', [self.a]))

        status = stage_replace_then_kill(self.path, self.a, b'X' * 48)
        self.assertEqual(status, -9)
        reopened = Heap(self.path)
        with reopened.view() as reader:
            self.assertEqual(reader.get(self.a), self.a0)
        self.assertEqual(reopened.held_get('audit', self.a), self.a0)
        self.assertEqual(reopened.held_get('copy', self.a), self.a0)

        commit_replace_then_exit(self.path, self.a, b'C' * 48)
        committed = Heap(self.path)
        with committed.view() as reader:
            self.assertEqual(reader.get(self.a), b'C' * 48)
        self.assertEqual(committed.held_get('audit', self.a), self.a0)
        self.assertEqual(committed.held_get('copy', self.a), self.a0)


class LargeRetainedHeapTests(unittest.TestCase):
    def test_full_retention_repeated_replacement_backup_and_budget(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        path = root / 'large.sqlite'
        heap = Heap.initialize(path, 2048)
        rng = random.Random(20261209)
        receipts = []
        for index in range(1536):
            # 900 distinct bytes; the high eight bytes encode the index so the
            # pseudo-random prefixes cannot collide.
            data = rng.randbytes(892) + index.to_bytes(8, 'little')
            self.assertEqual(len(data), 900)
            with heap.batch() as writer:
                receipts.append((writer.insert(data), data))
        # One 900-byte record occupies a full page slot; sanity-check the layout.
        self.assertLess(HEADER.size + ENTRY.size + 900, PAGE_SIZE)

        baseline = logical_size(root)
        heap.enable_holds(900)
        self.assertLessEqual(logical_size(root) - baseline, HOLD_BUDGET)
        self.assertIsNone(heap.hold('all', [record for record, _ in receipts]))
        self.assertLessEqual(logical_size(root) - baseline, HOLD_BUDGET)

        target, target_bytes = receipts[0]
        for turn in range(256):
            payload = bytes([turn]) * 900
            with heap.batch() as writer:
                writer.replace(target, payload)
            # Every commit stays inside the cumulative 512 KiB envelope...
            self.assertLessEqual(logical_size(root) - baseline, HOLD_BUDGET)
            # ...and retention always resolves to the original bytes.
            self.assertEqual(Heap(path).held_get('all', target), target_bytes)
        for record, data in receipts[1:]:
            self.assertEqual(Heap(path).held_get('all', record), data)

        # A directory-only backup must reopen with records and holds intact.
        backup = root / 'backup'
        backup.mkdir()
        for entry in root.iterdir():
            if entry.is_file():
                shutil.copy2(entry, backup / entry.name)
        restored = Heap(backup / 'large.sqlite')
        for record, data in receipts[:64]:
            self.assertEqual(restored.held_get('all', record), data)
        self.assertEqual(restored.held_get('all', target), target_bytes)
        with restored.view() as reader:
            self.assertEqual(reader.get(target), bytes([255]) * 900)


if __name__ == '__main__':
    unittest.main()
