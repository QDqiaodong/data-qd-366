from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from record_heap import Heap, PageFull, StaleRecord
from scenario import FIRST, SECOND, interrupt, seed


class HeapTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.path = self.root / 'records.sqlite'
        self.heap, self.first, self.second = seed(self.path)

    def test_page_repacking_keeps_other_record_and_invalidates_reused_slot(self):
        with self.heap.batch() as writer:
            writer.replace(self.first, b'longer' * 50)
            self.assertEqual(writer.get(self.second), SECOND)
            writer.delete(self.first)
            next_record = writer.insert(b'new')
        self.assertEqual((next_record.page, next_record.slot, next_record.generation), (1, 0, 2))
        with Heap(self.path).view() as reader:
            self.assertEqual((reader.get(next_record), reader.get(self.second)), (b'new', SECOND))
            with self.assertRaises(StaleRecord):
                reader.get(self.first)

    def test_snapshot_pins_pre_reuse_generation(self):
        with self.heap.view() as reader:
            with self.heap.batch() as writer:
                writer.delete(self.first)
                other = writer.insert(b'new')
            self.assertEqual(reader.get(self.first), FIRST)
            with self.assertRaises(StaleRecord):
                reader.get(other)
        with self.heap.view() as reader:
            self.assertEqual(reader.get(other), b'new')

    def test_capacity_rejection_rolls_back_whole_batch(self):
        heap = Heap.initialize(self.root / 'single.sqlite', 1)
        with heap.batch() as writer:
            existing = writer.insert(b'A' * 510)
        with self.assertRaisesRegex(PageFull, 'heap page limit'), heap.batch() as writer:
            writer.replace(existing, b'B' * 510)
            writer.insert(b'C' * 510)
        with heap.view() as reader:
            self.assertEqual(reader.get(existing), b'A' * 510)

    def test_real_writer_exit_then_reopen_and_continue(self):
        self.assertEqual(interrupt(self.path, self.first), (-9, FIRST))
        reopened = Heap(self.path)
        with reopened.batch() as writer:
            self.assertEqual(writer.get(self.first), FIRST)
            writer.replace(self.first, b'confirmed after restart')
        with reopened.view() as reader:
            self.assertEqual(reader.get(self.first), b'confirmed after restart')
