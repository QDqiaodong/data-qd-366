from pathlib import Path
from tempfile import TemporaryDirectory

from record_heap import Heap, StaleRecord
from scenario import FIRST, SECOND, interrupt, seed

with TemporaryDirectory() as temp:
    path = Path(temp) / 'records.sqlite'
    _, first, second = seed(path)
    status, observed = interrupt(path, first)
    heap = Heap(path)
    with heap.view() as reader:
        assert status == -9 and reader.get(first) == observed == FIRST
        print(f'Interrupted writer ({status}); reopened record {reader.get(first)!r}')
    with heap.batch() as batch:
        batch.delete(first)
        replacement = batch.insert(b'north:002')
    with heap.view() as reader:
        assert reader.get(second) == SECOND and reader.get(replacement) == b'north:002'
        try:
            reader.get(first)
        except StaleRecord as exc:
            print(f'Slot {replacement.slot} reused at generation {replacement.generation}: {reader.get(replacement)!r}; {exc}')
        else:
            raise AssertionError('stale handle accessed a replacement')
