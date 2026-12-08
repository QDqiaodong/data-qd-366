"""Synthetic acquisition records and a deterministic process interruption."""
from pathlib import Path
import select
import subprocess
import sys

from record_heap import Heap, RecordID

FIRST = b'north:001'
SECOND = b'south:014\n' * 24


def seed(path):
    heap = Heap.initialize(path, 64)
    with heap.batch() as batch:
        first, second = batch.insert(FIRST), batch.insert(SECOND)
    return heap, first, second


def interrupt(path, record):
    args = [sys.executable, '-B', str(Path(__file__)), str(path), str(record.page), str(record.slot), str(record.generation)]
    with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        try:
            if not select.select([proc.stdout], [], [], 5)[0] or proc.stdout.readline() != b'staged\n':
                raise TimeoutError('writer did not stage changes')
            with Heap(path).view() as reader:
                observed = reader.get(record)
        finally:
            proc.kill()
            status = proc.wait(timeout=4)
    return status, observed


if __name__ == '__main__':
    record = RecordID(*map(int, sys.argv[2:]))
    with Heap(sys.argv[1]).batch() as batch:
        batch.delete(record)
        batch.insert(b'replacement')
        print('staged', flush=True)
        sys.stdin.buffer.read(1)
        raise SystemExit('fixture stopped before interruption')
