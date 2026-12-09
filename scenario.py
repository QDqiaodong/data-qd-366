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


def stage_replace_then_kill(path, record, payload):
    """Kill a writer that replaced ``record`` but never committed."""
    code = (
        "import sys; sys.path.insert(0, %r);\n"
        "from record_heap import Heap, RecordID;\n"
        "r = RecordID(*map(int, sys.argv[2:5]));\n"
        "cm = Heap(sys.argv[1]).batch(); w = cm.__enter__();\n"
        "w.replace(r, sys.argv[5].encode('latin-1'));\n"
        "print('staged', flush=True);\n"
        "sys.stdin.buffer.read(1)\n"
    ) % str(Path(__file__).parent)
    args = [sys.executable, '-B', '-c', code, str(path),
            str(record.page), str(record.slot), str(record.generation),
            payload.decode('latin-1')]
    with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        try:
            if not select.select([proc.stdout], [], [], 10)[0] or proc.stdout.readline() != b'staged\n':
                raise TimeoutError('writer did not stage changes')
        finally:
            proc.kill()
            status = proc.wait(timeout=10)
    return status


def commit_replace_then_exit(path, record, payload):
    """Commit a replacement in a separate process that exits right afterwards."""
    code = (
        "import sys; sys.path.insert(0, %r);\n"
        "from record_heap import Heap, RecordID;\n"
        "r = RecordID(*map(int, sys.argv[2:5]));\n"
        "with Heap(sys.argv[1]).batch() as w:\n"
        "    w.replace(r, sys.argv[5].encode('latin-1'))\n"
        "print('committed', flush=True)\n"
    ) % str(Path(__file__).parent)
    args = [sys.executable, '-B', '-c', code, str(path),
            str(record.page), str(record.slot), str(record.generation),
            payload.decode('latin-1')]
    result = subprocess.run(args, capture_output=True, timeout=30)
    if result.returncode or b'committed\n' not in result.stdout:
        raise RuntimeError('subprocess commit failed: %r' % (result.stderr,))
    return result.returncode


if __name__ == '__main__':
    record = RecordID(*map(int, sys.argv[2:]))
    with Heap(sys.argv[1]).batch() as batch:
        batch.delete(record)
        batch.insert(b'replacement')
        print('staged', flush=True)
        sys.stdin.buffer.read(1)
        raise SystemExit('fixture stopped before interruption')
