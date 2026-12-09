"""Subprocess RSS probe for ``Heap.apply_corrections``.

Opens the heap and the RCF1 packet, records the resident high-water mark just
before the call, applies the correction, and prints the peak RSS growth in MiB
measured from immediately before the call through its return.  Keeping the
measurement in a fresh process matches the acceptance wording ("in a new Linux
process, the peak RSS increment from before the call to the return").
"""
import resource
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from record_heap import Heap  # noqa: E402


def main():
    heap_path, packet_path = sys.argv[1], sys.argv[2]
    source = open(packet_path, 'rb', buffering=0)
    baseline_kib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    Heap(heap_path).apply_corrections(source)
    peak_kib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print((peak_kib - baseline_kib) / 1024.0)


if __name__ == '__main__':
    main()
