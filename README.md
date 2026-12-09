# Durable slotted record heap

An acquisition store packs variable-size binary receipts into 1024-byte pages. Each page has an explicit slot directory, and the durable identity is `(page, slot, generation)`. Updating a record can move bytes inside its page while preserving all live identities. Deletion frees space and the next allocation in that slot advances the generation. A stale handle cannot read its replacement. SQLite WAL protects a batch of whole page rewrites, and a view pins one read snapshot across writer commits.

`Heap.initialize(path, max_pages)` creates a capped store. `Heap(path)` opens existing state. `batch()` supports `insert`, `replace`, and `delete`; normal exit commits and an exception rolls back. `view()` reads existing entries. The baseline uses first-fit placement and repacks pages on writes. A replacement that does not fit on its page raises `PageFull`. Logical page capacity limits heap pages, independently of the bytes used by SQLite and its WAL.

Two batch operations support late delivery and handover on a `max_pages=2` (or any capped) store:

* `Batch.extend(record, tail)` appends nonempty `bytes` to one receipt and returns `None`. The full receipt still obeys the single-record payload limit. The `RecordID` is unchanged and every other handle keeps its content and identity. When the grown home page cannot hold all of its slots inline, the planner repacks the live set across the page quota and marks relocated slots with an external-extent entry whose bytes live in the internal `slot_blob` table; the slot directory, generations and handles stay stable. If the post-extension receipts partition into two groups of at most 12 receipts and at most 900 content bytes each, the operation always succeeds; otherwise it succeeds whenever the exact slotted-page packing fits and raises `PageFull` on insufficient space.
* `Batch.recycle(confirmed, incoming)` takes 1-3 `(RecordID, bytes)` delivery pairs plus one valid new receipt. Every pair must match the current live content of its handle (a missing/stale handle or mismatched bytes raises `StaleRecord`, which takes precedence over capacity failure); shape, duplicate-handle or byte-type mistakes raise `HeapError`. Matching receipts are purged, the new receipt is allocated with the usual first-fit rule (freed slots are reused and their generation advances), and its new `RecordID` is returned. The same two-group capacity guarantee applies to the surviving set plus `incoming`; capacity failure raises `PageFull`.

Both new operations validate and plan before writing and run inside a savepoint: a caught failure inside one batch leaves no content or identity change, so the caller can catch and continue. A `view()` pins one SQLite WAL snapshot for its whole lifetime, including relocated bytes; views opened before a commit keep seeing the old bytes through their original handles and never see later replacements. A writer killed before its batch commits leaves the pre-batch state after reopening, and committed data/handles remain usable after restart; repositories written by the original inline-only format open directly and share the same handles.

## Persistent handover holds

A handover process reads receipts from `view()` and later needs to verify the exact bytes it saw, even though the collector may have replaced the contents or reused the slot. Holds persist the frozen bytes inside the heap itself, so another process can reopen the same directory and check them by the original `RecordID`.

* `Heap.enable_holds(byte_limit)` enables retention on an existing heap with an integer quota from 1 byte to 64 MiB. The setting is durable: reopening keeps it, re-enabling with the same limit is a no-op, and a different limit raises `HeapError`. Returns `None`.
* `Heap.hold(name, records)` freezes the complete bytes of 1-4096 distinct currently-live handles under one name (1-32 ASCII letters, digits, `_` or `-`), with at most eight names at once. A stale handle in a new name raises `StaleRecord` and the whole name stays invisible. Submitting the identical handle set for an existing name is a retry that keeps the original bytes even if the handles have since gone stale; a different set, bad count or bad argument raises `HeapError`. Returns `None`.
* `Heap.held_get(name, record)` returns the frozen bytes; an unknown name, a malformed name or a handle not retained by that name raises `StaleRecord` (malformed names raise `HeapError`).
* `Heap.release_hold(name)` drops one handover and reports whether it existed. Two names retaining the same incarnation share one quota share, so releasing one of them does not free it; content still identical to a live handle costs nothing. Historical content is charged by full receipt bytes and never consumes the original `max_pages` capacity.

Retention shares the batch commit boundary. Every `Heap.batch()` still enters through the same entry point; at normal exit, if the batch's *final* state would exceed the quota it raises `HoldFull` (a `HeapError` subclass) and both the records and the holds roll back to their previous state. A change reverted inside the same batch produces no history, and the same write succeeds once enough quota is released. A writer killed before committing leaves the original state; after a successful commit a sudden exit still reopens with the new state and all existing holds. Plain read views and heaps that never enabled holds keep their original semantics.

Use Python 3.11 on POSIX with the standard SQLite module. Fixtures are synthetic receipts. The process-exit test interrupts an open batch on a local filesystem.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The demo reopens a store after a killed writer and reads `north:001`. A subsequent committed replacement reuses slot 0 at generation 2, reads `north:002`, and rejects the previous handle.
