# Durable slotted record heap

An acquisition store packs variable-size binary receipts into 1024-byte pages. Each page has an explicit slot directory, and the durable identity is `(page, slot, generation)`. Updating a record can move bytes inside its page while preserving all live identities. Deletion frees space and the next allocation in that slot advances the generation. A stale handle cannot read its replacement. SQLite WAL protects a batch of whole page rewrites, and a view pins one read snapshot across writer commits.

`Heap.initialize(path, max_pages)` creates a capped store. `Heap(path)` opens existing state. `batch()` supports `insert`, `replace`, and `delete`; normal exit commits and an exception rolls back. `view()` reads existing entries. The baseline uses first-fit placement and repacks pages on writes. A replacement that does not fit on its page raises `PageFull`. Logical page capacity limits heap pages, independently of the bytes used by SQLite and its WAL.

Two batch operations support late delivery and handover on a `max_pages=2` (or any capped) store:

* `Batch.extend(record, tail)` appends nonempty `bytes` to one receipt and returns `None`. The full receipt still obeys the single-record payload limit. The `RecordID` is unchanged and every other handle keeps its content and identity. When the grown home page cannot hold all of its slots inline, the planner repacks the live set across the page quota and marks relocated slots with an external-extent entry whose bytes live in the internal `slot_blob` table; the slot directory, generations and handles stay stable. If the post-extension receipts partition into two groups of at most 12 receipts and at most 900 content bytes each, the operation always succeeds; otherwise it succeeds whenever the exact slotted-page packing fits and raises `PageFull` on insufficient space.
* `Batch.recycle(confirmed, incoming)` takes 1-3 `(RecordID, bytes)` delivery pairs plus one valid new receipt. Every pair must match the current live content of its handle (a missing/stale handle or mismatched bytes raises `StaleRecord`, which takes precedence over capacity failure); shape, duplicate-handle or byte-type mistakes raise `HeapError`. Matching receipts are purged, the new receipt is allocated with the usual first-fit rule (freed slots are reused and their generation advances), and its new `RecordID` is returned. The same two-group capacity guarantee applies to the surviving set plus `incoming`; capacity failure raises `PageFull`.

Both new operations validate and plan before writing and run inside a savepoint: a caught failure inside one batch leaves no content or identity change, so the caller can catch and continue. A `view()` pins one SQLite WAL snapshot for its whole lifetime, including relocated bytes; views opened before a commit keep seeing the old bytes through their original handles and never see later replacements. A writer killed before its batch commits leaves the pre-batch state after reopening, and committed data/handles remain usable after restart; repositories written by the original inline-only format open directly and share the same handles.

Use Python 3.11 on POSIX with the standard SQLite module. Fixtures are synthetic receipts. The process-exit test interrupts an open batch on a local filesystem.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The demo reopens a store after a killed writer and reads `north:001`. A subsequent committed replacement reuses slot 0 at generation 2, reads `north:002`, and rejects the previous handle.
