# Durable slotted record heap

An acquisition store packs variable-size binary receipts into 1024-byte pages. Each page has an explicit slot directory, and the durable identity is `(page, slot, generation)`. Updating a record can move bytes inside its page while preserving all live identities. Deletion frees space and the next allocation in that slot advances the generation. A stale handle cannot read its replacement. SQLite WAL protects a batch of whole page rewrites, and a view pins one read snapshot across writer commits.

`Heap.initialize(path, max_pages)` creates a capped store. `Heap(path)` opens existing state. `batch()` supports `insert`, `replace`, and `delete`; normal exit commits and an exception rolls back. `view()` reads existing entries. The baseline uses first-fit placement and repacks pages on writes. A replacement that does not fit on its page raises `PageFull`. Logical page capacity limits heap pages, independently of the bytes used by SQLite and its WAL.

Use Python 3.11 on POSIX with the standard SQLite module. Fixtures are synthetic receipts. The process-exit test interrupts an open batch on a local filesystem.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The demo reopens a store after a killed writer and reads `north:001`. A subsequent committed replacement reuses slot 0 at generation 2, reads `north:002`, and rejects the previous handle.
