"""Transactional variable-size records with generation-checked page slots.

The durable identity is ``(page, slot, generation)``.  Page images keep a slot
directory and tightly packed inline extents (format ``HP01``).  The two batch
operations added for late delivery and handover are:

* ``Batch.extend(record, tail)`` appends nonempty bytes to one receipt while
  keeping its ``RecordID`` and every other handle stable.  When a home page
  cannot hold the grown extent inline, that slot is marked with the
  ``EXT_MARKER`` entry and its bytes live in the ``slot_blob`` table; the
  logical ``max_pages`` capacity is still enforced by the packing planner.
* ``Batch.recycle(confirmed, incoming)`` verifies 1-3 delivered
  ``(RecordID, bytes)`` pairs against the live contents, purges exactly those
  slots, allocates one new receipt (reusing freed slots and advancing
  generations), and returns the new ``RecordID``.

Every new operation validates and plans before touching the database, and runs
inside a savepoint so a caught failure leaves the enclosing batch usable.

Persistent handover holds let a reader reopen the store in another process and
verify the exact bytes frozen by an earlier ``Heap.hold(name, records)`` even
after the collector replaced or recycled those slots.  ``enable_holds`` sets a
1-byte to 64-MiB byte quota that survives reopening; ``hold`` freezes up to
4096 distinct live handles under one of eight ASCII names.  A ``hold_slot`` row
stores only membership while its incarnation stays live (no quota charge) and
is populated with the previous bytes at the first batch commit that diverges
that slot, so identical content across names is charged once and content still
matching a live handle stays free.  A batch whose final committed state would
exceed the quota raises ``HoldFull`` at exit and rolls the whole batch, holds
included, back.

``Heap.reclaim_space()`` runs in an independent maintenance process between
write batches and shrinks the WAL/auxiliary space while epoch-pinned views
(``Heap.view``) in any process keep reading their opening snapshots through
the retained ``slot_hist`` coordinates; see its docstring for the retention
and compaction rules.

``Heap.apply_corrections(source)`` consumes a calibration-desk ``RCF1``
binary packet from a forward-only, short-read byte stream and corrects only
the still-matching segments of the named receipts, never whole replacements.
The packet is fully parsed and checksummed (and any structural problem raised
as ``PatchFormat``) before a single committed byte is inspected, so a format
error always wins over a content (``StaleRecord``) mismatch; on success every
segment takes effect in one transaction while unspecified bytes, handles and
the page quota are preserved, the hold quota still applies (``HoldFull``),
and a failed or half-received packet leaves the pre-correction heap intact.
"""
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
import array
import hashlib
import hmac
import json
import os
import re
import shutil
import sqlite3
import struct
import tempfile
import uuid

PAGE_SIZE = 1024
MAGIC = b'HP01'
HEADER = struct.Struct('>4sH')
ENTRY = struct.Struct('>IHH')
MAX_GENERATION = (1 << 32) - 1
MAX_RECORD_PAYLOAD = PAGE_SIZE - HEADER.size - ENTRY.size
# A page directory entry is 8 bytes, so a real page can never address a slot
# beyond this index; catalog handles above it are structurally invalid.
MAX_SLOT_INDEX = (PAGE_SIZE - HEADER.size) // ENTRY.size - 1
# The guaranteed two-group packing envelope used by extend/recycle.
GROUP_SLOT_LIMIT = 12
GROUP_BYTE_LIMIT = 900
# Entry ``offset`` sentinel (valid offsets are far below 65535) marking a slot
# whose bytes are stored in the slot_blob relocation table.
EXT_MARKER = 0xFFFF
EXTERNAL = object()

# Persistent handover hold (``Heap.enable_holds`` / ``Heap.hold``) limits.
MIN_HOLD_BYTES = 1
MAX_HOLD_BYTES = 64 * 1024 * 1024
MAX_HOLD_RECORDS = 4096
MAX_HOLD_NAMES = 8
MAX_HOLD_NAME_LEN = 32
HOLD_NAME_RE = re.compile(r'[A-Za-z0-9_-]{1,32}\Z')

# Pair handover exchange (``Heap.prepare_exchange`` / ``cancel_exchange`` /
# ``commit_exchange``) limits and the fixed attached-schema alias used when one
# connection spans both heaps of a pair.
EXCHANGE_ID_RE = re.compile(r'[A-Za-z0-9_-]{1,32}\Z')
EXCHANGE_SCHEMA = 'exch_right'
EXCHANGE_SEND = 'send'
EXCHANGE_RECEIVE = 'receive'
EXCHANGE_PENDING = 'pending'
EXCHANGE_COMMITTED = 'committed'
EXCHANGE_CANCELLED = 'cancelled'

# Binary correction packet (``Heap.apply_corrections``) format.  The fixed
# header is the four-byte magic plus an unsigned 32-bit fragment count.  Each
# fragment then carries big-endian page (u32), slot (u16), generation (u32),
# offset (u16) and length (u16), followed by ``length`` old bytes and the same
# number of new bytes.  A 32-byte SHA-256 over every preceding byte closes the
# packet and the stream must end immediately afterwards.
RCF1_MAGIC = b'RCF1'
RCF1_HEADER = struct.Struct('>4sI')
RCF1_FIELD = struct.Struct('>IHIHH')
RCF1_DIGEST_SIZE = hashlib.sha256().digest_size
RCF1_MIN_FRAGMENTS = 1
RCF1_MAX_FRAGMENTS = 16384

# Space reclamation (``Heap.reclaim_space``) snapshot-support schema.
#
# ``heap_meta.epoch`` is the monotonic counter of record-mutating batch
# commits; every such commit appends the final state of each touched page's
# slots to ``slot_hist`` at the new epoch.  A ``Heap.view`` pins that logical
# epoch instead of holding a SQLite read transaction, so a maintenance process
# can checkpoint/truncate the WAL and VACUUM the database while arbitrary
# view processes stay open (even stopped).  ``view_session`` registers every
# live view (cross-process via the shared database); reclaim keeps the exact
# ``state_at(epoch)`` chain coordinate for every registered view and the newest
# chain tip of every slot (bridging views opened at the current epoch between
# two reclaims), then discards all intermediate corrections and compacts.
RECLAIM_SCHEMA_SQL = (
    '''CREATE TABLE IF NOT EXISTS heap_meta (
        id INTEGER PRIMARY KEY CHECK(id=1),
        epoch INTEGER NOT NULL DEFAULT 0)''',
    '''CREATE TABLE IF NOT EXISTS slot_hist (
        page INTEGER NOT NULL,
        slot INTEGER NOT NULL,
        epoch INTEGER NOT NULL,
        generation INTEGER NOT NULL,
        data BLOB,
        PRIMARY KEY (page, slot, epoch))''',
    '''CREATE TABLE IF NOT EXISTS view_session (
        view_id TEXT PRIMARY KEY,
        epoch INTEGER NOT NULL,
        pid INTEGER NOT NULL)''',
)

# Salvage (``Heap.salvage``) limits and the durable build-state table.
#
# A salvage writes a brand-new heap at ``target``.  ``salvage_state`` records
# where the build is: ``building`` rows are never a deliverable heap, only the
# ``complete`` phase marks a finished build whose generations match the
# source's pre-accident state.  Re-running a salvage on a ``building`` target
# rebuilds it from scratch; a completed one is refused like any official heap.
MAX_SALVAGE_CATALOG = 16384
SALVAGE_SCHEMA_SQL = (
    '''CREATE TABLE IF NOT EXISTS salvage_state (
        id INTEGER PRIMARY KEY CHECK(id=1),
        phase TEXT NOT NULL)''',
)


def pid_is_alive(pid):
    """Whether a registered view process still exists.

    ``kill(pid, 0)`` succeeds for stopped (SIGSTOPped) processes too, which
    is exactly the acceptance situation: frozen handover views must keep their
    retained snapshots.
    """
    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except (OSError, TypeError, ValueError):
        return True
    return True


class HeapError(ValueError):
    pass


class StaleRecord(HeapError):
    pass


class PageFull(HeapError):
    pass


class HoldFull(HeapError):
    """Raised at batch exit when its final state would exceed the hold quota."""


class PatchFormat(HeapError):
    """A binary correction (``RCF1``) packet is malformed or out of range."""


@dataclass(frozen=True)
class RecordID:
    page: int
    slot: int
    generation: int


def decode_page(raw):
    if len(raw) != PAGE_SIZE:
        raise HeapError('invalid page length')
    magic, count = HEADER.unpack_from(raw)
    cursor = HEADER.size + count * ENTRY.size
    if magic != MAGIC or cursor > PAGE_SIZE:
        raise HeapError('invalid page directory')
    slots = []
    for index in range(count):
        generation, offset, size = ENTRY.unpack_from(raw, HEADER.size + index * ENTRY.size)
        if not generation:
            raise HeapError('invalid slot generation')
        if not size and not offset:
            slots.append((generation, None))
        elif offset == EXT_MARKER:
            # Relocated extent; the caller resolves the bytes via slot_blob.
            slots.append((generation, EXTERNAL))
        elif size and offset == cursor and cursor + size <= PAGE_SIZE:
            slots.append((generation, raw[cursor:cursor + size]))
            cursor += size
        else:
            raise HeapError('invalid slot extent')
    return slots


def encode_page(slots):
    start = HEADER.size + len(slots) * ENTRY.size
    inline_bytes = sum(len(value) for _, value in slots if type(value) is bytes)
    if start + inline_bytes > PAGE_SIZE:
        raise PageFull('records do not fit on their page')
    raw = bytearray(PAGE_SIZE)
    HEADER.pack_into(raw, 0, MAGIC, len(slots))
    offset = start
    for index, (generation, value) in enumerate(slots):
        entry = HEADER.size + index * ENTRY.size
        if value is None:
            ENTRY.pack_into(raw, entry, generation, 0, 0)
        elif value is EXTERNAL:
            ENTRY.pack_into(raw, entry, generation, EXT_MARKER, 0)
        else:
            ENTRY.pack_into(raw, entry, generation, offset, len(value))
            raw[offset:offset + len(value)] = value
            offset += len(value)
    return raw


def record_data(data):
    if type(data) is not bytes or not data:
        raise HeapError('records must contain nonempty bytes')
    if len(data) > MAX_RECORD_PAYLOAD:
        raise PageFull('record exceeds maximum page payload')


def _pack_possible(costs, bins, capacity, max_count=None):
    """Exact feasibility of packing costs into ``bins`` with optional per-bin
    item count.  Bins with identical ``(load, count)`` state are interchangeable;
    memoization keys on the full paired state."""
    costs = sorted(costs, reverse=True)
    if not costs:
        return True
    if type(bins) is not int or bins < 1:
        return False
    if max_count is not None and len(costs) > bins * max_count:
        return False
    if any(cost > capacity for cost in costs):
        return False
    loads = [0] * bins
    counts = [0] * bins
    memo = set()

    def search(index):
        if index == len(costs):
            return True
        state = (index, tuple(sorted(zip(loads, counts))))
        if state in memo:
            return False
        cost = costs[index]
        tried_states = set()
        for bin_index in range(bins):
            bin_state = (loads[bin_index], counts[bin_index])
            if bin_state in tried_states:
                continue
            tried_states.add(bin_state)
            if max_count is not None and counts[bin_index] >= max_count:
                continue
            if loads[bin_index] + cost > capacity:
                continue
            loads[bin_index] += cost
            counts[bin_index] += 1
            if search(index + 1):
                return True
            loads[bin_index] -= cost
            counts[bin_index] -= 1
        memo.add(state)
        return False

    return search(0)


def capacity_feasible(sizes, max_pages):
    """Whether a live set can be served by a ``max_pages`` heap.

    The mandatory envelope is the spec's partition into ``max_pages`` groups
    of at most 12 receipts and 900 content bytes.  Outside that envelope the
    exact slotted-page encoding is used as the best-effort original limit:
    each record costs ``len + ENTRY.size`` against a page payload of
    ``PAGE_SIZE - HEADER.size``.
    """
    sizes = list(sizes)
    if any(size > MAX_RECORD_PAYLOAD for size in sizes):
        return False
    if sum(sizes) > max_pages * MAX_RECORD_PAYLOAD:
        return False
    if _pack_possible(sizes, max_pages, GROUP_BYTE_LIMIT, GROUP_SLOT_LIMIT):
        return True
    return _pack_possible((size + ENTRY.size for size in sizes),
                          max_pages, PAGE_SIZE - HEADER.size)


class _RCF1Reader:
    """Forward-only, short-read tolerant view over a correction packet.

    ``source.read(n)`` may return fewer than ``n`` bytes and an empty result
    means the stream ended; there is no rewind.  Every byte actually consumed
    is folded into the running SHA-256 so the trailing digest can be checked
    without retaining the packet.  A stream that ends while more bytes are
    required raises :class:`PatchFormat` (truncation), never a partial value.
    """

    def __init__(self, source):
        if not hasattr(source, 'read') or not callable(source.read):
            raise PatchFormat('correction source must provide a read method')
        self.source = source
        self.hasher = hashlib.sha256()

    def read(self, size, hashed=True):
        if size <= 0:
            return b''
        chunks = []
        remaining = size
        while remaining:
            try:
                chunk = self.source.read(remaining)
            except PatchFormat:
                raise
            except OSError as exc:
                raise PatchFormat('correction stream became unreadable: %s' % exc)
            if chunk is None:
                chunk = b''
            if type(chunk) is not bytes:
                raise PatchFormat('correction source must yield bytes')
            if not chunk:
                raise PatchFormat('correction packet is truncated')
            if len(chunk) > remaining:
                # The contract permits short reads only; an overshoot would
                # mean the framing of the non-rewindable stream is lost.
                raise PatchFormat('correction source returned more bytes than requested')
            chunks.append(chunk)
            remaining -= len(chunk)
        data = chunks[0] if len(chunks) == 1 else b''.join(chunks)
        if hashed:
            self.hasher.update(data)
        return data

    def unpack(self, structure):
        return structure.unpack(self.read(structure.size))

    def digest_so_far(self):
        return self.hasher.copy().digest()

    def read_digest(self):
        """Read the trailing SHA-256 without folding it into the running hash.

        The digest covers every packet byte preceding itself, so the trailer
        must be consumed raw.
        """
        return self.read(RCF1_DIGEST_SIZE, hashed=False)

    def require_end(self):
        """Assert the underlying stream has no further bytes.

        The digest is already complete, so any byte found here is not folded
        into the hash; a source that serves short reads still reports a single
        byte via this call instead of smuggling it past an earlier request.
        """
        try:
            extra = self.source.read(1)
        except OSError as exc:
            raise PatchFormat('correction stream became unreadable: %s' % exc)
        if extra:
            raise PatchFormat('RCF1 packet carries extra trailing bytes')


class View:
    def __init__(self, conn, epoch=None, view_id=None):
        self.conn = conn
        # ``epoch is None`` selects the direct transactional read path used by
        # Batch and by short-lived hold lookups.  A Heap.view snapshot carries
        # the logical commit epoch it opened at and resolves through slot_hist
        # so reclamation (WAL truncate + VACUUM) cannot change its answers.
        self.epoch = epoch
        self.view_id = view_id

    @staticmethod
    def _validate_identity(record):
        if (not isinstance(record, RecordID) or type(record.page) is not int or type(record.slot) is not int
                or type(record.generation) is not int or not 1 <= record.page <= 65536 or record.slot < 0):
            raise StaleRecord('invalid record identity')

    def _locate_live(self, record):
        """Read the current committed slot through the HP01 page encoding."""
        self._validate_identity(record)
        row = self.conn.execute('SELECT body FROM page WHERE id=?', (record.page,)).fetchone()
        slots = decode_page(row[0]) if row else []
        if record.slot >= len(slots):
            raise StaleRecord('record slot is absent')
        generation, value = slots[record.slot]
        if generation != record.generation or value is None:
            raise StaleRecord('record generation is stale')
        if value is EXTERNAL:
            blob = self.conn.execute(
                'SELECT data FROM slot_blob WHERE page=? AND slot=? AND generation=?',
                (record.page, record.slot, generation)).fetchone()
            if blob is None:
                raise HeapError('external record extent is missing')
            value = blob[0]
        return slots, value

    def _locate_snapshot(self, record):
        """Resolve a handle against this view's opening epoch.

        The retained ``slot_hist`` chain coordinate at or before the view
        epoch is authoritative when present; after reclaim the chain is
        compacted to exactly the coordinates needed by registered views and
        per-slot tips.  A slot with no retained coordinate is unchanged since
        the compacted baseline, so the live page encoding is the same bytes
        and generation the view opened with.
        """
        self._validate_identity(record)
        row = self.conn.execute(
            'SELECT generation, data FROM slot_hist '
            'WHERE page=? AND slot=? AND epoch<=? ORDER BY epoch DESC LIMIT 1',
            (record.page, record.slot, self.epoch)).fetchone()
        if row is not None:
            generation, data = row
            if generation != record.generation or data is None:
                raise StaleRecord('record generation is stale')
            return None, bytes(data)
        return self._locate_live(record)

    def locate(self, record):
        if self.epoch is None:
            return self._locate_live(record)
        return self._locate_snapshot(record)

    def get(self, record):
        return self.locate(record)[1]


class Batch(View):
    def __init__(self, conn):
        super().__init__(conn)
        # Pre-mutation models of pages touched inside this batch, used at commit
        # to harvest superseded bytes referenced by persistent handover holds.
        self._page_snapshots = {}
        # Heap pages whose final slot state must be appended to slot_hist at
        # the batch's commit epoch so epoch-pinned views survive reclamation.
        self._touched_pages = set()

    def _ensure_reclaim_tables(self):
        for statement in RECLAIM_SCHEMA_SQL:
            self.conn.execute(statement)

    def _record_snapshot_versions(self):
        """Append the final committed slot states at this batch's new epoch.

        Runs inside the batch transaction immediately before commit.  Every
        touched page contributes one ``slot_hist`` row per slot (free slots
        store NULL with their retained generation marker); the epoch counter
        advances exactly once per record-mutating batch commit.
        """
        if not self._touched_pages:
            return
        self._ensure_reclaim_tables()
        meta = self.conn.execute('SELECT epoch FROM heap_meta WHERE id=1').fetchone()
        if meta is None:
            self.conn.execute('INSERT INTO heap_meta(id, epoch) VALUES(1, 0)')
            epoch = 0
        else:
            epoch = meta[0]
        new_epoch = epoch + 1
        for page in self._touched_pages:
            row = self.conn.execute('SELECT body FROM page WHERE id=?', (page,)).fetchone()
            if row is None:
                continue
            model = self._decode_model(row[0], page)
            for slot, (generation, data) in enumerate(model):
                self.conn.execute(
                    'INSERT INTO slot_hist(page, slot, epoch, generation, data) '
                    'VALUES (?, ?, ?, ?, ?)',
                    (page, slot, new_epoch, generation, data))
        self.conn.execute('UPDATE heap_meta SET epoch=? WHERE id=1', (new_epoch,))

    # -- legacy operations -------------------------------------------------

    def _snapshot_page(self, page):
        if page not in self._page_snapshots and self._holds_enabled():
            row = self.conn.execute('SELECT body FROM page WHERE id=?', (page,)).fetchone()
            if row is not None:
                self._page_snapshots[page] = self._decode_model(row[0], page)

    def insert(self, data):
        record_data(data)
        for page, raw in self.conn.execute('SELECT id, body FROM page ORDER BY id'):
            slots = decode_page(raw)
            for index, (generation, value) in enumerate(slots):
                if value is None and generation < MAX_GENERATION:
                    generation += 1
                    slots[index] = (generation, data)
                    break
            else:
                index, generation = len(slots), 1
                slots.append((generation, data))
            try:
                updated = encode_page(slots)
            except PageFull:
                continue
            self._snapshot_page(page)
            self.conn.execute('UPDATE page SET body=? WHERE id=?', (updated, page))
            self._touched_pages.add(page)
            self._reconcile_blobs(page, slots)
            return RecordID(page, index, generation)
        count, high = self.conn.execute('SELECT count(*), coalesce(max(id),0) FROM page').fetchone()
        limit, = self.conn.execute('SELECT max_pages FROM geometry').fetchone()
        if count >= limit:
            raise PageFull('heap page limit reached')
        page = high + 1
        self.conn.execute('INSERT INTO page VALUES (?,?)', (page, encode_page([(1, data)])))
        self._touched_pages.add(page)
        return RecordID(page, 0, 1)

    def replace(self, record, data):
        record_data(data)
        slots, _ = self.locate(record)
        self._snapshot_page(record.page)
        slots[record.slot] = (record.generation, data)
        self.write_slots(record.page, slots)

    def delete(self, record):
        slots, _ = self.locate(record)
        self._snapshot_page(record.page)
        slots[record.slot] = (record.generation, None)
        self.write_slots(record.page, slots)

    def write_slots(self, page, slots):
        self.conn.execute('UPDATE page SET body=? WHERE id=?', (encode_page(slots), page))
        self._touched_pages.add(page)
        self._reconcile_blobs(page, slots)

    def _reconcile_blobs(self, page, slots):
        """Drop relocation rows for slots that are inline or free.

        ``EXTERNAL`` sibling markers keep their existing blob rows; the full
        model commit used by extend/recycle rewrites the whole table.
        """
        for index, (_, value) in enumerate(slots):
            if value is not EXTERNAL:
                self.conn.execute('DELETE FROM slot_blob WHERE page=? AND slot=?', (page, index))

    # -- new batch operations ---------------------------------------------

    def max_pages(self):
        return self.conn.execute('SELECT max_pages FROM geometry').fetchone()[0]

    def _ensure_blob_table(self):
        self.conn.execute('''CREATE TABLE IF NOT EXISTS slot_blob (
            page INTEGER NOT NULL,
            slot INTEGER NOT NULL,
            generation INTEGER NOT NULL,
            data BLOB NOT NULL,
            PRIMARY KEY (page, slot))''')

    def _decode_model(self, raw, page):
        """Decode one committed page into mutable ``[generation, bytes|None]``."""
        model = []
        for index, (generation, value) in enumerate(decode_page(raw)):
            if value is None:
                model.append([generation, None])
            elif value is EXTERNAL:
                blob = self.conn.execute(
                    'SELECT data FROM slot_blob WHERE page=? AND slot=?',
                    (page, index)).fetchone()
                if blob is None:
                    raise HeapError('external record extent is missing')
                model.append([generation, blob[0]])
            else:
                model.append([generation, value])
        return model

    def _load_model(self):
        """Load every page as mutable ``[generation, bytes|None]`` slots."""
        pages = {}
        rows = self.conn.execute('SELECT id, body FROM page ORDER BY id').fetchall()
        for page, raw in rows:
            pages[page] = self._decode_model(raw, page)
        return pages

    def _holds_enabled(self):
        return self.conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='hold_config'").fetchone() is not None

    def _prepare_hold_commit(self):
        """Harvest superseded held bytes and enforce the hold byte quota.

        Runs inside the open batch transaction, after every page/table change
        and before the connection commits.  A ``hold_slot`` row keeps NULL
        bytes while its incarnation still matches the live slot; the first
        commit that diverges that slot copies the previous bytes here.  Only
        rows with harvested bytes are charged, so content still identical to a
        live handle -- and a change reverted inside the same batch -- costs
        nothing.
        """
        if not self._holds_enabled():
            return
        for page, snapshot in self._page_snapshots.items():
            row = self.conn.execute('SELECT body FROM page WHERE id=?', (page,)).fetchone()
            current = self._decode_model(row[0], page) if row is not None else []
            for index, (generation, data) in enumerate(snapshot):
                if data is None:
                    continue
                now = current[index] if index < len(current) else None
                if now is not None and now[0] == generation and now[1] == data:
                    continue
                held = self.conn.execute(
                    'SELECT 1 FROM hold_slot WHERE page=? AND slot=? AND generation=? AND data IS NULL',
                    (page, index, generation)).fetchone()
                if held is not None:
                    self.conn.execute(
                        'UPDATE hold_slot SET data=? WHERE page=? AND slot=? AND generation=? AND data IS NULL',
                        (data, page, index, generation))
        limit, = self.conn.execute('SELECT byte_limit FROM hold_config').fetchone()
        charged, = self.conn.execute(
            'SELECT coalesce(sum(length(data)),0) FROM hold_slot WHERE data IS NOT NULL').fetchone()
        if charged > limit:
            raise HoldFull('batch would exceed the persistent hold byte quota')

    @staticmethod
    def _live_value(pages, record):
        if type(record) is not RecordID:
            return None
        model = pages.get(record.page)
        if model is None or record.slot >= len(model):
            return None
        generation, data = model[record.slot]
        if generation != record.generation or data is None:
            return None
        return data

    @contextmanager
    def _operation(self, name):
        """Savepoint boundary: expected failures leave no partial change."""
        savepoint = 'sp_' + name
        self.conn.execute('SAVEPOINT ' + savepoint)
        try:
            yield
            self.conn.execute('RELEASE SAVEPOINT ' + savepoint)
        except BaseException:
            self.conn.execute('ROLLBACK TO SAVEPOINT ' + savepoint)
            self.conn.execute('RELEASE SAVEPOINT ' + savepoint)
            raise

    def _commit_model(self, pages):
        """Encode every page with greedy inline packing and external markers."""
        self._ensure_blob_table()
        self._touched_pages.update(pages.keys())
        if self._holds_enabled():
            existing = dict(self.conn.execute('SELECT id, body FROM page').fetchall())
            for page in pages:
                if page in existing:
                    self._page_snapshots.setdefault(page, self._decode_model(existing[page], page))
        for page, model in pages.items():
            slot_tuples = []
            cursor = HEADER.size + len(model) * ENTRY.size
            for generation, data in model:
                if data is None:
                    slot_tuples.append((generation, None))
                elif cursor + len(data) <= PAGE_SIZE:
                    slot_tuples.append((generation, data))
                    cursor += len(data)
                else:
                    slot_tuples.append((generation, EXTERNAL))
            encoded = encode_page(slot_tuples)
            self.conn.execute('UPDATE page SET body=? WHERE id=?', (encoded, page))
            for index, (generation, value) in enumerate(slot_tuples):
                if value is EXTERNAL:
                    self.conn.execute('''INSERT INTO slot_blob(page, slot, generation, data)
                        VALUES (?, ?, ?, ?) ON CONFLICT(page, slot) DO UPDATE SET
                        generation=excluded.generation, data=excluded.data''',
                        (page, index, generation, model[index][1]))
                else:
                    self.conn.execute('DELETE FROM slot_blob WHERE page=? AND slot=?',
                                      (page, index))

    def extend(self, record, tail):
        """Append nonempty ``tail`` to ``record``; the RecordID stays valid."""
        if type(tail) is not bytes or not tail:
            raise HeapError('extend tail must be nonempty bytes')
        with self._operation('extend'):
            pages = self._load_model()
            current = self._live_value(pages, record)
            if current is None:
                raise StaleRecord('record generation is stale')
            slot = pages[record.page][record.slot]
            slot[1] = current + tail
            sizes = (len(data) for model in pages.values() for _, data in model if data is not None)
            if not capacity_feasible(sizes, self.max_pages()):
                raise PageFull('extended records do not fit the heap page limit')
            self._commit_model(pages)
        return None

    @staticmethod
    def _parse_confirmed(confirmed):
        try:
            pairs = list(confirmed)
        except TypeError:
            raise HeapError('confirmed must be a sequence of (RecordID, bytes) pairs')
        if not 1 <= len(pairs) <= 3:
            raise HeapError('recycle accepts between 1 and 3 confirmed pairs')
        parsed = []
        seen = set()
        for pair in pairs:
            if not isinstance(pair, (tuple, list)) or len(pair) != 2:
                raise HeapError('each confirmation must be a (RecordID, bytes) pair')
            record, delivered = pair
            if not isinstance(record, RecordID):
                raise HeapError('confirmation handle must be a RecordID')
            if type(delivered) is not bytes:
                raise HeapError('delivered bytes must be bytes')
            if record in seen:
                raise HeapError('duplicate confirmed handle')
            seen.add(record)
            parsed.append((record, delivered))
        return parsed

    def _allocate_in_model(self, pages, data, max_pages):
        """First-fit allocation mirroring Batch.insert on the slot directory."""
        for page in sorted(pages):
            model = pages[page]
            for index, (generation, value) in enumerate(model):
                if value is None and generation < MAX_GENERATION:
                    model[index][0] = generation + 1
                    model[index][1] = data
                    return RecordID(page, index, generation + 1)
            index = len(model)
            model.append([1, data])
            return RecordID(page, index, 1)
        count = len(pages)
        limit = max_pages
        if count >= limit:
            raise PageFull('heap page limit reached')
        page = max(pages) + 1 if pages else 1
        pages[page] = [[1, data]]
        return RecordID(page, 0, 1)

    def recycle(self, confirmed, incoming):
        """Verify deliveries, purge confirmed receipts and insert ``incoming``."""
        pairs = self._parse_confirmed(confirmed)
        if type(incoming) is not bytes or not incoming:
            raise HeapError('incoming receipt must be nonempty bytes')
        with self._operation('recycle'):
            max_pages = self.max_pages()
            pages = self._load_model()
            # Identity/delivery verification precedes every capacity decision so
            # a stale or mismatched delivery wins even when space is short.
            for record, delivered in pairs:
                current = self._live_value(pages, record)
                if current is None or current != delivered:
                    raise StaleRecord('confirmed receipt does not match the live record')
            # Purge the confirmed slots (the generation marker is retained).
            for record, _ in pairs:
                generation = pages[record.page][record.slot][0]
                pages[record.page][record.slot] = [generation, None]
            new_id = self._allocate_in_model(pages, incoming, max_pages)
            sizes = (len(data) for model in pages.values() for _, data in model if data is not None)
            if not capacity_feasible(sizes, max_pages):
                raise PageFull('replacement records do not fit the heap page limit')
            self._commit_model(pages)
        return new_id


# -- pair handover exchange ----------------------------------------------
#
# An exchange is registered in tables living in the *left* heap (the side that
# initiates every exchange).  Confirmation runs on one connection opened on the
# left database with the right database ATTACHed under ``EXCHANGE_SCHEMA``; the
# registry transition to ``committed`` (with the durable new handles) and both
# heaps' page rewrites therefore commit in a single SQLite transaction.  The
# ``ready`` notification is delivered before that transaction starts and the
# ``committed`` notification only after it has returned durably.

def exchange_pair_key(left_path, right_path):
    """Stable identity of a ``(left, right)`` heap pair across processes."""
    return json.dumps([str(Path(left_path).absolute()),
                       str(Path(right_path).absolute())], separators=(',', ':'))


def parse_exchange_handles(value, what):
    """Validate an ordered 1-3 list of distinct live-candidate RecordIDs.

    Structural mistakes are ``HeapError``; a structurally valid handle that is
    not live in its home heap is reported as ``StaleRecord`` by the caller.
    """
    try:
        items = list(value)
    except TypeError:
        raise HeapError('%s must be a sequence of 1 to 3 RecordID handles' % what)
    if not 1 <= len(items) <= 3:
        raise HeapError('%s must list between 1 and 3 records' % what)
    parsed = []
    seen = set()
    for record in items:
        if (not isinstance(record, RecordID) or type(record.page) is not int
                or type(record.slot) is not int or type(record.generation) is not int
                or not 1 <= record.page <= 65536 or record.slot < 0):
            raise HeapError('%s must contain valid RecordID handles' % what)
        if record in seen:
            raise HeapError('%s contains a duplicate RecordID' % what)
        seen.add(record)
        parsed.append(record)
    return parsed


def ensure_exchange_tables(conn):
    conn.execute('''CREATE TABLE IF NOT EXISTS exchange_reg (
        pair_key TEXT NOT NULL,
        exchange_id TEXT NOT NULL,
        left_path TEXT NOT NULL,
        right_path TEXT NOT NULL,
        status TEXT NOT NULL,
        sent_result TEXT,
        recv_result TEXT,
        PRIMARY KEY (pair_key, exchange_id))''')
    conn.execute('''CREATE TABLE IF NOT EXISTS exchange_item (
        pair_key TEXT NOT NULL,
        exchange_id TEXT NOT NULL,
        side TEXT NOT NULL,
        ord INTEGER NOT NULL,
        page INTEGER NOT NULL,
        slot INTEGER NOT NULL,
        generation INTEGER NOT NULL,
        data BLOB NOT NULL,
        PRIMARY KEY (pair_key, exchange_id, side, ord))''')


def decode_model_schema(conn, schema, raw, page):
    """Decode one page of an attached (or ``main``) schema into mutable slots."""
    model = []
    for index, (generation, value) in enumerate(decode_page(raw)):
        if value is None:
            model.append([generation, None])
        elif value is EXTERNAL:
            blob = conn.execute(
                'SELECT data FROM %s.slot_blob WHERE page=? AND slot=?' % schema,
                (page, index)).fetchone()
            if blob is None:
                raise HeapError('external record extent is missing')
            model.append([generation, bytes(blob[0])])
        else:
            model.append([generation, value])
    return model


def load_model_schema(conn, schema):
    """Load every page of one schema as ``{page: [[generation, bytes|None]]}``."""
    pages = {}
    rows = conn.execute('SELECT id, body FROM %s.page ORDER BY id' % schema).fetchall()
    for page, raw in rows:
        pages[page] = decode_model_schema(conn, schema, raw, page)
    return pages


def commit_model_schema(conn, schema, pages):
    """Encode and write a full model into one schema, reconciling blobs."""
    conn.execute('''CREATE TABLE IF NOT EXISTS %s.slot_blob (
        page INTEGER NOT NULL,
        slot INTEGER NOT NULL,
        generation INTEGER NOT NULL,
        data BLOB NOT NULL,
        PRIMARY KEY (page, slot))''' % schema)
    for page, model in pages.items():
        slot_tuples = []
        cursor = HEADER.size + len(model) * ENTRY.size
        for generation, data in model:
            if data is None:
                slot_tuples.append((generation, None))
            elif cursor + len(data) <= PAGE_SIZE:
                slot_tuples.append((generation, data))
                cursor += len(data)
            else:
                slot_tuples.append((generation, EXTERNAL))
        encoded = encode_page(slot_tuples)
        conn.execute('UPDATE %s.page SET body=? WHERE id=?' % schema, (encoded, page))
        for index, (generation, value) in enumerate(slot_tuples):
            if value is EXTERNAL:
                conn.execute('''INSERT INTO %s.slot_blob(page, slot, generation, data)
                    VALUES (?, ?, ?, ?) ON CONFLICT(page, slot) DO UPDATE SET
                    generation=excluded.generation, data=excluded.data''' % schema,
                    (page, index, generation, model[index][1]))
            else:
                conn.execute(
                    'DELETE FROM %s.slot_blob WHERE page=? AND slot=?' % schema,
                    (page, index))


def record_model_versions(conn, schema, pages):
    """Advance one schema's snapshot epoch and record final slot states.

    Exchange commits rewrite ``main`` and the ATTACHed right schema outside
    ``Heap.batch``; epoch-pinned views resolve through ``slot_hist``, so the
    cross-schema exchange transaction must append the same version history
    (and bump that schema's ``heap_meta.epoch``) atomically with its page
    rewrites.  ``pages`` is the final ``{page: [[generation, data|None]]}``
    plan already encoded by ``commit_model_schema``.
    """
    prefix = '' if schema == 'main' else schema + '.'
    conn.execute('''CREATE TABLE IF NOT EXISTS %sheap_meta (
        id INTEGER PRIMARY KEY CHECK(id=1), epoch INTEGER NOT NULL DEFAULT 0)''' % prefix)
    conn.execute('''CREATE TABLE IF NOT EXISTS %sslot_hist (
        page INTEGER NOT NULL, slot INTEGER NOT NULL, epoch INTEGER NOT NULL,
        generation INTEGER NOT NULL, data BLOB,
        PRIMARY KEY (page, slot, epoch))''' % prefix)
    conn.execute('''CREATE TABLE IF NOT EXISTS %sview_session (
        view_id TEXT PRIMARY KEY, epoch INTEGER NOT NULL, pid INTEGER NOT NULL)''' % prefix)
    row = conn.execute('SELECT epoch FROM %sheap_meta WHERE id=1' % prefix).fetchone()
    new_epoch = (0 if row is None else row[0]) + 1
    for page, model in pages.items():
        for slot, (generation, data) in enumerate(model):
            conn.execute(
                'INSERT INTO %sslot_hist(page, slot, epoch, generation, data) '
                'VALUES (?, ?, ?, ?, ?)' % prefix,
                (page, slot, new_epoch, generation, data))
    conn.execute('UPDATE %sheap_meta SET epoch=? WHERE id=1' % prefix, (new_epoch,))


def exchange_hold_check(conn, schema, pre_pages):
    """Apply the persistent-hold harvest and quota rule to one exchange side.

    Mirrors ``Batch._prepare_hold_commit`` but for a schema qualified inside
    the shared exchange transaction.  Raises ``HoldFull`` (rolling the whole
    exchange back) when the final retained-history charge exceeds the quota.
    """
    enabled = conn.execute(
        "SELECT 1 FROM %s.sqlite_master WHERE type='table' AND name='hold_config'" % schema
    ).fetchone()
    if enabled is None:
        return
    for page, snapshot in pre_pages.items():
        row = conn.execute('SELECT body FROM %s.page WHERE id=?' % schema, (page,)).fetchone()
        current = decode_model_schema(conn, schema, row[0], page) if row is not None else []
        for index, (generation, data) in enumerate(snapshot):
            if data is None:
                continue
            now = current[index] if index < len(current) else None
            if now is not None and now[0] == generation and now[1] == data:
                continue
            held = conn.execute(
                '''SELECT 1 FROM %s.hold_slot
                   WHERE page=? AND slot=? AND generation=? AND data IS NULL''' % schema,
                (page, index, generation)).fetchone()
            if held is not None:
                conn.execute(
                    '''UPDATE %s.hold_slot SET data=?
                       WHERE page=? AND slot=? AND generation=? AND data IS NULL''' % schema,
                    (data, page, index, generation))
    limit, = conn.execute('SELECT byte_limit FROM %s.hold_config' % schema).fetchone()
    charged, = conn.execute(
        'SELECT coalesce(sum(length(data)), 0) FROM %s.hold_slot WHERE data IS NOT NULL' % schema
    ).fetchone()
    if charged > limit:
        raise HoldFull('exchange would exceed the persistent hold byte quota')


def decode_result_ids(text):
    if not text:
        return []
    return [RecordID(page, slot, generation)
            for page, slot, generation in json.loads(text)]


# A salvage fingerprint is the SHA-256 of the full live bytes, lowercase hex.
HEX_DIGEST_RE = re.compile(r'[0-9a-f]{64}\Z')


def _table_exists(conn, name):
    """Whether ``name`` exists in the main schema of ``conn`` (read-only)."""
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (name,)).fetchone() is not None


def _table_names(conn):
    return {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}


def _conn_is_incomplete_salvage(conn):
    """Judge a read-only connection: no tables at all is an interrupted build."""
    if conn is None:
        return False
    try:
        names = _table_names(conn)
        if 'salvage_state' not in names:
            return 'geometry' not in names
        row = conn.execute('SELECT phase FROM salvage_state').fetchone()
    except sqlite3.DatabaseError:
        return True
    return row is not None and row[0] != 'complete'


def _probe_connection(path):
    try:
        return sqlite3.connect(Path(path).absolute().as_uri() + '?mode=ro',
                               uri=True, timeout=1)
    except sqlite3.Error:
        return None


def _is_incomplete_salvage(path):
    """Whether an existing ``path`` is a salvage build not yet completed.

    A target only ever exists at the requested path once a salvage has started
    creating it (an existing official heap is refused before any write), so a
    file that lacks both ``salvage_state`` and the ordinary ``geometry`` table
    -- or whose ``salvage_state`` still says ``building`` -- is an
    interrupted build.  A completed build carries ``salvage_state='complete'``
    and is opened normally.
    """
    if not Path(path).exists():
        return False
    conn = _probe_connection(path)
    try:
        return _conn_is_incomplete_salvage(conn)
    finally:
        if conn is not None:
            conn.close()


class Heap:
    def __init__(self, path):
        self.path = Path(path).absolute()

    def connect(self, create=False):
        mode = 'rwc' if create else 'rw'
        conn = sqlite3.connect(self.path.as_uri() + '?mode=' + mode, uri=True, isolation_level=None, timeout=4)
        try:
            conn.execute('PRAGMA synchronous=FULL')
            if not create and _conn_is_incomplete_salvage(conn):
                raise HeapError('heap is an incomplete salvage build')
        except (sqlite3.Error, HeapError):
            conn.close()
            raise
        return conn

    def connect_to(self, path, create=False):
        """Connect to an arbitrary path (used while building a salvage target)."""
        mode = 'rwc' if create else 'rw'
        conn = sqlite3.connect(Path(path).absolute().as_uri() + '?mode=' + mode,
                               uri=True, isolation_level=None, timeout=4)
        try:
            conn.execute('PRAGMA synchronous=FULL')
        except sqlite3.Error:
            conn.close()
            raise
        return conn

    @contextmanager
    def _salvage_snapshot(self):
        """Yield a connection to a private snapshot of the stopped source.

        Reading the source in place -- even read-only -- can make SQLite
        create WAL/SHM sidecars next to it.  Salvage must leave the source's
        persistent files untouched, so the database and any committed WAL are
        copied into a private temporary directory and read there.  The copy is
        writable, letting SQLite replay the copied WAL before any page is
        inspected.
        """
        with tempfile.TemporaryDirectory(prefix='salvage-src-') as temp:
            base = Path(temp) / self.path.name
            shutil.copyfile(self.path, base)
            wal = Path(str(self.path) + '-wal')
            if wal.exists() and wal.stat().st_size:
                shutil.copyfile(wal, Path(str(base) + '-wal'))
            conn = sqlite3.connect(base.as_uri() + '?mode=rw', uri=True,
                                   isolation_level=None, timeout=4)
            try:
                conn.execute('PRAGMA cache_size=-256')
                conn.execute('BEGIN')
                try:
                    yield conn
                finally:
                    try:
                        conn.rollback()
                    except sqlite3.Error:
                        pass
            finally:
                conn.close()

    @classmethod
    def initialize(cls, path, max_pages):
        if type(max_pages) is not int or not 1 <= max_pages <= 65536:
            raise HeapError('invalid page capacity')
        heap = cls(path)
        with closing(heap.connect(create=True)) as conn, conn:
            if conn.execute('PRAGMA journal_mode=WAL').fetchone() != ('wal',):
                raise HeapError('SQLite WAL is unavailable')
            conn.execute('BEGIN IMMEDIATE')
            conn.execute('CREATE TABLE IF NOT EXISTS geometry (id INTEGER PRIMARY KEY CHECK(id=1), max_pages INTEGER NOT NULL)')
            conn.execute('CREATE TABLE IF NOT EXISTS page (id INTEGER PRIMARY KEY, body BLOB NOT NULL)')
            conn.execute('''CREATE TABLE IF NOT EXISTS slot_blob (
                page INTEGER NOT NULL,
                slot INTEGER NOT NULL,
                generation INTEGER NOT NULL,
                data BLOB NOT NULL,
                PRIMARY KEY (page, slot))''')
            for statement in RECLAIM_SCHEMA_SQL:
                conn.execute(statement)
            conn.execute('INSERT OR IGNORE INTO heap_meta(id, epoch) VALUES (1, 0)')
            conn.execute('INSERT OR IGNORE INTO geometry VALUES (1,?)', (max_pages,))
            if conn.execute('SELECT max_pages FROM geometry').fetchone() != (max_pages,):
                raise HeapError('existing heap has a different page capacity')
        return heap

    # -- salvage from a damaged, quiescent source -------------------------

    @staticmethod
    def _parse_salvage_catalog(catalog):
        """Consume the trusted pre-accident catalog in one forward pass.

        Returns ``(records, fingerprints)`` in catalog order.  Each entry is
        ``(RecordID, fingerprint-or-None)`` where the fingerprint is the
        64-character lowercase hex SHA-256 of the full live bytes, and ``None``
        marks a slot that was already retired before the accident.  A
        malformed pair or fingerprint, a handle that cannot name a real slot,
        or the same page slot listed twice (even at another generation)
        raises ``HeapError``; the whole catalog is bounded by
        ``MAX_SALVAGE_CATALOG`` entries.
        """
        try:
            iterator = iter(catalog)
        except TypeError:
            raise HeapError('catalog must be an iterable of (RecordID, fingerprint) entries')
        records = []
        # Store digests as raw 32-byte values; ``None`` marks a retired slot.
        fingerprints = []
        seen = set()
        for item in iterator:
            if len(records) >= MAX_SALVAGE_CATALOG:
                raise HeapError('catalog lists more than %d slots' % MAX_SALVAGE_CATALOG)
            if not isinstance(item, (tuple, list)) or len(item) != 2:
                raise HeapError('each catalog entry must be a (RecordID, fingerprint) pair')
            record, fingerprint = item
            View._validate_identity(record)
            if not 1 <= record.page <= 65536 or not 0 <= record.slot <= MAX_SLOT_INDEX:
                raise HeapError('catalog handle has an out-of-range page or slot')
            if not 1 <= record.generation <= MAX_GENERATION:
                raise HeapError('catalog handle has an invalid generation')
            if (record.page, record.slot) in seen:
                raise HeapError('catalog lists the same page slot twice')
            seen.add((record.page, record.slot))
            if fingerprint is not None:
                if type(fingerprint) is not str or not HEX_DIGEST_RE.fullmatch(fingerprint):
                    raise HeapError('catalog fingerprint must be 64 lowercase hex characters')
                fingerprints.append(bytes.fromhex(fingerprint))
            else:
                fingerprints.append(None)
            records.append(record)
        return records, fingerprints

    @staticmethod
    def _salvage_page_slots(raw):
        """Decode one page for salvage, tolerating a corrupt header or entry.

        Returns ``(header_ok, entries, payload)``.  When the header is intact
        each directory entry is ``(generation, start, size, external)``;
        ``start`` is ``None`` for a free or external slot.  Extents are *not*
        required to be in bounds or contiguous, so one overlong slot cannot
        stop its healthy siblings from being examined.  When the header is
        unreadable no entry can be trusted: ``entries`` is empty, which makes
        every inline slot of that page ineligible as a byte source.
        """
        if len(raw) != PAGE_SIZE:
            return False, [], b''
        magic, count = HEADER.unpack_from(raw)
        directory_end = HEADER.size + count * ENTRY.size
        if magic != MAGIC or directory_end > PAGE_SIZE:
            return False, [], b''
        entries = []
        for index in range(count):
            generation, offset, size = ENTRY.unpack_from(raw, HEADER.size + index * ENTRY.size)
            if not generation:
                # A zero generation is a malformed entry, not a broken header:
                # keep the directory intact so siblings remain checkable, but
                # mark this slot unusable (generation 0 never matches a handle).
                entries.append((0, None, 0, False))
                continue
            if not size and not offset:
                entries.append((generation, None, 0, False))
            elif offset == EXT_MARKER:
                entries.append((generation, None, 0, True))
            else:
                entries.append((generation, offset, size, False))
        return True, entries, raw[directory_end:]

    def salvage(self, target, catalog):
        """Rebuild a healthy heap at ``target`` from this damaged source.

        The source is the stopped, damaged repository; its page quota and
        commit history are readable, the damage is confined to receipt pages
        and relocated bytes, and its persistent content is never modified.
        ``catalog`` is the trusted pre-accident directory: an unordered
        iterator, consumed once, of at most ``MAX_SALVAGE_CATALOG``
        ``(RecordID, fingerprint)`` entries, one per page slot, each carrying
        the slot's last confirmed generation and the SHA-256 (lowercase hex)
        of its live bytes (``None`` for a slot already retired before the
        accident).  Slots absent from the catalog are never delivered.

        Returns ``(restored, lost)``: surviving handles rescued and surviving
        handles confirmed lost, each in catalog order.  A surviving slot is
        restored when its bytes come from an independently verifiable
        current slot, matching relocated bytes, or a committed version of the
        exact handle -- every candidate is checked against the catalog
        fingerprint.  A page with a damaged header contributes no inline
        bytes; on an intact page one out-of-bounds slot does not block its
        healthy siblings.  When two slots claim the same or intersecting
        *valid* inline range, that span proves neither of them (a slot with
        another verifiable source is still restored).  A same-generation
        commit whose bytes disagree is a loss, and a retired slot is never
        delivered even if historical bytes remain.

        Raises ``HeapError`` for an empty, oversized, duplicated or invalid
        catalog, or when ``target`` is already an official heap.  An
        interrupted build leaves a target that ordinary opens refuse; retrying
        with the same path rebuilds it.  Once this returns, ``Heap(target)``
        reads and writes directly, inheriting the source's page quota,
        generations and allocation order; a reused slot advances past the
        pre-accident confirmed generation.
        """
        records, fingerprints = self._parse_salvage_catalog(catalog)
        if not records:
            raise HeapError('catalog is empty')
        if not self.path.exists():
            raise HeapError('source heap does not exist')
        target_path = Path(target).absolute()
        if target_path == self.path:
            raise HeapError('salvage target must differ from the source heap')

        with self._salvage_snapshot() as sources:
            flags = self._salvage_from_snapshot(
                sources, target_path, records, fingerprints)

        restored_out = tuple(record for index, record in enumerate(records)
                             if flags[index] == 1)
        lost_out = tuple(record for index, record in enumerate(records)
                         if flags[index] == 2)
        return restored_out, lost_out

    def _salvage_from_snapshot(self, sources, target_path, records, fingerprints):
        """Analyse the snapshot and build the target, returning per-slot flags.

        The snapshot is read inside one transaction and streamed one page at a
        time, so the whole directory is never materialised.  Flags mark each
        catalog entry: 0 unknown, 1 restored, 2 lost (retired stays 0).
        """
        geometry = sources.execute('SELECT max_pages FROM geometry').fetchone()
        if geometry is None:
            raise HeapError('source heap has no geometry')
        max_pages = geometry[0]
        # A handle must name a page the source quota could ever allocate;
        # otherwise it is an invalid handle, not merely a missing slot.
        if any(record.page > max_pages for record in records):
            raise HeapError('catalog handle has an out-of-range page')
        has_blob = _table_exists(sources, 'slot_blob')
        has_hist = _table_exists(sources, 'slot_hist')
        flags = bytearray(len(records))
        self._prepare_salvage_target(target_path, max_pages)

        page_map = {}
        for index, record in enumerate(records):
            page_map.setdefault(record.page, []).append(index)

        target_conn = self._open_salvage_target(target_path)
        try:
            target_conn.execute('BEGIN IMMEDIATE')
            for page_id in sorted(page_map):
                entries = page_map[page_id]
                row = sources.execute(
                    'SELECT body FROM page WHERE id=?', (page_id,)).fetchone()
                raw = row[0] if row is not None else None
                restored = self._salvage_analyse_page(
                    sources, page_id, raw, records, fingerprints, entries,
                    has_blob, has_hist)
                for index in entries:
                    if fingerprints[index] is not None:
                        flags[index] = 1 if records[index] in restored else 2
                self._salvage_write_page(target_conn, page_id,
                                         records, restored, entries)
            target_conn.execute('UPDATE salvage_state SET phase=? WHERE id=1',
                                ('complete',))
            target_conn.commit()
            # Fold the whole build into the main database file now, so an
            # immediate reopen does not have to replay a large WAL.
            target_conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        except BaseException:
            try:
                target_conn.rollback()
            except sqlite3.Error:
                pass
            raise
        finally:
            target_conn.close()
        return flags

    def _salvage_analyse_page(self, source, page_id, raw, records,
                              fingerprints, entries, has_blob, has_hist):
        """Classify every catalog slot on one page, returning restored bytes.

        Returns ``{record: bytes}`` for the slots with a verified source.  All
        other non-retired slots are losses (the caller derives that from the
        absence of an entry).  ``raw`` is ``None`` when the source has no page
        row for this id (bytes may still survive in relocated storage or
        history).
        """
        if raw is None:
            header_ok, page_entries, payload = False, [], b''
        else:
            header_ok, page_entries, payload = self._salvage_page_slots(raw)
        base = HEADER.size + len(page_entries) * ENTRY.size

        def entry_for(record):
            if not header_ok or record.slot >= len(page_entries):
                return None
            return page_entries[record.slot]

        def valid_span(entry):
            if entry is None:
                return None
            generation, start, size, external = entry
            if external or start is None or not size:
                return None
            if start < base or start + size > PAGE_SIZE:
                return None
            return start, start + size

        # Every *valid* claimed inline range on the page, for contention.
        all_spans = []
        for other_slot, other_entry in enumerate(page_entries):
            span = valid_span(other_entry)
            if span is not None:
                all_spans.append((span[0], span[1], other_slot))

        restored = {}
        for index in entries:
            record = records[index]
            fingerprint = fingerprints[index]
            if fingerprint is None:
                continue  # retired: never delivered, even with lingering bytes
            entry = entry_for(record)

            def contested():
                span = valid_span(entry)
                if span is None:
                    return False
                return any(other_slot != record.slot and span[0] < end and start < span[1]
                           for start, end, other_slot in all_spans)

            data = None
            # 1. An independently verifiable *current* slot: the page header
            #    must be intact, its own directory entry must still carry the
            #    confirmed generation, and the extent must be wholly in bounds
            #    and not contested by a sibling's overlapping valid range.
            if entry is not None and entry[0] == record.generation and not contested():
                span = valid_span(entry)
                if span is not None:
                    start, end = span
                    candidate = payload[start - base:end - base]
                    if hashlib.sha256(candidate).digest() == fingerprint:
                        data = candidate
            # 2. Relocated bytes belonging to the same incarnation.  These are
            #    independent of the page directory, so a broken header or a
            #    reused slot does not disqualify them.
            if data is None and has_blob:
                row = source.execute(
                    'SELECT generation, data FROM slot_blob WHERE page=? AND slot=?',
                    (page_id, record.slot)).fetchone()
                if row is not None and row[0] == record.generation:
                    candidate = bytes(row[1])
                    if hashlib.sha256(candidate).digest() == fingerprint:
                        data = candidate
            # 3. A committed version of exactly this handle.  A same-generation
            #    commit whose bytes disagree cannot be used, so it stays lost.
            if data is None and has_hist:
                rows = source.execute(
                    'SELECT data FROM slot_hist WHERE page=? AND slot=? AND generation=?',
                    (page_id, record.slot, record.generation)).fetchall()
                for (stored,) in rows:
                    if stored is not None:
                        candidate = bytes(stored)
                        if hashlib.sha256(candidate).digest() == fingerprint:
                            data = candidate
                            break
            if data is not None:
                restored[record] = data
        return restored

    def _salvage_write_page(self, conn, page_id, records, restored, entries):
        """Encode one final page into the target and baseline its history."""
        slots = sorted((records[index].slot, records[index]) for index in entries)
        highest = max(slot for slot, _ in slots) if slots else -1
        model = [[1, None] for _ in range(highest + 1)]
        for slot, record in slots:
            model[slot] = [record.generation, restored.get(record)]
        slot_tuples = []
        cursor = HEADER.size + len(model) * ENTRY.size
        for generation, data in model:
            if data is None:
                slot_tuples.append((generation, None))
            elif cursor + len(data) <= PAGE_SIZE:
                slot_tuples.append((generation, data))
                cursor += len(data)
            else:
                slot_tuples.append((generation, EXTERNAL))
        conn.execute('INSERT INTO page VALUES (?,?)', (page_id, encode_page(slot_tuples)))
        for index, (generation, data) in enumerate(model):
            if data is not None and slot_tuples[index][1] is EXTERNAL:
                conn.execute('INSERT INTO slot_blob(page, slot, generation, data) '
                             'VALUES (?,?,?,?)', (page_id, index, generation, data))
            conn.execute('INSERT INTO slot_hist(page, slot, epoch, generation, data) '
                         'VALUES (?,?,?,?,?)', (page_id, index, 1, generation, data))

    def _prepare_salvage_target(self, target_path, max_pages):
        """Create or replace the target's ``building`` scaffolding.

        An existing file is only acceptable if it is a salvage build that was
        interrupted before completion; an official heap is refused.  Replacing
        a leftover removes its sidecar WAL/SHM files and any leftover
        ``.salvage-*`` temporary, so no stale state can confuse the rebuild.
        """
        if target_path.exists():
            if not target_path.is_file():
                raise HeapError('salvage target is not a database file')
            if not _is_incomplete_salvage(target_path):
                raise HeapError('salvage target is already an official heap')
            for suffix in ('', '-wal', '-shm'):
                candidate = Path(str(target_path) + suffix)
                if candidate.exists():
                    candidate.unlink()
            for leftover in target_path.parent.glob('.salvage-*'):
                try:
                    leftover.unlink()
                except OSError:
                    pass
        conn = self.connect_to(target_path, create=True)
        try:
            if conn.execute('PRAGMA journal_mode=WAL').fetchone() != ('wal',):
                raise HeapError('SQLite WAL is unavailable')
            conn.execute('PRAGMA synchronous=FULL')
            conn.execute('PRAGMA cache_size=-256')
            conn.execute('BEGIN IMMEDIATE')
            conn.execute('CREATE TABLE geometry '
                         '(id INTEGER PRIMARY KEY CHECK(id=1), max_pages INTEGER NOT NULL)')
            conn.execute('CREATE TABLE page (id INTEGER PRIMARY KEY, body BLOB NOT NULL)')
            conn.execute('''CREATE TABLE slot_blob (
                page INTEGER NOT NULL, slot INTEGER NOT NULL,
                generation INTEGER NOT NULL, data BLOB NOT NULL,
                PRIMARY KEY (page, slot))''')
            for statement in RECLAIM_SCHEMA_SQL:
                conn.execute(statement)
            for statement in SALVAGE_SCHEMA_SQL:
                conn.execute(statement)
            conn.execute('INSERT INTO geometry VALUES (1,?)', (max_pages,))
            conn.execute('INSERT INTO heap_meta(id, epoch) VALUES (1, 1)')
            conn.execute('INSERT INTO salvage_state VALUES (1, ?)', ('building',))
            conn.commit()
        finally:
            conn.close()

    def _open_salvage_target(self, target_path):
        conn = self.connect_to(target_path, create=False)
        conn.execute('PRAGMA cache_size=-256')
        conn.execute('PRAGMA synchronous=FULL')
        return conn

    def _ensure_reclaim_schema(self, conn):
        # CREATE TABLE IF NOT EXISTS for an existing schema is a read-only
        # no-op, so opening a view while another process holds the write lock
        # (a staged-but-uncommitted batch) still succeeds as a pure read.
        for statement in RECLAIM_SCHEMA_SQL:
            conn.execute(statement)

    @contextmanager
    def view(self):
        """Open a read view pinned to the current committed epoch.

        The snapshot is logical (``heap_meta.epoch`` plus the retained
        ``slot_hist`` chain), not a long-lived SQLite read transaction, so a
        concurrent ``reclaim_space`` in another process can checkpoint and
        compact the directory without this view closing, reading or
        responding.  The session row is committed before the view is yielded
        and removed when the context exits; a process killed without closing
        leaves a row that reclaim treats as dead via its pid.

        Registration is best effort: if a writer currently holds the write
        lock (e.g. a process staging an uncommitted batch), the view still
        opens and reads the last committed state; such a view is simply not
        pinned by a later reclaim until it re-registers.
        """
        conn = self.connect()
        view_id = uuid.uuid4().hex
        registered = False
        try:
            self._ensure_reclaim_schema(conn)
            # Views do lazy point reads of a few receipts; cap the per-view
            # page cache so a long-lived handover process keeps a tiny RSS
            # footprint even when it sweeps many handles.
            conn.execute('PRAGMA cache_size=-256')
            meta = conn.execute('SELECT epoch FROM heap_meta WHERE id=1').fetchone()
            epoch = meta[0] if meta is not None else 0
            # A short busy wait keeps view opening non-blocking when a
            # staged writer holds the write lock; the normal acceptance
            # opens views at quiescent boundaries so the insert lands at once.
            conn.execute('PRAGMA busy_timeout=250')
            try:
                conn.execute(
                    'INSERT INTO view_session(view_id, epoch, pid) VALUES (?, ?, ?)',
                    (view_id, epoch, os.getpid()))
                registered = True
            except sqlite3.OperationalError:
                registered = False
            view = View(conn, epoch=epoch, view_id=view_id if registered else None)
            try:
                yield view
            finally:
                if registered:
                    try:
                        conn.execute(
                            'DELETE FROM view_session WHERE view_id=?', (view_id,))
                    except sqlite3.Error:
                        pass
        finally:
            conn.close()

    def reclaim_space(self):
        """Reclaim WAL and auxiliary space without invalidating open views.

        Call from an independent maintenance process between write batches.
        Returns ``None`` on success.  Open ordinary views (possibly in other
        processes, possibly stopped) keep reading their own opening epoch via
        the retained ``slot_hist`` coordinates; new views read the latest
        committed state and stale handles still raise ``StaleRecord``.

        The compaction keeps, for every registered live view, the exact
        chain coordinate of ``state_at(view_epoch)`` for every slot (a view
        may query any RecordID, including one never read before), plus the
        newest chain tip of each slot so views opened at the current epoch
        after this reclaim remain resolvable until the next one.  All other
        intermediate corrections are deleted; the WAL is checkpointed and
        truncated, the database is VACUUMed, and the WAL is truncated once
        more (VACUUM streams its rebuilt pages through the WAL).
        """
        conn = self.connect()
        try:
            self._ensure_reclaim_schema(conn)
            conn.execute('BEGIN IMMEDIATE')
            sessions = conn.execute(
                'SELECT view_id, epoch, pid FROM view_session').fetchall()
            active_epochs = []
            for view_id, epoch, pid in sessions:
                if pid_is_alive(pid):
                    active_epochs.append(epoch)
                else:
                    # The owning process is gone; its pin can be reclaimed.
                    conn.execute('DELETE FROM view_session WHERE view_id=?', (view_id,))

            keep = set()
            for page, slot, epoch in conn.execute(
                    'SELECT page, slot, max(epoch) FROM slot_hist GROUP BY page, slot'):
                keep.add((page, slot, epoch))
            for epoch in active_epochs:
                for page, slot, bound in conn.execute(
                        '''SELECT page, slot, max(epoch) FROM slot_hist
                           WHERE epoch <= ? GROUP BY page, slot''', (epoch,)):
                    keep.add((page, slot, bound))

            if keep:
                conn.execute(
                    'CREATE TEMP TABLE _keep_hist (page INTEGER, slot INTEGER, epoch INTEGER)')
                conn.executemany(
                    'INSERT INTO _keep_hist(page, slot, epoch) VALUES (?, ?, ?)',
                    tuple(keep))
                conn.execute(
                    '''DELETE FROM slot_hist WHERE NOT EXISTS (
                           SELECT 1 FROM _keep_hist k
                           WHERE k.page = slot_hist.page
                             AND k.slot = slot_hist.slot
                             AND k.epoch = slot_hist.epoch)''')
                conn.execute('DROP TABLE _keep_hist')
            else:
                conn.execute('DELETE FROM slot_hist')
            conn.commit()

            # Physical reclamation.  Idle view connections hold no SQLite
            # read transaction (epoch views query in autocommit), so the
            # truncating checkpoint is not blocked by them even when their
            # processes are SIGSTOPped.
            conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            conn.execute('VACUUM')
            conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        except BaseException:
            try:
                conn.rollback()
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        return None

    # -- streaming binary corrections (RCF1) ------------------------------

    @staticmethod
    def _correction_key(record):
        """Compact integer identity of one ``RecordID`` for dictionary keys."""
        return (record[0] << 40) | (record[1] << 32) | record[2]

    def apply_corrections(self, source):
        """Apply a calibration-desk ``RCF1`` binary correction packet.

        The packet is streamed from ``source`` (whose ``read(n)`` may return
        fewer than ``n`` bytes; an empty read ends the stream, and no rewind
        is possible).  Format problems -- a bad header, an out-of-range page,
        slot, generation or nonempty segment, conflicting overlaps between
        fragments of the same handle, truncation, a bad SHA-256 trailer, or
        extra bytes after the trailer -- raise :class:`PatchFormat` and take
        precedence over every content check.

        Once the whole packet is known to be well formed, every old byte run
        must match the same single currently committed state of its receipt:
        a dead/stale handle, a receipt shorter than a fragment's end, or any
        mismatched old byte raises :class:`StaleRecord` and changes nothing.
        On success all segments take effect together; unspecified bytes,
        handles and the page quota are all preserved.  Corrections still obey
        the persistent retention quota: an over-quota packet raises
        :class:`HoldFull` (and rolls back) just like an ordinary batch.
        Returns ``None``.
        """
        # The fragment payloads (old + new bytes) can total well above the RSS
        # budget, so they are spooled to a private unlinked temporary file and
        # re-read in order; only compact integer metadata stays resident.
        with closing(self.connect()) as geo_conn:
            max_pages, = geo_conn.execute(
                'SELECT max_pages FROM geometry').fetchone()

        # Validate the source shape before allocating the spool so a rejected
        # non-stream leaves no temporary file behind.
        reader = _RCF1Reader(source)
        spool = tempfile.TemporaryFile(prefix='rcf1-')
        # One compact entry per fragment, linked by RecordID group and by page
        # so both overlap checking and page-by-page application stay streamed.
        slots = array.array('H')
        generations = array.array('I')
        offsets = array.array('H')
        lengths = array.array('H')
        spool_offsets = array.array('Q')
        group_next = array.array('i')
        page_next = array.array('i')
        group_head = {}
        page_head = array.array('i', [-1]) * (max_pages + 1)
        fragment_count = 0
        try:
            # ---- Phase 1: stream, validate framing, spool the bytes -------
            magic, count = reader.unpack(RCF1_HEADER)
            if magic != RCF1_MAGIC or not RCF1_MIN_FRAGMENTS <= count <= RCF1_MAX_FRAGMENTS:
                raise PatchFormat('invalid RCF1 header or fragment count')
            for index in range(count):
                page, slot, generation, offset, length = reader.unpack(RCF1_FIELD)
                if not 1 <= page <= max_pages or slot > MAX_SLOT_INDEX \
                        or not 1 <= generation <= MAX_GENERATION or not length \
                        or offset + length > MAX_RECORD_PAYLOAD:
                    raise PatchFormat('RCF1 fragment has an out-of-range field')
                old_pos = spool.tell()
                spool.write(reader.read(length))
                spool.write(reader.read(length))
                spool_offsets.append(old_pos)
                slots.append(slot)
                generations.append(generation)
                offsets.append(offset)
                lengths.append(length)
                key = self._correction_key((page, slot, generation))
                head = group_head.get(key, -1)
                group_next.append(head)
                group_head[key] = fragment_count
                page_next.append(page_head[page])
                page_head[page] = fragment_count
                fragment_count += 1
            expected = reader.read_digest()
            if not hmac.compare_digest(expected, reader.digest_so_far()):
                raise PatchFormat('RCF1 checksum does not match the packet bytes')
            # The stream must end immediately after the 32-byte digest.
            reader.require_end()

            # ---- Phase 2a: structural overlap consistency ---------------
            # All of this is format validation, so it still precedes every
            # StaleRecord check.  A group whose fragments intersect must agree
            # on both the old and the new byte at every shared position.  The
            # merged old/new runs (one entry per covered position) are reused
            # for verification and application so a shared byte is corrected
            # exactly once.
            merged_groups = {}
            for key, head in group_head.items():
                if group_next[head] < 0:
                    continue  # single fragment: nothing can conflict
                old_merged = bytearray()
                new_merged = bytearray()
                covered = bytearray()
                cursor = head
                while cursor >= 0:
                    start = offsets[cursor]
                    size = lengths[cursor]
                    end = start + size
                    spool.seek(spool_offsets[cursor])
                    old_bytes = spool.read(size)
                    new_bytes = spool.read(size)
                    if end > len(covered):
                        old_merged.extend(b'\x00' * (end - len(covered)))
                        new_merged.extend(b'\x00' * (end - len(covered)))
                        covered.extend(b'\x00' * (end - len(covered)))
                    for position in range(start, end):
                        rel = position - start
                        if covered[position]:
                            if old_merged[position] != old_bytes[rel] or \
                                    new_merged[position] != new_bytes[rel]:
                                raise PatchFormat(
                                    'RCF1 overlapping fragments disagree on a byte')
                        else:
                            covered[position] = 1
                            old_merged[position] = old_bytes[rel]
                            new_merged[position] = new_bytes[rel]
                    cursor = group_next[cursor]
                merged_groups[key] = (old_merged, new_merged, covered)

            # ---- Phase 2b: verify the committed state, then atomically apply
            conn = self.connect()
            conn.execute('PRAGMA cache_size=-256')
            try:
                conn.execute('BEGIN IMMEDIATE')
                writer = Batch(conn)
                for page in range(1, max_pages + 1):
                    head = page_head[page]
                    if head < 0:
                        continue
                    row = conn.execute(
                        'SELECT body FROM page WHERE id=?', (page,)).fetchone()
                    if row is None:
                        raise StaleRecord('correction names a page that does not exist')
                    model = writer._decode_model(row[0], page)
                    # Collect the distinct RecordID groups on this page.
                    page_groups = {}
                    index = head
                    while index >= 0:
                        key = self._correction_key(
                            (page, slots[index], generations[index]))
                        page_groups.setdefault(
                            key, (slots[index], generations[index], []))[2].append(index)
                        index = page_next[index]
                    # Verify every group against this one committed snapshot
                    # before any byte of the page is changed.  A non-merged
                    # group may still hold several disjoint fragments, each of
                    # which is checked (and later applied) at its own offset.
                    for key, (slot, generation, members) in page_groups.items():
                        if slot >= len(model) or model[slot][0] != generation \
                                or model[slot][1] is None:
                            raise StaleRecord(
                                'correction handle is stale or no longer live')
                        current = model[slot][1]
                        merged = merged_groups.get(key)
                        if merged is not None:
                            old_merged, _, covered = merged
                            if len(current) < len(covered):
                                raise StaleRecord(
                                    'correction segment extends past the live receipt')
                            for position, flag in enumerate(covered):
                                if flag and current[position] != old_merged[position]:
                                    raise StaleRecord(
                                        'correction old bytes do not match the live receipt')
                        else:
                            for index in members:
                                start, size = offsets[index], lengths[index]
                                end = start + size
                                if len(current) < end:
                                    raise StaleRecord(
                                        'correction segment extends past the live receipt')
                                spool.seek(spool_offsets[index])
                                if current[start:end] != spool.read(size):
                                    raise StaleRecord(
                                        'correction old bytes do not match the live receipt')
                    # All old bytes on this page match: apply each group once,
                    # so a byte shared by overlapping fragments is corrected
                    # exactly once while unspecified bytes stay untouched.
                    for key, (slot, generation, members) in page_groups.items():
                        payload = bytearray(model[slot][1])
                        merged = merged_groups.get(key)
                        if merged is not None:
                            _, new_merged, covered = merged
                            for position, flag in enumerate(covered):
                                if flag:
                                    payload[position] = new_merged[position]
                        else:
                            for index in members:
                                start, size = offsets[index], lengths[index]
                                spool.seek(spool_offsets[index] + size)
                                payload[start:start + size] = spool.read(size)
                        model[slot][1] = bytes(payload)
                    writer._commit_model({page: model})
                # Retention harvest/quota and epoch history share this commit;
                # a rejected commit leaves the whole correction unapplied.
                writer._record_snapshot_versions()
                writer._prepare_hold_commit()
                conn.commit()
            except BaseException:
                try:
                    conn.rollback()
                except sqlite3.Error:
                    pass
                raise
            finally:
                conn.close()
        finally:
            spool.close()
        return None

    @contextmanager
    def batch(self):
        conn = self.connect()
        try:
            conn.execute('BEGIN IMMEDIATE')
            writer = Batch(conn)
            try:
                yield writer
            except BaseException:
                conn.rollback()
                raise
            # Snapshot version history and hold harvesting share the batch
            # transaction; a rejected commit leaves every table unchanged.
            try:
                writer._record_snapshot_versions()
                writer._prepare_hold_commit()
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
        finally:
            conn.close()

    # -- persistent handover holds ----------------------------------------

    @staticmethod
    def _validate_hold_name(name):
        if type(name) is not str or not HOLD_NAME_RE.fullmatch(name):
            raise HeapError('hold name must be 1-32 ASCII letters, digits, underscore or hyphen')

    def enable_holds(self, byte_limit):
        if type(byte_limit) is not int or not MIN_HOLD_BYTES <= byte_limit <= MAX_HOLD_BYTES:
            raise HeapError('hold byte limit must be an integer between 1 and 64 MiB')
        with closing(self.connect()) as conn, conn:
            conn.execute('BEGIN IMMEDIATE')
            conn.execute('''CREATE TABLE IF NOT EXISTS hold_config (
                id INTEGER PRIMARY KEY CHECK(id=1),
                byte_limit INTEGER NOT NULL)''')
            conn.execute('''CREATE TABLE IF NOT EXISTS hold_name (
                name TEXT PRIMARY KEY,
                bit INTEGER NOT NULL)''')
            conn.execute('''CREATE TABLE IF NOT EXISTS hold_slot (
                page INTEGER NOT NULL,
                slot INTEGER NOT NULL,
                generation INTEGER NOT NULL,
                mask INTEGER NOT NULL,
                data BLOB,
                PRIMARY KEY (page, slot, generation))''')
            row = conn.execute('SELECT byte_limit FROM hold_config').fetchone()
            if row is None:
                conn.execute('INSERT INTO hold_config VALUES (1,?)', (byte_limit,))
            elif row[0] != byte_limit:
                raise HeapError('holds are already enabled with a different byte limit')
        return None

    def hold(self, name, records):
        self._validate_hold_name(name)
        try:
            items = list(records)
        except TypeError:
            raise HeapError('records must be a sequence of live RecordID handles')
        if not 1 <= len(items) <= MAX_HOLD_RECORDS:
            raise HeapError('a hold freezes between 1 and 4096 distinct live handles')
        handles = []
        seen = set()
        for record in items:
            if not isinstance(record, RecordID) or type(record.page) is not int or \
                    type(record.slot) is not int or type(record.generation) is not int \
                    or not 1 <= record.page <= 65536 or record.slot < 0:
                raise HeapError('each held handle must be a valid RecordID')
            if record in seen:
                raise HeapError('a hold cannot list the same handle twice')
            seen.add(record)
            handles.append(record)
        with closing(self.connect()) as conn, conn:
            conn.execute('BEGIN IMMEDIATE')
            if conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='hold_config'").fetchone() is None:
                raise HeapError('holds are not enabled on this heap')
            existing = conn.execute('SELECT bit FROM hold_name WHERE name=?', (name,)).fetchone()
            if existing is not None:
                bit = existing[0]
                current = conn.execute(
                    'SELECT page, slot, generation FROM hold_slot WHERE mask & ? != 0 ORDER BY page, slot, generation',
                    (bit,)).fetchall()
                expected = sorted((r.page, r.slot, r.generation) for r in handles)
                if current != expected:
                    raise HeapError('hold name already exists with a different handle set')
                # Retry with the identical set: the frozen bytes stay untouched,
                # even when some of these handles have since gone stale.
                return None
            count, = conn.execute('SELECT count(*) FROM hold_name').fetchone()
            if count >= MAX_HOLD_NAMES:
                raise HeapError('at most eight named holds may be retained at once')
            writer = Batch(conn)
            # A new hold freezes only currently-live handles; one stale handle
            # rejects the whole name before any row becomes visible.
            model = writer._load_model()
            for record in handles:
                if writer._live_value(model, record) is None:
                    raise StaleRecord('cannot freeze a stale or missing record')
            used = conn.execute('SELECT coalesce(sum(bit),0) FROM hold_name').fetchone()[0]
            bit = None
            for candidate in range(MAX_HOLD_NAMES):
                flag = 1 << candidate
                if not used & flag:
                    bit = flag
                    break
            conn.execute('INSERT INTO hold_name VALUES (?,?)', (name, bit))
            for record in handles:
                conn.execute('''INSERT INTO hold_slot(page, slot, generation, mask, data)
                    VALUES (?,?,?,?,NULL) ON CONFLICT(page, slot, generation)
                    DO UPDATE SET mask = hold_slot.mask | excluded.mask''',
                    (record.page, record.slot, record.generation, bit))
        return None

    def held_get(self, name, record):
        self._validate_hold_name(name)
        if not isinstance(record, RecordID):
            raise StaleRecord('record is not retained by this hold')
        with closing(self.connect()) as conn, conn:
            conn.execute('BEGIN')
            bit_row = None
            if conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='hold_name'").fetchone() is not None:
                bit_row = conn.execute('SELECT bit FROM hold_name WHERE name=?', (name,)).fetchone()
            if bit_row is None:
                raise StaleRecord('hold name does not exist')
            bit = bit_row[0]
            row = conn.execute(
                'SELECT data FROM hold_slot WHERE page=? AND slot=? AND generation=? AND mask & ? != 0',
                (record.page, record.slot, record.generation, bit)).fetchone()
            if row is None:
                raise StaleRecord('record is not retained by this hold')
            stored = row[0]
            if stored is not None:
                return bytes(stored)
            # NULL bytes mean the frozen incarnation is still live: resolve the
            # original bytes through the ordinary generation-checked read path.
            return View(conn).get(record)

    def release_hold(self, name):
        self._validate_hold_name(name)
        with closing(self.connect()) as conn, conn:
            conn.execute('BEGIN IMMEDIATE')
            if conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='hold_name'").fetchone() is None:
                return False
            row = conn.execute('SELECT bit FROM hold_name WHERE name=?', (name,)).fetchone()
            if row is None:
                return False
            bit = row[0]
            conn.execute('DELETE FROM hold_name WHERE name=?', (name,))
            # Bytes shared with another remaining name (the same handle
            # incarnation) keep their mask and quota share.  Name bits live in
            # the low eight bits only, so an XOR clears just this one.
            conn.execute('UPDATE hold_slot SET mask = mask & ? WHERE mask & ? != 0',
                         (0xFF ^ bit, bit))
            # Rows no longer referenced by any name disappear entirely.
            conn.execute('DELETE FROM hold_slot WHERE mask = 0')
            return True

    # -- pair handover exchange -------------------------------------------

    @staticmethod
    def _validate_exchange_id(exchange_id):
        if type(exchange_id) is not str or not EXCHANGE_ID_RE.fullmatch(exchange_id):
            raise HeapError(
                'exchange_id must be 1-32 ASCII letters, digits, underscore or hyphen')

    def _exchange_other(self, right):
        return right if isinstance(right, Heap) else Heap(right)

    @staticmethod
    def _exchange_coords(conn, pair_key, exchange_id, side):
        rows = conn.execute(
            '''SELECT page, slot, generation FROM exchange_item
               WHERE pair_key=? AND exchange_id=? AND side=? ORDER BY ord''',
            (pair_key, exchange_id, side)).fetchall()
        return [tuple(row) for row in rows]

    @staticmethod
    def _require_live_exchange_record(model, record):
        data = Batch._live_value(model, record)
        if data is None:
            raise StaleRecord('exchange handle is stale or no longer live')
        return data

    def _write_exchange_registration(self, conn, other, pair_key, exchange_id,
                                     send_ids, receive_ids, revive):
        """Snapshot the listed incarnations and persist the registration rows.

        Runs inside the caller's open write transaction on ``self`` (left).
        Liveness is checked against the current committed state of each home
        heap; confirmation re-checks the same snapshots before moving bytes.
        """
        left_model = Batch(conn)._load_model()
        send_data = [self._require_live_exchange_record(left_model, record)
                     for record in send_ids]
        right_conn = other.connect()
        try:
            right_conn.execute('BEGIN')
            right_model = Batch(right_conn)._load_model()
        finally:
            right_conn.close()
        receive_data = [self._require_live_exchange_record(right_model, record)
                         for record in receive_ids]
        if revive:
            conn.execute(
                'DELETE FROM exchange_item WHERE pair_key=? AND exchange_id=?',
                (pair_key, exchange_id))
            conn.execute(
                '''UPDATE exchange_reg
                   SET left_path=?, right_path=?, status=?, sent_result=NULL,
                       recv_result=NULL
                   WHERE pair_key=? AND exchange_id=?''',
                (str(self.path), str(other.path), EXCHANGE_PENDING,
                 pair_key, exchange_id))
        else:
            conn.execute(
                '''INSERT INTO exchange_reg
                   (pair_key, exchange_id, left_path, right_path, status,
                    sent_result, recv_result)
                   VALUES (?, ?, ?, ?, ?, NULL, NULL)''',
                (pair_key, exchange_id, str(self.path), str(other.path),
                 EXCHANGE_PENDING))
        for ordinal, (record, data) in enumerate(zip(send_ids, send_data)):
            conn.execute(
                '''INSERT INTO exchange_item
                   (pair_key, exchange_id, side, ord, page, slot, generation, data)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)''',
                (pair_key, exchange_id, EXCHANGE_SEND, ordinal,
                 record.page, record.slot, record.generation, data))
        for ordinal, (record, data) in enumerate(zip(receive_ids, receive_data)):
            conn.execute(
                '''INSERT INTO exchange_item
                   (pair_key, exchange_id, side, ord, page, slot, generation, data)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)''',
                (pair_key, exchange_id, EXCHANGE_RECEIVE, ordinal,
                 record.page, record.slot, record.generation, data))

    def prepare_exchange(self, right, exchange_id, send, receive):
        """Register one ordered two-list handover between this heap and ``right``.

        Returns ``None``.  Identical resubmission of an existing id with the
        same ordered lists is an idempotent no-op (also after completion); a
        cancelled id with the same lists is registered anew.  Changed lists,
        bad arguments or a second pending exchange for the pair raise
        ``HeapError``; a dead handle at first registration raises
        ``StaleRecord``.
        """
        self._validate_exchange_id(exchange_id)
        other = self._exchange_other(right)
        send_ids = parse_exchange_handles(send, 'send')
        receive_ids = parse_exchange_handles(receive, 'receive')
        pair_key = exchange_pair_key(self.path, other.path)
        wanted_send = [(record.page, record.slot, record.generation)
                       for record in send_ids]
        wanted_receive = [(record.page, record.slot, record.generation)
                          for record in receive_ids]
        conn = self.connect()
        try:
            conn.execute('BEGIN IMMEDIATE')
            ensure_exchange_tables(conn)
            reg = conn.execute(
                'SELECT status FROM exchange_reg WHERE pair_key=? AND exchange_id=?',
                (pair_key, exchange_id)).fetchone()
            if reg is not None:
                have_send = self._exchange_coords(
                    conn, pair_key, exchange_id, EXCHANGE_SEND)
                have_receive = self._exchange_coords(
                    conn, pair_key, exchange_id, EXCHANGE_RECEIVE)
                if have_send != wanted_send or have_receive != wanted_receive:
                    raise HeapError(
                        'exchange_id %r is already registered with different lists'
                        % exchange_id)
                if reg[0] == EXCHANGE_CANCELLED:
                    # An explicit cancellation frees the id: the identical
                    # lists constitute a fresh registration.
                    pending = conn.execute(
                        '''SELECT exchange_id FROM exchange_reg
                           WHERE pair_key=? AND status=? AND exchange_id<>?
                           LIMIT 1''',
                        (pair_key, EXCHANGE_PENDING, exchange_id)).fetchone()
                    if pending is not None:
                        raise HeapError(
                            'another exchange is already pending for this pair')
                    self._write_exchange_registration(
                        conn, other, pair_key, exchange_id,
                        send_ids, receive_ids, revive=True)
                # Pending or committed with identical lists: original result
                # (None) is returned on resend.
                conn.commit()
                return None
            pending = conn.execute(
                '''SELECT exchange_id FROM exchange_reg
                   WHERE pair_key=? AND status=? LIMIT 1''',
                (pair_key, EXCHANGE_PENDING)).fetchone()
            if pending is not None:
                raise HeapError('another exchange is already pending for this pair')
            self._write_exchange_registration(
                conn, other, pair_key, exchange_id,
                send_ids, receive_ids, revive=False)
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()
        return None

    def cancel_exchange(self, right, exchange_id):
        """Cancel a not-yet-confirmed exchange; report whether it was cancelled."""
        self._validate_exchange_id(exchange_id)
        other = self._exchange_other(right)
        pair_key = exchange_pair_key(self.path, other.path)
        conn = self.connect()
        try:
            conn.execute('BEGIN IMMEDIATE')
            ensure_exchange_tables(conn)
            row = conn.execute(
                'SELECT status FROM exchange_reg WHERE pair_key=? AND exchange_id=?',
                (pair_key, exchange_id)).fetchone()
            if row is None or row[0] != EXCHANGE_PENDING:
                conn.rollback()
                return False
            conn.execute(
                '''UPDATE exchange_reg SET status=?
                   WHERE pair_key=? AND exchange_id=? AND status=?''',
                (EXCHANGE_CANCELLED, pair_key, exchange_id, EXCHANGE_PENDING))
            conn.commit()
            return True
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    def commit_exchange(self, right, exchange_id, notify=None):
        """Execute a registered handover atomically across both heaps.

        Returns ``(sent, received)``: the new handles of the ``send`` receipts
        in ``right`` and of the ``receive`` receipts in ``left``, each in list
        order.  A completed exchange replays its stored handles.  ``notify``
        receives ``'ready'`` before the permission barrier and ``'committed'``
        only after both heaps and the result record are durable.
        """
        self._validate_exchange_id(exchange_id)
        other = self._exchange_other(right)
        if notify is not None and not callable(notify):
            raise HeapError('notify must be callable or None')
        pair_key = exchange_pair_key(self.path, other.path)

        # Fast path / idempotent query: a finished handover is answered from
        # the persisted result without re-running the barrier or the move.
        reader = self.connect()
        try:
            row = reader.execute(
                '''SELECT status, sent_result, recv_result FROM exchange_reg
                   WHERE pair_key=? AND exchange_id=?''',
                (pair_key, exchange_id)).fetchone()
        finally:
            reader.close()
        if row is None:
            raise HeapError('unknown exchange_id %r' % exchange_id)
        status, sent_text, received_text = row
        if status == EXCHANGE_COMMITTED:
            return self._replay_committed_exchange(
                other, pair_key, exchange_id,
                decode_result_ids(sent_text), decode_result_ids(received_text))
        if status == EXCHANGE_CANCELLED:
            raise HeapError('exchange %r has been cancelled' % exchange_id)

        # Permission barrier precedes every write of this attempt; a raising
        # callback (or a killed process here) leaves the pending registration
        # and the original receipts exactly as they were.
        if notify is not None:
            notify('ready')

        conn = self.connect()
        sent = []
        received = []
        try:
            conn.execute('ATTACH DATABASE ? AS %s' % EXCHANGE_SCHEMA,
                         (str(other.path),))
            conn.execute('BEGIN IMMEDIATE')
            row = conn.execute(
                '''SELECT status, sent_result, recv_result FROM main.exchange_reg
                   WHERE pair_key=? AND exchange_id=?''',
                (pair_key, exchange_id)).fetchone()
            if row is None:
                conn.rollback()
                raise HeapError('unknown exchange_id %r' % exchange_id)
            if row[0] == EXCHANGE_COMMITTED:
                conn.rollback()
                return decode_result_ids(row[1]), decode_result_ids(row[2])
            if row[0] == EXCHANGE_CANCELLED:
                conn.rollback()
                raise HeapError('exchange %r has been cancelled' % exchange_id)

            send_rows = conn.execute(
                '''SELECT page, slot, generation, data FROM main.exchange_item
                   WHERE pair_key=? AND exchange_id=? AND side=? ORDER BY ord''',
                (pair_key, exchange_id, EXCHANGE_SEND)).fetchall()
            receive_rows = conn.execute(
                '''SELECT page, slot, generation, data FROM main.exchange_item
                   WHERE pair_key=? AND exchange_id=? AND side=? ORDER BY ord''',
                (pair_key, exchange_id, EXCHANGE_RECEIVE)).fetchall()

            pre_left = load_model_schema(conn, 'main')
            pre_right = load_model_schema(conn, EXCHANGE_SCHEMA)

            # Generation-and-bytes verification of every registered incarnation
            # precedes all capacity decisions (StaleRecord wins over PageFull).
            send_specs = []
            for page, slot, generation, data in send_rows:
                record = RecordID(page, slot, generation)
                current = Batch._live_value(pre_left, record)
                snapshot = bytes(data)
                if current is None or current != snapshot:
                    raise StaleRecord(
                        'a send receipt changed since the exchange was registered')
                send_specs.append((record, snapshot))
            receive_specs = []
            for page, slot, generation, data in receive_rows:
                record = RecordID(page, slot, generation)
                current = Batch._live_value(pre_right, record)
                snapshot = bytes(data)
                if current is None or current != snapshot:
                    raise StaleRecord(
                        'a receive receipt changed since the exchange was registered')
                receive_specs.append((record, snapshot))

            max_left = conn.execute(
                'SELECT max_pages FROM main.geometry').fetchone()[0]
            max_right = conn.execute(
                'SELECT max_pages FROM %s.geometry' % EXCHANGE_SCHEMA).fetchone()[0]
            allocator = Batch(conn)

            # Left side: remove its outgoing send receipts first, then admit
            # the right's receive receipts by the ordinary first-fit rule.
            plan_left = {
                page: [[generation, data] for generation, data in model]
                for page, model in pre_left.items()}
            for record, _ in send_specs:
                generation = plan_left[record.page][record.slot][0]
                plan_left[record.page][record.slot] = [generation, None]
            for _, data in receive_specs:
                received.append(allocator._allocate_in_model(
                    plan_left, data, max_left))
            left_sizes = [len(data) for model in plan_left.values()
                          for _, data in model if data is not None]
            if not capacity_feasible(left_sizes, max_left):
                raise PageFull(
                    'left heap cannot admit the exchanged receipts after removing its own')

            # Right side is planned symmetrically against its post-removal state.
            plan_right = {
                page: [[generation, data] for generation, data in model]
                for page, model in pre_right.items()}
            for record, _ in receive_specs:
                generation = plan_right[record.page][record.slot][0]
                plan_right[record.page][record.slot] = [generation, None]
            for _, data in send_specs:
                sent.append(allocator._allocate_in_model(
                    plan_right, data, max_right))
            right_sizes = [len(data) for model in plan_right.values()
                           for _, data in model if data is not None]
            if not capacity_feasible(right_sizes, max_right):
                raise PageFull(
                    'right heap cannot admit the exchanged receipts after removing its own')

            # Plans are valid on both sides: rewrite both heaps and enforce
            # retention quotas inside the same transaction.
            commit_model_schema(conn, 'main', plan_left)
            commit_model_schema(conn, EXCHANGE_SCHEMA, plan_right)
            exchange_hold_check(conn, 'main', pre_left)
            exchange_hold_check(conn, EXCHANGE_SCHEMA, pre_right)
            # Keep epoch-pinned views coherent with the exchange's page moves.
            record_model_versions(conn, 'main', plan_left)
            record_model_versions(conn, EXCHANGE_SCHEMA, plan_right)

            conn.execute(
                '''UPDATE main.exchange_reg
                   SET status=?, sent_result=?, recv_result=?
                   WHERE pair_key=? AND exchange_id=? AND status=?''',
                (EXCHANGE_COMMITTED,
                 json.dumps([[record.page, record.slot, record.generation]
                             for record in sent]),
                 json.dumps([[record.page, record.slot, record.generation]
                             for record in received]),
                 pair_key, exchange_id, EXCHANGE_PENDING))
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

        # Both heaps and the result mapping are durable before this signal.
        if notify is not None:
            notify('committed')
        return list(sent), list(received)

    def _replay_committed_exchange(self, other, pair_key, exchange_id,
                                    sent_ids, received_ids):
        """Idempotent answer for a committed exchange.

        When every persisted result handle is still a live incarnation in its
        home heap this is a pure query returning the stored group (later
        replacements keep the generation, so ordinary post-exchange writes do
        not divert the replay).  If a process died inside the cross-database
        commit one side may be unapplied while the registry already records
        the decision; ``_recover_committed_exchange`` converges that side.
        """
        left_conn = self.connect()
        try:
            left_model = Batch(left_conn)._load_model()
        finally:
            left_conn.close()
        right_conn = other.connect()
        try:
            right_model = Batch(right_conn)._load_model()
        finally:
            right_conn.close()
        left_live = all(Batch._live_value(left_model, record) is not None
                        for record in received_ids)
        right_live = all(Batch._live_value(right_model, record) is not None
                         for record in sent_ids)
        if left_live and right_live:
            return list(sent_ids), list(received_ids)
        return self._recover_committed_exchange(
            other, pair_key, exchange_id, sent_ids, received_ids,
            left_live, right_live)

    def _recover_committed_exchange(self, other, pair_key, exchange_id,
                                    sent_ids, received_ids,
                                    left_live, right_live):
        """Finish a committed exchange whose two heap commits did not both land.

        Each schema is committed independently by SQLite in WAL mode, so a
        SIGKILL inside the multi-database commit can leave one side applied
        (together with the registry transition in ``main``) and the other at
        its pre-exchange state.  The registered snapshots and the persisted
        result coordinates make the missing side's application deterministic,
        so recovery reproduces exactly the stored handles.
        """
        conn = self.connect()
        try:
            conn.execute('ATTACH DATABASE ? AS %s' % EXCHANGE_SCHEMA,
                         (str(other.path),))
            conn.execute('BEGIN IMMEDIATE')
            reg = conn.execute(
                '''SELECT status, sent_result, recv_result FROM main.exchange_reg
                   WHERE pair_key=? AND exchange_id=?''',
                (pair_key, exchange_id)).fetchone()
            if reg is None or reg[0] != EXCHANGE_COMMITTED:
                conn.rollback()
                raise HeapError('exchange %r is not committed' % exchange_id)
            sent_ids = decode_result_ids(reg[1]) or list(sent_ids)
            received_ids = decode_result_ids(reg[2]) or list(received_ids)
            send_rows = conn.execute(
                '''SELECT page, slot, generation, data FROM main.exchange_item
                   WHERE pair_key=? AND exchange_id=? AND side=? ORDER BY ord''',
                (pair_key, exchange_id, EXCHANGE_SEND)).fetchall()
            receive_rows = conn.execute(
                '''SELECT page, slot, generation, data FROM main.exchange_item
                   WHERE pair_key=? AND exchange_id=? AND side=? ORDER BY ord''',
                (pair_key, exchange_id, EXCHANGE_RECEIVE)).fetchall()
            allocator = Batch(conn)

            if not right_live:
                # Right must still hold its receive-side sources (the records
                # listed as ``receive``) at their registered incarnations.
                pre_right = load_model_schema(conn, EXCHANGE_SCHEMA)
                plan_right = {
                    page: [[generation, data] for generation, data in model]
                    for page, model in pre_right.items()}
                for page, slot, generation, data in receive_rows:
                    source = RecordID(page, slot, generation)
                    current = Batch._live_value(pre_right, source)
                    if current is None or current != bytes(data):
                        raise StaleRecord(
                            'cannot recover the right side of exchange %r'
                            % exchange_id)
                    plan_right[page][slot] = [
                        plan_right[page][slot][0], None]
                recovered_sent = []
                max_right = conn.execute(
                    'SELECT max_pages FROM %s.geometry' % EXCHANGE_SCHEMA
                ).fetchone()[0]
                for _, _, _, data in send_rows:
                    recovered_sent.append(allocator._allocate_in_model(
                        plan_right, bytes(data), max_right))
                if recovered_sent != sent_ids:
                    raise HeapError(
                        'exchange recovery reproduced different right handles')
                sizes = [len(data) for model in plan_right.values()
                         for _, data in model if data is not None]
                if not capacity_feasible(sizes, max_right):
                    raise PageFull('exchange recovery exceeds the right capacity')
                commit_model_schema(conn, EXCHANGE_SCHEMA, plan_right)
                exchange_hold_check(conn, EXCHANGE_SCHEMA, pre_right)
                record_model_versions(conn, EXCHANGE_SCHEMA, plan_right)

            if not left_live:
                # Left's missing side symmetrically purges the send sources
                # and admits the receive-side bytes.
                pre_left = load_model_schema(conn, 'main')
                plan_left = {
                    page: [[generation, data] for generation, data in model]
                    for page, model in pre_left.items()}
                for page, slot, generation, data in send_rows:
                    source = RecordID(page, slot, generation)
                    current = Batch._live_value(pre_left, source)
                    if current is None or current != bytes(data):
                        raise StaleRecord(
                            'cannot recover the left side of exchange %r'
                            % exchange_id)
                    plan_left[page][slot] = [
                        plan_left[page][slot][0], None]
                recovered_received = []
                max_left = conn.execute(
                    'SELECT max_pages FROM main.geometry').fetchone()[0]
                for _, _, _, data in receive_rows:
                    recovered_received.append(allocator._allocate_in_model(
                        plan_left, bytes(data), max_left))
                if recovered_received != received_ids:
                    raise HeapError(
                        'exchange recovery reproduced different left handles')
                sizes = [len(data) for model in plan_left.values()
                         for _, data in model if data is not None]
                if not capacity_feasible(sizes, max_left):
                    raise PageFull('exchange recovery exceeds the left capacity')
                commit_model_schema(conn, 'main', plan_left)
                exchange_hold_check(conn, 'main', pre_left)
                record_model_versions(conn, 'main', plan_left)

            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()
        return list(sent_ids), list(received_ids)
