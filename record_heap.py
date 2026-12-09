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
"""
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
import re
import sqlite3
import struct

PAGE_SIZE = 1024
MAGIC = b'HP01'
HEADER = struct.Struct('>4sH')
ENTRY = struct.Struct('>IHH')
MAX_GENERATION = (1 << 32) - 1
MAX_RECORD_PAYLOAD = PAGE_SIZE - HEADER.size - ENTRY.size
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


class HeapError(ValueError):
    pass


class StaleRecord(HeapError):
    pass


class PageFull(HeapError):
    pass


class HoldFull(HeapError):
    """Raised at batch exit when its final state would exceed the hold quota."""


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


class View:
    def __init__(self, conn):
        self.conn = conn

    def locate(self, record):
        if (not isinstance(record, RecordID) or type(record.page) is not int or type(record.slot) is not int
                or type(record.generation) is not int or not 1 <= record.page <= 65536 or record.slot < 0):
            raise StaleRecord('invalid record identity')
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

    def get(self, record):
        return self.locate(record)[1]


class Batch(View):
    def __init__(self, conn):
        super().__init__(conn)
        # Pre-mutation models of pages touched inside this batch, used at commit
        # to harvest superseded bytes referenced by persistent handover holds.
        self._page_snapshots = {}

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
            self._reconcile_blobs(page, slots)
            return RecordID(page, index, generation)
        count, high = self.conn.execute('SELECT count(*), coalesce(max(id),0) FROM page').fetchone()
        limit, = self.conn.execute('SELECT max_pages FROM geometry').fetchone()
        if count >= limit:
            raise PageFull('heap page limit reached')
        page = high + 1
        self.conn.execute('INSERT INTO page VALUES (?,?)', (page, encode_page([(1, data)])))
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


class Heap:
    def __init__(self, path):
        self.path = Path(path).absolute()

    def connect(self, create=False):
        mode = 'rwc' if create else 'rw'
        conn = sqlite3.connect(self.path.as_uri() + '?mode=' + mode, uri=True, isolation_level=None, timeout=4)
        try:
            conn.execute('PRAGMA synchronous=FULL')
        except sqlite3.Error:
            conn.close()
            raise
        return conn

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
            conn.execute('INSERT OR IGNORE INTO geometry VALUES (1,?)', (max_pages,))
            if conn.execute('SELECT max_pages FROM geometry').fetchone() != (max_pages,):
                raise HeapError('existing heap has a different page capacity')
        return heap

    @contextmanager
    def view(self):
        with closing(self.connect()) as conn, conn:
            conn.execute('BEGIN')
            conn.execute('SELECT id FROM geometry').fetchone()
            yield View(conn)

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
            # Hold harvesting and the quota check share the batch transaction,
            # so a rejected commit leaves both the records and the holds intact.
            try:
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
