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
"""
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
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


class HeapError(ValueError):
    pass


class StaleRecord(HeapError):
    pass


class PageFull(HeapError):
    pass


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
    # -- legacy operations -------------------------------------------------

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
        slots[record.slot] = (record.generation, data)
        self.write_slots(record.page, slots)

    def delete(self, record):
        slots, _ = self.locate(record)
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

    def _load_model(self):
        """Load every page as mutable ``[generation, bytes|None]`` slots."""
        pages = {}
        rows = self.conn.execute('SELECT id, body FROM page ORDER BY id').fetchall()
        for page, raw in rows:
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
            pages[page] = model
        return pages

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
        with closing(self.connect()) as conn, conn:
            conn.execute('BEGIN IMMEDIATE')
            yield Batch(conn)
