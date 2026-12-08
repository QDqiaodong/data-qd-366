"""Transactional variable-size records with generation-checked page slots."""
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
        elif size and offset == cursor and cursor + size <= PAGE_SIZE:
            slots.append((generation, raw[cursor:cursor + size]))
            cursor += size
        else:
            raise HeapError('invalid slot extent')
    return slots


def encode_page(slots):
    start = HEADER.size + len(slots) * ENTRY.size
    if start + sum(len(value) for _, value in slots if value is not None) > PAGE_SIZE:
        raise PageFull('records do not fit on their page')
    raw = bytearray(PAGE_SIZE)
    HEADER.pack_into(raw, 0, MAGIC, len(slots))
    offset = start
    for index, (generation, value) in enumerate(slots):
        entry = HEADER.size + index * ENTRY.size
        if value is None:
            ENTRY.pack_into(raw, entry, generation, 0, 0)
        else:
            ENTRY.pack_into(raw, entry, generation, offset, len(value))
            raw[offset:offset + len(value)] = value
            offset += len(value)
    return raw


def record_data(data):
    if type(data) is not bytes or not data:
        raise HeapError('records must contain nonempty bytes')
    if len(data) > PAGE_SIZE - HEADER.size - ENTRY.size:
        raise PageFull('record exceeds maximum page payload')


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
        return slots, value

    def get(self, record):
        return self.locate(record)[1]


class Batch(View):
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
