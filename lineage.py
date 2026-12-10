"""Durable build-artifact lineage with publish, reclaim, audit snapshots and
bounded primary/replica synchronization.

The public API from the original append-only store is preserved:

* ``Lineage.initialize(path)`` / ``Lineage(path)``
* ``add(edges)`` with duplicate idempotency and whole-batch cycle rejection
* ``ancestors(output)``
* ``LineageError``

The edge table has immutable generations.  A live ``edge_record`` is one quota
slot; a generation moved out of the real-time graph for an open audit view
remains another quota slot until the last view referencing it is closed and
``reclaim()`` runs again.

A primary records one delta per effective commit.  Deltas and baselines are
exported as a self-checking byte stream and replayed onto a read-only replica,
which keeps its own audit views and adjudicates ``MAX_EDGES`` against its own
net terminal state.
"""

from contextlib import closing, contextmanager
from pathlib import Path
import json
import re
import sqlite3
import struct
import threading
import zlib

NAME = re.compile(r'[A-Za-z0-9_.-]{1,64}')
MAX_EDGES = 8192
MAX_AUDIT_ROOTS = 8
MAX_AUDIT_VIEWS = 4
DEFAULT_RETAIN_COMMITS = 256
BUNDLE_MAGIC = b'LNGSYNC1'

# The real-time graph contains only records in the ``live`` state.  The CTE
# starts from an output and follows output -> dependency edges.
LIVE_ANCESTORS = '''
WITH RECURSIVE chain(name) AS (
    SELECT e.input
    FROM edge_record e
    WHERE e.state = 'live' AND e.output = ?
    UNION
    SELECT e.input
    FROM edge_record e
    JOIN chain c ON e.output = c.name
    WHERE e.state = 'live'
)
'''

SCHEMA = '''
CREATE TABLE IF NOT EXISTS edge_record (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    output TEXT NOT NULL,
    input TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'live'
        CHECK (state IN ('live', 'archived')),
    token INTEGER,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    archived_at TEXT
);

-- At most one live generation for a particular logical edge.  Re-adding the
-- same pair after its old generation has left the live graph creates a new
-- row and therefore a new quota slot.
CREATE UNIQUE INDEX IF NOT EXISTS idx_edge_record_live_pair
    ON edge_record(output, input) WHERE state = 'live';
CREATE INDEX IF NOT EXISTS idx_edge_record_live_output
    ON edge_record(output) WHERE state = 'live';
CREATE INDEX IF NOT EXISTS idx_edge_record_live_input
    ON edge_record(input) WHERE state = 'live';
CREATE INDEX IF NOT EXISTS idx_edge_record_state
    ON edge_record(state);

CREATE TABLE IF NOT EXISTS published (
    output TEXT PRIMARY KEY
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS audit_view (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    root_json TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Materialized closure for one pinned view.  Each row references one exact
-- edge generation visible at pin time.  The rows themselves are the frozen
-- read model, so WAL truncation or later graph changes cannot drift a view.
CREATE TABLE IF NOT EXISTS audit_edge (
    view_id INTEGER NOT NULL,
    edge_id INTEGER NOT NULL,
    output TEXT NOT NULL,
    input TEXT NOT NULL,
    PRIMARY KEY (view_id, edge_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_audit_edge_view_output
    ON audit_edge(view_id, output);
CREATE INDEX IF NOT EXISTS idx_audit_edge_edge
    ON audit_edge(edge_id);

CREATE TABLE IF NOT EXISTS schema_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
) WITHOUT ROWID;

-- Bounded window of per-commit deltas.  A delta is stored only when it really
-- changed the live edge set or the published set.
CREATE TABLE IF NOT EXISTS commit_log (
    seq INTEGER PRIMARY KEY,
    payload TEXT NOT NULL
) WITHOUT ROWID;
'''


class LineageError(ValueError):
    """Raised when a lineage operation violates a name, graph or quota rule."""


def valid(name):
    if type(name) is not str or not NAME.fullmatch(name):
        raise LineageError('invalid artifact name')


def normalize_names(values, *, label, allow_empty=False, max_count=None):
    """Validate and de-duplicate an artifact name or iterable of names."""
    if isinstance(values, str):
        # A single name is a convenient scalar form of a one-element collection.
        items = [values]
    elif isinstance(values, bytes):
        raise LineageError(f'{label} must contain text artifact names')
    else:
        try:
            items = list(values)
        except TypeError as exc:
            raise LineageError(f'{label} must be an iterable of artifact names') from exc

    names = []
    seen = set()
    for item in items:
        valid(item)
        if item not in seen:
            seen.add(item)
            names.append(item)

    if not names and not allow_empty:
        raise LineageError(f'{label} must contain at least one artifact name')
    if max_count is not None and len(names) > max_count:
        raise LineageError(f'{label} may contain at most {max_count} names')
    return names


def _dump(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode('utf-8')


def _load(payload):
    if isinstance(payload, str):
        payload = payload.encode('utf-8')
    try:
        value = json.loads(payload.decode('utf-8'))
    except (ValueError, TypeError, UnicodeDecodeError) as exc:
        raise LineageError('sync bundle contains malformed JSON') from exc
    if not isinstance(value, dict):
        raise LineageError('sync bundle contains a malformed record')
    return value


def _frame(payload):
    """Length-prefixed, CRC32-terminated frame with no padding."""
    return (struct.pack('>I', len(payload)) + payload
            + struct.pack('>I', zlib.crc32(payload) & 0xffffffff))


class _Reader:
    """Incremental frame reader so earlier units commit before later ones fail."""

    def __init__(self, data):
        self.data = data
        self.pos = 0

    def take(self, count):
        end = self.pos + count
        if count < 0 or end > len(self.data):
            raise LineageError('sync bundle is truncated')
        chunk = self.data[self.pos:end]
        self.pos = end
        return chunk

    def frame(self):
        length = struct.unpack('>I', self.take(4))[0]
        if length > len(self.data) - self.pos:
            raise LineageError('sync bundle is truncated')
        payload = self.take(length)
        checksum = struct.unpack('>I', self.take(4))[0]
        if (zlib.crc32(payload) & 0xffffffff) != checksum:
            raise LineageError('sync bundle checksum mismatch')
        return payload

    def at_end(self):
        return self.pos == len(self.data)


def _get_meta(conn, key, default=None):
    row = conn.execute('SELECT value FROM schema_meta WHERE key = ?', (key,)).fetchone()
    return row[0] if row is not None else default


def _set_meta(conn, key, value):
    conn.execute(
        '''
        INSERT INTO schema_meta(key, value) VALUES (?, ?)
        ON CONFLICT(key) DO UPDATE SET value = excluded.value
        ''',
        (key, str(value)),
    )


def _init_meta(conn, key, value):
    conn.execute(
        'INSERT OR IGNORE INTO schema_meta(key, value) VALUES (?, ?)',
        (key, str(value)),
    )


def _live_map(conn):
    """Map ``(output, input) -> (row_id, generation_token)`` for live edges."""
    return {
        (output, source): (row_id, token)
        for row_id, output, source, token in conn.execute(
            '''
            SELECT id, output, input, COALESCE(token, id)
            FROM edge_record
            WHERE state = 'live'
            '''
        )
    }


def _edge_count(conn):
    return conn.execute('SELECT COUNT(*) FROM edge_record').fetchone()[0]


class Transaction:
    def __init__(self, conn):
        self.conn = conn

    def ancestors(self, output):
        valid(output)
        return tuple(
            row[0]
            for row in self.conn.execute(
                LIVE_ANCESTORS + ' SELECT name FROM chain ORDER BY name',
                (output,),
            )
        )

    def add(self, output, source):
        valid(output)
        valid(source)

        # Exact duplicate of a currently live logical edge is idempotent and
        # consumes no additional quota.  An archived generation with the same
        # pair is deliberately a different generation.
        exists = self.conn.execute(
            """
            SELECT 1 FROM edge_record
            WHERE state = 'live' AND output = ? AND input = ?
            """,
            (output, source),
        ).fetchone()
        if exists:
            return False

        # Check the candidate against the graph already visible in this write
        # transaction.  The immediate write lock was acquired before the batch
        # started, so a competing committed writer is included here.
        reaches = self.conn.execute(
            LIVE_ANCESTORS + ' SELECT 1 FROM chain WHERE name = ?',
            (source, output),
        ).fetchone()
        if source == output or reaches:
            raise LineageError(
                f'dependency {output} -> {source} would create a cycle'
            )

        # Every live record and every retained historical audit generation is
        # one of the MAX_EDGES quota slots.
        used = _edge_count(self.conn)
        if used >= MAX_EDGES:
            raise LineageError(
                f'edge budget exhausted (MAX_EDGES={MAX_EDGES})'
            )

        self.conn.execute(
            "INSERT INTO edge_record(output, input, state) VALUES (?, ?, 'live')",
            (output, source),
        )
        return True


class AuditView:
    """A fixed transitive-closure view returned by :meth:`Lineage.pin_view`."""

    def __init__(self, lineage, view_id, roots):
        self._lineage = lineage
        self.id = view_id
        self.roots = tuple(roots)
        self._closed = False

    def ancestors(self, output):
        valid(output)
        if self._closed:
            raise LineageError('audit view has already been closed')

        sql = '''
            WITH RECURSIVE chain(name) AS (
                SELECT a.input
                FROM audit_edge a
                WHERE a.view_id = ? AND a.output = ?
                UNION
                SELECT a.input
                FROM audit_edge a
                JOIN chain c ON a.output = c.name
                WHERE a.view_id = ?
            )
            SELECT name FROM chain ORDER BY name
        '''
        with closing(self._lineage.connect()) as conn:
            return tuple(row[0] for row in conn.execute(sql, (self.id, output, self.id)))

    def close(self):
        """Release this view's references to pinned edge generations."""
        if self._closed:
            return
        self._lineage._close_audit_view(self.id)
        self._closed = True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def __repr__(self):
        state = 'closed' if self._closed else 'open'
        return f'<AuditView id={self.id} roots={self.roots!r} {state}>'


class Lineage:
    def __init__(self, path):
        self.path = Path(path).absolute()
        # An idle database participant keeps a committed WAL visible after the
        # short-lived write connection closes.  It never holds a read snapshot
        # or a write transaction, so it does not block checkpoint TRUNCATE.
        self._wal_anchor = None
        self._anchor_lock = threading.Lock()
        self._role = self._read_role()

    def _read_role(self):
        try:
            with closing(self.connect()) as conn:
                if _get_meta(conn, 'role') is None:
                    return None
                return _get_meta(conn, 'role')
        except sqlite3.Error:
            return None

    @property
    def is_replica(self):
        return self._role == 'replica'

    def _require_primary(self, operation):
        if self.is_replica:
            raise LineageError(
                f'{operation} is not available on a read-only replica'
            )

    def _require_replica(self, operation):
        if not self.is_replica:
            raise LineageError(
                f'{operation} is only available on a replica'
            )

    def _ensure_wal_anchor(self):
        if self._wal_anchor is not None:
            return self._wal_anchor
        with self._anchor_lock:
            if self._wal_anchor is None:
                anchor = self.connect()
                # Touch a database object/pragma so SQLite treats this as an
                # open WAL participant rather than a lazily unused handle.
                anchor.execute('PRAGMA journal_mode').fetchone()
                self._wal_anchor = anchor
        return self._wal_anchor

    def close(self):
        """Close the optional idle WAL anchor (ordinary operations need not call)."""
        with self._anchor_lock:
            if self._wal_anchor is not None:
                self._wal_anchor.close()
                self._wal_anchor = None

    def connect(self, *, create=False):
        mode = 'rwc' if create else 'rw'
        conn = sqlite3.connect(
            self.path.as_uri() + '?mode=' + mode,
            uri=True,
            timeout=5,
            isolation_level=None,
        )
        conn.execute('PRAGMA foreign_keys=ON')
        return conn

    @staticmethod
    def _prepare(conn):
        journal_mode = conn.execute('PRAGMA journal_mode=WAL').fetchone()[0]
        if journal_mode != 'wal':
            raise LineageError('SQLite WAL unavailable')
        conn.executescript(SCHEMA)
        _init_meta(conn, 'commit_seq', 0)

    @classmethod
    def initialize(cls, path, *, retain_commits=DEFAULT_RETAIN_COMMITS):
        if type(retain_commits) is not int or retain_commits < 0:
            raise LineageError('retain_commits must be a non-negative integer')
        graph = cls(path)
        with closing(graph.connect(create=True)) as conn:
            cls._prepare(conn)
            _init_meta(conn, 'role', 'primary')
            _init_meta(conn, 'retain_commits', retain_commits)

            # Upgrade a database created by the original append-only version.
            legacy_edge = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'edge'"
            ).fetchone()
            if legacy_edge is not None and conn.execute(
                'SELECT COUNT(*) FROM edge_record'
            ).fetchone()[0] == 0:
                conn.execute(
                    """
                    INSERT INTO edge_record(output, input, state)
                    SELECT output, input, 'live' FROM edge
                    """
                )
        graph._role = 'primary'
        return graph

    @classmethod
    def initialize_replica(cls, path):
        graph = cls(path)
        with closing(graph.connect(create=True)) as conn:
            cls._prepare(conn)
            _init_meta(conn, 'role', 'replica')
            _init_meta(conn, 'applied_seq', 0)
        graph._role = 'replica'
        return graph

    @contextmanager
    def _edit(self):
        conn = self.connect()
        try:
            conn.execute('PRAGMA synchronous=FULL')
            conn.execute('BEGIN IMMEDIATE')
            yield Transaction(conn)
            conn.execute('COMMIT')
        except BaseException:
            try:
                conn.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    @contextmanager
    def _replica_edit(self):
        if not self.is_replica:
            raise LineageError('this operation is only available on a replica')
        conn = self.connect()
        try:
            conn.execute('PRAGMA synchronous=FULL')
            conn.execute('BEGIN IMMEDIATE')
            yield conn
            conn.execute('COMMIT')
        except BaseException:
            try:
                conn.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def _record_delta(self, conn, before, after, publish_before, publish_after):
        """Append one commit unit when the live edge/publish set changed.

        ``before``/``after`` map pairs to tokens, so a remove+add of the same
        pair in one unit is not a change.  Must run inside the writer's
        transaction so sequence assignment and effects commit together.
        """
        removed = sorted(
            [pair + (gen,) for pair, (_row, gen) in before.items() if pair not in after]
        )
        added = sorted(
            [pair + (gen,) for pair, (_row, gen) in after.items() if pair not in before]
        )
        pub = sorted(publish_after - publish_before)
        unpub = sorted(publish_before - publish_after)
        if not (removed or added or pub or unpub):
            return None
        seq = int(_get_meta(conn, 'commit_seq', 0)) + 1
        unit = {
            'seq': seq,
            'removed': removed,
            'added': added,
            'publish': pub,
            'unpublish': unpub,
            'baseline': False,
        }
        conn.execute(
            'INSERT INTO commit_log(seq, payload) VALUES (?, ?)',
            (seq, _dump(unit).decode('utf-8')),
        )
        _set_meta(conn, 'commit_seq', seq)
        self._prune_locked(conn, int(_get_meta(conn, 'retain_commits', DEFAULT_RETAIN_COMMITS)))
        return seq

    @staticmethod
    def _prune_locked(conn, keep):
        cutoff = conn.execute('SELECT MAX(seq) FROM commit_log').fetchone()[0]
        if cutoff is None:
            return
        conn.execute(
            'DELETE FROM commit_log WHERE seq <= ?', (cutoff - keep,)
        )

    def _mutate(self, operation):
        """Run ``operation(conn)`` and record a commit unit around it."""
        self._ensure_wal_anchor()
        conn = self.connect()
        try:
            conn.execute('PRAGMA synchronous=FULL')
            conn.execute('BEGIN IMMEDIATE')
            before = _live_map(conn)
            published_before = {row[0] for row in conn.execute('SELECT output FROM published')}
            result = operation(conn)
            after = _live_map(conn)
            published_after = {row[0] for row in conn.execute('SELECT output FROM published')}
            self._record_delta(conn, before, after, published_before, published_after)
            conn.execute('COMMIT')
            return result
        except BaseException:
            try:
                conn.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    # -- public graph API ---------------------------------------------------

    def add(self, edges):
        self._require_primary('add')
        pairs = list(edges)

        def operation(conn):
            tx = Transaction(conn)
            return sum(tx.add(output, dependency) for output, dependency in pairs)

        return self._mutate(operation)

    def ancestors(self, output):
        self._ensure_wal_anchor()
        with closing(self.connect()) as conn:
            return Transaction(conn).ancestors(output)

    def publish(self, outputs):
        """Mark outputs as released.

        A published output must already have at least one live outgoing edge.
        The operation is atomic and idempotent.  Returns the number of outputs
        newly marked as published.
        """
        self._require_primary('publish')
        names = normalize_names(outputs, label='publish outputs', allow_empty=True)
        if not names:
            return 0

        def operation(conn):
            for name in names:
                has_edge = conn.execute(
                    """
                    SELECT 1 FROM edge_record
                    WHERE state = 'live' AND output = ?
                    LIMIT 1
                    """,
                    (name,),
                ).fetchone()
                if has_edge is None:
                    raise LineageError(
                        f'cannot publish {name!r}: it has no live dependency edge'
                    )

            already = {
                row[0]
                for row in conn.execute('SELECT output FROM published')
            }
            for name in names:
                conn.execute(
                    'INSERT OR IGNORE INTO published(output) VALUES (?)',
                    (name,),
                )
            return sum(1 for name in names if name not in already)

        return self._mutate(operation)

    def unpublish(self, outputs):
        """Remove released marks.  Edge generations are reclaimed later."""
        self._require_primary('unpublish')
        names = normalize_names(outputs, label='unpublish outputs', allow_empty=True)
        if not names:
            return 0

        def operation(conn):
            for name in names:
                conn.execute('DELETE FROM published WHERE output = ?', (name,))
            return len(names)

        return self._mutate(operation)

    def published(self):
        """Return released artifact names in sorted order."""
        self._ensure_wal_anchor()
        with closing(self.connect()) as conn:
            return tuple(
                row[0]
                for row in conn.execute('SELECT output FROM published ORDER BY output')
            )

    def commit_seq(self):
        """Return the primary's persisted, monotonically increasing sequence."""
        self._require_primary('commit_seq')
        with closing(self.connect()) as conn:
            return int(_get_meta(conn, 'commit_seq', 0))

    def applied_seq(self):
        """Return the last commit sequence durably applied by a replica."""
        self._require_replica('applied_seq')
        with closing(self.connect()) as conn:
            return int(_get_meta(conn, 'applied_seq', 0))

    def prune_commits(self, keep_latest):
        """Retain only the most recent ``keep_latest`` commit deltas."""
        self._require_primary('prune_commits')
        if type(keep_latest) is not int or keep_latest < 0:
            raise LineageError('keep_latest must be a non-negative integer')
        with closing(self.connect()) as conn:
            conn.execute('PRAGMA synchronous=FULL')
            conn.execute('BEGIN IMMEDIATE')
            try:
                self._prune_locked(conn, keep_latest)
                conn.execute('COMMIT')
            except BaseException:
                try:
                    conn.execute('ROLLBACK')
                except sqlite3.Error:
                    pass
                raise

    def reclaim(self):
        """Reclaim unreferenced live edges and unreferenced archived generations.

        Edges still required by a published output remain live.  An unrequired
        live generation referenced by an open audit view moves to the archived
        state and continues to consume one quota slot.  Archived generations
        with no audit reference are deleted.

        Returns the number of ``MAX_EDGES`` quota slots actually freed.
        """
        if self.is_replica:
            return self._replica_reclaim()

        def operation(conn):
            return self._reclaim_live(conn)

        self._ensure_wal_anchor()
        # reclaim only removes unreferenced edges, so its delta (if any) is
        # always a pure removal.
        return self._mutate(operation)

    def _reclaim_live(self, conn):
        # Names in the backward closure of all currently published roots.
        # The recursive UNION de-duplicates shared nodes.
        conn.execute('DROP TABLE IF EXISTS temp._reclaim_required')
        conn.execute(
            'CREATE TEMP TABLE _reclaim_required(id INTEGER PRIMARY KEY) WITHOUT ROWID'
        )
        conn.execute(
            '''
            INSERT INTO _reclaim_required(id)
            WITH RECURSIVE reach(name) AS (
                SELECT output FROM published
                UNION
                SELECT e.input
                FROM edge_record e
                JOIN reach r ON e.output = r.name
                WHERE e.state = 'live'
            )
            SELECT e.id
            FROM edge_record e
            JOIN reach r ON e.output = r.name
            WHERE e.state = 'live'
            '''
        )

        # Unrequired live edges which no open view references are gone now.
        conn.execute(
            '''
            DELETE FROM edge_record
            WHERE state = 'live'
              AND id NOT IN (SELECT id FROM _reclaim_required)
              AND NOT EXISTS (
                  SELECT 1 FROM audit_edge a
                  WHERE a.edge_id = edge_record.id
              )
            '''
        )
        released = conn.execute('SELECT changes()').fetchone()[0]

        # Unrequired live edges still needed by a pinned snapshot leave the
        # real-time graph but survive as one historical quota generation.
        conn.execute(
            '''
            UPDATE edge_record
            SET state = 'archived',
                archived_at = COALESCE(archived_at, CURRENT_TIMESTAMP)
            WHERE state = 'live'
              AND id NOT IN (SELECT id FROM _reclaim_required)
              AND EXISTS (
                  SELECT 1 FROM audit_edge a
                  WHERE a.edge_id = edge_record.id
              )
            '''
        )

        # Historical generations are freed only after every view referencing
        # their exact edge id has been closed and its audit rows removed.
        conn.execute(
            '''
            DELETE FROM edge_record
            WHERE state = 'archived'
              AND NOT EXISTS (
                  SELECT 1 FROM audit_edge a
                  WHERE a.edge_id = edge_record.id
              )
            '''
        )
        released += conn.execute('SELECT changes()').fetchone()[0]
        return released

    def _replica_reclaim(self):
        """Replica reclaim drops only locally archived, unreferenced generations."""
        with self._replica_edit() as conn:
            conn.execute(
                '''
                DELETE FROM edge_record
                WHERE state = 'archived'
                  AND NOT EXISTS (
                      SELECT 1 FROM audit_edge a
                      WHERE a.edge_id = edge_record.id
                  )
                '''
            )
            return conn.execute('SELECT changes()').fetchone()[0]

    def pin_view(self, roots):
        """Pin the transitive closure of one to eight valid root artifacts."""
        root_names = normalize_names(
            roots,
            label='audit roots',
            allow_empty=False,
            max_count=MAX_AUDIT_ROOTS,
        )

        self._ensure_wal_anchor()
        with self._edit() as tx:
            conn = tx.conn
            active_views = conn.execute('SELECT COUNT(*) FROM audit_view').fetchone()[0]
            if active_views >= MAX_AUDIT_VIEWS:
                raise LineageError(
                    f'at most {MAX_AUDIT_VIEWS} open audit views are allowed per database'
                )

            conn.execute('DROP TABLE IF EXISTS temp._pin_roots')
            conn.execute(
                'CREATE TEMP TABLE _pin_roots(name TEXT PRIMARY KEY) WITHOUT ROWID'
            )
            conn.executemany(
                'INSERT INTO _pin_roots(name) VALUES (?)',
                [(name,) for name in root_names],
            )

            pinned_edges = conn.execute(
                '''
                WITH RECURSIVE reach(name) AS (
                    SELECT name FROM _pin_roots
                    UNION
                    SELECT e.input
                    FROM edge_record e
                    JOIN reach r ON e.output = r.name
                    WHERE e.state = 'live'
                )
                SELECT e.id, e.output, e.input
                FROM edge_record e
                JOIN reach r ON e.output = r.name
                WHERE e.state = 'live'
                ORDER BY e.id
                '''
            ).fetchall()

            view_cursor = conn.execute(
                'INSERT INTO audit_view(root_json) VALUES (?)',
                (json.dumps(root_names, ensure_ascii=False, separators=(',', ':')),),
            )
            view_id = view_cursor.lastrowid
            conn.executemany(
                '''
                INSERT INTO audit_edge(view_id, edge_id, output, input)
                VALUES (?, ?, ?, ?)
                ''',
                [(view_id, edge_id, output, input)
                 for edge_id, output, input in pinned_edges],
            )

        return AuditView(self, view_id, root_names)

    def _close_audit_view(self, view_id):
        with self._edit() as tx:
            conn = tx.conn
            conn.execute('DELETE FROM audit_edge WHERE view_id = ?', (view_id,))
            conn.execute('DELETE FROM audit_view WHERE id = ?', (view_id,))

    def checkpoint(self, mode='TRUNCATE'):
        """Run a SQLite WAL checkpoint and return its ``(busy, log, checked)`` row."""
        mode = str(mode).upper()
        if mode not in {'PASSIVE', 'FULL', 'RESTART', 'TRUNCATE'}:
            raise LineageError(f'invalid WAL checkpoint mode: {mode}')
        with closing(self.connect()) as conn:
            return tuple(conn.execute(f'PRAGMA wal_checkpoint({mode})').fetchone())

    # Convenience aliases for callers that name the WAL operation differently.
    wal_checkpoint = checkpoint
    checkpoint_wal = checkpoint

    def truncate_wal(self):
        return self.checkpoint('TRUNCATE')

    # -- synchronization ----------------------------------------------------

    def _window_start(self, conn):
        row = conn.execute('SELECT MIN(seq) FROM commit_log').fetchone()
        return row[0]

    def _baseline_unit(self, conn):
        return {
            'baseline': True,
            'seq': int(_get_meta(conn, 'commit_seq', 0)),
            'edges': [
                [output, source, token]
                for output, source, token in conn.execute(
                    '''
                    SELECT output, input, COALESCE(token, id)
                    FROM edge_record WHERE state = 'live'
                    ORDER BY id
                    '''
                )
            ],
            'published': [
                row[0]
                for row in conn.execute('SELECT output FROM published ORDER BY output')
            ],
        }

    def export_sync(self, bundle_path, *, since_seq=0, allow_baseline=False):
        """Export a delta window or a baseline bundle for a replica.

        Exports ``(since_seq, commit_seq()]``.  When ``since_seq`` predates the
        retained window a checksum-protected baseline is written if
        ``allow_baseline``; otherwise :class:`LineageError` is raised.
        """
        self._require_primary('export_sync')
        if type(since_seq) is not int or since_seq < 0:
            raise LineageError('since_seq must be a non-negative integer')
        with closing(self.connect()) as conn:
            current = int(_get_meta(conn, 'commit_seq', 0))
            if since_seq > current:
                raise LineageError(
                    f'since_seq {since_seq} exceeds commit_seq {current}'
                )

            if since_seq == current:
                header = {'kind': 'delta', 'since': since_seq, 'seq': current}
                self._write_bundle(bundle_path, header, [])
                return

            window_start = self._window_start(conn)
            in_window = window_start is not None and since_seq >= window_start - 1
            if not in_window:
                if not allow_baseline:
                    raise LineageError(
                        'requested delta predates the retained commit window; '
                        'a baseline is required'
                    )
                header = {'kind': 'baseline', 'since': current, 'seq': current}
                self._write_bundle(bundle_path, header, [self._baseline_unit(conn)])
                return

            units = [
                _load(payload)
                for (payload,) in conn.execute(
                    'SELECT payload FROM commit_log WHERE seq > ? ORDER BY seq',
                    (since_seq,),
                )
            ]
            header = {'kind': 'delta', 'since': since_seq, 'seq': current}
            self._write_bundle(bundle_path, header, units)

    @staticmethod
    def _write_bundle(bundle_path, header, units):
        parts = [BUNDLE_MAGIC, _frame(_dump(header))]
        for unit in units:
            parts.append(_frame(_dump(unit)))
        Path(bundle_path).write_bytes(b''.join(parts))

    def apply_sync(self, bundle_path):
        """Apply a bundle to a replica and return the new ``applied_seq()``."""
        self._require_replica('apply_sync')
        try:
            data = Path(bundle_path).read_bytes()
        except OSError as exc:
            raise LineageError(f'cannot read sync bundle: {exc}') from exc
        if not data.startswith(BUNDLE_MAGIC):
            raise LineageError('sync bundle bad magic')
        reader = _Reader(data[len(BUNDLE_MAGIC):])
        header = _load(reader.frame())
        kind = header.get('kind')
        if kind not in ('delta', 'baseline'):
            raise LineageError('sync bundle has an unknown payload kind')

        with closing(self.connect()) as conn:
            applied = int(_get_meta(conn, 'applied_seq', 0))

        if kind == 'baseline':
            seq = header.get('seq')
            if type(seq) is not int:
                raise LineageError('sync bundle has a malformed header')
            if seq < applied:
                raise LineageError(
                    f'baseline seq {seq} is older than applied seq {applied}'
                )
            if seq == applied:
                return applied
            unit = _load(reader.frame())
            if not reader.at_end():
                raise LineageError('sync bundle has trailing bytes')
            if not unit.get('baseline'):
                raise LineageError('sync bundle baseline payload is malformed')
            self._apply_baseline(unit)
            return self.applied_seq()

        if kind != 'delta':
            raise LineageError('sync bundle has an unknown payload kind')

        result = applied

        # Read and apply unit by unit.  A truncated or corrupt tail must not
        # discard the prefix: earlier units are committed before a later frame
        # is even parsed.
        saw_unit = False
        while not reader.at_end():
            saw_unit = True
            unit = _load(reader.frame())
            unit_seq = unit.get('seq')
            if type(unit_seq) is not int:
                raise LineageError('sync bundle commit unit is malformed')
            if unit_seq <= result:
                continue
            if unit_seq != result + 1:
                raise LineageError(
                    f'commit unit seq {unit_seq} leaves a gap after applied seq {result}'
                )
            self._apply_unit(unit)
            result = unit_seq

        if not saw_unit:
            seq = header.get('seq')
            if seq != applied:
                raise LineageError(
                    f'empty sync bundle seq {seq} does not match applied seq {applied}'
                )
        return result

    @staticmethod
    def _retire(conn, edge_ids):
        if not edge_ids:
            return
        conn.execute('DROP TABLE IF EXISTS temp._retire_ids')
        conn.execute('CREATE TEMP TABLE _retire_ids(id INTEGER PRIMARY KEY) WITHOUT ROWID')
        conn.executemany('INSERT INTO _retire_ids(id) VALUES (?)', [(i,) for i in edge_ids])
        conn.execute(
            '''
            UPDATE edge_record
            SET state = 'archived',
                archived_at = COALESCE(archived_at, CURRENT_TIMESTAMP)
            WHERE id IN (SELECT id FROM _retire_ids)
              AND EXISTS (SELECT 1 FROM audit_edge a WHERE a.edge_id = edge_record.id)
            '''
        )
        conn.execute(
            '''
            DELETE FROM edge_record
            WHERE id IN (SELECT id FROM _retire_ids)
              AND NOT EXISTS (SELECT 1 FROM audit_edge a WHERE a.edge_id = edge_record.id)
            '''
        )
        conn.execute('DROP TABLE temp._retire_ids')

    @staticmethod
    def _check_quota(conn):
        used = _edge_count(conn)
        if used > MAX_EDGES:
            raise LineageError(
                f'edge budget exhausted on replica (MAX_EDGES={MAX_EDGES})'
            )

    def _apply_unit(self, unit):
        """Apply one delta unit atomically (with its sequence advance)."""
        removed = unit.get('removed') or []
        added = unit.get('added') or []
        publish = unit.get('publish') or []
        unpublish = unit.get('unpublish') or []
        with self._replica_edit() as conn:
            live = _live_map(conn)
            retire_ids = []
            for output, source, token in removed:
                entry = live.get((output, source))
                if entry is not None and entry[1] == token:
                    retire_ids.append(entry[0])
                    del live[(output, source)]
            inserts = []
            for output, source, token in added:
                entry = live.get((output, source))
                if entry is not None:
                    if entry[1] == token:
                        continue
                    retire_ids.append(entry[0])
                    del live[(output, source)]
                exists_archived = conn.execute(
                    'SELECT 1 FROM edge_record WHERE state = ? AND token = ?',
                    ('archived', token),
                ).fetchone()
                if exists_archived is not None:
                    continue
                inserts.append((output, source, token))
            self._retire(conn, retire_ids)
            if inserts:
                conn.executemany(
                    "INSERT INTO edge_record(output, input, state, token) "
                    "VALUES (?, ?, 'live', ?)",
                    inserts,
                )
            for name in publish:
                conn.execute('INSERT OR IGNORE INTO published(output) VALUES (?)', (name,))
            for name in unpublish:
                conn.execute('DELETE FROM published WHERE output = ?', (name,))
            self._check_quota(conn)
            _set_meta(conn, 'applied_seq', unit['seq'])

    def _apply_baseline(self, unit):
        """Reconcile a replica's real-time state to one checksummed baseline."""
        target = {}
        for output, source, token in unit.get('edges') or []:
            target[(output, source)] = token
        published = list(unit.get('published') or [])
        with self._replica_edit() as conn:
            live = _live_map(conn)
            retire_ids = []
            inserts = []
            for pair, (row_id, token) in live.items():
                if target.get(pair) != token:
                    retire_ids.append(row_id)
            for pair, token in target.items():
                entry = live.get(pair)
                if entry is None or entry[1] != token:
                    inserts.append((pair[0], pair[1], token))
            self._retire(conn, retire_ids)
            if inserts:
                conn.executemany(
                    "INSERT INTO edge_record(output, input, state, token) "
                    "VALUES (?, ?, 'live', ?)",
                    inserts,
                )
            conn.execute('DELETE FROM published')
            conn.executemany(
                'INSERT INTO published(output) VALUES (?)',
                [(name,) for name in published],
            )
            self._check_quota(conn)
            _set_meta(conn, 'applied_seq', unit['seq'])
