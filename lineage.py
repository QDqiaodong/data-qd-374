"""Durable build-artifact lineage with publish, reclaim and audit snapshots.

The public API from the original append-only store is preserved:

* ``Lineage.initialize(path)`` / ``Lineage(path)``
* ``add(edges)`` with duplicate idempotency and whole-batch cycle rejection
* ``ancestors(output)``
* ``LineageError``

The edge table now has immutable generations.  A live ``edge_record`` is one
quota slot; a generation moved out of the real-time graph for an open audit
view remains another quota slot until the last view referencing it is closed
and ``reclaim()`` runs again.
"""

from contextlib import closing, contextmanager
from pathlib import Path
import json
import re
import sqlite3
import threading

NAME = re.compile(r'[A-Za-z0-9_.-]{1,64}')
MAX_EDGES = 8192
MAX_AUDIT_ROOTS = 8
MAX_AUDIT_VIEWS = 4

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
        used = self.conn.execute('SELECT COUNT(*) FROM edge_record').fetchone()[0]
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

    @classmethod
    def initialize(cls, path):
        graph = cls(path)
        with closing(graph.connect(create=True)) as conn:
            journal_mode = conn.execute('PRAGMA journal_mode=WAL').fetchone()[0]
            if journal_mode != 'wal':
                raise LineageError('SQLite WAL unavailable')
            conn.executescript(SCHEMA)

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

    def add(self, edges):
        self._ensure_wal_anchor()
        with self._edit() as tx:
            return sum(tx.add(output, dependency) for output, dependency in edges)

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
        names = normalize_names(outputs, label='publish outputs', allow_empty=True)
        if not names:
            return 0

        self._ensure_wal_anchor()
        with self._edit() as tx:
            conn = tx.conn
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

    def unpublish(self, outputs):
        """Remove released marks.  Edge generations are reclaimed later."""
        names = normalize_names(outputs, label='unpublish outputs', allow_empty=True)
        if not names:
            return 0

        self._ensure_wal_anchor()
        with self._edit() as tx:
            conn = tx.conn
            for name in names:
                conn.execute('DELETE FROM published WHERE output = ?', (name,))
        return len(names)

    def reclaim(self):
        """Reclaim unreferenced live edges and unreferenced archived generations.

        Edges still required by a published output remain live.  An unrequired
        live generation referenced by an open audit view moves to the archived
        state and continues to consume one quota slot.  Archived generations
        with no audit reference are deleted.

        Returns the number of ``MAX_EDGES`` quota slots actually freed.
        """
        self._ensure_wal_anchor()
        with self._edit() as tx:
            conn = tx.conn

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
