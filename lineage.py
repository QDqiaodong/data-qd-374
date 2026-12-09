"""Durable build-artifact lineage with serializable cycle admission."""
from contextlib import closing, contextmanager
from pathlib import Path
import re
import sqlite3

NAME = re.compile(r'[A-Za-z0-9_.-]{1,64}')
MAX_EDGES = 8192
ANCESTORS = '''WITH RECURSIVE chain(name) AS (
    SELECT input FROM edge WHERE output=?
    UNION SELECT edge.input FROM edge JOIN chain ON edge.output=chain.name
)'''


class LineageError(ValueError):
    pass


def valid(name):
    if type(name) is not str or not NAME.fullmatch(name):
        raise LineageError('invalid artifact name')


class Transaction:
    def __init__(self, conn):
        self.conn = conn

    def ancestors(self, output):
        valid(output)
        return tuple(row[0] for row in self.conn.execute(ANCESTORS + ' SELECT name FROM chain ORDER BY name', (output,)))

    def add(self, output, source):
        valid(output)
        valid(source)
        exists = self.conn.execute('SELECT 1 FROM edge WHERE output=? AND input=?', (output, source)).fetchone()
        if exists:
            return False
        reaches = self.conn.execute(ANCESTORS + ' SELECT 1 FROM chain WHERE name=?', (source, output)).fetchone()
        if source == output or reaches:
            raise LineageError(f'dependency {output} -> {source} would create a cycle')
        if self.conn.execute('SELECT count(*) FROM edge').fetchone()[0] >= MAX_EDGES:
            raise LineageError('edge budget exhausted')
        self.conn.execute('INSERT INTO edge VALUES (?,?)', (output, source))
        return True


class Lineage:
    def __init__(self, path):
        self.path = Path(path).absolute()

    def connect(self, *, create=False):
        mode = 'rwc' if create else 'rw'
        return sqlite3.connect(self.path.as_uri() + '?mode=' + mode, uri=True, timeout=5, isolation_level=None)

    @classmethod
    def initialize(cls, path):
        graph = cls(path)
        with closing(graph.connect(create=True)) as conn:
            if conn.execute('PRAGMA journal_mode=WAL').fetchone() != ('wal',):
                raise LineageError('SQLite WAL unavailable')
            conn.execute('CREATE TABLE IF NOT EXISTS edge (output TEXT, input TEXT, PRIMARY KEY(output,input)) WITHOUT ROWID')
        return graph

    @contextmanager
    def _edit(self):
        with closing(self.connect()) as conn, conn:
            conn.execute('PRAGMA synchronous=FULL')
            conn.execute('BEGIN IMMEDIATE')
            yield Transaction(conn)

    def add(self, edges):
        with self._edit() as tx:
            return sum(tx.add(output, dependency) for output, dependency in edges)

    def ancestors(self, output):
        with closing(self.connect()) as conn:
            return Transaction(conn).ancestors(output)
