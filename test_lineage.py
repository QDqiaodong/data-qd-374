from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from lineage import Lineage, LineageError
from scenario import seed, staged


class LineageTests(unittest.TestCase):
    def setUp(self):
        self.file = Path(self.enterContext(TemporaryDirectory())) / 'build.sqlite'
        self.graph = seed(self.file)

    def test_transitive_closure_and_duplicate(self):
        self.assertEqual(self.graph.ancestors('bundle'), ('objects', 'source'))
        self.assertEqual(self.graph.add([('bundle', 'objects')]), 0)
        self.assertEqual(self.graph.ancestors('unknown'), ())

    def test_cycle_rejects_whole_edit(self):
        with self.assertRaisesRegex(LineageError, 'create a cycle'):
            self.graph.add([('objects', 'flags'), ('source', 'bundle')])
        self.assertEqual(self.graph.ancestors('bundle'), ('objects', 'source'))

    def test_competing_writes_recheck_reachability_after_commit(self):
        with staged(self.file) as child, ThreadPoolExecutor(1) as pool:
            begun = Event()

            def competitor():
                begun.set()
                return self.graph.add([('headers', 'bundle')])

            try:
                future = pool.submit(competitor)
                self.assertTrue(begun.wait(2))
                self.assertEqual(self.graph.ancestors('bundle'), ('objects', 'source'))
            finally:
                child.stdin.write(b'y')
                child.stdin.flush()
            self.assertEqual(child.wait(timeout=4), 0)
            with self.assertRaisesRegex(LineageError, 'create a cycle'):
                future.result(timeout=4)
        self.assertEqual(self.graph.ancestors('bundle'), ('headers', 'objects', 'source'))

    def test_reopen_after_killed_writer(self):
        with staged(self.file) as child:
            child.kill()
            self.assertEqual(child.wait(timeout=4), -9)
        reopened = Lineage(self.file)
        self.assertEqual(reopened.ancestors('bundle'), ('objects', 'source'))
        self.assertEqual(reopened.add([('headers', 'bundle')]), 1)
        self.assertEqual(reopened.ancestors('headers'), ('bundle', 'objects', 'source'))
