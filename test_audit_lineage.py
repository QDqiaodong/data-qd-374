import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from lineage import Lineage, LineageError, MAX_EDGES


class AuditLineageTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db = Path(self.temp.name) / 'lineage.sqlite'
        self.graph = Lineage.initialize(self.db)

    def count_records(self):
        with self.graph.connect() as conn:
            return conn.execute('SELECT COUNT(*) FROM edge_record').fetchone()[0]

    def states(self):
        with self.graph.connect() as conn:
            return dict(
                conn.execute('SELECT state, COUNT(*) FROM edge_record GROUP BY state')
            )

    def test_publish_validation_and_idempotency(self):
        self.graph.add([('alpha', 'a0'), ('a0', 'a1')])

        with self.assertRaisesRegex(LineageError, 'invalid artifact name'):
            self.graph.publish(['bad name'])
        with self.assertRaisesRegex(LineageError, 'no live dependency edge'):
            self.graph.publish(['unknown'])
        with self.assertRaisesRegex(LineageError, 'no live dependency edge'):
            self.graph.publish(['alpha', 'unknown'])

        self.assertEqual(self.graph.publish(['alpha']), 1)
        self.assertEqual(self.graph.publish(['alpha']), 0)
        self.assertEqual(self.graph.ancestors('alpha'), ('a0', 'a1'))

        self.assertEqual(self.graph.unpublish(['alpha']), 1)
        self.assertEqual(self.graph.unpublish(['alpha']), 1)

    def test_reclaim_protects_published_closure_and_deletes_unreferenced_edges(self):
        edges = [
            ('release_a', 'core'),
            ('release_b', 'core'),
            ('core', 'upstream'),
            ('release_b', 'only_b'),
        ]
        self.assertEqual(self.graph.add(edges), 4)
        self.graph.publish(['release_a', 'release_b'])
        self.graph.unpublish(['release_b'])

        # release_a still protects release_a -> core and core -> upstream.
        # The two release_b-exclusive generations have no view references.
        self.assertEqual(self.graph.reclaim(), 2)
        self.assertEqual(self.graph.ancestors('release_a'), ('core', 'upstream'))
        self.assertEqual(self.graph.ancestors('release_b'), ())
        self.assertEqual(self.count_records(), 2)

    def test_two_views_share_one_historical_generation_quota(self):
        edges = [
            ('release_a', 'core'),
            ('release_b', 'core'),
            ('core', 'upstream'),
            ('release_b', 'only_b'),
        ]
        self.graph.add(edges)
        self.graph.publish(['release_a', 'release_b'])

        expected_b = ('core', 'only_b', 'upstream')
        v1 = self.graph.pin_view(['release_b'])
        v2 = self.graph.pin_view(['release_b'])
        self.assertEqual(v1.ancestors('release_b'), expected_b)
        self.assertEqual(v2.ancestors('release_b'), expected_b)

        self.graph.unpublish(['release_b'])

        # Moving two referenced live generations to archived state frees no
        # quota: both remain represented by one edge_record each despite the
        # two views referencing them.
        self.assertEqual(self.graph.reclaim(), 0)
        self.assertEqual(self.states(), {'live': 2, 'archived': 2})
        self.assertEqual(self.count_records(), 4)
        self.assertEqual(self.graph.ancestors('release_b'), ())
        self.assertEqual(v1.ancestors('release_b'), expected_b)
        self.assertEqual(v2.ancestors('release_b'), expected_b)

        v1.close()
        self.assertEqual(self.graph.reclaim(), 0)
        self.assertEqual(self.count_records(), 4)

        v2.close()
        self.assertEqual(self.graph.reclaim(), 2)
        self.assertEqual(self.states(), {'live': 2})
        self.assertEqual(self.count_records(), 2)

    def test_reread_same_pair_is_new_generation_and_view_stays_frozen(self):
        self.graph.add([('release_b', 'only_b')])
        self.graph.publish(['release_b'])
        view = self.graph.pin_view(['release_b'])

        self.graph.unpublish(['release_b'])
        self.assertEqual(self.graph.reclaim(), 0)
        self.assertEqual(self.states(), {'archived': 1})

        # The archived pair is still quoted, but re-adding creates a new live
        # row and consumes another quota slot.
        self.assertEqual(self.graph.add([('release_b', 'only_b')]), 1)
        self.assertEqual(self.count_records(), 2)
        self.assertEqual(self.states(), {'live': 1, 'archived': 1})

        self.graph.add([('release_b', 'later_dep')])
        self.assertEqual(self.graph.ancestors('release_b'), ('later_dep', 'only_b'))
        self.assertEqual(view.ancestors('release_b'), ('only_b',))

        view.close()
        # No published root protects these isolated release_b edges, and the
        # closed view no longer references the old archived generation.
        self.assertEqual(self.graph.reclaim(), 3)
        self.assertEqual(self.count_records(), 0)

    def test_view_root_and_concurrency_limits(self):
        with self.assertRaisesRegex(LineageError, 'at least one'):
            self.graph.pin_view([])
        with self.assertRaisesRegex(LineageError, 'at most 8'):
            self.graph.pin_view([f'root_{i}' for i in range(9)])

        single = self.graph.pin_view('single_root')
        self.assertEqual(single.roots, ('single_root',))
        single.close()

        views = [self.graph.pin_view([f'root_{i}']) for i in range(4)]
        with self.assertRaisesRegex(LineageError, 'open audit views'):
            self.graph.pin_view(['fifth'])

        views[0].close()
        with self.graph.pin_view(['context_root']) as view:
            self.assertIsInstance(view.ancestors('context_root'), tuple)
        for view in views[1:]:
            view.close()

        # Closing all leases allows new views again.
        replacement = self.graph.pin_view(['after_close'])
        replacement.close()

    def test_checkpoint_and_closed_view(self):
        self.graph.add([('root', 'dep')])
        view = self.graph.pin_view(['root'])
        wal_path = Path(str(self.db) + '-wal')
        self.assertTrue(wal_path.exists() and wal_path.stat().st_size > 0)

        self.assertEqual(self.graph.checkpoint('TRUNCATE'), (0, 0, 0))
        self.assertTrue(wal_path.exists() and wal_path.stat().st_size == 0)
        self.assertEqual(self.graph.truncate_wal(), (0, 0, 0))
        self.assertEqual(view.ancestors('root'), ('dep',))

        view.close()
        with self.assertRaisesRegex(LineageError, 'already been closed'):
            view.ancestors('root')
        view.close()  # idempotent

    def test_full_quota_shared_chain_contract(self):
        upstream = [f'upstream_{i:02d}' for i in range(64)]
        chain = [('core', upstream[0])]
        chain.extend((upstream[i - 1], upstream[i]) for i in range(1, 64))
        edges = [('release_a', 'core'), ('release_b', 'core')]
        edges.extend(chain)
        edges.append(('release_b', 'only_b'))
        self.assertEqual(len(edges), 67)
        self.assertEqual(self.graph.add(edges), 67)
        self.graph.publish(['release_a', 'release_b'])

        expected_b = tuple(sorted(['core', 'only_b', *upstream]))
        v1 = self.graph.pin_view(['release_b'])
        v2 = self.graph.pin_view(['release_b'])
        self.graph.unpublish(['release_b'])

        filler = [('tmp_root', f'tmp_{i:04d}') for i in range(MAX_EDGES - 67)]
        self.assertEqual(self.graph.add(filler), len(filler))
        self.assertEqual(self.count_records(), MAX_EDGES)
        with self.assertRaisesRegex(LineageError, 'budget exhausted'):
            self.graph.add([('overflow', 'dep')])

        start = time.perf_counter()
        self.assertEqual(
            self.graph.ancestors('release_a'),
            tuple(sorted(['core', *upstream])),
        )
        self.assertLess((time.perf_counter() - start) * 1000, 200)

        start = time.perf_counter()
        self.assertEqual(self.graph.reclaim(), 8125)
        self.assertLess((time.perf_counter() - start) * 1000, 200)
        self.assertEqual(self.count_records(), 67)
        self.assertEqual(self.states(), {'live': 65, 'archived': 2})
        self.assertEqual(v1.ancestors('release_b'), expected_b)
        self.assertEqual(v2.ancestors('release_b'), expected_b)

        self.assertEqual(self.graph.add([('core', 'wal_marker')]), 1)
        self.assertEqual(self.graph.add([('core', 'release_b')]), 1)
        with self.assertRaisesRegex(LineageError, 'create a cycle'):
            self.graph.add([('release_b', 'core')])
        self.assertEqual(self.graph.add([('release_b', 'only_b')]), 1)
        self.assertEqual(v1.ancestors('release_b'), expected_b)

        fanout = [('core', f'fan_{i:04d}') for i in range(8122)]
        self.assertEqual(self.graph.add(fanout), 8122)
        self.assertEqual(self.count_records(), MAX_EDGES)
        with self.assertRaisesRegex(LineageError, 'budget exhausted'):
            self.graph.add([('last_overflow', 'dep')])

        v1.close()
        self.assertEqual(self.graph.reclaim(), 0)
        self.assertEqual(self.count_records(), MAX_EDGES)
        v2.close()
        self.assertEqual(self.graph.reclaim(), 2)
        self.assertEqual(self.count_records(), MAX_EDGES - 2)

        self.assertEqual(
            self.graph.add([('final_0', 'd0'), ('final_1', 'd1')]), 2
        )
        self.assertEqual(self.count_records(), MAX_EDGES)
        with self.assertRaisesRegex(LineageError, 'budget exhausted'):
            self.graph.add([('final_2', 'd2')])


if __name__ == '__main__':
    unittest.main(verbosity=2)
