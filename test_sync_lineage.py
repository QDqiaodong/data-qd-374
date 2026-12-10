import subprocess
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from lineage import Lineage, LineageError, MAX_EDGES

REOPEN_REPLICA = '''
import sys
sys.path.insert(0, sys.argv[1])
from lineage import Lineage
r = Lineage(sys.argv[2])
print(r.applied_seq())
print(','.join(r.published()))
print('|'.join(r.ancestors('core')))
'''


def chain_edges():
    upstream = [f'upstream_{i:02d}' for i in range(64)]
    edges = [('core', upstream[0])]
    edges.extend((upstream[i - 1], upstream[i]) for i in range(1, 64))
    edges = [('release_a', 'core'), ('release_b', 'core')] + edges
    edges.append(('release_b', 'only_b'))
    return edges, upstream


class SyncScenarioTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)
        self.primary = Lineage.initialize(self.base / 'primary.sqlite')
        self.replica = Lineage.initialize_replica(self.base / 'replica.sqlite')

    def sync(self, since, *, allow_baseline=False, name='b.sqlite'):
        path = self.base / name
        self.primary.export_sync(path, since_seq=since, allow_baseline=allow_baseline)
        return self.replica.apply_sync(path)

    def test_basic_and_empty_commits(self):
        edges, _ = chain_edges()
        self.assertEqual(self.primary.add(edges), 67)
        self.assertEqual(self.primary.publish(['release_a', 'release_b']), 2)
        self.assertEqual(self.primary.commit_seq(), 2)

        # No-ops do not advance the sequence.
        self.assertEqual(self.primary.add([('release_a', 'core')]), 0)
        self.assertEqual(self.primary.publish(['release_a']), 0)
        self.assertEqual(self.primary.unpublish(['never_was']), 1)
        self.assertEqual(self.primary.reclaim(), 0)
        self.assertEqual(self.primary.commit_seq(), 2)

        self.assertEqual(self.sync(0), 2)
        self.assertEqual(self.replica.published(), ('release_a', 'release_b'))

    def test_role_guards(self):
        with self.assertRaises(LineageError):
            self.replica.add([('a', 'b')])
        with self.assertRaises(LineageError):
            self.replica.publish(['a'])
        with self.assertRaises(LineageError):
            self.replica.unpublish(['a'])
        with self.assertRaises(LineageError):
            self.replica.prune_commits(1)
        with self.assertRaises(LineageError):
            self.replica.export_sync(self.base / 'x.bin')
        with self.assertRaises(LineageError):
            self.primary.applied_seq()
        with self.assertRaises(LineageError):
            self.primary.apply_sync(self.base / 'x.bin')

    def test_bad_header_and_stale_empty_bundle(self):
        self.primary.add([('a', 'b')])
        self.assertEqual(self.sync(0), 1)
        before = self.replica.published()
        bad = self.base / 'bad.bin'
        bad.write_bytes(b'NOTMAGIC')
        with self.assertRaises(LineageError):
            self.replica.apply_sync(bad)
        # An empty bundle for seq=1 must be rejected at applied_seq=0.
        self.replica_empty = self.base / 'other.sqlite'
        other = Lineage.initialize_replica(self.replica_empty)
        self.primary.export_sync(self.base / 'empty1.bin', since_seq=1)
        with self.assertRaises(LineageError):
            other.apply_sync(self.base / 'empty1.bin')
        self.assertEqual(other.applied_seq(), 0)
        # For a replica already at seq 1 the same empty bundle is skipped.
        self.assertEqual(self.replica.apply_sync(self.base / 'empty1.bin'), 1)
        self.assertEqual(self.replica.published(), before)
        self.assertEqual(self.replica.applied_seq(), 1)

    def test_full_scenario(self):
        edges, upstream = chain_edges()
        self.primary.add(edges)
        self.primary.publish(['release_a', 'release_b'])
        self.assertEqual(self.primary.commit_seq(), 2)
        self.assertEqual(self.sync(0, name='s0.bin'), 2)
        self.assertEqual(self.replica.published(), ('release_a', 'release_b'))

        rv = self.replica.pin_view(['release_b'])
        self.assertEqual(
            rv.ancestors('release_b'),
            tuple(sorted(['core', 'only_b', *upstream])),
        )

        self.primary.add([('core', 'step1')])
        self.primary.add([('core', 'step2')])
        self.primary.unpublish(['release_b'])
        self.assertEqual(self.primary.commit_seq(), 5)
        self.assertEqual(self.primary.checkpoint('TRUNCATE'), (0, 0, 0))

        # Gap: first unit is 4, but replica is at 2.
        self.primary.export_sync(self.base / 'gap.bin', since_seq=3)
        with self.assertRaises(LineageError):
            self.replica.apply_sync(self.base / 'gap.bin')
        self.assertEqual(self.replica.applied_seq(), 2)

        # Truncate the last byte of the delta (2,5].
        self.primary.export_sync(self.base / 'delta.bin', since_seq=2)
        data = (self.base / 'delta.bin').read_bytes()
        (self.base / 'trunc.bin').write_bytes(data[:-1])

        with self.assertRaises(LineageError):
            self.replica.apply_sync(self.base / 'trunc.bin')
        self.assertEqual(self.replica.applied_seq(), 4)

        # Reopen in a fresh process: prefix units 3 and 4 are durable.
        out = subprocess.run(
            [sys.executable, '-B', '-c', REOPEN_REPLICA,
             str(Path(__file__).resolve().parent), str(self.base / 'replica.sqlite')],
            capture_output=True, text=True, check=True,
        ).stdout.splitlines()
        self.assertEqual(out[0], '4')
        self.assertEqual(out[1], 'release_a,release_b')
        self.assertIn('step1', out[2].split('|'))
        self.assertIn('step2', out[2].split('|'))

        # Replay the intact bundle to catch up to seq 5.
        self.assertEqual(self.replica.apply_sync(self.base / 'delta.bin'), 5)
        self.assertEqual(self.replica.published(), ('release_a',))

        # Primary: reclaim 2, re-add release_b edges, republish, fill to 8192.
        self.assertEqual(self.primary.reclaim(), 2)
        self.primary.add([('release_b', 'core'), ('release_b', 'only_b')])
        self.primary.publish(['release_b'])
        fanout = [('core', f'fan_{i:04d}') for i in range(8123)]
        self.primary.add(fanout)
        self.assertEqual(self.primary.commit_seq(), 9)
        pass

        start = time.perf_counter()
        self.primary.export_sync(self.base / 'full.bin', since_seq=5)
        elapsed = (time.perf_counter() - start) * 1000
        self.assertLess(elapsed, 250)

        # Applies 6,7,8 then fails at 9 because rv holds 2 slots.
        start = time.perf_counter()
        with self.assertRaisesRegex(LineageError, 'budget exhausted'):
            self.replica.apply_sync(self.base / 'full.bin')
        self.assertLess((time.perf_counter() - start) * 1000, 250)
        self.assertEqual(self.replica.applied_seq(), 8)

        rv.close()
        self.assertEqual(self.replica.reclaim(), 2)

        start = time.perf_counter()
        self.assertEqual(self.replica.apply_sync(self.base / 'full.bin'), 9)
        self.assertLess((time.perf_counter() - start) * 1000, 250)
        self.assertEqual(
            self.replica.ancestors('release_b'), self.primary.ancestors('release_b')
        )

        # Second phase.
        rv2 = self.replica.pin_view(['release_b'])
        self.primary.unpublish(['release_b'])
        self.assertEqual(self.primary.reclaim(), 2)
        self.primary.add([('release_b', 'only_b')])
        self.primary.publish(['release_b'])
        self.assertEqual(self.primary.commit_seq(), 13)
        with self.primary.connect() as conn:
            total = conn.execute('SELECT COUNT(*) FROM edge_record').fetchone()[0]
        self.assertEqual(total, 8191)

        self.primary.prune_commits(1)
        with self.assertRaises(LineageError):
            self.primary.export_sync(self.base / 'b13.bin', since_seq=9)
        self.assertEqual(self.replica.applied_seq(), 9)

        self.primary.export_sync(self.base / 'base13.bin', since_seq=9, allow_baseline=True)
        with self.assertRaisesRegex(LineageError, 'budget exhausted'):
            self.replica.apply_sync(self.base / 'base13.bin')
        self.assertEqual(self.replica.applied_seq(), 9)

        self.primary.add([('core', 'swap_0')])
        self.assertEqual(self.primary.commit_seq(), 14)
        self.primary.prune_commits(0)

        rv2.close()
        # Baseline reconciles the closed-view generation instead of archiving it.

        start = time.perf_counter()
        self.primary.export_sync(self.base / 'base14.bin', since_seq=9, allow_baseline=True)
        self.assertLess((time.perf_counter() - start) * 1000, 250)

        start = time.perf_counter()
        self.assertEqual(self.replica.apply_sync(self.base / 'base14.bin'), 14)
        self.assertLess((time.perf_counter() - start) * 1000, 250)

        self.assertEqual(self.replica.published(), ('release_a', 'release_b'))
        for name in ('release_a', 'release_b', 'core'):
            self.assertEqual(
                self.replica.ancestors(name), self.primary.ancestors(name)
            )

        # Replaying an older baseline must fail without changing state.
        with self.assertRaises(LineageError):
            self.replica.apply_sync(self.base / 'base13.bin')
        self.assertEqual(self.replica.applied_seq(), 14)

    def test_replica_identity_and_persistent_applied_seq(self):
        self.primary.add([('a', 'b')])
        self.primary.publish(['a'])
        self.assertEqual(self.sync(0), 2)
        reopened = Lineage(self.base / 'replica.sqlite')
        self.assertTrue(reopened.is_replica)
        self.assertEqual(reopened.applied_seq(), 2)
        self.assertEqual(reopened.published(), ('a',))
        self.assertEqual(reopened.ancestors('a'), ('b',))
        # Replica keeps rejecting writes after reopen.
        with self.assertRaises(LineageError):
            reopened.add([('x', 'y')])

    def test_replica_reclaim_only_removes_unreferenced_archived(self):
        self.primary.add([('release', 'dep')])
        self.primary.publish(['release'])
        self.sync(0)
        view = self.replica.pin_view(['release'])
        self.primary.unpublish(['release'])
        self.primary.reclaim()
        self.assertEqual(self.sync(2), 4)
        # The generation is archived on the replica because the view needs it.
        with self.replica.connect() as conn:
            states = dict(conn.execute(
                'SELECT state, COUNT(*) FROM edge_record GROUP BY state'
            ))
        self.assertEqual(states, {'archived': 1})
        self.assertEqual(view.ancestors('release'), ('dep',))
        self.assertEqual(self.replica.reclaim(), 0)
        view.close()
        self.assertEqual(self.replica.reclaim(), 1)
        self.assertEqual(self.replica.ancestors('release'), ())

    def test_export_argument_validation(self):
        self.primary.add([('a', 'b')])
        self.assertEqual(self.primary.commit_seq(), 1)
        with self.assertRaises(LineageError):
            self.primary.export_sync(self.base / 'x.bin', since_seq=-1)
        with self.assertRaises(LineageError):
            self.primary.export_sync(self.base / 'x.bin', since_seq=2)

    def test_since_equals_current_exports_valid_empty_bundle(self):
        self.primary.add([('a', 'b')])
        self.replica_empty = None
        self.assertEqual(self.sync(0), 1)
        # An empty bundle at the replica's exact applied seq is a no-op.
        self.assertEqual(self.sync(1), 1)
        self.assertEqual(self.replica.applied_seq(), 1)

    def test_truncated_tail_keeps_prefix_and_unit_is_atomic(self):
        self.primary.add([('a', 'b')])
        self.primary.add([('c', 'd')])
        self.primary.add([('e', 'f')])
        self.primary.export_sync(self.base / 'd.bin', since_seq=0)
        data = (self.base / 'd.bin').read_bytes()
        (self.base / 't.bin').write_bytes(data[:-1])
        with self.assertRaises(LineageError):
            self.replica.apply_sync(self.base / 't.bin')
        # Units 1 and 2 committed; the torn third unit did not.
        self.assertEqual(self.replica.applied_seq(), 2)
        self.assertEqual(self.replica.ancestors('c'), ('d',))
        self.assertEqual(self.replica.ancestors('e'), ())

    def test_two_replica_views_share_one_archived_slot(self):
        self.primary.add([('release', 'dep')])
        self.primary.publish(['release'])
        self.sync(0)
        v1 = self.replica.pin_view(['release'])
        v2 = self.replica.pin_view(['release'])
        self.primary.unpublish(['release'])
        self.primary.reclaim()
        # unpublish and reclaim are two separate commits.
        self.assertEqual(self.sync(2), 4)
        with self.replica.connect() as conn:
            states = dict(conn.execute(
                'SELECT state, COUNT(*) FROM edge_record GROUP BY state'
            ))
        self.assertEqual(states, {'archived': 1})
        self.assertEqual(self.replica.reclaim(), 0)
        v1.close()
        self.assertEqual(self.replica.reclaim(), 0)
        self.assertEqual(v2.ancestors('release'), ('dep',))
        v2.close()
        self.assertEqual(self.replica.reclaim(), 1)

    def test_replica_reclaim_never_deletes_live_edges(self):
        self.primary.add([('release', 'dep')])
        self.primary.publish(['release'])
        self.sync(0)
        # No view, no archived rows: reclaim frees nothing and keeps live edges.
        self.assertEqual(self.replica.reclaim(), 0)
        self.assertEqual(self.replica.ancestors('release'), ('dep',))

    def test_prune_commits_argument(self):
        with self.assertRaises(LineageError):
            self.primary.prune_commits(-1)
        self.primary.add([('a', 'b')])
        self.primary.prune_commits(0)
        with self.assertRaises(LineageError):
            self.primary.export_sync(self.base / 'x.bin', since_seq=0)
        self.primary.export_sync(self.base / 'x.bin', since_seq=1)


if __name__ == '__main__':
    unittest.main(verbosity=2)
