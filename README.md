# Durable build lineage

A build service records which artifacts an output consumed. `Lineage.add([(output, dependency), ...])` accepts a whole batch in a SQLite WAL transaction. Exact duplicates of the current live edge are idempotent, and any new cycle rejects the batch. Write transactions acquire the SQLite write lock before checking reachability, so a competing insertion is checked against the newly committed graph. `ancestors(output)` returns a sorted transitive dependency view. The store allows up to 8,192 live plus retained historical audit generations in total. Entries are case-sensitive and artifact names match `[A-Za-z0-9_.-]{1,64}`.

## Release and reclaim

```python
graph.publish(['release_a', 'release_b'])
graph.unpublish(['release_b'])
freed = graph.reclaim()
```

`publish` atomically marks names as released. Every published name must already have at least one live outgoing edge; invalid names or unknown outputs raise `LineageError`. Publish and unpublish are idempotent.

`reclaim()` keeps every live edge reachable from a currently published output. Other live edges are removed unless an open audit view references their exact edge generation; such generations move to the archived state and continue to occupy one `MAX_EDGES` slot. Archived generations with no remaining audit reference are deleted. The return value is the number of quota slots actually freed.

## Fixed audit views

```python
with graph.pin_view(['release_b', 'release_a']) as view:
    view.ancestors('release_b')
```

`pin_view(roots)` accepts one to eight valid root names and at most four concurrently open views per database. It materializes the root closure as an immutable snapshot. Later `add`, `unpublish`, `reclaim`, WAL checkpoints/truncation, or recovery after a killed writer do not change an open view. Multiple views referencing the same historical generation count as one quota slot until the last view closes and `reclaim()` runs again.

WAL truncation can be invoked with `graph.checkpoint('TRUNCATE')` (also available as `graph.truncate_wal()` and `graph.wal_checkpoint()`); it returns SQLite's `(busy, log_frames, checkpointed_frames)` row.

## Primary/replica synchronization

`Lineage.initialize(path, *, retain_commits=256)` creates a primary that also keeps a bounded window of per-commit deltas. `commit_seq()` returns the persisted, monotonically increasing sequence; it advances only when a committed `add`, `publish`, `unpublish` or `reclaim` actually changes the live edge set or the published set. `prune_commits(keep_latest)` trims the window (`< 0` raises `LineageError`); replica metadata never consumes a `MAX_EDGES` slot and never blocks a `checkpoint('TRUNCATE')`.

```python
primary.export_sync('bundle.bin', since_seq=3)                 # (3, commit_seq()]
primary.export_sync('base.bin', since_seq=0, allow_baseline=True)
replica = Lineage.initialize_replica('replica.sqlite')
replica.apply_sync('bundle.bin')                                # -> applied_seq()
```

`export_sync` writes each commit unit as a length/CRC32-framed record with no trailing padding; truncating a delta bundle by one byte invalidates only the last unit. A request that begins before the retained window needs `allow_baseline=True`, in which case a checksummed baseline is written instead.

A replica is read-only: `add`, `publish`, `unpublish`, `prune_commits` and `export_sync` raise `LineageError`, as do `applied_seq`/`apply_sync` on a primary. It supports `ancestors`, `published`, `pin_view`, `reclaim` (drops only its own unreferenced archived generations), `checkpoint`, `applied_seq` and `apply_sync`. `Lineage(path)` reopens a replica with its persisted identity and `applied_seq`.

`apply_sync` commits each unit atomically and advances `applied_seq` inside the same transaction, so a corrupt or truncated tail still leaves the validated prefix durably applied. Units at or below `applied_seq` are skipped idempotently, and an empty bundle must match `applied_seq` exactly. Generation identity travels in the stream, so an edge the primary deletes and re-adds becomes a new live generation on the replica — even across a baseline. Generations still referenced by an open replica `pin_view` are retained as `archived` and count against the replica's `MAX_EDGES`; the quota is adjudicated against the net terminal state after each unit or baseline, and an over-budget unit rolls back atomically.

Use Python 3.11 on POSIX with standard-library SQLite. Tests use synthetic artifacts and real child processes. Run `python3 -B -m unittest -v` and `python3 -B demo.py`. The demo kills a writer before commit, reopens the original view, resubmits one dependency and rejects the inverse edge that would form a cycle.
