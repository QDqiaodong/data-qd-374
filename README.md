# Durable build lineage

A build service records which artifacts an output consumed. `Lineage.add([(output, dependency), ...])` accepts a whole batch in a SQLite WAL transaction. Exact duplicates are idempotent, and any new cycle rejects the batch. Write transactions acquire the SQLite write lock before checking reachability, so a competing insertion is checked against the newly committed graph. `ancestors(output)` returns a sorted transitive dependency view. The store allows up to 8,192 edges. Entries are append-only and artifact names are case-sensitive.

Use Python 3.11 on POSIX with standard-library SQLite. Tests use synthetic artifacts and real child processes. Run `python3 -B -m unittest -v` and `python3 -B demo.py`. The demo kills a writer before commit, reopens the original view, resubmits one dependency and rejects the inverse edge that would form a cycle.
