from pathlib import Path
from tempfile import TemporaryDirectory
from lineage import Lineage, LineageError
from scenario import seed, staged

with TemporaryDirectory() as temp:
    file = Path(temp) / 'build.sqlite'
    graph = seed(file)
    with staged(file) as child:
        assert graph.ancestors('bundle') == ('objects', 'source')
        child.kill()
        status = child.wait(timeout=4)
    graph = Lineage(file)
    assert status == -9 and graph.ancestors('bundle') == ('objects', 'source')
    print(f'Writer exit {status}; bundle still only depends on {graph.ancestors("bundle")}')
    assert graph.add([('source', 'headers')]) == 1
    try:
        graph.add([('headers', 'bundle')])
    except LineageError as exc:
        print(exc)
    else:
        raise AssertionError('cycle was admitted')
    assert graph.ancestors('bundle') == ('headers', 'objects', 'source')
    print(f'Reopened and committed: {graph.ancestors("bundle")}')
