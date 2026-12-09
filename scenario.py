"""Synthetic dependency history with a controlled independent writer."""
from pathlib import Path
import select
import subprocess
import sys
from contextlib import contextmanager

from lineage import Lineage


def seed(path):
    view = Lineage.initialize(path)
    view.add([('bundle', 'objects'), ('objects', 'source')])
    return view


@contextmanager
def staged(path):
    with subprocess.Popen([sys.executable, '-B', str(Path(__file__)), str(path)],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE) as child:
        try:
            if not select.select([child.stdout], [], [], 5)[0] or child.stdout.readline() != b'staged\n':
                raise TimeoutError('child did not stage its dependency')
            yield child
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)


if __name__ == '__main__':
    with Lineage(sys.argv[1])._edit() as editor:
        editor.add('source', 'headers')
        print('staged', flush=True)
        if sys.stdin.buffer.read(1) != b'y':
            raise SystemExit('fixture commit not authorized')
