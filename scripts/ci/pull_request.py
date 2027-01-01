"""What a change brings back to a pull request's reduced test run (`pytest_shard.py`).

The groups are the `group=` of the `deferred` markers and the flavors of `REPEATED_FLAVORS`; `console` turns
the browser suite on. A test file that the change edits always runs whole, and so does one that imports an
edited shared module of the tests (`tests/**/_name.py`).
"""

import ast
import functools
from pathlib import Path
import re

REPO = Path(__file__).resolve().parents[2]

GROUPS = {
    'console': r'meerschaum/api/dash/.*|crates/meerschaum-web/.*|tests/console/.*',
    'fresh-venv': r'requirements/.*|meerschaum/utils/packages/.*|meerschaum/api/host/.*',
    'native-plugin': r'crates/meerschaum-plugin/.*|crates/meerschaum-py/src/.*plugin.*',
    'recordings': r'tests/_oracle\.py|tests/oracle/.*',
    'api': r'crates/meerschaum-connector-api/.*|meerschaum/connectors/api/.*',
    'timescaledb_ha': r'.*timescale.*',
}
TEST_FILE = re.compile(r'tests/[\w/]+\.py')
SHARED_MODULE = re.compile(r'tests/(?:\w+/)*_[a-z]\w*\.py')


@functools.cache
def _imports():
    """The full names that each Python file of the tests imports."""
    return {
        file.relative_to(REPO).as_posix(): {
            name for node in ast.walk(ast.parse(file.read_text()))
            if isinstance(node, (ast.Import, ast.ImportFrom)) for alias in node.names
            for name in (getattr(node, 'module', None) or alias.name, f"{getattr(node, 'module', '')}.{alias.name}")
        }
        for file in REPO.glob('tests/**/*.py')
    }


def importers(path):
    """The files of the tests that import this shared module, directly or through another one."""
    found, queue = set(), [path]
    while queue:
        module = queue.pop().removesuffix('.py').replace('/', '.')
        users = {file for file, names in _imports().items() if module in names} - found
        found |= users
        queue += filter(SHARED_MODULE.fullmatch, users)
    return found


def included(files):
    """The groups and the test files of these changed paths, as `--mrsm-include` takes them."""
    paths = {path.removeprefix('./') for path in files}
    paths = paths.union(*(importers(path) for path in paths if SHARED_MODULE.fullmatch(path)))
    return sorted(
        {name for name, pattern in GROUPS.items() if any(re.fullmatch(pattern, path) for path in paths)}
        | {path for path in paths if TEST_FILE.fullmatch(path)}
    )


def selection(event, files, full):
    """The outputs of test_plan.py that say how much of each lane runs (`--mrsm-scope`, `--mrsm-include`)."""
    if event == 'schedule':
        scope = 'nightly'
    elif full or event == 'workflow_dispatch':
        scope = 'release'
    else:
        scope = 'pull-request'
    include = included(files) if scope == 'pull-request' else []
    return {'scope': scope, 'include': ','.join(include), 'console': 'console' in include}
