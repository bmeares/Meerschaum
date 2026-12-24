"""What a change brings back to a pull request's reduced test run (`pytest_shard.py`).

The groups are the `group=` of the `deferred` markers and the flavors of `REPEATED_FLAVORS`; `console` turns
the browser suite on. A test file that the change edits always runs whole.
"""

import re

GROUPS = {
    'console': r'meerschaum/api/dash/.*|crates/meerschaum-web/.*|tests/console/.*',
    'fresh-venv': r'requirements/.*|meerschaum/utils/packages/.*|meerschaum/api/host/.*',
    'native-plugin': r'crates/meerschaum-plugin/.*|crates/meerschaum-py/src/.*plugin.*',
    'reference': r'scripts/parity/.*',
    'recordings': r'tests/_oracle\.py|tests/oracle/.*',
    'valkey': r'crates/meerschaum-connector-valkey/.*|meerschaum/connectors/valkey/.*',
    'api': r'crates/meerschaum-connector-api/.*|meerschaum/connectors/api/.*',
    'timescaledb_ha': r'.*timescale.*',
}
TEST_FILE = re.compile(r'tests/[\w/]+\.py')


def included(files):
    """The groups and the test files of these changed paths, as `--mrsm-include` takes them."""
    paths = [path.removeprefix('./') for path in files]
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
