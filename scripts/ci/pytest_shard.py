"""Partition the complete pytest collection by backend, including fixture parameters.

Loaded explicitly by the isolated CI harness; ordinary local pytest collection is unchanged.
Keep backend-dependent tests without a backend parameter in LIVE_TESTS / LIVE_MODULES.

`--mrsm-scope` then says how much of the lane runs (the default, `nightly`, is everything):

* `@pytest.mark.deferred(to='release', reason=...)` leaves a test out of pull requests, and
  `to='nightly'` out of releases too. `group=` names what brings it back (`pull_request.py`).
* `@pytest.mark.smoke` keeps a test of a deferred module on pull requests.
* `@pytest.mark.database_independent` runs a test on `INDEPENDENT_FLAVORS` only on a pull request.
* `REPEATED_FLAVORS` repeat what another flavor of the lane covers: releases and nightly runs.

Tests about access, isolation, credentials and lost data (`PROTECTED`) cannot be deferred. The
partition is always computed and proven over every test; what a scope leaves out, and why, is in the
collection report and the job summary.
"""

import collections
import json
import os
from pathlib import Path
import re

import pytest


from scripts.ci.shards import CATALOG, SHARDS


BACKENDS = {
    **{flavor: shard for shard, spec in SHARDS.items() for flavor in spec['flavors']},
    'timescaledb-ha': 'postgres', 'postgresql': 'postgres', 'citus': 'postgres',
    'cockroachdb': 'postgres', 'duckdb': 'core', 'geopackage': 'core',
    'memory': 'core', 'custom': 'core',
}
BACKEND_PARAMETERS = {'flavor', 'pair', 'instance', 'other_instance', 'chain'}
LIVE_MODULES = {
    'tests/test_valkey_connector.py': 'mssql-valkey',
    'tests/test_connection_pool_reuse.py': 'postgres',
    'tests/test_index_queries.py': 'postgres',
}
LIVE_TESTS = {
    'tests/console/test_member_token.py::test_member_token_lifecycle': 'mssql-valkey',
    'tests/test_access.py::test_valkey_teams_locks_and_users': 'mssql-valkey',
    'tests/test_utils_cache.py::test_valkey_backend_is_shared': 'mssql-valkey',
    'tests/test_instance_features.py::test_protected_from_valkey_and_api_uris': 'mssql-valkey',
    'tests/test_native_sync_instances.py::test_a_valkey_instance_syncs_natively': 'mssql-valkey',
    'tests/test_native_sync_instances.py::test_postgres_numeric_special_values_read_back_like_v4': 'postgres',
    'tests/test_pipe_connector_hooks_native.py::test_remote_sync_time_of_a_valkey_source': 'mssql-valkey',
    'tests/test_facade_sql.py::test_a_roles_search_path_is_the_default_schema_without_sqlalchemy': 'postgres',
    'tests/test_env_connector_uri.py::test_postgresql_uri_reaches_the_test_container': 'postgres',
}
# This deliberate invalid dialect exercises the error path without a database.
INVALID_BACKENDS = {
    ('tests/test_d14_bindings.py::test_sql_item_name_matches_python', 'flavor', 'nonsense'),
    ('tests/utils/test_sql.py::test_get_numeric_precision_scale', 'flavor', None),
    ('tests/utils/test_sql.py::test_get_numeric_precision_scale', 'flavor', 'not_a_flavor'),
}


SCOPES = ('pull-request', 'release', 'nightly')
INDEPENDENT_FLAVORS = ('sqlite', 'postgis')
REPEATED_FLAVORS = {
    'api': 'the API instance repeats the cases of the database behind it',
    'timescaledb_ha': 'repeats the cases of postgis and timescaledb',
}
# Whole words of a test's file and function names.
PROTECTED = re.compile(
    r'(?<![a-z])(access|acl|admins?|administrators?|allowlists?|auth|authenticated|authentication|authorized'
    r'|credentials?|injections?|isolated|isolation|jwts?|login|owners?|passwords?|permissions?|private|protected'
    r'|revocation|revoked?|roles?|sandbox(ed)?|scopes?|secrets?|teams?|tokens?|traversal|viewers?'
    r'|all_rows|atomic(ally)?|clears?|corrupt(ed|ion)?|dedup|deduplicat(e|es|ed|ion)|deletes?|deleted|drops?'
    r'|dropped|keeps?_([a-z]+_)*(data|metadata|rows?|table)|loses?|loss|lost|overwrit(e|es|ten)|purges?'
    r'|replaces?|replaced|rollback|survives?|truncates?|wipes?)(?![a-z])')
# Named after several subjects: only the names of their tests count.
MIXED_MODULES = ('test_drilldown_history_source_revocation', 'test_jobs_users_plugins_tokens_pages',
                 'test_plugin_publish_and_token_copy')


def is_protected(nodeid):
    path, _, name = nodeid.split('[', 1)[0].partition('::')
    module = Path(path).stem
    return PROTECTED.search((name if module in MIXED_MODULES else f'{module} {name}').lower()) is not None


def deferral(item, scope, included=()):
    """Why this scope leaves the test out, or None when it runs.

    `included` holds the groups and the test files a pull request selects: those run whole.
    """
    if scope == 'nightly':
        return None
    test, params = item.nodeid.split('[', 1)[0], getattr(getattr(item, 'callspec', None), 'params', {})
    path = test.split('::', 1)[0]
    chosen = []
    for marker in item.iter_markers('deferred'):
        to, reason = marker.kwargs.get('to', 'release'), marker.kwargs.get('reason')
        if to not in SCOPES[1:] or not reason:
            raise ValueError(f'{item.nodeid}: `deferred` needs a reason and to=release or to=nightly')
        if SCOPES.index(scope) < SCOPES.index(to) and marker.kwargs.get('group') not in included:
            chosen.append((to, reason))
    if chosen and scope == 'pull-request' and item.get_closest_marker('smoke'):
        chosen = []
    if scope == 'pull-request' and not chosen:
        flavor = params.get('flavor')
        if item.get_closest_marker('database_independent') and flavor and flavor not in INDEPENDENT_FLAVORS:
            chosen.append(('release', 'does not depend on the database: ' + ' and '.join(INDEPENDENT_FLAVORS) + ' cover it'))
        elif flavor in REPEATED_FLAVORS and flavor not in included and not (
                item.get_closest_marker('smoke') or is_protected(item.nodeid)):
            chosen.append(('release', REPEATED_FLAVORS[flavor]))
    if not chosen or path in included:
        return None
    if is_protected(item.nodeid) and any(to == 'release' for to, _ in chosen):
        raise ValueError(f'{item.nodeid}: a test about access, credentials or lost data runs in every scope')
    return chosen[0][1]


def summarize(scope, deferred):
    """List what this scope left out in the job summary."""
    path = os.environ.get('GITHUB_STEP_SUMMARY')
    if not path or not deferred:
        return
    reasons = collections.defaultdict(collections.Counter)
    for record in deferred:
        reasons[record['deferred']][record['nodeid'].split('::', 1)[0]] += 1
    lines = [f'### {len(deferred)} tests left out of this {scope} run', '']
    for reason, files in sorted(reasons.items(), key=lambda entry: -entry[1].total()):
        lines.append(f'- {files.total()}: {reason} (' + ', '.join(f'`{file}`' for file in sorted(files)) + ')')
    with open(path, 'a') as stream:
        stream.write('\n'.join(lines) + '\n\n')


def assignment(nodeid, parameters, fixtures=()):
    """Choose one lane, rejecting unknown dialects and unsupported cross-lane cases.

    Every lane provides file / memory instances, so a SQLite source and a server destination
    belong to the server's lane. Two different server families need an explicit new lane.
    """
    test = nodeid.split('[', 1)[0]
    module = test.split('::', 1)[0]
    lanes = set()
    explicit = LIVE_TESTS.get(test, LIVE_MODULES.get(module))
    if explicit:
        lanes.add(explicit)
    for name in BACKEND_PARAMETERS & parameters.keys():
        value = parameters[name]
        if not isinstance(value, str) or value not in BACKENDS:
            if (value is None or isinstance(value, str)) and (test, name, value) in INVALID_BACKENDS:
                continue
            raise ValueError(f'{nodeid}: unknown backend parameter {name}={value!r}')
        lanes.add(BACKENDS[value])
    if 'postgis_instance' in fixtures:
        lanes.add('postgres')
    servers = lanes - {'core'}
    if len(servers) > 1:
        raise ValueError(f'{nodeid}: needs multiple backend shards: {sorted(servers)}')
    return next(iter(servers), 'core')


def pytest_addoption(parser):
    parser.addoption('--mrsm-shard', choices=tuple(SHARDS), default=None)
    parser.addoption('--mrsm-scope', choices=SCOPES, default='nightly')
    parser.addoption('--mrsm-include', default='', help='Comma-separated groups and test files that run whole.')
    parser.addoption('--mrsm-collection-report', type=Path, default=None)


def pytest_configure(config):
    # Set only inside pytest: test.sh's setup must provision the selected runtime backends.
    os.environ['MRSM_TEST_COLLECTION_FLAVORS'] = ','.join(CATALOG)


@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(config, items):
    selected = config.getoption('--mrsm-shard')
    scope = config.getoption('--mrsm-scope')
    included = frozenset(filter(None, config.getoption('--mrsm-include').split(',')))
    report = config.getoption('--mrsm-collection-report')
    if getattr(config, 'workerinput', {}).get('workerid', 'gw0') != 'gw0':
        report = None  # xdist proves equal collections; one writer keeps the report atomic.
    records, kept, dropped, errors = [], [], [], []
    for item in items:
        params = getattr(getattr(item, 'callspec', None), 'params', {})
        try:
            shard = assignment(item.nodeid, params, getattr(item, 'fixturenames', ()))
            reason = deferral(item, scope, included)
        except ValueError as error:
            errors.append(str(error))
            continue
        records.append({'nodeid': item.nodeid, 'shard': shard, **({'deferred': reason} if reason else {})})
        runs = reason is None and (selected is None or shard == selected)
        (kept if runs else dropped).append(item)
    if errors:
        raise pytest.UsageError('\n'.join(errors))
    if report:
        report.parent.mkdir(parents=True, exist_ok=True)
        report.write_text(json.dumps(records, indent=2) + '\n')
        summarize(scope, [record for record in records
                          if 'deferred' in record and selected in (None, record['shard'])])
    if dropped:
        config.hook.pytest_deselected(items=dropped)
        items[:] = kept
