"""
`Pipe.sync()` of explicit data and of a pipe's own source, run by the Rust core
(`_core.sync_pipe`, the engine's ordinary one-pipe flow).

Each scenario runs a sequence of syncs on pipes with fixed keys (dropped in between) and
compares the `SuccessTuple`s (messages included), the rows `get_data(as_docs=True)` returns, the
columns' database types, the registered `dtypes` / `columns` after each sync, and that the
caller's data was not modified, with what the parity-phase Python mode produced for the same scenario. Those results are
recordings of that mode (`tests/oracle/test_native_sync.json`, see `tests/_oracle.py`), not v4.1.4
output. The runs also
assert that `_core.sync_pipe` handled the call (so a silent fall-through cannot pass).

Rows are compared as documents: no scenario needs pandas, and pandas, Polars and
GeoPandas frames are covered separately when those packages are installed.
"""

import copy
import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest

import meerschaum as mrsm
from meerschaum import _core

from tests._ports import service_port
from tests import _oracle as oracle

### Fresh per process/import: isolate xdist workers and concurrent pytest runs.
### The fixed prefix and UUID hex are safe SQL identifiers below PostgreSQL's 63-byte limit.
SCHEMA = 'w13h_' + uuid.uuid4().hex
START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _flavors():
    selected = [
        f.strip()
        for f in os.environ.get('MRSM_TEST_FLAVORS', 'sqlite').split(',')
        if f.strip()
    ]
    flavors = ['sqlite']
    if 'postgis' in selected:
        flavors.append('postgis')
    return flavors


W15L_PLUGINS = ('w15l_custom', 'w15l_plugsrc', 'w15l_plugsync', 'w15l_plugdie')


@pytest.fixture(scope='module', autouse=True)
def plugin_venvs():
    """
    The virtual environments of the test plugins, created the way a v4 user's first
    `install plugin` / `setup plugins` does: importing a plugin activates its venv without
    creating it, so on a fresh `MRSM_ROOT_DIR` the first import would fail.
    """
    from meerschaum.plugins import _plugins_import_errors, reload_plugins
    from meerschaum.utils.venv import init_venv, venv_exists
    for name in W15L_PLUGINS:
        init_venv(name, verify=False)
    missing = [name for name in W15L_PLUGINS if not venv_exists(name)]
    assert not missing, f"Could not create the virtual environments of {missing}."
    ### An earlier test of the run may have imported the plugins before their venvs existed
    ### (the failure is remembered per process): import them again now.
    for name in W15L_PLUGINS:
        _plugins_import_errors.pop(name, None)
    reload_plugins(list(W15L_PLUGINS))
    yield


@pytest.fixture(scope='module')
def postgis_instance():
    """One owned schema with instance tables for this module in this process."""
    conn = mrsm.get_connector(
        'sql', 'w13h_postgis',
        flavor='postgis',
        username='test',
        password='test1234',
        database='testdb',
        port=service_port('postgis'),
        host='localhost',
        schema=SCHEMA,
        ### Another module of this process may have dropped the schema: its connector remembers the tables.
        refresh=True,
    )
    ### A failed CREATE owns nothing; never drop an existing schema on collision.
    assert conn.exec(f'CREATE SCHEMA "{SCHEMA}"') is not None
    try:
        ### The instance tables (`mrsm_pipes`, ...) of a fresh schema.
        from meerschaum.connectors.sql.tables import get_tables
        get_tables(mrsm_instance=conn, create=True, refresh=True)
        yield conn
    finally:
        assert conn.exec(f'DROP SCHEMA IF EXISTS "{SCHEMA}" CASCADE') is not None


@pytest.fixture(params=_flavors())
def instance(request, tmp_path):
    if request.param == 'sqlite':
        yield mrsm.get_connector(
            'sql', 'w13h_' + uuid.uuid4().hex[:8],
            flavor='sqlite',
            database=str(tmp_path / 'w13h.db'),
        )
        return
    yield request.getfixturevalue('postgis_instance')


class NativeCalls:
    """Counts the calls `_core.sync_pipe` handled and the ones it declined."""

    def __init__(self):
        self.handled = 0
        self.declined = []


@pytest.fixture
def native_calls(monkeypatch):
    calls = NativeCalls()
    original = _core.sync_pipe

    def counting(*args, **kwargs):
        out = original(*args, **kwargs)
        if 'declined' in out:
            calls.declined.append(out['declined'])
        else:
            calls.handled += 1
        return out

    monkeypatch.setattr(_core, 'sync_pipe', counting)
    return calls


def _docs(pipe):
    return pipe.get_data(as_docs=True, debug=False)


def _snapshot(pipe):
    """What a sync leaves behind, as plain comparable values."""
    pipe._invalidate_cache(hard=True)
    registered = pipe.get_parameters(refresh=True)
    return {
        'docs': _docs(pipe),
        'columns_types': dict(pipe.get_columns_types(refresh=True) or {}),
        'dtypes': dict(registered.get('dtypes', {}) or {}),
        'columns': dict(registered.get('columns', {}) or {}),
        'autoincrement': registered.get('autoincrement', None),
    }


def _fresh_pipe(instance, name, **params):
    pipe = mrsm.Pipe('w13h', name, instance=instance, **params)
    pipe.delete()
    pipe.drop()
    ### A pipe's cached values (its `id`) outlive the registration in the on-disk cache.
    pipe._invalidate_cache(hard=True)
    return mrsm.Pipe('w13h', name, instance=instance, **params)


def _run(instance, name, params, steps, native_calls=None):
    """
    Run `steps` (a list of `(data, sync_kwargs)`) on a fresh pipe.
    Return the `(tuple, snapshot)` after each step.
    """
    pipe = _fresh_pipe(instance, name, **copy.deepcopy(params))
    observed = []
    for data, kwargs in steps:
        data_before = copy.deepcopy(data)
        result = pipe.sync(copy.deepcopy(data), **kwargs)
        passed = copy.deepcopy(data)
        assert passed == data_before
        observed.append((tuple(result), _snapshot(pipe)))
    return observed


def _untimed(message):
    import re
    message = re.sub(r'in \d+(\.\d+)? seconds\.', 'in N seconds.', message)
    ### Only the owned schema qualifier in a debug table label differs from the recording.
    message = message.replace(f'\non table "{SCHEMA}".', '\non table "w13h".')
    ### The labels of the throwaway instances end in a random suffix.
    message = re.sub(r'\b(w13h|w15l_source)_[0-9a-f]{6,8}\b', r'\1_X', message)
    ### A SQLite source hands v4 its datetimes as text, so v4's chunk label carries the stored
    ### microseconds; the native flow labels the parsed datetimes (PARITY.md, sync paths).
    return re.sub(r'(\d\d:\d\d:\d\d)\.000000', r'\1', message)


def _compare(instance, name, params, steps, native_calls, same_messages=True):
    expected = oracle.expected()
    handled_before = native_calls.handled
    actual = _run(instance, name, params, steps)
    assert native_calls.handled - handled_before == len(steps), native_calls.declined
    assert len(actual) == len(expected)
    for step, ((exp_tuple, exp_state), (act_tuple, act_state)) in enumerate(zip(expected, actual)):
        assert act_tuple[0] == exp_tuple[0], f"step {step}: {act_tuple} vs {exp_tuple}"
        if same_messages:
            ### `debug` names the table and the time the sync took (`in 0.39 seconds.`).
            assert _untimed(act_tuple[1]) == _untimed(exp_tuple[1]), f"step {step}"
        for key in exp_state:
            assert act_state[key] == exp_state[key], f"step {step}: {key}"
    return actual


def _rows(count, offset=0, extra=None):
    return [
        {
            'dt': START + timedelta(hours=i + offset),
            'id': (i + offset) % 3,
            'val': float(i + offset) / 2,
            'name': f'row-{i + offset}',
            **(extra or {}),
        }
        for i in range(count)
    ]


COLUMNS = {'datetime': 'dt', 'id': 'id'}


def _source_pipe(instance, connector_keys, metric, **params):
    pipe = mrsm.Pipe(connector_keys, metric, instance=instance, **params)
    pipe.delete()
    pipe.drop()
    pipe._invalidate_cache(hard=True)
    return mrsm.Pipe(connector_keys, metric, instance=instance, **params)
