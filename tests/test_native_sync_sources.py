"""Native sync from SQL, plugin and custom connector sources, including worker failures."""

import copy
import os
import subprocess
import sys
import uuid
from datetime import timedelta

import pytest

import meerschaum as mrsm

from tests import _native_sync
from tests import _oracle as oracle
from tests._native_sync import COLUMNS, START, _docs, _rows, _snapshot, _source_pipe, _untimed

plugin_venvs = _native_sync.plugin_venvs
postgis_instance = _native_sync.postgis_instance
instance = _native_sync.instance
native_calls = _native_sync.native_calls


def _source_outcomes(instance, connector_keys, metric, params, steps):
    """Run `steps` (sync keyword arguments, no data) on a fresh pipe."""
    pipe = _source_pipe(instance, connector_keys, metric, **copy.deepcopy(params))
    observed = []
    for kwargs in steps:
        result = pipe.sync(**kwargs)
        assert isinstance(result, tuple)
        observed.append((tuple(result), _snapshot(pipe)))
    return observed


def _compare_sources(
    instance, native_calls, connector_keys, metric, params, steps, messages=True,
):
    expected = oracle.expected()
    handled = native_calls.handled
    actual = _source_outcomes(instance, connector_keys, metric, params, steps)
    assert native_calls.handled - handled == len(steps), native_calls.declined
    for step, ((exp_tuple, exp_state), (act_tuple, act_state)) in enumerate(
        zip(expected, actual)
    ):
        assert act_tuple[0] == exp_tuple[0], f"step {step}: {act_tuple} vs {exp_tuple}"
        if messages:
            assert _untimed(act_tuple[1]) == _untimed(exp_tuple[1]), f"step {step}"
        for key in exp_state:
            assert act_state[key] == exp_state[key], f"step {step}: {key}"
    return actual


PLUGIN_SOURCE = 'plugin:w15l_plugsrc'


def test_a_plugin_source_syncs_natively(instance, native_calls):
    steps = [
        {},
        {},
        {'begin': START + timedelta(hours=3), 'end': START + timedelta(hours=8)},
    ]
    actual = _compare_sources(instance, native_calls, PLUGIN_SOURCE, 'w15l_frame', {}, steps)
    assert len(actual[0][1]['docs']) == 12


@pytest.mark.parametrize('mode', ['generator', 'hook', 'none', 'true'])
def test_plugin_fetch_results_other_than_a_frame(instance, native_calls, mode):
    ### `generator`: every chunk is a sync of its own; `hook`: the plugin syncs through
    ### `chunk_hook` and returns the results; `none` / `true`: v4's special return values.
    params = {'parameters': {'fetch': {'mode': mode}}}
    actual = _compare_sources(
        instance, native_calls, PLUGIN_SOURCE, f'w15l_{mode}', params, [{}, {}], messages=False,
    )
    expected_rows = {'generator': 12, 'hook': 12, 'none': 0, 'true': 0}[mode]
    assert len(actual[0][1]['docs']) == expected_rows


def test_a_plugins_own_sync_function_runs_natively(instance, native_calls):
    ### `sync()` of the plugin calls `pipe.sync(df)` itself, which re-enters the native flow.
    steps = [{}, {'flag': 7}]
    actual = _compare_sources(
        instance, native_calls, 'plugin:w15l_plugsync', 'w15l_sync', {}, steps,
    )
    assert len(actual[0][1]['docs']) == 2


def test_a_custom_connector_source_syncs_natively(instance, native_calls):
    params = {'columns': {'datetime': 'ts', 'id': 'sensor'}}
    actual = _compare_sources(
        instance, native_calls, 'w15lfeed:main', 'w15l_feed', params, [{}, {}],
    )
    assert len(actual[0][1]['docs']) == 4


def test_a_sql_source_with_a_definition_syncs_natively(instance, native_calls, tmp_path):
    source_conn = mrsm.get_connector(
        'sql', 'w15l_source_' + uuid.uuid4().hex[:6],
        flavor='sqlite',
        database=str(tmp_path / 'w15l_source.db'),
    )
    source = mrsm.Pipe('w15l', 'source', instance=source_conn, columns=COLUMNS)
    source.delete()
    source = mrsm.Pipe(
        'w15l', 'source', instance=source_conn, columns=COLUMNS,
        dtypes={'val': 'float', 'name': 'str'},
    )
    assert source.sync(_rows(10))[0]
    from meerschaum.utils.sql import sql_item_name
    table = sql_item_name(source.target, source_conn.flavor, None)
    params = {
        'columns': COLUMNS,
        'dtypes': {'val': 'float', 'name': 'str'},
        'parameters': {'fetch': {'definition': f'SELECT * FROM {table}'}},
    }
    steps = [{}, {}, {'begin': START + timedelta(hours=4)}]
    actual = _compare_sources(instance, native_calls, str(source_conn), 'w15l_sql', params, steps)
    assert len(actual[0][1]['docs']) == 10


def test_a_streamed_sql_fetch_syncs_like_one_transaction(instance, native_calls, tmp_path):
    """
    A SQL source in its own database streams its rows chunk by chunk: the chunked sync writes
    exactly the rows and types the same fetch synced in one transaction (`chunksize=None`)
    writes, with v4's chunk envelope.
    """
    source_conn = mrsm.get_connector(
        'sql', 'w15l_source_' + uuid.uuid4().hex[:6],
        flavor='sqlite',
        database=str(tmp_path / 'w15l_stream_source.db'),
    )
    source = mrsm.Pipe('w15l', 'stream_source', instance=source_conn, columns=COLUMNS)
    assert source.sync(_rows(10))[0]
    from meerschaum.utils.sql import sql_item_name
    table = sql_item_name(source.target, source_conn.flavor, None)
    params = {
        'columns': COLUMNS,
        'dtypes': {'val': 'float', 'name': 'str'},
        'parameters': {'fetch': {'definition': f'SELECT * FROM {table}'}},
    }
    streamed = _source_pipe(instance, str(source_conn), 'w15l_streamed', **copy.deepcopy(params))
    whole = _source_pipe(instance, str(source_conn), 'w15l_whole', **copy.deepcopy(params))
    handled_before = native_calls.handled
    success, message = streamed.sync(chunksize=3, debug=False)
    assert success, message
    assert message.startswith('Synced 4 chunks to '), message
    assert '(4 succeeded, 0 failed)' in message
    assert 'Synced a chunk (1 row)' in message
    success, message = whole.sync(chunksize=None, debug=False)
    assert success, message
    assert native_calls.handled - handled_before == 2, native_calls.declined
    assert _docs(streamed) == _docs(whole)
    assert len(_docs(streamed)) == 10
    streamed_state, whole_state = _snapshot(streamed), _snapshot(whole)
    for key in ('columns_types', 'dtypes', 'columns'):
        assert streamed_state[key] == whole_state[key], key

    ### Overlapping rows within the backtrack window update in place.
    assert source.sync(_rows(4, offset=8, extra={'name': 'changed'}))[0]
    success, message = streamed.sync(chunksize=3, debug=False)
    assert success, message
    assert len(_docs(streamed)) == 12
    assert sum(doc['name'] == 'changed' for doc in _docs(streamed)) == 4


def test_plugin_keyword_arguments_reach_the_plugin(instance, native_calls):
    pipe = _source_pipe(instance, 'plugin:w15l_plugsync', 'w15l_kwargs')
    assert pipe.sync(flag=11)[0]
    assert sorted(d['val'] for d in _docs(pipe)) == [1, 11]


def test_non_blocking_source_syncs_call_back(instance, native_calls):
    import threading
    results = []
    done = threading.Event()

    def callback(result):
        results.append(result)
        done.set()

    pipe = _source_pipe(instance, PLUGIN_SOURCE, 'w15l_nonblocking')
    spawned = pipe.sync(blocking=False, callback=callback)
    assert tuple(spawned) == (True, f"Spawned asyncronous sync for {pipe}.")
    assert done.wait(60)
    assert results[0][0] is True
    assert len(_docs(pipe)) == 12


def _sync_with_deadline(pipe, seconds=90, **kwargs):
    """`pipe.sync()` on a thread: a hang fails the test instead of the whole run."""
    import threading
    box = {}

    def run():
        try:
            box['result'] = pipe.sync(**kwargs)
        except Exception as e:  # noqa: BLE001
            box['error'] = e

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(seconds)
    assert not thread.is_alive(), f"{pipe}.sync() hung for {seconds} seconds"
    return box


def test_a_crashing_worker_is_an_error_not_a_hang(instance, native_calls):
    """The plugin kills its worker process mid-`fetch` (after calling back into the host)."""
    pipe = _source_pipe(instance, 'plugin:w15l_plugdie', 'w15l_die')
    for _ in range(2):
        box = _sync_with_deadline(pipe)
        assert 'error' in box or box['result'][0] is False, box
    ### The pool replaced the dead worker: a healthy plugin syncs right after.
    healthy = _source_pipe(instance, PLUGIN_SOURCE, 'w15l_after_death')
    box = _sync_with_deadline(healthy)
    assert box['result'][0] is True, box


def test_a_worker_killed_while_idle_is_replaced(instance, native_calls):
    import signal
    import subprocess
    pipe = _source_pipe(instance, PLUGIN_SOURCE, 'w15l_idle_kill')
    assert _sync_with_deadline(pipe)['result'][0] is True
    children = subprocess.run(
        ['pgrep', '-P', str(os.getpid()), '-f', 'meerschaum.worker'],
        capture_output=True, text=True,
    ).stdout.split()
    for pid in children:
        os.kill(int(pid), signal.SIGKILL)
    import time
    time.sleep(0.5)
    again = _sync_with_deadline(pipe)
    assert again['result'][0] is True, again


def test_a_fresh_root_plugin_sync_with_debug_does_not_deadlock(tmp_path):
    """
    The first plugin sync of a root builds the plugin manifest with a Python worker whose
    messages (debug output) reach the extension's `tracing` sink, which takes the interpreter
    lock on a runtime thread: the façade must not wait for the runtime while holding the lock
    (a fresh root used to hang forever, with a defunct worker).
    """
    code = '''
import os
import meerschaum as mrsm
conn = mrsm.get_connector('sql', 'w15l_fresh', flavor='sqlite', database=os.environ['W15L_DB'])
pipe = mrsm.Pipe('plugin:w15l_plugsrc', 'fresh', instance=conn)
result = pipe.sync(debug=True)
assert result[0], result
print('FRESH_OK', result.inserted)
'''
    root = tmp_path / 'root'
    root.mkdir()
    env = {k: v for k, v in os.environ.items() if not k.startswith('MRSM_')}
    env.update({
        'MRSM_ROOT_DIR': str(root),
        'MRSM_PLUGINS_DIR': os.path.abspath('tests/plugins'),
        'W15L_DB': str(tmp_path / 'fresh.db'),
        'PYTHONPATH': os.getcwd(),
    })
    done = subprocess.run(
        [sys.executable, '-c', code], env=env, capture_output=True, text=True, timeout=240,
    )
    assert 'FRESH_OK' in done.stdout, done.stdout[-1500:] + done.stderr[-1500:]
