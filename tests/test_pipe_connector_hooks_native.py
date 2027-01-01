"""Native Pipe methods that call connector hooks, fetch chunks and read remote watermarks."""

import json
import os
import uuid
from datetime import timedelta

import pytest

import meerschaum as mrsm

from tests import _native_pipe_methods
from tests._ports import service_port
from tests import _oracle as oracle
from tests._native_pipe_methods import (
    COLUMNS, DTYPES, START, _fetched, _loaded, _norm, _plugin_venv, _rows, families, snapshot,
)

plugin_venvs = _native_pipe_methods.plugin_venvs
native_calls = _native_pipe_methods.native_calls
reference_instance = _native_pipe_methods.reference_instance


@pytest.fixture(scope='module')
def w15l2_plugin():
    _plugin_venv('w15l2_custom')


def _back_instance(delay=0):
    attributes = {'delay': delay} if delay else {}
    conn = mrsm.get_connector('w15l2back', 'b' + uuid.uuid4().hex[:6], **attributes)
    assert conn is not None, "the w15l2_custom plugin did not import"
    return conn


def _calls(instance):
    import pathlib
    from meerschaum.config.paths import ROOT_DIR_PATH
    path = pathlib.Path(ROOT_DIR_PATH) / f'w15l2back_{instance.label}_calls.json'
    return json.loads(path.read_text()) if path.exists() else []


@pytest.mark.parametrize('kwargs', [{'backtrack_minutes': 180}, {}, {'limit': 2}])
def test_a_custom_connectors_own_get_backtrack_data_is_called(
    kwargs, w15l2_plugin, native_calls,
):
    """v4 calls the instance connector's `get_backtrack_data()` when it defines one."""
    instance = _back_instance()
    pipe = _loaded(instance)
    try:
        def run():
            before = len(_calls(instance))
            result = snapshot(pipe.get_backtrack_data(**kwargs))
            return len(_calls(instance)) - before, result

        v4_count, v4_result = oracle.expected()
        actual_count, actual_result = run()
        assert (v4_count, actual_count) == (1, 1)
        assert native_calls.handled['pipe_get_backtrack_data'] >= 1
        assert families(actual_result) == families(v4_result)
    finally:
        pipe.delete()


def _src_pipe(instance, source='w15l2src:a', label=None):
    return mrsm.Pipe(
        source, label or 'x' + uuid.uuid4().hex[:8], instance=instance,
        columns=COLUMNS, dtypes=DTYPES,
    )


@pytest.mark.parametrize('newest', [True, False])
def test_remote_sync_time_and_rowcount_of_a_plugin_source(
    newest, w15l2_plugin, reference_instance, native_calls,
):

    def run():
        pipe = _src_pipe(reference_instance, label='remote')
        return (
            _norm(pipe.get_sync_time(remote=True, newest=newest)),
            _norm(pipe.get_sync_time(newest=newest)),
            pipe.get_rowcount(remote=True),
            pipe.get_rowcount(),
        )

    v4 = oracle.expected()
    actual = run()
    assert actual == v4
    assert actual[2] == 12 and actual[3] == 0
    assert actual[0] is not None and actual[1] is None
    assert native_calls.handled['pipe_get_sync_time'] >= 2
    assert native_calls.handled['pipe_get_rowcount'] >= 2


def test_remote_reads_of_a_source_that_cannot_answer(
    w15l2_plugin, reference_instance, native_calls,
):
    """No `get_sync_time()` is `None` and a rowcount without a `remote` keyword is `0`."""

    def run():
        pipe = _src_pipe(reference_instance, source='w15l2nosrc:a', label='noremote')
        return (pipe.get_sync_time(remote=True), pipe.get_rowcount(remote=True))

    v4 = oracle.expected()
    actual = run()
    assert actual == v4 == (None, 0)


def test_remote_sync_time_of_a_valkey_source(reference_instance, native_calls):
    if 'valkey' not in os.environ.get('MRSM_TEST_FLAVORS', 'sqlite').split(','):
        pytest.skip("set MRSM_TEST_FLAVORS to include valkey")
    valkey = mrsm.get_connector('valkey', 'w15l2_valkey', host='localhost', port=service_port('valkey'))
    label = 'rv' + uuid.uuid4().hex[:6]
    remote = mrsm.Pipe(str(valkey), label, instance=valkey, columns=COLUMNS, dtypes=DTYPES)
    assert remote.sync(_rows(5))[0]
    try:
        local = mrsm.Pipe(str(valkey), label, instance=reference_instance, columns=COLUMNS)
        assert local.get_sync_time(remote=True) == remote.get_sync_time()
        assert local.get_sync_time(remote=True) is not None
        ### Valkey's `get_pipe_rowcount()` takes no `remote`: v4 counts 0.
        assert local.get_rowcount(remote=True) == 0
    finally:
        remote.delete()


def _fetch_outcome(result):
    return [(bool(r[0]), str(r[1]).splitlines()[-1]) for r in result]


def test_fetch_sync_chunks_from_a_plugin_source(w15l2_plugin, reference_instance, native_calls):

    def run():
        pipe = _src_pipe(reference_instance, label='chunks')
        pipe.delete()
        pipe = _src_pipe(reference_instance, label='chunks')
        results = pipe.fetch(sync_chunks=True)
        outcome = (_fetch_outcome(results), pipe.get_rowcount())
        pipe.delete()
        return outcome

    v4 = oracle.expected()
    actual = run()
    assert actual == v4
    assert len(actual[0]) == 3 and actual[1] == 12
    assert native_calls.handled['pipe_fetch'] >= 1


def test_fetch_with_a_chunk_hook(w15l2_plugin, reference_instance, native_calls):

    def run():
        seen = []

        def hook(chunk, **kw):
            seen.append(len(chunk))
            return True, f'seen {len(chunk)}'

        pipe = _src_pipe(reference_instance, label='hook')
        return (_fetch_outcome(pipe.fetch(chunk_hook=hook)), seen)

    v4 = oracle.expected()
    actual = run()
    assert actual == v4
    assert actual[1] == [4, 4, 4]


def test_fetch_sync_chunks_from_a_sql_source_returns_the_chunks(
    reference_instance, tmp_path, native_calls,
):
    """`SQLConnector.fetch()` takes no `chunk_hook`: v4 hands the chunks back unsynced."""
    source = mrsm.get_connector(
        'sql', 'w15l2_src_' + uuid.uuid4().hex[:6],
        flavor='sqlite', database=str(tmp_path / 'src.db'),
    )
    source_pipe = _loaded(source, n=8, label='hooksource')
    definition = f'SELECT * FROM {source_pipe.target}'
    try:
        def make():
            return mrsm.Pipe(
                str(source), 'w15l2_hooked', instance=reference_instance, columns=COLUMNS,
                dtypes=DTYPES, parameters={'fetch': {'definition': definition}},
            )

        def run():
            make().delete()
            pipe = make()
            return (_fetched(pipe.fetch(sync_chunks=True)), pipe.get_rowcount())

        v4 = oracle.expected()
        actual = run()
        assert actual == v4
        assert actual[1] == 0 and len(actual[0][0][1]) == 8
    finally:
        source_pipe.delete()


def _max_inflight(instance):
    import pathlib
    from meerschaum.config.paths import ROOT_DIR_PATH
    path = pathlib.Path(ROOT_DIR_PATH) / f'w15l2back_{instance.label}_inflight.json'
    return json.loads(path.read_text())['max'] if path.exists() else 0


def _edge_docs(case):
    fmt = '%Y-%m-%d %H:%M:%S'
    if case == 'edges':
        ### One row on every chunk edge (6 h chunks), the first three twice.
        docs = [{'dt': (START + timedelta(hours=6 * i)).strftime(fmt), 'id': i} for i in range(8)]
        return docs + docs[:3]
    if case == 'dense':
        docs = [{'dt': (START + timedelta(hours=i)).strftime(fmt), 'id': i} for i in range(24)]
        return docs + docs
    ### A row on each edge and one a minute before it (inside the neighbor's diff window).
    docs = []
    for i in range(1, 6):
        edge = START + timedelta(hours=6 * i)
        docs.append({'dt': edge.strftime(fmt), 'id': i})
        docs.append({'dt': (edge - timedelta(minutes=1)).strftime(fmt), 'id': 100 + i})
    return docs + docs


@pytest.mark.parametrize('case', ['edges', 'dense', 'near_edges'])
def test_deduplicate_honors_workers(case, w15l2_plugin, native_calls):
    """
    The chunks run concurrently on a thread-safe instance (the instance records how many
    `get_pipe_data()` calls of the test's pipes are in flight at once, not the background reads
    of the sync status a chunk's sync records) and no chunk loses or gains a row, with rows on
    the chunk edges. The test instance serializes its writes with a file lock, as an
    `IS_THREAD_SAFE` connector must.
    """
    from meerschaum.utils.dataframe import parse_df_datetimes
    docs = _edge_docs(case)
    expected_rows = len({json.dumps(doc) for doc in docs})
    observed = {}
    for workers in (1, 64):
        instance = _back_instance(delay=0.2)
        pipe = mrsm.Pipe('w15l2', 'x' + uuid.uuid4().hex[:8], instance=instance, columns=COLUMNS)
        assert pipe.register()[0]
        assert instance.sync_pipe(pipe, parse_df_datetimes(docs, strip_timezone=False))[0]
        assert pipe.get_rowcount() == len(docs)
        success, message = pipe.deduplicate(
            workers=workers, chunk_interval=timedelta(hours=6), _use_instance_method=False,
        )
        assert success, message
        assert pipe.get_rowcount() == expected_rows
        remaining = pipe.get_data(select_columns=['dt', 'id'])
        assert len(remaining.drop_duplicates()) == expected_rows == len(remaining)
        observed[workers] = (_max_inflight(instance), pipe.get_num_workers(workers=workers))
        pipe.delete()
    assert observed[1][0] == 1
    ### `get_num_workers()` subtracts the threads alive in this process.
    assert observed[64][0] >= min(observed[64][1], 2), observed


def test_a_custom_instance_receives_the_keywords_of_get_data(w15l2_plugin, native_calls):
    """Unknown keywords reach a custom connector's `get_pipe_data()` (through the worker)."""
    instance = _back_instance()
    pipe = _loaded(instance)
    try:
        def run():
            before = _kwargs_seen(instance).count('x')
            rows = len(pipe.get_data(w15l2_marker='x'))
            forwarded_x = _kwargs_seen(instance).count('x') - before
            ### `get_backtrack_data` and `deduplicate` forward theirs too, with no fallback.
            before = _kwargs_seen(instance).count('y')
            found = pipe.get_backtrack_data(backtrack_minutes=60, w15l2_marker='y') is not None
            forwarded_y = _kwargs_seen(instance).count('y') - before
            return rows, forwarded_x, found, forwarded_y

        v4 = oracle.expected()
        actual = run()
        assert actual == v4
        assert actual[0] == 12 and actual[1] >= 1 and actual[2] and actual[3] >= 1, actual
    finally:
        pipe.delete()


def _kwargs_seen(instance):
    import pathlib
    from meerschaum.config.paths import ROOT_DIR_PATH
    path = pathlib.Path(ROOT_DIR_PATH) / f'w15l2back_{instance.label}_markers.json'
    return json.loads(path.read_text()) if path.exists() else []
