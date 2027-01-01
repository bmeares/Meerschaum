"""Native Pipe.sync() with explicit data, including input shapes, schema enforcement and results."""

import copy
import os
import pickle
import subprocess
import sys
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

import meerschaum as mrsm

from tests import _native_sync
from tests import _oracle as oracle
from tests._native_sync import (
    COLUMNS, START, _compare, _docs, _fresh_pipe, _rows, _run, _snapshot, _source_pipe,
    _untimed,
)

plugin_venvs = _native_sync.plugin_venvs
postgis_instance = _native_sync.postgis_instance
instance = _native_sync.instance
native_calls = _native_sync.native_calls


def test_documents_insert_update_and_unchanged(instance, native_calls):
    params = {'columns': COLUMNS, 'dtypes': {'val': 'float', 'name': 'str'}}
    steps = [
        (_rows(6), {}),
        (_rows(6), {}),
        (_rows(8, offset=2), {}),
        ([{**row, 'val': 99.5} for row in _rows(3)], {}),
    ]
    _compare(instance, 'docs_basic', params, steps, native_calls)


def test_documents_without_declared_dtypes(instance, native_calls):
    params = {'columns': COLUMNS}
    steps = [(_rows(5), {}), (_rows(7, offset=3), {})]
    _compare(instance, 'docs_inferred', params, steps, native_calls)


def test_sparse_documents_and_new_columns(instance, native_calls):
    params = {'columns': COLUMNS}
    first = [
        {'dt': START, 'id': 1, 'a': 1},
        {'dt': START + timedelta(hours=1), 'id': 1, 'b': 'x'},
        {'dt': START + timedelta(hours=2), 'id': 2, 'a': 3, 'b': 'y'},
    ]
    second = [{'dt': START + timedelta(hours=3), 'id': 1, 'c': 1.5, 'a': 4}]
    _compare(instance, 'docs_sparse', params, [(first, {}), (second, {})], native_calls)


def test_dict_of_lists_with_nulls_and_mixed_numbers(instance, native_calls):
    params = {'columns': COLUMNS}
    data = {
        'dt': [START + timedelta(hours=i) for i in range(4)],
        'id': [1, 2, 3, 4],
        'x': [1, 2.5, None, 4],
        'flag': [True, False, True, None],
        'text': ['a', None, 'c', 'd'],
    }
    _compare(instance, 'dict_lists', params, [(data, {}), (data, {})], native_calls)


def test_special_scalars_with_explicit_dtypes(instance, native_calls):
    params = {
        'columns': COLUMNS,
        'dtypes': {'u': 'uuid', 'b': 'bytes', 'n': 'numeric', 'j': 'json'},
    }
    rows = [
        {
            'dt': START + timedelta(hours=i),
            'id': i,
            'u': uuid.UUID(int=i + 1),
            'b': bytes([i, 255]),
            'n': Decimal('1.25') * (i + 1),
            'j': {'a': [i, {'b': None}], 'c': 'x'},
        }
        for i in range(3)
    ]
    _compare(instance, 'special_explicit', params, [(rows, {}), (rows, {})], native_calls)


def test_special_scalars_detected_and_persisted(instance, native_calls):
    """No declared dtypes: the sync detects the special columns and registers their dtypes."""
    params = {'columns': COLUMNS}
    rows = [
        {
            'dt': START + timedelta(hours=i),
            'id': i,
            'u': uuid.UUID(int=i + 1),
            'n': Decimal('0.50') * (i + 1),
            'j': {'k': i},
        }
        for i in range(3)
    ]
    actual = _compare(instance, 'special_detected', params, [(rows, {})], native_calls)
    dtypes = actual[0][1]['dtypes']
    assert dtypes.get('u') == 'uuid'
    assert dtypes.get('j') == 'json'
    assert str(dtypes.get('n', '')).startswith('numeric')


def test_datetime_timezones_and_precision(instance, native_calls):
    params = {'columns': COLUMNS}
    rows = [
        {'dt': datetime(2026, 3, 1, 12, 30, 45, 123456, tzinfo=timezone.utc), 'id': 1},
        {
            'dt': datetime(2026, 3, 1, 12, 30, 45, 654321, tzinfo=timezone(timedelta(hours=-5))),
            'id': 2,
        },
    ]
    _compare(instance, 'tz_precision', params, [(rows, {})], native_calls)


def test_naive_datetimes(instance, native_calls):
    params = {'columns': COLUMNS}
    rows = [
        {'dt': datetime(2026, 3, 1, 12, 0, 0), 'id': 1, 'v': 1},
        {'dt': datetime(2026, 3, 1, 13, 0, 0), 'id': 2, 'v': 2},
    ]
    _compare(instance, 'naive_dt', params, [(rows, {})], native_calls)


def test_iso_strings_in_a_datetime_column_are_parsed(instance, native_calls):
    params = {'columns': COLUMNS}
    rows = [
        {'dt': '2026-02-01 00:00:00+00:00', 'id': 1},
        {'dt': '2026-02-01 01:00:00+00:00', 'id': 2},
    ]
    _compare(instance, 'iso_strings', params, [(rows, {})], native_calls)


def test_empty_data(instance, native_calls):
    params = {'columns': COLUMNS, 'dtypes': {'v': 'int'}}
    steps = [([], {}), ({}, {}), (_rows(2), {}), ([], {})]
    _compare(instance, 'empty', params, steps, native_calls)


def test_all_null_column(instance, native_calls):
    params = {'columns': COLUMNS}
    rows = [{'dt': START, 'id': 1, 'empty': None}, {'dt': START + timedelta(hours=1), 'id': 2}]
    _compare(instance, 'all_null', params, [(rows, {})], native_calls)


def test_check_existing_false_and_chunksize(instance, native_calls):
    params = {'columns': COLUMNS}
    steps = [
        (_rows(10), {'check_existing': False, 'chunksize': 3}),
        (_rows(10), {'check_existing': False, 'chunksize': None}),
        (_rows(4), {'chunksize': 0}),
    ]
    _compare(instance, 'no_check', params, steps, native_calls)


def test_begin_and_end_do_not_change_the_data(instance, native_calls):
    params = {'columns': COLUMNS}
    steps = [
        (_rows(6), {'begin': START, 'end': START + timedelta(days=1)}),
        (_rows(6, offset=4), {'begin': None}),
        (_rows(6, offset=8), {'begin': ''}),
    ]
    _compare(instance, 'bounds', params, steps, native_calls)


def test_primary_key_upsert(instance, native_calls):
    params = {'columns': {'primary': 'id', 'datetime': 'dt'}, 'upsert': True}
    steps = [
        ([{'dt': START + timedelta(hours=i), 'id': i, 'v': i} for i in range(4)], {}),
        ([{'dt': START + timedelta(hours=i), 'id': i, 'v': i * 10} for i in range(2, 6)], {}),
    ]
    _compare(instance, 'upsert', params, steps, native_calls)


def test_autoincrement_primary_key_is_registered(instance, native_calls):
    params = {'columns': {'primary': 'pk', 'datetime': 'dt'}}
    rows = [{'dt': START + timedelta(hours=i), 'v': i} for i in range(3)]
    actual = _compare(instance, 'autoincrement', params, [(rows, {})], native_calls)
    assert actual[0][1]['autoincrement'] is True


def test_autotime_adds_the_timestamp_column(instance, native_calls):
    params = {'columns': {'id': 'id'}, 'autotime': True}
    rows = [{'id': 1, 'v': 1}, {'id': 2, 'v': 2}]
    expected = oracle.expected()
    actual = _run(instance, 'autotime', params, [(rows, {})])
    assert native_calls.handled == 1
    assert actual[0][0] == expected[0][0]
    ### Compare without the timestamps (and without editing the recorded value).
    stripped = []
    for state in (expected[0][1], actual[0][1]):
        assert all(doc.get('ts') is not None for doc in state['docs'])
        docs = [{k: v for k, v in doc.items() if k != 'ts'} for doc in state['docs']]
        stripped.append({**state, 'docs': docs})
    assert stripped[1] == stripped[0]


def test_unequal_columns_fail_like_pandas(instance, native_calls):
    params = {'columns': COLUMNS}
    data = {'dt': [START, START + timedelta(hours=1)], 'id': [1]}
    expected = oracle.expected()
    before = native_calls.handled
    actual = tuple(_fresh_pipe(instance, 'unequal', **params).sync(copy.deepcopy(data)))
    assert (actual[0], _untimed(actual[1])) == (expected[0], _untimed(expected[1]))
    assert actual[0] is False
    ### The data pandas rejects is answered by the binding (it is not a decline).
    assert native_calls.handled == before + 1 and not native_calls.declined


def test_the_native_result_carries_the_sync_fields(instance, native_calls):
    pipe = _fresh_pipe(instance, 'fields', columns=COLUMNS)
    result = pipe.sync(_rows(4), begin=START, end=START + timedelta(days=2))
    success, message = result
    assert success is True and result.success is True
    assert message == result.message
    assert result.inserted == 4
    assert result.updated == 0
    assert result.upserted == 0
    assert result.deleted == 0
    assert isinstance(result.duration, float) and result.duration >= 0
    assert result.begin == START
    assert result.end == START + timedelta(days=2)
    assert native_calls.handled == 1

    again = pipe.sync(_rows(4))
    assert tuple(again)[0] is True
    assert again.inserted == 0

    changed = pipe.sync([{**_rows(1)[0], 'val': -1.0}])
    assert changed.updated == 1


def test_sync_result_is_a_picklable_json_friendly_tuple():
    import json
    from meerschaum.core.Pipe._sync import SyncResult
    result = SyncResult(True, 'ok', inserted=3, duration=0.5, begin=START)
    assert result == (True, 'ok')
    assert json.dumps(result) == '[true, "ok"]'
    clone = pickle.loads(pickle.dumps(result))
    assert type(clone) is SyncResult
    assert clone.inserted == 3 and clone.begin == START and clone.updated is None
    assert copy.deepcopy(result).message == 'ok'
    assert SyncResult.from_tuple((False, 'no')).success is False
    assert type(SyncResult.from_tuple((1, 2, 3))) is tuple
    with pytest.raises(TypeError):
        SyncResult(True, 'x', bogus=1)


def test_registration_and_indices_validation_stay_in_the_facade(instance, native_calls):
    pipe = _fresh_pipe(
        instance, 'json_index', columns={'datetime': 'dt', 'id': 'doc'}, dtypes={'doc': 'json'},
    )
    success, message = pipe.sync([{'dt': START, 'doc': {'a': 1}}])
    assert success is False
    assert 'json' in message.lower()
    assert native_calls.handled == 0

    pipe = _fresh_pipe(instance, 'registers', columns=COLUMNS)
    assert pipe.id is None
    assert pipe.sync(_rows(1))[0] is True
    assert pipe.id is not None


def test_the_python_pipe_sees_the_parameters_the_sync_changed(instance, native_calls):
    pipe = _fresh_pipe(instance, 'patched', columns={'primary': 'pk', 'datetime': 'dt'})
    assert pipe.sync([{'dt': START, 'v': 1}])[0] is True
    assert pipe.parameters.get('autoincrement') is True
    ### Unsaved in-memory edits survive the sync (v4 persists them with the `autoincrement`
    ### edit as well: `update_parameters(..., persist=True)` writes the whole dictionary).
    pipe.parameters['unsaved'] = {'keep': 'me'}
    assert pipe.sync([{'dt': START + timedelta(hours=1), 'v': 2}])[0] is True
    assert pipe.parameters['unsaved'] == {'keep': 'me'}


@pytest.mark.parametrize(
    'kwargs',
    [
        {'force': True, 'retries': 2, 'min_seconds': 0},
        {'workers': 2},
        {'debug': True},
        {'plugin_flag': 1},
        {'callback': print},
        {'sync_chunks': False},
    ],
    ids=['force', 'workers', 'debug', 'plugin_flag', 'callback', 'sync_chunks'],
)
def test_keyword_arguments_run_natively(instance, native_calls, kwargs, capsys):
    params = {'columns': COLUMNS, 'dtypes': {'val': 'float', 'name': 'str'}}
    steps = [(_rows(4), kwargs), (_rows(6, offset=2), kwargs)]
    _compare(instance, 'kwargs', params, steps, native_calls)


def test_non_blocking_syncs_spawn_a_thread_and_call_back(instance, native_calls):
    import threading
    params = {'columns': COLUMNS}
    results = []
    done = threading.Event()

    def callback(result):
        results.append(result)
        done.set()

    pipe = _fresh_pipe(instance, 'nonblocking', **params)
    spawned = pipe.sync(_rows(3), blocking=False, callback=callback)
    assert tuple(spawned) == (True, f"Spawned asyncronous sync for {pipe}.")
    assert done.wait(30)
    assert results[0][0] is True
    assert native_calls.handled == 1


def _outcomes(instance, name, params, steps):
    """The `(tuple | exception)` of each step and the final rows."""
    pipe = _fresh_pipe(instance, name, **copy.deepcopy(params))
    out = []
    for data, kwargs in steps:
        try:
            out.append(tuple(pipe.sync(copy.deepcopy(data), **kwargs)))
        except Exception as e:
            out.append((type(e).__name__, str(e)))
    return out, _snapshot(pipe)


NO_ENFORCE_CASES = [
    ({'datetime': 'dt', 'id': 'id'}, {'dt': START, 'id': 1}),
    ({'datetime': 'ts', 'id': 'id'}, {'ts': 1, 'id': 1}),
    ({'id': 'id'}, {'id': 1}),
    ({'datetime': 'dt', 'id': 'id'}, {'dt': START.replace(tzinfo=None), 'id': 1}),
]
NO_ENFORCE_IDS = ['datetime-axis', 'integer-axis', 'no-axis', 'naive-datetime-axis']


def _no_enforce_steps(key):
    return [([{**key, 'v': 1}], {}), ([{**key, 'v': 2}], {}), ([{**key, 'v': 2}], {})]


@pytest.mark.parametrize('columns, key', NO_ENFORCE_CASES, ids=NO_ENFORCE_IDS)
def test_pipes_that_do_not_enforce_are_synced_natively(instance, native_calls, columns, key):
    """
    `enforce: False` pipes and `enforce_dtypes=False` syncs are no longer declined (PARITY H9).
    """
    params = {'columns': columns, 'enforce': False}
    pipe = _fresh_pipe(instance, 'no_enforce_native', **params)
    for data, kwargs in _no_enforce_steps(key):
        try:
            pipe.sync(copy.deepcopy(data), **kwargs)
        except ValueError:
            ### The timezone-naive axis raises v4's pandas merge error.
            pass
    assert native_calls.declined == []
    assert native_calls.handled == 3


@pytest.mark.parametrize('columns, key', NO_ENFORCE_CASES, ids=NO_ENFORCE_IDS)
def test_pipes_that_do_not_enforce_match_v4(instance, columns, key):
    params = {'columns': columns, 'enforce': False}
    steps = _no_enforce_steps(key)
    expected = oracle.expected()
    actual = _outcomes(instance, 'no_enforce', params, steps)
    assert actual == expected


@pytest.mark.parametrize('columns, key', NO_ENFORCE_CASES, ids=NO_ENFORCE_IDS)
def test_syncs_with_enforce_dtypes_false_match_v4(instance, columns, key):
    """`Pipe.sync(enforce_dtypes=False)` on a pipe that does enforce (the first sync does)."""
    params = {'columns': columns}
    first, *rest = _no_enforce_steps(key)
    steps = [first] + [(data, {'enforce_dtypes': False}) for data, _ in rest]
    expected = oracle.expected()
    actual = _outcomes(instance, 'no_enforce_kw', params, steps)
    assert actual == expected


def _naive_axis_error(instance):
    """The message of the pandas merge error the second sync raises."""
    columns, key = NO_ENFORCE_CASES[3]
    params = {'columns': columns, 'enforce': False}
    steps = _no_enforce_steps(key)
    pipe = _fresh_pipe(instance, 'no_enforce_naive_error', **copy.deepcopy(params))
    assert pipe.sync(copy.deepcopy(steps[0][0]))[0] is True
    with pytest.raises(
        ValueError, match=r"merge on datetime64\[us\] and datetime64\[us, UTC\]",
    ) as raised:
        pipe.sync(copy.deepcopy(steps[1][0]))
    return str(raised.value)


def test_a_naive_axis_raises_the_pandas_merge_error(instance):
    expected = oracle.expected()
    assert _naive_axis_error(instance) == expected


def _no_columns_error(instance):
    pipe = _fresh_pipe(instance, 'no_columns')
    with pytest.raises(ValueError, match="Expecting columns for table") as raised:
        pipe.sync([{}, {}])
    return str(raised.value)


def test_documents_without_any_column_raise_like_v4(instance, native_calls):
    expected = oracle.expected()
    assert _no_columns_error(instance) == expected


def test_integers_beyond_64_bits_sync_as_numeric_only_natively(instance, native_calls):
    """PARITY H8: v4 cannot build the DataFrame (`DataFrame is None`); the native path can."""
    v4_success = oracle.expected()
    assert v4_success is False
    pipe = _fresh_pipe(instance, 'bigint')
    assert pipe.sync([{'a': 2 ** 70}])[0] is True
    assert pipe.get_parameters(refresh=True)['dtypes']['a'] == 'numeric'


def _static_rows(instance, params, steps):
    pipe = _fresh_pipe(instance, 'static_new', **params)
    assert pipe.sync(steps[0][0])[0] is True
    ### Only the failure and the unchanged rows are shared: v4's message is a traceback text.
    assert pipe.sync(steps[1][0])[0] is False
    return _docs(pipe)


def test_a_static_pipe_refuses_new_columns(instance, native_calls):
    params = {'columns': {'datetime': 'dt'}, 'static': True}
    steps = [
        ([{'dt': START, 'v': 1}], {}),
        ([{'dt': START + timedelta(days=1), 'v': 2, 'w': 'new'}], {}),
    ]
    expected = oracle.expected()
    actual = _run(instance, 'static_new', params, steps[:1])
    assert actual[0][0] == expected[0][0]
    expected_rows = oracle.expected()
    assert _static_rows(instance, params, steps) == expected_rows


def _sync_none(instance):
    pipe = _fresh_pipe(instance, 'none_data', columns=COLUMNS)
    return tuple(pipe.sync(None))


def test_none_instead_of_data_is_refused_like_v4(instance, native_calls):
    expected = oracle.expected()
    actual = _sync_none(instance)
    assert (actual[0], _untimed(actual[1])) == (expected[0], _untimed(expected[1]))
    assert actual[0] is False


def _temporary_outcome(instance):
    pipe = mrsm.Pipe(
        'w13h', 'temporary_pipe', instance=instance, temporary=True, columns=COLUMNS,
    )
    pipe.drop()
    result = pipe.sync(_rows(3))
    again = pipe.sync(_rows(3))
    outcome = (
        tuple(result)[0],
        tuple(again),
        _docs(pipe),
        mrsm.Pipe('w13h', 'temporary_pipe', instance=instance).id,
    )
    pipe.drop()
    return outcome


def test_temporary_pipes_are_never_registered(instance, native_calls):
    expected = oracle.expected()
    actual = _temporary_outcome(instance)
    assert actual == expected
    assert actual[3] is None


def _references_outcome(instance):
    base_params = {'columns': COLUMNS, 'dtypes': {'val': 'float', 'name': 'str'}}
    base = _fresh_pipe(instance, 'ref_base', **copy.deepcopy(base_params))
    assert base.register()[0]
    referenced = _fresh_pipe(instance, 'ref_child', reference='w13h:ref_base')
    assert referenced.register()[0]
    first = tuple(referenced.sync(_rows(4)))
    second = tuple(referenced.sync(_rows(6, offset=2)))
    templated = _fresh_pipe(
        instance, 'ref_templated',
        columns=COLUMNS,
        tags=["{{ self.parameters['columns']['id'] }}"],
    )
    third = tuple(templated.sync(_rows(3)))
    return (first, second, _docs(referenced), third, _docs(templated))


def test_references_and_templates_resolve_in_the_native_flow(instance, native_calls):
    expected = oracle.expected()
    assert _references_outcome(instance) == expected


SHAPES = {
    'text': 'id:1,val:2.5\nid:2,val:3.5\n',
    'list_of_rows': [[1, 'a'], [2, 'b']],
    'list_of_scalars': [1, 2, 3],
    'scalar_broadcast': {'id': [1, 2, 3], 'tag': 'x'},
    'integer_keys': {1: [1, 2], 2: ['a', 'b']},
}


@pytest.mark.parametrize('shape', sorted(SHAPES), ids=sorted(SHAPES))
def test_other_data_shapes_match_v4(instance, native_calls, shape):
    steps = [(SHAPES[shape], {})]
    expected = oracle.expected()
    handled = native_calls.handled
    actual = _run(instance, f'shape_{shape}', {}, steps)
    assert native_calls.handled - handled == 1, native_calls.declined
    assert actual[0][0][0] == expected[0][0][0]
    assert actual[0][1]['docs'] == expected[0][1]['docs']


def test_a_tuple_of_documents_is_rows_like_pandas(instance, native_calls):
    # PARITY: v4 takes a tuple for a chunk generator and raises `TypeError: 'tuple' object is not an
    # iterator`; pandas (and the native path) read it as rows.
    as_tuple = _fresh_pipe(instance, 'tuple_docs', columns=COLUMNS)
    as_list = _fresh_pipe(instance, 'list_docs', columns=COLUMNS)
    assert tuple(as_tuple.sync(tuple(_rows(3))))[0] is True
    assert tuple(as_list.sync(list(_rows(3))))[0] is True
    assert _docs(as_tuple) == _docs(as_list)


def test_generators_sync_chunk_by_chunk_like_v4(instance, native_calls):
    params = {'columns': COLUMNS, 'dtypes': {'val': 'float', 'name': 'str'}}

    def chunks():
        for offset in (0, 3, 6):
            yield _rows(3, offset=offset)

    def outcome():
        pipe = _fresh_pipe(instance, 'generator', **copy.deepcopy(params))
        result = pipe.sync(chunks())
        empty = pipe.sync(iter(()))
        return (result[0], tuple(empty), _docs(pipe))

    expected = oracle.expected()
    actual = outcome()
    assert actual[0] == expected[0]
    assert actual[1] == expected[1]
    assert actual[2] == expected[2]


def test_dask_data_is_refused_with_the_migration_guide(instance):
    pipe = _fresh_pipe(instance, 'dask', columns=COLUMNS)

    ### The refusal is by type name, so it needs no Dask installed (no extra provides it).
    class _DaskLikeFrame:
        __module__ = 'dask.dataframe.dask_expr._collection'

    with pytest.raises(TypeError, match='migrating-to-v5'):
        pipe.sync(_DaskLikeFrame())
    dd = pytest.importorskip('dask.dataframe')
    pd = pytest.importorskip('pandas')
    with pytest.raises(TypeError, match='migrating-to-v5'):
        pipe.sync(dd.from_pandas(pd.DataFrame(_rows(3)), npartitions=1))


def test_pandas_and_polars_frames(instance, native_calls):
    pd = pytest.importorskip('pandas')
    params = {'columns': COLUMNS, 'dtypes': {'val': 'float'}}
    frame = pd.DataFrame(_rows(5))
    frame2 = pd.DataFrame(_rows(5, offset=3))
    expected = oracle.expected()
    pipe = _fresh_pipe(instance, 'pandas_frames', **params)
    before = native_calls.handled
    for df, (exp_tuple, exp_docs) in zip((frame, frame2), expected):
        before_df = df.copy()
        result = tuple(pipe.sync(df))
        assert result == exp_tuple
        assert _docs(pipe) == exp_docs
        pd.testing.assert_frame_equal(df, before_df)
    assert native_calls.handled - before == 2

    pl = pytest.importorskip('polars')
    exp = oracle.expected()
    pipe = _fresh_pipe(instance, 'polars_frames', **params)
    got = (tuple(pipe.sync(pl.DataFrame(_rows(5)))), _docs(pipe))
    assert got == exp


def test_construct_register_sync_and_read_docs_need_no_sqlalchemy_or_dataframes(tmp_path):
    """
    A fresh interpreter constructs the pipe, registers it, syncs documents and
    reads them back without importing SQLAlchemy, pandas or Polars.
    """
    code = '''
import os, sys
### Importing any of these (which the SQL, dataframe and typing helpers do) fails loudly.
BLOCKED = ('sqlalchemy', 'pandas', 'polars', 'numpy', 'pyarrow', 'geopandas', 'dask')
for name in BLOCKED:
    sys.modules[name] = None
import meerschaum as mrsm
from datetime import datetime, timezone
conn = mrsm.get_connector('sql', 'w13h_lean', flavor='sqlite', database=os.environ['W13H_DB'])
pipe = mrsm.Pipe('w13h', 'lean', instance=conn, columns={'datetime': 'dt', 'id': 'id'})
assert pipe.register()[0]
dt = datetime(2026, 1, 1, tzinfo=timezone.utc)
result = pipe.sync([{'dt': dt, 'id': 1, 'v': 'a'}, {'dt': dt, 'id': 2, 'v': 'b'}])
assert result[0], result
assert result.inserted == 2, result.inserted
docs = pipe.get_data(as_docs=True)
assert [d['v'] for d in docs] == ['a', 'b'], docs
assert all(sys.modules[name] is None for name in BLOCKED), 'a blocked package was imported'
assert not any(m.startswith('sqlalchemy.') for m in sys.modules)
assert '_engine' not in conn.__dict__, 'the SQLAlchemy engine was created'
print('LEAN_OK')
'''
    env = {
        key: value for key, value in os.environ.items() if not key.startswith('MRSM_')
    }
    env.update({
        'MRSM_ROOT_DIR': str(tmp_path / 'root'),
        'MRSM_PLUGINS_DIR': str(tmp_path / 'plugins'),
        'MRSM_NO_AUTO_INSTALL': '1',
        'W13H_DB': str(tmp_path / 'lean.db'),
        'PYTHONPATH': os.getcwd(),
    })
    (tmp_path / 'plugins').mkdir()
    (tmp_path / 'root').mkdir()
    completed = subprocess.run(
        [sys.executable, '-c', code], env=env, capture_output=True, text=True, timeout=180,
    )
    assert 'LEAN_OK' in completed.stdout, completed.stdout + completed.stderr


def test_changed_intervals_are_filled(instance, native_calls):
    pipe = _source_pipe(instance, 'w13h', 'w15l_intervals', columns=COLUMNS)
    first = pipe.sync(_rows(4))
    assert first.changed_intervals, first.to_dict()
    ((begin, end),) = first.changed_intervals
    assert begin <= START < end
    again = pipe.sync(_rows(4))
    assert again.changed_intervals == []
    nothing = pipe.sync([])
    assert not nothing.changed_intervals
    ### Rows spread over several chunk intervals report one interval per run of cells.
    wide = _source_pipe(
        instance, 'w13h', 'w15l_intervals_wide',
        columns=COLUMNS, parameters={'verify': {'chunk_minutes': 60}},
    )
    result = wide.sync(_rows(3, offset=0) + _rows(3, offset=10))
    assert len(result.changed_intervals) == 2
    assert result.changed_intervals[0][1] <= result.changed_intervals[1][0]


def test_syncresult_is_public():
    assert mrsm.SyncResult.__name__ == 'SyncResult'
    result = mrsm.SyncResult(True, 'ok', inserted=1)
    assert tuple(result) == (True, 'ok')
    assert result.inserted == 1


def test_mrsm_symlinks_follow_the_live_config(instance, native_calls):
    """
    A change to the live config dictionary (what `set_config()` / `get_config()` edit) is seen
    by the native sync: the `id` column of the pipe is
    `MRSM{w15l_live:idcol}`, and changing the configured column between two syncs changes the
    key the rows are matched on (v4 resolves the symlink on every `pipe.parameters` read).
    """
    import meerschaum.config as mrsm_config
    rows = [
        {'dt': START, 'id': 1, 'tag': 'a'},
        {'dt': START, 'id': 2, 'tag': 'a'},
    ]
    def outcome():
        seen = []
        for column in ('id', 'tag'):
            mrsm_config.config['w15l_live'] = {'idcol': column}
            pipe = _fresh_pipe(
                instance, f'live_{column}',
                columns={'datetime': 'dt', 'id': 'MRSM{w15l_live:idcol}'},
            )
            results = tuple(tuple(pipe.sync([copy.deepcopy(row)])) for row in rows)
            seen.append((results, len(_docs(pipe))))
        mrsm_config.config.pop('w15l_live', None)
        return seen

    expected = oracle.expected()
    actual = outcome()
    assert actual == expected
    ### Matched on `id` the two rows are two rows; matched on `tag` they are one.
    assert [count for _, count in actual] == [2, 1]


def test_arrow_tables_sync_natively_and_other_types_are_refused(instance, native_calls):
    pa = pytest.importorskip('pyarrow')
    rows = _rows(5)
    table = pa.Table.from_pylist(rows)
    batch = pa.RecordBatch.from_pylist(rows)
    params = {'columns': COLUMNS, 'dtypes': {'val': 'float', 'name': 'str'}}
    expected = _fresh_pipe(instance, 'arrow_list', **params)
    assert expected.sync(copy.deepcopy(rows))[0]
    for name, data in (('arrow_table', table), ('arrow_batch', batch)):
        pipe = _fresh_pipe(instance, name, **params)
        assert pipe.sync(data)[0], name
        assert [d['id'] for d in _docs(pipe)] == [d['id'] for d in _docs(expected)]
        assert [d['val'] for d in _docs(pipe)] == [d['val'] for d in _docs(expected)]
    assert native_calls.handled >= 3
    pipe = _fresh_pipe(instance, 'bad_type', **params)
    with pytest.raises(TypeError, match='list of dictionaries'):
        pipe.sync(object())
    with pytest.raises(TypeError, match='list of dictionaries'):
        pipe.sync(iter([object()]))


def test_the_accepted_data_helper_is_shared():
    from meerschaum.core.Pipe._sync import (
        ACCEPTED_DATA_TYPES, is_accepted_data, unsupported_data_error,
    )
    for value in ([], (), {}, 'a:1', iter([{'a': 1}])):
        assert is_accepted_data(value)
    assert not is_accepted_data(object())
    error = unsupported_data_error(object(), 'enforce dtypes')
    assert isinstance(error, TypeError)
    assert ACCEPTED_DATA_TYPES in str(error) and 'enforce dtypes' in str(error)
