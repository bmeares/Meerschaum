"""Native Pipe methods across instance types, including data reads, dtypes and deduplication."""

import copy
import json
import uuid
from datetime import datetime, timedelta

import pytest

import meerschaum as mrsm

from tests import _native_pipe_methods
from tests import _oracle as oracle
from tests._native_pipe_methods import (
    COLUMNS, DTYPES, START, _compare, _fetched, _loaded, _pipe, _rows, _valkey_cleanup,
    _without_dtypes, by_column, families, snapshot,
)

plugin_venvs = _native_pipe_methods.plugin_venvs
postgis_instance = _native_pipe_methods.postgis_instance
instance = _native_pipe_methods.instance
native_calls = _native_pipe_methods.native_calls
kind = _native_pipe_methods.kind
reference_instance = _native_pipe_methods.reference_instance

GET_DATA_CASES = {
    'all': {},
    'select': {'select_columns': ['dt', 'val']},
    'select_string': {'select_columns': 'val'},
    'select_star': {'select_columns': '*'},
    'omit': {'omit_columns': ['name']},
    'select_and_omit': {'select_columns': ['dt', 'id', 'val'], 'omit_columns': ['val']},
    'begin': {'begin': START + timedelta(hours=4)},
    'end': {'end': START + timedelta(hours=7)},
    'begin_end': {'begin': START + timedelta(hours=2), 'end': START + timedelta(hours=9)},
    'params': {'params': {'id': 1}},
    'params_list': {'params': {'id': [0, 2]}},
    'params_negated': {'params': {'id': '_1'}},
    'limit': {'limit': 5},
    'desc': {'order': 'desc'},
    'desc_limit': {'order': 'desc', 'limit': 3},
    'missing_column': {'select_columns': ['dt', 'nope']},
    'add_missing_columns': {'add_missing_columns': True, 'select_columns': ['dt', 'id']},
    'docs': {'as_docs': True},
    'docs_limit': {'as_docs': True, 'limit': 4, 'order': 'desc'},
    'docs_select': {'as_docs': True, 'select_columns': ['dt', 'val']},
}


def _without_snapshot_columns(value, omitted):
    """Remove a known v4 omission bug from the expected snapshot only."""
    keep = [i for i, name in enumerate(value['cols']) if name not in omitted]
    return {
        **value,
        'cols': [value['cols'][i] for i in keep],
        'dtypes': [value['dtypes'][i] for i in keep],
        'rows': [{key: cell for key, cell in row.items() if key not in omitted}
                 for row in value['rows']],
    }


@pytest.mark.parametrize('case', sorted(GET_DATA_CASES))
def test_get_data(case, kind, instance, native_calls):
    kwargs = GET_DATA_CASES[case]
    if kind == 'valkey' and (
        'end' in kwargs
        or kwargs.get('as_docs')
    ):
        pytest.skip(
            "Valkey's `end` is inclusive (ZRANGEBYSCORE) and its documents are raw, unsorted "
            "and unlimited, as in v4: not comparable with SQLite"
        )
    _compare(
        kind, instance,
        lambda pipe: pipe.get_data(**copy.deepcopy(kwargs)),
        native_calls, 'pipe_get_data',
        expected_transform=(
            (lambda value: _without_snapshot_columns(value, {'val'}))
            if case == 'select_and_omit' else None
        ),
    )


def test_get_data_without_an_order_keeps_every_row(
    kind, instance, native_calls,
):
    if kind == 'valkey':
        pytest.skip("Valkey's documents are raw: see `test_get_data`")
    """`order=None` does not sort: the same rows come back (in the instance's order)."""
    _compare(
        kind, instance,
        lambda pipe: sorted(pipe.get_data(order=None, as_docs=True), key=lambda d: d['dt']),
        native_calls, 'pipe_get_data',
    )


def test_get_data_of_a_missing_pipe(kind, instance, native_calls):
    pipe = _pipe(instance)
    assert pipe.get_data() is None
    assert pipe.get_data(as_docs=True) == []
    assert list(pipe.get_data(as_iterator=True)) == []
    assert native_calls.handled['pipe_get_data'] >= 2


def test_get_data_as_polars(kind, instance, native_calls):
    polars = pytest.importorskip('polars')
    _compare(
        kind, instance,
        lambda pipe: pipe.get_data(as_polars=True, select_columns=['dt', 'id', 'val']),
        native_calls, 'pipe_get_data',
    )


@pytest.mark.parametrize('case', ['small_chunks', 'one_chunk', 'bounded'])
def test_get_data_as_iterator(case, kind, instance, native_calls):
    if kind == 'valkey' and case == 'bounded':
        pytest.skip("Valkey's `end` is inclusive")
    kwargs = {
        'small_chunks': {'chunk_interval': timedelta(hours=5)},
        'one_chunk': {'chunk_interval': timedelta(days=30)},
        'bounded': {
            'chunk_interval': timedelta(hours=4),
            'begin': START + timedelta(hours=3),
            'end': START + timedelta(hours=10),
        },
    }[case]
    ### The iterator's chunks (the binding returns the iterator itself).
    pipe = _loaded(instance)
    try:
        expected = oracle.expected()
        if kind == 'valkey':
            expected = by_column(expected)
        before = native_calls.handled.get('pipe_get_data_chunks', 0)
        actual = snapshot(list(pipe.get_data(as_iterator=True, **kwargs)))
        if kind == 'valkey':
            actual = by_column(actual)
            _without_dtypes(actual)
            _without_dtypes(expected)
        assert native_calls.handled.get('pipe_get_data_chunks', 0) > before
        assert actual == expected
        if case == 'small_chunks':
            assert len(actual) > 1
    finally:
        pipe.delete()


def test_get_data_as_docs_iterator(kind, instance, native_calls):
    pipe = _loaded(instance)
    try:
        chunks = list(pipe.get_data(as_iterator=True, as_docs=True, chunk_interval=timedelta(hours=5)))
        assert all(isinstance(chunk, list) for chunk in chunks)
        assert sum(len(chunk) for chunk in chunks) == 12
    finally:
        pipe.delete()


@pytest.mark.parametrize('case', ['default', 'minutes', 'begin', 'limit', 'params'])
def test_get_backtrack_data(case, kind, instance, native_calls):
    kwargs = {
        'default': {},
        'minutes': {'backtrack_minutes': 180},
        'begin': {'begin': START + timedelta(hours=6), 'backtrack_minutes': 120},
        'limit': {'backtrack_minutes': 600, 'limit': 2},
        'params': {'backtrack_minutes': 600, 'params': {'id': 1}},
    }[case]
    _compare(
        kind, instance,
        lambda pipe: pipe.get_backtrack_data(**kwargs),
        native_calls, 'pipe_get_backtrack_data',
    )


@pytest.mark.parametrize(
    'kwargs',
    [
        {},
        {'newest': False},
        {'params': {'id': 2}},
        {'round_down': True},
        {'apply_backtrack_interval': True},
        {'newest': False, 'params': {'id': 1}},
    ],
    ids=lambda k: ','.join(f'{a}={b}' for a, b in k.items()) or 'default',
)
def test_get_sync_time(kwargs, kind, instance, native_calls):
    if kind == 'valkey' and 'params' in kwargs:
        pytest.skip("Valkey's `get_sync_time` ignores `params`, as in v4")
    _compare(
        kind, instance,
        lambda pipe: pipe.get_sync_time(**kwargs),
        native_calls, 'pipe_get_sync_time',
    )


def test_get_sync_time_without_a_datetime_axis(kind, instance, native_calls):
    pipe = _pipe(instance, columns={'id': 'id'})
    pipe.delete()
    pipe = _pipe(instance, pipe.metric_key, columns={'id': 'id'})
    assert pipe.sync(_rows(3))[0]
    try:
        assert pipe.get_sync_time() is None
    finally:
        pipe.delete()


@pytest.mark.parametrize(
    'kwargs',
    [
        {},
        {'begin': START + timedelta(hours=3)},
        {'end': START + timedelta(hours=5)},
        {'begin': START + timedelta(hours=2), 'end': START + timedelta(hours=8)},
        {'params': {'id': 0}},
    ],
    ids=lambda k: ','.join(k) or 'all',
)
def test_get_rowcount(kwargs, kind, instance, native_calls):
    if kind == 'valkey' and 'end' in kwargs:
        pytest.skip("Valkey's `end` is inclusive")
    _compare(
        kind, instance,
        lambda pipe: pipe.get_rowcount(**kwargs),
        native_calls, 'pipe_get_rowcount',
    )


def test_get_rowcount_of_a_missing_pipe(kind, instance, native_calls):
    assert _pipe(instance).get_rowcount() == 0


def test_get_backtrack_interval(kind, instance, native_calls):
    pipe = _pipe(instance, parameters={'fetch': {'backtrack_minutes': 90}})

    def run():
        return (
            pipe.get_backtrack_interval(),
            pipe.get_backtrack_interval(check_existing=False),
        )

    v4 = oracle.expected()
    actual = run()
    assert actual == v4
    assert actual[0] == timedelta(minutes=90)
    assert native_calls.handled['pipe_get_backtrack_interval'] >= 2


def test_infer_dtypes(kind, instance, native_calls):
    _compare(
        kind, instance,
        lambda pipe: pipe.infer_dtypes(refresh=True),
        native_calls, 'pipe_infer_dtypes',
        normalize=lambda d: {c: families({'dtypes': [t]})['dtypes'][0] for c, t in d.items()},
    )


def test_infer_dtypes_of_a_missing_pipe(kind, instance, native_calls):
    assert _pipe(instance).infer_dtypes() == {}
    assert native_calls.handled['pipe_infer_dtypes'] == 1


def test_infer_dtypes_persists(kind, instance, native_calls):
    if kind in ('valkey', 'custom'):
        pytest.skip("these instances report no columns types to persist")
    pipe = _pipe(instance)
    pipe.delete()
    pipe = mrsm.Pipe('w15l2', pipe.metric_key, instance=instance, columns=COLUMNS)
    assert pipe.sync(_rows(3))[0]
    try:
        remote = pipe.infer_dtypes(persist=True)
        assert 'val' in remote
        assert 'val' in pipe.parameters['dtypes']
    finally:
        pipe.delete()


ENFORCE_INPUTS = {
    'docs': lambda: [{'dt': '2026-01-01 00:00:00', 'id': '1', 'val': '2.5', 'name': 5}],
    'columns': lambda: {'dt': ['2026-01-01', '2026-01-02'], 'id': [1, 2], 'val': [1, 2.5]},
    'tuple': lambda: ({'dt': datetime(2026, 1, 1), 'id': 3, 'val': 1, 'name': 'a'},),
    'json_text': lambda: '[{"dt": "2026-01-03T00:00:00Z", "id": 4, "val": "7", "name": "b"}]',
    'simple_lines': lambda: 'dt:2026-01-04,id:5,val:1.5\ndt:2026-01-05,id:6,val:2.5',
    'empty_docs': lambda: [],
}


@pytest.mark.parametrize('case', sorted(ENFORCE_INPUTS))
def test_enforce_dtypes_of_raw_data(case, kind, instance, native_calls):
    _compare(
        kind, instance,
        lambda pipe: pipe.enforce_dtypes(ENFORCE_INPUTS[case]()),
        native_calls, 'pipe_enforce_dtypes', normalize=families,
    )


def test_enforce_dtypes_of_frames(kind, instance, native_calls):
    pd = pytest.importorskip('pandas')

    def op(pipe):
        frame = pd.DataFrame(_rows(5))
        frame['val'] = frame['val'].astype(str)
        frame['name'] = frame['name'].astype(object)
        frame['extra'] = ['a', 'b', 'c', 'd', 'e']
        return pipe.enforce_dtypes(frame)

    _compare(kind, instance, op, native_calls, 'pipe_enforce_dtypes')


def test_enforce_dtypes_to_polars(kind, instance, native_calls):
    pytest.importorskip('polars')
    _compare(
        kind, instance,
        lambda pipe: pipe.enforce_dtypes(_rows(4), as_polars=True),
        native_calls, 'pipe_enforce_dtypes',
    )


def test_enforce_dtypes_with_explicit_dtypes(kind, instance, native_calls):
    _compare(
        kind, instance,
        lambda pipe: pipe.enforce_dtypes(_rows(3), dtypes={'id': 'str', 'val': 'int'}),
        native_calls, 'pipe_enforce_dtypes', normalize=families,
    )


def test_enforce_dtypes_of_nothing(kind, instance, native_calls):
    assert _pipe(instance).enforce_dtypes(None) is None


def _by_family(kind):
    """
    The string backends of the unseen and update rows follow pandas' merge against the existing
    rows' backend, which differs for an instance whose frames are Arrow-backed (PARITY.md, the
    `Pipe` methods over an instance); every value, column and dtype family is compared.
    """
    if kind != 'custom':
        return None
    return lambda snap: tuple(families(s) for s in snap)


def _incoming(pipe):
    """Existing rows 3-8, changed rows 6-8, new rows 12-15."""
    rows = _rows(6, offset=3)
    for row in rows[3:]:
        row['val'] = row['val'] + 100.0
    return rows + _rows(4, offset=12)


@pytest.mark.parametrize('flags', [{}, {'include_unchanged_columns': True}, {'date_bound_only': True}])
def test_filter_existing(flags, kind, instance, native_calls):
    pd = pytest.importorskip('pandas')
    _compare(
        kind, instance,
        lambda pipe: pipe.filter_existing(pd.DataFrame(_incoming(pipe)), **flags),
        native_calls, 'pipe_filter_existing', normalize=_by_family(kind),
    )


def test_filter_existing_of_documents(kind, instance, native_calls):
    pytest.importorskip('pandas')
    _compare(
        kind, instance,
        lambda pipe: pipe.filter_existing(_incoming(pipe)),
        native_calls, 'pipe_filter_existing', normalize=_by_family(kind),
    )


def test_filter_existing_with_polars(kind, instance, native_calls):
    pl = pytest.importorskip('polars')
    _compare(
        kind, instance,
        lambda pipe: pipe.filter_existing(pl.DataFrame(_incoming(pipe))),
        native_calls, 'pipe_filter_existing',
    )


def test_filter_existing_of_a_missing_pipe(kind, instance, native_calls):
    pd = pytest.importorskip('pandas')
    pipe = _pipe(instance)
    unseen, update, delta = pipe.filter_existing(pd.DataFrame(_rows(3)))
    assert len(unseen) == 3 and len(update) == 0 and len(delta) == 3


def test_filter_existing_of_nothing(kind, instance, native_calls):
    unseen, update, delta = _pipe(instance).filter_existing(None)
    assert len(unseen) == len(update) == len(delta) == 0


def test_filter_existing_does_not_report_an_unchanged_null_as_changed(
    kind, instance, native_calls,
):
    """
    W15L2-013 (pinned): v4 on PostgreSQL reported a stored row whose nullable `int` is `NULL`
    as changed (the `NULL` read back compared unequal with the incoming `NaN`); the native
    `filter_existing` reports nothing for rows that did not change.
    """
    if kind not in ('sqlite', 'postgis'):
        pytest.skip("a SQL instance: SQLite and PostgreSQL")
    rows = [
        {'dt': START + timedelta(hours=i), 'id': i, 'n': None if i % 2 else i}
        for i in range(6)
    ]
    pipe = _pipe(instance, parameters={'dtypes': {'n': 'int'}})
    pipe.delete()
    pipe = _pipe(instance, pipe.metric_key, parameters={'dtypes': {'n': 'int'}})
    success, message = pipe.sync(rows)
    assert success, message
    unseen, update, delta = pipe.filter_existing(rows)
    assert (len(unseen), len(update), len(delta)) == (0, 0, 0)
    pipe.delete()


DUPLICATED = [
    {'dt': '2023-01-01 00:00:00', 'id': 1},
    {'dt': '2023-01-01 00:00:00', 'id': 1},
    {'dt': '2023-01-02 00:00:00', 'id': 2},
    {'dt': '2023-01-02 00:00:00', 'id': 2},
    {'dt': '2023-01-02 00:00:00', 'id': 2},
    {'dt': '2023-01-03 00:00:00', 'id': 3},
    {'dt': '2023-01-03 00:00:00', 'id': 4},
]


def _duplicated_pipe(instance, kind):
    """A pipe whose table holds `DUPLICATED` (SQL: written around the sync; custom: appended)."""
    from meerschaum.utils.dataframe import parse_df_datetimes
    pipe = mrsm.Pipe('w15l2', 'x' + uuid.uuid4().hex[:8], instance=instance, columns=COLUMNS)
    df = parse_df_datetimes(DUPLICATED, strip_timezone=False)
    if kind == 'custom':
        assert pipe.register()[0]
        assert instance.sync_pipe(pipe, df)[0]
    else:
        instance.to_sql(df, pipe.target)
    return pipe


@pytest.mark.parametrize('use_instance_method', [True, False])
def test_deduplicate(use_instance_method, kind, instance, native_calls):
    """
    Duplicated rows are removed: by the SQL instance's own implementation, by the generic chunk
    loop (any instance, or `_use_instance_method=False`; the custom connector's `sync_pipe`
    appends every row it is given).
    """
    pytest.importorskip('sqlalchemy')
    if kind == 'valkey':
        pytest.skip("Valkey keys rows by index, so it holds no duplicates")

    def run():
        pipe = _duplicated_pipe(instance, kind)
        before = pipe.get_rowcount()
        success, message = pipe.deduplicate(_use_instance_method=use_instance_method)
        outcome = (
            success,
            before,
            pipe.get_rowcount(),
            snapshot(pipe.get_data()),
        )
        pipe.delete()
        return outcome

    v4 = oracle.expected()
    actual = run()
    assert actual == v4
    assert actual[0] is True
    assert actual[2] == len({json.dumps(doc) for doc in DUPLICATED})
    assert native_calls.handled['pipe_deduplicate'] >= 1


def test_deduplicate_without_index_columns(kind, instance, native_calls):
    if kind == 'valkey':
        pytest.skip("Valkey keys rows by index")
    pipe = mrsm.Pipe('w15l2', 'x' + uuid.uuid4().hex[:8], instance=instance)
    success, message = pipe.deduplicate(_use_instance_method=False)
    assert not success


def test_fetch_from_a_sql_source(kind, instance, reference_instance, native_calls, tmp_path):
    """`Pipe.fetch()` reads the source's newest rows through the source's definition."""
    pytest.importorskip('pandas')
    if kind == 'valkey':
        pytest.skip("the fetch does not depend on the instance")
    source = reference_instance
    source_pipe = _loaded(source, n=8, label='fetch_source')
    try:
        definition = f'SELECT * FROM {source_pipe.target}'

        def make():
            return mrsm.Pipe(
                str(source), 'w15l2_fetch', instance=instance, columns=COLUMNS,
                dtypes=DTYPES, parameters={'fetch': {'definition': definition}},
            )

        def run():
            make().delete()
            pipe = make()
            first = _fetched(pipe.fetch())
            assert pipe.sync()[0]
            second = _fetched(pipe.fetch())
            pipe.delete()
            return (first, second)

        v4 = oracle.expected()
        actual = run()
        assert actual == v4
        assert native_calls.handled.get('pipe_fetch', 0) >= 1
    finally:
        source_pipe.delete()


def test_fetch_of_a_connector_without_fetch(kind, instance, native_calls):
    pipe = _pipe(instance)
    assert pipe.fetch() is None


def test_valkey_cleanup(kind):
    if kind != 'valkey':
        pytest.skip("Valkey only")
    _valkey_cleanup('w15l2*')
    _valkey_cleanup('mrsm_pipe:w15l2:*')


def test_unsupported_input_is_a_type_error_naming_the_accepted_types(
    kind, instance, native_calls,
):
    if kind == 'valkey':
        pytest.skip("same boundary on every instance")
    pipe = _pipe(instance)
    for call in (pipe.enforce_dtypes, pipe.filter_existing):
        with pytest.raises(TypeError, match='Accepted types'):
            call(object())


def test_arrow_tables_are_accepted(kind, instance, native_calls):
    pa = pytest.importorskip('pyarrow')
    pytest.importorskip('pandas')
    if kind == 'valkey':
        pytest.skip("same boundary on every instance")
    pipe = _loaded(instance)
    try:
        table = pa.Table.from_pylist(_incoming(pipe))
        unseen, update, delta = pipe.filter_existing(table)
        assert (len(unseen), len(update), len(delta)) == (4, 3, 7)
        assert len(pipe.enforce_dtypes(table)) == 10
    finally:
        pipe.delete()


def test_numeric_specials_survive_get_data(kind, instance, native_calls):
    """`Decimal('NaN')` and the infinities are values, not nulls (PostgreSQL `NUMERIC`)."""
    if kind != 'postgis':
        pytest.skip("PostgreSQL only")
    from decimal import Decimal
    values = [Decimal('1.5'), Decimal('NaN'), Decimal('Infinity'), Decimal('-Infinity')]
    pipe = _pipe(instance, parameters={'dtypes': {'n': 'numeric'}})
    pipe.delete()
    pipe = _pipe(instance, pipe.metric_key, parameters={'dtypes': {'n': 'numeric'}})
    assert pipe.sync([
        {'dt': START + timedelta(hours=i), 'id': i, 'val': 0.0, 'name': 'x', 'n': value}
        for i, value in enumerate(values)
    ])[0]
    try:
        docs = sorted(pipe.get_data(as_docs=True), key=lambda d: d['id'])
        ### `Decimal('NaN')` is stored as `NULL` by the sync (the table says `n IS NULL`), so the
        ### documents hold `None` there; the infinities are values.
        assert [repr(d['n']) for d in docs if d['id'] != 1] == [
            repr(v) for i, v in enumerate(values) if i != 1
        ]
        assert docs[1]['n'] is None or docs[1]['n'].is_nan()
        frame = pipe.get_data()
        assert [repr(v) for v in frame.sort_values('id')['n']] == [repr(v) for v in values]
    finally:
        pipe.delete()


SPECIAL_DTYPES = {
    'g': 'geometry[Point, 4326]',
    'gb': 'geometry',
    'n': 'numeric',
    'j': 'json',
    'u': 'uuid',
    'b': 'bytes',
    'i': 'int',
    't': 'datetime',
}


def _special_rows(n, offset=0):
    import shapely
    from decimal import Decimal
    return [
        {
            'dt': START + timedelta(hours=i),
            'id': i,
            'g': shapely.Point(i, i),
            'gb': shapely.Point(-i, i),
            'n': Decimal(str(i)),
            'j': {'a': i},
            'u': uuid.UUID(int=i + 1),
            'b': bytes([i]),
            ### Rows 0-3 (the stored ones) have a value; the new rows 4+ alternate with nulls.
            ### (v4 on PostgreSQL reports a stored row with a null `int` as changed: PARITY W15L2-013.)
            'i': i if (i < 4 or i % 2) else None,
            't': START + timedelta(days=i),
        }
        for i in range(offset, offset + n)
    ]


@pytest.mark.parametrize(
    'operation', ['enforce_dtypes', 'filter_existing', 'filter_geo', 'filter_wkt', 'docs'],
)
def test_special_dtypes_match_python_mode(operation, kind, instance, native_calls):
    """
    Geometry (with and without an SRID, as shapely objects and as WKT text), nullable `int`,
    `numeric`, `json`, `uuid`, `bytes` and timezone-aware datetime columns come back with the same
    values and pandas dtypes the recorded Python mode returned (and, for documents, the same objects) on SQLite and
    PostgreSQL.
    """
    if kind not in ('sqlite', 'postgis'):
        pytest.skip("SQL instances with geometry support")
    pd = pytest.importorskip('pandas')
    pytest.importorskip('shapely')
    gpd = pytest.importorskip('geopandas') if operation == 'filter_geo' else None
    pipe = mrsm.Pipe(
        'w15l2', 'special' + uuid.uuid4().hex[:6], instance=instance,
        columns=COLUMNS, dtypes=SPECIAL_DTYPES,
    )
    pipe.delete()
    pipe = mrsm.Pipe(
        'w15l2', pipe.metric_key, instance=instance, columns=COLUMNS,
        dtypes=SPECIAL_DTYPES,
    )
    assert pipe.sync(_special_rows(4))[0]
    try:
        def call():
            if operation == 'enforce_dtypes':
                return pipe.enforce_dtypes(pd.DataFrame(_special_rows(3)))
            if operation == 'docs':
                return sorted(pipe.get_data(as_docs=True), key=lambda d: d['id'])
            rows = _special_rows(3, 2) + _special_rows(2, 6)
            if operation == 'filter_wkt':
                for row in rows:
                    row['g'], row['gb'] = row['g'].wkt, row['gb'].wkt
            frame = (
                gpd.GeoDataFrame(rows, geometry='g', crs=4326)
                if gpd is not None
                else pd.DataFrame(rows)
            )
            return pipe.filter_existing(frame)

        def describe():
            result = call()
            if operation == 'docs':
                return [
                    (
                        {k: type(v).__name__ for k, v in doc.items() if k != 'dt'},
                        snapshot(doc),
                    )
                    for doc in result
                ]
            return snapshot(result)

        v4 = oracle.expected()
        actual = describe()
        if operation == 'docs':
            ### The same Python objects, type for type (a hex EWKB string stays text).
            assert len(actual) == len(v4)
            for (actual_types, actual_doc), (v4_types, v4_doc) in zip(actual, v4):
                assert actual_types == v4_types
                assert actual_doc == v4_doc
        else:
            assert actual == v4
            ### A frame of WKT text is a GeoDataFrame with a `geometry` column, as in v4.
            if operation == 'filter_wkt':
                assert snapshot(call())[0]['dtypes'][2] == 'geometry'
    finally:
        pipe.delete()


def test_enforce_dtypes_of_a_timezone_aware_frame(
    reference_instance, native_calls,
):
    pd = pytest.importorskip('pandas')
    pipe = _pipe(reference_instance)

    def run():
        frame = pd.DataFrame({
            'dt': pd.to_datetime(['2026-01-01', '2026-01-02'], utc=True).astype('datetime64[ns, UTC]'),
            'id': [1, 2],
        })
        return snapshot(pipe.enforce_dtypes(frame))

    v4 = oracle.expected()
    assert run() == v4


def test_get_data_forwards_its_keywords(kind, instance, native_calls):
    """`begin_add_minutes` and `end_add_minutes` move the bounds of a SQL read, as in v4."""
    if kind not in ('sqlite', 'postgis'):
        pytest.skip("SQL instances read these keywords")
    _compare(
        kind, instance,
        lambda pipe: pipe.get_data(
            begin=START + timedelta(hours=4), begin_add_minutes=-120,
            end=START + timedelta(hours=8), end_add_minutes=60,
        ),
        native_calls, 'pipe_get_data',
    )


def test_a_failed_rust_build_is_an_error_not_a_silent_python_fallback(tmp_path, native_calls):
    """
    A SQL connector whose Rust build failed (the state `SQLConnector._rust_method` leaves: the
    connector marked `False` and the cause kept) has no other implementation: every read raises,
    none runs the v4 SQLAlchemy body and returns rows.
    """
    pd = pytest.importorskip('pandas')
    conn = mrsm.get_connector(
        'sql', 'w15l2_broken_' + uuid.uuid4().hex[:6],
        flavor='sqlite', database=str(tmp_path / 'broken.db'),
    )
    pipe = _loaded(conn, n=4)
    conn.__dict__['_rust_connector'] = False
    conn.__dict__['_rust_error'] = 'forced failure'
    pipe = _pipe(conn, pipe.metric_key)
    calls = {
        'get_data': lambda: pipe.get_data(),
        'get_data_as_docs': lambda: pipe.get_data(as_docs=True),
        'get_backtrack_data': lambda: pipe.get_backtrack_data(),
        'get_sync_time': lambda: pipe.get_sync_time(),
        'get_rowcount': lambda: pipe.get_rowcount(),
        'filter_existing': lambda: pipe.filter_existing(pd.DataFrame(_rows(2))),
        'enforce_dtypes': lambda: pipe.enforce_dtypes(_rows(2)),
        'infer_dtypes': lambda: pipe.infer_dtypes(),
        'fetch': lambda: pipe.fetch(),
        'deduplicate': lambda: pipe.deduplicate(),
    }
    for name, call in calls.items():
        with pytest.raises(RuntimeError, match='no usable Rust driver'):
            call()
            pytest.fail(f"{name} ran the Python body")
