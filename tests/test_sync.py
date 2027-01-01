"""Pipe registration, schema changes, input shapes and sync results across instances."""

import sys
import warnings
from datetime import datetime, timedelta

import pytest

import meerschaum as mrsm
from meerschaum import Pipe
from meerschaum.actions import actions

from tests import debug
from tests.connectors import conns, get_flavors


@pytest.mark.parametrize("flavor", get_flavors())
def test_register_and_delete(flavor: str):
    """
    Verify user registration and deletion.
    """
    conn = conns[flavor]
    pipe = mrsm.Pipe('test', 'register', 'delete', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe('test', 'register', 'delete', instance=conn)
    params = pipe.parameters.copy()
    assert params is not None
    pipe.delete()
    pipe.parameters = params
    assert pipe.parameters is not None
    success, msg = pipe.register(debug=debug)
    assert success, msg
    assert pipe.get_id(debug=debug) is not None
    success, msg = pipe.delete(debug=debug)
    assert success, msg
    pipe.parameters = params
    success, msg = pipe.register(debug=debug)
    assert success, msg
    assert pipe.parameters is not None


@pytest.mark.parametrize("flavor", get_flavors())
def test_drop_and_sync(flavor: str):
    """
    Verify dropping and resyncing pipes.
    """
    conn = conns[flavor]
    pipe = mrsm.Pipe('test', 'drop_sync', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'drop_sync',
        instance=conn,
        columns=['datetime', 'id'],
    )
    assert pipe.exists(debug=debug) is False
    assert pipe.columns is not None
    now1 = datetime(2021, 1, 1, 12, 0)
    data = {'datetime': [now1], 'id' : [1], 'val': [1]}
    success, msg = pipe.sync(data, debug=debug)
    assert success, msg
    assert pipe.exists(debug=debug)
    now2 = datetime(2021, 1, 1, 12, 1)
    data = {'datetime': [now2], 'id' : [1], 'val': [1]}
    success, msg = pipe.sync(data, debug=debug)
    assert success, msg
    assert pipe.exists(debug=debug)
    data = pipe.get_data(debug=debug)
    assert data is not None
    assert len(data) == 2


@pytest.mark.parametrize("flavor", get_flavors())
def test_drop_and_sync_duplicate(flavor: str):
    """
    Verify dropping a table and syncing duplicate rows are filtered out.
    """
    conn = conns[flavor]
    pipe = mrsm.Pipe('test', 'drop_sync', 'duplicate', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'drop_sync', 'duplicate',
        instance=conn,
        columns=['datetime', 'id'],
    )

    now1 = datetime(2021, 1, 1, 12, 0)
    data = {'datetime': [now1], 'id': [1], 'val': [1]}
    success, msg = pipe.sync(data, debug=debug)
    assert success, msg
    data = pipe.get_data(debug=debug)
    assert len(data) == 1

    now1 = datetime(2021, 1, 1, 12, 0)
    data = {'datetime': [now1], 'id': [1], 'val': [1]}
    success, msg = pipe.sync(data, debug=debug)
    assert success, msg
    data = pipe.get_data(debug=debug)
    assert len(data) == 1


@pytest.mark.parametrize("flavor", get_flavors())
def test_sync_engine(flavor: str):
    """
    Test that we can sync a test pipe via the `sync pipes` action.
    """
    ### Weird concurrency issues with our tests.
    if flavor == 'duckdb':
        return
    conn = conns[flavor]
    pipe = mrsm.Pipe('plugin:stress', 'test', 'engine', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'plugin:stress', 'test', 'engine',
        instance=conn,
        columns=['datetime', 'id'],
    )
    success, msg = pipe.register()
    assert success, msg
    mrsm_instance = str(pipe.instance_connector)
    success, msg = actions['sync'](
        ['pipes'],
        connector_keys=[pipe.connector_keys],
        metric_keys=[pipe.metric_key],
        location_keys=[pipe.location_key],
        mrsm_instance=mrsm_instance,
    )
    assert success, msg


@pytest.mark.parametrize("flavor", get_flavors())
def test_target_mutable(flavor: str):
    pytest.importorskip('sqlalchemy')
    conn = conns[flavor]
    if conn.type != 'sql':
        return
    target = 'FooBar!'
    pipe = Pipe('target', 'mutable', target=target, instance=conn)
    pipe.delete()
    pipe = Pipe('target', 'mutable', target=target, instance=conn, columns={'datetime': 'dt', 'id': 'id'})
    success, msg = pipe.sync(
        {'dt': [datetime(2022, 6, 8)], 'id': [1], 'vl': [10]},
        debug=debug,
    )
    df = conn.read(target)
    assert len(df) == 1
    success, msg = pipe.sync(
        {'dt': [datetime(2022, 6, 8)], 'id': [1], 'vl': [10]},
        debug=debug,
    )
    df = conn.read(target)
    assert len(df) == 1
    success, msg = pipe.sync(
        {'dt': [datetime(2022, 6, 8)], 'id': [1], 'vl': [100]},
        debug=debug,
    )
    df = conn.read(target)
    assert len(df) == 1
    pipe.drop()
    result = conn.read(target, silent=True)
    assert result is None


@pytest.mark.parametrize("flavor", get_flavors())
@pytest.mark.smoke
def test_sync_new_columns(flavor: str):
    """
    Test that new columns are added.
    """
    conn = conns[flavor]
    pipe = Pipe('new', 'cols', columns={'datetime': 'dt', 'id': 'id'}, instance=conn)
    pipe.delete(debug=debug)
    pipe = Pipe('new', 'cols', columns={'datetime': 'dt', 'id': 'id'}, instance=conn)
    docs = [
        {'dt': '2022-01-01', 'id': 1, 'a': 10},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg

    df = pipe.get_data(debug=debug)
    assert df is not None
    assert len(df.columns) == 3

    docs = [
        {'dt': '2022-01-01', 'id': 1, 'b': 20},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg

    df = pipe.get_data(debug=debug)
    assert df is not None
    assert len(df.columns) == 4
    assert len(df) == 1


def test_temporary_pipes(tmp_path):
    """
    Verify that `temporary=True` will not create instance tables.
    """
    pytest.importorskip('sqlalchemy')
    from meerschaum.utils.sql import table_exists
    conn = mrsm.get_connector('sql', 'temporary_pipes', flavor='sqlite', database=str(tmp_path / 'temporary.db'))
    pipe = Pipe('foo', 'bar', instance=conn, temporary=True, columns={'id': 'id'})
    _ = pipe.parameters
    _ = pipe.id
    _ = pipe.get_rowcount(debug=debug)
    success, msg = pipe.sync([{'id': 1, 'a': 2}], debug=debug)
    assert success, msg
    success, msg = pipe.sync([{'id': 2, 'b': 3}], debug=debug)
    assert success, msg
    success, msg = pipe.sync(
        [
            {'id': 1, 'b': 4},
            {'id': 2, 'a': 5},
        ],
        debug=debug,
    )
    success, msg = pipe.delete(debug=debug)
    assert (not success), msg
    assert pipe.get_rowcount(debug=debug) == 2
    assert not table_exists('pipes', conn, debug=debug)
    assert not table_exists('users', conn, debug=debug)
    assert not table_exists('plugins', conn, debug=debug)


@pytest.mark.parametrize("flavor", get_flavors())
@pytest.mark.database_independent
def test_sync_generators(flavor: str):
    """
    Verify that we are able to sync generators of chunks.
    """
    conn = conns[flavor]
    pipe = Pipe(
        'test_generators', 'foo',
        instance=conn,
        columns={'datetime': 'dt'},
    )
    pipe.delete()
    start_time = datetime(2023, 1, 1)
    num_docs = 3
    generator = ([{'dt': start_time + timedelta(days=i)}] for i in range(num_docs))
    success, msg = pipe.sync(generator, debug=debug)
    assert success, msg
    rowcount = pipe.get_rowcount()
    assert rowcount == num_docs


@pytest.mark.parametrize("flavor", get_flavors())
def test_add_new_columns(flavor: str):
    """
    Verify that we are able to add new columns dynamically.
    """
    conn = conns[flavor]
    pipe = Pipe('test_add', 'columns', instance=conn)
    pipe.delete()
    pipe = Pipe(
        'test_add', 'columns',
        instance=conn,
        columns={'datetime': 'dt'},
    )

    docs = [{'dt': '2023-01-01', 'a': 1}]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    docs = [{'dt': '2023-01-01', 'b': 'foo', 'c': 12.3, 'd': {'e': 5}}]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    assert len(pipe.dtypes) == 5
    df = pipe.get_data()
    assert len(df) == 1
    assert 'dt' in df.columns
    assert 'a' in df.columns
    assert 'b' in df.columns
    assert 'c' in df.columns
    assert 'd' in df.columns
    assert 'e' in df['d'][0]


@pytest.mark.parametrize("flavor", get_flavors())
def test_get_data_iterator(flavor: str):
    """
    Test the new `as_iterator` flag in `Pipe.get_data()`.
    """
    from meerschaum.utils.packages import import_pandas
    pd = import_pandas()
    conn = conns[flavor]
    pipe = mrsm.Pipe('test', 'get_data_iterator', 'foo', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'get_data_iterator', 'foo',
        instance=conn,
        columns={'datetime': 'id'},
        dtypes={'id': 'Int64'},
    )
    docs = [{'id': i, 'color': ('a' if i % 2 == 0 else 'b')} for i in range(7)]
    success, message = pipe.sync(docs, debug=debug)
    assert success, message
    gen = pipe.get_data(
        begin=1,
        end=6,
        as_iterator=True,
        chunk_interval=2,
        debug=debug,
    )
    chunks = [chunk for chunk in gen]
    assert len(chunks) == 3
    assert len(chunks[2]) == 1

    gen = pipe.get_data(
        params={'color': 'a'},
        as_iterator=True,
        chunk_interval=3,
        debug=debug,
    )
    chunks = [chunk for chunk in gen]
    print(chunks)
    for c in chunks:
        print(c)
    df = pd.concat(chunks)
    assert list(df['id']) == [0, 2, 4, 6]


@pytest.mark.parametrize("flavor", get_flavors())
@pytest.mark.database_independent
def test_nested_chunks(flavor: str):
    """
    Sync nested chunk generators.
    """
    conn = conns[flavor]
    pipe = mrsm.Pipe('test', 'chunks', 'nested', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe('test', 'chunks', 'nested', instance=conn)

    num_docs = 3
    docs = [{'a': i} for i in range(num_docs)]
    chunks = ([{'chunk_ix': i, **doc}] for i, doc in enumerate(docs))
    chunks_of_chunks = (
        chunk
        for chunk in chunks
    )
    chunks_of_chunks_of_chunks = (
        g for g in chunks_of_chunks
    )
    success, msg = pipe.sync(chunks_of_chunks_of_chunks, debug=debug)
    from meerschaum.utils.formatting import print_tuple
    print_tuple((success, msg))
    assert success, msg
    df = pipe.get_data()
    assert len(df) == num_docs


@pytest.mark.skipif(sys.version_info < (3, 10), reason="requires python3.10 or higher")
@pytest.mark.parametrize("flavor", get_flavors())
@pytest.mark.database_independent
def test_sync_dask_dataframe(flavor: str):
    """
    Dask DataFrames are rejected with a pointer to the migration guide (D20).
    """
    conn = conns[flavor]
    pipe = mrsm.Pipe('dask', 'demo', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'dask', 'demo',
        columns={'datetime': 'dt'},
        dtypes={'dt': 'datetime'},
        instance=conn,
    )
    pipe.sync([
        {'dt': '2023-01-01', 'id': 1},
        {'dt': '2023-01-02', 'id': 2},
        {'dt': '2023-01-03', 'id': 3},
    ])
    ### D20: Dask is removed in 5.0; reading and syncing Dask name the migration guide.
    with pytest.raises(TypeError, match='migrating-to-v5'):
        pipe.get_data(as_dask=True, debug=debug)
    ### The refusal is by type name, so it needs no Dask installed (no extra provides it).
    class _DaskLikeFrame:
        __module__ = 'dask.dataframe.dask_expr._collection'

    with pytest.raises(TypeError, match='migrating-to-v5'):
        pipe.sync(_DaskLikeFrame())
    dd = pytest.importorskip('dask.dataframe')
    pd = mrsm.attempt_import('pandas')
    with pytest.raises(TypeError, match='migrating-to-v5'):
        pipe.sync(dd.from_pandas(pd.DataFrame([{'dt': '2023-01-01', 'id': 1}]), npartitions=1))


@pytest.mark.parametrize("flavor", get_flavors())
@pytest.mark.database_independent
def test_sync_polars_dataframe(flavor: str):
    """Sync eager, lazy, and chunked Polars frames and request Polars output."""
    pl = pytest.importorskip('polars')
    pd = mrsm.attempt_import('pandas')
    conn = conns[flavor]
    pipe = mrsm.Pipe(
        'polars', 'demo',
        columns={'datetime': 'dt', 'id': 'id'},
        dtypes={'dt': 'datetime', 'id': 'int', 'payload': 'json'},
        instance=conn,
    )
    pipe.delete()

    success, msg = pipe.sync(pl.DataFrame({
        'dt': ['2023-01-01'], 'id': [1], 'payload': ['{"kind":"dict"}'],
    }))
    assert success, msg
    success, msg = pipe.sync(pl.LazyFrame({
        'dt': ['2023-01-02'], 'id': [2], 'payload': ['["list",null]'],
    }))
    assert success, msg
    success, msg = pipe.sync(iter([
        pl.DataFrame({'dt': ['2023-01-03'], 'id': [3], 'payload': [None]}),
        pl.DataFrame({'dt': ['2023-01-04'], 'id': [4], 'payload': ['{"chunk":true}']}),
    ]))
    assert success, msg

    pd_df = pipe.get_data()
    pl_df = pipe.get_data(as_polars=True)
    assert isinstance(pd_df, pd.DataFrame)
    assert isinstance(pl_df, pl.DataFrame)
    assert pl_df['id'].to_list() == [1, 2, 3, 4]
    assert pd_df['payload'].tolist() == [
        {'kind': 'dict'}, ['list', None], None, {'chunk': True},
    ]
    assert pl_df.schema['payload'].ext_name() == 'arrow.json'
    assert all(
        isinstance(chunk, pl.DataFrame)
        and chunk.schema['payload'].ext_name() == 'arrow.json'
        for chunk in pipe.get_data(
            as_polars=True,
            as_iterator=True,
            chunk_interval=1440,
        )
    )
    with pytest.raises(ValueError):
        pipe.get_data(as_polars=True, as_docs=True)
    with pytest.raises(ValueError):
        pipe.get_data(as_polars=True, as_dask=True)


def test_sync_polars_upsert():
    """Polars input preserves the existing SQL upsert contract."""
    pl = pytest.importorskip('polars')
    pipe = mrsm.Pipe(
        'polars', 'upsert',
        columns={'primary': 'id'},
        dtypes={'id': 'int', 'value': 'int'},
        parameters={'upsert': True},
        instance=conns['sqlite'],
    )
    pipe.delete()
    success, msg = pipe.sync(pl.DataFrame({'id': [1, 2], 'value': [10, 20]}))
    assert success, msg
    success, msg = pipe.sync(pl.DataFrame({'id': [1, 3], 'value': [99, 30]}))
    assert success, msg
    assert pipe.get_data().sort_values('id').to_dict(orient='records') == [
        {'id': 1, 'value': 99},
        {'id': 2, 'value': 20},
        {'id': 3, 'value': 30},
    ]


@pytest.mark.parametrize("flavor", get_flavors())
def test_static_schema(flavor: str):
    """
    Test that pipes marked as `static` do not mutate their schemata.
    """
    conn = conns[flavor]
    if conn.type not in ('sql', 'api'):
        return
    pipe = mrsm.Pipe('test', 'static', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'static',
        instance=conn,
        upsert=True,
        static=True,
        columns={
            'datetime': 'dt',
            'primary': 'id',
        },
        dtypes={
            'id': 'uuid',
            'dt': 'datetime64[ns]',
            'num': 'numeric',
            'val': 'float',
            'meta': 'json',
        },
    )
    docs = [
        {
            'dt': '2024-01-01 01:02:03.456789',
            'id': 'e7a57f9b-da26-4c70-bffc-ed27cdd74565',
            'num': '1.23',
            'val': '2.34',
            'meta': '{"a": 1}',
        },
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg

    new_docs = [
        {
            'dt': '2024-01-01 01:02:03.456789',
            'id': '44be2c5a-3d42-4e5f-b118-93a56697ae14',
            'val': 'foo',
            'bar': 1,
        },
    ]

    with warnings.catch_warnings():
        warnings.filterwarnings('ignore')
        try:
            success, msg = pipe.sync(new_docs, debug=debug)
        except Exception as e:
            success, msg = False, str(e)
    assert not success

    cols_types = pipe.get_columns_types(debug=debug)
    assert 'bar' not in cols_types
    assert cols_types['val'].upper() in ('DOUBLE', 'DOUBLE PRECISION', 'FLOAT', 'REAL')
    assert pipe.get_rowcount() == 1


@pytest.mark.parametrize("flavor", get_flavors())
def test_autotime(flavor: str):
    conn = conns[flavor]
    pipe = mrsm.Pipe(
        'test', 'autotime',
        instance=conn,
    )
    pipe.delete()
    dt_col = 'timestamp'
    pipe = mrsm.Pipe(
        'test', 'autotime',
        instance=conn,
        autotime=True,
        static=True,
        null_indices=False,
        enforce=False,
        columns={
            'datetime': dt_col,
            'id': 'id',
        },
        dtypes={
            dt_col: 'int',
        },
    )

    success, msg = pipe.sync([
        {'id': 1, 'val': 100.1},
        {'id': 2, 'val': 200.2},
    ])
    assert success, msg

    df = pipe.get_data()
    assert dt_col in df.columns
    print(df)

    ts_1 = df[dt_col][0]

    success, msg = pipe.sync([
        {'id': 1, 'val': 100.2},
        {'id': 2, 'val': 200.3},
    ], debug=debug)
    assert success, msg

    df = pipe.get_data(debug=debug)

    assert len(df) == 4
    
    dt_vals = set(df[dt_col])
    assert len(dt_vals) == 2

    success, msg = pipe.sync([
        {'id': 1, 'val': 90.1, dt_col: ts_1},
    ])
    assert success, msg

    df = pipe.get_data(params={'id': 1}, debug=debug)
    assert 90.1 in list(df['val'])
    assert len(df) == 2

    success, msg = pipe.sync([
        {'id': 1, 'val': 100.2},
    ])
    assert success, msg

    df = pipe.get_data(params={'id': 1})
    assert len(df) == 3
    print(df)


@pytest.mark.parametrize("flavor", get_flavors())
@pytest.mark.database_independent
def test_sync_names_a_plugin_that_is_not_installed(flavor: str):
    """
    Syncing a pipe whose plugin is not installed says so instead of "No data were fetched".
    """
    conn = conns[flavor]
    pipe = mrsm.Pipe('plugin:_mrsm_test_not_installed', 'unavailable', instance=conn)
    success, msg = pipe.sync(debug=debug)
    assert not success
    assert "does not have a valid connector" in msg
    assert "plugin '_mrsm_test_not_installed' is not installed" in msg
    assert "No data were fetched" not in msg
