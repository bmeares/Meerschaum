"""Sync with indices, primary keys, null keys and upserts."""

import warnings
from decimal import Decimal

import pytest

import meerschaum as mrsm
from meerschaum import Pipe

from tests import debug
from tests.connectors import conns, get_flavors


@pytest.mark.parametrize("flavor", get_flavors())
def test_id_index_col(flavor: str):
    """
    Verify that the ID column is able to be synced.
    """
    conn = conns[flavor]
    pipe = Pipe('test_id', 'index_col', 'table', instance=conn)
    pipe.delete()
    pipe = Pipe(
        'test_id', 'index_col', 'table',
        instance=conn,
        dtypes={'id': 'Int64'},
        columns={'datetime': 'id'},
    )
    docs = [{'id': i, 'a': i*2, 'b': {'c': i/2}} for i in range(100)]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    df = pipe.get_data(debug=debug)
    synced_docs = df.to_dict(orient='records')
    assert len(df) == len(docs)
    assert synced_docs == docs

    ### Sync the same docs again and verify nothing has changed.
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    df = pipe.get_data(debug=debug)
    synced_docs = df.to_dict(orient='records')
    assert synced_docs == docs

    ### Update the first 10 docs.
    new_docs = [{'id': i, 'a': i*3, 'b': {'c': round(i/3, 2)}} for i in range(10)]
    success, msg = pipe.sync(new_docs, debug=debug)
    small_df = pipe.get_data(end=10, debug=debug)
    assert len(small_df) == len(new_docs)
    small_synced_docs = small_df.to_dict(orient='records')
    assert small_synced_docs == new_docs


@pytest.mark.parametrize("flavor", get_flavors())
def test_sync_null_indices(flavor: str):
    """
    Test that null indices are accounted for.
    """
    conn = conns[flavor]
    pipe = mrsm.Pipe('sync', 'null', 'indices', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'sync', 'null', 'indices',
        instance=conn,
        columns=['a', 'b'],
        mixed_numerics=True,
    )
    docs = [{'a': 1, 'b': 1, 'c': 1}]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    docs = [{'a': None, 'b': 1, 'c': 1}]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    df = pipe.get_data(debug=debug)
    assert len(df) == 2

    docs = [{'a': 1, 'b': None, 'c': 1}]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    df = pipe.get_data(debug=debug)
    assert len(df) == 3

    docs = [{'a': 1, 'b': None, 'c': 1}]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    df = pipe.get_data(debug=debug)
    assert len(df) == 3

    docs = [{'a': None, 'b': None, 'c': 1}]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    df = pipe.get_data(debug=debug)
    assert len(df) == 4

    docs = [{'c': Decimal('2.2')}]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    df = pipe.get_data(debug=debug)
    assert len(df) == 4
    df = pipe.get_data(['c'], params={'a': None, 'b': [None]}, debug=debug)
    assert len(df) == 1
    assert df['c'][0] == Decimal('2.2')


@pytest.mark.parametrize("flavor", get_flavors())
@pytest.mark.smoke
def test_upsert_sync(flavor: str):
    """
    Test that setting `upsert` to `True` is able to sync successfully.
    """
    conn = conns[flavor]
    pipe = Pipe('test', 'upsert', instance=conn)
    pipe.delete()
    pipe = Pipe(
        'test', 'upsert', instance=conn,
        columns={'datetime': 'dt', 'id': 'id'},
        indices={'all': ['dt', 'id']},
        dtypes={'num': 'numeric'},
        parameters={'upsert': True},
    )

    docs = [
        {'dt': '2023-01-01', 'id': 1, 'yes': True, 'num': '1.1'},
        {'dt': '2023-01-02', 'id': 2, 'yes': False, 'num': '2'},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg

    docs = [
        {'dt': '2023-01-02', 'id': 2, 'yes': None, 'num': '2'},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    df = pipe.get_data(params={'id': 2})
    assert 'na' in str(df['yes'][0]).lower()
    assert isinstance(df['num'][0], Decimal)
    assert df['num'][0] == Decimal('2')


@pytest.mark.parametrize("flavor", get_flavors())
def test_upsert_no_value_cols(flavor: str):
    """
    Test that setting `upsert` to `True` is able to sync without value columns.
    """
    conn = conns[flavor]
    pipe = Pipe('test', 'upsert', 'no_vals', instance=conn)
    pipe.delete()
    pipe = Pipe(
        'test', 'upsert', 'no_vals', instance=conn,
        columns={'datetime': 'dt', 'id': 'id'},
        parameters={'upsert': True},
    )

    docs = [
        {'dt': '2023-01-01', 'id': 1},
        {'dt': '2023-01-02', 'id': 2},
        {'dt': '2023-01-03', 'id': 3},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg

    docs = [
        {'dt': '2023-01-03', 'id': 3},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    assert pipe.get_rowcount() == 3


@pytest.mark.filterwarnings("ignore:UNIQUE constraint failed")
@pytest.mark.parametrize("flavor", get_flavors())
def test_primary_key(flavor: str):
    """
    Test that regular primary keys are enforced.
    """
    conn = conns[flavor]
    if conn.type != 'sql':
        return
    pipe = mrsm.Pipe('test_sync', 'primary', 'key', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test_sync', 'primary', 'key',
        instance=conn,
        columns={
            'primary': 'pk',
        },
    )
    with warnings.catch_warnings():
        warnings.filterwarnings('ignore')
        success, msg = pipe.sync([
            {'pk': 1},
            {'pk': 1},
        ], debug=debug)
    assert not success

    pipe.drop()

    success, msg = pipe.sync([{'pk': 1}], debug=debug)
    assert success, msg

    success, msg = pipe.sync([{'pk': 1}], debug=debug)
    assert success

    success, msg = pipe.sync([{'pk': 2}], debug=debug)
    assert success, msg

    assert pipe.get_rowcount(debug=debug) == 2


@pytest.mark.parametrize("flavor", get_flavors())
def test_autoincrement_primary_key(flavor: str):
    """
    Test that explicitly incrementing primary keys behave as expected.
    """
    from meerschaum.utils.sql import SKIP_AUTO_INCREMENT_FLAVORS
    conn = conns[flavor]
    if conn.type != 'sql':
        return
    if conn.flavor in SKIP_AUTO_INCREMENT_FLAVORS:
        return
    pipe = mrsm.Pipe('test_sync', 'primary_key', 'autoincrement', instance=conn)
    pipe.delete()
    id_col = 'My ID'
    pipe = mrsm.Pipe(
        'test_sync', 'primary_key', 'autoincrement',
        instance=conn,
        target="Test Sync Primary Key Autoincrement",
        columns={
            'primary': id_col,
        },
        parameters={
            'autoincrement': True,
        },
        dtypes={id_col: 'int'},
    )
    success, msg = pipe.sync([
        {'color': 'red'},
        {'color': 'blue'},
    ], debug=debug)
    assert success

    df = pipe.get_data([id_col])
    assert list(df[id_col]) == [1, 2]

    success, msg = pipe.sync([{id_col: 1, 'color': 'green'}], debug=debug)
    assert success, msg

    df = pipe.get_data(params={id_col: 1})
    assert df['color'][0] == 'green'

    success, msg = pipe.sync([{id_col: 4, 'shirt_size': 'L'}, {id_col: 5, 'shirt_size': 'M'}], debug=debug)
    assert success

    df = pipe.get_data(['shirt_size'], params={id_col: [4, 5]}, debug=debug)
    assert list(df['shirt_size']) == ['L', 'M']

    success, msg = pipe.sync([{'color': 'purple'}, {'shirt_size': 'S'}], debug=debug)
    assert success, msg

    df = pipe.get_data()
    print(df)
    df = pipe.get_data(['shirt_size'], params={id_col: 7}, debug=debug)
    assert df['shirt_size'][0] == 'S'

    assert pipe.get_rowcount(debug=debug) == 6


@pytest.mark.parametrize("flavor", get_flavors())
def test_autoincrement_primary_key_inferred(flavor: str):
    """
    Test that implicitly incrementing primary keys behave as expected.
    """
    from meerschaum.utils.sql import SKIP_AUTO_INCREMENT_FLAVORS
    conn = conns[flavor]
    if conn.type != 'sql':
        return
    if conn.flavor in SKIP_AUTO_INCREMENT_FLAVORS:
        return

    pipe = mrsm.Pipe('test_sync', 'pk', 'implicit', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test_sync', 'pk', 'implicit',
        instance=conn,
        columns={
            'primary': 'id',
        },
    )
    success, msg = pipe.sync([
        {'color': 'red'},
        {'color': 'blue'},
    ], debug=debug)
    assert success

    df = pipe.get_data(['id'])
    assert list(df['id']) == [1, 2]

    success, msg = pipe.sync([{'id': 1, 'color': 'green'}], debug=debug)
    assert success, msg

    df = pipe.get_data(params={'id': 1})
    assert df['color'][0] == 'green'

    success, msg = pipe.sync([{'id': 4, 'shirt_size': 'L'}, {'id': 5, 'shirt_size': 'M'}], debug=debug)
    assert success

    df = pipe.get_data(['shirt_size'], params={'id': [4, 5]}, debug=debug)
    assert list(df['shirt_size']) == ['L', 'M']

    success, msg = pipe.sync([{'color': 'purple'}], debug=debug)
    assert success, msg

    df = pipe.get_data(['color'], params={'id': 6}, debug=debug)
    assert df['color'][0] == 'purple'

    assert pipe.get_rowcount(debug=debug) == 5


@pytest.mark.parametrize("flavor", get_flavors())
def test_add_primary_key_to_existing(flavor: str):
    """
    Test that a pipe can have a primary key added later.
    """
    conn = conns[flavor]
    if conn.type != 'sql':
        return
    if conn.flavor == 'duckdb':
        return
    pipe = mrsm.Pipe('test_sync', 'primary_key', 'later', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test_sync', 'primary_key', 'later',
        instance=conn,
    )
    success, msg = pipe.sync([
        {'id': 1, 'color': 'red'},
        {'id': 2, 'color': 'blue'},
    ], debug=debug)
    assert success

    df = pipe.get_data(['id'])
    assert list(df['id']) == [1, 2]

    pipe.columns = {'primary': 'id'}
    success = pipe.instance_connector.create_indices(pipe, debug=debug)
    assert success

    success, msg = pipe.sync([{'id': 3, 'color': 'green'}], debug=debug)
    assert success, msg

    columns_indices = pipe.get_columns_indices(debug=debug)
    id_index_types = [
        columns_indices['id'][i]['type']
        for i in range(len(columns_indices['id']))
    ]

    assert 'PRIMARY KEY' in id_index_types
    df = pipe.get_data(params={'id': 3}, debug=debug)
    assert df['color'][0] == 'green'


@pytest.mark.parametrize("flavor", get_flavors())
def test_create_drop_indices(flavor):
    """
    Verify that pipes are able to drop and rebuild indices.
    """
    conn = conns[flavor]
    if conn.type not in ('sql',):
        return
    pipe = mrsm.Pipe('test', 'indices', 'drop', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'indices', 'drop',
        instance=conn,
        columns={'primary': 'Id', 'datetime': 'dt'},
        upsert=True,
        debug=debug,
    )
    docs = [
        {'Id': 1, 'dt': '2025-01-01', 'val': 1.1},
        {'Id': 2, 'dt': '2025-01-02', 'val': 1.2},
    ]
    with warnings.catch_warnings():
        warnings.filterwarnings('ignore')
        success, msg = pipe.sync(docs, debug=debug)
    assert success, msg

    cols_indices = pipe.get_columns_indices(debug=debug) 
    assert len(cols_indices) > 1

    og_cols_indices = cols_indices

    success, msg = pipe.drop_indices(debug=debug)
    assert success, msg

    pipe.indices = {}
    pipe.edit()

    cols_indices = pipe.get_columns_indices(debug=debug) 
    assert len(cols_indices) <= len(og_cols_indices)

    success, msg = pipe.create_indices(debug=debug)
    assert success, msg

    cols_indices = pipe.get_columns_indices(debug=debug) 
    assert len(cols_indices) == len(og_cols_indices)


@pytest.mark.parametrize("flavor", get_flavors())
def test_no_null_indices(flavor):
    """
    Test that setting `null_indices` to `False` syncs as expected.
    """
    conn = conns[flavor]
    if conn.type != 'sql':
        return
    pipe = mrsm.Pipe('test', 'null_indices', 'false', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'null_indices', 'false',
        instance=conn,
        columns={
            'datetime': 'dt',
            'id': 'id',
        },
        null_indices=False,
    )
    docs = [
        {'dt': '2025-01-01', 'id': 1, 'val': 1.1},
        {'dt': '2025-01-01', 'id': 2, 'val': 2.2},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg

    inplace_pipe = mrsm.Pipe(conn, 'null_indices', 'false', instance=conn)
    inplace_pipe.delete()
    inplace_pipe = mrsm.Pipe(
        conn, 'null_indices', 'false',
        instance=conn,
        columns=pipe.columns,
        null_indices=False,
        upsert=False,
        parameters={
            'sql': "SELECT * FROM {{" + str(pipe) + "}}",
        },
    )
    success, msg = inplace_pipe.sync(debug=debug)

    new_docs = [
        {'dt': '2025-01-02', 'id': 3, 'val': 3.3},
        {'dt': '2025-01-02', 'id': 4, 'val': 4.4},
    ]
    success, msg = pipe.sync(new_docs, debug=debug)
    assert success, msg

    success, msg = inplace_pipe.verify(debug=debug)
    assert success, msg

    assert inplace_pipe.get_rowcount() == len(docs + new_docs)
