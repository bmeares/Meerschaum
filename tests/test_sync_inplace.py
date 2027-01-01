"""In-place sync with and without a datetime axis, including upserts."""

from uuid import UUID

import pytest

import meerschaum as mrsm
from meerschaum import Pipe

from tests import debug
from tests.connectors import conns, get_flavors


@pytest.mark.parametrize("flavor", get_flavors())
def test_sync_inplace(flavor: str):
    """
    Verify that in-place syncing works as expected.
    """
    from meerschaum.utils.sql import sql_item_name
    conn = conns[flavor]
    if conn.type != 'sql':
        return
    source_pipe = Pipe('test', 'inplace', 'src', instance=conn)
    source_pipe.delete()
    source_pipe = Pipe(
        'test', 'inplace', 'src',
        instance=conn,
        columns={'datetime': 'dt', 'id': 'id'},
        indices={'all': ['dt', 'id']},
    )
    dest_pipe = Pipe(str(conn), 'inplace', 'dest', instance=conn)
    dest_pipe.delete()
    query = f"""
    WITH {sql_item_name('subquery', flavor)} AS (
        SELECT *
        FROM {sql_item_name(source_pipe.target, flavor)}
    )
    SELECT *
    FROM {sql_item_name('subquery', flavor)}
    """ if flavor not in ('mysql',) else f"""
    SELECT *
    FROM {sql_item_name(source_pipe.target, flavor)}
    """
    dest_pipe = Pipe(
        str(conn), 'inplace', 'dest',
        instance=conn,
        columns={'datetime': 'dt', 'id': 'id'},
        dtypes={'a': 'int', 'id': 'uuid'}, ### NOTE: casts to str for DuckDB
        parameters={
            "fetch": {
                "definition": query,
                "backtrack_minutes": 1440,
            }
        },
    )

    docs = [
        {'dt': '2023-01-01 00:00:00', 'id': UUID('9f680a72-b5f7-4336-8f7c-30927ec21cb1')},
        {'dt': '2023-01-01 00:01:00', 'id': UUID('335b0322-4b54-40aa-8019-07666cbefa52')},
        {'dt': '2023-01-01 00:02:00', 'id': UUID('d7d42913-2dfe-47d6-b0e0-7f71e13e814e')},
        {'dt': '2023-01-01 00:03:00', 'id': UUID('7e194a2c-26b4-4632-af02-e0a8b2c6ce1e')},
        {'dt': '2023-01-01 00:04:00', 'id': UUID('31e5fd08-fb81-47f4-8a1c-0c9dcf08ac5e')},
    ]
    success, msg = source_pipe.sync(docs)
    assert success, msg

    success, msg = dest_pipe.sync(debug=debug)
    assert success, msg
    assert dest_pipe.get_rowcount(debug=debug) == len(docs)

    success, msg = dest_pipe.sync(debug=debug)
    assert success, msg
    assert dest_pipe.get_rowcount(debug=debug) == len(docs)

    new_docs = [
        {'dt': '2023-01-02 00:00:00', 'id': UUID('afb0b31b-15dc-485e-ac6f-d8622b6d03d4')},
        {'dt': '2023-01-02 00:01:00', 'id': UUID('8b7bf428-d0ed-40fa-951b-bb115a03eac5')},
        {'dt': '2023-01-02 00:02:00', 'id': UUID('36aed9b4-4c7a-4566-a321-d1774ef1015a')},
        {'dt': '2023-01-02 00:03:00', 'id': UUID('7a4ef6cc-37d8-4899-9ddb-07b4998d0b53')},
        {'dt': '2023-01-02 00:04:00', 'id': UUID('59244211-fdb8-46f1-b14b-8631146758c0')},
    ]
    success, msg = source_pipe.sync(new_docs)
    assert success, msg

    success, msg = dest_pipe.sync(debug=debug)
    assert success, msg
    assert dest_pipe.get_rowcount(debug=debug) == len(docs) + len(new_docs)

    update_docs = [
        {'dt': '2023-01-01 00:00:00', 'id': UUID('9f680a72-b5f7-4336-8f7c-30927ec21cb1'), 'a': 1},
        {'dt': '2023-01-01 00:01:00', 'id': UUID('335b0322-4b54-40aa-8019-07666cbefa52'), 'a': 2},
        {'dt': '2023-01-01 00:02:00', 'id': UUID('d7d42913-2dfe-47d6-b0e0-7f71e13e814e'), 'a': 3},
        {'dt': '2023-01-01 00:03:00', 'id': UUID('7e194a2c-26b4-4632-af02-e0a8b2c6ce1e'), 'a': 4},
        {'dt': '2023-01-01 00:04:00', 'id': UUID('31e5fd08-fb81-47f4-8a1c-0c9dcf08ac5e'), 'a': 5},
    ]
    success, msg = source_pipe.sync(update_docs)
    assert success, msg
    assert source_pipe.get_rowcount(debug=debug) == len(docs) + len(new_docs)

    success, msg = dest_pipe.verify(debug=debug)
    assert success, msg
    assert dest_pipe.get_rowcount(debug=debug) == len(docs) + len(new_docs)

    df = dest_pipe.get_data(params={'id': 'd7d42913-2dfe-47d6-b0e0-7f71e13e814e'})
    assert len(df) == 1
    assert df['a'][0] == 3


@pytest.mark.parametrize("flavor", get_flavors())
def test_sync_inplace_upsert(flavor: str):
    """
    Verify that in-place syncing works as expected.
    """
    from meerschaum.utils.sql import sql_item_name
    shapely = mrsm.attempt_import('shapely')
    geom = shapely.MultiLineString([[[0, 0], [1, 2]], [[4, 4], [5, 6]]])
    geom2 = shapely.MultiLineString([[[1, 1], [2, 3]], [[5, 5], [6, 7]]])
    conn = conns[flavor]
    if conn.type != 'sql':
        return
    source_pipe = Pipe('test', 'inplace', 'upsert', instance=conn)
    source_pipe.delete()
    source_pipe = Pipe(
        'test', 'inplace', 'upsert',
        instance=conn,
        columns={'datetime': 'dt', 'id': 'id'},
        indices={'all': ['dt', 'id']},
        upsert=True,
    )
    dest_pipe = Pipe(str(conn), 'inplace', 'upsert', instance=conn)
    dest_pipe.delete()
    query = f"""
    WITH {sql_item_name('subquery', flavor)} AS (
        SELECT *
        FROM {sql_item_name(source_pipe.target, flavor)}
    )
    SELECT *
    FROM {sql_item_name('subquery', flavor)}
    """ if flavor not in ('mysql',) else f"""
    SELECT *
    FROM {sql_item_name(source_pipe.target, flavor)}
    """
    dest_pipe = Pipe(
        str(conn), 'inplace', 'upsert',
        instance=conn,
        columns={'datetime': 'dt', 'id': 'id'},
        dtypes={'a': 'int', 'id': 'uuid'},
        upsert=True,
        parameters={
            "fetch": {
                "definition": query,
                "backtrack_minutes": 1440,
            }
        },
    )

    docs = [
        {'dt': '2023-01-01 00:00:00', 'id': UUID('9f680a72-b5f7-4336-8f7c-30927ec21cb1'), 'geom': geom},
        {'dt': '2023-01-01 00:01:00', 'id': UUID('335b0322-4b54-40aa-8019-07666cbefa52'), 'geom': geom},
        {'dt': '2023-01-01 00:02:00', 'id': UUID('d7d42913-2dfe-47d6-b0e0-7f71e13e814e'), 'geom': geom, 'd': 7},
        {'dt': '2023-01-01 00:03:00', 'id': UUID('7e194a2c-26b4-4632-af02-e0a8b2c6ce1e'), 'geom': geom},
        {'dt': '2023-01-01 00:04:00', 'id': UUID('31e5fd08-fb81-47f4-8a1c-0c9dcf08ac5e'), 'geom': geom},
    ]
    success, msg = source_pipe.sync(docs)
    assert success, msg

    success, msg = dest_pipe.sync(debug=debug)
    assert success, msg
    assert dest_pipe.get_rowcount(debug=debug) == len(docs)

    success, msg = dest_pipe.sync(debug=debug)
    assert success, msg
    assert dest_pipe.get_rowcount(debug=debug) == len(docs)

    new_docs = [
        {'dt': '2023-01-02 00:00:00', 'id': UUID('afb0b31b-15dc-485e-ac6f-d8622b6d03d4'), 'c': 9},
        {'dt': '2023-01-02 00:01:00', 'id': UUID('8b7bf428-d0ed-40fa-951b-bb115a03eac5'), 'c': 8},
        {'dt': '2023-01-02 00:02:00', 'id': UUID('36aed9b4-4c7a-4566-a321-d1774ef1015a'), 'c': 7},
        {'dt': '2023-01-02 00:03:00', 'id': UUID('7a4ef6cc-37d8-4899-9ddb-07b4998d0b53'), 'c': 6},
        {'dt': '2023-01-02 00:04:00', 'id': UUID('59244211-fdb8-46f1-b14b-8631146758c0'), 'c': 5},
    ]
    success, msg = source_pipe.sync(new_docs)
    assert success, msg

    success, msg = dest_pipe.sync(debug=debug)
    assert success, msg
    assert dest_pipe.get_rowcount(debug=debug) == len(docs) + len(new_docs)

    update_docs = [
        {'dt': '2023-01-01 00:00:00', 'id': UUID('9f680a72-b5f7-4336-8f7c-30927ec21cb1'), 'a': 1},
        {'dt': '2023-01-01 00:01:00', 'id': UUID('335b0322-4b54-40aa-8019-07666cbefa52'), 'a': 2},
        {'dt': '2023-01-01 00:02:00', 'id': UUID('d7d42913-2dfe-47d6-b0e0-7f71e13e814e'), 'a': 3, 'geom': geom2},
        {'dt': '2023-01-01 00:03:00', 'id': UUID('7e194a2c-26b4-4632-af02-e0a8b2c6ce1e'), 'a': 4},
        {'dt': '2023-01-01 00:04:00', 'id': UUID('31e5fd08-fb81-47f4-8a1c-0c9dcf08ac5e'), 'a': 5},
    ]
    success, msg = source_pipe.sync(update_docs)
    assert success, msg
    assert source_pipe.get_rowcount(debug=debug) == len(docs) + len(new_docs)

    success, msg = dest_pipe.verify(debug=debug)
    assert success, msg
    assert dest_pipe.get_rowcount(debug=debug) == len(docs) + len(new_docs)

    df = dest_pipe.get_data(params={'id': 'd7d42913-2dfe-47d6-b0e0-7f71e13e814e'})
    assert len(df) == 1
    assert df['a'][0] == 3
    assert df['d'][0] == 7


@pytest.mark.parametrize("flavor", get_flavors())
def test_sync_inplace_no_datetime(flavor: str):
    """
    Verify that in-place syncing works as expected.
    """
    pytest.importorskip('geopandas')
    from meerschaum.utils.sql import sql_item_name
    conn = conns[flavor]
    if conn.type != 'sql':
        return
    source_pipe = Pipe('test', 'inplace', 'no-datetime', instance=conn)
    source_pipe.delete()
    source_pipe = Pipe(
        'test', 'inplace', 'no-datetime',
        instance=conn,
        columns={'id': 'id'},
        upsert=False,
    )
    dest_pipe = Pipe(str(conn), 'inplace', 'no-datetime', instance=conn)
    dest_pipe.delete()
    query = f"""
    WITH {sql_item_name('subquery', flavor)} AS (
        SELECT *
        FROM {sql_item_name(source_pipe.target, flavor)}
    )
    SELECT *
    FROM {sql_item_name('subquery', flavor)}
    """ if flavor not in ('mysql',) else f"""
    SELECT *
    FROM {sql_item_name(source_pipe.target, flavor)}
    """
    dest_pipe = Pipe(
        str(conn), 'inplace', 'no-datetime',
        instance=conn,
        columns={'id': 'id'},
        dtypes={'a': 'int', 'id': 'uuid', 'geom': 'geometry'},
        upsert=False,
        static=False,
        parameters={
            "fetch": {
                "definition": query,
            }
        },
    )

    shapely = mrsm.attempt_import('shapely')
    geom = shapely.MultiLineString([[[0, 0], [1, 2]], [[4, 4], [5, 6]]])
    geom2 = shapely.MultiLineString([[[1, 1], [2, 3]], [[5, 5], [6, 7]]])

    docs = [
        {'id': UUID('9f680a72-b5f7-4336-8f7c-30927ec21cb1'), 'geom': geom},
        {'id': UUID('335b0322-4b54-40aa-8019-07666cbefa52'), 'geom': geom},
        {'id': UUID('d7d42913-2dfe-47d6-b0e0-7f71e13e814e'), 'd': 7, 'geom': geom},
        {'id': UUID('7e194a2c-26b4-4632-af02-e0a8b2c6ce1e'), 'geom': geom},
        {'id': UUID('31e5fd08-fb81-47f4-8a1c-0c9dcf08ac5e'), 'geom': geom},
    ]
    success, msg = source_pipe.sync(docs)
    assert success, msg

    success, msg = dest_pipe.sync(debug=debug, chunksize=1)
    assert success, msg
    assert dest_pipe.get_rowcount(debug=debug) == len(docs)

    success, msg = dest_pipe.sync(debug=debug, chunksize=1)
    assert success, msg
    assert dest_pipe.get_rowcount(debug=debug) == len(docs)

    new_docs = [
        {'id': UUID('afb0b31b-15dc-485e-ac6f-d8622b6d03d4'), 'c': 9},
        {'id': UUID('8b7bf428-d0ed-40fa-951b-bb115a03eac5'), 'c': 8},
        {'id': UUID('36aed9b4-4c7a-4566-a321-d1774ef1015a'), 'c': 7},
        {'id': UUID('7a4ef6cc-37d8-4899-9ddb-07b4998d0b53'), 'c': 6},
        {'id': UUID('59244211-fdb8-46f1-b14b-8631146758c0'), 'c': 5,},
    ]
    success, msg = source_pipe.sync(new_docs)
    assert success, msg

    success, msg = dest_pipe.sync(debug=debug, chunksize=1)
    assert success, msg
    assert dest_pipe.get_rowcount(debug=debug) == len(docs) + len(new_docs)

    update_docs = [
        {'id': UUID('9f680a72-b5f7-4336-8f7c-30927ec21cb1'), 'a': 1},
        {'id': UUID('335b0322-4b54-40aa-8019-07666cbefa52'), 'a': 2},
        {'id': UUID('d7d42913-2dfe-47d6-b0e0-7f71e13e814e'), 'a': 3, 'geom': geom2},
        {'id': UUID('7e194a2c-26b4-4632-af02-e0a8b2c6ce1e'), 'a': 4},
        {'id': UUID('31e5fd08-fb81-47f4-8a1c-0c9dcf08ac5e'), 'a': 5},
    ]
    success, msg = source_pipe.sync(update_docs)
    assert success, msg
    assert source_pipe.get_rowcount(debug=debug) == len(docs) + len(new_docs)

    success, msg = dest_pipe.verify(debug=debug, chunksize=1)
    assert success, msg
    assert dest_pipe.get_rowcount(debug=debug) == len(docs) + len(new_docs)

    df = dest_pipe.get_data(params={'id': 'd7d42913-2dfe-47d6-b0e0-7f71e13e814e'})
    assert len(df) == 1
    assert df['a'][0] == 3
    assert df['d'][0] == 7
    assert df['geom'][0] == geom2
