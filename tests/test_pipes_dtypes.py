"""Pipe dtype inference, enforcement and persistence across instances."""

from datetime import datetime, timezone
from decimal import Decimal
from uuid import UUID

import pytest

import meerschaum as mrsm
from meerschaum import Pipe
from meerschaum.utils.dtypes import are_dtypes_equal

from tests import debug
from tests.connectors import conns, get_flavors


@pytest.mark.parametrize("flavor", get_flavors())
def test_sync_change_columns_dtypes(flavor: str):
    """
    Test that new columns are added.
    """
    conn = conns[flavor]
    pipe = Pipe('change', 'cols', 'dtypes', columns={'datetime': 'dt', 'id': 'id'}, instance=conn)
    pipe.delete(debug=debug)
    pipe = Pipe('change', 'cols', 'dtypes', columns={'datetime': 'dt', 'id': 'id'}, instance=conn)
    docs = [
        {'dt': '2022-01-01', 'id': 1, 'a': 10},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    assert len(pipe.get_data().columns) == 3

    docs = [
        {'dt': '2022-01-01', 'id': 1, 'a': 'foo'},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg

    df = pipe.get_data()
    assert len(df.columns) == 3
    assert len(df) == 1
    assert are_dtypes_equal(str(df.dtypes['a']), 'string')


@pytest.mark.parametrize("flavor", get_flavors())
@pytest.mark.smoke
def test_dtype_enforcement(flavor: str):
    """
    Test that incoming rows are enforced to the correct data type.
    """
    pytest.importorskip('geopandas')
    conn = conns[flavor]
    pipe = mrsm.Pipe('dtype', 'enforcement', instance=conn)
    pipe.delete(debug=debug)
    pipe = Pipe(
        'dtype', 'enforcement',
        static=False,
        upsert=True,
        enforce=True,
        columns={
            'datetime': 'dt',
            'id': 'id',
        },
        dtypes={
            'id': 'int',
            'int': 'int',
            'float': 'float',
            'bool': 'bool',
            'object': 'object',
            'json': 'json',
            'numeric': 'numeric',
            'str': 'str',
            'uuid': 'uuid',
            'bytes': 'bytes',
            'date': 'date',
            'geometry': 'geometry',
        },
        instance=conn,
    )

    results = []

    results.append(pipe.sync([{'dt': '2022-01-01', 'id': 1, 'int': '1'}], debug=debug))
    results.append(pipe.sync([{'dt': '2022-01-01', 'id': 1, 'float': '1.0'}], debug=debug))
    results.append(pipe.sync([{'dt': '2022-01-01', 'id': 1, 'bool': 'True'}], debug=debug))
    results.append(pipe.sync([{'dt': '2022-01-01', 'id': 1, 'object': 'foo'}], debug=debug))
    results.append(pipe.sync([{'dt': '2022-01-01', 'id': 1, 'str': 'bar'}], debug=debug))
    results.append(pipe.sync([{'dt': '2022-01-01', 'id': 1, 'json': '{"a": {"b": 1}}'}], debug=debug))
    results.append(pipe.sync([{'dt': '2022-01-01', 'id': 1, 'numeric': '1'}], debug=debug))
    results.append(pipe.sync([{'dt': '2022-01-01', 'id': 1, 'uuid': '00000000-1234-5678-0000-000000000000'}], debug=debug))
    results.append(pipe.sync([{'dt': '2022-01-01', 'id': 1, 'bytes': 'Zm9vIGJhcg=='}], debug=debug))
    results.append(pipe.sync([{'dt': '2022-01-01', 'id': 1, 'date': '2025-01-01'}], debug=debug))
    results.append(pipe.sync([{'dt': '2022-01-01', 'id': 1, 'geometry': 'POINT (0 0)'}], debug=debug))

    successes = [success for success, msg in results]
    msgs = [msg for success, msg in results]
    assert all(successes), '\n'.join(msgs)

    df = pipe.get_data(debug=debug)
    assert len(df) == 1
    assert len(df.columns) == len(results) + len(pipe.columns)

    dtypes = pipe.dtypes
    for col, typ in df.dtypes.items():
        pipe_dtype = dtypes[col]
        print(f"{col=}")
        print(f"{str(typ)=}")
        print(f"{pipe_dtype=}")

        if pipe_dtype == 'json':
            assert isinstance(df[col][0], dict)
            pipe_dtype = 'object'
        elif pipe_dtype == 'numeric':
            assert isinstance(df[col][0], Decimal)
            pipe_dtype = 'object'
        elif pipe_dtype == 'uuid':
            assert isinstance(df[col][0], UUID)
            pipe_dtype = 'object'
        elif pipe_dtype == 'bytes':
            assert isinstance(df[col][0], bytes)
            pipe_dtype = 'object'
        elif pipe_dtype == 'str':
            assert isinstance(df[col][0], str)
        elif pipe_dtype == 'geometry':
            assert 'shapely' in str(type(df[col][0]))
            assert 'Point' in str(type(df[col][0]))
            pipe_dtype = 'object'
        assert are_dtypes_equal(pipe_dtype.lower(), str(typ))


@pytest.mark.parametrize("flavor", get_flavors())
def test_infer_json_dtype(flavor: str):
    """
    Ensure that new pipes with complex columns (dict or list) as enforced as JSON. 
    """
    from meerschaum.utils.formatting import pprint
    from meerschaum.utils.misc import generate_password
    session_id = generate_password(6)
    conn = conns[flavor]
    pipe = Pipe('foo', 'bar', session_id, instance=conn)
    _ = pipe.delete(debug=debug)
    pipe = Pipe('foo', 'bar', session_id, instance=conn, columns=['id'], debug=debug, cache=False)
    success, msg = pipe.sync([
        {'id': 1, 'a': ['b', 'c']},
        {'id': 2, 'a': {'b': 1}},
    ], debug=debug)
    assert success, msg
    pprint(pipe.get_columns_types(debug=debug))
    df = pipe.get_data(debug=debug)
    assert isinstance(df['a'][0], list)
    assert isinstance(df['a'][1], dict)


@pytest.mark.parametrize("flavor", get_flavors())
def test_force_json_dtype(flavor: str):
    """
    Ensure that new pipes with complex columns (dict or list) as enforced as JSON. 
    """
    import json
    from meerschaum.utils.formatting import pprint
    from meerschaum.utils.misc import generate_password
    session_id = generate_password(6)
    conn = conns[flavor]
    pipe = Pipe('foo', 'bar', session_id, instance=conn, dtypes={'a': 'json'})
    _ = pipe.delete(debug=debug)
    pipe = Pipe('foo', 'bar', session_id, instance=conn, dtypes={'a': 'json'}, columns=['id'])
    success, msg = pipe.sync([
        {'id': 1, 'a': json.dumps(['b', 'c'])},
        {'id': 2, 'a': json.dumps({'b': 1})},
    ], debug=debug)
    assert success, msg
    pprint(pipe.get_columns_types())
    df = pipe.get_data(debug=debug)
    print(df)
    assert isinstance(df['a'][0], list)
    assert isinstance(df['a'][1], dict)


@pytest.mark.parametrize("flavor", get_flavors())
def test_infer_numeric_dtype(flavor: str):
    """
    Ensure that `Decimal` objects are persisted as `numeric`.
    """
    from meerschaum.utils.formatting import pprint
    from meerschaum.utils.dtypes.sql import NUMERIC_PRECISION_FLAVORS
    scale, precision = NUMERIC_PRECISION_FLAVORS.get(
        flavor, NUMERIC_PRECISION_FLAVORS['mssql']
    )
    digits = (list(reversed(range(0, 10))) * 4)[:(-1 * (40 - scale))]
    decimal_digits = digits[(-1 * precision):]
    numeric_digits = digits[:(-1 * precision)]
    numeric_str = (
        ''.join([str(digit) for digit in numeric_digits])
        + '.' +
        ''.join([str(digit) for digit in decimal_digits])
    )
    conn = conns[flavor]
    pipe = Pipe('infer', 'numeric', instance=conn)
    _ = pipe.delete(debug=debug)
    pipe = Pipe('infer', 'numeric', instance=conn, columns=['id'], debug=debug)
    success, msg = pipe.sync([
        {'id': 1, 'a': Decimal('1')},
        {'id': 2, 'a': Decimal(numeric_str)},
    ], debug=debug)
    assert success, msg
    pprint(pipe.get_columns_types(debug=debug))
    df = pipe.get_data(debug=debug)
    print(df)
    assert isinstance(df['a'][0], Decimal)
    assert df['a'][0] == Decimal('1')
    assert isinstance(df['a'][1], Decimal)
    assert df['a'][1] == Decimal(numeric_str)


@pytest.mark.parametrize("flavor", get_flavors())
def test_infer_uuid_dtype(flavor: str):
    """
    Ensure that `UUID` objects are persisted as `uuid`.
    """
    from meerschaum.utils.formatting import pprint
    conn = conns[flavor]
    pipe = Pipe('infer', 'uuid', debug=debug, instance=conn)
    _ = pipe.delete(debug=debug)
    pipe = Pipe('infer', 'uuid', instance=conn, columns=['id'], debug=debug)
    uuid_str = "e6f3a4ea-f1af-4e93-8da9-716b57672206"
    success, msg = pipe.sync(
        [
            {'id': 1, 'a': UUID(uuid_str)},
        ],
        debug=debug,
    )
    assert success, msg
    pprint(pipe.get_columns_types(debug=debug))
    df = pipe.get_data(debug=debug)
    print(df)
    assert isinstance(df['a'][0], UUID)
    assert df['a'][0] == UUID(uuid_str)


@pytest.mark.parametrize("flavor", get_flavors())
def test_infer_bytes_dtype(flavor: str):
    """
    Ensure that `bytes` are persisted as `bytes`.
    """
    from meerschaum.utils.formatting import pprint
    conn = conns[flavor]
    pipe = Pipe('infer', 'bytes', instance=conn)
    _ = pipe.delete(debug=debug)
    pipe = Pipe('infer', 'bytes', instance=conn, columns=['id'])
    bytes_data = b'foo bar'
    success, msg = pipe.sync(
        [
            {'id': 1, 'a': bytes_data},
        ],
        debug=debug,
    )
    assert success, msg
    pprint(pipe.get_columns_types())
    df = pipe.get_data(debug=debug)
    print(df)
    assert isinstance(df['a'][0], bytes)
    assert df['a'][0] == bytes_data


@pytest.mark.parametrize("flavor", get_flavors())
def test_infer_numeric_from_mixed_types(flavor: str):
    """
    Ensure that new pipes with mixed int and floats as enforced as NUMERIC. 
    """
    from meerschaum.utils.formatting import pprint
    conn = conns[flavor]
    pipe = Pipe('test', 'infer_numeric', 'mixed', instance=conn)
    _ = pipe.delete(debug=debug)
    pipe = Pipe('test', 'infer_numeric', 'mixed', instance=conn, columns=['id'])
    success, msg = pipe.sync([{'id': 1, 'a': 1}], debug=debug)
    assert success, msg
    success, msg = pipe.sync([{'id': 2, 'a': 2.1}], debug=debug)
    assert success, msg
    pprint(pipe.get_columns_types())
    df = pipe.get_data(debug=debug)
    print(df)
    assert isinstance(df['a'][0], Decimal)
    assert df['a'][0] == Decimal('1')
    assert isinstance(df['a'][1], Decimal)
    assert df['a'][1] == Decimal('2.1')


@pytest.mark.parametrize("flavor", get_flavors())
def test_force_numeric_dtype(flavor: str):
    """
    Ensure that new pipes with complex columns (dict or list) as enforced as NUMERIC. 
    """
    from meerschaum.utils.formatting import pprint
    from meerschaum.utils.misc import generate_password
    session_id = generate_password(6)
    conn = conns[flavor]
    pipe = Pipe('foo', 'bar', session_id, instance=conn, dtypes={'a': 'numeric'})
    _ = pipe.delete(debug=debug)
    pipe = Pipe('foo', 'bar', session_id, instance=conn, dtypes={'a': 'numeric'}, columns=['id'])
    success, msg = pipe.sync([
        {'id': 1, 'a': '1'},
        {'id': 2, 'a': '2.1'},
    ])
    assert success, msg
    pprint(pipe.get_columns_types())
    df = pipe.get_data(debug=debug)
    print(df)
    assert isinstance(df['a'][0], Decimal)
    assert df['a'][0] == Decimal('1')
    assert isinstance(df['a'][1], Decimal)
    assert df['a'][1] == Decimal('2.1')

    success, msg = pipe.sync([{'a': None}], debug=debug)
    assert success, msg
    pprint(pipe.get_columns_types())
    df = pipe.get_data(debug=debug)
    docs = df.to_dict(orient='records')
    assert str(docs[-1]['a']) == 'NaN'
    for doc in docs:
        assert isinstance(doc['a'], Decimal)


@pytest.mark.parametrize("flavor", get_flavors())
def test_sync_bools(flavor: str):
    """
    Test that pipes are able to sync bools.
    """
    conn = conns[flavor]
    pipe = mrsm.Pipe('test', 'bools', instance=conn)
    _ = pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'bools',
        instance=conn,
        columns={'datetime': 'dt'},
        dtypes={'is_bool': 'bool'},
    )
    docs = [
        {'dt': '2023-01-01', 'is_bool': True},
        {'dt': '2023-01-02', 'is_bool': False},
    ]
    success, msg = pipe.sync(docs, debug=False)
    assert success, msg

    df = pipe.get_data()
    assert 'bool' in str(df.dtypes['is_bool'])

    synced_docs = [
        {
            'dt': doc['dt'].strftime('%Y-%m-%d'),
            'is_bool': doc['is_bool'],
        }
        for doc in df.to_dict(orient='records')
    ]
    assert synced_docs == docs

    new_docs = [
        {'dt': '2023-01-01', 'is_bool': False},
        {'dt': '2023-01-02', 'is_bool': True},
    ]
    success, msg = pipe.sync(new_docs, debug=debug)
    assert success, msg

    df = pipe.get_data()
    synced_docs = [
        {
            'dt': doc['dt'].strftime('%Y-%m-%d'),
            'is_bool': doc['is_bool'],
        }
        for doc in df.to_dict(orient='records')
    ]

    assert synced_docs == new_docs


@pytest.mark.parametrize("flavor", get_flavors())
def test_sync_bools_inferred(flavor: str):
    """
    Test that pipes are able to sync bools.
    """
    conn = conns[flavor]
    pipe = mrsm.Pipe('test', 'bools', 'inferred', instance=conn)
    _ = pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'bools', 'inferred',
        instance=conn,
        columns={'datetime': 'dt'},
    )
    _ = pipe.drop()
    docs = [
        {'dt': '2023-01-01', 'is_bool': True},
        {'dt': '2023-01-02', 'is_bool': False},
    ]
    success, msg = pipe.sync(docs, debug=True)
    assert success, msg

    df = pipe.get_data()
    assert 'bool' in str(df.dtypes['is_bool'])

    synced_docs = [
        {
            'dt': doc['dt'].strftime('%Y-%m-%d'),
            'is_bool': doc['is_bool'],
        }
        for doc in df.to_dict(orient='records')
    ]
    assert synced_docs == docs

    new_docs = [
        {'dt': '2023-01-01', 'is_bool': False},
        {'dt': '2023-01-02', 'is_bool': True},
    ]
    success, msg = pipe.sync(new_docs, debug=debug)
    assert success, msg

    df = pipe.get_data()
    synced_docs = [
        {
            'dt': doc['dt'].strftime('%Y-%m-%d'),
            'is_bool': doc['is_bool'],
        }
        for doc in df.to_dict(orient='records')
    ]

    assert synced_docs == new_docs


@pytest.mark.parametrize("flavor", get_flavors())
def test_enforce_false(flavor: str):
    """
    Test `enforce=False` behavior.
    """ 
    if flavor not in ('timescaledb', 'mssql'):
        return

    conn = conns[flavor]
    pipe = mrsm.Pipe('test', 'enforce', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'enforce',
        instance=conn,
        enforce=False,
        static=True,
        dtypes={'dt': 'datetime64[ns]'},
        columns={
            'datetime': 'dt',
        },
    )
    docs = [
        {'dt': datetime(2024, 12, 26), 'num': 1},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg

    df = pipe.get_data(['num'], debug=debug)
    assert df['num'][0] == 1
    
    new_docs = [
        {'dt': datetime(2024, 12, 26), 'num': 2},
    ]
    success, msg = pipe.sync(new_docs, debug=debug)
    assert success, msg
    df = pipe.get_data(debug=debug)
    assert len(df) == 1
    assert df['num'][0] == 2


@pytest.mark.parametrize("flavor", get_flavors())
def test_mixed_int_float_coersion(flavor):
    """
    Test that mixing INT and FLOAT is gracefully handled.
    """
    conn = conns[flavor]
    pipe = mrsm.Pipe('test', 'mixed', 'float_int', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'mixed', 'float_int', instance=conn,
        columns=['id'],
        dtypes={
            'i': 'int',
        },
        static=False,
        enforce=True,
        upsert=True,
    )

    np = mrsm.attempt_import('numpy')
    docs = [
        {'id': 1, 'i': np.nan},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg

    pipe.delete()

    docs = [
        {'id': 1, 'i': 0.0000000001},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg


@pytest.mark.parametrize("flavor", get_flavors())
def test_explicit_precision_scale_numeric_sql(flavor):
    """
    Test that specifying precision and scale for SQL pipes truncates.
    """
    conn = conns[flavor]
    if conn.type != 'sql':
        return

    pipe = mrsm.Pipe('test', 'explicit', 'precision_scale', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'explicit', 'precision_scale',
        instance=conn,
        columns={'primary': 'id', 'datetime': 'dt'},
        dtypes={'val': 'numeric[5,2]'},
    )

    docs = [
        {'id': 1, 'val': '123.456', 'dt': '2025-01-01'},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    df = pipe.get_data()
    assert str(df['val'][0]) == '123.46'


@pytest.mark.parametrize("flavor", get_flavors())
@pytest.mark.database_independent
def test_json_index_column_is_rejected(flavor: str):
    """
    A `json` column cannot be an index column: its values are dictionaries or
    lists, which Pandas cannot hash when sorting or deduplicating during a sync.
    The failure would otherwise surface on the *second* sync as
    `TypeError: unhashable type: 'dict'`, so it is refused up front.
    """
    conn = conns[flavor]
    for col_ix in ('datetime', 'id', 'primary'):
        pipe = Pipe(
            'test', 'json_index', col_ix,
            instance=conn,
            parameters={
                'columns': (
                    {'datetime': 'attrs'}
                    if col_ix == 'datetime'
                    else {'datetime': 'ts', col_ix: 'attrs'}
                ),
                'dtypes': {'attrs': 'json'},
            },
        )
        pipe.delete(debug=debug)

        success, msg = pipe.register(debug=debug)
        assert not success, f"Registered a '{col_ix}' index on a json column: {msg}"
        assert 'json' in msg.lower()

        ### Syncing must report the same reason rather than raising from Pandas.
        success, msg = pipe.sync(
            [{'ts': datetime(2024, 1, 1, tzinfo=timezone.utc), 'attrs': {'a': 1}}],
            debug=debug,
        )
        assert not success, f"Synced a '{col_ix}' index on a json column: {msg}"
        assert 'json' in msg.lower()


@pytest.mark.parametrize("flavor", get_flavors())
def test_json_column_not_indexed_syncs_repeatedly(flavor: str):
    """
    A `json` column which is *not* an index column must sync more than once.
    """
    conn = conns[flavor]
    pipe = Pipe(
        'test', 'json_value_col',
        instance=conn,
        parameters={
            'columns': {'datetime': 'ts', 'id': 'sid'},
            'dtypes': {'sid': 'int', 'attrs': 'json'},
        },
    )
    pipe.delete(debug=debug)

    ts = datetime(2024, 1, 1, tzinfo=timezone.utc)
    success, msg = pipe.sync([{'ts': ts, 'sid': 1, 'attrs': {'a': 1}}], debug=debug)
    assert success, msg

    ### The second sync is what exercises the dedup path against existing rows.
    success, msg = pipe.sync([{'ts': ts, 'sid': 1, 'attrs': {'a': 2}}], debug=debug)
    assert success, msg

    df = pipe.get_data(debug=debug)
    assert len(df) == 1
    assert df['attrs'][0] == {'a': 2}


@pytest.mark.parametrize("flavor", get_flavors())
def test_json_column_allowed_under_indices(flavor: str):
    """
    A `json` column may be declared under `indices` — a non-unique database index
    is pure DDL and never hashes values client-side. On PostgreSQL the column is
    stored as `JSONB`, which supports B-tree, hash, and GIN indices.
    """
    conn = conns[flavor]
    pipe = Pipe(
        'test', 'json_perf_index',
        instance=conn,
        parameters={
            'columns': {'datetime': 'ts', 'id': 'sid'},
            'indices': {'cfg': 'attrs'},
            'dtypes': {'sid': 'int', 'attrs': 'json'},
        },
    )
    pipe.delete(debug=debug)

    ts = datetime(2024, 1, 1, tzinfo=timezone.utc)
    success, msg = pipe.sync([{'ts': ts, 'sid': 1, 'attrs': {'a': 1}}], debug=debug)
    assert success, msg
    success, msg = pipe.sync([{'ts': ts, 'sid': 1, 'attrs': {'a': 2}}], debug=debug)
    assert success, msg
