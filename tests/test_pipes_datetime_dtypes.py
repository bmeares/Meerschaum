"""Datetime and date columns, UTC offsets, conversion and date bounds."""

import warnings
from datetime import datetime, timezone, date

import pytest

import meerschaum as mrsm
from meerschaum import Pipe

from tests import debug
from tests.connectors import conns, get_flavors


@pytest.mark.parametrize("flavor", get_flavors())
def test_utc_offset_datetimes(flavor: str):
    """
    Verify that we are able to sync rows with UTC offset datetimes.
    """
    conn = conns[flavor]
    pipe = Pipe('test_utc_offset', 'datetimes', instance=conn)
    pipe.delete()
    pipe = Pipe(
        'test_utc_offset', 'datetimes',
        instance=conn,
        columns={'datetime': 'dt'},
    )

    seed_docs = [
        {'dt': datetime(2023, 1, 1)},
        {'dt': datetime(2023, 1, 1, 23, 0, 0)},
    ]
    success, msg = pipe.sync(seed_docs, debug=debug)
    assert success, msg

    docs = [
        {'dt': '2023-01-01 00:00:00+00:00'},
        {'dt': '2023-01-02 00:00:00+01:00'},
    ]

    expected_docs = [
        {'dt': datetime(2023, 1, 1, tzinfo=timezone.utc)},
        {'dt': datetime(2023, 1, 1, 23, 0, 0, tzinfo=timezone.utc)}
    ]

    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    df = pipe.get_data(debug=debug)
    synced_docs = df.to_dict(orient='records')
    mrsm.pprint(synced_docs)
    mrsm.pprint(expected_docs)
    assert synced_docs == expected_docs


@pytest.mark.parametrize("flavor", get_flavors())
def test_explicit_utc_datetimes(flavor: str):
    """
    Verify that we are able to sync rows with UTC offset datetimes.
    """
    conn = conns[flavor]
    pipe = Pipe('test_explicit', 'datetimes', 'utc', instance=conn)
    pipe.delete()
    pipe = Pipe(
        'test_explicit', 'datetimes', 'utc',
        instance=conn,
        columns={'datetime': 'dt'},
        dtypes={'dt': 'datetime64[ns, UTC]'},
    )

    docs = [
        {'dt': '2024-01-01 00:00:00+00:00'},
        {'dt': '2024-01-02 00:00:00+01:00'},
    ]

    expected_docs = [
        {'dt': datetime(2024, 1, 1, tzinfo=timezone.utc)},
        {'dt': datetime(2024, 1, 1, 23, 0, 0, tzinfo=timezone.utc)},
    ]

    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    df = pipe.get_data(debug=debug)
    synced_docs = df.to_dict(orient='records')
    assert synced_docs == expected_docs


@pytest.mark.parametrize("flavor", get_flavors())
def test_ignore_datetime_conversion(flavor: str):
    """
    If the user specifies, skip columns from being detected as datetimes.
    """
    conn = conns[flavor]
    pipe = Pipe('test_utc_offset', 'datetimes', 'ignore', instance=conn)
    pipe.delete()

    pipe = Pipe(
        'test_utc_offset', 'datetimes', 'ignore',
        instance=conn,
        dtypes={'dt': 'str'},
    )

    docs = [
        {'dt': '2023-01-01 00:00:00+00:00'},
        {'dt': '2023-01-02 00:00:00+01:00'},
    ]

    expected_docs = [
        {'dt': '2023-01-01 00:00:00+00:00'},
        {'dt': '2023-01-02 00:00:00+01:00'},
    ]

    with warnings.catch_warnings():
        warnings.filterwarnings('ignore')
        success, msg = pipe.sync(docs, debug=debug)

    assert success, msg
    df = pipe.get_data(['dt'], debug=debug)
    synced_docs = df.to_dict(orient='records')
    assert synced_docs == expected_docs


@pytest.mark.parametrize("flavor", get_flavors())
def test_mixed_offset_datetimes_sql(flavor: str):
    """
    Test that syncing handles tables with existing mixed offset datetimes.
    """
    from meerschaum.utils.dtypes.sql import TIMEZONE_NAIVE_FLAVORS
    conn = conns[flavor]
    if conn.type != 'sql':
        return
    if flavor in TIMEZONE_NAIVE_FLAVORS:
        return

    target = 'test_mixed_datetimes_sql'
    pipe = mrsm.Pipe('test', 'mixed_datetimes', 'sql', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'mixed_datetimes', 'sql',
        instance=conn,
        target=target,
        columns={'datetime': 'dt', 'primary': 'dt'},
    )

    dateutil_parser, pd = mrsm.attempt_import('dateutil.parser', 'pandas')
    seed_docs0 = [{'dt': dateutil_parser.parse('2024-01-01 00:00:00+00:00'), 'num': 1}]
    seed_docs1 = [{'dt': dateutil_parser.parse('2024-01-01 00:00:00-05:00'), 'num': 2}]
    seed_df0 = pd.DataFrame(seed_docs0)
    seed_df1 = pd.DataFrame(seed_docs1)
    conn.to_sql(seed_df0, target, if_exists='replace', debug=debug)
    conn.to_sql(seed_df1, target, if_exists='append', debug=debug)

    read_df = conn.read(target, dtype={'dt': 'datetime64[ns, UTC]'}, debug=debug)
    if len(set(read_df['dt'])) == 1:
        return

    df = pipe.get_data(begin='2024-01-01', end='2024-01-01 00:01:00', debug=debug)
    assert len(df) == 1

    df = pipe.get_data(end='2024-01-01 00:01:00', debug=debug)
    assert len(df) == 1

    inplace_pipe = mrsm.Pipe(conn, 'test_mixed_offset_datetimes', 'inplace', instance=conn)
    inplace_pipe.delete()
    inplace_pipe = mrsm.Pipe(
        conn, 'test_mixed_offset_datetimes', 'inplace',
        instance=conn,
        columns=pipe.columns,
        parameters={
            'sql': f"SELECT *\nFROM {target}",
        },
    )

    success, msg = inplace_pipe.sync(debug=debug)
    assert success, msg

    seed_docs2 = [{'dt': dateutil_parser.parse('2024-02-01 00:00:00-05:00'), 'num': 3}]
    seed_df2 = pd.DataFrame(seed_docs2)
    conn.to_sql(seed_df2, target, if_exists='append', debug=debug)

    success, msg = inplace_pipe.sync(begin='2024-02-01 00:01:00', end='2024-02-01 05:01:00', debug=debug)
    assert success, msg

    assert inplace_pipe.get_rowcount(debug=debug) == pipe.get_rowcount(debug=debug)


@pytest.mark.parametrize("flavor", get_flavors())
def test_no_indices_inferred_datetime_to_text(flavor: str):
    """
    Verify that changing dtypes are handled.
    """
    conn = conns[flavor]
    pipe = Pipe(
        'test_no_indices', 'datetimes', 'text',
        instance=conn,
    )
    pipe.delete()
    pipe = Pipe(
        'test_no_indices', 'datetimes', 'text',
        instance=conn,
    )
    assert not pipe.exists()

    docs = [
        {'fake-dt': '2023-01-01', 'a': 1},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg

    docs = [
        {'fake-dt': '2023-01-01', 'a': 1},
        {'fake-dt': '2023-01-02', 'a': 2},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    df = pipe.get_data()
    assert len(df) == len(docs)

    docs = [
        {'fake-dt': '2023-01-01', 'a': 1},
        {'fake-dt': '2023-01-02', 'a': 2},
        {'fake-dt': 'foo', 'a': 3},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    df = pipe.get_data()
    assert len(df) == len(docs)


@pytest.mark.parametrize("flavor", get_flavors())
def test_mixed_timezone_aware_and_naive(flavor: str):
    conn = conns[flavor]
    if conn.type != 'sql':
        return

    pd = mrsm.attempt_import('pandas')
    target = 'test_timezone_mix'
    pipe = mrsm.Pipe('test', 'timezone', 'aware_naive', target=target, instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'timezone', 'aware_naive',
        instance=conn,
        columns={'datetime': 'ts'},
        target=target,
    )

    src_df = pd.DataFrame([{'ts': datetime(2024, 1, 1), 'val': 2}])
    conn.to_sql(src_df, target, debug=debug)

    df = pipe.get_data(debug=debug)
    unseen, update, delta = pipe.filter_existing(src_df, debug=debug)
    assert len(unseen) == 0
    assert len(update) == 0
    assert len(delta) == 0

    success, msg = pipe.sync([{'ts': '2024-01-01 05:00:00', 'val': 3}], debug=debug)
    assert success, msg

    df = pipe.get_data(begin='2024-01-01 05:00:00', debug=debug)
    assert len(df) == 1
    assert df['val'][0] == 3

    success, msg = pipe.sync([{'ts': '2024-01-01 05:00:00+00:00', 'val': 4}])
    assert success, msg

    df = pipe.get_data(begin='2024-01-01 05:00:00+00:00', debug=debug)
    assert len(df) == 1
    assert df['val'][0] == 4


@pytest.mark.parametrize("flavor", get_flavors())
@pytest.mark.database_independent
def test_parse_date_bounds(flavor: str):
    """
    Test that datetime bounds are parsed correctly.
    """
    conn = conns[flavor]
    pipe = mrsm.Pipe('test', 'parse_date_bounds', 'tz', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe('test', 'parse_date_bounds', 'tz', instance=conn, columns={'datetime': 'ts'})
    success, msg = pipe.sync([{'ts': '2024-01-01'}], debug=debug)
    assert success, msg

    success, msg = pipe.sync([{'ts': '2024-01-02'}], debug=debug)
    assert success, msg

    naive_begin = datetime(2024, 1, 1)
    naive_end = datetime(2024, 1, 2)
    aware_begin = datetime(2024, 1, 1, tzinfo=timezone.utc)
    aware_end = datetime(2024, 2, 1, tzinfo=timezone.utc)

    begin, end = pipe.parse_date_bounds(naive_begin, naive_end)
    assert begin.tzinfo is not None
    assert end.tzinfo is not None
    begin, end = pipe.parse_date_bounds(aware_begin, aware_end)
    assert begin.tzinfo is not None
    assert end.tzinfo is not None
    begin, end = pipe.parse_date_bounds(naive_begin, aware_end)
    assert begin.tzinfo is not None
    assert end.tzinfo is not None

    pipe = mrsm.Pipe('test', 'parse_date_bounds', 'naive', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'parse_date_bounds', 'naive',
        instance=conn,
        columns={'datetime': 'ts'},
        dtypes={'ts': 'datetime64[ns]'},
    )

    success, msg = pipe.sync([{'ts': '2024-01-01'}], debug=debug)
    assert success, msg

    success, msg = pipe.sync([{'ts': '2024-01-02'}], debug=debug)
    assert success, msg

    begin, end = pipe.parse_date_bounds(naive_begin, naive_end)
    assert begin.tzinfo is None
    assert end.tzinfo is None
    begin, end = pipe.parse_date_bounds(aware_begin, aware_end)
    assert begin.tzinfo is None
    assert end.tzinfo is None
    begin, end = pipe.parse_date_bounds(naive_begin, aware_end)
    assert begin.tzinfo is None
    assert end.tzinfo is None


@pytest.mark.parametrize("flavor", get_flavors())
def test_distant_datetimes(flavor: str):
    """
    Test that extremely distant datetimes may be synced and compared with existing rows.
    """
    conn = conns[flavor]
    pipe = mrsm.Pipe('test', 'datetimes', 'distant', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'datetimes', 'distant',
        instance=conn,
        columns={
            'datetime': 'ts',
        },
        dtypes={
            'ts': 'datetime64[ms]',
        },
        enforce=True,
    )
    docs = [
        {'ts': datetime(1, 1, 1)},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg

    df = pipe.get_data(debug=debug)
    assert df['ts'][0].year == 1
    ### The existing-table comparison must not subtract past Python's minimum into year zero.
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg
    assert pipe.get_rowcount() == 1


@pytest.mark.parametrize("flavor", get_flavors())
def test_date_as_datetime(flavor: str):
    """
    Test that the `datetime` axis may of type `date`.
    """
    conn = conns[flavor]
    pipe = mrsm.Pipe('test', 'date', 'datetime_column', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'date', 'datetime_column',
        instance=conn,
        columns={
            'datetime': 'day',
            'id': 'id',
        },
        dtypes={
            'day': 'date'
        },
    )

    success, msg = pipe.sync([
        {'day': '2025-07-22', 'id': 1, 'val': 100.1},
        {'day': '2025-07-22', 'id': 2, 'val': 200.2},
    ], debug=debug)
    assert success, msg

    df = pipe.get_data(debug=debug)
    assert 'date32' in str(df.dtypes['day'])


@pytest.mark.parametrize("flavor", get_flavors())
def test_date_inferred(flavor: str):
    """
    Test that `date` objects are automatically detected as `date`.
    """
    conn = conns[flavor]
    pipe = mrsm.Pipe('test', 'date', 'inferred', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'date', 'inferred',
        instance=conn,
        autotime=True,
        columns=['id'],
        dtypes={
            'ts': 'int',
        },
    )

    success, msg = pipe.sync([
        {'day': date(2025, 7, 22), 'id': 1},
        {'day': date(2025, 7, 22), 'id': 2},
    ], debug=debug)
    assert success, msg

    df = pipe.get_data(debug=debug)
    assert 'date32' in str(df.dtypes['day'])
