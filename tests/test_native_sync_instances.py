"""Native sync on memory, server, custom and API instances, including numeric round trips."""

import copy
import os
import subprocess
import sys
import uuid
from datetime import timedelta
from decimal import Decimal

import pytest

import meerschaum as mrsm

from tests import _native_sync
from tests._ports import service_port
from tests._schema import create_schema
from tests import _oracle as oracle
from tests._native_sync import COLUMNS, START, _compare, _docs, _fresh_pipe, _rows, _run

plugin_venvs = _native_sync.plugin_venvs
native_calls = _native_sync.native_calls

EXTRA_INSTANCES = ['memory']


@pytest.fixture(params=EXTRA_INSTANCES)
def other_instance(request, tmp_path):
    if request.param == 'memory':
        yield mrsm.get_connector(
            'sql', 'w15l_mem_' + uuid.uuid4().hex[:8], flavor='sqlite', database=':memory:',
        )
        return


def test_in_memory_instances_sync_natively(other_instance, native_calls):
    params = {'columns': COLUMNS, 'dtypes': {'val': 'float', 'name': 'str'}}
    steps = [(_rows(6), {}), (_rows(6), {}), (_rows(8, offset=2), {})]
    _compare(other_instance, 'other_docs', params, steps, native_calls)


def _server_instance(flavor, tmp_path=None):
    if flavor == 'duckdb':
        return mrsm.get_connector(
            'sql', 'w15l_duck_' + uuid.uuid4().hex[:6],
            flavor='duckdb', database=str(tmp_path / 'w15l.duckdb'),
        )
    if flavor == 'mssql':
        return mrsm.get_connector(
            'sql', 'w15l_mssql',
            flavor='mssql', username='sa', password='supersecureSECRETPASSWORD123!',
            database='master', port=service_port('mssql'), host='localhost', schema='dbo',
        )
    if flavor == 'oracle':
        return mrsm.get_connector(
            'sql', 'w15l_oracle',
            flavor='oracle', host='localhost', database='xe', username='system',
            password='oracle', port=service_port('oracle'),
        )
    raise ValueError(flavor)


@pytest.mark.parametrize('flavor', ['duckdb', 'mssql', 'oracle'])
def test_duckdb_mssql_and_oracle_instances_sync_natively(flavor, native_calls, tmp_path):
    """
    The Rust Pipe flow handles `duckdb`, `mssql` and `oracle`: rows and counts equal the
    recorded Python mode on SQLite. In a full SDK, DuckDB shares its public Python driver
    transport with SQLAlchemy; MSSQL and Oracle use their Rust drivers. The DuckDB native-only
    path without optional Python packages is covered by test_duckdb_root.py.
    """
    if flavor != 'duckdb' and flavor not in os.environ.get('MRSM_TEST_FLAVORS', 'sqlite').split(','):
        pytest.skip(f"set MRSM_TEST_FLAVORS to include {flavor}")
    if flavor == 'oracle':
        from meerschaum.connectors.sql._SQLConnector import _oracle_client_available
        if not _oracle_client_available():
            pytest.skip("the Oracle client library (libclntsh) is not installed")
    params = {'columns': COLUMNS, 'dtypes': {'val': 'float', 'name': 'str'}}
    steps = [(_rows(6), {}), (_rows(6), {}), (_rows(8, offset=2), {})]
    # The recorded result is the SQLite-instance run of this scenario, which does not depend on the
    # instance flavor: the `[duckdb]` and `[mssql]` nodes are byte-identical, and `[oracle]` (no v4
    # Oracle driver where it was recorded) reads the same node instead of a hand-extended copy.
    expected = oracle.expected(
        'tests/test_native_sync.py::test_duckdb_mssql_and_oracle_instances_sync_natively[duckdb]'
    )
    instance = _server_instance(flavor, tmp_path)
    handled = native_calls.handled
    actual = _run(instance, f'w15l_{flavor}', params, steps)
    assert native_calls.handled - handled == len(steps), native_calls.declined
    for (exp_tuple, exp_state), (act_tuple, act_state) in zip(expected, actual):
        assert act_tuple[0] == exp_tuple[0] is True
        assert act_tuple[1] == exp_tuple[1]
        key = lambda doc: (doc['id'], doc['name'])  # noqa: E731
        strip = lambda docs: sorted(  # noqa: E731
            ({k: v for k, v in doc.items() if k != 'dt'} for doc in docs), key=key,
        )
        assert strip(act_state['docs']) == strip(exp_state['docs'])
    _fresh_pipe(instance, f'w15l_{flavor}', **params)


def test_a_custom_instance_connector_syncs_through_the_worker(native_calls):
    """`@make_connector` instances (`IS_INSTANCE = True`) are driven by the worker adapter."""
    def outcome():
        instance = mrsm.get_connector('w15lmem', f'w15l_{uuid.uuid4().hex[:6]}')
        pipe = mrsm.Pipe('w13h', 'w15l_custom_instance', instance=instance, columns=COLUMNS)
        first = tuple(pipe.sync(_rows(4)))
        return (first, len(pipe.get_data(as_docs=True) or []))

    expected = oracle.expected()
    actual = outcome()
    assert native_calls.handled == 1, native_calls.declined
    assert actual[0][0] is True
    assert actual == expected


def _resp_keys(pattern, port=service_port('valkey')):
    """`KEYS pattern` over a raw RESP socket (no valkey package needed)."""
    import socket
    command = f'*2\r\n$4\r\nKEYS\r\n${len(pattern)}\r\n{pattern}\r\n'.encode()
    with socket.create_connection(('localhost', port), timeout=10) as sock:
        sock.sendall(command)
        data = b''
        while not data.endswith(b'\r\n') or data.startswith(b'*') and data.count(b'\r\n') < 1:
            chunk = sock.recv(65536)
            if not chunk:
                break
            data += chunk
            if data.startswith(b'*0\r\n'):
                break
            header, _, rest = data.partition(b'\r\n')
            expected = int(header[1:])
            if rest.count(b'\r\n') >= 2 * expected:
                break
    lines = data.split(b'\r\n')
    return [line.decode() for line in lines[1:] if line and not line.startswith(b'$')]


def _resp_delete(patterns, port=service_port('valkey')):
    import socket
    for pattern in patterns:
        keys = _resp_keys(pattern, port=port)
        if not keys:
            continue
        parts = [b'DEL'] + [key.encode() for key in keys]
        command = f'*{len(parts)}\r\n'.encode() + b''.join(
            f'${len(part)}\r\n'.encode() + part + b'\r\n' for part in parts
        )
        with socket.create_connection(('localhost', port), timeout=10) as sock:
            sock.sendall(command)
            sock.recv(1024)


def test_a_valkey_instance_syncs_natively(native_calls):
    """The Rust `ValkeyConnector` is the instance: rows land under the pipe's index keys."""
    if 'valkey' not in os.environ.get('MRSM_TEST_FLAVORS', 'sqlite').split(','):
        pytest.skip("set MRSM_TEST_FLAVORS to include valkey")
    instance = mrsm.get_connector('valkey', 'w15l_valkey', host='localhost', port=service_port('valkey'))
    pipe = mrsm.Pipe(
        'w13h', 'w15l_valkey_' + uuid.uuid4().hex[:6], instance=instance, columns=COLUMNS,
    )
    pattern = f'{pipe.target}:indices:*'
    result = pipe.sync(_rows(5))
    assert result[0] is True, result
    assert native_calls.handled == 1, native_calls.declined
    assert len(_resp_keys(pattern)) == 5
    again = pipe.sync(_rows(5))
    assert again[0] is True
    assert len(_resp_keys(pattern)) == 5
    _resp_delete([f'{pipe.target}*', f'mrsm_pipe:w13h:{pipe.metric_key}:*'])


@pytest.fixture(scope='module')
def api_server():
    """A loopback `mrsm start api` (random port, temporary root; never 8989)."""
    from tests._binary import binary_or_skip
    binary_or_skip()
    from tests.console.conftest import Server
    server = Server('w15l-sync', native=False)
    try:
        server.start()
    except Exception as e:
        server.stop()
        pytest.skip(f"cannot start a loopback API server: {e}")
    yield server
    server.stop()


def test_an_api_instance_syncs_natively(api_server, native_calls):
    """The Rust `APIConnector` is the instance and leaves the rows v4 leaves on the server."""
    from tests.console.conftest import USERNAME, PASSWORD

    def outcome():
        instance = mrsm.get_connector(
            'api', 'w15l_api',
            host='127.0.0.1', port=api_server.port, username=USERNAME, password=PASSWORD,
            protocol='http',
        )
        pipe = mrsm.Pipe(
            'w13h', 'w15l_api', instance=instance, columns=COLUMNS,
            dtypes={'val': 'float', 'name': 'str'},
        )
        pipe.delete()
        pipe = mrsm.Pipe(
            'w13h', 'w15l_api', instance=instance, columns=COLUMNS,
            dtypes={'val': 'float', 'name': 'str'},
        )
        first = tuple(pipe.sync(_rows(4)))
        second = tuple(pipe.sync(_rows(6, offset=2)))
        result = (first[0], second[0], sorted(d['id'] for d in _docs(pipe)))
        pipe.delete()
        return result

    expected = oracle.expected()
    actual = outcome()
    assert native_calls.handled == 2, native_calls.declined
    assert actual[:2] == (True, True)
    assert actual == expected


def _numeric_instance(flavor, tmp_path):
    if flavor == 'sqlite':
        return mrsm.get_connector(
            'sql', 'w15l_num_' + uuid.uuid4().hex[:8],
            flavor='sqlite', database=str(tmp_path / 'num.db'),
        )
    selected = os.environ.get('MRSM_TEST_FLAVORS', 'sqlite').split(',')
    if flavor not in selected:
        pytest.skip(f"set MRSM_TEST_FLAVORS to include {flavor}")
    if flavor == 'postgis':
        return mrsm.get_connector(
            'sql', 'w15l_num_postgis',
            flavor='postgis', username='test', password='test1234', database='testdb',
            port=service_port('postgis'), host='localhost', schema='w15l_num',
        )
    if flavor == 'mariadb':
        return mrsm.get_connector(
            'sql', 'w15l_num_mariadb',
            flavor='mariadb', username='test', password='test1234', database='testdb',
            port=service_port('mariadb'), host='localhost',
        )
    if flavor == 'mysql':
        return mrsm.get_connector(
            'sql', 'w15l_num_mysql',
            flavor='mysql', username='root', password='my-secret-pw', database='mysql',
            port=service_port('mysql'), host='localhost',
        )
    raise ValueError(flavor)


NUMERIC_VALUES = [
    Decimal('3'), Decimal('2.5'), Decimal('-0.10'),
]
FORTY_DIGITS = Decimal('1234567890123456789012345678901234567890')


@pytest.mark.parametrize('flavor', ['sqlite', 'postgis', 'mariadb', 'mysql'])
def test_numeric_values_read_back_like_v4(flavor, tmp_path, native_calls):
    """
    Each `numeric` value keeps the scale the database stored (`3`, `2.5`, `-0.10`), as v4
    reads them: a PostgreSQL `NUMERIC` of unconstrained scale used to come back padded to the
    widest scale of the result (`Decimal('3.0')`). A 40-digit value only fits PostgreSQL.
    """
    instance = _numeric_instance(flavor, tmp_path)
    if flavor == 'postgis':
        create_schema(instance, 'w15l_num')
    values = list(NUMERIC_VALUES) + ([FORTY_DIGITS] if flavor == 'postgis' else [])
    docs = [
        {'dt': START + timedelta(hours=i), 'id': i, 'n': value}
        for i, value in enumerate(values)
    ]
    def outcome():
        pipe = mrsm.Pipe(
            'w15l', 'numeric', flavor, instance=instance,
            columns=COLUMNS, dtypes={'n': 'numeric'},
        )
        pipe.delete()
        pipe = mrsm.Pipe(
            'w15l', 'numeric', flavor, instance=instance,
            columns=COLUMNS, dtypes={'n': 'numeric'},
        )
        assert pipe.sync(copy.deepcopy(docs))[0]
        frame = pipe.get_data()
        result = (
            [repr(d['n']) for d in sorted(_docs(pipe), key=lambda d: d['id'])],
            sorted(repr(v) for v in frame['n'].tolist()),
        )
        pipe.delete()
        return result

    expected = oracle.expected()
    actual = outcome()
    assert actual == expected
    if flavor == 'postgis':
        assert "Decimal('2.5')" in actual[0]
        assert f"Decimal('{FORTY_DIGITS}')" in actual[0]


def test_in_memory_sqlite_is_one_database_for_pipes_and_sqlalchemy(native_calls):
    """
    `Pipe` methods (the Rust pool) and `read()` / `exec()` / `.engine` (SQLAlchemy) open one
    database, so they see the same tables (W15L-007 is gone).
    """
    pytest.importorskip('sqlalchemy')
    from meerschaum.utils.sql import sql_item_name
    conn = mrsm.get_connector(
        'sql', 'w15l_shared_' + uuid.uuid4().hex[:6], flavor='sqlite', database=':memory:',
    )
    assert conn.URI.startswith('sqlite:///') and 'mrsm_mem_' in conn.URI
    pipe = mrsm.Pipe('w13h', 'w15l_shared', instance=conn, columns=COLUMNS)
    assert pipe.sync(_rows(4))[0]
    assert native_calls.handled == 1, native_calls.declined
    table = sql_item_name(pipe.target, 'sqlite', None)
    assert int(conn.value(f'SELECT COUNT(*) FROM {table}')) == 4
    ### A table SQLAlchemy creates is visible to the Pipe methods' pool.
    conn.exec('CREATE TABLE w15l_made_by_sqlalchemy (a INTEGER)')
    conn.exec('INSERT INTO w15l_made_by_sqlalchemy VALUES (7)')
    other = mrsm.Pipe(
        'w13h', 'w15l_shared_other', instance=conn, columns=COLUMNS,
        parameters={'target': 'w15l_made_by_sqlalchemy'},
    )
    assert other.get_rowcount() == 1
    assert _docs(pipe) and len(_docs(pipe)) == 4


def test_postgres_numeric_special_values_read_back_like_v4(tmp_path):
    """`NaN` / `Infinity` / `-Infinity` read from a `NUMERIC` column are `Decimal` objects."""
    instance = _numeric_instance('postgis', tmp_path)
    create_schema(instance, 'w15l_num')
    def outcome():
        pipe = mrsm.Pipe(
            'w15l', 'numeric_special', instance=instance,
            columns=COLUMNS, dtypes={'n': 'numeric'},
        )
        pipe.delete()
        pipe = mrsm.Pipe(
            'w15l', 'numeric_special', instance=instance,
            columns=COLUMNS, dtypes={'n': 'numeric'},
        )
        assert pipe.sync([{'dt': START, 'id': 0, 'n': Decimal('1.5')}])[0]
        from meerschaum.utils.sql import sql_item_name
        table = sql_item_name(pipe.target, 'postgis', 'w15l_num')
        specials = ("'NaN'::numeric", "'Infinity'::numeric", "'-Infinity'::numeric", 'NULL')
        for i, special in enumerate(specials, start=1):
            instance.exec(
                f"INSERT INTO {table} (dt, id, n) VALUES "
                f"('2026-01-01 0{i}:00:00+00', {i}, {special})"
            )
        pipe._invalidate_cache(hard=True)
        ### The instance's documents (`Pipe.get_data(as_docs=True)` adds nothing to them).
        result = [
            repr(d['n'])
            for d in sorted(pipe.instance_connector.get_pipe_docs(pipe), key=lambda d: d['id'])
        ]
        pipe.delete()
        return result

    expected = oracle.expected()
    actual = outcome()
    assert actual == expected
    assert actual[1:] == [
        "Decimal('NaN')", "Decimal('Infinity')", "Decimal('-Infinity')", 'None',
    ]


@pytest.mark.parametrize('flavor', ['sqlite', 'postgis', 'mariadb', 'mysql'])
def test_nan_and_infinity_numerics_are_stored_like_v4(flavor, tmp_path, native_calls):
    """
    v4.1.4 stores `Decimal('NaN')` (and `None`) as SQL NULL and `Decimal('±Infinity')` as the
    value where the column can hold it (PostgreSQL `NUMERIC`, SQLite text); the MySQL family
    cannot store an infinity and the sync fails in both implementations (PARITY.md, W15L-012).
    """
    pytest.importorskip('sqlalchemy')
    from meerschaum.utils.sql import sql_item_name
    instance = _numeric_instance(flavor, tmp_path)
    if flavor == 'postgis':
        create_schema(instance, 'w15l_num')
    specials = [Decimal('NaN'), None]
    if flavor in ('sqlite', 'postgis'):
        specials += [Decimal('Infinity'), Decimal('-Infinity')]
    docs = [{'dt': START, 'id': 0, 'n': Decimal('1.5')}] + [
        {'dt': START + timedelta(hours=i), 'id': i, 'n': value}
        for i, value in enumerate(specials, start=1)
    ]
    def outcome():
        make = lambda: mrsm.Pipe(  # noqa: E731
            'w15l', 'nan_inf', flavor, instance=instance,
            columns=COLUMNS, dtypes={'n': 'numeric'},
        )
        pipe = make()
        pipe.delete()
        pipe = make()
        assert pipe.sync(copy.deepcopy(docs))[0]
        table = sql_item_name(pipe.target, instance.flavor, instance.get_pipe_schema(pipe))
        cast = 'CHAR' if flavor in ('mariadb', 'mysql') else 'TEXT'
        rows = instance.read(
            f'SELECT id, CAST(n AS {cast}) AS txt, '
            f'CASE WHEN n IS NULL THEN 1 ELSE 0 END AS nullflag FROM {table} ORDER BY id'
        )
        result = (
            [(r['id'], r['txt'] if r['txt'] == r['txt'] else None, r['nullflag'])
             for r in rows.to_dict(orient='records')],
            [repr(d.get('n')) for d in pipe.instance_connector.get_pipe_docs(pipe)],
        )
        pipe.delete()
        return result

    expected = oracle.expected()
    actual = outcome()
    assert actual == expected
    stored = actual[0]
    assert stored[1][2] == 1 and stored[2][2] == 1  # NaN and None are NULL
    if flavor in ('sqlite', 'postgis'):
        assert [row[1] for row in stored[3:]] == ['Infinity', '-Infinity']


def test_a_forked_child_does_not_delete_the_memory_database(tmp_path):
    """The `sql:memory` file is removed by the process that created it only."""
    code = '''
import os, sys
import meerschaum as mrsm
conn = mrsm.get_connector('sql', 'w15l_fork', flavor='sqlite', database=':memory:')
path = conn._shared_memory_database()
conn.exec('CREATE TABLE forked (a INTEGER)')
pid = os.fork()
if pid == 0:
    sys.exit(0)   # a normal exit runs the child's finalizers
os.waitpid(pid, 0)
assert os.path.exists(path), 'the forked child deleted the parent database'
assert int(conn.value('SELECT COUNT(*) FROM sqlite_master')) == 1
print('FORK_OK', path)
'''
    env = {k: v for k, v in os.environ.items() if not k.startswith('MRSM_')}
    env.update({
        'MRSM_ROOT_DIR': os.environ['MRSM_ROOT_DIR'],
        'MRSM_PLUGINS_DIR': str(tmp_path),
        'PYTHONPATH': os.getcwd(),
    })
    done = subprocess.run(
        [sys.executable, '-c', code], env=env, capture_output=True, text=True, timeout=180,
    )
    assert 'FORK_OK' in done.stdout, done.stdout + done.stderr
    path = done.stdout.split('FORK_OK', 1)[1].strip()
    assert not os.path.exists(path), 'the creating process left its database behind'
