"""
The `Pipe` methods that wrap an instance connector run in Rust
(`_core.pipe_get_data`, `pipe_get_backtrack_data`, `pipe_get_sync_time`, `pipe_get_rowcount`,
`pipe_infer_dtypes`, `pipe_enforce_dtypes`, `pipe_filter_existing`, `pipe_deduplicate`,
`pipe_fetch`, `pipe_get_backtrack_interval`).

Each scenario runs a call and compares the result with the one the parity-phase Python mode produced,
recorded in `tests/oracle/test_pipe_methods_native.json` (not v4.1.4 output; see `tests/_oracle.py`): the rows, the column order and the
pandas dtype of every column. The calls assert that the binding handled them (a silent
fall-through to a Python body cannot pass).

Instances: SQLite (always), PostgreSQL (`MRSM_TEST_FLAVORS` has `postgis`, an owned `w15l2_` schema), a custom
`@make_connector` instance (`w15lmem`, driven by the Python worker) and Valkey (`MRSM_TEST_FLAVORS`
has `valkey`). The Python `valkey` package is not installed for v4, so a Valkey pipe is compared
with the same data on SQLite (recorded on SQLite).
"""

import os
import uuid
from pathlib import Path
from datetime import datetime, timedelta, timezone

import pytest

import meerschaum as mrsm
from meerschaum import _core
from meerschaum.utils.packages import attempt_import

from tests._ports import service_port
from tests import _oracle as oracle

### The data libraries come from the `mrsm` venv, as for the façade: the recorded dtypes
### depend on the pandas version (3.x), so the replay has to load the same libraries.
attempt_import('pandas', 'pyarrow', 'shapely', 'geopandas', lazy=False)


### Fresh per process/import: isolate xdist workers and concurrent pytest runs.
### The fixed prefix and UUID hex are safe SQL identifiers below PostgreSQL's 63-byte limit.
SCHEMA = 'w15l2_' + uuid.uuid4().hex
START = datetime(2026, 1, 1, tzinfo=timezone.utc)
COLUMNS = {'datetime': 'dt', 'id': 'id'}
DTYPES = {'val': 'float', 'name': 'str'}


def _flavors():
    selected = [
        f.strip()
        for f in os.environ.get('MRSM_TEST_FLAVORS', 'sqlite').split(',')
        if f.strip()
    ]
    kinds = ['sqlite', 'custom']
    if 'postgis' in selected:
        kinds.append('postgis')
    if 'valkey' in selected:
        kinds.append('valkey')
    return kinds


def _rows(n, offset=0):
    return [
        {
            'dt': START + timedelta(hours=i),
            'id': i % 3,
            'val': float(i) / 2,
            'name': f'n{i}',
        }
        for i in range(offset, offset + n)
    ]


@pytest.fixture(scope='module')
def postgis_instance():
    conn = mrsm.get_connector(
        'sql', 'w15l2_postgis',
        flavor='postgis', username='test', password='test1234', database='testdb',
        port=service_port('postgis'), host='localhost', schema=SCHEMA,
    )
    ### A failed CREATE owns nothing; never drop an existing schema on collision.
    assert conn.exec(f'CREATE SCHEMA "{SCHEMA}"') is not None
    try:
        from meerschaum.connectors.sql.tables import get_tables
        get_tables(mrsm_instance=conn, create=True, refresh=True)
        yield conn
    finally:
        assert conn.exec(f'DROP SCHEMA IF EXISTS "{SCHEMA}" CASCADE') is not None


def _resp(command, port=service_port('valkey')):
    import socket
    parts = [part.encode() for part in command]
    payload = f'*{len(parts)}\r\n'.encode() + b''.join(
        f'${len(part)}\r\n'.encode() + part + b'\r\n' for part in parts
    )
    with socket.create_connection(('localhost', port), timeout=10) as sock:
        sock.sendall(payload)
        return sock.recv(1 << 20)


def _valkey_cleanup(pattern):
    import socket
    reply = _resp(['KEYS', pattern])
    keys = [
        line.decode() for line in reply.split(b'\r\n')[1:]
        if line and not line.startswith(b'$') and not line.startswith(b'*')
    ]
    if keys:
        _resp(['DEL', *keys])


def _plugin_venv(name):
    """A plugin's venv: a fresh root has none, and the plugin does not import without it."""
    from meerschaum.utils.venv import init_venv
    from meerschaum.plugins import import_plugins
    assert init_venv(name), f"cannot create the venv of '{name}'"
    ### The plugins import once per process: one that failed for want of its venv is retried.
    import_plugins(name, warn=False)


@pytest.fixture(scope='module', autouse=True)
def plugin_venvs():
    for name in ('w15l_custom', 'w15l2_custom'):
        _plugin_venv(name)


@pytest.fixture(params=_flavors())
def instance(request, tmp_path):
    kind = request.param
    request.node.kind = kind
    if kind == 'sqlite':
        yield mrsm.get_connector(
            'sql', 'w15l2_' + uuid.uuid4().hex[:8],
            flavor='sqlite', database=str(tmp_path / 'w15l2.db'),
        )
    elif kind == 'postgis':
        yield request.getfixturevalue('postgis_instance')
    elif kind == 'custom':
        _plugin_venv('w15l_custom')
        conn = mrsm.get_connector('w15lmem', 'w15l2_' + uuid.uuid4().hex[:6])
        assert conn is not None, "the w15l_custom plugin did not import"
        yield conn
    else:
        from meerschaum.utils.locks import InterProcessLock
        ### The cleanup test clears this module's namespace; it must not run while another
        ### xdist worker is using one of those pipes.
        with InterProcessLock(Path.home() / '.cache' / 'mrsm-w15l2-valkey.lock'):
            yield mrsm.get_connector('valkey', 'w15l2_valkey', host='localhost', port=service_port('valkey'))


@pytest.fixture
def kind(request, instance):
    return request.node.kind


@pytest.fixture
def reference_instance(tmp_path):
    return mrsm.get_connector(
        'sql', 'w15l2_ref_' + uuid.uuid4().hex[:8],
        flavor='sqlite', database=str(tmp_path / 'w15l2_ref.db'),
    )


class Counter:
    """Counts the calls each `_core.pipe_*` binding handled (and the ones it declined)."""

    def __init__(self):
        self.handled = {}
        self.declined = {}


@pytest.fixture
def native_calls(monkeypatch):
    counter = Counter()
    for name in (
        'pipe_get_data', 'pipe_get_data_chunks', 'pipe_get_backtrack_data',
        'pipe_get_sync_time', 'pipe_get_rowcount', 'pipe_infer_dtypes', 'pipe_enforce_dtypes',
        'pipe_filter_existing', 'pipe_deduplicate', 'pipe_fetch',
        'pipe_get_backtrack_interval',
    ):
        original = getattr(_core, name)

        def counting(*args, _original=original, _name=name, **kwargs):
            out = _original(*args, **kwargs)
            bucket = counter.declined if out is NotImplemented else counter.handled
            bucket[_name] = bucket.get(_name, 0) + 1
            return out

        monkeypatch.setattr(_core, name, counting)
    return counter


def _is_null(value):
    try:
        import pandas as pd
        if value is pd.NaT or value is pd.NA:
            return True
    except Exception:
        pass
    return value is None or (isinstance(value, float) and value != value)


def _norm(value):
    if _is_null(value):
        return None
    if hasattr(value, 'wkt'):
        return value.wkt
    if hasattr(value, 'is_nan') and hasattr(value, 'as_tuple') and value.is_nan():
        return 'Decimal(NaN)'
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, datetime):
        return value.isoformat()
    if hasattr(value, 'isoformat') and hasattr(value, 'to_pydatetime'):
        return value.to_pydatetime().isoformat()
    if isinstance(value, dict):
        return {k: _norm(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_norm(v) for v in value]
    return value


def snapshot(obj):
    """A comparable view: rows, column order and the dtype of every column of a frame."""
    if obj is None:
        return None
    if isinstance(obj, tuple):
        return tuple(snapshot(o) for o in obj)
    if isinstance(obj, list):
        return [snapshot(o) for o in obj]
    if isinstance(obj, dict):
        return {k: snapshot(v) for k, v in obj.items()}
    if hasattr(obj, 'dtypes') and hasattr(obj, 'to_dict') and hasattr(obj, 'columns'):
        columns = list(obj.columns)
        if hasattr(obj, 'to_pandas'):
            return {
                'cols': columns,
                'dtypes': [str(t) for t in obj.dtypes],
                'rows': [_norm(row) for row in obj.to_dicts()],
            }
        return {
            'cols': columns,
            'dtypes': [str(t) for t in obj.dtypes],
            'rows': [_norm(row) for row in obj.to_dict('records')],
        }
    if hasattr(obj, 'dtypes') and hasattr(obj, 'to_dicts'):
        return {
            'cols': list(obj.columns),
            'dtypes': [str(t) for t in obj.dtypes],
            'rows': [_norm(row) for row in obj.to_dicts()],
        }
    if hasattr(obj, '__next__'):
        return [snapshot(o) for o in obj]
    return _norm(obj)


def families(snap):
    """A snapshot with the pandas backend of every dtype reduced to its family."""
    if isinstance(snap, dict) and 'dtypes' in snap:
        def family(dtype):
            name = dtype.lower().replace('[pyarrow]', '').replace('large_', '')
            if name.startswith('timestamp') or name.startswith('datetime'):
                return 'datetime'
            if name.startswith('int') or name.startswith('uint'):
                return 'int'
            if name.startswith('float') or name == 'double':
                return 'float'
            if name in ('string', 'object', 'str'):
                return 'str'
            return name
        return {**snap, 'dtypes': [family(t) for t in snap['dtypes']]}
    return snap


def by_column(snap):
    """
    A snapshot with the columns in alphabetical order (Valkey stores documents as hashes and
    returns their columns in the hash's order; the sets of columns, rows and dtypes are equal).
    """
    if isinstance(snap, list):
        return [by_column(s) for s in snap]
    if isinstance(snap, dict) and 'cols' in snap:
        order = sorted(range(len(snap['cols'])), key=lambda i: snap['cols'][i])
        return {
            'cols': [snap['cols'][i] for i in order],
            'dtypes': [snap['dtypes'][i] for i in order],
            'rows': snap['rows'],
        }
    return snap


def _pipe(instance, label=None, parameters=None, columns=None, **kwargs):
    params = dict(parameters or {})
    dtypes = {**DTYPES, **params.pop('dtypes', {})}
    return mrsm.Pipe(
        'w15l2', label or 'x' + uuid.uuid4().hex[:8], instance=instance,
        columns=columns or COLUMNS, dtypes=dtypes, parameters=params, **kwargs,
    )


def _loaded(instance, n=12, label=None, **kwargs):
    """A pipe with `n` rows."""
    pipe = _pipe(instance, label, **kwargs)
    pipe.delete()
    pipe = _pipe(instance, pipe.metric_key, **kwargs)
    success, message = pipe.sync(_rows(n))
    assert success, message
    return pipe


def _without_dtypes(result):
    """Drop the `dtypes` of a snapshot, or of every snapshot of a list of chunks (in place)."""
    for item in (result if isinstance(result, list) else [result]):
        if isinstance(item, dict):
            item.pop('dtypes', None)


def _compare(kind, instance, op, native_calls, binding, n=12, normalize=None,
             expected_transform=None, **kwargs):
    """
    `op(pipe)` compared with the recorded Python-mode result (on the pipe itself, or on SQLite for Valkey).
    Returns the snapshot after asserting the equality and that `binding` handled a call.
    """
    pipe = _loaded(instance, n=n, **kwargs)
    try:
        expected = oracle.expected()
        if expected_transform is not None:
            expected = expected_transform(expected)
        before = native_calls.handled.get(binding, 0)
        actual = snapshot(op(pipe))
        assert native_calls.handled.get(binding, 0) > before, native_calls.declined
        if kind == 'valkey':
            actual, expected = by_column(actual), by_column(expected)
            ### A Valkey frame has v4's JSON-built nullable dtypes (`Int64`, `Float64`, ...), not
            ### SQLite's: those are compared with the released v4 connector in
            ### `tests/test_valkey_connector.py::test_pipe_get_data_dtypes_match_the_v4_connector`.
            _without_dtypes(actual)
            _without_dtypes(expected)
        if normalize is not None:
            actual, expected = normalize(actual), normalize(expected)
        assert actual == expected
        return actual
    finally:
        pipe.delete()


def _fetched(result):
    """Chunks of a fetch as `(columns, rows without the datetime axis)`: the Rust driver parses
    timestamps where SQLAlchemy over SQLite hands back text (PARITY.md, `Pipe` methods)."""
    chunks = list(result) if hasattr(result, '__next__') else [result]
    out = []
    for chunk in chunks:
        if chunk is None:
            out.append(None)
            continue
        out.append((
            list(chunk.columns),
            [
                {k: _norm(v) for k, v in row.items() if k != 'dt'}
                for row in chunk.to_dict('records')
            ],
        ))
    return out
