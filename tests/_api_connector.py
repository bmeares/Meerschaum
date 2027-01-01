"""API connector setup, subprocesses and recorded client calls for comparison with v4."""

from __future__ import annotations

import os
import sys
import json
import pathlib
import subprocess
import tarfile
import tempfile
from datetime import datetime

import meerschaum as mrsm
from meerschaum.connectors.api import APIConnector

REPO = pathlib.Path(__file__).resolve().parents[1]
RECORDING = REPO / 'tests/fixtures/api_connector.json'


def _recording(case, tag=''):
    """Replay v4.1.4 with the unique names used by this test."""
    return json.loads(RECORDING.read_text().replace('{tag}', tag))[case]


def _scratch() -> str:
    base = pathlib.Path.home() / '.cache' / 'mrsm-w16-s'
    base.mkdir(parents=True, exist_ok=True)
    return str(base)


def _connector(label, **kw):
    """An `api:<label>` connector the registry knows (`Job` resolves its executor by keys)."""
    return mrsm.get_connector('api', label, **kw)


def _run_child(code: str, *, dataframe: str | None = None) -> subprocess.CompletedProcess:
    root = tempfile.mkdtemp(prefix='mrsm-w16s-child-', dir=_scratch())
    env = {
        key: val for key, val in os.environ.items()
        if not key.startswith('MRSM_') and key not in ('TMUX', 'TMUX_PANE')
    }
    env.update({
        'PYTHONPATH': str(REPO),
        'MRSM_ROOT_DIR': root,
        'MRSM_PLUGINS_DIR': str(pathlib.Path(root) / 'plugins'),
        'MRSM_NO_AUTO_INSTALL': '1',
    })
    if dataframe is not None:
        env['MRSM_DATAFRAME'] = dataframe
    return subprocess.run(
        [sys.executable, '-c', code], env=env, cwd=root,
        capture_output=True, text=True, timeout=180,
    )


def _recorded_calls(host, port, username, password, tag):
    import re

    def family(dtype):
        text = str(dtype).lower()
        for key in ('datetime', 'int', 'float', 'bool'):
            if key in text:
                return key
        return 'object'

    def norm(x):
        if isinstance(x, datetime):
            return 'dt:' + x.isoformat()
        if isinstance(x, (list, tuple)):
            return [norm(i) for i in x]
        if isinstance(x, dict):
            return {str(k): norm(v) for k, v in x.items()}
        if isinstance(x, str):
            if x.startswith('Failed to post a chunk'):
                ### The transport's error text (`requests` / `reqwest`) is its own.
                x = x.split('\n')[0]
            return re.sub(r'It took [^ ]+( [^ ]+)? to sync', 'It took X to sync', x)
        if hasattr(x, 'columns') and hasattr(x, 'dtypes'):
            return {
                'df': {c: family(x[c].dtype) for c in x.columns},
                'rows': [
                    [norm(None if v != v else v.isoformat() if hasattr(v, 'isoformat') else v)
                     for v in row]
                    for row in x.astype(object).values.tolist()
                ],
            }
        if x is None or isinstance(x, (bool, int, float)):
            return x
        return repr(x)

    out = {}
    conn = APIConnector(
        'oracle' + tag, host=host, port=port, protocol='http',
        username=username, password=password,
    )

    def rec(name, fn):
        try:
            out[name] = norm(fn())
        except Exception as e:
            kind = type(e).__name__
            ### `error()` raises `Exception`; the Rust client raises its subclass `RuntimeError`.
            out[name] = {'raised': (
                'ConnectionError' if 'Connection' in kind
                else 'Exception' if kind == 'RuntimeError' else kind
            )}

    pipe = mrsm.Pipe(
        'w16s', 'oracle' + tag, instance=conn,
        columns={'datetime': 'dt', 'id': 'id'},
        dtypes={'dt': 'datetime', 'id': 'int', 'val': 'float', 'name': 'str'},
    )
    docs = [
        {'dt': datetime(2024, 1, 1 + i), 'id': i, 'val': i / 2, 'name': f'n{i}'}
        for i in range(5)
    ]
    rec('exists_0', lambda: conn.pipe_exists(pipe))
    rec('id_0', lambda: conn.get_pipe_id(pipe))
    rec('attributes_0', lambda: conn.get_pipe_attributes(pipe))
    rec('data_0', lambda: conn.get_pipe_data(pipe))
    rec('docs_0', lambda: conn.get_pipe_docs(pipe))
    rec('rowcount_0', lambda: conn.get_pipe_rowcount(pipe))
    rec('sync_time_0', lambda: conn.get_sync_time(pipe))
    rec('types_0', lambda: conn.get_pipe_columns_types(pipe))
    rec('register', lambda: conn.register_pipe(pipe))
    rec('register_again', lambda: conn.register_pipe(pipe))
    rec('id_type', lambda: type(conn.get_pipe_id(pipe)).__name__)
    rec('attributes', lambda: conn.get_pipe_attributes(pipe)['parameters'])
    ### v4 only takes a DataFrame (`df.columns` is read before anything else).
    import pandas as pd
    df = pd.DataFrame(docs)
    rec('sync', lambda: conn.sync_pipe(pipe, df))
    rec('sync_again', lambda: conn.sync_pipe(pipe, df))
    rec('sync_chunks', lambda: conn.sync_pipe(pipe, df, chunksize=2))
    rec('sync_none', lambda: conn.sync_pipe(pipe, None))
    rec('exists', lambda: conn.pipe_exists(pipe))
    rec('rowcount', lambda: conn.get_pipe_rowcount(pipe))
    rec('rowcount_begin', lambda: conn.get_pipe_rowcount(pipe, begin=datetime(2024, 1, 3)))
    rec('rowcount_end', lambda: conn.get_pipe_rowcount(pipe, end='2024-01-03'))
    rec('rowcount_params', lambda: conn.get_pipe_rowcount(pipe, params={'id': [0, 1]}))
    rec('data', lambda: conn.get_pipe_data(pipe))
    rec('data_select', lambda: conn.get_pipe_data(pipe, select_columns=['id', 'val'], params={'id': 3}))
    rec('data_omit', lambda: conn.get_pipe_data(pipe, omit_columns=['name'], end=datetime(2024, 1, 3)))
    rec('data_missing_params', lambda: conn.get_pipe_data(pipe, params={'id': 99}))
    rec('docs', lambda: conn.get_pipe_docs(pipe))
    rec('docs_desc', lambda: conn.get_pipe_docs(pipe, order='desc', limit=2))
    rec('docs_params', lambda: conn.get_pipe_docs(pipe, params={'id': 99}))
    rec('sync_time', lambda: conn.get_sync_time(pipe))
    rec('sync_time_oldest', lambda: conn.get_sync_time(pipe, newest=False))
    rec('sync_time_params', lambda: conn.get_sync_time(pipe, params={'id': 1}))
    rec('types', lambda: conn.get_pipe_columns_types(pipe))
    rec('indices_keys', lambda: sorted(conn.get_pipe_columns_indices(pipe) or {}))
    ### The v4 class does not expose `get_pipe_index_names` (its module defines it).
    rec('index_names_type', lambda: type(conn.get_pipe_index_names(pipe)).__name__
        if hasattr(conn, 'get_pipe_index_names') else 'dict')
    rec('size_type', lambda: type(conn.get_pipe_size(pipe)).__name__)
    rec('keys', lambda: sorted(
        (v[0], v[1], v[2])
        for v in conn.fetch_pipes_keys(connector_keys=['w16s'], metric_keys=['oracle' + tag]).values()
    ))
    rec('keys_none', lambda: conn.fetch_pipes_keys(metric_keys=['no_such_' + tag]))
    rec('clear_params', lambda: conn.clear_pipe(pipe, params={'id': 4}))
    rec('rowcount_after_clear', lambda: conn.get_pipe_rowcount(pipe))
    rec('clear_range', lambda: conn.clear_pipe(pipe, begin=datetime(2024, 1, 2), end=datetime(2024, 1, 3)))
    rec('rowcount_after_range', lambda: conn.get_pipe_rowcount(pipe))
    rec('delete_cache', lambda: conn.delete_pipe_cache(pipe))
    rec('drop', lambda: conn.drop_pipe(pipe))
    rec('exists_after_drop', lambda: conn.pipe_exists(pipe))
    rec('edit', lambda: conn.edit_pipe(pipe))
    rec('delete', lambda: conn.delete_pipe(pipe))
    rec('id_after_delete', lambda: conn.get_pipe_id(pipe))
    rec('attributes_after_delete', lambda: conn.get_pipe_attributes(pipe))

    for method, args in (
        ('vacuum_pipe', ()), ('analyze_pipe', ()), ('compress_pipe', ()),
        ('decompress_pipe', ()), ('partition_pipe', ()),
    ):
        rec(method, lambda: getattr(conn, method)(pipe))

    rec('actions', lambda: sorted(a for a in conn.get_actions().json() if a in ('show', 'sync', 'start')))
    rec('version', lambda: type(conn.get_mrsm_version()).__name__)
    rec('chaining', lambda: conn.get_chaining_status())
    rec('login', lambda: conn.login()[0])
    rec('test_connection', lambda: conn.test_connection())
    rec('users_has_admin', lambda: username in conn.get_users())
    rec('plugins_type', lambda: type(conn.get_plugins()).__name__)
    rec('job_exists_0', lambda: conn.get_job_exists('w16s-or-' + tag))
    rec('job_metadata_0', lambda: conn.get_job_metadata('w16s-or-' + tag))
    rec('job_status_0', lambda: conn.get_job_status('w16s-or-' + tag))
    rec('job_logs_0', lambda: conn.get_logs('w16s-or-' + tag))
    rec('job_create', lambda: conn.create_job('w16s-or-' + tag, ['show', 'version']))
    rec('job_exists', lambda: conn.get_job_exists('w16s-or-' + tag))
    rec('job_delete', lambda: conn.delete_job('w16s-or-' + tag))
    rec('job_delete_again', lambda: conn.delete_job('w16s-or-' + tag)[0])
    rec('job_stop_missing', lambda: conn.stop_job('w16s-or-' + tag))

    bad = APIConnector(
        'oraclebad' + tag, host=host, port=port, protocol='http',
        username='nobody', password='wrong',
    )
    rec('bad_login', lambda: bad.login(warn=False))
    rec('bad_exists', lambda: bad.pipe_exists(pipe))
    rec('bad_keys', lambda: bad.fetch_pipes_keys())

    dead = APIConnector('oracledead' + tag, host='127.0.0.1', port=1, protocol='http')
    rec('dead_exists', lambda: dead.pipe_exists(pipe))
    rec('dead_attributes', lambda: dead.get_pipe_attributes(pipe))
    rec('dead_rowcount', lambda: dead.get_pipe_rowcount(pipe))
    rec('dead_sync', lambda: dead.sync_pipe(pipe, df))
    rec('dead_version', lambda: dead.get_mrsm_version())
    rec('dead_chaining', lambda: dead.get_chaining_status())
    rec('dead_test', lambda: dead.test_connection())
    return out


def _recorded_accounts(host, port, username, password, tag):
    from meerschaum.core import User, Token

    def norm(x):
        if isinstance(x, datetime):
            return 'dt'
        if isinstance(x, (list, tuple)):
            return [norm(i) for i in x]
        if isinstance(x, dict):
            return {str(k): norm(v) for k, v in x.items()}
        if hasattr(x, 'label') and hasattr(x, 'scopes'):
            return {'label': x.label, 'scopes': list(x.scopes), 'is_valid': x.is_valid}
        if x is None or isinstance(x, (bool, int, float, str)):
            return x
        return repr(x)

    out = {}
    conn = APIConnector(
        'acc' + tag, host=host, port=port, protocol='http', username=username, password=password,
    )

    def rec(name, fn):
        try:
            out[name] = norm(fn())
        except Exception as e:
            kind = type(e).__name__
            out[name] = {'raised': 'Exception' if kind == 'RuntimeError' else kind}

    name = 'w16sacc' + tag
    user = User(name, 'pw-' + tag, instance=conn, email=name + '@example.com')
    rec('users_0', lambda: name in conn.get_users())
    rec('user_id_0', lambda: conn.get_user_id(user))
    rec('register_user', lambda: conn.register_user(user))
    rec('register_user_again', lambda: conn.register_user(user)[0])
    rec('users_1', lambda: name in conn.get_users())
    rec('user_id_type', lambda: type(conn.get_user_id(user)).__name__)
    rec('user_attributes', lambda: conn.get_user_attributes(user))
    rec('user_type', lambda: conn.get_user_type(user))
    rec('user_hash_type', lambda: type(conn.get_user_password_hash(user)).__name__)
    rec('edit_user', lambda: conn.edit_user(user))
    rec('delete_user', lambda: conn.delete_user(user))
    rec('users_2', lambda: name in conn.get_users())
    rec('delete_user_again', lambda: conn.delete_user(user)[0])

    tmp = pathlib.Path(tempfile.mkdtemp())
    pname = 'w16sp' + tag
    (tmp / (pname + '.py')).write_text("__version__ = '0.0.1'\n")
    archive = tmp / (pname + '.tar.gz')
    with tarfile.open(archive, 'w:gz') as tar:
        tar.add(tmp / (pname + '.py'), arcname=pname + '/__init__.py')
    class P:
        def __init__(self):
            self.name = pname
            self.version = '0.0.1'
            self.attributes = {'description': 'w16s'}
            self.user_id = None
            self.archive_path = archive
        def make_tar(self, debug=False):
            return archive
        def __str__(self):
            return pname
    plugin = P()
    rec('plugins_0', lambda: pname in conn.get_plugins())
    rec('plugin_version_0', lambda: conn.get_plugin_version(plugin))
    rec('plugin_attributes_0', lambda: conn.get_plugin_attributes(plugin))
    rec('register_plugin', lambda: conn.register_plugin(plugin))
    rec('register_plugin_again', lambda: conn.register_plugin(plugin)[0])
    rec('plugins_1', lambda: pname in conn.get_plugins())
    rec('plugins_search', lambda: pname in conn.get_plugins(search_term=pname[:6]))
    rec('plugins_search_no', lambda: pname in conn.get_plugins(search_term='zzz'))
    rec('plugin_version', lambda: conn.get_plugin_version(plugin))
    rec('plugin_attributes', lambda: conn.get_plugin_attributes(plugin))
    rec('delete_plugin', lambda: conn.delete_plugin(plugin))
    rec('plugins_2', lambda: pname in conn.get_plugins())
    rec('delete_plugin_again', lambda: conn.delete_plugin(plugin)[0])

    label = 'w16s-' + tag
    admin = User(username, password, instance=conn)
    token = Token(label, instance=conn, user=admin)
    rec('token_register', lambda: conn.register_token(token))
    rec('token_has_secret', lambda: bool(token.secret and token.id))
    rec('token_exists', lambda: conn.token_exists(token))
    rec('token_model', lambda: conn.get_token_model(token.id).label)
    rec('tokens', lambda: label in [t.label for t in conn.get_tokens()])
    rec('tokens_filtered', lambda: [t.label for t in conn.get_tokens(labels=[label])])
    rec('token_scopes', lambda: conn.get_token_scopes(token))
    def edited():
        loaded = conn.get_tokens(labels=[label])[0]
        loaded.scopes = ['pipes:read']
        return conn.edit_token(loaded)
    rec('token_edit', edited)
    rec('token_scopes_model', lambda: conn.get_token_model(token.id).scopes)
    rec('token_invalidate', lambda: conn.invalidate_token(token))
    rec('token_delete', lambda: conn.delete_token(token))
    rec('token_exists_after', lambda: conn.token_exists(token))
    return out


PIPE_BATTERY = r"""
import json
from datetime import datetime
from decimal import Decimal
import meerschaum as mrsm


def run(host, port, username, password, tag):
    conn = mrsm.get_connector(
        'api', 'w16sdt' + tag, host=host, port=port, protocol='http',
        username=username, password=password,
    )
    docs = [
        {
            'dt': datetime(2024, 1, 1 + i), 'id': i, 'val': i / 2, 'n': None if i == 2 else i,
            'name': None if i == 1 else 'x', 'b': i % 2 == 0, 'js': {'a': i},
            'num': Decimal('1.%d' % i),
        }
        for i in range(4)
    ]
    declared = {
        'dt': 'datetime', 'id': 'int', 'val': 'float', 'n': 'int', 'name': 'str', 'b': 'bool',
        'js': 'json', 'num': 'numeric',
    }
    out = {}
    for label, dtypes in (('declared', declared), ('inferred', None)):
        keys = dict(columns={'datetime': 'dt', 'id': 'id'})
        writer = mrsm.Pipe('w16s', 'dt' + label + tag, instance=conn, **keys, **(
            {'dtypes': dtypes} if dtypes else {}
        ))
        writer.sync(docs)
        pipe = mrsm.Pipe('w16s', 'dt' + label + tag, instance=conn, **keys)
        out[label + '_pipe_dtypes'] = {c: str(t) for c, t in pipe.dtypes.items()}
        for name, kwargs in (
            ('df', {}), ('select', {'select_columns': ['id', 'val']}),
            ('params', {'params': {'id': 3}}), ('chunks', {'as_iterator': True}),
        ):
            result = pipe.get_data(**kwargs)
            if kwargs.get('as_iterator'):
                result = next(iter(result))
            out[label + '_' + name] = {c: str(t) for c, t in result.dtypes.items()}
        writer.delete()
    return out
"""
