#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Console behavior, in process on the sandbox's SQLite instance (no server, no browser):
opening a pipe's Data tab never downloads a CSV by itself.
"""


from tests.api_host._helpers import SIGN_IN, run_python, extract_json


def test_data_tab_downloads_csv_only_on_a_click(sandbox):
    """
    Download CSV arrives with a layout chunk (the Data tab, a pipe's card), so the renderer may
    run its callback when that opens, whatever `prevent_initial_call` says (a card's output lies
    outside its chunk). That request carries the button's rendered `n_clicks`; only a click downloads.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SIGN_IN + '''
import json
import meerschaum as mrsm
from meerschaum.api import get_api_connector
from meerschaum.api.dash import build_dash_app, dash_app, pipe_detail
from meerschaum.api.dash.pages import pipes as pages
build_dash_app()
dash_app._setup_server()
instance = get_api_connector()
session = sign_in('rc25-csv', user_type='admin')
pipe = mrsm.Pipe('rc25', 'csv', instance=instance, columns={'datetime': 'ts'})
assert pipe.register()[0]
assert pipe.sync([{'ts': '2026-11-01 00:00:00', 'v': 1}, {'ts': '2026-11-01 01:00:00', 'v': 2}])[0]
pipe = mrsm.Pipe('rc25', 'csv', instance=instance)

button = next(node for node in pages._walk(pipe_detail.data_tab(pipe, allowed=True))
              if getattr(node, 'id', None) == 'pipe-data-download')
card = {'type': 'pipe-download-csv-button', 'index': json.dumps(pipe.meta)}
endpoint = next(str(rule) for rule in dash_app.server.url_map.iter_rules()
                if str(rule).endswith('/_dash-update-component'))

def fire(download, outputs, inputs, state, prop_id):
    output = next(key for key in dash_app.callback_map if f'{download}.data' in key)
    response = dash_app.server.test_client().post(endpoint, json={
        'output': output, 'outputs': outputs, 'inputs': inputs,
        'state': [*state, {'id': 'session-store', 'property': 'data', 'value': session}],
        'changedPropIds': [prop_id],
    })
    body = response.get_json(silent=True) or {}
    data = (body.get('response') or {}).get(download, {}).get('data') or {}
    return {'status': response.status_code, 'filename': data.get('filename'), 'content': data.get('content')}

def tab(clicks):
    return fire('pipe-data-csv', [
        {'id': 'pipe-data-csv', 'property': 'data'}, {'id': 'pipe-data-download-alert', 'property': 'children'},
    ], [{'id': button.id, 'property': 'n_clicks', 'value': clicks}], [
        {'id': 'pipe-data-table-query', 'property': 'data', 'value': {'range': 'all'}},
        {'id': 'pipe-detail-meta', 'property': 'data', 'value': pipe_detail.meta_of(pipe)},
    ], button.id + '.n_clicks')

def on_card(clicks):
    ### The renderer's JSON for a dict ID: sorted keys, no spaces.
    return fire('download-dataframe-csv', {'id': 'download-dataframe-csv', 'property': 'data'},
                [[{'id': card, 'property': 'n_clicks', 'value': clicks}]], [],
                json.dumps(card, sort_keys=True, separators=(',', ':')) + '.n_clicks')

print('JSON:' + json.dumps({name: {
    'opened': download(None), 'rendered': download(getattr(button, 'n_clicks', None)),
    'zero': download(0), 'clicked': download(1),
} for name, download in {'tab': tab, 'card': on_card}.items()}))
'''))
    for name, answers in out.items():
        assert [answers[key]['status'] for key in ('opened', 'rendered', 'zero')] == [204] * 3, (name, answers)
        assert answers['clicked']['status'] == 200, (name, answers)
        assert 'ts,v' in answers['clicked']['content'], (name, answers)
    assert out['tab']['clicked']['filename'] == 'rc25_csv.csv'
    assert out['card']['clicked']['filename'].startswith('rc25_csv ')


def test_performance_names_pipes_as_python_writes_them(sandbox):
    """
    Performance names a Pipe `Pipe('plugin:noaa', 'weather')` with the Pipes page's colors, in the
    breakdown (rows the browser renders, searches and sorts) and in Recent syncs; a Pipe the viewer
    may not see keeps its placeholder.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from meerschaum.api.dash import performance
ref = 'sql:main|plugin:noaa|weather|None'
located = "sql:main|sql:x|temp|o'hare"
data = {
    'pipes': [{'pipe_ref': ref, 'summary': {'syncs': 1}}, {'pipe_ref': located, 'summary': {}}],
    'history': [{'pipe_ref': ref, 'started': '2026-11-01T00:00:00Z', 'success': True},
                {'pipe_ref': '__hidden__:1', 'started': '2026-11-01T00:00:00Z', 'success': True}],
}
groups = performance.build_groups(data, 'sql:main', '24h')
rows = groups[0].children[0].data['rows']
history = performance.build_history(data).to_plotly_json()
print('JSON:' + json.dumps({
    'labels': [row['label'] for row in rows],
    'repr': rows[0]['repr'],
    'history': json.dumps(history, default=lambda o: o.to_plotly_json()),
}))
'''))
    assert out['labels'] == ["Pipe('plugin:noaa', 'weather')", "Pipe('sql:x', 'temp', \"o'hare\")"]
    assert out['repr'] == [
        ['Pipe(', 'type'], ["'plugin:noaa'", 'connector'], [', ', 'punctuation'],
        ["'weather'", 'metric'], [')', 'type'],
    ]
    history = out['history']
    assert 'mrsm-pipe-repr' in history and 'mrsm-repr-connector' in history
    assert "'plugin:noaa'" in history and '/dash/pipes/plugin%3Anoaa/weather?instance=sql%3Amain' in history
    assert '__hidden__' not in history


def test_installed_plugins_offer_update_only_when_newer(sandbox):
    """
    Update is a button named for its plugin, which starts hidden: the update check reveals it only
    when the plugin's repository has a newer version (this server's repository included), for
    administrators. Uninstall is in the row's menu. The detail page links back to Plugins.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SIGN_IN + '''
import json, pathlib
from unittest.mock import patch
from meerschaum.config import paths
from meerschaum.api import get_api_connector
from meerschaum.api.dash import build_dash_app, plugins as pages
build_dash_app()
from meerschaum.api.dash._plugins import _lifecycle
from meerschaum.api.dash._plugins._policy import rights_for_session
from meerschaum.api.dash.callbacks import plugins as callbacks
from meerschaum.plugins._origins import write_plugin_origin
admin = sign_in('rc25-plugins-admin', user_type='admin')
reader = sign_in('rc25-plugins-reader', role='viewer')
plugin_root = pathlib.Path(paths.PLUGINS_DIR_PATHS[0])
for name, origin in (('rc25_old', 'api:elsewhere'), ('rc25_same', 'api:this_server'), ('rc25_local', None)):
    (plugin_root / name).mkdir(parents=True)
    (plugin_root / name / '__init__.py').write_text("__version__ = '1.0.0'\\n")
    if origin:
        assert write_plugin_origin(name, origin, plugin_root)
installed = {plugin['name']: plugin for plugin in _lifecycle.get_installed_plugins(check_packages=False)}
for plugin in installed.values():
    plugin['version'] = '1.0.0'
table = pages.build_installed_plugins_table(list(installed.values()), admin=True)

def walk(node):
    yield node
    children = getattr(node, 'children', None)
    for child in (children if isinstance(children, list) else [children]):
        if child is not None and not isinstance(child, str):
            yield from walk(child)

nodes = list(walk(table))
buttons = [node.to_plotly_json()['props'] for node in nodes
           if isinstance(getattr(node, 'id', None), dict) and node.id.get('type') == 'plugin-action']
slots = {node.id['index']: node.hidden for node in nodes
         if isinstance(getattr(node, 'id', None), dict) and node.id.get('type') == 'plugin-update-slot'}
store = next(node.data for node in nodes if getattr(node, 'id', None) == 'plugins-update-check')
asked = []
def remote(name, origin):
    asked.append((name, origin))
    return {'rc25_old': '1.2.0', 'rc25_same': '1.0.0'}.get(name)
with patch.object(_lifecycle, 'get_installed_plugins', return_value=list(installed.values())), \\
     patch.object(_lifecycle, 'remote_plugin_version', side_effect=remote):
    slot_ids = [{'type': 'plugin-update-slot', 'index': name} for name in sorted(slots)]
    button_ids = [{'type': 'plugin-action', 'action': 'update', 'index': name} for name in sorted(slots)]
    shown = callbacks.show_plugin_updates(store, slot_ids, button_ids, admin)
    hidden_for_reader = callbacks.show_plugin_updates(store, slot_ids, button_ids, reader)
### This server's repository is the API's own instance (no `api:this_server` connector here).
with patch.object(type(get_api_connector()), 'get_plugin_version', return_value='2.0.0', create=True) as local:
    this_server = _lifecycle.remote_plugin_version('rc25_same', 'api:this_server')
detail = pages.build_installed_plugin_detail('rc25_old', rights_for_session(admin))
back = next(node for node in walk(detail) if getattr(node, 'href', None) == '/dash/plugins')
print('JSON:' + json.dumps({
    'buttons': [(b['id']['action'], b['id']['index'], b.get('children'), b.get('aria-label'), b.get('title'))
                for b in buttons],
    'menu': [item.id['action'] for menu in nodes if type(menu).__name__ == 'DropdownMenu'
             for item in walk(menu) if isinstance(getattr(item, 'id', None), dict)],
    'slots': slots, 'store': sorted(store), 'asked': sorted(asked),
    'shown': shown, 'hidden_for_reader': hidden_for_reader,
    'this_server': this_server, 'local_calls': local.call_count,
    'newer': [_lifecycle.is_newer_version(a, b) for a, b in (('1.2.0', '1.0.0'), ('1.0.0', '1.0.0'),
              ('0.9', '1.0.0'), ('1.0.0rc2', '1.0.0rc1'), (None, '1.0.0'), ('1.0.0', None), ('x', '1.0'))],
    'back': [type(back).__name__, back.children, back.className],
    'detail_text': str(detail),
}))
'''))
    assert sorted(out['buttons']) == [
        ['uninstall', 'rc25_local', 'Uninstall', None, None],
        ['uninstall', 'rc25_old', 'Uninstall', None, None],
        ['uninstall', 'rc25_same', 'Uninstall', None, None],
        ['update', 'rc25_old', 'Update', 'Update rc25_old', 'Update rc25_old'],
        ['update', 'rc25_same', 'Update', 'Update rc25_same', 'Update rc25_same'],
    ]
    assert out['menu'] == ['uninstall'] * 3
    ### Update starts hidden; a plugin without an origin has none.
    assert out['slots'] == {'rc25_old': True, 'rc25_same': True}
    assert out['store'] == ['rc25_old', 'rc25_same']
    assert out['asked'] == [['rc25_old', 'api:elsewhere'], ['rc25_same', 'api:this_server']]
    checked = ['plugin-update-slot plugin-update-checked'] * 2
    assert out['shown'] == [[False, True], checked, ['Update rc25_old to 1.2.0', 'Update rc25_same']]
    assert out['hidden_for_reader'] == [[True, True], checked, ['Update rc25_old', 'Update rc25_same']]
    assert out['this_server'] == '2.0.0' and out['local_calls'] == 1
    assert out['newer'] == [True, False, False, True, False, False, False]
    assert out['back'] == ['Link', 'Plugins', 'mrsm-back']
    assert 'Installed plugins' not in out['detail_text']


def test_plugin_source_tree_uses_folder_and_language_icons(sandbox):
    """Folders show a folder icon that opens with them; Python and Rust files show their language."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from meerschaum.api.dash import plugin_sources as source
tree = source.source_tree(['__init__.py', 'callbacks/console.py', 'src/lib.rs', 'plugin.toml'], '__init__.py')
text = str(tree)
print('JSON:' + json.dumps({'text': text}))
'''))
    text = out['text']
    assert 'mrsm-icon-folder' in text and 'mrsm-icon-folder-open' in text
    ### The languages' icons, named for assistive technology.
    assert 'mrsm-icon-python' in text and 'mrsm-icon-rust' in text
    assert "title='Python'" in text and "title='Rust'" in text
    assert "aria-label='Python'" in text and "aria-label='Rust'" in text
    ### Other files keep their suffix.
    assert "children='TOML'" in text


def test_an_unreadable_session_store_answers_503_and_never_signs_out(sandbox):
    """
    Console sessions live in the instance (`mrsm_sessions`), read again by callbacks once the
    5 s cache expires (the Terminal page's jobs interval ticks every 3 s). The read used
    `Pipe.get_doc`, which answers `None` for a failed read as for a missing session, so a busy
    instance signed the console out: `401` + `X-Mrsm-Login`, and `assets/session_guard.js` sent
    the whole page to sign in. Now an unreadable store is `503` without the login header and the
    callback does not run (fail closed, nothing stale reused); a missing, deleted or expired
    session is still `401`. The failure is real: the sessions pipe on an instance that refuses
    connections (the driver's own error), not a mocked read.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SIGN_IN + '''
import json, time
import meerschaum as mrsm
from starlette.testclient import TestClient
from meerschaum.api.host import build_app
from meerschaum.api.dash import sessions, session_store
app = build_app()
client = TestClient(app)
dependencies = client.get('/dash/_dash-dependencies').json()
from meerschaum.api.dash.callbacks import pipeline_management  # after the console is built
### A console callback that needs a session; `_require_session` is the first thing it runs.
toggle = next(d for d in dependencies if d['output'] == 'pipeline-edit-mode.data')
ran = []
real_require = pipeline_management._require_session
def recording_require(session):
    ran.append(1)
    return real_require(session)
pipeline_management._require_session = recording_require

def fire(session):
    client.cookies.clear()
    before = len(ran)
    response = client.post('/dash/_dash-update-component', json={
        'output': toggle['output'], 'outputs': {'id': 'pipeline-edit-mode', 'property': 'data'},
        'inputs': [{'id': 'pipeline-edit-toggle', 'property': 'n_clicks', 'value': 1},
                   {'id': 'pipeline-draft-discard', 'property': 'n_clicks', 'value': None}],
        'changedPropIds': ['pipeline-edit-toggle.n_clicks'],
        'state': [{'id': 'pipeline-definition', 'property': 'data', 'value': None},
                  {'id': 'session-store', 'property': 'data', 'value': session}],
    })
    return [response.status_code, response.headers.get('x-mrsm-login'), len(ran) > before]

valid = sign_in('rc25-session-admin', user_type='admin')
expired = sign_in('rc25-session-expired', user_type='admin')
gone = sign_in('rc25-session-gone', user_type='admin')
out = {'healthy': fire(valid)}
### A session whose row has expired, and one deleted: both really missing.
pipe = sessions.get_instance_sessions_pipe()
assert pipe.sync([{'session_id': expired['session-id'], 'data': '{"username":"rc25-session-expired"}',
                   'expires': int(time.time()) - 10}], check_existing=False)[0]
session_store._cache_drop(expired['session-id'])
out['expired'] = fire(expired)
sessions.delete_session(gone['session-id'])
out['deleted'] = fire(gone)

### The store becomes unreadable: the same pipe on an instance that refuses connections.
store = session_store._instance_pipe
session_store._instance_pipe = mrsm.Pipe('mrsm', 'sessions', instance='sql:refused', temporary=True,
                                    parameters=store.parameters)
out['cached'] = fire(valid)  # within the 5 s cache: unchanged behavior
session_store._session_cache.pop(valid['session-id'], None)  # the 5 s cache has expired
out['unreadable'] = fire(valid)
try:
    sessions.get_session_data(valid['session-id'], use_cache=False)
    out['fresh_read'] = 'returned'
except sessions.SessionStoreUnavailable:
    out['fresh_read'] = 'unavailable'
out['update_session'] = 'returned'
try:
    sessions.update_session(valid['session-id'], {'x': 1})
except sessions.SessionStoreUnavailable:
    out['update_session'] = 'unavailable'
out['old_read'] = repr(session_store._instance_pipe.get_doc(params={'session_id': valid['session-id']}))
session_store._instance_pipe = store
session_store._session_cache.pop(valid['session-id'], None)
out['recovered'] = fire(valid)
print('JSON:' + json.dumps(out))
''', extra_env={'MRSM_SQL_REFUSED': 'postgresql://u:p@127.0.0.1:1/db'}))
    ### The callback runs with a session; a missing one is 401 and never runs.
    assert out['healthy'] == [204, None, True], out
    assert out['expired'] == [401, '/dash/login', False], out
    assert out['deleted'] == [401, '/dash/login', False], out
    assert out['cached'] == [204, None, True], out
    ### Unreadable: 503, no login header, the callback does not run, nothing stale is reused.
    assert out['unreadable'] == [503, None, False], out
    assert out['fresh_read'] == 'unavailable' and out['update_session'] == 'unavailable', out
    ### What the old read made of the same failure: no session.
    assert out['old_read'] == 'None', out
    assert out['recovered'] == [204, None, True], out


def test_update_checks_stay_bounded_while_a_repository_hangs(sandbox):
    """
    A repository that never answers holds at most `REMOTE_VERSION_WORKERS` threads and one request
    per plugin, however many pages check: every check answers by its deadline, nothing new starts
    while the same request is pending, queued requests are cancelled, and released requests clean
    up. Updating a plugin forgets its cached repository versions.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json, threading, time
from unittest.mock import patch
import meerschaum as mrsm
from meerschaum.api.dash._plugins import _lifecycle as pages
release = threading.Event()
started, lock = [], threading.Lock()

class Hanging:
    def get_plugin_version(self, plugin):
        with lock:
            started.append(plugin.name)
        release.wait(30)
        return '9.9.9'

names = [f'rc25_hang_{i}' for i in range(10)]
installed = [{'name': name, 'origin': 'api:hanging', 'version': '1.0.0'} for name in names]
pages.REMOTE_VERSION_TIMEOUT_SECONDS = 0.3
threads_before = threading.active_count()
durations, results = [], []
with patch.object(pages, 'get_installed_plugins', return_value=installed), \\
     patch.object(mrsm, 'get_connector', return_value=Hanging()):
    for _ in range(25):
        began = time.monotonic()
        results.append(pages.plugin_update_versions(names))
        durations.append(time.monotonic() - began)
    peak_threads = threading.active_count() - threads_before
    started_while_blocked = len(started)
    in_flight_while_blocked = len(pages._remote_versions_in_flight)
    release.set()
    deadline = time.monotonic() + 10
    while pages._remote_versions_in_flight and time.monotonic() < deadline:
        time.sleep(0.05)
    in_flight_after = len(pages._remote_versions_in_flight)
    ### Cached now: every plugin offers 9.9.9 without another request.
    requests_before = len(started)
    after = pages.plugin_update_versions(names)
    after_requests = len(started) - requests_before
    pages.forget_remote_versions('rc25_hang_0')
    pages.plugin_update_versions(names)
    forgotten_requests = len(started) - requests_before
print('JSON:' + json.dumps({
    'max_duration': max(durations), 'results': results[:2], 'peak_threads': peak_threads,
    'started_while_blocked': started_while_blocked, 'distinct_started': len(set(started)),
    'in_flight_while_blocked': in_flight_while_blocked, 'in_flight_after': in_flight_after,
    'after': after, 'after_requests': after_requests, 'forgotten_requests': forgotten_requests,
    'workers': pages.REMOTE_VERSION_WORKERS,
}))
'''))
    workers = out['workers']
    ### Each check answers by its deadline (0.3 s) and offers nothing while the repository hangs.
    assert out['max_duration'] < 1.5, out
    assert out['results'] == [{}, {}]
    ### 25 checks of 10 plugins: only the pool's threads, which started one request each; queued
    ### requests were cancelled, so only the running ones stay in flight.
    assert 0 < out['peak_threads'] <= workers, out
    assert out['started_while_blocked'] == workers, out
    assert out['in_flight_while_blocked'] == workers, out
    ### Released, the requests finish and clean up; the next check asks only for the plugins
    ### whose request had been cancelled, and all ten offer the newer version.
    assert out['in_flight_after'] == 0, out
    assert out['after_requests'] == 10 - workers, out
    assert sorted(out['after']) == sorted(f'rc25_hang_{i}' for i in range(10))
    assert set(out['after'].values()) == {'9.9.9'}
    ### Forgetting one plugin's versions (after an update) asks again for that plugin only.
    assert out['forgotten_requests'] - out['after_requests'] == 1, out
