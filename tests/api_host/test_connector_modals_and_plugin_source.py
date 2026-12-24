"""Connector modal permissions and literal, highlighted plugin source previews."""

from tests.api_host._helpers import SIGN_IN, run_python, check


def test_connector_modals_recheck_roles_and_team_membership(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, SIGN_IN + '''
import json, os
os.environ['MRSM_PATCH'] = json.dumps({'meerschaum': {'connectors': {'sql': {
    'modal_ops': {'flavor':'postgresql', 'host':'db.invalid', 'database':'readings',
                  'schema':'weather', 'username':'reader', 'password':'modal-private-password',
                  'teams':['Ops']},
}}}})
from meerschaum.config.environment import apply_environment_patches
apply_environment_patches()
from types import SimpleNamespace
from unittest.mock import patch
from meerschaum.api import get_api_connector
from meerschaum.api.dash import dash_app, connector_listing, sessions, access
from meerschaum.api.dash import viewer as viewer_model
from meerschaum.api.dash.callbacks import connectors_page as callbacks
from meerschaum.api.dash.pages import connectors
from tests.quick_users import User
admin = sign_in('modal-admin', user_type='admin')
ops = sign_in('modal-ops', role='viewer', teams={'Ops':'member'})
other = sign_in('modal-other', role='viewer', teams={'Sales':'member'})
trigger = SimpleNamespace(triggered_id={'type':'connector-info-button','index':'sql:modal_ops'})
with patch.object(callbacks.dash, 'ctx', trigger), \\
     patch.object(connector_listing, 'test_connector', side_effect=AssertionError('Inspection connected.')):
    shown = callbacks.connector_info_click([1], admin)
    assert shown[0] and 'db.invalid' in str(shown[2]) and '5432' in str(shown[2])
    # The settings are shown at once; no Inspect or Close button (the X and the backdrop close).
    assert 'Supported keys' in str(shown[2]) and 'weather' in str(shown[2])
    assert 'Inspect' not in str(shown[2]) and 'Close' not in str(shown[2])
    assert 'modal-private-password' not in str(shown)
    for session in (ops, other, {'session-id':'forged','admin':True}, {}):
        result = callbacks.connector_info_click([1], session)
        assert 'db.invalid' not in str(result) and 'Supported keys' not in str(result)
    # An open administrator page cannot retain settings after demotion.
    assert get_api_connector().edit_user(User('modal-admin', type='user', instance=get_api_connector()))[0]
    result = callbacks.connector_info_click([2], admin)
    assert 'db.invalid' not in str(result) and 'Supported keys' not in str(result)
    with patch.object(viewer_model, 'secure_mode', return_value=True):
        for session in (ops, admin):
            result = callbacks.connector_info_click([3], session)
            assert result[1] == 'Connector' and 'not available' in str(result[2])
plugin_row = {'keys':'custom:local','type':'custom','source':'Plugin','plugin':'modal_source',
              'source_detail':None,'attributes':{},'fields':{}}
assert '/dash/plugins/installed/modal_source' in str(connectors.build_table([plugin_row], False))
assert '/dash/plugins/installed/modal_source' in str(connectors.connector_info(plugin_row, True))
# A plugin's connector links to it once ("View source"), without restating its name.
data_plugin = {'keys':'plugin:modal_weather','type':'plugin','label':'modal_weather','source':'Plugin',
               'source_detail':'modal_weather','plugin':None,'attributes':{},'fields':{}}
def text(node):
    """The text a component renders (its string children), without its props."""
    if isinstance(node, (list, tuple)):
        return ' '.join(text(child) for child in node)
    if isinstance(node, (str, int, float)):
        return str(node)
    return text(getattr(node, 'children', None)) if node is not None else ''
listed = text(connectors.build_table([data_plugin, plugin_row], False))
assert listed.count('View source') == 2 and 'Plugin:' not in listed
assert listed.count('modal_weather') == 1 and 'modal_source' not in listed, listed
modal = connectors.connector_info(data_plugin, True)
assert 'modal_weather' not in text(modal) and 'Settings' not in text(modal), text(modal)
assert '/dash/plugins/installed/modal_weather' in str(modal)
# One group per type, `sql` first; a summary value is not repeated in the other settings.
sql_row = {'keys':'sql:modal_reports','type':'sql','source':'Config','source_detail':None,
           'host':'db.invalid','database':'warehouse','attributes':{'host':'db.invalid',
           'database':'warehouse','username':'reader'},'fields':{}}
table = connectors.build_table([sql_row, data_plugin], False)
assert [group.to_plotly_json()['props']['data-type'] for group in table.children.children[1:]] == ['sql','plugin']
modal = text(connectors.connector_info(sql_row, True))
assert modal.count('db.invalid') == 1 and modal.count('warehouse') == 1 and 'reader' in modal, modal
dash_app._setup_server()
assert any('connector-info-modal.is_open' in key for key in dash_app.callback_map)
'''))


def test_plugin_tree_metadata_and_highlighting_keep_source_literal(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, SIGN_IN + '''
import json, pathlib
from meerschaum.config import paths
from meerschaum.api.dash import plugin_sources as source, plugins as pages
from meerschaum.api.dash._plugins import _lifecycle
from meerschaum.api.dash._plugins._policy import rights_for_session
from meerschaum.api.dash.callbacks import plugins as callbacks
admin = sign_in('tree-admin', user_type='admin')
package = pathlib.Path(paths.PLUGINS_DIR_PATHS[0]) / 'tree_source'
(package / 'helpers').mkdir(parents=True)
(package / '__init__.py').write_text('"""Read synthetic weather data."""\\nraise RuntimeError("DO_NOT_IMPORT")\\n')
(package / 'helpers' / 'readings.py').write_text('def fetch():\\n    return 42\\n')
cache = pathlib.Path(paths.ROOT_DIR_PATH) / 'cache'
cache.mkdir(exist_ok=True)
(cache / 'plugins_manifest.json').write_text(json.dumps({'plugins':{'tree_source':{
    'version':'1.2.3', 'required':['requests','plugin:helper'], 'connectors':['weather'],
    'data_functions':['fetch'], 'actions':[{'name':'show_weather'}],
}}}))
detail = str(pages.build_installed_plugin_detail('tree_source', rights_for_session(admin)))
for expected in ('Read synthetic weather data.', '1.2.3', 'Python', 'Package',
                 'Connector: weather', 'Data source', 'show weather', 'requests',
                 'plugin:helper', 'plugin-source-tree', 'helpers', 'readings.py'):
    assert expected in detail, expected
assert str(package) not in detail
preview = callbacks.show_plugin_source('helpers/readings.py',
    {'kind':'installed','name':'tree_source'}, admin)

def data_of(preview):
    return next(node.data for node in [preview, *preview.children] if getattr(node, 'id', None) == 'plugin-source-data')

def utf16(text):
    return len(text.encode('utf-16-le')) // 2

def styled(data, name):
    # The text of each run with style `name` (the browser slices by UTF-16 lengths).
    units = data['source'].encode('utf-16-le')
    out, offset = [], 0
    for length, style in data['runs']:
        if style >= 0 and data['styles'][style] == name:
            out.append(units[offset*2:(offset+length)*2].decode('utf-16-le'))
        offset += length
    return out

data = data_of(preview)
assert 'return 42' in data['source'] and 'return' in styled(data, 'keyword')
text = 'fn main() { }\\n```\\n<script>window.sourceExecuted = true</script>\\n````'
preview = source.source_preview('src/plugin.rs', text)
data = data_of(preview)
assert data['mode'] == 'rust' and 'language-rust' in str(preview)
assert data['source'] == text and sum(length for length, _ in data['runs']) == utf16(text)
### The page never carries the source as components (only as the Store's text).
assert '<script>' not in str(preview.children[:2])
assert 'language-toml' in str(source.source_preview('plugin.toml', '[plugin]\\nname="demo"'))
for path, text in (('notes.txt','literal <script>\\r\\nα\\tβ 🐍'), ('unknown.config','RAW = 1\\n'),
                   ('large.rs','fn value() { let x = 1; }\\n'*1500)):
    data = data_of(source.source_preview(path,text))
    assert data['source'] == text and sum(length for length, _ in data['runs']) == utf16(text)
### A large file stays highlighted (it used to fall back to plain text past 5000 runs).
large = data_of(source.source_preview('large.rs', 'fn value() { let x = 1; }\\n'*1500))
assert len(large['runs']) > 5000 and styled(large, 'keyword').count('fn') == 1500
### A hostile, fragmented file is highlighted up to the bound, then plain.
hostile = data_of(source.source_preview('hostile.py', '1+' * 100000))
assert len(hostile['runs']) <= _lifecycle.MAX_TOKEN_RUNS + 1 and hostile['runs'][-1][1] == -1
assert sum(length for length, _ in hostile['runs']) == 200000
tree = str(source.source_tree(['src/plugin.rs','src/nested/helper.rs','plugin.toml'],'src/plugin.rs'))
assert 'plugin-source-select' in tree and 'src/nested/helper.rs' in tree
assert 'open=True' in tree and 'open=False' in tree
'''))


def test_a_file_database_shows_its_file_and_no_server(sandbox):
    """
    SQLite and DuckDB connectors show their file, not a host and port they only inherited, to those
    who may see a connector's details; anyone else gets nothing of the path.
    """
    root, plugins = sandbox
    check(run_python(root, plugins, SIGN_IN + '''
import json, os
server = {'host': 'localhost', 'port': 5432, 'username': 'inherited-user', 'password': 'inherited-secret'}
os.environ['MRSM_PATCH'] = json.dumps({'meerschaum': {'connectors': {'sql': {
    'lite_file': {**server, 'flavor': 'sqlite', 'database': '/srv/lite-files/readings.db'},
    'lite_uri': {**server, 'uri': 'sqlite:////srv/lite-files/by-uri.db', 'database': 'inherited_db'},
    'duck_file': {**server, 'flavor': 'duckdb', 'database': '/srv/lite-files/inherited-secret/readings.duckdb'},
    'pg_server': {**server, 'flavor': 'postgresql', 'database': 'readings'},
}}}})
from meerschaum.config.environment import apply_environment_patches
apply_environment_patches()
import plotly.utils
from meerschaum.api.dash import access, build_dash_app
build_dash_app()
from meerschaum.api.dash.connector_listing import list_connectors
from meerschaum.api.dash.pages import connectors
admin = access.resolve_viewer(sign_in('file-admin', user_type='admin'))
member = access.resolve_viewer(sign_in('file-member'))
assert admin.can_see_connector_details and not member.can_see_connector_details
dump = lambda value: json.dumps(value, cls=plotly.utils.PlotlyJSONEncoder)
rows = {row['keys']: row for row in list_connectors(admin)}
page = lambda *keys, details=True: dump(connectors.build_table([rows[key] for key in keys], True, details=details))
for keys, file in (('sql:lite_file', '/srv/lite-files/readings.db'), ('sql:lite_uri', '/srv/lite-files/by-uri.db')):
    shown = page(keys)
    assert f'"children": "{file}"' in shown and '"data-label": "File"' in shown, shown
    for text in (shown, dump(connectors.connector_info(rows[keys], True))):
        assert '5432' not in text and 'localhost' not in text and 'inherited-user' not in text, text
### A password is masked wherever it is, also one the connector does not use.
duck = page('sql:duck_file')
assert '/srv/lite-files/' in duck and 'readings.duckdb' in duck and 'inherited-secret' not in duck, duck
assert 'localhost:5432' in page('sql:pg_server') and '"data-label": "Host"' in page('sql:pg_server')
### Without the right to see a connector's details: its keys and where it is set.
hidden = page(*rows, details=False)
assert 'sql:lite_file' in hidden and 'lite-files' not in hidden and 'readings' not in hidden and '5432' not in hidden
for row in list_connectors(member):
    if row['keys'] in rows and row['keys'].startswith('sql:lite'):
        assert 'lite-files' not in dump(connectors.build_table([row], False, details=member.can_see_connector_details))
'''))
