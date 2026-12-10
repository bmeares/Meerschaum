"""Team plugin upload acknowledgments from the supervising API."""

from tests.api_host._helpers import extract_json
from tests.api_host.test_team_plugins import ARCHIVES, _run


def test_upload_reports_unpublished_grant_and_can_retry(sandbox, tmp_path):
    root, _ = sandbox
    out = extract_json(_run(root, tmp_path, ARCHIVES + """
from unittest.mock import patch
from meerschaum.api.dash._plugins import _lifecycle
from meerschaum.api.dash._plugins._policy import rights_for_session
from meerschaum.api.host._server_client import InMemoryTransport, use_transport
writer = sign_in('scope-writer', role='editor', teams={'scope-team': 'manager'})
team_settings('scope-team', plugins_write=True, isolated=True)
transport = InMemoryTransport(responses=[(503, b''), (204, b'')])
with use_transport(transport):
    def submit(replace):
        return _lifecycle.upload_plugin(
            [data_url(b'VALUE = 1')], ['station.py'], 'station', None, replace, rights_for_session(writer),
        )
    first = submit(False)
    grants = team_plugins('scope-team')
    second = submit(True)
with patch.object(_lifecycle, 'claim_plugin', return_value=(False, 'Grant could not be recorded.')):
    refused = submit(True)
print('JSON:' + json.dumps([first, grants, second, refused, [
    (r.method, r.path, r.body is None, 'x-mrsm-host-token' in r.headers)
    for r in transport.requests if r.path == '/_mrsm/team-scopes/refresh'
]]))
"""))
    first, grants, second, refused, calls = out
    assert first[0] is False and first[2] is None
    assert 'was saved' in first[1] and 'scope refresh failed' in first[1]
    assert grants == ['station']
    assert second == [True, "Uploaded plugin 'station'.", '/dash/plugins/installed/station']
    assert refused == [False, "Grant could not be recorded.", None]
    assert calls == [['POST', '/_mrsm/team-scopes/refresh', True, True]] * 2


def test_supervised_upload_requires_main_api(sandbox, tmp_path):
    root, _ = sandbox
    out = extract_json(_run(root, tmp_path, ARCHIVES + """
from flask import Flask
from meerschaum.api.dash._plugins import _lifecycle
from meerschaum.api.dash._plugins._policy import rights_for_session
writer = sign_in('scope-writer', role='editor', teams={'scope-team': 'manager'})
team_settings('scope-team', plugins_write=True, isolated=True)
app = Flask('scope-test')
with app.app_context():
    def submit(replace):
        return _lifecycle.upload_plugin(
            [data_url(b'VALUE = 1')], ['buoy.py'], 'buoy', None, replace, rights_for_session(writer),
        )
    app.config['MRSM_SUPERVISED_HOST'] = True
    supervised = submit(False)
    app.config['MRSM_SUPERVISED_HOST'] = False
    embedded = submit(True)
print('JSON:' + json.dumps([supervised, embedded]))
"""))
    supervised, embedded = out
    assert supervised[0] is False and supervised[2] is None
    assert 'supervising API is unavailable' in supervised[1]
    assert embedded == [True, "Uploaded plugin 'buoy'.", '/dash/plugins/installed/buoy']


def test_overlapping_console_uploads_preserve_grants(sandbox, tmp_path):
    root, _ = sandbox
    out = extract_json(_run(root, tmp_path, ARCHIVES + """
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import patch
import meerschaum as mrsm
from meerschaum.api.dash._plugins import _lifecycle, _teams
from meerschaum.api.dash._plugins._policy import rights_for_session
from meerschaum.api.host._server_client import InMemoryTransport, use_transport

writers = [sign_in(user, role='editor', teams={'overlap': 'manager'})
           for user in ('east-manager', 'west-manager')]
team_settings('overlap', plugins_write=True, isolated=True, plugins=['baseline'])
rights = [rights_for_session(writer) for writer in writers]
first_edit, second_claim, west_edit, finish_first = Event(), Event(), Event(), Event()
edit = mrsm.Team.edit
claim = _teams.claim_plugin

def delayed_edit(team, *args, **kw):
    if 'west' in team.attributes.get('plugins', []):
        west_edit.set()
    if 'east' in team.attributes.get('plugins', []) and not first_edit.is_set():
        first_edit.set()
        assert finish_first.wait(10)
    return edit(team, *args, **kw)

def observed_claim(viewer, name, **kw):
    if name == 'west':
        second_claim.set()
    return claim(viewer, name, **kw)

def submit(name, viewer_rights):
    return _lifecycle.upload_plugin(
        [data_url(b'VALUE = 1')], [name + '.py'], name, None, False, viewer_rights,
    )

transport = InMemoryTransport(responses=[(204, b''), (204, b'')])
with (patch.object(mrsm.Team, 'edit', delayed_edit),
      patch.object(_lifecycle, 'claim_plugin', observed_claim),
      use_transport(transport),
      ThreadPoolExecutor(max_workers=2) as pool):
    east = pool.submit(submit, 'east', rights[0])
    try:
        assert first_edit.wait(10)
        west = pool.submit(submit, 'west', rights[1])
        assert second_claim.wait(10)
        west_edit.wait(1)  # An unprotected second writer can now read the previous list.
    finally:
        finish_first.set()
    results = [east.result(), west.result()]
print('JSON:' + json.dumps([results, sorted(team_plugins('overlap'))]))
"""))
    results, grants = out
    assert all(result[0] for result in results), results
    assert grants == ['baseline', 'east', 'west']


def test_retry_create_only_publishes_the_existing_scaffold(sandbox, tmp_path):
    root, _ = sandbox
    result = extract_json(_run(root, tmp_path, ARCHIVES + """
from meerschaum.api.dash._plugins import _lifecycle
from meerschaum.api.dash._plugins._policy import rights_for_session
from meerschaum.api.host._server_client import InMemoryTransport, use_transport
session = sign_in('instrument-manager', role='editor', teams={'Instruments': 'manager'})
team_settings('Instruments', isolated=True, plugins_write=True)
def create():
    return _lifecycle.create_new_plugin('_instrument', 'Python', 'file', ['fetch'], '', None, None,
                                        rights_for_session(session))
with use_transport(InMemoryTransport(responses=[(503, b''), (204, b'')])):
    first = create()
    path = pathlib.Path(os.environ['MRSM_ROOT_DIR']) / 'team_plugins/_instrument.py'
    content = path.read_bytes()
    stamp = path.stat().st_mtime_ns
    second = create()
    duplicate = create()
    assert path.read_bytes() == content and path.stat().st_mtime_ns == stamp
print('JSON:' + json.dumps([first, second, duplicate]))
"""))
    first, second, duplicate = result
    assert not first[0] and 'Retry Create' in first[1]
    assert second[0] and '/installed/_instrument' in second[2]
    assert not duplicate[0] and duplicate[2] is None


def test_orphaned_create_does_not_reserve_a_plugin_name(sandbox, tmp_path):
    root, _ = sandbox
    result = extract_json(_run(root, tmp_path, ARCHIVES + """
from meerschaum.api.dash._plugins import _lifecycle
from meerschaum.api.dash._plugins._policy import rights_for_session
from meerschaum.api.host._server_client import InMemoryTransport, use_transport
first = sign_in('first-manager', role='editor', teams={'First': 'manager'})
next_owner = sign_in('next-manager', role='editor', teams={'Next': 'manager'})
for team in ('First', 'Next'):
    team_settings(team, isolated=True, plugins_write=True)
def create(session):
    return _lifecycle.create_new_plugin('orphan_sensor', 'Python', 'file', ['fetch'], '', None, None,
                                        rights_for_session(session))
with use_transport(InMemoryTransport(responses=[(503, b''), (204, b'')])):
    pending = create(first)
    assert not pending[0] and 'Retry Create' in pending[1], pending
    assert team_plugins('First') == ['orphan_sensor']
    path = pathlib.Path(os.environ['MRSM_ROOT_DIR']) / 'team_plugins/orphan_sensor.py'
    path.unlink()
    team_settings('First', plugins=[])
    created = create(next_owner)
    assert created[0], created
print('JSON:' + json.dumps([created[0], path.is_file(), team_plugins('Next')]))
"""))
    assert result == [True, True, ['orphan_sensor']]


def test_grants_use_the_authorized_record_and_source_directory(sandbox, tmp_path):
    root, _ = sandbox
    result = extract_json(_run(root, tmp_path, ARCHIVES + """
from unittest.mock import patch
from meerschaum.api import get_api_connector
from meerschaum.api.dash._plugins import _lifecycle, _teams
from meerschaum.api.dash._plugins._policy import rights_for_session
from meerschaum.api.host._server_client import InMemoryTransport, use_transport
writer = sign_in('source-manager', role='editor', teams={'Sources': 'manager'})
team_settings('Sources', isolated=True, plugins_write=True, label='original')
store = pathlib.Path(os.environ['MRSM_ROOT_DIR']) / 'team_plugins'
original_claim = _teams.claim_plugin

def change_directory(*args, **kwargs):
    team_settings('Sources', isolated=False)
    return original_claim(*args, **kwargs)

def upload(name):
    return _lifecycle.upload_plugin([data_url(b'VALUE = 3')], [name + '.py'], name, None,
                                    False, rights_for_session(writer))

with use_transport(InMemoryTransport(responses=[(204, b'')])):
    with patch.object(_lifecycle, 'claim_plugin', change_directory):
        created = _lifecycle.create_new_plugin('template', 'Python', 'file', ['fetch'], '', None,
                                               None, rights_for_session(writer))
        assert not created[0], created
        assert not (store / 'template.py').exists()
        team_settings('Sources', isolated=True)
        refused = upload('uploaded')
        assert not refused[0], refused
        assert not (store / 'uploaded.py').exists()
    team_settings('Sources', isolated=True)
    with patch.object(_teams, '_team_attributes', side_effect=AssertionError('second team read')):
        accepted = upload('snapshot')
        assert accepted[0], accepted
record = get_api_connector().get_team('Sources')
print('JSON:' + json.dumps([record['attributes']['label'], record['attributes']['plugins']]))
"""))
    assert result == ['original', ['snapshot']]
