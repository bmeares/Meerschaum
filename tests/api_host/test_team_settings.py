"""Console team creation, settings, connector reservations and Grafana organizations."""

import json

from tests.api_host._helpers import run_python, extract_json
from tests.api_host._team_sessions import SEED


def test_new_team_and_settings_dialogs(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
from meerschaum.api.dash.callbacks import users as callbacks
from meerschaum.api.dash.users import build_users_modals
from meerschaum.config import get_config
admin = sign_in('ts-admin', user_type='admin')
editor = sign_in('ts-editor')
out = {}

def ids(component, found=None):
    found = set() if found is None else found
    identifier = getattr(component, 'id', None)
    if isinstance(identifier, str):
        found.add(identifier)
    children = getattr(component, 'children', None)
    for child in (children if isinstance(children, (list, tuple)) else [children]):
        if child is not None and not isinstance(child, (str, int, float)):
            ids(child, found)
    return found

found = set()
for modal in build_users_modals():
    ids(modal, found)
out['fields'] = sorted(i for i in found if i.startswith(('teams-new-', 'teams-settings-')))

def submit(session, name, storage='instance', base=None, database=None, instance=None,
           isolated=True, connectors=None, plugins=None, plugins_write=False):
    trigger('teams-new-submit.n_clicks')
    return callbacks.submit_new_team(
        1, name, storage, base, database, instance, isolated, connectors, plugins, plugins_write,
        0, session,
    )

### Only administrators.
out['editor'] = str(submit(editor, 'nope')[1])
out['editor_exists'] = mrsm.Team('nope', instance=conn).exists()

### An isolated team on an existing instance, with grants.
result = submit(admin, 'rivers', instance=INSTANCE, connectors=['plugin:noaa'], plugins=['noaa'],
                plugins_write=True)
out['rivers_closed'] = result[0]
out['rivers'] = team_setup.get_team_attributes('rivers')

### A team with a database of its own: the provisioning is the extension's (faked here).
calls = []
class FakeCore:
    def team_database_slug(self, name):
        return str(name).lower().replace('-', '_')
    def team_database_valid_name(self, name):
        return (name.isidentifier(), 'bad name')
    def team_database_create(self, base, base_attributes, team, kind, keys, name=None, grafana=None,
                             grafana_recorded=None):
        calls.append([base, sorted(base_attributes), team, kind, keys, name, grafana])
        return True, 'ok', {
            'attributes': {'flavor': 'postgresql', 'host': 'db', 'port': 5432,
                           'username': 'mrsm_' + name, 'password': 'generated-secret',
                           'database': name, 'teams': [team]},
            'summary': {'kind': kind, 'connector': keys, 'base': base, 'database': name,
                        'role': 'mrsm_' + name, 'readonly_role': 'mrsm_' + name + '_ro'},
            'notes': [],
            'grafana': None,
            'grafana_error': None,
        }
    def grafana_ensure_team(self, section, team, recorded=None):
        return True, 'ok', None
team_setup._core = lambda: FakeCore()
get_config('meerschaum', 'connectors').setdefault('sql', {})['pgbase'] = {
    'flavor': 'postgresql', 'host': 'db', 'port': 5432, 'username': 'u', 'password': 'p',
    'database': 'main',
}
out['bases'] = team_setup.database_bases()
result = submit(admin, 'Wet-Lands', storage='database', base='sql:pgbase')
out['wet_closed'] = result[0]
out['wet_alert'] = str(result[2])
out['calls'] = calls
out['wet'] = team_setup.get_team_attributes('Wet-Lands')
out['connector_live'] = dict(get_config('meerschaum', 'connectors', 'sql').get('wet_lands') or {})
from meerschaum.config._read_config import read_config
disk = read_config(keys=['meerschaum'], write_missing=False, substitute=False)
out['connector_disk'] = dict(disk['meerschaum']['connectors']['sql'].get('wet_lands') or {})
out['no_secret_in_team'] = 'generated-secret' not in json.dumps(out['wet'])
### A team's own connector is not a base for another; the same name twice is refused.
out['bases_after'] = team_setup.database_bases()
out['duplicate'] = str(submit(admin, 'Wet-Lands', storage='database', base='sql:pgbase')[1])

### Settings: what is stored, then edited (the database is kept).
trigger(json.dumps({'action': 'settings', 'index': 'Wet-Lands', 'type': 'team-action'}, sort_keys=True) + '.n_clicks')
from dash._callback_context import context_value
from dash._utils import AttributeDict
context_value.set(AttributeDict(**{'triggered_inputs': [{
    'prop_id': '{"action":"settings","index":"Wet-Lands","type":"team-action"}.n_clicks', 'value': 1,
}]}))
opened = callbacks.open_team_settings([1], None, admin)
out['settings_open'] = [opened[0], opened[2], opened[6], opened[7], opened[9]]
trigger('teams-settings-submit.n_clicks')
saved = callbacks.submit_team_settings(
    1, {'team': 'Wet-Lands'}, 'sql:wet_lands', False, ['sql:wet_lands', 'plugin:usgs'], ['usgs'],
    True, 0, admin,
)
out['settings_saved'] = saved[0]
out['wet_after'] = team_setup.get_team_attributes('Wet-Lands')
refused = callbacks.submit_team_settings(
    1, {'team': 'Wet-Lands'}, None, True, [], [], False, 0, editor,
)
out['settings_refused'] = str(refused[1])

### A connector another process wrote to the configuration is picked up.
import os, time
section = disk['meerschaum']
section['connectors']['sql']['elsewhere'] = {'flavor': 'sqlite', 'database': 'x.db'}
from meerschaum.api.dash import connectors_file
connectors_file.refresh_connectors()
from meerschaum.config._edit import write_config
time.sleep(0.05)
assert write_config({'meerschaum': section})
path = connectors_file.connectors_file()
os.utime(path, (time.time() + 5, time.time() + 5))
out['refreshed'] = connectors_file.refresh_connectors()
out['elsewhere'] = 'elsewhere' in get_config('meerschaum', 'connectors', 'sql')
print('JSON:' + json.dumps(out, default=str))
'''))
    for field in (
        'teams-new-name', 'teams-new-storage', 'teams-new-base', 'teams-new-database',
        'teams-new-instance', 'teams-new-isolated', 'teams-new-connectors', 'teams-new-plugins',
        'teams-new-plugins-write', 'teams-settings-instance', 'teams-settings-isolated',
        'teams-settings-connectors', 'teams-settings-plugins', 'teams-settings-plugins-write',
    ):
        assert field in out['fields'], field
    assert 'administrators' in out['editor'] and out['editor_exists'] is False

    assert out['rivers_closed'] is False
    rivers = out['rivers']
    assert rivers['isolated'] is True and rivers['plugins_write'] is True
    assert rivers['plugins'] == ['noaa']
    assert rivers['connectors'][0] == rivers['instance'] and 'plugin:noaa' in rivers['connectors']
    assert 'database' not in rivers

    ### `sql:main` is the sandbox's SQLite file: not a base.
    assert out['bases'] == ['sql:pgbase']
    assert out['wet_closed'] is False, out['wet_alert']
    assert len(out['calls']) == 1
    base, _, team, kind, keys, name, grafana = out['calls'][0]
    assert (base, team, kind, keys, name, grafana) == (
        'sql:pgbase', 'Wet-Lands', 'database', 'sql:wet_lands', 'wet_lands', None,
    )
    wet = out['wet']
    assert wet['instance'] == 'sql:wet_lands' and wet['connectors'] == ['sql:wet_lands']
    assert wet['isolated'] is True
    assert wet['database']['kind'] == 'database' and wet['database']['connector'] == 'sql:wet_lands'
    assert out['no_secret_in_team'] is True
    for where in ('connector_live', 'connector_disk'):
        assert out[where]['password'] == 'generated-secret', where
        assert out[where]['teams'] == ['Wet-Lands'], where
    assert out['bases_after'] == ['sql:pgbase']
    assert 'exists' in out['duplicate']

    assert out['settings_open'] == [True, {'team': 'Wet-Lands'}, 'sql:wet_lands', True, ['sql:wet_lands']]
    assert out['settings_saved'] is False
    after = out['wet_after']
    assert 'isolated' not in after and after['plugins_write'] is True
    assert after['connectors'] == ['sql:wet_lands', 'plugin:usgs'] and after['plugins'] == ['usgs']
    assert after['database'] == wet['database']
    assert 'administrators' in out['settings_refused']
    assert out['refreshed'] is True and out['elsewhere'] is True


def test_grafana_follows_console_renames_and_deletions_by_saved_id(sandbox):
    """
    Renaming or deleting a team in the console renames or retires its Grafana organization by
    the id saved in its attributes, and a Grafana failure is a warning, not a success.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
from meerschaum.api.dash.callbacks import users as callbacks
admin = sign_in('gf-admin', user_type='admin')
calls = []
class FakeCore:
    def grafana_rename_team(self, section, org_id, new):
        calls.append(['rename', org_id, new])
        return False, 'Grafana: renaming an organization failed: 409'
    def grafana_retire_team(self, section, team, org_id):
        calls.append(['retire', team, org_id])
        return True, 'Success'
    def grafana_ensure_team(self, section, team, recorded=None):
        calls.append(['ensure', team, [list(r) for r in (recorded or [])]])
        return True, 'Success', 41
team_setup._core = lambda: FakeCore()
team_setup.grafana_enabled = lambda: True
team_setup.grafana_config = lambda: {'enabled': True}
team('gf-data', grafana={'org_id': 7})
team('gf-other', grafana={'org_id': 8})
team('gf-plain')
out = {}

trigger('teams-rename-submit.n_clicks')
renamed = callbacks.submit_rename_team(
    1, {'action': 'rename', 'team': 'gf-data'}, 'gf-analytics', 0, admin,
)
out['rename_alert'] = renamed[2].to_plotly_json()['props']
out['renamed_exists'] = mrsm.Team('gf-analytics', instance=conn).exists()

trigger('teams-delete-submit.n_clicks')
deleted = callbacks.submit_delete_team(
    1, {'action': 'delete', 'team': 'gf-analytics'}, 'gf-analytics', 0, admin,
)
out['delete_alert'] = deleted[2].to_plotly_json()['props']

### A team without an organization gets one when an administrator saves its settings.
trigger('teams-settings-submit.n_clicks')
saved = callbacks.submit_team_settings(
    1, {'team': 'gf-plain'}, None, False, [], [], False, 0, admin,
)
out['plain'] = team_setup.get_team_attributes('gf-plain')
out['calls'] = calls
print('JSON:' + json.dumps(out, default=str))
'''))
    assert out['renamed_exists'] is True
    assert out['calls'][0] == ['rename', 7, 'gf-analytics']
    assert out['rename_alert']['color'] == 'warning', out['rename_alert']
    assert '409' in json.dumps(out['rename_alert']['children'])
    assert out['calls'][1] == ['retire', 'gf-analytics', 7]
    assert out['delete_alert']['color'] == 'success', out['delete_alert']
    ensure = out['calls'][2]
    assert ensure[0] == 'ensure' and ensure[1] == 'gf-plain'
    assert ['gf-other', 8] in ensure[2]
    assert out['plain']['grafana'] == {'org_id': 41}


def test_a_deleted_teams_connector_is_not_inherited_by_name(sandbox):
    """
    Deleting a team in the console keeps its connector (and its database) but retires the
    connector's reservation, so a new team of that name gets nothing of the old one; renaming a
    team moves its reservation; and a name a connector is still reserved for is refused.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
from meerschaum.config._read_config import read_config
attributes = {'flavor': 'sqlite', 'database': 'old.db'}
assert team_setup.write_connector('sql:res_old', dict(attributes, teams=['ti-res']))[0]
assert team_setup.write_connector('sql:res_move', dict(attributes, teams=['ti-move']))[0]
assert team_setup.write_connector('sql:res_left', dict(attributes, teams=['ti-left']))[0]
out = {}
### A name a connector is still reserved for (no such team) is refused, by both dialogs.
out['create_refused'] = team_setup.create_team('ti-left', isolated=True)
team('ti-other')
out['rename_refused'] = team_records.rename_team('ti-other', 'ti-left')

### Delete: the connector stays, its reservation names no team.
old = team('ti-res')
old_id = old.id
out['deleted'] = team_records.delete_team('ti-res')
disk = read_config(keys=['meerschaum'], write_missing=False, substitute=False)
out['old_teams'] = disk['meerschaum']['connectors']['sql']['res_old']['teams']
out['old_kept'] = disk['meerschaum']['connectors']['sql']['res_old']['database']
out['old_id'] = old_id
out['reserved_after_delete'] = team_setup.reserved_connectors('ti-res')
### A new team of the deleted team's name is created and gets nothing.
out['recreated'] = team_setup.create_team('ti-res', isolated=True)

### Rename: the reservation follows the team.
team('ti-move')
out['renamed'] = team_records.rename_team('ti-move', 'ti-moved')
disk = read_config(keys=['meerschaum'], write_missing=False, substitute=False)
out['moved_teams'] = disk['meerschaum']['connectors']['sql']['res_move']['teams']
print('JSON:' + json.dumps(out, default=str))
'''))
    assert out['create_refused'][0] is False, out
    assert 'sql:res_left' in out['create_refused'][1]
    assert out['rename_refused'][0] is False and 'sql:res_left' in out['rename_refused'][1]
    assert out['deleted'][0] is True, out
    assert out['old_teams'] == [f"Deleted team ti-res #{out['old_id']}"], out
    assert out['old_kept'] == 'old.db'
    assert out['reserved_after_delete'] == []
    assert out['recreated'][0] is True, out
    assert out['renamed'][0] is True, out
    assert out['moved_teams'] == ['ti-moved']


def test_a_team_connector_is_the_only_change_to_the_configuration_file(sandbox):
    """
    New team's connector (and a rename's reservations) are written to `meerschaum.yaml` as the
    file holds them: references stay references, and `sql:main` from `MRSM_SQL_MAIN` or an
    `MRSM_CONFIG` patch is never written. The file holding the team's password is owner-only.
    """
    import os
    import stat
    root, plugins = sandbox
    config_dir = root / 'config'
    config_dir.mkdir(parents=True, exist_ok=True)
    path = config_dir / 'meerschaum.yaml'
    path.write_text(
        "connectors:\n"
        "  sql:\n"
        "    shared:\n"
        "      flavor: sqlite\n"
        "      database: MRSM{meerschaum:connectors:sql:local:database}\n"
        "  api:\n"
        "    upstream:\n"
        "      host: api.example.com\n"
    )
    os.chmod(path, 0o644)
    out = extract_json(run_python(root, plugins, SEED + '''
from meerschaum.config._read_config import read_config
from meerschaum.config import get_config
out = {}
out['main_live'] = get_config('meerschaum', 'connectors', 'sql', 'main', 'uri')
out['written'] = team_setup.write_connector(
    'sql:wetlands', {'flavor': 'sqlite', 'database': 'w.db', 'password': 'team-generated-pw',
                     'teams': ['ti-cfg']},
)
team('ti-cfg')
out['renamed'] = team_records.rename_team('ti-cfg', 'ti-cfg2')
print('JSON:' + json.dumps(out, default=str))
''', extra_env={
        'MRSM_SQL_MAIN': 'timescaledb://mrsm:env-only-pw-4242@127.0.0.1:1/meerschaum',
        'MRSM_CONFIG': json.dumps({'meerschaum': {'connectors': {'api': {'upstream': {
            'password': 'patch-only-k3y-31337',
        }}}}}),
    }))
    assert 'env-only-pw-4242' in out['main_live'], out
    assert out['written'][0] is True, out
    assert out['renamed'][0] is True, out
    text = path.read_text()
    assert 'env-only-pw-4242' not in text, text
    assert 'patch-only-k3y-31337' not in text, text
    assert 'MRSM{meerschaum:connectors:sql:local:database}' in text, text
    assert 'team-generated-pw' in text, text
    assert '- ti-cfg2' in text, text
    assert 'main:' not in text, text
    assert stat.S_IMODE(os.stat(path).st_mode) & 0o077 == 0, oct(os.stat(path).st_mode)


def test_team_setup_warns_when_api_instance_policy_blocks_team_instance(sandbox):
    """
    Creating or editing a team with a default instance blocked by `api:permissions:instances`
    succeeds but appends a warning note and renders a warning alert in the Users & Teams dialogs.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
import meerschaum.api as api
from meerschaum.api.dash.callbacks import users as callbacks

admin = sign_in('pol-admin', user_type='admin')
default = str(api.get_api_connector())
api.permissions_config.setdefault('instances', {})['allow_multiple_instances'] = False
api.permissions_config['instances']['allowed_instance_keys'] = [default]

out = {}
trigger('teams-new-submit.n_clicks')
created = callbacks.submit_new_team(
    1, 'pol-team', 'instance', None, None, 'sql:whitedl', True, [], [], False, 0, admin,
)
out['create_closed'] = created[0]
out['create_alert'] = created[2].to_plotly_json()['props']

trigger('teams-settings-submit.n_clicks')
edited = callbacks.submit_team_settings(
    1, {'team': 'pol-team'}, 'sql:whitedl', True, ['sql:whitedl'], [], False, 0, admin,
)
out['edit_closed'] = edited[0]
out['edit_alert'] = edited[2].to_plotly_json()['props']

### Once the API policy allows it, saving again returns a normal success alert without a warning.
api.permissions_config['instances']['allow_multiple_instances'] = True
api.permissions_config['instances']['allowed_instance_keys'] = ['*']
trigger('teams-settings-submit.n_clicks')
edited_ok = callbacks.submit_team_settings(
    1, {'team': 'pol-team'}, 'sql:whitedl', True, ['sql:whitedl'], [], False, 0, admin,
)
out['edit_ok_alert'] = edited_ok[2].to_plotly_json()['props']
print('JSON:' + json.dumps(out, default=str))
'''))
    assert out['create_closed'] is False
    assert out['create_alert']['color'] == 'warning', out['create_alert']
    create_text = json.dumps(out['create_alert']['children'])
    assert 'allow_multiple_instances' in create_text and 'allowed_instance_keys' in create_text
    assert 'sql:whitedl' in create_text

    assert out['edit_closed'] is False
    assert out['edit_alert']['color'] == 'warning', out['edit_alert']
    edit_text = json.dumps(out['edit_alert']['children'])
    assert 'allow_multiple_instances' in edit_text and 'sql:whitedl' in edit_text

    assert out['edit_ok_alert']['color'] == 'success', out['edit_ok_alert']
