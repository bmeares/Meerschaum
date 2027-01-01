#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""Console visibility, instance policy and acting team selection for isolated teams."""

from tests.api_host._helpers import run_python, extract_json, check_reserved_instance_visibility
from tests.api_host._team_sessions import SEED


def test_members_of_an_isolated_team_are_walled_off_from_everyone(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
from meerschaum.api.dash import overview, connector_listing, components
from meerschaum.api.dash.users import visible_teams
from meerschaum.connectors import get_connector
team('wetlands', isolated=True, instance='sql:wetdb', connectors=['sql:wetdb'], plugins=['noaa'])
team('open')
SESSIONS = {
    'admin': sign_in('ti-admin', user_type='admin'),
    'ann': sign_in('ti-ann', role='operator', teams={'wetlands': 'member'}),
    'mixed': sign_in('ti-mixed', teams={'wetlands': 'member', 'open': 'member'}),
    'bob': sign_in('ti-bob'),
}
make('legacy')
make('everyone_public', {'team': 'open', 'visibility': 'everyone'})
make('wet', {'team': 'wetlands'})
make('open_only', {'team': 'open'})
get_connector('sql', 'wetdb', flavor='sqlite', database=':memory:', teams=['wetlands'])
get_connector('sql', 'shared', flavor='sqlite', database=':memory:')

out = {}
for who, session in SESSIONS.items():
    viewer = access.resolve_viewer(session)
    seen = sorted(
        mk for ck, mk, lk, parameters in access.registered_pipes(conn)
        if ck == 'ti:src' and access.can_see_pipe(viewer, parameters, instance=conn)
    )
    out[who] = {
        'isolated': viewer.is_isolated,
        'pipes': seen,
        'overview': overview.pipes_summary(conn, viewer=viewer)['total'],
        'everyone': viewer.in_team('Everyone'),
        'withheld': sorted(p for p in ('actions:execute', 'webterm:use', 'instance:chain') if viewer.can(p)),
        'instance': viewer.default_instance,
        'plugins': [viewer.can_use_plugin('noaa'), viewer.can_use_plugin('usgs')],
        'connectors': [
            connector_listing.connector_team_allows(keys, viewer)
            for keys in ('sql:wetdb', 'sql:shared', INSTANCE)
        ],
        'teams': sorted(t['name'] for t in visible_teams(team_records.list_teams(), access.resolve_viewer(session, fresh=True))),
        'team_names': viewer_model.principal_of(viewer).team_names if viewer.principal is None else viewer.principal.team_names,
    }

### Jobs: a local job is Everyone's; a team's job is its team's.
from meerschaum.jobs import filter_visible_jobs
class FakeJob:
    def __init__(self, name, properties):
        self.name = name
        self._properties = properties
    def get_daemon_properties(self):
        return self._properties
jobs = {
    'local': FakeJob('local', {}),
    'wet': FakeJob('wet', {'owner': 'ti-mixed', 'team': 'wetlands'}),
}
for who, session in SESSIONS.items():
    out[who]['jobs'] = sorted(filter_visible_jobs(access.resolve_viewer(session), jobs))
print('JSON:' + json.dumps(out, default=str))
'''))
    ann, mixed, bob, admin = out['ann'], out['mixed'], out['bob'], out['admin']
    assert ann['isolated'] is True and ann['everyone'] is False
    assert ann['pipes'] == ['wet'] and ann['overview'] == 1
    ### An Operator loses what acts with the server's credentials.
    assert ann['withheld'] == []
    assert ann['instance'] == 'sql:wetdb'
    assert ann['plugins'] == [True, False]
    ### Their team's connector, not an unrestricted one, nor the API's own instance.
    assert ann['connectors'] == [True, False, False]
    assert ann['teams'] == ['wetlands'] and ann['team_names'] == ['wetlands']
    assert ann['jobs'] == ['wet']

    assert mixed['isolated'] is False and mixed['everyone'] is True
    assert mixed['pipes'] == ['everyone_public', 'legacy', 'open_only', 'wet']
    assert mixed['connectors'] == [True, True, True]
    assert mixed['jobs'] == ['local', 'wet']
    assert mixed['plugins'] == [True, True]

    assert bob['isolated'] is False
    assert bob['pipes'] == ['everyone_public', 'legacy']
    assert bob['connectors'] == [False, True, True]
    assert bob['jobs'] == ['local'] and bob['teams'] == ['Everyone']

    assert admin['isolated'] is False
    assert admin['pipes'] == ['everyone_public', 'legacy', 'open_only', 'wet']
    assert admin['jobs'] == ['local', 'wet']


def test_isolated_team_instance_policy_refusal_never_falls_back_to_api_default(sandbox):
    """
    When an isolated team's default instance is blocked by `api:permissions:instances`, Dash
    never falls back to showing or querying the API's own instance (which the isolated viewer
    cannot access), distinguishes policy denial from team isolation, and surfaces one clear alert.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
import flask
import meerschaum.api as api
from meerschaum.connectors import get_connector
from meerschaum.api.dash import components, instances
from meerschaum.api.dash.pages import pipes as pipes_page
from meerschaum.api.dash.callbacks import pipes as pipes_cb

team('whitedl', isolated=True, instance='sql:whitedl', connectors=['sql:whitedl'])
get_connector('sql', 'whitedl', flavor='sqlite', database=':memory:', teams=['whitedl'])
session = sign_in('whitedl-mgr', role='operator', teams={'whitedl': 'manager'})
viewer = access.resolve_viewer(session)
default = str(api.get_api_connector())

app = flask.Flask('t')
out = {'default': default}

orig_in_request = viewer_model.in_request
orig_current_viewer = viewer_model.current_viewer
viewer_model.in_request = lambda: True
viewer_model.current_viewer = access.current_viewer = lambda: viewer
try:
    ### 1. API forbids additional instances (`allow_multiple_instances=False`, narrow allowlist).
    api.permissions_config.setdefault('instances', {})['allow_multiple_instances'] = False
    api.permissions_config['instances']['allowed_instance_keys'] = [default, 'sql:sra']

    with app.test_request_context('/dash/pipes'):
        out['fresh_problem'] = instances.instance_problem()
        out['fresh_display'] = instances.display_instance_keys()
        out['fresh_page'] = list(instances.page_instance())
        out['req_problem'] = instances.instance_problem('sql:whitedl')
        out['req_page'] = list(instances.page_instance('sql:whitedl'))
        try:
            instances.get_instance('sql:whitedl', strict=True)
            out['strict_whitedl'] = None
        except PermissionError as e:
            out['strict_whitedl'] = str(e)
        try:
            instances.get_instance(default, strict=True)
            out['strict_default'] = None
        except PermissionError as e:
            out['strict_default'] = str(e)
        out['default_problem'] = instances.instance_problem(default)

        layout = pipes_page.layout('/dash/pipes', 'http://localhost/dash/pipes')
        meta = next(
            node.data for node in components._walk_components(layout)
            if getattr(node, 'id', None) == 'pipes-page-meta'
        )
        alert = next(
            node.children for node in components._walk_components(layout)
            if getattr(node, 'id', None) == 'pipes-instance-alert'
        )
        out['pipes_meta'] = meta
        out['pipes_instance_alert'] = str(alert)
        cb_token = context_value.set(AttributeDict(**{
            'triggered_inputs': [{'prop_id': 'pipes-location.search', 'value': ''}],
        }))
        try:
            store, cb_alert = pipes_cb.load_pipes_rows('', 0, '/dash/pipes', meta, session, None)
        finally:
            context_value.reset(cb_token)
        out['cb_store_instance'] = store['instance']
        out['cb_rows'] = pipes_cb.pipes_table.store_rows(store, access.resolve_viewer(session))[1]
        out['cb_alert'] = cb_alert

    ### 2. API allows multiple instances, but the browser still holds a stale `sql:main` cookie.
    api.permissions_config['instances']['allow_multiple_instances'] = True
    api.permissions_config['instances']['allowed_instance_keys'] = ['*']
    with app.test_request_context(
        '/dash/pipes', headers={'Cookie': f'mrsm-instance={default.replace(":", "%3A")}'}
    ):
        out['stale_cookie_page'] = list(instances.page_instance())
    with app.test_request_context('/dash/pipes'):
        out['allowed_page'] = list(instances.page_instance())
finally:
    viewer_model.in_request = orig_in_request
    viewer_model.current_viewer = access.current_viewer = orig_current_viewer

print('JSON:' + json.dumps(out, default=str))
'''))
    default = out['default']
    for key in ('fresh_problem', 'req_problem', 'pipes_instance_alert'):
        msg = out[key]
        assert msg and "'sql:whitedl'" in msg, (key, msg)
        assert 'allow_multiple_instances' in msg and 'allowed_instance_keys' in msg, (key, msg)
        assert f'showing {default} instead' not in msg, (key, msg)
    assert out['fresh_display'] == 'sql:whitedl'
    assert out['fresh_page'][0] == 'sql:whitedl' and out['fresh_page'][2] is True
    assert out['req_page'][0] == 'sql:whitedl' and out['req_page'][2] is True
    assert 'allow_multiple_instances' in (out['strict_whitedl'] or '')
    assert 'not available to your teams' in (out['strict_default'] or '')
    assert 'not available to this API' not in (out['strict_default'] or '')
    assert 'not available to your teams' in (out['default_problem'] or '')
    assert "'sql:whitedl'" in (out['default_problem'] or '')
    assert f'showing {default} instead' not in (out['default_problem'] or '')

    assert out['pipes_meta']['instance'] == 'sql:whitedl'
    assert out['pipes_meta']['instance_blocked'] is True
    assert out['cb_store_instance'] == 'sql:whitedl'
    assert out['cb_rows'] == []
    assert out['cb_alert'] == []

    stale_keys, stale_problem, stale_blocked = out['stale_cookie_page']
    assert stale_keys == 'sql:whitedl' and stale_blocked is False
    assert 'not available to your teams' in stale_problem and 'showing sql:whitedl instead' in stale_problem
    assert out['allowed_page'] == ['sql:whitedl', None, False]


def test_pages_dropdown_nests_large_plugin_groups_and_respects_team_plugins(sandbox):
    """
    The navbar's Pages dropdown nests multi-page groups in collapsible `<details>` (collapsed by
    default when a group has > 3 pages, expanded when small or active), strips redundant group
    prefixes, nests sub-paths, and hides plugins disallowed for an isolated viewer.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
import plotly.utils
from meerschaum.api.dash import components
from meerschaum.api.dash.callbacks import dashboard as dash_cb
from meerschaum.plugins import _plugin_endpoints_to_pages

team('pg-iso-team', isolated=True, instance='sql:whitedl', connectors=['sql:whitedl'], plugins=['solo'])
admin = sign_in('pg-admin', user_type='admin')
isolated = sign_in('pg-iso', role='operator', teams={'pg-iso-team': 'member'})

def _dummy():
    return None

orig_pages = dict(_plugin_endpoints_to_pages)
orig_paths = dict(dash_cb._paths)
try:
    _plugin_endpoints_to_pages.clear()
    _plugin_endpoints_to_pages['Anchored'] = {
        'anchored': {'function': _dummy, 'page_key': 'anchored'},
        'anchored/login': {'function': _dummy, 'page_key': 'anchored/login'},
        'anchored/crew': {'function': _dummy, 'page_key': 'anchored/crew'},
        'anchored/calendar': {'function': _dummy, 'page_key': 'anchored/calendar'},
        'anchored/admin/users': {'function': _dummy, 'page_key': 'anchored/admin/users'},
        'anchored/admin/audit': {'function': _dummy, 'page_key': 'anchored/admin/audit'},
    }
    _plugin_endpoints_to_pages['Reports'] = {
        'reports/daily': {'function': _dummy, 'page_key': 'reports/daily'},
        'reports/weekly': {'function': _dummy, 'page_key': 'reports/weekly'},
    }
    _plugin_endpoints_to_pages['Solo'] = {
        'solo/home': {'function': _dummy, 'page_key': 'solo/home'},
    }
    _plugin_endpoints_to_pages['Weather'] = {
        'forecast': {'function': _dummy, 'page_key': 'forecast'},
    }
    for ep in (
        '/dash/anchored', '/dash/anchored/login', '/dash/anchored/crew',
        '/dash/anchored/calendar', '/dash/anchored/admin/users', '/dash/anchored/admin/audit',
        '/dash/reports/daily', '/dash/reports/weekly', '/dash/solo/home', '/dash/forecast',
    ):
        dash_cb._paths[ep] = True

    def plain(comp):
        return json.loads(json.dumps(comp, cls=plotly.utils.PlotlyJSONEncoder))

    def walk(node):
        if isinstance(node, list):
            for child in node:
                yield from walk(child)
        elif isinstance(node, dict):
            yield node
            yield from walk(node.get('props', {}).get('children'))

    def summarize(menu):
        p = plain(menu)
        details = []
        top_items = []
        for child in p.get('props', {}).get('children') or []:
            if child.get('type') == 'Details':
                props = child.get('props', {})
                labels = [
                    n.get('props', {}).get('children')
                    for n in walk(child)
                    if n.get('type') == 'DropdownMenuItem'
                ]
                subgroups = [
                    n.get('props', {}).get('open')
                    for n in walk(props.get('children'))
                    if n.get('type') == 'Details'
                ]
                details.append({
                    'group': props.get('data-mrsm-pages-group'),
                    'open': bool(props.get('open', False)),
                    'labels': labels,
                    'subgroups': subgroups,
                })
            elif child.get('type') == 'DropdownMenuItem':
                top_items.append(child.get('props', {}).get('children'))
        return {'details': details, 'top_items': top_items}

    admin_viewer = access.resolve_viewer(admin)
    iso_viewer = access.resolve_viewer(isolated)
    out = {
        'pipes': summarize(components._build_pages_menu('/dash/pipes', viewer=admin_viewer)),
        'active_anchored': summarize(components._build_pages_menu('/dash/anchored/login', viewer=admin_viewer)),
        'iso_groups': sorted(components.get_plugin_nav_pages(viewer=iso_viewer).keys()),
    }
finally:
    _plugin_endpoints_to_pages.clear()
    _plugin_endpoints_to_pages.update(orig_pages)
    dash_cb._paths.clear()
    dash_cb._paths.update(orig_paths)

print('JSON:' + json.dumps(out, default=str))
'''))
    pipes_groups = {g['group']: g for g in out['pipes']['details']}
    assert pipes_groups['Anchored']['open'] is False
    assert pipes_groups['Anchored']['labels'] == ['Anchored', 'Login', 'Crew', 'Calendar', 'Users', 'Audit']
    assert len(pipes_groups['Anchored']['subgroups']) == 1
    assert pipes_groups['Reports']['open'] is True
    assert pipes_groups['Reports']['labels'] == ['Daily', 'Weekly']
    assert out['pipes']['top_items'] == ['Solo / Home', 'Weather', 'Forecast']

    active_groups = {g['group']: g for g in out['active_anchored']['details']}
    assert active_groups['Anchored']['open'] is True
    assert out['iso_groups'] == ['Solo']


def test_team_switcher_narrows_instances_pipes_connectors_plugins_and_jobs(sandbox):
    """
    Choosing a team in the navbar's Team switcher (`mrsm-team` cookie) narrows an admin or
    multi-team user to acting as that team across instances, pipes, connectors, plugins, jobs,
    and permissions, while keeping the switcher able to return to All teams and rejecting forged
    cookies.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
import flask
import plotly.utils
from meerschaum.connectors import get_connector
from meerschaum.jobs import filter_visible_jobs
from meerschaum.api.dash import components, connector_listing, instances

team('sw-alpha', isolated=True, instance='sql:swalpha', connectors=['sql:swalpha'], plugins=['noaa'])
team('sw-beta', isolated=True, instance='sql:swbeta', connectors=['sql:swbeta'], plugins=['usgs'])
team('sw-open')

get_connector('sql', 'swalpha', flavor='sqlite', database=':memory:', teams=['sw-alpha'])
get_connector('sql', 'swbeta', flavor='sqlite', database=':memory:', teams=['sw-beta'])
get_connector('sql', 'swshared', flavor='sqlite', database=':memory:')

make('sw_everyone')
make('sw_alpha', {'team': 'sw-alpha'})
make('sw_beta', {'team': 'sw-beta'})
make('sw_open', {'team': 'sw-open'})

class FakeJob:
    def __init__(self, name, properties):
        self.name = name
        self._properties = properties
    def get_daemon_properties(self):
        return self._properties

jobs = {
    'j_local': FakeJob('j_local', {}),
    'j_alpha': FakeJob('j_alpha', {'owner': 'u', 'team': 'sw-alpha'}),
    'j_beta': FakeJob('j_beta', {'owner': 'u', 'team': 'sw-beta'}),
}

admin = sign_in('sw-admin', user_type='admin')
multi = sign_in('sw-multi', role='operator', teams={'sw-alpha': 'manager', 'sw-beta': 'member'})
solo = sign_in('sw-solo', role='operator', teams={'sw-alpha': 'member'})
plain_user = sign_in('sw-plain', role='operator')

app = flask.Flask('t')

def plain(comp):
    return json.loads(json.dumps(comp, cls=plotly.utils.PlotlyJSONEncoder))

def find_id(node, target_id):
    if isinstance(node, list):
        for child in node:
            found = find_id(child, target_id)
            if found is not None:
                return found
    elif isinstance(node, dict):
        if node.get('props', {}).get('id') == target_id:
            return node
        return find_id(node.get('props', {}).get('children'), target_id)
    return None

def snapshot(session, team_cookie=None):
    headers = {}
    cookies = [f"mrsm-session-id={session['session-id']}"]
    if team_cookie is not None:
        cookies.append(f"mrsm-team={team_cookie}")
    headers['Cookie'] = '; '.join(cookies)
    with app.test_request_context('/dash/pipes', headers=headers):
        viewer = access.resolve_viewer(session)
        nav = plain(components.build_pages_navbar(pathname='/dash/pipes', session_id=session['session-id']))
        team_sel = find_id(nav, 'pages-team-select')
        inst_sel = find_id(nav, 'pages-instance-select')
        pipes = sorted(
            mk for ck, mk, lk, parameters in access.registered_pipes(conn)
            if ck == 'ti:src' and mk.startswith('sw_') and access.can_see_pipe(viewer, parameters, instance=conn)
        )
        return {
            'is_admin': viewer.is_admin,
            'is_real_admin': viewer.is_real_admin,
            'acting_team': viewer.acting_team,
            'isolated': viewer.is_isolated,
            'default_instance': viewer.default_instance,
            'display_instance': instances.display_instance_keys(),
            'manages_beta': viewer.manages('sw-beta'),
            'webterm': viewer.can('webterm:use'),
            'actions': viewer.can('actions:execute'),
            'pipes': pipes,
            'connectors': [
                connector_listing.connector_team_allows(k, viewer)
                for k in ('sql:swalpha', 'sql:swbeta', 'sql:swshared', INSTANCE)
            ],
            'plugins': [viewer.can_use_plugin('noaa'), viewer.can_use_plugin('usgs')],
            'jobs': sorted(filter_visible_jobs(viewer, jobs)),
            'team_select_options': (
                [o['value'] for o in team_sel['props']['options']] if team_sel else None
            ),
            'team_select_value': (team_sel['props']['value'] if team_sel else None),
            'team_select_acting_class': (
                'team-select-acting' in (team_sel['props'].get('class_name') or '')
                if team_sel else False
            ),
            'instance_select_options': (
                [o['value'] for o in inst_sel['props']['options']] if inst_sel else None
            ),
        }

out = {
    'admin_all': snapshot(admin),
    'admin_alpha': snapshot(admin, 'sw-alpha'),
    'admin_everyone': snapshot(admin, 'Everyone'),
    'multi_all': snapshot(multi),
    'multi_beta': snapshot(multi, 'sw-beta'),
    'multi_forged_open': snapshot(multi, 'sw-open'),
    'multi_forged_everyone': snapshot(multi, 'Everyone'),
    'solo': snapshot(solo),
    'plain_user': snapshot(plain_user),
}
print('JSON:' + json.dumps(out, default=str))
'''))
    # Admin: All teams -> sees everything and has switcher with all teams
    a_all = out['admin_all']
    assert a_all['is_admin'] is True and a_all['acting_team'] is None
    assert a_all['team_select_options'][0] == 'All teams' and a_all['team_select_options'][-1] == 'Everyone'
    for name in ('sw-alpha', 'sw-beta', 'sw-open'):
        assert name in a_all['team_select_options']
    assert a_all['team_select_value'] == 'All teams' and a_all['team_select_acting_class'] is False
    assert a_all['pipes'] == ['sw_alpha', 'sw_beta', 'sw_everyone', 'sw_open']

    # Admin acting as isolated team `sw-alpha`
    a_w = out['admin_alpha']
    assert a_w['is_admin'] is False and a_w['is_real_admin'] is True
    assert a_w['acting_team'] == 'sw-alpha' and a_w['isolated'] is True
    assert a_w['default_instance'] == 'sql:swalpha' and a_w['display_instance'] == 'sql:swalpha'
    assert a_w['webterm'] is False and a_w['actions'] is False
    assert a_all['actions'] is True
    assert a_w['pipes'] == ['sw_alpha']
    assert a_w['connectors'] == [True, False, False, False]
    assert a_w['plugins'] == [True, False]
    assert a_w['jobs'] == ['j_alpha']
    # Admin can still see all teams in the switcher to return to All teams
    assert a_w['team_select_options'][0] == 'All teams' and 'sw-alpha' in a_w['team_select_options']
    assert a_w['team_select_value'] == 'sw-alpha' and a_w['team_select_acting_class'] is True
    assert a_w['instance_select_options'] == ['sql:swalpha']

    # Admin acting as Everyone
    a_ev = out['admin_everyone']
    assert a_ev['is_admin'] is False and a_ev['acting_team'] == 'Everyone'
    assert a_ev['actions'] is False and a_ev['webterm'] is False
    assert a_ev['pipes'] == ['sw_everyone']
    assert a_ev['connectors'] == [False, False, True, True]
    assert a_ev['jobs'] == ['j_local']

    # Multi-team isolated user (`sw-alpha` manager + `sw-beta` member)
    m_all = out['multi_all']
    assert m_all['team_select_options'] == ['All teams', 'sw-alpha', 'sw-beta']
    assert m_all['pipes'] == ['sw_alpha', 'sw_beta']
    assert m_all['jobs'] == ['j_alpha', 'j_beta']

    m_beta = out['multi_beta']
    assert m_beta['acting_team'] == 'sw-beta' and m_beta['isolated'] is True
    assert m_beta['manages_beta'] is False  # keeps real member role, never escalated
    assert m_beta['default_instance'] == 'sql:swbeta' and m_beta['display_instance'] == 'sql:swbeta'
    assert m_beta['pipes'] == ['sw_beta']
    assert m_beta['connectors'] == [False, True, False, False]
    assert m_beta['plugins'] == [False, True]
    assert m_beta['jobs'] == ['j_beta']
    assert m_beta['instance_select_options'] == ['sql:swbeta']

    # Forged cookies for unauthorized teams / Everyone are safely ignored
    assert out['multi_forged_open']['acting_team'] is None
    assert out['multi_forged_open']['pipes'] == ['sw_alpha', 'sw_beta']
    assert out['multi_forged_everyone']['acting_team'] is None
    assert out['multi_forged_everyone']['pipes'] == ['sw_alpha', 'sw_beta']

    # Single-team isolated user & Everyone-only user do not see the team switcher
    assert out['solo']['team_select_options'] is None
    assert out['plain_user']['team_select_options'] is None


def test_acting_team_fails_closed_when_team_lookup_unavailable(sandbox):
    """
    If team records cannot be loaded while evaluating `mrsm-team`, `apply_acting_team` must fail
    closed (returning the unchanged base viewer) instead of dropping isolation or escalating grants.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
import os
from meerschaum.api.dash import team_setup

team('fc-alpha', isolated=True, instance='sql:fcalpha', connectors=['sql:fcalpha'], plugins=['noaa'])
team('fc-beta', isolated=True, instance='sql:fcbeta', connectors=['sql:fcbeta'], plugins=['usgs'])
multi = sign_in('fc-multi', role='operator', teams={'fc-alpha': 'member', 'fc-beta': 'member'})
base = access.resolve_viewer(multi)

orig_cached = viewer_model._cached_teams
try:
    viewer_model._cached_teams = lambda conn: []
    when_empty = viewer_model.apply_acting_team(base, 'fc-beta')
    def _boom(conn):
        raise RuntimeError('db down')
    viewer_model._cached_teams = _boom
    when_error = viewer_model.apply_acting_team(base, 'fc-beta')
finally:
    viewer_model._cached_teams = orig_cached

# Also verify `team_setup.create_team` aborts before `team_database_create` when config is unwritable.
called = {'db_create': False}
orig_access = os.access
orig_core = team_setup._core
real_core = orig_core()
class _FakeCore:
    def __getattr__(self, name):
        return getattr(real_core, name)
    def team_database_create(self, *args, **kwargs):
        called['db_create'] = True
        return True, 'created', {}

try:
    team_setup._core = lambda: _FakeCore()
    os.access = lambda p, mode: False if 'config' in str(p) else orig_access(p, mode)
    ok_unwritable, msg_unwritable = team_setup.create_team(
        'fc-new', isolated=True, storage='database', base='sql:main', conn=conn,
    )
finally:
    os.access = orig_access
    team_setup._core = orig_core

print('JSON:' + json.dumps({
    'empty_acting': when_empty.acting_team,
    'empty_isolated': when_empty.is_isolated,
    'error_acting': when_error.acting_team,
    'error_isolated': when_error.is_isolated,
    'ok_unwritable': ok_unwritable,
    'msg_unwritable': msg_unwritable,
    'db_create_called': called['db_create'],
}))
'''))
    assert out['empty_acting'] is None and out['empty_isolated'] is True
    assert out['error_acting'] is None and out['error_isolated'] is True
    assert out['ok_unwritable'] is False
    assert 'chown -R meerschaum:meerschaum /meerschaum/config' in out['msg_unwritable']
    assert out['db_create_called'] is False


def test_reserved_instance_shows_untagged_pipes_to_members_and_acting_admins(sandbox):
    check_reserved_instance_visibility(sandbox, SEED)
