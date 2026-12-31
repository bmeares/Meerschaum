"""Console SQL authorization uses server parsing, physical aliases and the actual source."""


from tests.api_host._helpers import run_python, extract_json


SETUP = '''
import json
import meerschaum as mrsm
from unittest import mock
from meerschaum.api import get_api_connector
from meerschaum.api.dash import access, sql_guard
conn = get_api_connector()
viewer = access.make_viewer('guard-reader', role='editor', teams={'data': 'member'})
'''


def test_physical_sqlite_targets_and_preview_use_the_shared_guard(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SETUP + '''
from meerschaum.api.dash import pipe_writes
from meerschaum.utils.sql import truncate_item_name
logical = 'hidden_' + 'segment_' * 150
physical = truncate_item_name(logical, 'sqlite')
assert len(logical) > 1024 and len(physical) <= 1024
hidden = mrsm.Pipe('guard:src', 'long-hidden', instance=conn, parameters={
    'target': logical, 'columns': {'id': 'id'},
    'access': {'team': 'ops', 'owner': 'other', 'visibility': 'private'},
})
assert hidden.sync([{'id': 7}])[0]
assert conn.value('SELECT id FROM "' + physical + '"') == 7
candidate = mrsm.Pipe(str(conn), 'new-definition', instance=conn, temporary=True)
metadata = sql_guard.pipe_metadata(hidden)
query = 'SELECT * FROM "' + physical + '"'
out = {
    'physical': physical in metadata['targets'],
    'definition': sql_guard.check_parameters(viewer, candidate, {'fetch': {'definition': query}}),
    'preview': sql_guard.check_query(viewer, query, candidate),
    'target': sql_guard.check_parameters(viewer, candidate, {'target': physical}),
    'config_target': sql_guard.check_parameters(viewer, candidate,
        {'target': 'MRSM{meerschaum:instance}'}),
    'inserted_target': pipe_writes._check_sql(viewer, candidate,
        {'target': '{{ self.parameters["t"] }}', 't': 'a'},
        {'target': '{{ self.parameters["t"] }}', 't': 'mrsm_users'})[1],
    'quoted_table': sql_guard.check_query(viewer, 'SELECT 1 AS "{{ self }}"', candidate),
    'internal': sql_guard.check_parameters(viewer,
        mrsm.Pipe('mrsm', 'users', instance=conn, temporary=True), {}),
    'visible_internal': access.can_see_pipe(viewer, {'target': 'mrsm_users'}, instance=conn),
    'config_column': pipe_writes._check_sql(viewer, candidate,
        {'tags': ['a']}, {'columns': {'id': 'MRSM{meerschaum:instance}'}})[1],
    'old_name': pipe_writes._check_sql(viewer, candidate,
        {'target': "O'Brien", 'sql': 'SELECT 1 AS x'}, {'target': "O'Brien", 'sql': 'SELECT 2 AS x'}),
}
print('JSON:' + json.dumps(out))
assert hidden.delete()[0]
'''))
    assert out['physical'] is True and out['visible_internal'] is False
    ### An edit of something else keeps a name that a new pipe could not have.
    assert out['old_name'] == [True, '']
    assert all(out[key] for key in (
        'definition', 'preview', 'target', 'config_target', 'inserted_target', 'quoted_table',
        'config_column',
        'internal',
    ))


def test_postgresql_identifier_clipping_is_shared_and_offline(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SETUP + '''
pg = mrsm.get_connector('sql', 'guardoffline', flavor='postgresql', host='127.0.0.1',
                        port=1, database='guard', username='guard', password='guard',
                        schema='public')
### Never the default instance (`sql:main` is the sandbox's SQLite file).
assert pg is not None and pg.flavor == 'postgresql'
pipe = mrsm.Pipe('guard:src', 'unicode', instance=pg, temporary=True,
                 parameters={'target': 'é' * 70})
metadata = sql_guard.pipe_metadata(pipe)
hidden = sql_guard.HiddenTables(metadata['targets'], metadata['identifier_byte_limit'])
ascii_hidden = sql_guard.HiddenTables(['x' * 63], metadata['identifier_byte_limit'])
print('JSON:' + json.dumps({
    'limit': metadata['identifier_byte_limit'],
    'physical': 'é' * 31 in metadata['targets'],
    'utf8': sql_guard.check_definition('SELECT * FROM "' + 'é' * 31 + 'ê_more"', hidden),
    'ascii': sql_guard.check_definition('SELECT * FROM "' + 'x' * 63 + '_alias"', ascii_hidden),
    'target': sql_guard.check_target('"' + 'x' * 63 + '_alias"', ascii_hidden),
    'plain': sql_guard.check_definition('SELECT 1', hidden),
}))
'''))
    assert out['limit'] == 63 and out['physical'] is True
    assert out['utf8'] and out['ascii'] and out['target']
    assert out['plain'] is None


def test_definitions_check_the_source_and_its_instance_policy(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SETUP + '''
from meerschaum.api import permissions_config
import os
source = mrsm.get_connector('sql', 'guardsource', flavor='sqlite',
                            database=os.path.join(os.environ['MRSM_ROOT_DIR'], 'guard_source.db'))
candidate = mrsm.Pipe(str(source), 'materialized', instance=conn, temporary=True)
secret = mrsm.Pipe('guard:src', 'secret', instance=source, parameters={
    'target': 'source_secret', 'access': {'team': 'ops', 'visibility': 'private'},
})
public = mrsm.Pipe('guard:src', 'public', instance=source, parameters={'target': 'source_public'})
assert secret.sync([{'id': 9}])[0] and public.sync([{'id': 1}])[0]
permissions_config['instances']['allow_multiple_instances'] = True
permissions_config['instances']['allowed_instance_keys'] = ['*']
out = {
    'source_key': sql_guard.pipe_metadata(candidate)['definition_instance_keys'],
    'hidden': sql_guard.check_parameters(viewer, candidate,
        {'fetch': {'definition': 'SELECT * FROM source_secret'}}),
    'preview_hidden': sql_guard.check_query(viewer, 'SELECT * FROM source_secret', candidate),
    'visible': sql_guard.check_query(viewer, 'SELECT * FROM source_public', candidate),
}
permissions_config['instances']['allowed_instance_keys'] = [str(conn)]
out['policy'] = sql_guard.check_query(viewer, 'SELECT 1', candidate)
permissions_config['instances']['allowed_instance_keys'] = ['*']
source.teams = ['ops']
out['teams'] = sql_guard.check_query(viewer, 'SELECT 1', candidate)
print('JSON:' + json.dumps(out))
assert secret.delete()[0] and public.delete()[0]
'''))
    assert out['source_key'] == 'sql:guardsource'
    assert out['hidden'] and out['preview_hidden']
    assert out['visible'] is None
    assert out['policy'] and out['teams']


def test_pipes_with_a_hidden_table_are_hidden(sandbox):
    """As on the API: by the table's name, through a template and through a `reference`."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SETUP + '''
from meerschaum.api.dash import access, pipe_writes
pipes = {
    'boss': {'target': 'Shared_Table', 'access': {'team': 'ops', 'visibility': 'private'}},
    'middle': {'target': 'shared_table'},
    'kid': {'target': "{{ Pipe('guard:shared', 'middle', instance='%s').target }}" % conn},
    'heir': {'reference': "Pipe('guard:shared', 'middle', instance='%s')" % conn},
    'other': {'target': 'other_table'},
}
made = {name: mrsm.Pipe('guard:shared', name, instance=conn, parameters=parameters)
        for name, parameters in pipes.items()}
for pipe in made.values():
    assert pipe.register()[0]
access._forget_refs(None)
seen = access.visible_registrations(viewer, conn, connector_keys=['guard:shared'])
refs = [access.pipe_ref(str(conn), 'guard:shared', name, None) for name in pipes]
def relation(key):
    return pipe_writes._check_references(viewer, made['other'], {}, {key: made['boss'].meta})[0]
print('JSON:' + json.dumps({
    'registrations': sorted(row[1] for row in seen),
    'pipes': sorted(pipe.metric_key for pipe in access.visible_pipes(viewer, made.values())),
    'refs': sorted(ref.split('|')[2] for ref in access.visible_refs(viewer, str(conn))
                   if '|guard:shared|' in ref),
    'subset': sorted(ref.split('|')[2] for ref in access.visible_ref_subset(viewer, refs)),
    'data': sorted(name for name, pipe in made.items()
                   if sql_guard.check_pipe_targets(viewer, pipe, pipes[name]) is None),
    'relations': [relation(key) for key in ('reference', 'parents', 'child')],
}))
for pipe in made.values():
    pipe.delete()
'''))
    for key in ('registrations', 'pipes', 'refs', 'subset', 'data'):
        assert out[key] == ['other'], key
    assert out['relations'] == [False] * 3


def test_admin_object_rights_do_not_replace_the_define_sql_scope(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SETUP + '''
from types import SimpleNamespace
from meerschaum.api.dash import new_pipe, pipe_writes
narrow = SimpleNamespace(no_auth=False, is_admin=True, can=lambda permission: False)
candidate = mrsm.Pipe(str(conn), 'narrow', instance=conn, temporary=True)
parameters = {'fetch': {'definition': 'SELECT 1'}}
print('JSON:' + json.dumps({
    'parameters': sql_guard.check_parameters(narrow, candidate, parameters),
    'preview': new_pipe.preview_refusal(narrow, str(conn), 'SELECT 1', str(conn)),
    'write': pipe_writes._check_sql(narrow, candidate, {}, parameters),
}))
'''))
    assert out['parameters'] and out['preview'] and out['write'][0] is False


def test_config_references_stay_hidden_from_viewers(sandbox):
    """None is followed in a key, and only administrators see what those in values stand for."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json, os
import meerschaum as mrsm
from meerschaum.api.dash import access, editors, pipe_detail, pipe_writes, pipes as dash_pipes, pipes_table
os.environ['HOST_SECRET'] = 'hunter2'
conn = mrsm.get_connector('sql:apihosttest')
key = 'MRSM{env:HOST_SECRET}'
pipes = {
    'keys': {'columns': {key: 'id'}, 'dtypes': {key: 'int'}},
    'both': {'columns': {key: 'id'}, 'note': [key], 'tags': [key], 'indices': {'x': [key]}, 'dtypes': {'id': key}},
    'inherits': {'reference': "Pipe('refs', 'both')"},
    'plain': {'target': "{{ Pipe('refs', 'both').target }}", 'precision': {'interval': 5, 'unit': key}},
}
pipes = {name: mrsm.Pipe('refs', name, instance=conn, parameters=p) for name, p in pipes.items()}
for pipe in pipes.values():
    assert pipe.register()[0]
eddie, admin = access.make_viewer('eddie', role='editor'), access.make_viewer('root', admin=True)
def views(viewer):
    access.current_viewer = lambda: viewer
    rows = {row['mk']: row['tags'] for row in pipes_table._read_listing(str(conn), viewer, False)}
    return rows, {name: str([
        editors.shown(viewer, pipe).parameters, pipe_detail.overview_tab(pipe),
        *dash_pipes.accordion_items_from_pipe(pipe, active_items=['overview', 'stats']),
    ]) for name, pipe in pipes.items()}
option = {'connector_keys': 'refs', 'metric_key': 'both', 'lookback': 1, 'role': 'x'}
print('JSON:' + json.dumps({
    'keys': [list(p.columns) + list(p.get_dtypes(infer=False)) for n, p in pipes.items() if n in ('keys', 'both')],
    'note': pipes['both'].parameters['note'],
    'eddie': views(eddie),
    'admin': views(admin),
    'option': pipe_writes.referenced_refs(pipes['keys'], {'parents': [option]}),
}))
'''))
    assert 'hunter2' not in str(out['keys']), out
    assert out['note'] == ['hunter2'] and 'hunter2' not in str(out['eddie']), out
    rows, shown = out['admin']
    assert rows['both'] == ['hunter2'] and 'hunter2' in shown['both'] and 'hunter2' in shown['inherits'], out
    assert 'MRSM{env:HOST_SECRET}' in out['eddie'][1]['inherits'], out
    assert out['option'] == ['sql:apihosttest|refs|both|None'], out


def test_the_console_registers_only_what_the_api_would(sandbox):
    """No internal pipes, and none on an instance reserved for another team."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json, os
os.environ['MRSM_SQL_RESERVED'] = json.dumps({
    'flavor': 'sqlite', 'database': os.path.join(os.environ['MRSM_ROOT_DIR'], 'reserved.db'), 'teams': ['ops'],
})
import meerschaum as mrsm
from meerschaum.api.dash import access, pipe_writes
viewers = {
    'eddie': access.make_viewer('eddie', role='editor'), 'admin': access.make_viewer('root', admin=True),
}
def register(viewer, instance, *keys, **parameters):
    pipe = mrsm.Pipe(*keys, instance=instance)
    success, message = pipe_writes.register_pipe(pipe, parameters, viewer=viewers[viewer])
    return success, message, pipe.get_id() is not None
main = 'sql:apihosttest'
print('JSON:' + json.dumps({
    'pipeline': register('eddie', main, 'mrsm', 'pipeline', 'x', target='t1', pipeline={'targets': [f'{main}|a|b|None']}),
    'users': register('eddie', main, 'mrsm', 'users', target='t2'),
    'reserved': register('eddie', 'sql:reserved', 'plugin:x', 'mine'),
    'new': [access.is_new_ref(viewers['eddie'], ref) for ref in (
        f'{main}|mrsm|pipeline|x', 'sql:reserved|plugin:x|mine|None', f'{main}|plugin:x|mine|None',
    )],
    'ordinary': register('eddie', main, 'plugin:x', 'mine'),
    'registered': access.is_new_ref(viewers['eddie'], f'{main}|plugin:x|mine|None'),
    'admin': register('admin', main, 'mrsm', 'notes', target='t3'),
}))
'''))
    for name in ('pipeline', 'users', 'reserved'):
        success, message, registered = out[name]
        assert not success and not registered and 'may not register' in message, out
    assert out['new'] == [False, False, True] and out['registered'] is False, out
    assert out['ordinary'][0] and out['admin'][0], out
