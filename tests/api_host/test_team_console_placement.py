"""Source placement for authenticated console authors on isolated teams."""

from tests.api_host._helpers import extract_json
from tests.api_host.test_team_plugins import ARCHIVES, _run


def test_isolated_team_authors_only_in_its_store(sandbox, tmp_path):
    root, _ = sandbox
    result = extract_json(_run(root, tmp_path, ARCHIVES + """
from meerschaum.api.dash._plugins import _lifecycle as plugins
from meerschaum.api.dash._plugins._policy import rights_for_session
from meerschaum.api.dash._plugins._placement import can_edit_source
from meerschaum.plugins import get_plugins_names
from meerschaum.api.dash._plugins._fs import source_digest

shared = pathlib.Path(os.environ['MRSM_PLUGINS_DIR'])
store = pathlib.Path(os.environ['MRSM_ROOT_DIR']) / 'team_plugins'
session = sign_in('lake-author', role='editor', teams={'Lake': 'manager'})
team_settings('Lake', plugins_write=True, isolated=True, plugins=['reference'])
(shared / 'reference.py').write_bytes(b'VALUE = 7')
def rights():
    return rights_for_session(session)
def upload(name, data, directory=None, replace=False):
    return plugins.upload_plugin([data_url(data)], [name + '.py'], name, directory, replace, rights())
def create(name, directory, language='Python'):
    return plugins.create_new_plugin(name, language, 'file', ['fetch'], '', None, directory, rights())
assert plugins.new_plugin_choices(rights=rights())['directories'] == [str(store)]
assert not create('wrong_dest', str(shared))[0]
assert not upload('wrong_dest', b'VALUE = 1', str(shared))[0]
assert not (shared / 'wrong_dest.py').exists()
for language, name, suffix in [('Python', 'lake_created', '.py'), ('Rust', 'lake_native', '.rs')]:
    result = create(name, None, language)
    assert result[0], result
    assert (store / (name + suffix)).is_file() and not (shared / (name + suffix)).exists()
assert upload('lake_gauge', b'VALUE = 1')[0]
assert upload('lake_gauge', b'VALUE = 2', replace=True)[0]
assert plugins.save_source('lake_gauge', 'lake_gauge.py', 'VALUE = 3', source_digest(b'VALUE = 2'), rights())[0]
assert (store / 'lake_gauge.py').read_bytes() == b'VALUE = 3'
# Duplicate source forms are ambiguous even when the name is granted.
(store / 'lake_gauge.rs').write_bytes(b'// another source')
assert not upload('lake_gauge', b'VALUE = 4', replace=True)[0]
assert (store / 'lake_gauge.py').read_bytes() == b'VALUE = 3'
assert (store / 'lake_gauge.rs').read_bytes() == b'// another source'
(store / 'lake_gauge.rs').unlink()
assert not {'lake_gauge', 'lake_created', 'lake_native'}.intersection(get_plugins_names())
assert not can_edit_source(rights(), 'reference')
assert not upload('reference', b'VALUE = 8', replace=True)[0]
assert not plugins.save_source('reference', 'reference.py', 'VALUE = 8', source_digest(b'VALUE = 7'), rights())[0]
assert (shared / 'reference.py').read_bytes() == b'VALUE = 7' and not (store / 'reference.py').exists()
other = sign_in('lake-reader', role='editor', teams={'Hill': 'member'})
team_settings('Hill', plugins_write=True, isolated=True)
assert not plugins.upload_plugin([data_url(b'VALUE = 4')], ['lake_gauge.py'], 'lake_gauge', None, True,
                                 rights_for_session(other))[0]
assert (store / 'lake_gauge.py').read_bytes() == b'VALUE = 3'
mixed = sign_in('mixed-author', role='editor', teams={'Open': 'member', 'Lake': 'member'})
team_settings('Open', isolated=False, plugins_write=False)
assert plugins.new_plugin_choices(rights=rights_for_session(mixed))['directories'] == [str(store)]
# An accepted grant for execution may be shared across teams.
team_settings('Hill', plugins_write=True, isolated=True, plugins=['lake_gauge', 'reserved_item'])
assert not create('reserved_item', None)[0]
assert not upload('reserved_item', b'VALUE = 7')[0]
assert not (store / 'reserved_item.py').exists()
assert not upload('lake_gauge', b'VALUE = 7', replace=True)[0]
assert not plugins.save_source('lake_gauge', 'lake_gauge.py', 'VALUE = 7', source_digest(b'VALUE = 3'), rights())[0]
assert (store / 'lake_gauge.py').read_bytes() == b'VALUE = 3'
team_settings('Hill', plugins=[])
team_settings('Lake', plugins_write=False)
team_settings('Open', plugins_write=True, isolated='off')
from meerschaum.api import get_api_connector
from tests.quick_users import User
catalog = get_api_connector()
actor = User('mixed-author', instance=catalog)
attrs = catalog.get_user_attributes(actor)
attrs['primary_team'] = 'Open'
assert catalog.set_user_attributes(actor, attrs)[0]
assert plugins.new_plugin_choices(rights=rights_for_session(mixed))['directories'] == [str(shared)]
assert not plugins.save_source('lake_gauge', 'lake_gauge.py', 'VALUE = 9', source_digest(b'VALUE = 3'),
                               rights_for_session(mixed))[0]
assert not plugins.upload_plugin([data_url(b'VALUE = 9')], ['reference.py'], 'reference', None, True,
                                 rights_for_session(mixed))[0]
assert (store / 'lake_gauge.py').read_bytes() == b'VALUE = 3'
assert (shared / 'reference.py').read_bytes() == b'VALUE = 7'
team_settings('Lake', plugins_write=True)
(shared / 'source_alias.py').symlink_to(store / 'linked.py')
assert not create('linked', None)[0]
assert not upload('linked', b'VALUE = 7')[0]
assert not (store / 'linked.py').exists()
host_package = shared / 'catalog_tools'
host_package.mkdir()
(host_package / '__init__.py').write_text('')
(host_package / 'data_reader.py').symlink_to(store / 'module_alias.py')
assert not upload('module_alias', b'VALUE = 7')[0]
assert not (store / 'module_alias.py').exists()
(host_package / '__init__.py').unlink()
assert not create('module_alias', None)[0]
assert not (store / 'module_alias.py').exists()

# Rollback both a new write and a replacement if the grant cannot be recorded.
from unittest.mock import patch
with patch.object(plugins, 'claim_plugin', return_value=(False, 'Grant failed.')):
    assert not upload('failed_new', b'VALUE = 7')[0]
    assert not create('failed_create', None)[0]
    assert not upload('lake_gauge', b'VALUE = 8', replace=True)[0]
assert not (store / 'failed_new.py').exists() and not (store / 'failed_create.py').exists()
assert (store / 'lake_gauge.py').read_bytes() == b'VALUE = 3'
cached = rights()
from meerschaum.api.dash._plugins import _policy
with patch.object(_policy.viewer_model, 'resolve_viewer', side_effect=[cached.viewer, None]) as resolve:
    cookie_rights = rights_for_session(None)
    assert not plugins.save_source('lake_gauge', 'lake_gauge.py', 'VALUE = 8',
                                   source_digest(b'VALUE = 3'), cookie_rights)[0]
    assert resolve.call_count == 2
team_settings('Lake', plugins_write=False)
assert not plugins.save_source('lake_gauge', 'lake_gauge.py', 'VALUE = 8', source_digest(b'VALUE = 3'), cached)[0]
assert (store / 'lake_gauge.py').read_bytes() == b'VALUE = 3'
team_settings('Lake', plugins_write=True)
print('JSON:' + json.dumps(sorted(team_plugins('Lake'))))
"""))
    assert result == ['lake_created', 'lake_gauge', 'lake_native', 'reference']
