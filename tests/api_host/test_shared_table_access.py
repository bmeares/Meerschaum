"""The console opens a pipe only when its table is the viewer's to see, as the API does."""

from tests.api_host._helpers import check, run_python


def test_a_name_that_shares_a_hidden_table_is_not_available(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, '''
import meerschaum as mrsm
from meerschaum.api import get_api_connector
from meerschaum.api.dash import access
c = get_api_connector()
hidden = {'access': {'visibility': 'private', 'owner': 'another-user'}}
private = mrsm.Pipe('shared:table', 'readings', instance=c, columns={'datetime': 'ts'}, parameters=dict(hidden))
assert private.sync([{'ts': '2024-01-01', 'secret': 1}])[0]
alias = mrsm.Pipe('shared', 'table_readings', instance=c)
assert alias.target == private.target
explicit = mrsm.Pipe('shared', 'explicit', instance=c, parameters={'target': private.target})
assert explicit.register()[0]
public = mrsm.Pipe('shared', 'public', instance=c)
assert public.register()[0]

who = access.make_viewer('reader', role='viewer')
admin = access.make_viewer('boss', admin=True)
def opened(viewer, pipe):
    found, error = access.resolve_visible_pipe(
        pipe.connector_keys, pipe.metric_key, pipe.location_key, str(c), viewer=viewer,
    )
    assert error is None, error
    return found is not None
assert not opened(who, private)
assert not opened(who, alias)
assert not opened(who, explicit)
assert opened(who, public)
assert opened(who, mrsm.Pipe('shared', 'new', instance=c))
assert all(opened(admin, pipe) for pipe in (private, alias, explicit, public))
'''))
