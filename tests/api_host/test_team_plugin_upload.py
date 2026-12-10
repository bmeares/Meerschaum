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
    assert first[0] is False and first[2] is None and 'scope refresh failed' in first[1]
    assert grants == ['station']
    assert second == [True, "Uploaded plugin 'station'.", '/dash/plugins/installed/station']
    assert refused == [False, "Uploaded plugin 'station'. Grant could not be recorded.", None]
    assert calls == [['POST', '/_mrsm/team-scopes/refresh', True, True]] * 2
