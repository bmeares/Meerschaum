"""`Token(...).register()` over an `api:` instance sends scopes only when the caller gave some."""

from tests.api_host._helpers import extract_json, run_python

REGISTER = '''
import http.server, json, threading, uuid
import meerschaum as mrsm
from meerschaum.core import Token
from tests.quick_users import User

bodies = []

class Server(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, body):
        body = json.dumps(body).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get('Content-Length') or 0))
        path = self.path.split('?', 1)[0]
        if path.endswith('/login'):
            return self.reply({'access_token': 'fixture', 'token_type': 'bearer', 'expires': None})
        bodies.append(json.loads(raw))
        self.reply({'label': bodies[-1]['label'], 'secret': 'fixture-secret',
                    'id': str(uuid.uuid4()), 'expiration': None})

server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Server)
threading.Thread(target=server.serve_forever, daemon=True).start()
conn = mrsm.get_connector(
    'api:tokreg', uri='http://fixture-user:fixture-pass@127.0.0.1:%d' % server.server_address[1],
)
user = User('fixture-user', instance=conn)
results = [
    Token(label='plain', instance=conn, user=user).register(),
    Token(label='chosen', instance=conn, user=user, scopes=['pipes:read']).register(),
]
edited = Token(label='edited', instance=conn, user=user)
edited.scopes = ['pipes:read', 'pipes:write']
results.append(edited.register())
print('JSON:' + json.dumps({'ok': [r[0] for r in results], 'bodies': bodies}))
'''


def test_a_token_registered_without_scopes_asks_for_the_callers_own(sandbox):
    """
    A token made without scopes sends none (the server gives it the caller's own; every scope is
    refused for a non-administrator), like `register tokens`; scopes given or set are sent.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, REGISTER))
    assert out['ok'] == [True, True, True], out
    plain, chosen, edited = out['bodies']
    assert 'scopes' not in plain, plain
    assert chosen['scopes'] == ['pipes:read']
    assert edited['scopes'] == ['pipes:read', 'pipes:write']
