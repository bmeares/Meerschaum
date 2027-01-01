"""Mask connector attributes and scrub secrets from connection strings and errors."""

from __future__ import annotations

import re
import json
from urllib.parse import unquote, unquote_plus

from meerschaum.utils.typing import Any, Dict, List, Optional, Tuple

#: What a masked value shows.
MASK: str = '••••••'


def _norm(name: Any) -> str:
    """A name as the lists below compare it: lowercase letters and digits only."""
    return re.sub(r'[^a-z0-9]', '', str(name).lower())


#: The attributes whose values the page shows: where and how a connector connects. Every other
#: attribute's value is masked whatever its name, so a secret under a name nobody listed (`pass`,
#: `pw`, `ssh_passphrase`, `cookie`) never reaches the browser. Names are compared by `_norm`
#: (`TrustServerCertificate` is `trust_server_certificate`), also for the settings inside URIs and
#: connection strings (`Server=h;Uid=u;Pwd=p`).
PUBLIC_ATTRIBUTES: frozenset = frozenset(_norm(name) for name in (
    ### Where.
    'flavor', 'protocol', 'host', 'hostname', 'hostaddr', 'server', 'data_source', 'port',
    'database', 'dbname', 'db', 'initial_catalog', 'schema', 'service_name', 'sid', 'region',
    ### Who (a user's name; never its password).
    'username', 'user', 'uid',
    ### How.
    'driver', 'dialect', 'sslmode', 'ssl', 'tls', 'encrypt', 'verify', 'trust_server_certificate',
    'use_fmtonly', 'mars_connection', 'application_name', 'charset', 'encoding', 'timezone',
    'isolation_level', 'autocommit', 'echo', 'connect_timeout', 'timeout', 'socket_timeout',
    'command_timeout', 'pool_size', 'max_overflow', 'pool_recycle', 'pool_pre_ping', 'pool_timeout',
    'fast_executemany', 'use_insertmanyvalues', 'use_setinputsizes',
    'ignore_no_transaction_on_rollback', 'protected', 'enable_external_access',
    ### A connector's own keys (a running connector's `label` and `type`).
    'label', 'type',
))

#: Attributes that hold a URI or a connection string: shown by `mask_connection_string`.
URI_NAMES: frozenset = frozenset(_norm(name) for name in (
    'uri', 'dsn', 'connection_string', 'conn_str', 'odbc_connect', 'options',
))

#: The connector types whose URI path is their database (`sqlite:////path/to.db`,
#: `redis://host:6379/0`). Any other type's path is masked: a webhook URL's path is its secret.
DATABASE_PATH_TYPES = frozenset({'sql', 'valkey'})

#: The SQL flavors whose database is a file (or `:memory:`), and the settings of a server, which such
#: a connector can only have inherited (`sql:main` ships as a server's).
FILE_FLAVORS = frozenset({'sqlite', 'duckdb', 'geopackage'})
SERVER_ATTRIBUTES = frozenset({'host', 'port', 'username', 'password'})
#: The password `sql:main` ships with is no secret of a file (and part of its usual name).
SHIPPED_PASSWORD: str = 'mrsm'

#: Words that make a name look like a secret's (`password`, `api_key`, `ssh_passphrase`): its value
#: is masked in any text the page shows (`Pwd=...` in an error message), it is scrubbed from the
#: other fields, and a group of settings under such a name is masked whole.
SECRET_WORDS: Tuple[str, ...] = (
    'password', 'passwd', 'pass', 'pwd', 'pw', 'secret', 'token', 'key', 'credential', 'private',
    'auth', 'phrase', 'cookie', 'session', 'sig', 'salt', 'sas', 'jwt', 'bearer', 'otp',
)

#: Schemes whose bare user information (`https://<token>@host`) is usually a token.
TOKEN_USERINFO_SCHEMES = frozenset({'http', 'https', 'ws', 'wss', 'git+https'})

#: Common values are scrubbed as complete tokens, so a password `true` leaves `truehost` intact.
COMMON_VALUES = frozenset({'true', 'false', 'none', 'null', 'yes', 'off'})

### `scheme://user:password@` (the password runs to the last `@` of the address, so one holding an
### unencoded `@`, `/` or `#` is masked whole) and `https://<token>@`.
_URI_CREDENTIALS = re.compile(
    r'(?P<scheme>[A-Za-z][A-Za-z0-9+.\-]*)://(?P<user>[^:/@\s?#]*)(?::(?P<password>\S*))?@'
)
_SECRET_NAME = r'[\w.\-]*(?:' + '|'.join(SECRET_WORDS) + r')[\w.\-]*'
### A secret-looking setting in any text, at any position: `password=...`, `;Pwd=...`, `?sig=...`,
### `"api_key": "..."`, `token: ...`.
_TEXT_SECRETS = re.compile(
    r'(?P<name>(?<![\w.\-])["\']?' + _SECRET_NAME + r'["\']?\s*(?:=|:\s*))'
    r'(?P<value>\{[^}]*\}?|"[^"]*"?|\'[^\']*\'?|[^\s&;,)\]}]+)',
    flags=re.IGNORECASE,
)
_HTTP_CREDENTIALS = re.compile(r'\b(?P<scheme>Bearer|Basic)\s+[A-Za-z0-9._~+/=\-]{6,}', flags=re.IGNORECASE)
_URI_START = re.compile(r'\s*(?P<scheme>[A-Za-z][A-Za-z0-9+.\-]*)://(?P<rest>.*)\Z', flags=re.DOTALL)
_URI_ADDRESS = re.compile(
    r'(?P<hostport>[^/?#]*)(?P<path>/[^?#]*)?(?:\?(?P<query>[^#]*))?(?:#(?P<fragment>.*))?\Z',
    flags=re.DOTALL,
)

def is_secret_name(name: Any) -> bool:
    """
    Whether a name looks like a secret's (`password`, `api_key`, `client_secret`, `pass`, `pw`,
    `ssh_passphrase`, `cookie`, ...). The page masks more than these: see `is_public_name`.
    """
    lowered = str(name).lower()
    return any(word in lowered for word in SECRET_WORDS)


def is_public_name(name: Any) -> bool:
    """Whether the page shows the value of an attribute (or setting) of this name."""
    return _norm(name) in PUBLIC_ATTRIBUTES


def mask_text(text: Any) -> str:
    """
    Any text with what looks like a secret masked: URI credentials (`scheme://user:••••••@host`,
    a bare `https://••••••@host`), secret-looking settings anywhere (`password=••••••`,
    `Pwd=••••••;`, `?sig=••••••`, `"api_key": ••••••`) and `Bearer` / `Basic` credentials.
    """
    def _credentials(match: 're.Match') -> str:
        scheme, user, password = match.group('scheme'), match.group('user'), match.group('password')
        if password is not None:
            return f"{scheme}://{user}:{MASK}@"
        if user and scheme.lower() in TOKEN_USERINFO_SCHEMES:
            return f"{scheme}://{MASK}@"
        return match.group(0)

    masked = _HTTP_CREDENTIALS.sub(lambda match: f"{match.group('scheme')} {MASK}", str(text))
    masked = _URI_CREDENTIALS.sub(_credentials, masked)
    return _TEXT_SECRETS.sub(lambda match: match.group('name') + MASK, masked)


#: `mask_text` by its first name.
mask_uri = mask_text


def _split_settings(text: str, separator: str) -> List[str]:
    """
    `text` split on `separator`: `'&'` (a URL query), `';'` outside braces (ODBC,
    `Driver={a;b};...`) or `' '`, any whitespace outside quotes (libpq, `password='a b'`).
    """
    if separator == '&':
        return text.split('&')
    parts: List[str] = []
    current: List[str] = []
    quote, depth = None, 0
    for char in text:
        if quote is not None:
            current.append(char)
            if char == quote:
                quote = None
            continue
        if separator == ' ' and char in ('"', "'"):
            quote = char
        elif separator == ';' and char == '{':
            depth += 1
        elif separator == ';' and char == '}' and depth:
            depth -= 1
        elif depth == 0 and (char.isspace() if separator == ' ' else char == separator):
            parts.append(''.join(current))
            current = []
            continue
        current.append(char)
    parts.append(''.join(current))
    return parts


def _mask_settings(text: str, separator: Optional[str] = None) -> Tuple[str, List[str]]:
    """
    `key=value` settings (`a=1&b=2`, `Driver={x};Pwd=p;`, `host=h password='p q'`) with the value
    of every key that is not public masked, and any text that is not a setting masked too:
    `(masked text, hidden values)`.
    """
    if separator is None:
        separator = '&' if '&' in text else (';' if ';' in text else ' ')
    masked, hidden = [], []
    for part in _split_settings(text, separator):
        if not part.strip():
            masked.append(part)
            continue
        key, equals, value = part.partition('=')
        if equals and is_public_name(key):
            masked.append(part)
        elif equals:
            masked.append(f"{key}={MASK}" if value.strip() else part)
            if value.strip():
                hidden.append(value.strip())
        else:
            masked.append(MASK)
            hidden.append(part.strip())
    return (' ' if separator == ' ' else separator).join(masked), hidden


def _mask_connection(text: str, typ: Optional[str] = None) -> Tuple[str, List[str]]:
    """`mask_connection_string()` and the values it hid."""
    if not text.strip():
        return text, []
    match = _URI_START.match(text)
    if match is None:
        if '=' in text:
            return _mask_settings(text)
        return MASK, [text.strip()]

    scheme, rest = match.group('scheme'), match.group('rest')
    hidden: List[str] = []
    userinfo = ''
    ### The address starts after the last `@`: a password with an unencoded `@` is hidden whole.
    at = rest.rfind('@')
    if at >= 0:
        credentials, rest = rest[:at], rest[at + 1:]
        user, colon, password = credentials.partition(':')
        if any(char in user for char in '/?#'):
            userinfo, hidden = MASK, hidden + [credentials]
        elif colon:
            userinfo, hidden = f"{user}:{MASK}", hidden + [password]
        elif user and scheme.lower() in TOKEN_USERINFO_SCHEMES:
            userinfo, hidden = MASK, hidden + [user]
        else:
            userinfo = user
        userinfo += '@'
    address = _URI_ADDRESS.match(rest)
    if address is None:
        return f"{scheme}://{userinfo}{MASK}", hidden + [rest]
    hostport = address.group('hostport') or ''
    host, colon, port = hostport.rpartition(':')
    if colon and port and not port.isdigit() and not hostport.endswith(']'):
        hostport = f"{host}:{MASK}"
        hidden.append(port)
    path = address.group('path') or ''
    if path.strip('/') and typ not in DATABASE_PATH_TYPES:
        hidden.append(path.strip('/'))
        path = '/' + MASK
    shown = f"{scheme}://{userinfo}{hostport}{path}"
    query = address.group('query')
    if query is not None:
        masked_query, query_hidden = _mask_settings(query, '&')
        shown += '?' + masked_query
        hidden.extend(query_hidden)
    if address.group('fragment'):
        shown += '#' + MASK
        hidden.append(address.group('fragment'))
    return shown, hidden


def mask_connection_string(text: Any, typ: Optional[str] = None) -> str:
    """
    A URI or connection string as the page shows it. A URI keeps its scheme, its user, its host
    and port, its path when that is the database (`sql:` and `valkey:` connectors) and its public
    settings (`?sslmode=require`); a `key=value` string (`host=h user=u password=p`,
    `Driver={...};Server=h;Pwd=p`) keeps its public settings. Everything else is masked: the
    password, a token, any other setting, a fragment, and text that is neither.
    """
    return _mask_connection(str(text), typ)[0]


def _uri_secrets(text: str) -> List[str]:
    """The passwords and tokens of the URIs in `text`, and its secret-looking settings' values."""
    secrets = []
    for view in _decoded_views(text):
        for match in _URI_CREDENTIALS.finditer(view):
            password = match.group('password')
            if password:
                secrets.append(password)
            elif match.group('user') and match.group('scheme').lower() in TOKEN_USERINFO_SCHEMES:
                secrets.append(match.group('user'))
        for match in _TEXT_SECRETS.finditer(view):
            value = match.group('value').strip('\'"{}')
            if value:
                secrets.append(value)
    return secrets


def _decoded_views(text: str):
    """Bounded views of URL / form encodings, including encoded names and mixed-case escapes."""
    views = {text}
    for decode in (unquote, unquote_plus):
        view = text
        for _ in range(4):
            decoded = decode(view)
            if decoded == view:
                break
            views.add(decoded)
            view = decoded
    return views


def collect_secrets(attributes: Any, name: str = '') -> List[str]:
    """
    The secrets in a connector's attributes (nested values included): the values of
    secret-looking names (`is_secret_name`), the passwords and tokens of URIs and the values of
    secret-looking settings in strings. `scrub()` masks them in any other text.
    """
    secrets: List[str] = []
    if isinstance(attributes, dict):
        for key, value in attributes.items():
            if is_secret_name(key) and isinstance(value, (dict, list, tuple, set)):
                ### A group of settings under a secret's name is a secret whole.
                secrets.extend(_leaves(value))
                continue
            secrets.extend(collect_secrets(value, str(key)))
        return secrets
    if isinstance(attributes, (list, tuple, set)):
        for value in attributes:
            secrets.extend(collect_secrets(value, name))
        return secrets
    if attributes is None or isinstance(attributes, bool):
        return secrets
    text = str(attributes)
    if is_secret_name(name) and text:
        secrets.append(text)
    secrets.extend(_uri_secrets(text))
    return secrets


def _known_secret_values() -> List[str]:
    """The values secret references produced in this process (`_core.secret_values()`)."""
    try:
        from meerschaum import _core
        return list(_core.secret_values())
    except Exception:
        return []


def hidden_values(attributes: Any, name: str = '', typ: Optional[str] = None) -> List[str]:
    """
    Every value the page masks in a connector's attributes (`mask_attributes`), its secrets
    (`collect_secrets`) included: what a connection test's error must not show either.
    """
    hidden: List[str] = []
    _mask_tree(name, attributes, typ, None, hidden)
    return hidden + collect_secrets(attributes, name)


def scrub(text: Any, secrets: List[str]) -> str:
    """`text` with what looks like a secret (`mask_text`) and every known secret value masked."""
    ### 5.1: every value a secret reference (`MRSM{file:...}`, `MRSM{env:...}`) produced is a
    ### secret, whatever its name.
    known = _known_secret_values()
    if known:
        secrets = list(secrets) + known
    text = str(text)
    candidates = set()
    short = set()
    for secret in secrets or []:
        secret = str(secret).strip()
        ### Also the decoded form of a percent-encoded password and the parts of one holding an
        ### `@` (a URI parser may split it there): an error may quote any of them.
        forms = _decoded_views(secret)
        for candidate in forms | {part for form in forms for part in form.split('@')}:
            candidate = candidate.strip()
            if not candidate or candidate == MASK:
                continue
            if len(candidate) >= 3 and candidate.lower() not in COMMON_VALUES:
                candidates.add(candidate)
            else:
                short.add(candidate)
            # Driver errors may quote a Python representation or JSON-escaped credential.
            candidates.update((repr(candidate), json.dumps(candidate, ensure_ascii=True)))
            candidates.update(escaped for escaped in (
                repr(candidate)[1:-1], json.dumps(candidate, ensure_ascii=True)[1:-1]
            ) if escaped != candidate)
    ### Longest first, so a secret containing another is masked whole. Very short values (a
    ### one-character password) would mask ordinary letters and are covered by the name rules.
    for secret in sorted(candidates, key=len, reverse=True):
        if len(secret) >= 3:
            text = text.replace(secret, MASK)
    for secret in short:
        text = re.sub(r'(?<!\w)' + re.escape(secret) + r'(?!\w)', lambda _: MASK, text)
    # Decoding only for comparison avoids ever rendering a decoded credential. When escapes
    # obscure its original span, hide the entire value rather than guessing where it ends.
    views = _decoded_views(text)
    # A valid escape after the comparison budget may conceal further layers. Fail closed.
    if (candidates or short) and re.search(r'%[0-9a-fA-F]{2}', min(views, key=len)):
        return MASK
    if any(any(secret in view for secret in candidates if len(secret) >= 3)
           or any(re.search(r'(?<!\w)' + re.escape(secret) + r'(?!\w)', view) for secret in short)
           for view in views):
        return MASK
    return mask_text(text)


def _mask_tree(
    name: str,
    value: Any,
    typ: Optional[str],
    secrets: Optional[List[str]],
    hidden: List[str],
) -> Any:
    """
    `value` (of attribute `name`) as the page shows it; each value it masks is added to `hidden`.
    Shown text is scrubbed of `secrets` (unless `None`).
    """
    if isinstance(value, dict):
        if not value:
            return {}
        if is_secret_name(name) and not is_public_name(name):
            hidden.extend(_leaves(value))
            return MASK
        return {
            str(key): _mask_tree(str(key), val, typ, secrets, hidden)
            for key, val in value.items()
            if not str(key).startswith('_')
        }
    if value is None or isinstance(value, bool) or (isinstance(value, str) and not value):
        return value
    if _norm(name) in URI_NAMES and isinstance(value, str):
        shown, values = _mask_connection(value, typ)
        hidden.extend(values)
        return scrub(shown, secrets) if secrets is not None else shown
    if not is_public_name(name):
        hidden.extend(_leaves(value))
        return MASK
    if isinstance(value, (list, tuple, set)):
        return [_mask_tree(name, item, typ, secrets, hidden) for item in value]
    if isinstance(value, (int, float)):
        return (value if secrets is None or scrub(str(value), secrets) == str(value) else MASK)
    if isinstance(value, str):
        return scrub(value, secrets) if secrets is not None else value
    ### Objects (an engine, a client): their type only, never their representation.
    return f"<{type(value).__name__}>"


def _leaves(value: Any) -> List[str]:
    """
    The texts of the plain values inside `value` (a dict's values, a list's items). Objects (an
    engine, a client) are left out: the page never shows them, only their type's name.
    """
    if isinstance(value, dict):
        return [text for item in value.values() for text in _leaves(item)]
    if isinstance(value, (list, tuple, set)):
        return [text for item in value for text in _leaves(item)]
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return []
    text = str(value).strip()
    return [text] if text else []


def mask_value(
    name: str,
    value: Any,
    secrets: Optional[List[str]] = None,
    typ: Optional[str] = None,
) -> Any:
    """
    A JSON-safe copy of attribute `name`'s value as the page shows it: the value of a public
    name (`PUBLIC_ATTRIBUTES`) scrubbed of `secrets`, a URI or connection string masked by
    `mask_connection_string`, a group of settings with each setting judged by its own name, and
    anything else masked.
    """
    return _mask_tree(str(name), value, typ, list(secrets or []), [])


def mask_attributes(
    attributes: Dict[str, Any],
    typ: Optional[str] = None,
    secrets: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """A connector's attributes with every value the page does not show masked."""
    secrets = hidden_values(attributes, typ=typ) if secrets is None else secrets
    return {
        str(key): mask_value(str(key), value, secrets, typ)
        for key, value in attributes.items()
        if not str(key).startswith('_')
    }
