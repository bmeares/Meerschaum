"""Check source access, read and highlight plugin files and save edits against their digests."""

from __future__ import annotations

import ast
import pathlib
import tomllib

from meerschaum.api import get_api_connector
from meerschaum.utils.typing import Any, Iterable, List, Optional, Tuple
from meerschaum.api.dash._plugins._archives import repository_source_files
from meerschaum.api.dash._plugins._fs import (
    MAX_ARCHIVE_BYTES, MAX_ENTRIES, MAX_FILE_BYTES, MAX_FILES, MAX_SCAN_BYTES, MAX_TOKEN_RUNS,
    SOURCE_MODES, SourceChanged, TOKEN_STYLES, _save_lock, decode_source_bytes,
    installed_source_files, installed_source_target, is_safe_plugin_name, read_file_no_follow,
    relative_source_path, replace_file_cas, rust_source, source_digest,
)
from meerschaum.api.dash._plugins._placement import (
    authoring_lock, authoring_target, check_team_source,
)
from meerschaum.api.dash._plugins._policy import AUTHORING_ADMINS, PluginRights

########################################################################################
# Source inspection, highlighting data, and CAS editing.
########################################################################################

def _validate_source_access(
    kind: str,
    name: str,
    rights: PluginRights,
    *,
    conn: Any = None,
) -> None:
    if kind not in ('installed', 'repository') or not is_safe_plugin_name(name):
        raise ValueError('Invalid plugin source selection.')
    if kind == 'installed':
        if not rights.can_read_source(kind, name):
            raise PermissionError('Plugin source is not available to your account.')
        return
    if not rights.can_read_source(kind):
        raise PermissionError('Plugin source is not available to your account.')
    api_conn = conn if conn is not None else get_api_connector()
    ### A repository plugin hidden from the viewer reads as one that is not there.
    if (
        not rights.can_read_source(kind, name)
        or name not in (api_conn.get_plugins(search_term=name) or [])
    ):
        raise ValueError('This plugin is not in the repository.')


def source_files(
    kind: str,
    name: str,
    rights: PluginRights,
    *,
    max_scan_bytes: int = MAX_SCAN_BYTES,
    max_file_bytes: int = MAX_FILE_BYTES,
    max_files: int = MAX_FILES,
    max_entries: int = MAX_ENTRIES,
    max_archive_bytes: int = MAX_ARCHIVE_BYTES,
    plugins_dirs: Optional[Iterable[Any]] = None,
    archives_root: Optional[pathlib.Path] = None,
    conn: Any = None,
) -> List[str]:
    _validate_source_access(kind, name, rights, conn=conn)
    if kind == 'installed':
        return installed_source_files(
            name, plugins_dirs, max_entries=max_entries, max_files=max_files,
        )
    return repository_source_files(
        name,
        archives_root=archives_root,
        max_archive_bytes=max_archive_bytes,
        max_scan_bytes=max_scan_bytes,
        max_entries=max_entries,
        max_files=max_files,
        max_file_bytes=max_file_bytes,
    )[0]


def read_source_with_digest(
    kind: str,
    name: str,
    selected: str,
    rights: PluginRights,
    *,
    max_scan_bytes: int = MAX_SCAN_BYTES,
    max_file_bytes: int = MAX_FILE_BYTES,
    max_files: int = MAX_FILES,
    max_entries: int = MAX_ENTRIES,
    max_archive_bytes: int = MAX_ARCHIVE_BYTES,
    plugins_dirs: Optional[Iterable[Any]] = None,
    archives_root: Optional[pathlib.Path] = None,
    conn: Any = None,
) -> Tuple[str, str]:
    """A source file's text and the digest of its bytes (what a save is checked against)."""
    _validate_source_access(kind, name, rights, conn=conn)
    relative_source_path(selected)
    if kind == 'installed':
        root, relative = installed_source_target(
            name, selected, plugins_dirs, max_entries=max_entries, max_files=max_files,
        )
        data = read_file_no_follow(root, relative, limit=max_file_bytes)
    else:
        files, data = repository_source_files(
            name,
            selected,
            archives_root=archives_root,
            max_archive_bytes=max_archive_bytes,
            max_scan_bytes=max_scan_bytes,
            max_entries=max_entries,
            max_files=max_files,
            max_file_bytes=max_file_bytes,
        )
        if selected not in files or data is None:
            raise ValueError('This source file is not available.')
    return decode_source_bytes(data), source_digest(data)


def read_source(kind: str, name: str, selected: str, rights: PluginRights, **kwargs) -> str:
    """The text of a plugin's listed source file `selected` (`read_source_with_digest`)."""
    return read_source_with_digest(kind, name, selected, rights, **kwargs)[0]


def save_source(
    name: str,
    selected: str,
    text: Any,
    expected: Any,
    rights: PluginRights,
    *,
    max_file_bytes: int = MAX_FILE_BYTES,
    max_files: int = MAX_FILES,
    max_entries: int = MAX_ENTRIES,
    plugins_dirs: Optional[Iterable[Any]] = None,
) -> Tuple[bool, str, Optional[str]]:
    """
    Save `text` as an installed plugin's listed file `selected`, if it is unchanged on disk since
    it was loaded (its digest is `expected`). Returns `(success, message, new digest)`.
    """
    refusal = rights.authoring_refusal(name)
    if refusal:
        return False, refusal, None
    try:
        _validate_source_access('installed', name, rights)
    except PermissionError:
        return False, AUTHORING_ADMINS, None
    except ValueError as e:
        return False, str(e), None
    try:
        if not isinstance(text, str):
            raise ValueError('Nothing to save.')
        if not isinstance(expected, str) or len(expected) != 64:
            raise ValueError('Open the file for editing again before saving.')
        if '\0' in text:
            raise ValueError('Source files cannot contain NUL characters.')
        try:
            data = text.encode('utf-8')
        except UnicodeEncodeError:
            raise ValueError('The text is not valid UTF-8.') from None
        if len(data) > max_file_bytes:
            raise ValueError(f'Source files are limited to {max_file_bytes // 1024} KiB.')
        with authoring_lock(name), _save_lock:
            rights = rights.for_mutation(name)
            store, _ = authoring_target(rights, name=name, existing=True)
            if store is not None:
                check_team_source(store, name)
                plugins_dirs = [store]
            root, relative = installed_source_target(
                name, selected, plugins_dirs, max_entries=max_entries, max_files=max_files,
            )
            _, refusal = rust_source(name, plugins_dirs, rights=rights)
            if refusal:
                return False, refusal, None
            replace_file_cas(root, relative, data, expected, limit=max_file_bytes)
    except SourceChanged:
        return False, (
            f"{selected} changed on disk after it was opened, so it was not saved. "
            "Cancel to load the current file."
        ), None
    except (OSError, ValueError) as e:
        message = str(e) if isinstance(e, ValueError) else (e.strerror or str(e))
        return False, f"Failed to save {selected}: {message}", None
    return True, f"Saved {selected}.", source_digest(data)


def installed_description(name: str, rights: PluginRights) -> Optional[str]:
    """Read a bounded entry-point docstring without importing the plugin."""
    try:
        files = source_files('installed', name, rights)
        if 'plugin.toml' in files:
            data = tomllib.loads(read_source('installed', name, 'plugin.toml', rights))
            return (data.get('plugin') or data.get('package') or data).get('description')
        first = next((file for file in files if file.endswith('.py')), None)
        if first:
            return ast.get_docstring(ast.parse(read_source('installed', name, first, rights)))
    except Exception:
        pass
    return None


def source_mode(path: str) -> str:
    """The language a file is highlighted as."""
    return SOURCE_MODES.get(pathlib.PurePosixPath(path).suffix.lower(), 'text')


def _utf16_length(value: str) -> int:
    """A string's length in the browser (UTF-16 code units), which the runs count in."""
    return len(value.encode('utf-16-le')) // 2


def source_tokens(path: str, source: str, *, max_token_runs: int = MAX_TOKEN_RUNS) -> dict:
    """
    The highlighted source as data: the text, and runs of `[length, style]` (UTF-16 lengths;
    `style` indexes `styles`, `-1` is plain) that `assets/plugin_source.js` renders as escaped
    text with line numbers.
    """
    from pygments.lexers import get_lexer_by_name
    from pygments.token import string_to_tokentype
    mode = source_mode(path)
    categories = [(string_to_tokentype(name), index) for index, (name, _) in enumerate(TOKEN_STYLES)]
    runs: List[List[int]] = []
    plain = 0
    for _, token, value in get_lexer_by_name(mode).get_tokens_unprocessed(source):
        if not value:
            continue
        if len(runs) >= max_token_runs:
            plain += _utf16_length(value)
            continue
        style = next((index for category, index in categories if token in category), -1)
        length = _utf16_length(value)
        if runs and runs[-1][1] == style:
            runs[-1][0] += length
        else:
            runs.append([length, style])
    if plain:
        runs.append([plain, -1])
    return {
        'path': path,
        'mode': mode,
        'source': source,
        'styles': [name for _, name in TOKEN_STYLES],
        'runs': runs,
    }
