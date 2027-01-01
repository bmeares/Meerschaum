"""Record package installs, removals and import requests in the virtual environment ledger."""

from __future__ import annotations

from meerschaum.utils.typing import List, Optional


def _update_request_ledger(install_names: List[str], venv: Optional[str], uninstall: bool) -> None:
    """
    Keep `venvs/<venv>/.mrsm_requests.json` in step with a successful `pip_install()` (D20):
    record the caller (a plugin, else `meerschaum`) for installs, forget uninstalled packages.
    """
    if venv is None:
        return
    try:
        from meerschaum.utils.venv import _requests
        if uninstall:
            _requests.forget_requests(venv, install_names)
            return
        requester = _requests.get_requester()
        for install_name in install_names:
            if install_name.startswith(('-', '/', '.')) or '://' in install_name:
                continue
            _requests.record_request(venv, install_name, requester)
    except Exception:
        pass


def _record_import_request(
    install_name: str,
    venv: Optional[str],
    only_plugins: bool = False,
) -> None:
    """
    Record in `venvs/<venv>/.mrsm_requests.json` who asked for `install_name` (D20).
    With `only_plugins`, requests by Meerschaum itself are not recorded
    (used for packages that are already installed).
    """
    try:
        from meerschaum.utils.venv._requests import record_request, get_requester, CORE_REQUESTER
        requester = get_requester()
        if only_plugins and requester == CORE_REQUESTER:
            return
        record_request(venv, install_name, requester)
    except Exception:
        pass
