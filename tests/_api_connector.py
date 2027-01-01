"""API connectors, child processes and v4 recordings for the API connector tests."""

from __future__ import annotations

import os
import sys
import json
import pathlib
import subprocess
import tempfile

import meerschaum as mrsm

REPO = pathlib.Path(__file__).resolve().parents[1]
RECORDING = REPO / 'tests/fixtures/api_connector.json'


def _recording(case, tag=''):
    """Replay v4.1.4 with the unique names used by this test."""
    return json.loads(RECORDING.read_text().replace('{tag}', tag))[case]


def _scratch() -> str:
    base = pathlib.Path.home() / '.cache' / 'mrsm-w16-s'
    base.mkdir(parents=True, exist_ok=True)
    return str(base)


def _connector(label, **kw):
    """An `api:<label>` connector the registry knows (`Job` resolves its executor by keys)."""
    return mrsm.get_connector('api', label, **kw)


def _run_child(code: str, *, dataframe: str | None = None) -> subprocess.CompletedProcess:
    root = tempfile.mkdtemp(prefix='mrsm-w16s-child-', dir=_scratch())
    env = {
        key: val for key, val in os.environ.items()
        if not key.startswith('MRSM_') and key not in ('TMUX', 'TMUX_PANE')
    }
    env.update({
        'PYTHONPATH': str(REPO),
        'MRSM_ROOT_DIR': root,
        'MRSM_PLUGINS_DIR': str(pathlib.Path(root) / 'plugins'),
        'MRSM_NO_AUTO_INSTALL': '1',
    })
    if dataframe is not None:
        env['MRSM_DATAFRAME'] = dataframe
    return subprocess.run(
        [sys.executable, '-c', code], env=env, cwd=root,
        capture_output=True, text=True, timeout=180,
    )
