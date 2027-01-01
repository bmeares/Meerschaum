"""Nested plugin actions and worker startup during plugin imports."""

import os
import subprocess
import sys

import pytest

from tests import _action_process
from tests._action_process import REPO, _PROC_TREE, _run_python, linux_only

pytestmark = _action_process.pytestmark


@linux_only
def test_a_plugin_that_calls_entry_when_imported_does_not_start_workers_without_end(tmp_path):
    """
    A plugin module whose import calls `mrsm.entry()` is imported by the worker, whose nested
    call must not start a worker of its own (each would import the plugin again). The nested
    call runs natively, the process count stays bounded and the outer call returns promptly.
    """
    (tmp_path / 'plugins').mkdir()
    (tmp_path / 'plugins' / 'w16rec.py').write_text(
        "import meerschaum as mrsm\n"
        "mrsm.entry(['show', 'version', '--nopretty'])\n"
        "__version__ = '0.0.1'\n"
    )
    code = _PROC_TREE + (
        "import threading, time\n"
        "import meerschaum as mrsm\n"
        "peak = [0]\n"
        "done = threading.Event()\n"
        "def watch():\n"
        "    while not done.is_set():\n"
        "        try:\n"
        "            peak[0] = max(peak[0], len(descendants()))\n"
        "        except Exception:\n"
        "            pass\n"
        "        time.sleep(0.05)\n"
        "threading.Thread(target=watch, daemon=True).start()\n"
        "start = time.time()\n"
        "result = mrsm.entry(['show', 'version', '--nopretty'])\n"
        "done.set()\n"
        "print('RESULT', result[0], 'PEAK', peak[0], 'SECONDS', round(time.time() - start), flush=True)\n"
    )
    result = _run_python(
        code, tmp_path, timeout=120, extra_env={'MRSM_PLUGINS_DIR': str(tmp_path / 'plugins')},
    )
    assert result.returncode == 0, result.stderr[-2000:]
    line = next(l for l in result.stdout.splitlines() if l.startswith('RESULT'))
    _, ok, _, peak, _, seconds = line.split()
    assert ok == 'True', result.stdout
    assert int(peak) <= 8, line
    assert int(seconds) < 60, line


_NESTED_PLUGINS = {
    'w16other.py': (
        "from meerschaum.plugins import make_action\n"
        "__version__ = '0.0.1'\n"
        "@make_action\n"
        "def w16other(**kw):\n"
        "    return True, 'other plugin ran'\n"
    ),
    'w16outer.py': (
        "from meerschaum.plugins import make_action\n"
        "__version__ = '0.0.1'\n"
        "@make_action\n"
        "def w16outer(**kw):\n"
        "    import meerschaum as mrsm\n"
        "    return mrsm.entry(['w16other'])\n"
    ),
    'w16src.py': (
        "from datetime import datetime\n"
        "__version__ = '0.0.1'\n"
        "def fetch(pipe, **kw):\n"
        "    return {'dt': [datetime(2026, 1, 1), datetime(2026, 1, 2)], 'v': [1, 2]}\n"
    ),
    'w16sync.py': (
        "from meerschaum.plugins import make_action\n"
        "__version__ = '0.0.1'\n"
        "@make_action\n"
        "def w16sync(**kw):\n"
        "    import meerschaum as mrsm\n"
        "    return mrsm.entry([\n"
        "        'sync', 'pipes', '-c', 'plugin:w16src', '-m', 'm', '-i', 'sql:w16', '--nopretty',\n"
        "    ])\n"
    ),
}


_NESTED_SCRIPT = (
    "import meerschaum as mrsm\n"
    "pipe = mrsm.Pipe('plugin:w16src', 'm', instance='sql:w16', columns={'datetime': 'dt'})\n"
    "pipe.register()\n"
    "print('OUTER', mrsm.entry(['w16outer']), flush=True)\n"
    "print('SYNC', mrsm.entry(['w16sync']), flush=True)\n"
    "print('ROWS', pipe.get_rowcount(), flush=True)\n"
)


def _nested_run(tmp_path):
    import re
    plugins = tmp_path / 'plugins'
    plugins.mkdir(parents=True, exist_ok=True)
    for name, text in _NESTED_PLUGINS.items():
        (plugins / name).write_text(text)
    (tmp_path / 'root').mkdir(parents=True, exist_ok=True)
    env = {
        k: v for k, v in os.environ.items()
        if not k.startswith('MRSM_') and k not in ('PYTHONPATH',)
    }
    env.update({
        'MRSM_ROOT_DIR': str(tmp_path / 'root'),
        'MRSM_PLUGINS_DIR': str(plugins),
        'MRSM_SQL_W16': f"sqlite:///{tmp_path / 'w16.db'}",
    })
    env['PYTHONPATH'] = str(REPO)
    result = subprocess.run(
        [sys.executable, '-c', _NESTED_SCRIPT],
        capture_output=True, text=True, env=env, cwd=REPO, timeout=600,
    )
    assert result.returncode == 0, result.stderr[-3000:]
    ansi = re.compile(r'\x1b\[[0-9;]*m')
    lines = {}
    for line in ansi.sub('', result.stdout).splitlines():
        for key in ('OUTER', 'SYNC', 'ROWS'):
            if line.startswith(key + ' '):
                lines[key] = re.sub(r'[\d.]+', 'N', line)
    return lines, result


### What the released v4.1.4 returns for `_NESTED_SCRIPT` (the digits are
### masked, and `seconds` is `second` for a sync under one second).
_V4_NESTED = {
    'OUTER': "OUTER (True, 'other plugin ran')",
    'SYNC': "SYNC (True, 'It took N seconds to sync N pipe\\n    (N succeeded, N failed)N')",
    'ROWS': 'ROWS N',
}


def _same_as_v4(lines):
    assert lines['OUTER'] == _V4_NESTED['OUTER']
    assert lines['ROWS'] == _V4_NESTED['ROWS']
    assert lines['SYNC'].replace('second ', 'seconds ') == _V4_NESTED['SYNC']


def test_a_plugin_action_can_run_another_plugin_action_and_sync_a_plugin_source(tmp_path):
    """
    Inside a worker, `mrsm.entry()` is not refused (only a call made while a plugin is being
    imported is): a plugin action runs another plugin's action and `sync pipes -c plugin:<src>`,
    with the results the released v4.1.4 gives.
    """
    lines, result = _nested_run(tmp_path)
    assert 'not starting a Python worker' not in result.stderr
    _same_as_v4(lines)


def _marked_pids(marker: str):
    """The processes whose environment holds `W16_MARK=<marker>` (Linux; our own user's)."""
    needle = f'W16_MARK={marker}'.encode()
    found = []
    for entry in os.scandir('/proc'):
        if not entry.name.isdigit():
            continue
        try:
            with open(f'/proc/{entry.name}/environ', 'rb') as f:
                if needle in f.read().split(b'\0'):
                    found.append(int(entry.name))
        except OSError:
            continue
    return found


def _kill_marked(marker: str) -> None:
    import signal
    for pid in _marked_pids(marker):
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass


@pytest.mark.skipif(not os.path.isdir('/proc'), reason="Counts processes through /proc")
def test_a_plugin_that_syncs_a_plugin_pipe_when_imported_keeps_the_process_count_bounded(tmp_path):
    """
    A plugin whose import syncs a `plugin:` pipe starts a worker for the source, which imports
    the plugin again: without the guard around plugin imports the workers never end. The
    watchdog kills every process carrying this test's marker (env `W16_MARK`) the moment there
    are too many, so a regression cannot run away in CI.
    """
    import threading
    import time
    import uuid

    marker = uuid.uuid4().hex
    plugins = tmp_path / 'plugins'
    plugins.mkdir()
    (plugins / 'w16src.py').write_text(
        "from datetime import datetime\n"
        "__version__ = '0.0.1'\n"
        "def fetch(pipe, **kw):\n"
        "    return {'dt': [datetime(2026, 1, 1)], 'v': [1]}\n"
    )
    (plugins / 'w16syncimp.py').write_text(
        "from datetime import datetime\n"
        "import meerschaum as mrsm\n"
        "from meerschaum.plugins import make_action\n"
        "__version__ = '0.0.1'\n"
        "### Refused inside a worker that is importing (a failed tuple, not an exception), so the\n"
        "### import completes and everything below stays available.\n"
        "REFUSED = mrsm.Pipe('plugin:w16src', 'imp', instance='sql:w16').sync()\n"
        "import os\n"
        "with open(os.environ['W16_LOG'], 'a') as f:\n"
        "    f.write(f'{os.getpid()} {tuple(REFUSED)!r}\\n')\n"
        "def fetch(pipe, **kw):\n"
        "    return {'dt': [datetime(2026, 1, 1)], 'v': [1]}\n"
        "@make_action\n"
        "def w16after(**kw):\n"
        "    return True, f'after: {REFUSED[0]}'\n"
    )
    (tmp_path / 'root').mkdir()
    env = {
        **os.environ,
        'PYTHONPATH': str(REPO),
        'MRSM_ROOT_DIR': str(tmp_path / 'root'),
        'MRSM_PLUGINS_DIR': str(plugins),
        'MRSM_SQL_W16': f"sqlite:///{tmp_path / 'w16.db'}",
        'W16_MARK': marker,
        'W16_LOG': str(tmp_path / 'refused.log'),
    }
    peak = [0]
    runaway = threading.Event()
    done = threading.Event()
    limit = 30

    def watchdog():
        while not done.is_set():
            pids = _marked_pids(marker)
            peak[0] = max(peak[0], len(pids))
            if len(pids) > limit:
                runaway.set()
                _kill_marked(marker)
            time.sleep(0.1)

    thread = threading.Thread(target=watchdog, daemon=True)
    thread.start()
    started = time.time()
    try:
        result = subprocess.run(
            [sys.executable, '-c',
             "import meerschaum as mrsm\n"
             "print('RESULT', mrsm.entry(['show', 'version', '--nopretty'])[0], flush=True)\n"
             "print('ACTION', mrsm.entry(['w16after']), flush=True)\n"
             "pipe = mrsm.Pipe('plugin:w16syncimp', 'm', instance='sql:w16')\n"
             "print('FETCH', pipe.sync()[0], pipe.get_rowcount(), flush=True)\n"],
            capture_output=True, text=True, env=env, timeout=120,
        )
    finally:
        done.set()
        thread.join(5)
        _kill_marked(marker)
    assert not runaway.is_set(), f"workers multiplied (peak {peak[0]})"
    assert result.returncode == 0, result.stderr[-2000:]
    assert 'RESULT True' in result.stdout, result.stdout
    ### The refused sync was a failed tuple: the import completed, so the plugin's action and
    ### `fetch` are available in the worker.
    assert "ACTION (True, 'after: " in result.stdout, result.stdout
    ### A worker that imports the plugin gets a failed tuple for its refused sync (the one that
    ### serves a plugin action syncs through the host instead); none gets an exception.
    logged = (tmp_path / 'refused.log').read_text().splitlines()
    assert logged, "no worker imported the plugin"
    assert any("(False, 'failed to start the Python worker: not starting" in l for l in logged), logged
    assert 'FETCH True 1' in result.stdout, result.stdout
    assert peak[0] <= 12, peak[0]
    assert time.time() - started < 90
    assert _marked_pids(marker) == []


def test_the_plugin_import_guard_does_nothing_outside_a_worker():
    import meerschaum.plugins as plugins

    assert plugins._IN_WORKER is False
    with plugins.plugin_import_guard():
        pass
