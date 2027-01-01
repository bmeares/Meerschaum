"""Process setup and descendant tracking for Python action and CLI tests."""

import os
import pathlib
import subprocess
import sys

import pytest

from meerschaum import _core

pytestmark = pytest.mark.skipif(
    _core.load() is None,
    reason="The `_core` extension is not built (scripts/rust/build_py.sh).",
)


REPO = pathlib.Path(__file__).resolve().parent.parent


def _run_python(code: str, tmp_path, timeout: int = 120, extra_env=None):
    """Run `code` in a fresh interpreter on a throwaway root (nothing shared with this process)."""
    (tmp_path / 'root').mkdir(exist_ok=True)
    (tmp_path / 'plugins').mkdir(exist_ok=True)
    env = {
        **os.environ,
        'PYTHONPATH': str(REPO),
        'MRSM_ROOT_DIR': str(tmp_path / 'root'),
        'MRSM_PLUGINS_DIR': str(tmp_path / 'plugins'),
        **(extra_env or {}),
    }
    return subprocess.run(
        [sys.executable, '-c', code], capture_output=True, text=True, env=env, timeout=timeout,
    )


### Descendant processes of this one, from `/proc` (Linux): no `psutil`, which no extra provides.
_PROC_TREE = (
    "import os\n"
    "def descendants(pid=None):\n"
    "    parents = {}\n"
    "    for entry in os.listdir('/proc'):\n"
    "        if not entry.isdigit():\n"
    "            continue\n"
    "        try:\n"
    "            with open(f'/proc/{entry}/stat') as f:\n"
    "                data = f.read()\n"
    "        except OSError:\n"
    "            continue\n"
    "        name = data.split('(', 1)[1].rsplit(')', 1)[0]\n"
    "        parents[int(entry)] = (int(data.rsplit(')', 1)[1].split()[1]), name)\n"
    "    found, stack = [], [pid or os.getpid()]\n"
    "    while stack:\n"
    "        current = stack.pop()\n"
    "        for child, (parent, name) in parents.items():\n"
    "            if parent == current:\n"
    "                found.append((child, name))\n"
    "                stack.append(child)\n"
    "    return found\n"
)


linux_only = pytest.mark.skipif(sys.platform != 'linux', reason="counts processes through /proc")


def _python(tmp_path, code, timeout=120):
    (tmp_path / 'root').mkdir(exist_ok=True)
    (tmp_path / 'plugins').mkdir(exist_ok=True)
    env = {
        **os.environ,
        'PYTHONPATH': str(REPO),
        'MRSM_ROOT_DIR': str(tmp_path / 'root'),
        'MRSM_PLUGINS_DIR': str(tmp_path / 'plugins'),
        'MRSM_NO_AUTO_INSTALL': '1',
    }
    env.pop('MRSM_BIN', None)
    return subprocess.run(
        [sys.executable, '-c', code], capture_output=True, text=True, env=env, timeout=timeout,
    )
