"""Interrupts, signal handlers and concurrent calls to the native CLI from Python."""

import os
import subprocess
import sys

from tests import _action_process
from tests._action_process import REPO, _PROC_TREE, _python, _run_python, linux_only

pytestmark = _action_process.pytestmark


def test_sigint_after_a_native_entry_leaves_the_interpreter_alone(tmp_path):
    """
    An action that loops used to install a process-wide handler that ended the interpreter
    (`exit(130)`) on a later Ctrl-C. The extension installs none: every SIGINT raises
    `KeyboardInterrupt` and the process survives.
    """
    code = (
        "import os, signal, threading, time\n"
        "import meerschaum as mrsm\n"
        "print(mrsm.entry(['show', 'version', ':', 'x1']), flush=True)\n"
        "caught = 0\n"
        "for _ in range(4):\n"
        "    threading.Timer(0.3, lambda: os.kill(os.getpid(), signal.SIGINT)).start()\n"
        "    try:\n"
        "        time.sleep(2)\n"
        "    except KeyboardInterrupt:\n"
        "        caught += 1\n"
        "print('CAUGHT', caught, flush=True)\n"
    )
    result = _run_python(code, tmp_path)
    assert result.returncode == 0, result.stderr[-2000:]
    assert 'CAUGHT 4' in result.stdout, result.stdout


def test_sigint_stops_a_looping_entry_and_raises_keyboard_interrupt(tmp_path):
    """The first Ctrl-C is not swallowed: the loop winds down and the call raises."""
    code = (
        "import os, signal, threading, time\n"
        "import meerschaum as mrsm\n"
        "threading.Timer(2.0, lambda: os.kill(os.getpid(), signal.SIGINT)).start()\n"
        "start = time.time()\n"
        "try:\n"
        "    mrsm.entry(['show', 'version', '--nopretty', ':', 'x1000', '--min-seconds', '1'])\n"
        "    print('RETURNED', flush=True)\n"
        "except KeyboardInterrupt:\n"
        "    print('INTERRUPTED', round(time.time() - start) < 10, flush=True)\n"
        "print('ALIVE', flush=True)\n"
    )
    result = _run_python(code, tmp_path)
    assert result.returncode == 0, result.stderr[-2000:]
    assert 'INTERRUPTED True' in result.stdout, result.stdout
    assert 'ALIVE' in result.stdout


_COUNTING_STDOUT = (
    "import sys, time\n"
    "class Counting:\n"
    "    def __init__(self, real):\n"
    "        self.real, self.writes = real, []\n"
    "    def write(self, text):\n"
    "        self.writes.append((time.time(), text))\n"
    "        return self.real.write(text)\n"
    "    def flush(self):\n"
    "        self.real.flush()\n"
    "    def __getattr__(self, name):\n"
    "        return getattr(self.real, name)\n"
    "out = Counting(sys.stdout)\n"
    "sys.stdout = out\n"
)


@linux_only
def test_after_a_second_ctrl_c_a_new_entry_does_not_revive_the_old_loop(tmp_path):
    """
    The stop flag belongs to the call. Each step of this loop is a 1 s shell command that does not
    look at the flag, so the second Ctrl-C abandons the call while its thread still runs; a new
    `entry()` must not clear the abandoned loop's stop (a process-wide flag was cleared by it).
    """
    code = _PROC_TREE + (
        "import os, signal, sys, threading, time\n"
        "import meerschaum as mrsm\n"
        "kill = lambda: os.kill(os.getpid(), signal.SIGINT)\n"
        "threading.Timer(0.4, kill).start()\n"
        "threading.Timer(0.7, kill).start()\n"
        "try:\n"
        "    mrsm.entry(['sleep', '1', ':', 'x1000', '--min-seconds', '0'])\n"
        "except KeyboardInterrupt:\n"
        "    print('ABANDONED', flush=True)\n"
        "### A new call must not clear the abandoned loop's stop.\n"
        "print(mrsm.entry(['show', 'version', '--nopretty']), flush=True)\n"
        "time.sleep(2)\n"
        "seen = 0\n"
        "end = time.time() + 3\n"
        "while time.time() < end:\n"
        "    seen += sum(1 for _, name in descendants() if name == 'sleep')\n"
        "    time.sleep(0.05)\n"
        "print('NEW_STEPS', seen, flush=True)\n"
    )
    result = _run_python(code, tmp_path)
    assert result.returncode == 0, result.stderr[-2000:]
    assert 'ABANDONED' in result.stdout, result.stdout
    assert 'NEW_STEPS 0' in result.stdout, result.stdout


def test_concurrent_entries_have_their_own_stop(tmp_path):
    """Interrupting the main thread's loop does not stop (or restart) a loop on another thread."""
    code = _COUNTING_STDOUT + (
        "import os, signal, threading\n"
        "import meerschaum as mrsm\n"
        "results = []\n"
        "other = threading.Thread(target=lambda: results.append(mrsm.entry(\n"
        "    ['show', 'version', '--nopretty', ':', 'x3', '--min-seconds', '1'])))\n"
        "other.start()\n"
        "time.sleep(0.5)\n"
        "threading.Timer(1.0, lambda: os.kill(os.getpid(), signal.SIGINT)).start()\n"
        "try:\n"
        "    mrsm.entry(['show', 'version', '--nopretty', ':', 'x1000', '--min-seconds', '1'])\n"
        "except KeyboardInterrupt:\n"
        "    pass\n"
        "other.join(30)\n"
        "text = ''.join(t for _, t in out.writes)\n"
        "print('OTHER', results[0][0] if results else None, 'Ran the action chain 3 times' in text,\n"
        "      file=sys.stderr, flush=True)\n"
    )
    result = _run_python(code, tmp_path)
    assert result.returncode == 0, result.stderr[-2000:]
    assert 'OTHER True True' in result.stderr, result.stderr[-2000:]


def test_a_second_main_call_still_stops_on_ctrl_c_and_leaves_the_caller_alone(tmp_path):
    """
    `_native.main` twice in one process (e.g. `Shell.cmdloop()` from a REPL): each run's SIGINT
    stops only the CLI, and Python's own Ctrl-C handling is back afterwards.
    """
    (tmp_path / 'root').mkdir()
    (tmp_path / 'plugins').mkdir()
    env = {
        **os.environ,
        'PYTHONPATH': str(REPO),
        'MRSM_ROOT_DIR': str(tmp_path / 'root'),
        'MRSM_PLUGINS_DIR': str(tmp_path / 'plugins'),
        'MRSM_NO_AUTO_INSTALL': '1',
    }
    env.pop('MRSM_BIN', None)
    code = r'''
import os, signal, sys, threading, time
from meerschaum import _core
ext = _core.load()
handler = signal.getsignal(signal.SIGINT)
assert handler is signal.default_int_handler

def interrupt_soon(delay=1.5):
    def run():
        time.sleep(delay)
        os.kill(os.getpid(), signal.SIGINT)
    threading.Thread(target=run, daemon=True).start()

for attempt in (1, 2, 3):
    interrupt_soon()
    started = time.time()
    rc = ext.main(['show', 'version', ':', '--loop', '--min-seconds', '0.2'])
    print(f'RUN {attempt} rc={rc} after {time.time() - started:.1f}s', flush=True)
    assert rc == 0, rc
    ### The caller's handler is back: its next Ctrl-C is a KeyboardInterrupt, not a dead process.
    assert signal.getsignal(signal.SIGINT) is handler
    try:
        os.kill(os.getpid(), signal.SIGINT)
        time.sleep(1)
    except KeyboardInterrupt:
        print(f'CAUGHT {attempt}', flush=True)
    else:
        raise SystemExit(f'no KeyboardInterrupt after run {attempt}')
print('ALIVE', flush=True)
'''
    result = subprocess.run(
        [sys.executable, '-c', code], capture_output=True, text=True, env=env, timeout=120,
    )
    assert result.returncode == 0, (result.returncode, result.stdout[-1500:], result.stderr[-1500:])
    assert 'RUN 3 rc=0' in result.stdout and 'CAUGHT 3' in result.stdout
    assert result.stdout.strip().endswith('ALIVE')


def test_sigterm_is_not_swallowed_after_main_returns(tmp_path):
    """The run's SIGTERM handler is put away with the caller's action (here `SIG_DFL`) restored."""
    import signal

    result = _python(tmp_path, r'''
import os, signal, threading, time
from meerschaum import _core
ext = _core.load()
assert ext.main(['show', 'version', ':', 'x1']) == 0
### A run which installed the stop handler (a SIGINT stopped a loop), then SIGTERM.
threading.Thread(
    target=lambda: (time.sleep(1.5), os.kill(os.getpid(), signal.SIGINT)), daemon=True,
).start()
assert ext.main(['show', 'version', ':', '--loop', '--min-seconds', '0.2']) == 0
assert signal.getsignal(signal.SIGTERM) == signal.SIG_DFL
print('BEFORE', flush=True)
os.kill(os.getpid(), signal.SIGTERM)
time.sleep(5)
print('SURVIVED', flush=True)
''')
    assert result.returncode == -signal.SIGTERM, (result.returncode, result.stdout, result.stderr)
    assert 'BEFORE' in result.stdout and 'SURVIVED' not in result.stdout


def test_a_python_sigterm_handler_survives_main(tmp_path):
    result = _python(tmp_path, r'''
import os, signal, time
from meerschaum import _core
ext = _core.load()
caught = []
signal.signal(signal.SIGTERM, lambda *args: caught.append(1))
assert ext.main(['show', 'version', ':', 'x1']) == 0
os.kill(os.getpid(), signal.SIGTERM)
time.sleep(0.5)
print('CAUGHT', len(caught), flush=True)
''')
    assert result.returncode == 0, result.stderr
    assert 'CAUGHT 1' in result.stdout


def test_main_refuses_a_non_main_thread(tmp_path):
    result = _python(tmp_path, r'''
import threading
from meerschaum import _core
ext = _core.load()
errors = []
def run():
    try:
        ext.main(['--version'])
    except RuntimeError as e:
        errors.append(str(e))
t = threading.Thread(target=run); t.start(); t.join()
print(errors)
''')
    assert result.returncode == 0, result.stderr
    assert 'main thread' in result.stdout
