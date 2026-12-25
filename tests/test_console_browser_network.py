"""The console suite's browser runs in a network of its own that must not change while it loads pages."""

import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

WRAPPER = Path(__file__).parent / 'console/chromium_netns.sh'
TOOLS = ('unshare', 'nsenter', 'setpriv', 'pasta', 'ip')


@pytest.mark.skipif(not sys.platform.startswith('linux') or not all(map(shutil.which, TOOLS)),
                    reason=f"needs {', '.join(TOOLS)}")
def test_the_browsers_network_is_settled_when_it_starts(tmp_path):
    """Chromium fails its waiting requests with `ERR_NETWORK_CHANGED` at each of these events."""
    if subprocess.run(['unshare', '--user', '--map-current-user', '--net', 'true'], capture_output=True).returncode:
        pytest.skip('unprivileged network namespaces are not available')
    listener = tmp_path / 'browser'
    listener.write_text('#!/bin/sh\necho started\ntimeout 4 ip -o monitor link address route\nip -o address\n')
    listener.chmod(0o755)
    env = {key: value for key, value in os.environ.items() if key not in ('TMUX', 'TMUX_PANE')}
    ran = subprocess.run(['bash', str(WRAPPER)], text=True, capture_output=True, timeout=60, env={
        **env, 'MRSM_TEST_CHROMIUM': str(listener), 'MRSM_TEST_CHROMIUM_PORTS': '18400-18401', 'TMPDIR': str(tmp_path),
    })
    assert ran.returncode == 0, ran.stderr
    started, *lines = ran.stdout.splitlines()
    assert started == 'started'
    addresses = [line for line in lines if line.split(':', 1)[0].isdigit() and 'valid_lft' in line]
    assert any(' lo ' in line for line in addresses) and any(' lo ' not in line for line in addresses), ran.stdout
    assert not [line for line in addresses if 'scope link' in line], 'no address is still being assigned'
