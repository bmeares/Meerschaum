"""Locate virtual environment interpreters and run Python code in them."""

from __future__ import annotations

import sys

from meerschaum.utils.typing import Dict, Optional, Tuple, Union

CREATE_NEW_PROCESS_GROUP = 0x00000200


def venv_executable(venv: Optional[str] = 'mrsm') -> str:
    """
    The Python interpreter executable for a given virtual environment.
    """
    import sys
    import platform
    import meerschaum.config.paths as paths
    return (
        sys.executable if venv is None
        else str(
            paths.VIRTENV_RESOURCES_PATH
            / venv
            / (
                'bin' if platform.system() != 'Windows'
                else 'Scripts'
            ) / (
                'python'
                + str(sys.version_info.major)
                + '.'
                + str(sys.version_info.minor)
            )
        )
    )


def venv_exec(
    code: str,
    venv: Optional[str] = 'mrsm',
    env: Optional[Dict[str, str]] = None,
    with_extras: bool = False,
    as_proc: bool = False,
    capture_output: bool = True,
    debug: bool = False,
) -> Union[bool, Tuple[int, bytes, bytes], 'subprocess.Popen']:
    """
    Execute Python code in a subprocess via a virtual environment's interpeter.
    Return `True` if the code successfully executes, `False` on failure.

    Parameters
    ----------
    code: str
        The Python code to excecute.

    venv: str, default 'mrsm'
        The virtual environment to use to get the path for the Python executable.
        If `venv` is `None`, use the default `sys.executable` path.

    env: Optional[Dict[str, str]], default None
        Optionally specify the environment variables for the subprocess.
        Defaults to `os.environ`.

    with_extras: bool, default False
        If `True`, return a tuple of the exit code, stdout bytes, and stderr bytes.

    as_proc: bool, default False
        If `True`, return the `subprocess.Popen` object instead of executing.

    Returns
    -------
    By default, return a bool indicating success.
    If `as_proc` is `True`, return a `subprocess.Popen` object.
    If `with_extras` is `True`, return a tuple of the exit code, stdout bytes, and stderr bytes.

    """
    import os
    import subprocess
    import platform
    from meerschaum.utils.debug import dprint
    from meerschaum.utils.process import _child_processes

    executable = venv_executable(venv=venv)
    cmd_list = [executable, '-c', code]
    if env is None:
        env = os.environ
    if debug:
        dprint(str(cmd_list))
    if not with_extras and not as_proc:
        return subprocess.call(cmd_list, env=env) == 0

    stdout, stderr = (None, None) if not capture_output else (subprocess.PIPE, subprocess.PIPE)
    group_kwargs = (
        {
            'preexec_fn': os.setsid,
        } if platform.system() != 'Windows'
        else {
            'creationflags': CREATE_NEW_PROCESS_GROUP,
        }
    )
    process = subprocess.Popen(
        cmd_list,
        stdout=stdout,
        stderr=stderr,
        stdin=sys.stdin,
        env=env,
        **group_kwargs
    )
    if as_proc:
        _child_processes.append(process)
        return process
    stdout, stderr = process.communicate()
    exit_code = process.returncode
    return exit_code, stdout, stderr
