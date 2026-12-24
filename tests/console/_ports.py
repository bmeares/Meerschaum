"""Ports for the console tests' servers, each taken by one test process at a time."""

import pathlib
import random
import socket

PORT_RANGE = (18400, 18999)
FORBIDDEN_PORTS = {8989, 8000, 8998, 3000, 5432, 1883}

#: The locks of the ports this process took, held until it exits.
_port_locks: list = []


def _reserve_port(port: int) -> bool:
    """
    Whether no other test process on this machine took `port` (its server may not listen yet). The
    locks are in one place for every process: CI gives each lane, on each runner, its own `TMPDIR`.
    """
    try:
        import fcntl
    except ImportError:
        return True
    locks = pathlib.Path.home() / '.cache' / 'mrsm-console-tests' / 'ports'
    locks.mkdir(parents=True, exist_ok=True)
    lock = open(locks / f'{port}.lock', 'w')
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        lock.close()
        return False
    _port_locks.append(lock)
    return True


def free_port() -> int:
    ports = list(range(*PORT_RANGE))
    random.shuffle(ports)
    for port in ports:
        if port in FORBIDDEN_PORTS:
            continue
        with socket.socket() as probe:
            try:
                probe.bind(('127.0.0.1', port))
            except OSError:
                continue
        if _reserve_port(port):
            return port
    raise RuntimeError("No free port for the console test server.")
