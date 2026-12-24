#!/usr/bin/env python3
"""Delete this workspace's old build products from a runner's persistent `target/`.

Cargo never deletes a superseded artifact, so a runner collects a copy of every crate and test binary per
version and feature set. An artifact is ours when Cargo's dep-info (`<name>-<hash>.d`) lists sources
under `crates/`; third-party artifacts, the slow ones to rebuild, are never touched. A deleted artifact
that was still current only costs its rebuild.
"""

import argparse
import fcntl
from pathlib import Path
import re
import shutil
import time

HASH = re.compile(r'-([0-9a-f]{16})(\.|$)')
LOCKS = ('.cargo-lock', '.cargo-build-lock', '.cargo-artifact-lock')
LEAKED = ('parity-logs.*', 'build_py_wheel.*')


def unit_hash(path):
    match = HASH.search(path.name)
    return match and match[1]


def ours(directory):
    """The hashes in `directory` that Cargo compiled from this workspace's sources."""
    hashes = set()
    for info in directory.glob('*.d'):
        with info.open(errors='replace') as stream:
            if ': crates/' in stream.readline() and unit_hash(info):
                hashes.add(unit_hash(info))
    return hashes


def old(paths, cutoff):
    return all(path.lstat().st_mtime < cutoff for path in paths)


def remove(path):
    if path.is_dir() and not path.is_symlink():
        shutil.rmtree(path)
    else:
        path.unlink()


def stale(profile, cutoff):
    """The files and directories of one profile that no build has written since `cutoff`."""
    for name in ('deps', 'examples'):
        directory = profile / name
        if not directory.is_dir():
            continue
        hashes, units = ours(directory), {}
        for path in directory.iterdir():
            if unit_hash(path) in hashes:
                units.setdefault(unit_hash(path), []).append(path)
        yield from (path for paths in units.values() if old(paths, cutoff) for path in paths)
    for name in ('.fingerprint', 'build'):
        for path in (profile / name).glob('meerschaum*-*'):
            if unit_hash(path) and old([path, *path.iterdir()], cutoff):
                yield path


def lock(profile):
    """Cargo's locks of a profile, or None while a build holds one."""
    held = []
    for path in (profile / name for name in LOCKS):
        if not path.exists():
            continue
        stream = path.open('r+')
        held.append(stream)
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            for stream in held:
                stream.close()
            return None
    return held


def prune(target, days=7, now=None, dry_run=False):
    now = time.time() if now is None else now
    removed = []
    for pattern in LEAKED:
        removed += [path for path in target.glob(pattern) if old([path], now - 2 * 86400)]
    if not dry_run:
        for path in removed:
            remove(path)
    for deps in sorted([*target.glob('*/deps'), *target.glob('*/*/deps')]):
        held = lock(deps.parent)
        if held is None:
            print(f'{deps.parent.name}: in use, skipped')
            continue
        try:
            for path in list(stale(deps.parent, now - days * 86400)):
                removed.append(path)
                if not dry_run:
                    remove(path)
        finally:
            for stream in held:
                stream.close()
    return removed


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('target', type=Path)
    parser.add_argument('--days', type=float, default=7)
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args()
    paths = prune(args.target.resolve(), args.days, dry_run=args.dry_run)
    print(f'{"Would remove" if args.dry_run else "Removed"} {len(paths)} old workspace artifacts')
