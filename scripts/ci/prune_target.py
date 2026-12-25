#!/usr/bin/env python3
"""Delete this workspace's old build products from a runner's persistent `target/`.

Cargo never deletes a superseded artifact, so a runner collects a copy of every crate and test binary per
version and feature set. An artifact is ours when Cargo's dep-info (`<name>-<hash>.d`) lists sources
under `crates/`; third-party artifacts, the slow ones to rebuild, are never touched. A deleted artifact
that was still current only costs its rebuild.

Cargo 1.100 changed the layout of a profile from `deps/` + `.fingerprint/` + `build/<package>-<hash>/` to
one `build/<package>/<hash>/` per unit. Once a profile has the new layout and no build has written
the old one for as long, all of the old one goes, third-party artifacts included: Cargo cannot use it.
"""

import argparse
import fcntl
from pathlib import Path
import re
import shutil
import time

UNIT = re.compile(r'[0-9a-f]{16}')
HASH = re.compile(r'-([0-9a-f]{16})(\.|$)')
LOCKS = ('.cargo-lock', '.cargo-build-lock', '.cargo-artifact-lock')
LEAKED = ('parity-logs.*', 'build_py_wheel.*')


def unit_hash(path):
    match = HASH.search(path.name)
    return match and match[1]


def from_workspace(info):
    """Whether Cargo's dep-info names a source of this workspace."""
    with info.open(errors='replace') as stream:
        return ': crates/' in stream.readline()


def ours(directory):
    """The hashes in `directory` that Cargo compiled from this workspace's sources."""
    return {unit_hash(info) for info in directory.glob('*.d')
            if unit_hash(info) and from_workspace(info)}


def old(paths, cutoff):
    return all(path.lstat().st_mtime < cutoff for path in paths)


def remove(path):
    if path.is_dir() and not path.is_symlink():
        shutil.rmtree(path)
    else:
        path.unlink()


def stale(profile, cutoff):
    """The files and directories of one profile that no build has written since `cutoff`."""
    units = [path for path in (profile / 'build').glob('*/*') if UNIT.fullmatch(path.name)]
    for path in units:
        if (path.parent.name.startswith('meerschaum') or any(map(from_workspace, path.glob('out/*.d')))
                ) and old([path, *path.rglob('*')], cutoff):
            yield path
    former = [path for path in (profile / 'deps', profile / '.fingerprint') if path.is_dir()]
    former += [path for path in (profile / 'build').glob('*-*') if unit_hash(path)]
    unused = units and old([entry for path in former for entry in (path, *path.iterdir())], cutoff)
    if unused:
        yield from former
    for name in ('examples',) if unused else ('deps', 'examples'):
        directory = profile / name
        if not directory.is_dir():
            continue
        hashes, units = ours(directory), {}
        for path in directory.iterdir():
            if unit_hash(path) in hashes:
                units.setdefault(unit_hash(path), []).append(path)
        yield from (path for paths in units.values() if old(paths, cutoff) for path in paths)
    for name in () if unused else ('.fingerprint', 'build'):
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
    for profile in sorted(path.parent for depth in ('*', '*/*') for path in target.glob(f'{depth}/.cargo-lock')):
        held = lock(profile)
        if held is None:
            print(f'{profile.name}: in use, skipped')
            continue
        try:
            for path in list(stale(profile, now - days * 86400)):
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
