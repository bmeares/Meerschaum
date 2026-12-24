#!/usr/bin/env python3
"""Prune superseded workspace build artifacts and leaked temp dirs under Cargo's target/.

Designed to run from `scripts/rust/ci.sh disk-guard` on persistent self-hosted runners:
- Only touches this workspace's own crates, tests, binaries, examples, and their matching
  `.fingerprint/` and `build/` entries; third-party dependency artifacts are never touched.
- Per Cargo profile, keeps the newest `--keep` (default 3) hashes per artifact name AND any
  artifact modified within `--max-age-days` (default 3 days).
- Removes leaked `target/parity-logs.*` and `target/build_py_wheel.*` directories older than
  `--temp-max-age-days` (default 2 days).
- Skips without deleting anything if another cargo/rustc/maturin process holds the target
  locks or is actively using the target directory.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import errno
import os
from pathlib import Path
import re
import shutil
import sys
import time
import tomllib
from typing import Callable

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows
    fcntl = None  # type: ignore[assignment]

HASH_RE = re.compile(r'^(?P<prefix>lib)?(?P<stem>.+)-(?P<hash>[0-9a-f]{16})(?P<ext>\..+)?$')
PKG_HASH_RE = re.compile(r'^(?P<pkg>.+)-(?P<hash>[0-9a-f]{16})$')
COMPILER_NAMES = frozenset({'cargo', 'rustc', 'rustdoc', 'clippy-driver', 'maturin'})
LEAKED_TEMP_PREFIXES = ('parity-logs.', 'build_py_wheel.')
SKIP_TOP_DIRS = frozenset({'package', 'doc', 'tmp', 'wheels'})


@dataclass(frozen=True)
class WorkspaceTargets:
    package_names: frozenset[str]
    lib_stems: frozenset[str]
    nonlib_stems: frozenset[str]
    example_stems: frozenset[str]


@dataclass
class PruneReport:
    skipped_busy: bool = False
    busy_reason: str = ''
    profiles_scanned: int = 0
    removed_paths: list[Path] = field(default_factory=list)
    reclaimed_bytes: int = 0


def _norm_stem(name: str) -> str:
    return name.replace('-', '_')


def _discover_rs_stems(directory: Path) -> set[str]:
    stems: set[str] = set()
    if not directory.is_dir():
        return stems
    for entry in directory.iterdir():
        if entry.is_symlink():
            continue
        if entry.is_file() and entry.suffix == '.rs':
            stems.add(_norm_stem(entry.stem))
        elif entry.is_dir() and (entry / 'main.rs').is_file():
            stems.add(_norm_stem(entry.name))
    return stems


def discover_workspace(repo: Path) -> WorkspaceTargets:
    """Read Cargo manifests in `repo` (stdlib only) to enumerate workspace package/target stems."""
    root_manifest = repo / 'Cargo.toml'
    root_data = tomllib.loads(root_manifest.read_text(encoding='utf-8'))
    members = root_data.get('workspace', {}).get('members', [])

    package_names: set[str] = set()
    lib_stems: set[str] = set()
    nonlib_stems: set[str] = set()
    example_stems: set[str] = set()

    member_dirs: list[Path] = []
    for pattern in members:
        if any(ch in pattern for ch in '*?['):
            member_dirs.extend(sorted(p for p in repo.glob(pattern) if p.is_dir()))
        else:
            candidate = repo / pattern
            if candidate.is_dir():
                member_dirs.append(candidate)

    for member_dir in member_dirs:
        manifest_path = member_dir / 'Cargo.toml'
        if not manifest_path.is_file():
            continue
        data = tomllib.loads(manifest_path.read_text(encoding='utf-8'))
        pkg = data.get('package', {})
        pkg_name = pkg.get('name')
        if not pkg_name:
            continue
        package_names.add(pkg_name)
        default_stem = _norm_stem(pkg_name)

        lib_cfg = data.get('lib')
        if isinstance(lib_cfg, dict):
            lib_stems.add(_norm_stem(lib_cfg.get('name', pkg_name)))
        elif (member_dir / 'src' / 'lib.rs').is_file():
            lib_stems.add(default_stem)

        if (member_dir / 'src' / 'main.rs').is_file():
            nonlib_stems.add(default_stem)
        for bin_cfg in data.get('bin', []):
            if isinstance(bin_cfg, dict) and bin_cfg.get('name'):
                nonlib_stems.add(_norm_stem(bin_cfg['name']))
        nonlib_stems |= _discover_rs_stems(member_dir / 'src' / 'bin')

        for test_cfg in data.get('test', []):
            if isinstance(test_cfg, dict) and test_cfg.get('name'):
                nonlib_stems.add(_norm_stem(test_cfg['name']))
        nonlib_stems |= _discover_rs_stems(member_dir / 'tests')

        for bench_cfg in data.get('bench', []):
            if isinstance(bench_cfg, dict) and bench_cfg.get('name'):
                nonlib_stems.add(_norm_stem(bench_cfg['name']))
        nonlib_stems |= _discover_rs_stems(member_dir / 'benches')

        for example_cfg in data.get('example', []):
            if isinstance(example_cfg, dict) and example_cfg.get('name'):
                example_stems.add(_norm_stem(example_cfg['name']))
        example_stems |= _discover_rs_stems(member_dir / 'examples')

    return WorkspaceTargets(
        package_names=frozenset(package_names),
        lib_stems=frozenset(lib_stems),
        nonlib_stems=frozenset(nonlib_stems),
        example_stems=frozenset(example_stems),
    )


def _path_is_within(path: str, root: str) -> bool:
    return path == root or path.startswith(root + os.sep)


def _proc_uses_target(target_real: Path, repo_real: Path) -> str | None:
    """Return a description if a running cargo/rustc/maturin process is using `target_real`."""
    proc = Path('/proc')
    if not proc.is_dir():
        return None
    my_pid = os.getpid()
    target_str = str(target_real)
    repo_str = str(repo_real)

    try:
        entries = list(proc.iterdir())
    except OSError:
        return None

    for pid_dir in entries:
        name = pid_dir.name
        if not name.isdigit():
            continue
        pid = int(name)
        if pid == my_pid:
            continue
        try:
            comm = (pid_dir / 'comm').read_text(encoding='utf-8', errors='replace').strip()
        except OSError:
            continue
        if comm not in COMPILER_NAMES:
            continue

        try:
            cwd = os.readlink(pid_dir / 'cwd')
            if _path_is_within(cwd, target_str) or _path_is_within(cwd, repo_str):
                return f'{comm} (pid {pid}) cwd={cwd}'
        except OSError:
            pass

        try:
            raw_cmd = (pid_dir / 'cmdline').read_bytes()
            args = [arg.decode('utf-8', errors='replace') for arg in raw_cmd.split(b'\x00') if arg]
            for arg in args:
                if target_str in arg or repo_str in arg:
                    return f'{comm} (pid {pid}) referencing {target_str}'
        except OSError:
            pass

        fd_dir = pid_dir / 'fd'
        try:
            for fd_entry in fd_dir.iterdir():
                try:
                    fd_target = os.readlink(fd_entry)
                except OSError:
                    continue
                if _path_is_within(fd_target, target_str):
                    return f'{comm} (pid {pid}) open fd in {target_str}'
        except OSError:
            pass

    return None


def _acquire_target_locks(target: Path) -> tuple[list[int], str | None]:
    """Acquire non-blocking exclusive locks on Cargo's and build_py.sh's lockfiles."""
    if fcntl is None:
        return [], None
    fds: list[int] = []
    lock_paths = [target / '.cargo-lock']
    build_py_lock = target / '.build-py.lock'
    if build_py_lock.exists():
        lock_paths.append(build_py_lock)

    for lock_path in lock_paths:
        fd: int | None = None
        try:
            fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o644)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fds.append(fd)
        except OSError as exc:
            if fd is not None:
                os.close(fd)
            for held in fds:
                os.close(held)
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                return [], f'lock held on {lock_path.name}'
            return [], f'could not lock {lock_path.name}: {exc}'
    return fds, None


def _release_locks(fds: list[int]) -> None:
    for fd in fds:
        try:
            if fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            os.close(fd)
        except OSError:
            pass


def _tree_mtime_and_size(path: Path) -> tuple[float, int]:
    """Return `(newest_mtime, total_bytes)` for a file or directory without following symlinks."""
    try:
        st = path.lstat()
    except OSError:
        return 0.0, 0
    if not path.is_dir() or path.is_symlink():
        return st.st_mtime, st.st_size

    newest = st.st_mtime
    total = 0
    stack = [path]
    while stack:
        current = stack.pop()
        try:
            with os.scandir(current) as it:
                for entry in it:
                    try:
                        est = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if est.st_mtime > newest:
                        newest = est.st_mtime
                    if entry.is_dir(follow_symlinks=False):
                        stack.append(Path(entry.path))
                    else:
                        total += est.st_size
        except OSError:
            continue
    return newest, total


def _remove_path(path: Path, dry_run: bool) -> int:
    """Remove a file, symlink, or directory tree, returning reclaimed bytes."""
    _, size = _tree_mtime_and_size(path)
    if dry_run:
        return size
    try:
        if path.is_symlink() or not path.is_dir():
            path.unlink(missing_ok=True)
        else:
            shutil.rmtree(path, ignore_errors=False)
    except FileNotFoundError:
        return 0
    return size


def discover_profile_dirs(target: Path) -> list[Path]:
    """Find Cargo profile dirs (`target/<profile>` and `target/<triple>/<profile>`)."""
    profiles: list[Path] = []
    if not target.is_dir():
        return profiles

    for first in sorted(target.iterdir()):
        if first.is_symlink() or not first.is_dir():
            continue
        name = first.name
        if name.startswith('.') or name in SKIP_TOP_DIRS or name.startswith(LEAKED_TEMP_PREFIXES):
            continue
        if (first / 'deps').is_dir():
            profiles.append(first)
            continue
        # Target triple directory (e.g. target/aarch64-apple-darwin/release).
        for second in sorted(first.iterdir()):
            if second.is_symlink() or not second.is_dir():
                continue
            if second.name.startswith('.') or second.name in SKIP_TOP_DIRS:
                continue
            if (second / 'deps').is_dir():
                profiles.append(second)
    return profiles


def _index_pkg_hash_dirs(directory: Path, package_names: frozenset[str]) -> dict[str, list[Path]]:
    """Map `hash16 -> [Path, ...]` for `<workspace-pkg>-<hash16>` entries in `.fingerprint/` or `build/`."""
    by_hash: dict[str, list[Path]] = {}
    if not directory.is_dir():
        return by_hash
    for entry in directory.iterdir():
        if entry.is_symlink():
            continue
        match = PKG_HASH_RE.match(entry.name)
        if not match or match.group('pkg') not in package_names:
            continue
        by_hash.setdefault(match.group('hash'), []).append(entry)
    return by_hash


def _prune_profile(
    profile_dir: Path,
    workspace: WorkspaceTargets,
    *,
    keep: int,
    cutoff: float,
    dry_run: bool,
    report: PruneReport,
) -> None:
    fingerprints_by_hash = _index_pkg_hash_dirs(profile_dir / '.fingerprint', workspace.package_names)
    builds_by_hash = _index_pkg_hash_dirs(profile_dir / 'build', workspace.package_names)

    # Group workspace artifacts by (artifact_bucket, stem) -> hash16 -> [paths].
    groups: dict[tuple[str, str], dict[str, list[Path]]] = {}

    deps_dir = profile_dir / 'deps'
    if deps_dir.is_dir():
        for entry in deps_dir.iterdir():
            if entry.is_symlink():
                continue
            match = HASH_RE.match(entry.name)
            if not match:
                continue
            prefix = match.group('prefix')
            stem = match.group('stem')
            unit_hash = match.group('hash')
            if prefix == 'lib':
                if stem not in workspace.lib_stems:
                    continue
                bucket = ('deps:lib', stem)
            else:
                if stem in workspace.lib_stems:
                    bucket = ('deps:lib-bin', stem)
                elif stem in workspace.nonlib_stems:
                    bucket = ('deps:bin', stem)
                else:
                    continue
            groups.setdefault(bucket, {}).setdefault(unit_hash, []).append(entry)

    examples_dir = profile_dir / 'examples'
    if examples_dir.is_dir():
        for entry in examples_dir.iterdir():
            if entry.is_symlink():
                continue
            match = HASH_RE.match(entry.name)
            if not match:
                continue
            stem = match.group('stem')
            if stem not in workspace.example_stems:
                continue
            bucket = ('examples:lib' if match.group('prefix') else 'examples:bin', stem)
            groups.setdefault(bucket, {}).setdefault(match.group('hash'), []).append(entry)

    kept_hashes: set[str] = set()
    dropped_hashes: set[str] = set()

    for hashes in groups.values():
        scored: list[tuple[float, str, list[Path]]] = []
        for unit_hash, paths in hashes.items():
            newest = max(_tree_mtime_and_size(p)[0] for p in paths)
            for fp in fingerprints_by_hash.get(unit_hash, ()):
                fp_mtime, _ = _tree_mtime_and_size(fp)
                if fp_mtime > newest:
                    newest = fp_mtime
            scored.append((newest, unit_hash, paths))
        scored.sort(key=lambda item: (item[0], item[1]), reverse=True)

        for idx, (mtime, unit_hash, paths) in enumerate(scored):
            if idx < keep or mtime > cutoff:
                kept_hashes.add(unit_hash)
                continue
            dropped_hashes.add(unit_hash)
            for path in paths:
                report.reclaimed_bytes += _remove_path(path, dry_run)
                report.removed_paths.append(path)

    # Drop `.fingerprint/` and `build/` entries matching the dropped artifact hashes.
    removed_aux: set[Path] = set()
    for unit_hash in sorted(dropped_hashes - kept_hashes):
        for aux_map in (fingerprints_by_hash, builds_by_hash):
            for aux_path in aux_map.get(unit_hash, ()):
                if aux_path in removed_aux:
                    continue
                report.reclaimed_bytes += _remove_path(aux_path, dry_run)
                report.removed_paths.append(aux_path)
                removed_aux.add(aux_path)

    # Also prune superseded workspace `build/<pkg>-<hash>` directories (build script outputs)
    # and orphaned workspace `.fingerprint/<pkg>-<hash>` directories not tied to a surviving artifact.
    for aux_name in ('build', '.fingerprint'):
        aux_dir = profile_dir / aux_name
        if not aux_dir.is_dir():
            continue
        by_pkg: dict[str, list[tuple[float, str, Path]]] = {}
        for entry in aux_dir.iterdir():
            if entry.is_symlink() or entry in removed_aux:
                continue
            match = PKG_HASH_RE.match(entry.name)
            if not match or match.group('pkg') not in workspace.package_names:
                continue
            unit_hash = match.group('hash')
            if unit_hash in kept_hashes:
                continue
            mtime, _ = _tree_mtime_and_size(entry)
            by_pkg.setdefault(match.group('pkg'), []).append((mtime, unit_hash, entry))

        for items in by_pkg.values():
            items.sort(key=lambda item: (item[0], item[1]), reverse=True)
            for idx, (mtime, unit_hash, entry) in enumerate(items):
                if idx < keep or mtime > cutoff:
                    if aux_name == 'build':
                        kept_hashes.add(unit_hash)
                    continue
                report.reclaimed_bytes += _remove_path(entry, dry_run)
                report.removed_paths.append(entry)
                removed_aux.add(entry)
                if aux_name == 'build':
                    for fp in fingerprints_by_hash.get(unit_hash, ()):
                        if fp not in removed_aux and unit_hash not in kept_hashes:
                            report.reclaimed_bytes += _remove_path(fp, dry_run)
                            report.removed_paths.append(fp)
                            removed_aux.add(fp)


def _prune_leaked_temp_dirs(
    target: Path,
    *,
    temp_cutoff: float,
    dry_run: bool,
    report: PruneReport,
) -> None:
    if not target.is_dir():
        return
    for entry in sorted(target.iterdir()):
        if entry.is_symlink() or not entry.is_dir():
            continue
        if not entry.name.startswith(LEAKED_TEMP_PREFIXES):
            continue
        mtime, _ = _tree_mtime_and_size(entry)
        if mtime <= temp_cutoff:
            report.reclaimed_bytes += _remove_path(entry, dry_run)
            report.removed_paths.append(entry)


def prune_target(
    repo: Path,
    target: Path,
    *,
    keep: int = 3,
    max_age_days: float = 3.0,
    temp_max_age_days: float = 2.0,
    now: float | None = None,
    dry_run: bool = False,
    process_checker: Callable[[Path, Path], str | None] = _proc_uses_target,
) -> PruneReport:
    """Prune superseded workspace artifacts and leaked temp directories under `target`."""
    report = PruneReport()
    if not target.is_dir():
        return report

    repo_real = repo.resolve()
    target_real = target.resolve()

    lock_fds, lock_busy = _acquire_target_locks(target_real)
    if lock_busy is not None:
        report.skipped_busy = True
        report.busy_reason = lock_busy
        return report

    try:
        proc_busy = process_checker(target_real, repo_real)
        if proc_busy is not None:
            report.skipped_busy = True
            report.busy_reason = proc_busy
            return report

        workspace = discover_workspace(repo_real)
        current_time = time.time() if now is None else now
        cutoff = current_time - max_age_days * 86400.0
        temp_cutoff = current_time - temp_max_age_days * 86400.0

        _prune_leaked_temp_dirs(target_real, temp_cutoff=temp_cutoff, dry_run=dry_run, report=report)

        for profile_dir in discover_profile_dirs(target_real):
            report.profiles_scanned += 1
            _prune_profile(
                profile_dir,
                workspace,
                keep=keep,
                cutoff=cutoff,
                dry_run=dry_run,
                report=report,
            )
    finally:
        _release_locks(lock_fds)

    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    default_repo = Path(__file__).resolve().parents[2]
    parser.add_argument('--repo', type=Path, default=default_repo)
    parser.add_argument('--target', type=Path, default=None)
    parser.add_argument('--keep', type=int, default=3)
    parser.add_argument('--max-age-days', type=float, default=3.0)
    parser.add_argument('--temp-max-age-days', type=float, default=2.0)
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args(argv)

    target = args.target if args.target is not None else (args.repo / 'target')
    report = prune_target(
        args.repo,
        target,
        keep=args.keep,
        max_age_days=args.max_age_days,
        temp_max_age_days=args.temp_max_age_days,
        dry_run=args.dry_run,
    )
    if report.skipped_busy:
        print(f'prune_target: skipped ({report.busy_reason})')
        return 0
    action = 'would remove' if args.dry_run else 'removed'
    mib = report.reclaimed_bytes / (1024 * 1024)
    print(
        f'prune_target: {action} {len(report.removed_paths)} entries '
        f'({mib:.1f} MiB) across {report.profiles_scanned} profile(s)'
    )
    return 0


if __name__ == '__main__':
    sys.exit(main())
