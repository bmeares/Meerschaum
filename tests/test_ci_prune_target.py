"""The disk guard deletes only this workspace's own old build products."""

import fcntl
import os
import time

from scripts.ci import prune_target

NOW = time.time()
OLD, RECENT = NOW - 8 * 86400, NOW - 3600
REGISTRY = '/home/user/.cargo/registry/src/index/polars-core-0.55.2/src/lib.rs'


def write(path, mtime, text=''):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    os.utime(path, (mtime, mtime))
    return path


def unit(profile, name, digit, mtime, source, folder='deps'):
    """A compiled unit: its library and Cargo's dep-info naming its sources."""
    stem = f'{name}-{digit * 16}'
    return [write(profile / folder / f'lib{stem}.rlib', mtime),
            write(profile / folder / f'{stem}.d', mtime, f'/x/target/{stem}.d: {source}\n')]


def new_unit(profile, package, digit, mtime, source):
    """A compiled unit in the layout of Cargo 1.100 and later: one directory each."""
    directory = profile / 'build' / package / (digit * 16)
    name = package.replace('-', '_')
    write(directory / 'out' / f'lib{name}-{digit * 16}.rlib', mtime)
    write(directory / 'out' / f'{name}-{digit * 16}.d', mtime, f'/x/target/{name}.d: {source}\n')
    write(directory / 'fingerprint' / 'invoked.timestamp', mtime)
    for path in (directory / 'out', directory / 'fingerprint', directory):
        os.utime(path, (mtime, mtime))
    return directory


def profile_dirs(target):
    debug, triple = target / 'debug', target / 'aarch64-apple-darwin' / 'release'
    for profile in (debug, triple):
        write(profile / '.cargo-lock', OLD)
    return debug, triple


def test_only_old_artifacts_of_the_workspace_go(tmp_path):
    debug, triple = profile_dirs(tmp_path)
    ours = 'crates/meerschaum-core/src/lib.rs'
    gone = [*unit(debug, 'meerschaum_core', 'a', OLD, ours),
            *unit(debug, 'renamed_test', 'b', OLD, ours.replace('src/lib', 'tests/since_renamed')),
            *unit(debug, 'native_demo', 'c', OLD, 'crates/meerschaum-plugin/examples/native_demo.rs', 'examples'),
            *unit(triple, 'meerschaum_core', 'd', OLD, ours)]
    kept = [*unit(debug, 'meerschaum_core', 'e', RECENT, ours),
            *unit(debug, 'polars_core', 'f', OLD, REGISTRY),
            write(debug / 'mrsm', OLD), write(debug / 'deps' / 'unhashed.txt', OLD)]
    half = unit(debug, 'meerschaum_jobs', '1', OLD, ours)
    os.utime(half[0], (RECENT, RECENT))  # One file of the unit was written recently: keep all of it.

    fingerprints = debug / '.fingerprint'
    for name, mtime in (('meerschaum-core-' + 'a' * 16, OLD), ('meerschaum-core-' + 'e' * 16, RECENT),
                        ('polars-core-' + 'f' * 16, OLD)):
        write(fingerprints / name / 'invoked.timestamp', mtime)
        os.utime(fingerprints / name, (mtime, mtime))

    assert prune_target.prune(tmp_path, now=NOW, dry_run=True)
    assert all(path.exists() for path in gone)
    prune_target.prune(tmp_path, now=NOW)
    assert not any(path.exists() for path in gone)
    assert all(path.exists() for path in kept + half)
    assert sorted(path.name for path in fingerprints.iterdir()) == [
        'meerschaum-core-' + 'e' * 16, 'polars-core-' + 'f' * 16]


def test_only_old_units_of_the_workspace_go_in_the_new_layout(tmp_path):
    debug, triple = profile_dirs(tmp_path)
    ours = 'crates/meerschaum-core/src/lib.rs'
    gone = [new_unit(debug, 'meerschaum-core', 'a', OLD, ours),
            new_unit(debug, 'renamed', 'b', OLD, ours),
            new_unit(triple, 'meerschaum-core', 'c', OLD, ours)]
    half = new_unit(debug, 'meerschaum-jobs', 'd', OLD, ours)
    os.utime(half / 'fingerprint' / 'invoked.timestamp', (RECENT, RECENT))
    kept = [half, new_unit(debug, 'meerschaum-core', 'e', RECENT, ours),
            new_unit(debug, 'polars-core', 'f', OLD, REGISTRY)]
    prune_target.prune(tmp_path, now=NOW)
    assert not any(path.exists() for path in gone)
    assert all((path / 'out').is_dir() for path in kept)


def test_an_abandoned_old_layout_goes_whole_once_the_new_one_is_in_use(tmp_path):
    debug, triple = profile_dirs(tmp_path)
    for profile, mtime in ((debug, OLD), (triple, RECENT)):
        unit(profile, 'polars_core', 'a', mtime, REGISTRY)
        write(profile / '.fingerprint' / f'polars-core-{"a" * 16}' / 'lib', OLD)
        write(profile / 'build' / f'ring-{"b" * 16}' / 'output', OLD)
        for path in (profile / 'deps', profile / '.fingerprint', *profile.glob('.fingerprint/*'),
                     *profile.glob('build/ring-*')):
            os.utime(path, (OLD, OLD))
    prune_target.prune(tmp_path, now=NOW)
    assert (debug / 'deps').is_dir()  # No unit of the new layout: an older Cargo still uses this one.
    current = [new_unit(profile, 'polars-core', 'c', RECENT, REGISTRY) for profile in (debug, triple)]
    prune_target.prune(tmp_path, now=NOW)
    assert not (debug / 'deps').exists() and not (debug / '.fingerprint').exists()
    assert not list(debug.glob('build/ring-*'))
    assert (triple / 'deps').is_dir()  # Written recently: a branch on an older Cargo still builds here.
    assert all(path.is_dir() for path in current)


def test_a_profile_in_use_is_left_alone(tmp_path):
    debug = tmp_path / 'debug'
    files = unit(debug, 'meerschaum_core', 'a', OLD, 'crates/meerschaum-core/src/lib.rs')
    with write(debug / '.cargo-lock', OLD).open('r+') as build:
        fcntl.flock(build, fcntl.LOCK_EX)
        assert prune_target.prune(tmp_path, now=NOW) == []
    assert all(path.exists() for path in files)


def test_leaked_temporary_directories_go_after_two_days(tmp_path):
    for name, mtime in (('build_py_wheel.old', NOW - 3 * 86400), ('build_py_wheel.new', RECENT), ('doc', OLD)):
        (tmp_path / name).mkdir()
        os.utime(tmp_path / name, (mtime, mtime))
    prune_target.prune(tmp_path, now=NOW)
    assert sorted(path.name for path in tmp_path.iterdir()) == ['build_py_wheel.new', 'doc']
