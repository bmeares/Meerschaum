#!/usr/bin/env python3
"""
Decide which CI jobs a change needs (used by the `changes` job of rust.yaml, pytest.yaml and macos-check.yaml).

    python scripts/ci/changes.py --event push --before <sha> --after <sha>
    python scripts/ci/changes.py --event pull_request --base <sha>
    python scripts/ci/changes.py --event push --before <sha> --after <sha> --passed-jobs '["test"]'
    git diff --name-only A B | python scripts/ci/changes.py --event push --files -
    python scripts/ci/changes.py --event push --before <sha> --after <sha> --list-files PATH

Prints `name=true|false` lines (and appends them to `$GITHUB_OUTPUT` when set):

    rust        fmt, clippy, the hosted `cargo check` legs and the macOS check after a merge
    rust_test   the self-hosted `cargo nextest` job (also reads a few Python files and imports `meerschaum`)
    pytest      the Python suite (it builds the `_core` extension, so every Rust change runs it)
    parity      regenerate the v4.1.4 fixtures: only the generators, the fixtures and the reference harness
    frontcrate  the `meerschaum` front crate's feature matrix
    package     the crates.io packaging dry-run
    duckdb      the DuckDB loader on the other platforms
    full        a dispatch, a tag or a schedule: every job runs

and `duckdb_os=[...]`, the platforms of the `duckdb` job.

Rules, in one place:

* A dispatch, a tag, a schedule or an unknown diff (no base commit, an error) turns everything on.
* Files that no job reads (documentation, release notes, agent notes, benchmark results) turn nothing
  on: a docs-only push runs no heavy job.
* Every other file turns on the jobs whose input it is (the tables below); a file no table claims is an
  unknown input and turns on `rust`, `rust_test` and `pytest` (the safe default).
* A version bump is not a change to `Cargo.toml`, `Cargo.lock` or `_version.py` (`without_version_bump`):
  it turns on `package` only, which checks that the versions agree. Any other edit to those files counts.
* `--passed-jobs` (a push only; `candidates.py`): jobs a pull request run already passed on this exact
  tree. A flag stays off when every job it starts is in that list.

`--list-files PATH` writes the changed paths that still exist instead (one per line), or every tracked
file when the event runs everything or the diff is unknown: the input of the public-file hygiene scan.

Keep the tables in step with the workflows: tests/test_ci_changes.py pins the important cases.
"""

import argparse
import json
import os
from pathlib import Path
import re
import runpy
import subprocess
import sys
import tomllib
from typing import Dict, Iterable, List, Sequence

NAMES = ('rust', 'rust_test', 'pytest', 'parity', 'frontcrate', 'package', 'duckdb')

# The rust.yaml jobs each flag starts on a push (`pytest` has its lanes: test_plan.py).
PUSH_JOBS = {
    'rust': ('fmt', 'clippy', 'check (ubuntu-latest)'),
    'rust_test': ('test',),
    'parity': ('parity',),
    'frontcrate': ('frontcrate',),
    'package': ('package',),
}
# Pull requests skip macOS here: the leg may wait for a Mac. Pushes and full runs cover it.
DUCKDB_OS = ('ubuntu-24.04-arm', 'macos-latest', 'windows-latest', 'windows-11-arm')

# The files a release bump edits.
VERSION_FILES = ('Cargo.toml', 'Cargo.lock', 'meerschaum/config/_version.py')

# Nothing reads these in CI.
IGNORED = (
    'docs/**',
    '*.md',
    '.claude/**',
    '.agents/**',
    'scripts/bench/**',
    'LICENSE',
    'NOTICE',
    'CONTRIBUTING.md',
    '.gitignore',
    '.gitattributes',
    '.dockerignore',
    'CODEOWNERS',
    '.github/ISSUE_TEMPLATE/**',
    '.github/*.md',
    '.github/FUNDING.yml',
    '.github/actionlint.yaml',
    '.github/dependabot.yml',
    '.github/workflows/docs.yaml',
    'scripts/docs.sh',
    'scripts/gen_llms_txt.py',
)

# Rust sources, manifests, toolchain, the CI scripts themselves.
RUST = (
    'crates/**',
    'Cargo.toml',
    'Cargo.lock',
    'rust-toolchain.toml',
    '.cargo/**',
    '.config/nextest.toml',
    'scripts/rust/**',
    'scripts/ci/changes.py',
    'scripts/check_packaging.py',
    '.github/workflows/rust.yaml',
    '.github/workflows/macos-check.yaml',
)

# What the Rust tests read or run outside `crates/`: the worker tests import `meerschaum` through the
# extension they build, `doctor` and `execute_policy` read two Python files as text, and the generated
# tables come from the extras. Other Python (the facade, the SDK, the actions) never reaches a cargo test.
RUST_TEST_EXTRA = (
    'crates/**/tests/**',
    'crates/**/src/*.json',
    'meerschaum/worker/**',
    'meerschaum/api/dash/execute.py',
    'meerschaum/utils/packages/**',
    'meerschaum/_core/**',
    'meerschaum/_internal/**',
    'meerschaum/__init__.py',
    'meerschaum/__main__.py',
    '_meerschaum_mrsm.py',
    'pyproject.toml',
    'requirements/**',
    'tests/plugins/**',
)

# The Python suite: the package, the tests, the harness, the workflows the packaging tests parse.
PYTEST = (
    'meerschaum/**',
    '_meerschaum_mrsm.py',
    'tests/**',
    'pyproject.toml',
    'requirements/**',
    'scripts/test.sh',
    'scripts/mrsm.sh',
    'scripts/config.sh',
    'scripts/parity/**',
    'scripts/docker/**',
    'scripts/ci/**',
    'scripts/check_packaging.py',
    'Dockerfile',
    '.github/workflows/**',
    # The extension the suite builds, and the crates behind it.
    'crates/**',
    'Cargo.toml',
    'Cargo.lock',
    'rust-toolchain.toml',
    '.cargo/**',
    'scripts/rust/build_py.sh',
    'scripts/rust/clean_py.sh',
    'scripts/rust/duckdb_lib.sh',
    'scripts/rust/ci.sh',
    'scripts/rust/ci_tools.sh',
)

# Fixtures are generated by the released v4.1.4 from the generators below, never by the Rust sources: only
# a change to a generator, a fixture, a plugin a generator loads or the reference harness can change the
# result. (The Rust side of the comparison is the `cargo nextest` job.)
PARITY = (
    'crates/*/tests/fixtures/**',
    'crates/*/tests/plugins/**',
    'tests/plugins/**',
    'scripts/parity/**',
    'scripts/rust/ci.sh',
    '.github/workflows/rust.yaml',
)

# Feature edges (`server` without `api`, a missing `cfg`) live in the manifests and the front crate.
FRONTCRATE = (
    'crates/meerschaum/**',
    'crates/*/Cargo.toml',
    'Cargo.toml',
    'Cargo.lock',
    'rust-toolchain.toml',
    'scripts/rust/ci.sh',
    '.github/workflows/rust.yaml',
)

# crates.io tarballs: manifests, `include` lists, READMEs and licenses, the lockstep checks.
PACKAGE = (
    'crates/*/Cargo.toml',
    'crates/*/README.md',
    'crates/*/LICENSE*',
    'crates/*/NOTICE*',
    'Cargo.toml',
    'Cargo.lock',
    'LICENSE',
    'NOTICE',
    'pyproject.toml',
    'meerschaum/utils/packages/_packages.py',
    'meerschaum/config/_version.py',
    'requirements/**',
    'scripts/check_packaging.py',
    'scripts/rust/check_packages.py',
    'scripts/rust/ci.sh',
    '.github/workflows/rust.yaml',
)

# The DuckDB loader and what installs it.
DUCKDB = (
    'crates/meerschaum-connector-sql/**',
    'scripts/rust/duckdb_lib.sh',
    'scripts/rust/ci.sh',
    'Cargo.lock',
    'rust-toolchain.toml',
    '.github/workflows/rust.yaml',
)

# What the isolated-member workflow gate exercises (tests/console/test_isolated_member_workflow.py: the
# console, the team terminal, the local CLI, plugins, jobs and pipes of one isolated team), its harness
# and what builds its wheel and CLI. The Python lanes run it too (`needs_isolated_gate`, test_plan.py).
ISOLATED_GATE = (
    'crates/**',
    'Cargo.toml',
    'Cargo.lock',
    'rust-toolchain.toml',
    '.cargo/**',
    'meerschaum/**',
    '_meerschaum_mrsm.py',
    'pyproject.toml',
    'requirements/**',
    'tests/__init__.py',
    'tests/_binary.py',
    'tests/conftest.py',
    'tests/console/__init__.py',
    'tests/console/_ports.py',
    'tests/console/chromium_netns.sh',
    'tests/console/conftest.py',
    'tests/console/test_isolated_member_workflow.py',
    'tests/console/test_webterm.py',
    'tests/plugins/w7_*/**',
    'tests/quick_users.py',
    'scripts/check_packaging.py',
    'scripts/ci/artifacts.py',
    'scripts/ci/build_pytest.sh',
    'scripts/ci/changes.py',
    'scripts/ci/isolated_gate.py',
    'scripts/ci/local_artifacts.py',
    'scripts/ci/prepare_pytest.sh',
    'scripts/ci/pull_request.py',
    'scripts/ci/pytest_shard.py',
    'scripts/ci/reap_test_processes.py',
    'scripts/ci/requirements-browser.txt',
    'scripts/ci/test_plan.py',
    'scripts/rust/ci.sh',
    'scripts/rust/ci_tools.sh',
    '.github/workflows/isolated-gate.yaml',
    '.github/workflows/pytest.yaml',
)


def _regex(pattern: str) -> 're.Pattern[str]':
    """`**` matches across directories, `*` and `?` stay inside one path segment."""
    out = []
    i = 0
    while i < len(pattern):
        char = pattern[i]
        if pattern.startswith('**/', i):
            out.append('(?:.*/)?')
            i += 3
            continue
        if char == '*':
            if pattern.startswith('**', i):
                out.append('.*')
                i += 2
                continue
            out.append('[^/]*')
        elif char == '?':
            out.append('[^/]')
        else:
            out.append(re.escape(char))
        i += 1
    return re.compile('^' + ''.join(out) + '$')


def _matcher(patterns: Iterable[str]):
    compiled = [_regex(p) for p in patterns]
    return lambda path: any(r.match(path) for r in compiled)


_is_ignored = _matcher(IGNORED)
_rust_input = _matcher(RUST)


def _is_rust(path: str) -> bool:
    # Non-Rust test data/generators are consumed by the test/parity jobs. Keep
    # unknown crate inputs and embedded src/ assets conservative.
    fixture_data = path.startswith('crates/') and '/tests/' in path and not path.endswith(('.rs', '/Cargo.toml'))
    return _rust_input(path) and not fixture_data
_is_rust_test = _matcher(RUST + RUST_TEST_EXTRA)
_is_pytest = _matcher(PYTEST)
_is_parity = _matcher(PARITY)
_is_frontcrate = _matcher(FRONTCRATE)
_is_package = _matcher(PACKAGE)
_is_duckdb = _matcher(DUCKDB)
_is_isolated_gate = _matcher(ISOLATED_GATE)
_is_crate_check = _matcher(('crates/*/tests/**', 'crates/*/benches/**'))


def is_known(path: str) -> bool:
    """Whether some table above claims the path; an unknown one runs the safe default."""
    return any(test(path) for test in (
        _is_ignored, _is_rust, _is_rust_test, _is_pytest, _is_parity, _is_frontcrate, _is_package, _is_duckdb,
    ))


def needs_isolated_gate(files: Iterable[str]) -> bool:
    """Whether a change can affect the isolated-member workflow gate; an unknown file can."""
    for raw in files:
        path = raw.strip().removeprefix('./')
        if not path or _is_ignored(path) or _is_crate_check(path) or (
                path.startswith('crates/') and path.endswith(('.md', '/LICENSE', '/NOTICE'))):
            continue
        if _is_isolated_gate(path) or not is_known(path):
            return True
    return False


def everything() -> Dict[str, bool]:
    return {name: True for name in NAMES} | {'full': True}


def classify(files: Sequence[str]) -> Dict[str, bool]:
    """The job flags for a list of changed paths (repository-relative, `/` separated)."""
    result = {name: False for name in NAMES} | {'full': False}
    for raw in files:
        path = raw.strip().removeprefix('./')
        if not path:
            continue
        # `*.md` is the repository root's Markdown only: a crate's README is a packaging input.
        if _is_ignored(path):
            continue
        # Crate prose and data are packaging/parity inputs, not Rust compilation inputs.
        if path.startswith('crates/') and path.endswith(('.md', '/LICENSE', '/NOTICE')):
            result['package'] = True
            continue
        claimed = False
        for name, test in (
            ('rust', _is_rust),
            ('rust_test', _is_rust_test),
            ('pytest', _is_pytest),
            ('parity', _is_parity),
            ('frontcrate', _is_frontcrate),
            ('package', _is_package),
            ('duckdb', _is_duckdb),
        ):
            if test(path):
                result[name] = True
                claimed = True
        if not claimed:
            result['rust'] = result['rust_test'] = result['pytest'] = True
    return result


def changed_files(before: str, after: str) -> List[str]:
    """`git diff --name-only before after`, fetching `before` first when the clone is shallow."""
    if not before or set(before) == {'0'}:
        raise ValueError('no base commit')
    probe = subprocess.run(['git', 'cat-file', '-e', f'{before}^{{commit}}'], capture_output=True)
    if probe.returncode != 0:
        subprocess.run(
            ['git', 'fetch', '--no-tags', '--depth=1', 'origin', before],
            check=True, capture_output=True,
        )
    out = subprocess.run(
        ['git', 'diff', '--name-only', before, after],
        check=True, capture_output=True, text=True,
    ).stdout
    return [line for line in out.splitlines() if line.strip()]


def _normalize_version(path: str, text: str, version: str) -> str:
    """`text` of one of `VERSION_FILES` with the workspace's own `version` blanked, and nothing else.

    Another package at the same version keeps it, so a dependency bump always shows.
    """
    quoted = re.escape(version)
    if path == 'Cargo.toml':
        text, count = re.subn(
            rf'(?m)^(\[workspace\.package\]\n(?:(?!\[).*\n)*?version = )"{quoted}"$', r'\1""', text)
        text = re.sub(
            rf'(?m)^(meerschaum[\w-]* = \{{ path = "crates/[\w-]+", version = )"={quoted}"', r'\1""', text)
    elif path == 'Cargo.lock':
        # A workspace crate has no `source`; a registry package does, right after its version.
        text, count = re.subn(
            rf'(?m)^(name = "meerschaum[\w-]*"\nversion = )"{quoted}"$(?!\nsource = )', r'\1""', text)
    else:
        script = Path(__file__).resolve().parents[1] / 'check_packaging.py'
        python_version = re.escape(runpy.run_path(str(script))['cargo_to_pep440'](version))
        text, count = re.subn(rf'(?m)^(__version__ = )"{python_version}"$', r'\1""', text)
    if not count:
        raise ValueError(f'{path} does not hold the workspace version {version}')
    return text


def without_version_bump(files: Sequence[str], before: str, after: str) -> List[str]:
    """`files` without the version files whose only change is the workspace version.

    Compares their content at both commits. Anything it cannot read or recognize stays in the list.
    """
    def show(revision: str, path: str) -> str:
        # Bytes: text mode would hide a change of line endings.
        return subprocess.run(['git', 'show', f'{revision}:{path}'], check=True, capture_output=True).stdout.decode()

    if not set(VERSION_FILES) & set(files):
        return list(files)
    try:
        old, new = (tomllib.loads(show(revision, 'Cargo.toml'))['workspace']['package']['version']
                    for revision in (before, after))
    except (KeyError, TypeError, ValueError, subprocess.CalledProcessError) as exc:
        print(f'changes.py: cannot read the workspace versions ({exc}).', file=sys.stderr)
        return list(files)
    kept = []
    for path in files:
        if path in VERSION_FILES and old != new:
            try:
                if (_normalize_version(path, show(before, path), old)
                        == _normalize_version(path, show(after, path), new)):
                    print(f'{path}: only the version changed ({old} to {new})', file=sys.stderr)
                    continue
            except (ValueError, subprocess.CalledProcessError) as exc:
                print(f'changes.py: {path} counts as changed ({exc}).', file=sys.stderr)
        kept.append(path)
    return kept


def parse_passed_jobs(text: str, event: str) -> List[str]:
    """The job names of `--passed-jobs`; only a push may skip jobs because of them."""
    if not text or event != 'push':
        return []
    jobs = json.loads(text)
    if not isinstance(jobs, list) or not all(isinstance(job, str) for job in jobs):
        raise ValueError('--passed-jobs takes a JSON list of job names')
    return jobs


def without_passed_jobs(flags: Dict[str, bool], passed: Sequence[str]) -> Dict[str, bool]:
    """`flags` without those whose every job already passed on this tree."""
    if flags['full']:
        return flags
    done = {name for name, jobs in PUSH_JOBS.items() if set(jobs) <= set(passed)}
    if not duckdb_platforms('push', passed):
        done.add('duckdb')
    return {name: value and name not in done for name, value in flags.items()}


def duckdb_platforms(event: str, passed: Sequence[str] = ()) -> List[str]:
    return [system for system in DUCKDB_OS
            if not (event == 'pull_request' and system == 'macos-latest') and f'duckdb ({system})' not in passed]


def main(argv: Sequence[str] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[1])
    parser.add_argument('--event', default=os.environ.get('GITHUB_EVENT_NAME', ''))
    parser.add_argument('--ref', default=os.environ.get('GITHUB_REF', ''))
    parser.add_argument('--before', default='', help='push: the commit before the push')
    parser.add_argument('--after', default='HEAD')
    parser.add_argument('--base', default='', help='pull_request: the base commit')
    parser.add_argument('--files', default='', help='read the changed paths from this file (`-`: stdin)')
    parser.add_argument('--passed-jobs', default='', help='push: a JSON list of jobs that passed on this tree')
    parser.add_argument('--list-files', default='', help='write the changed, existing paths to this file')
    args = parser.parse_args(argv)

    full_event = (
        args.event in ('workflow_dispatch', 'schedule', 'workflow_call', 'release')
        or args.ref.startswith('refs/tags/')
    )
    files = None
    passed: List[str] = []
    if full_event:
        flags = everything()
    else:
        try:
            if args.files:
                text = sys.stdin.read() if args.files == '-' else open(args.files, encoding='utf-8').read()
                files = inputs = text.splitlines()
            else:
                before = args.base if args.event == 'pull_request' else args.before
                files = changed_files(before, args.after)
                inputs = without_version_bump(files, before, args.after)
            flags = classify(inputs)
            # The packaging check compares the versions with each other.
            flags['package'] |= len(inputs) < len(files)
            passed = parse_passed_jobs(args.passed_jobs, args.event)
            flags = without_passed_jobs(flags, passed)
            print(f'{len(files)} changed file(s)', file=sys.stderr)
        except (ValueError, subprocess.CalledProcessError, OSError) as exc:
            print(f'changes.py: cannot tell what changed ({exc}); running everything.', file=sys.stderr)
            flags = everything()
            files, passed = None, []

    if args.list_files:
        if files is None:
            files = subprocess.run(['git', 'ls-files'], check=True, capture_output=True, text=True).stdout.splitlines()
        existing = [path for path in files if path.strip() and os.path.isfile(path)]
        with open(args.list_files, 'w', encoding='utf-8') as handle:
            handle.write(''.join(path + '\n' for path in existing))
        print(f'{len(existing)} file(s) listed in {args.list_files}', file=sys.stderr)
        return 0

    lines = [f'{name}={"true" if flags[name] else "false"}' for name in (*NAMES, 'full')]
    # Never empty: Actions rejects an empty matrix.
    lines.append('duckdb_os=' + json.dumps(duckdb_platforms(args.event, passed) or [DUCKDB_OS[0]]))
    print('\n'.join(lines))
    output = os.environ.get('GITHUB_OUTPUT')
    if output:
        with open(output, 'a', encoding='utf-8') as handle:
            handle.write('\n'.join(lines) + '\n')
    return 0


if __name__ == '__main__':
    sys.exit(main())
