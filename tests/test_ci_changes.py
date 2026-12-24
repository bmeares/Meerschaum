"""
Which CI jobs a change needs (`scripts/ci/changes.py`, the `changes` job of rust.yaml and pytest.yaml).

The classifier is the one place that decides what a push runs, so the cases that matter are pinned
here: a docs-only change runs nothing heavy, a Python-only change skips Rust, parity follows only its
inputs, and anything unknown runs the safe default.
"""

import importlib.util
import json
import re
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / 'scripts' / 'ci' / 'changes.py'


@pytest.fixture(scope='module')
def changes():
    spec = importlib.util.spec_from_file_location('mrsm_ci_changes', SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _on(changes, *files):
    return {name for name, value in changes.classify(list(files)).items() if value}


@pytest.mark.parametrize('files', [
    ('docs/zensical/reference/migrating-to-v5.md',),
    ('docs/design/v5-build.md', 'CHANGELOG.md', 'README.md', 'CLAUDE.md'),
    ('.claude/skills/release/SKILL.md', '.agents/skills/x/SKILL.md'),
    ('scripts/bench/results/2026-10-19-x.json',),
    ('LICENSE', 'NOTICE', '.gitignore'),
    (),
])
def test_docs_only_changes_run_nothing(changes, files):
    assert _on(changes, *files) == set()


def test_a_python_only_change_skips_rust(changes):
    assert _on(changes, 'meerschaum/core/Pipe/_sync.py', 'tests/test_sync.py') == {'pytest'}
    assert _on(changes, 'meerschaum/plugins/_page.py') == {'pytest'}


def test_python_the_cargo_tests_read_runs_the_rust_tests(changes):
    # crates/meerschaum-worker tests import `meerschaum`; doctor and execute_policy read two files as text.
    for path in ('meerschaum/worker/__init__.py', 'meerschaum/api/dash/execute.py',
                 'meerschaum/utils/packages/_packages.py', 'meerschaum/_core/__init__.py'):
        on = _on(changes, path)
        assert 'rust_test' in on and 'pytest' in on, path
        assert 'rust' not in on, f'{path}: nothing to format or lint'


def test_a_rust_change_runs_rust_and_the_python_suite_but_not_parity(changes):
    on = _on(changes, 'crates/meerschaum-kernel/src/enforce.rs')
    assert {'rust', 'rust_test', 'pytest'} <= on
    assert on.isdisjoint({'parity', 'frontcrate', 'package', 'duckdb'}), on


def test_parity_follows_the_generators_and_fixtures_only(changes):
    # v4.1.4 produces the fixtures: the Rust sources cannot change the result.
    assert 'parity' not in _on(changes, 'crates/meerschaum-core/src/lib.rs')
    assert 'parity' not in _on(changes, 'crates/meerschaum-connector-sql/src/lib.rs')
    for path in ('crates/meerschaum-core/tests/fixtures/gen_dtypes.py',
                 'crates/meerschaum-core/tests/fixtures/dtypes.json',
                 'crates/meerschaum-worker/tests/plugins/wk_custom/wk_custom.py',
                 'scripts/parity/requirements.txt', 'scripts/parity/run.sh'):
        assert 'parity' in _on(changes, path), path


def test_fixture_data_skips_lint_but_keeps_test_and_reference_validation(changes):
    on = _on(changes, 'crates/meerschaum-core/tests/fixtures/dtypes.json')
    assert {'rust_test', 'pytest', 'parity'} <= on
    assert 'rust' not in on
    # Embedded source assets remain compile inputs, even without an .rs suffix.
    assert 'rust' in _on(changes, 'crates/meerschaum-cli/src/native/bootstrap_templates.json')


def test_frontcrate_package_and_duckdb_follow_their_inputs(changes):
    assert 'frontcrate' in _on(changes, 'crates/meerschaum/src/lib.rs')
    assert 'frontcrate' in _on(changes, 'crates/meerschaum-server/Cargo.toml')
    assert 'frontcrate' not in _on(changes, 'crates/meerschaum-server/src/lib.rs')
    assert 'package' in _on(changes, 'crates/meerschaum-core/Cargo.toml')
    assert 'package' in _on(changes, 'crates/meerschaum-core/README.md')
    assert 'package' not in _on(changes, 'crates/meerschaum-core/src/lib.rs')
    assert 'duckdb' in _on(changes, 'crates/meerschaum-connector-sql/src/driver/duckdb/mod.rs')
    assert 'duckdb' not in _on(changes, 'crates/meerschaum-kernel/src/lib.rs')


def test_the_workflows_and_ci_scripts_are_inputs(changes):
    assert {'rust', 'rust_test', 'pytest'} <= _on(changes, 'scripts/rust/ci.sh')
    assert {'rust', 'rust_test', 'pytest'} <= _on(changes, 'scripts/ci/changes.py')
    assert 'pytest' in _on(changes, '.github/workflows/wheels.yaml')  # tests/test_workflows_packaging.py
    assert 'rust' not in _on(changes, '.github/workflows/wheels.yaml')
    assert _on(changes, 'scripts/ci/release_matrix.py') == {'pytest'}
    assert {'rust', 'parity'} <= _on(changes, '.github/workflows/rust.yaml')


def test_the_version_file_is_a_packaging_input(changes):
    assert (REPO / 'meerschaum/config/_version.py').is_file()
    assert _on(changes, 'meerschaum/config/_version.py') == {'pytest', 'package'}


@pytest.mark.parametrize('files,needed', [
    (('meerschaum/api/dash/job_form.py',), True),
    (('crates/meerschaum-server/src/lib.rs',), True),
    (('tests/console/chromium_netns.sh',), True),
    (('scripts/ci/reap_test_processes.py',), True),
    (('.github/workflows/isolated-gate.yaml',), True),
    (('requirements/full.txt',), True),
    (('some/new/place/file.bin',), True),
    (('docs/a.md', 'some/new/place/file.bin'), True),
    (('tests/test_sync.py', 'tests/console/test_jobs_table.py'), False),
    (('crates/meerschaum-server/tests/routes_access_suite/routes.rs', 'crates/meerschaum-core/README.md'), False),
    (('Dockerfile', 'scripts/docker/buildx.sh', '.github/workflows/wheels.yaml'), False),
    (('docs/a.md', 'CHANGELOG.md'), False),
    ((), False),
])
def test_the_isolated_gate_follows_what_it_exercises(changes, files, needed):
    assert changes.needs_isolated_gate(files) is needed


def test_every_module_the_isolated_scenario_imports_is_an_input(changes):
    for name in ('tests/console/test_isolated_member_workflow.py', 'tests/console/test_webterm.py',
                 'tests/console/conftest.py'):
        source = (REPO / name).read_text()
        modules = set(re.findall(r'^\s*from ((?:tests|scripts)[\w.]*) import', source, re.M))
        for module in {name.removesuffix('.py').replace('/', '.'), *modules}:
            path = module.replace('.', '/')
            path += '/__init__.py' if (REPO / path).is_dir() else '.py'
            assert changes.needs_isolated_gate([path]), f'{name} imports {path}: add it to ISOLATED_GATE'


def test_the_isolated_gate_table_names_existing_files(changes):
    tracked = subprocess.run(['git', 'ls-files'], cwd=REPO, check=True, capture_output=True, text=True).stdout.split('\n')
    for pattern in (*changes.ISOLATED_GATE, *changes.PACKAGE, *changes.VERSION_FILES):
        regex = changes._regex(pattern)
        assert any(regex.match(path) for path in tracked), f'{pattern} matches no file'


def test_an_unknown_file_runs_the_safe_default(changes):
    assert {'rust', 'rust_test', 'pytest'} <= _on(changes, 'some/new/place/file.bin')


def test_a_leading_dot_slash_and_dotfiles_survive(changes):
    assert 'pytest' in _on(changes, './.github/workflows/pytest.yaml')


def _run(*args, stdin=''):
    result = subprocess.run(
        [sys.executable, '-I', str(SCRIPT), *args], input=stdin, capture_output=True, text=True,
        cwd=REPO, timeout=60,
    )
    assert result.returncode == 0, result.stderr
    outputs = dict(line.split('=', 1) for line in result.stdout.splitlines())
    assert 'ubuntu-24.04-arm' in json.loads(outputs.pop('duckdb_os')), 'Actions rejects an empty matrix'
    return outputs


@pytest.mark.parametrize('args', [
    ('--event', 'workflow_dispatch'),
    ('--event', 'push', '--ref', 'refs/tags/v5.0.0rc4'),
    ('--event', 'schedule'),
])
def test_a_dispatch_a_tag_or_a_schedule_runs_everything(args):
    flags = _run(*args)
    assert set(flags.values()) == {'true'}, flags
    assert flags['full'] == 'true'


def test_an_unknown_base_runs_everything():
    flags = _run('--event', 'push', '--before', '0' * 40, '--after', 'HEAD')
    assert set(flags.values()) == {'true'}, flags


def test_the_command_line_prints_the_flags_for_a_file_list():
    flags = _run('--event', 'push', '--files', '-', stdin='docs/a.md\nmeerschaum/x.py\n')
    assert flags['pytest'] == 'true' and flags['rust'] == 'false' and flags['full'] == 'false'


# ---------------------------------------------------------------------------------------------
# A version bump is not a change to the manifests
# ---------------------------------------------------------------------------------------------

@pytest.fixture
def bump(changes, tmp_path, monkeypatch):
    """Commit this repository's version files, edit them, and classify the difference."""
    def git(*args):
        return subprocess.run(
            ['git', '-c', 'user.name=t', '-c', 'user.email=t@example.com', '-c', 'commit.gpgsign=false', *args],
            cwd=tmp_path, check=True, capture_output=True, text=True).stdout.strip()

    def commit():
        git('add', '-A')
        git('commit', '-q', '--allow-empty', '-m', 'x')
        return git('rev-parse', 'HEAD')

    git('init', '-q')
    for name in changes.VERSION_FILES:
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_bytes((REPO / name).read_bytes())
    old = re.search(r'^version = "(.+)"$', (REPO / 'Cargo.toml').read_text(), re.M).group(1)
    before = commit()
    monkeypatch.chdir(tmp_path)

    def run(*edits, new='77.8.9', new_python=None):
        for name in changes.VERSION_FILES:
            path = tmp_path / name
            version = new_python if new_python and name.endswith('.py') else new
            if name == 'Cargo.lock':  # Another package may be at the same version.
                path.write_text(re.sub(rf'(name = "meerschaum[\w-]*"\nversion = )"{re.escape(old)}"',
                                       rf'\1"{version}"', path.read_text()))
            else:
                path.write_text(path.read_text().replace(old, version))
        for name, edit in edits:
            path = tmp_path / name
            text = edit(path.read_text()) if path.exists() else edit('')
            assert not path.exists() or text != path.read_text(), 'the edit must change something'
            path.write_text(text)
        after = commit()
        files = changes.changed_files(before, after)
        return files, changes.without_version_bump(files, before, after)

    run.old = old
    return run


def test_a_version_only_bump_changes_no_build_input(changes, bump):
    files, inputs = bump()
    assert set(files) == set(changes.VERSION_FILES) and inputs == []


def test_a_prerelease_bump_uses_both_version_spellings(bump):
    assert bump(new='77.8.0-rc.1', new_python='77.8.0rc1')[1] == []


def test_a_python_version_that_disagrees_counts(bump):
    assert bump(new_python='77.8.8')[1] == ['meerschaum/config/_version.py']


def test_other_changed_files_still_count_with_a_bump(bump):
    assert bump(('Dockerfile', lambda text: 'FROM scratch\n'))[1] == ['Dockerfile']


def test_a_dependency_bump_with_a_version_bump_counts(changes, bump):
    manifest = lambda text: re.sub(r'(?m)^serde = \{ version = "1"', 'serde = { version = "1.0.1"', text)
    lock = lambda text: re.sub(r'(name = "serde"\nversion = )"[^"]+"', r'\1"1.0.999"', text)
    _, inputs = bump(('Cargo.toml', manifest), ('Cargo.lock', lock))
    assert set(inputs) == {'Cargo.toml', 'Cargo.lock'}
    assert _on(changes, *inputs) >= {'rust', 'rust_test', 'pytest', 'frontcrate', 'package', 'duckdb'}


def test_a_lock_only_dependency_bump_counts(changes, bump):
    lock = lambda text: re.sub(r'(name = "serde"\nversion = )"[^"]+"', r'\1"1.0.999"', text)
    files, inputs = bump(('Cargo.lock', lock), new=bump.old)
    assert files == inputs == ['Cargo.lock']


def test_a_registry_package_moving_between_the_same_versions_counts(changes, bump):
    """Only the workspace's own crates are normalized, whatever another package's version is."""
    old = bump.old
    package = '\n[[package]]\nname = "meerschaum-other"\nversion = "{}"\nsource = "registry+x"\n'
    pin = '\n[workspace.dependencies.other]\nversion = "={}"\n'
    for name, block in (('Cargo.lock', package), ('Cargo.toml', pin)):
        normal = [changes._normalize_version(name, (REPO / name).read_text().replace(old, version)
                                             + block.format(version), version) for version in (old, '77.8.9')]
        assert normal[0] != normal[1], name


@pytest.mark.parametrize('edit', [
    lambda text: text + '# a comment\n',
    lambda text: text.replace('lto = ', 'lto  = ', 1),
    lambda text: text.replace('\n', '\r\n'),
])
def test_any_other_edit_to_the_manifest_counts(bump, edit):
    assert 'Cargo.toml' in bump(('Cargo.toml', edit))[1]


def test_unreadable_versions_count_as_changed(changes, bump):
    assert set(bump(('Cargo.toml', lambda text: 'not toml ['))[1]) == set(changes.VERSION_FILES)
    assert changes.without_version_bump(['Cargo.lock'], 'no-such-commit', 'HEAD') == ['Cargo.lock']


def test_the_command_line_runs_only_the_packaging_check_for_a_bump(changes, bump, capsys, monkeypatch):
    monkeypatch.delenv('GITHUB_OUTPUT', raising=False)
    bump()
    assert changes.main(['--event', 'push', '--ref', 'refs/heads/main', '--before', 'HEAD~1', '--after', 'HEAD']) == 0
    assert [line for line in capsys.readouterr().out.splitlines() if line.endswith('=true')] == ['package=true']
    # A release calls the workflow: no diff is read.
    changes.main(['--event', 'workflow_call', '--ref', 'refs/heads/main', '--before', 'HEAD~1'])
    assert '=false' not in capsys.readouterr().out


# ---------------------------------------------------------------------------------------------
# A push takes over the jobs a pull request run already passed on the same tree
# ---------------------------------------------------------------------------------------------

PASSED = ['changes', 'check (ubuntu-latest)', 'clippy', 'duckdb (ubuntu-24.04-arm)', 'duckdb (windows-11-arm)',
          'duckdb (windows-latest)', 'fmt', 'frontcrate', 'guardrails', 'package', 'summary', 'test']


def _passed(changes, capsys, passed, *files, event='push', tmp_path):
    source = tmp_path / 'files'
    source.write_text('\n'.join(files))
    assert changes.main(['--event', event, '--ref', '', '--files', str(source), '--passed-jobs', passed]) == 0
    outputs = dict(line.split('=', 1) for line in capsys.readouterr().out.splitlines())
    return {name for name, value in outputs.items() if value == 'true'}, json.loads(outputs['duckdb_os'])


def test_a_push_runs_only_what_the_pull_request_run_did_not(changes, capsys, tmp_path, monkeypatch):
    monkeypatch.delenv('GITHUB_OUTPUT', raising=False)
    files = ('crates/meerschaum-connector-sql/src/lib.rs', 'Cargo.lock')
    on, platforms = _passed(changes, capsys, json.dumps(PASSED), *files, tmp_path=tmp_path)
    # test_plan.py removes the Python lanes; pull requests never run the macOS leg.
    assert on == {'pytest', 'duckdb'} and platforms == ['macos-latest']
    partial = [job for job in PASSED if job != 'clippy']
    assert 'rust' in _passed(changes, capsys, json.dumps(partial), *files, tmp_path=tmp_path)[0]
    parity = _passed(changes, capsys, json.dumps(PASSED), 'scripts/parity/run.sh', tmp_path=tmp_path)[0]
    assert 'parity' in parity, 'the pull request run skipped it'


@pytest.mark.parametrize('event,passed', [
    ('pull_request', json.dumps(PASSED)), ('push', ''), ('push', 'not json'), ('push', '{"test": 1}'),
])
def test_passed_jobs_need_a_push_and_a_readable_list(changes, capsys, tmp_path, monkeypatch, event, passed):
    monkeypatch.delenv('GITHUB_OUTPUT', raising=False)
    on, _ = _passed(changes, capsys, passed, 'crates/meerschaum-core/src/lib.rs', event=event, tmp_path=tmp_path)
    assert {'rust', 'rust_test', 'pytest'} <= on


def test_a_full_run_ignores_passed_jobs():
    assert set(_run('--event', 'workflow_call', '--passed-jobs', json.dumps(PASSED)).values()) == {'true'}


def test_the_job_names_match_the_workflow(changes):
    from meerschaum.utils.yaml import yaml
    jobs = yaml.safe_load((REPO / '.github/workflows/rust.yaml').read_text())['jobs']
    flags = {name: set() for name in changes.NAMES}
    for name, job in jobs.items():
        for flag in re.findall(r"needs\.changes\.outputs\.(\w+) == 'true'", str(job.get('if', ''))):
            flags[flag].add(job.get('name', name).replace('${{ matrix.os }}', 'ubuntu-latest'))
    assert {name: set(names) for name, names in changes.PUSH_JOBS.items()} == {
        name: names for name, names in flags.items() if name not in ('pytest', 'duckdb')}
    assert jobs['duckdb-platforms']['name'] == 'duckdb (${{ matrix.os }})'
