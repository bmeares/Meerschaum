"""`scripts/release.py`: the version bump, what it ships, and that nothing publishes without approval.

Every command, download and GitHub answer is synthetic.
"""

import importlib.util
import json
from pathlib import Path
import subprocess
from types import SimpleNamespace

import pytest

REPO = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('release_script', REPO / 'scripts/release.py')
release = importlib.util.module_from_spec(spec)
spec.loader.exec_module(release)

COMMIT, NEWER = 'a' * 40, 'b' * 40
WHEEL = 'meerschaum-9.9.9-cp311-abi3-manylinux_2_28_x86_64.whl'
FILES = {
    f'wheels-ubuntu-latest/{WHEEL}': '1' * 64,
    'wheels-ubuntu-latest/provenance.json': '2' * 64,
    'wheels-ubuntu-latest-cp314t/meerschaum-9.9.9-cp314-cp314t-manylinux_2_28_x86_64.whl': '3' * 64,
    'sdist/meerschaum-9.9.9.tar.gz': '4' * 64,
    'mrsm-9.9.9-x86_64-unknown-linux-gnu/mrsm-9.9.9-x86_64-unknown-linux-gnu': '5' * 64,
    'mrsm-9.9.9-x86_64-unknown-linux-gnu/mrsm-9.9.9-x86_64-unknown-linux-gnu.sha256': '6' * 64,
}


def actions_run(number, *, title=release.CANDIDATE_TITLE, status='completed', conclusion='success', sha=COMMIT):
    return {'id': number, 'display_title': title, 'status': status, 'conclusion': conclusion, 'head_sha': sha,
            'run_attempt': 1}


@pytest.fixture
def ready(tmp_path, monkeypatch):
    """A prepared release of 9.9.9 whose outside world is recorded or synthetic."""
    monkeypatch.setenv('XDG_CACHE_HOME', str(tmp_path))
    monkeypatch.setattr(release.time, 'sleep', lambda seconds: None)
    item = release.Release('9.9.9')
    for folder in (item.manifest.parent, item.dist, item.binaries, item.tree):
        folder.mkdir(parents=True)
    item.manifest.write_text(json.dumps({'files': FILES, 'checks': {'crates': 'success'}}))
    item.selected.write_text(json.dumps({'candidate': 7, 'commit': COMMIT}))
    item.notes.write_text('# 9.9.9\n')
    packages, binaries = item.files()
    for names, folder in ((packages, item.dist), ({*binaries, 'SHA256SUMS'}, item.binaries)):
        for name in names:
            (folder / name).write_bytes(b'synthetic')
    commands = []
    monkeypatch.setattr(release, 'run', lambda *args, **kwargs: commands.append(([str(arg) for arg in args], kwargs)))
    monkeypatch.setattr(release, 'output', lambda *args, **kwargs: '')
    monkeypatch.setattr(release, 'fetch', lambda url: None)
    monkeypatch.setattr(release, 'credentials', lambda *names: {name: f'secret-{name}' for name in names})
    return SimpleNamespace(release=item, commands=commands, monkeypatch=monkeypatch)


# ------------------------------------------------------------------ the bump

def test_the_bump_changes_only_this_workspace(tmp_path):
    for member in ('meerschaum', 'meerschaum-core'):
        (tmp_path / member).mkdir()
        (tmp_path / member / 'Cargo.toml').write_text(f'[package]\nname = "{member}"\n')
    (tmp_path / 'Cargo.toml').write_text(
        '[workspace]\nmembers = ["meerschaum", "meerschaum-core"]\n'
        '[workspace.package]\nversion = "5.3.0"\n[workspace.dependencies]\n'
        'meerschaum-core = { path = "crates/meerschaum-core", version = "=5.3.0" }\nother = { version = "5.3.0" }\n')
    (tmp_path / 'Cargo.lock').write_text(
        '[[package]]\nname = "meerschaum"\nversion = "5.3.0"\ndependencies = []\n\n'
        '[[package]]\nname = "meerschaum-core"\nversion = "5.3.0"\n\n'
        '[[package]]\nname = "other"\nversion = "5.3.0"\nsource = "registry"\n')
    (tmp_path / 'meerschaum/config').mkdir()
    (tmp_path / 'meerschaum/config/_version.py').write_text('__version__ = "5.3.0"\n')
    (tmp_path / 'pyproject.toml').write_text('"Development Status :: 5 - Production/Stable",\n')
    release.bump(tmp_path, '5.4.0-rc.1')
    manifest, lock = (tmp_path / 'Cargo.toml').read_text(), (tmp_path / 'Cargo.lock').read_text()
    assert release.workspace_version(manifest) == '5.4.0-rc.1'
    assert 'version = "=5.4.0-rc.1"' in manifest and 'other = { version = "5.3.0" }' in manifest
    assert lock.count('5.4.0-rc.1') == 2 and 'name = "other"\nversion = "5.3.0"' in lock
    assert (tmp_path / 'meerschaum/config/_version.py').read_text() == '__version__ = "5.4.0rc1"\n'
    assert '4 - Beta' in (tmp_path / 'pyproject.toml').read_text()
    with pytest.raises(release.ReleaseError, match='not newer'):
        release.bump(tmp_path, '5.3.9')


def test_versions_order_like_cargo():
    ordered = ['5.3.0', '5.4.0-alpha.1', '5.4.0-rc.2', '5.4.0-rc.10', '5.4.0', '5.10.0']
    assert sorted(reversed(ordered), key=release.version_key) == ordered


def test_the_unreleased_changelog_becomes_the_released_version():
    page = '# Meerschaum 5\n\n## 5.4.0\n\nNot released yet.\n\n- **New.** Text.\n\n## 5.3.0\n\nOld.\n'
    dated = release.date_changelog(page, '5.3.1')
    assert dated == '# Meerschaum 5\n\n## 5.3.1\n\n- **New.** Text.\n\n## 5.3.0\n\nOld.\n'
    assert release.date_changelog(dated, '5.3.1') == dated
    with pytest.raises(release.ReleaseError, match='no notes for 5.3.2'):
        release.date_changelog(dated, '5.3.2')
    with pytest.raises(release.ReleaseError, match='both an unreleased 5.4.0 and 5.3.0'):
        release.date_changelog(page, '5.3.0')


def test_the_repository_can_be_bumped():
    """The real manifests keep the shape the bump expects."""
    version = release.workspace_version((REPO / 'Cargo.toml').read_text())
    members = set(release.member_manifests(REPO))
    lock = release.bump_lock((REPO / 'Cargo.lock').read_text(), version, '99.0.0', members)
    assert lock.count('version = "99.0.0"') == len(members)


# ------------------------------------------------------------------ which run ships

def test_run_titles_match_the_workflows():
    yaml = pytest.importorskip('yaml')
    titles = {name: yaml.safe_load((REPO / f'.github/workflows/{name}.yaml').read_text())['run-name']
              for name in ('release', 'docker-build')}
    assert f"'{release.CANDIDATE_TITLE}'" in titles['release']
    item = release.Release('9.9.9')
    for publish in (True, False):
        verb, _, rest = item.docker_title(7, publish=publish).partition(' ')
        assert f"'{verb}'" in titles['docker-build'] and rest.removesuffix('7') in titles['docker-build']


@pytest.mark.parametrize('listed, chosen', [
    ([actions_run(3, conclusion='failure'), actions_run(2)], 2),
    ([actions_run(3, status='in_progress', conclusion=None), actions_run(2)], 3),
    ([actions_run(3, conclusion='failure'), actions_run(2, conclusion='failure')], 3),
    ([actions_run(3, title='Verify release candidate')], None),
    ([actions_run(3, sha=NEWER)], None),
])
def test_a_passed_or_running_candidate_is_reused(ready, listed, chosen):
    ready.monkeypatch.setattr(release, 'runs', lambda workflow: listed)
    ready.monkeypatch.setattr(release, 'has_artifact', lambda number, name: True)
    ready.monkeypatch.setattr(ready.release, 'version_at', lambda commit: '9.9.9')
    ready.monkeypatch.setattr(ready.release, 'on_main', lambda commit: commit == COMMIT)
    found = ready.release.find_candidate()
    assert (found and found['id']) == chosen


def test_a_fix_on_main_after_a_failed_candidate_starts_a_new_one(ready):
    started = []
    ready.monkeypatch.setattr(ready.release, 'fetch_main', lambda: NEWER)
    ready.monkeypatch.setattr(ready.release, 'find_candidate', lambda: actions_run(3, conclusion='failure'))
    ready.monkeypatch.setattr(release, 'dispatch', lambda workflow, ref, commit, title: started.append(commit) or 4)
    ready.monkeypatch.setattr(release, 'wait_for_run', lambda number, label, retry: None)
    with pytest.raises(release.ReleaseError, match='no passed candidate'):
        ready.release.candidate(start=False)
    assert ready.release.candidate() == (4, NEWER) and started == [NEWER]


def test_a_failed_run_is_repeated_once(ready):
    job = {'name': 'test', 'conclusion': 'failure', 'status': 'completed', 'url': 'job'}
    state = {'status': 'completed', 'conclusion': 'failure', 'attempt': 1, 'url': 'run', 'jobs': [job]}
    ready.monkeypatch.setattr(release, 'run_state', lambda number: dict(state))
    repeated = []
    ready.monkeypatch.setattr(release, 'rerun', lambda number, attempt: repeated.append(attempt) or state.update(attempt=2))
    with pytest.raises(release.ReleaseError, match='failed'):
        release.wait_for_run(1, 'Candidate', retry=True)
    assert repeated == [1]


# ------------------------------------------------------------------ approval

def execute(ready, command, **options):
    published = []
    ready.monkeypatch.setattr(ready.release, 'prepare', lambda title, fresh: None)
    ready.monkeypatch.setattr(ready.release, 'published', lambda channel, candidate, commit: False)
    ready.monkeypatch.setattr(ready.release, 'missing_crates', lambda: ['meerschaum'])
    ready.monkeypatch.setattr(ready.release, 'publish', lambda channels, *chosen: published.append((channels, chosen)))
    ready.monkeypatch.setattr(ready.release, 'clean', lambda: None)
    ready.monkeypatch.setattr(ready.release, 'select', lambda candidate, commit: None)
    args = SimpleNamespace(command=command, title=None, fresh=False, **options)
    assert release.execute(ready.release, args) == 0
    return published


@pytest.mark.parametrize('typed', ['', 'y', 'yes', '9.9.8'])
@pytest.mark.parametrize('command', ['prepare', 'publish'])
def test_only_the_typed_version_publishes_on_a_terminal(ready, typed, command, monkeypatch):
    monkeypatch.setattr(release.sys, 'stdin', SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(release, 'approved', lambda item, left, real=release.approved: real(item, left, ask=lambda _: typed))
    assert execute(ready, command, channels=['pypi']) == []


def test_prepare_and_status_never_publish_without_a_terminal(ready, monkeypatch, capsys):
    monkeypatch.setattr(release.sys, 'stdin', SimpleNamespace(isatty=lambda: False))
    assert execute(ready, 'prepare') == []
    assert 'publish 9.9.9 --channels pypi,crates,github,docker,docs' in capsys.readouterr().out
    assert execute(ready, 'status') == []


def test_publish_ships_what_prepare_showed_to_the_named_channels(ready, monkeypatch):
    monkeypatch.setattr(release.sys, 'stdin', SimpleNamespace(isatty=lambda: False))
    monkeypatch.setattr(release, 'runs', lambda workflow: [actions_run(99, sha=NEWER)])
    assert execute(ready, 'publish', channels=['pypi', 'docs']) == [(['pypi', 'docs'], (7, COMMIT))]


def test_publish_needs_the_channels_by_name(capsys):
    for arguments in ([], ['--channels', 'all'], ['--channels', '']):
        with pytest.raises(SystemExit):
            release.main(['publish', '9.9.9', *arguments])


# ------------------------------------------------------------------ channels

def test_the_shipped_files_leave_out_the_experimental_wheel(ready):
    packages, binaries = ready.release.files()
    assert set(packages) == {WHEEL, 'meerschaum-9.9.9.tar.gz'}
    assert set(binaries) == {'mrsm-9.9.9-x86_64-unknown-linux-gnu'}


def test_pypi_gets_the_missing_files_with_the_source_package_last(ready):
    ready.release.publish_pypi(7, COMMIT)
    assert [Path(command[-1]).name for command, _ in ready.commands if 'upload' in command] == [
        WHEEL, 'meerschaum-9.9.9.tar.gz']
    listed = {'urls': [{'filename': WHEEL, 'digests': {'sha256': '1' * 64}}]}
    ready.monkeypatch.setattr(release, 'fetch', lambda url: json.dumps(listed).encode())
    assert ready.release.missing_packages() == {'meerschaum-9.9.9.tar.gz'}
    listed['urls'][0]['digests']['sha256'] = '0' * 64
    with pytest.raises(release.ReleaseError, match='different'):
        ready.release.missing_packages()


def test_crates_already_on_crates_io_are_skipped(ready):
    ready.monkeypatch.setattr(release, 'member_manifests', lambda tree: {
        'meerschaum': {}, 'meerschaum-core': {}, 'meerschaum-py': {'publish': False}})
    ready.monkeypatch.setattr(release, 'fetch', lambda url: b'{"vers":"9.9.9"}\n' if url.endswith('-core') else None)
    ready.release.publish_crates(7, COMMIT)
    command, options = ready.commands[-1]
    assert command == ['cargo', 'publish', '--workspace', '--exclude', 'meerschaum-core', '--exclude', 'meerschaum-py',
                       '--locked', '--no-verify']
    assert options['env']['CARGO_REGISTRY_TOKEN'] == 'secret-CRATES_IO_TOKEN'
    assert not any('secret' in part for part in command)


def test_a_tag_at_another_commit_stops_the_github_release(ready):
    ready.monkeypatch.setattr(ready.release, 'tagged_commit', lambda: NEWER)
    with pytest.raises(release.ReleaseError, match='already at'):
        ready.release.publish_github(7, COMMIT)
    assert not ready.commands


@pytest.mark.parametrize('version, flag', [('9.9.9', '--latest'), ('9.9.9rc1', '--prerelease')])
def test_an_interrupted_github_release_is_completed(ready, version, flag):
    item = ready.release
    item.prerelease = 'rc' in version
    ready.monkeypatch.setattr(item, 'tagged_commit', lambda: COMMIT)
    shown = {'assets': [{'name': 'SHA256SUMS', 'state': 'uploaded'}], 'isDraft': True}
    ready.monkeypatch.setattr(release.subprocess, 'run',
                              lambda *args, **kwargs: subprocess.CompletedProcess(args, 0, json.dumps(shown), ''))
    item.publish_github(7, COMMIT)
    upload, edit = (command for command, _ in ready.commands)
    assert [Path(part).name for part in upload[5:]] == ['mrsm-9.9.9-x86_64-unknown-linux-gnu']
    assert edit[-2:] == ['--draft=false', flag]


def test_credentials_do_not_reach_other_steps(monkeypatch):
    for name in ('PYPI_TOKEN', 'CRATES_IO_TOKEN', 'MRSM_DOCS_SSH', 'MRSM_SQL_MAIN', 'TMUX'):
        monkeypatch.setenv(name, 'secret')
    assert 'secret' not in release.clean_env().values()
