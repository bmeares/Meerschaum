#!/usr/bin/env python3
"""Release Meerschaum 5.x: prepare everything, stop for approval, then publish.

    python3 scripts/release.py prepare 5.3.1 --title "Fix the thing"
    python3 scripts/release.py publish 5.3.1 --channels pypi,crates,github,docker,docs
    python3 scripts/release.py status 5.3.1

`prepare` publishes nothing. It opens and merges the version bump, runs the release candidate and the
Docker candidate, downloads and verifies the packages and builds the docs. On a terminal it then
asks for the version before it publishes; anywhere else it prints the `publish` command and ends.

Every step first looks at what git, GitHub and the registries already have, so after a failure or an
interruption run the same command again. Files live in `~/.cache/mrsm-release/<version>`; the
caller's checkout is never touched. Credentials come from the environment or the repository's
gitignored `.env` and are passed only to the step that needs them.

Standard library, `git`, `gh`, `cargo` and `ssh`. Linux x86_64 only (the docs load the built extension).
"""
from __future__ import annotations

import argparse
from collections.abc import Callable
import fcntl
import json
import os
from pathlib import Path
import re
import runpy
import shlex
import shutil
import subprocess
import sys
import time
import tomllib
import urllib.error
import urllib.request
import zipfile

REPO = Path(__file__).resolve().parents[1]
CHANGELOG = 'docs/zensical/changelog/v5.md'
UNRELEASED = 'Not released yet.'
SITE = 'https://meerschaum.io'
#: What `publish` can do, in the order it does it.
CHANNELS = {
    'pypi': 'upload the wheels and the source package to PyPI',
    'crates': 'publish the crates to crates.io',
    'github': 'push the tag and create the GitHub release with the standalone binaries',
    'docker': 'copy the tested images to Docker Hub',
    'docs': 'replace the website and the API reference',
}
CREDENTIALS = {
    'pypi': ('PYPI_TOKEN',), 'crates': ('CRATES_IO_TOKEN',), 'docs': ('MRSM_DOCS_SSH', 'MRSM_DOCS_DIR'),
}
INSTALLATION = (
    '### Installation\n\nUse `pip install meerschaum` or `cargo install meerschaum --locked` with Rust {rust} or newer. '
    'Standalone Linux binaries require glibc 2.28 or newer. The macOS binary is unsigned and has not been notarized.'
)
CANDIDATE_TITLE = 'Build release candidate'
POLL_SECONDS = 30.0
MAX_API_FAILURES = 10

_packaging = runpy.run_path(str(REPO / 'scripts/check_packaging.py'))
cargo_to_pep440 = _packaging['cargo_to_pep440']
pep440_to_cargo = _packaging['pep440_to_cargo']


class ReleaseError(Exception):
    """A step cannot continue. The message says what to do."""


def say(message: str) -> None:
    print(message, flush=True)


# ------------------------------------------------------------------ commands

def run(*args, cwd: Path = REPO, env: dict | None = None, **kwargs) -> None:
    """Run a command with its output shown."""
    subprocess.run([str(arg) for arg in args], cwd=cwd, env=env, check=True, **kwargs)


def output(*args, cwd: Path = REPO, **kwargs) -> str:
    return subprocess.run([str(arg) for arg in args], cwd=cwd, check=True, text=True,
                          stdout=subprocess.PIPE, **kwargs).stdout.strip()


def gh_json(*args):
    """Read from GitHub. Waits last an hour, so a short outage must not end them."""
    for attempt in range(1, MAX_API_FAILURES + 1):
        try:
            return json.loads(output('gh', *args))
        except (subprocess.CalledProcessError, json.JSONDecodeError):
            if attempt == MAX_API_FAILURES:
                raise
            time.sleep(min(POLL_SECONDS, 2 ** attempt))


def fetch(url: str) -> bytes | None:
    """The body, or None for a page that does not exist."""
    request = urllib.request.Request(url, headers={
        'User-Agent': 'python-release-script', 'Cache-Control': 'no-cache',
    })
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.read()
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        raise


def clean_env(**extra: str) -> dict:
    """The caller's environment without its Meerschaum settings, tmux server and credentials."""
    secret = {name for names in CREDENTIALS.values() for name in names}
    return {key: value for key, value in os.environ.items()
            if not key.startswith('MRSM_') and key not in secret | {'TMUX', 'TMUX_PANE'}} | extra


def credentials(*names: str) -> dict:
    """Values from the environment, then from `.env` beside the main checkout. Never printed."""
    found = {name: os.environ[name] for name in names if os.environ.get(name)}
    dotenv = Path(output('git', 'rev-parse', '--path-format=absolute', '--git-common-dir')).parent / '.env'
    if dotenv.is_file():
        script = 'set -a; . "$1" >/dev/null; shift; for n in "$@"; do printf "%s\\0" "${!n}"; done'
        values = subprocess.run(['bash', '-c', script, 'env', str(dotenv), *names], check=True, text=True,
                                capture_output=True).stdout.split('\0')
        for name, value in zip(names, values):
            if value:
                found.setdefault(name, value)
    if missing := [name for name in names if name not in found]:
        raise ReleaseError(f'Set {", ".join(missing)} in {dotenv}.')
    return found


# ------------------------------------------------------------------ the version bump

def version_key(cargo: str) -> tuple:
    """Order Cargo versions: a prerelease sorts before its final."""
    base, _, pre = cargo.partition('-')
    parts = [(0, int(part), '') if part.isdigit() else (1, 0, part) for part in pre.split('.')] if pre else [(2, 0, '')]
    return tuple(int(part) for part in base.split('.')), parts


def workspace_version(cargo_toml: str) -> str:
    return tomllib.loads(cargo_toml)['workspace']['package']['version']


def changelog_section(text: str, version: str) -> str | None:
    """The body of `## <version>`, or None."""
    match = re.search(rf'^## {re.escape(version)}\n(.*?)(?=^## |\Z)', text, re.S | re.M)
    return match.group(1).strip() if match else None


def date_changelog(text: str, version: str) -> str:
    """Turn the unreleased section into the section of this final version.

    A release from `main` ships everything on it, so an entry collected under a later number
    (`## 5.4.0`, "Not released yet.") becomes this version's.
    """
    pending = re.findall(rf'^## (\S+)\n\n{re.escape(UNRELEASED)}\n', text, re.M)
    if len(pending) > 1:
        raise ReleaseError(f'{CHANGELOG} has several unreleased sections: {", ".join(pending)}. Merge them first.')
    if pending:
        if pending[0] != version and changelog_section(text, version) is not None:
            raise ReleaseError(f'{CHANGELOG} has both an unreleased {pending[0]} and {version}. '
                               'Everything on main ships, so merge them first.')
        text = re.sub(rf'^## {re.escape(pending[0])}\n\n{re.escape(UNRELEASED)}\n', f'## {version}\n', text,
                      count=1, flags=re.M)
    if not changelog_section(text, version):
        raise ReleaseError(f'{CHANGELOG} has no notes for {version}. Add a "## {version}" section on main.')
    return text


def bump_lock(text: str, old: str, new: str, members: set[str]) -> str:
    """Move the workspace members only. Cargo itself could also move other dependencies."""
    changed = set()

    def replace(match: re.Match) -> str:
        if match.group(2) not in members:
            return match.group(0)
        changed.add(match.group(2))
        return f'{match.group(1)}version = "{new}"\n'

    text = re.sub(rf'(\[\[package\]\]\nname = "([^"]+)"\n)version = "{re.escape(old)}"\n(?!source)', replace, text)
    if changed != members:
        raise ReleaseError(f'Cargo.lock has no {old} entry for {sorted(members - changed)}.')
    return text


def member_manifests(tree: Path) -> dict[str, dict]:
    members = tomllib.loads((tree / 'Cargo.toml').read_text())['workspace']['members']
    packages = [tomllib.loads((tree / member / 'Cargo.toml').read_text())['package'] for member in members]
    return {package['name']: package for package in packages}


def bump(tree: Path, new: str) -> None:
    """Write version `new` (Cargo spelling) and its changelog into a checkout."""
    manifest = (tree / 'Cargo.toml').read_text()
    old = workspace_version(manifest)
    if version_key(new) <= version_key(old):
        raise ReleaseError(f'{new} is not newer than {old} on main.')
    manifest, count = re.subn(rf'^((?:meerschaum[\w-]* = .*?)?\bversion = "=?){re.escape(old)}"', rf'\g<1>{new}"', manifest,
                              flags=re.M)
    say(f'Cargo.toml: {old} -> {new} in {count} places')
    (tree / 'Cargo.toml').write_text(manifest)
    lock = tree / 'Cargo.lock'
    lock.write_text(bump_lock(lock.read_text(), old, new, set(member_manifests(tree))))
    python_version = tree / 'meerschaum/config/_version.py'
    old_literal, new_literal = (f'__version__ = "{cargo_to_pep440(version)}"' for version in (old, new))
    text = python_version.read_text()
    if text.count(old_literal) != 1:
        raise ReleaseError(f'{python_version.name} does not contain {old_literal}.')
    python_version.write_text(text.replace(old_literal, new_literal))
    project = tree / 'pyproject.toml'
    status = '4 - Beta' if '-' in new else '5 - Production/Stable'
    project.write_text(re.sub(r'Development Status :: [^"]+', f'Development Status :: {status}', project.read_text()))
    if '-' not in new:
        page = tree / CHANGELOG
        page.write_text(date_changelog(page.read_text(), new))


# ------------------------------------------------------------------ GitHub runs

def run_state(run_id: int) -> dict:
    return gh_json('run', 'view', run_id, '--json', 'status,conclusion,attempt,headSha,url,jobs')


def rerun(run_id: int, attempt: int) -> None:
    run('gh', 'run', 'rerun', run_id, '--failed')
    for _ in range(20):
        if run_state(run_id)['attempt'] > attempt:
            return
        time.sleep(3)
    raise ReleaseError(f'GitHub did not start another attempt of run {run_id}.')


def wait_for_run(run_id: int, label: str, *, retry: bool) -> None:
    """Wait for success. With `retry`, a first attempt that fails gets one more for its failed jobs."""
    reported: set = set()
    waiting = None
    say(f'{label}: {run_state(run_id)["url"]}')
    while True:
        state = run_state(run_id)
        for job in state['jobs']:
            key = (state['attempt'], job['name'])
            if job['conclusion'] in ('failure', 'cancelled', 'timed_out') and key not in reported:
                reported.add(key)
                say(f'{label}: "{job["name"]}" ended with {job["conclusion"]}: {job["url"]}')
        if state['status'] == 'completed':
            if state['conclusion'] == 'success':
                say(f'{label}: passed')
                return
            if not retry or state['attempt'] > 1:
                raise ReleaseError(f'{label} failed: {state["url"]}\nFix it, or run this command again to repeat its failed jobs.')
            say(f'{label}: running the failed jobs once more')
            rerun(run_id, state['attempt'])
            continue
        left = sum(job['status'] != 'completed' for job in state['jobs'])
        if left != waiting:
            waiting = left
            say(f'{time.strftime("%H:%M")} {label}: {left} known jobs left')
        time.sleep(POLL_SECONDS)


def dispatch(workflow: str, ref: str, commit: str, title: str, **inputs: str) -> int:
    fields = [part for name, value in inputs.items() for part in ('-f', f'{name}={value}')]
    known = {item['id'] for item in runs(workflow)}
    run('gh', 'workflow', 'run', workflow, '--ref', ref, *fields)
    for _ in range(20):
        time.sleep(3)
        for item in runs(workflow):
            if item['id'] not in known and item['display_title'] == title:
                if item['head_sha'] != commit:
                    run('gh', 'run', 'cancel', item['id'])
                    raise ReleaseError(f'{ref} moved while {workflow} started. Run this command again.')
                return item['id']
    raise ReleaseError(f'GitHub did not list the {workflow} run that was just started.')


def runs(workflow: str) -> list[dict]:
    """Dispatched runs, newest first."""
    return gh_json('api', f'repos/{{owner}}/{{repo}}/actions/workflows/{workflow}/runs'
                          '?event=workflow_dispatch&per_page=50')['workflow_runs']


def has_artifact(run_id: int, name: str) -> bool:
    found = gh_json('api', f'repos/{{owner}}/{{repo}}/actions/runs/{run_id}/artifacts?name={name}')['artifacts']
    return any(not item['expired'] for item in found)


# ------------------------------------------------------------------ one release

class Release:
    def __init__(self, version: str) -> None:
        self.pep440 = version if '-' not in version else cargo_to_pep440(version)
        try:
            self.cargo = pep440_to_cargo(self.pep440)
        except ValueError as error:
            raise ReleaseError(str(error)) from error
        self.prerelease = '-' in self.cargo
        self.tag = f'v{self.pep440}'
        self.branch = f'release/{self.pep440}'
        self.home = Path(os.environ.get('XDG_CACHE_HOME') or Path.home() / '.cache') / 'mrsm-release' / self.pep440
        self.tree, self.downloads = self.home / 'src', self.home / 'downloads'
        self.dist, self.binaries, self.notes = self.home / 'dist', self.home / 'bin', self.home / 'notes.md'
        self.manifest, self.selected = self.home / 'manifest/release-candidate.json', self.home / 'candidate.json'

    # -------------------------------------------------------- git

    def fetch_main(self) -> str:
        run('git', 'fetch', '--quiet', 'origin', '+refs/heads/main:refs/remotes/origin/main')
        return output('git', 'rev-parse', 'origin/main')

    def on_main(self, commit: str) -> bool:
        """A candidate can also be a trial run of some branch. Only `main` ships."""
        return subprocess.run(['git', 'merge-base', '--is-ancestor', commit, 'origin/main'], cwd=REPO,
                              capture_output=True).returncode == 0

    def version_at(self, commit: str) -> str | None:
        shown = subprocess.run(['git', 'show', f'{commit}:Cargo.toml'], cwd=REPO, text=True, capture_output=True)
        return workspace_version(shown.stdout) if shown.returncode == 0 else None

    def checkout(self, commit: str) -> None:
        """A detached checkout of its own: the caller's tree may be in use."""
        self.home.mkdir(parents=True, exist_ok=True)
        if (self.tree / '.git').exists():
            run('git', 'checkout', '--quiet', '--detach', commit, cwd=self.tree)
        else:
            run('git', 'worktree', 'add', '--quiet', '--force', '--detach', self.tree, commit)

    def tagged_commit(self) -> str | None:
        lines = output('git', 'ls-remote', 'origin', f'refs/tags/{self.tag}', f'refs/tags/{self.tag}^{{}}').splitlines()
        refs = {name: commit for commit, name in (line.split('\t') for line in lines)}
        return refs.get(f'refs/tags/{self.tag}^{{}}') or refs.get(f'refs/tags/{self.tag}')

    # -------------------------------------------------------- prepare

    def preflight(self) -> None:
        run('gh', 'auth', 'status', stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if self.tagged_commit():
            raise ReleaseError(f'{self.tag} is already tagged. See: scripts/release.py status {self.pep440}')
        if fetch(f'https://pypi.org/pypi/meerschaum/{self.pep440}/json'):
            raise ReleaseError(f'PyPI already has files of {self.pep440}. Finish it with: scripts/release.py publish '
                               f'{self.pep440} --channels {",".join(CHANNELS)}')
        credentials(*(name for names in CREDENTIALS.values() for name in names))
        for tool in ('cargo', 'ssh', 'tar'):
            if not shutil.which(tool):
                raise ReleaseError(f'Install {tool}, or add it to PATH.')
        if subprocess.run([sys.executable, '-c', 'import pdoc'], capture_output=True).returncode:
            raise ReleaseError(f'The API reference needs pdoc: {sys.executable} -m pip install pdoc')
        if self.prerelease:
            return
        listed = subprocess.run(['gh', 'api', 'repos/{owner}/{repo}/actions/runners'], cwd=REPO, text=True, capture_output=True)
        runners = json.loads(listed.stdout)['runners'] if listed.returncode == 0 else []
        if any(item['status'] != 'online' for item in runners if any(label['name'] == 'macOS' for label in item['labels'])):
            say('Warning: the Mac runner is offline and the candidate waits for it. Start it, or use GitHub\'s Macs:\n'
                '  gh variable set MACOS_RUNNER --body hosted')

    def merge_bump(self, title: str | None) -> None:
        """Bring this version to `main` through a pull request that only bumps it."""
        main = self.fetch_main()
        if self.version_at(main) == self.cargo:
            say(f'main already has {self.cargo}')
            notes = output('git', 'show', f'{main}:{CHANGELOG}')
            if not self.prerelease and date_changelog(notes + '\n', self.cargo).strip() != notes.strip():
                raise ReleaseError(f'{CHANGELOG} still says "{UNRELEASED}" for {self.cargo}. Fix it on main first.')
            return
        pulls = gh_json('pr', 'list', '--head', self.branch, '--base', 'main', '--state', 'open', '--json', 'number')
        number = pulls[0]['number'] if pulls else self.open_bump(main, title)
        commit = self.wait_for_pull_request(number)
        run('gh', 'pr', 'merge', number, '--squash', '--match-head-commit', commit)
        run('git', 'push', '--quiet', 'origin', '--delete', self.branch)
        if self.version_at(self.fetch_main()) != self.cargo:
            raise ReleaseError(f'main does not have {self.cargo} after merging #{number}.')

    def open_bump(self, main: str, title: str | None) -> int:
        if not title:
            raise ReleaseError('Give the release a short summary: --title "..."')
        self.checkout(main)
        run('git', 'reset', '--quiet', '--hard', main, cwd=self.tree)
        bump(self.tree, self.cargo)
        env = clean_env(PYTHONPATH=str(self.tree))
        run(sys.executable, 'scripts/generate_changelog.py', cwd=self.tree, env=env)
        run(sys.executable, 'scripts/check_packaging.py', cwd=self.tree, env=env)
        run('cargo', 'metadata', '--locked', '--format-version', '1', cwd=self.tree, env=env, stdout=subprocess.DEVNULL)
        changed = output('git', 'diff', '--name-only', cwd=self.tree).splitlines()
        run('scripts/parity/check_fixture_hygiene.sh', '--public', *changed, cwd=self.tree, env=env)
        subject = f'🦀 {self.tag}: {title}'
        run('git', 'commit', '--quiet', '--all', '-m', subject, cwd=self.tree)
        run('git', 'push', '--quiet', '--force', 'origin', f'HEAD:refs/heads/{self.branch}', cwd=self.tree)
        body = self.home / 'pull-request.md'
        body.write_text(self.release_notes() if not self.prerelease else f'Version bump for {self.pep440}.\n')
        url = output('gh', 'pr', 'create', '--base', 'main', '--head', self.branch, '--title', subject,
                     '--body-file', body)
        say(f'Opened {url}')
        return int(url.rstrip('/').rsplit('/', 1)[1])

    def wait_for_pull_request(self, number: int) -> str:
        """The head commit, once the summary of every workflow has passed."""
        needed = {(workflow, 'summary') for workflow in ('rust', 'pytest', 'docs')}
        say(f'Waiting for the checks of #{number}')
        while True:
            pull = gh_json('pr', 'view', number, '--json', 'state,mergeable,headRefOid,statusCheckRollup')
            if pull['state'] != 'OPEN':
                raise ReleaseError(f'#{number} is {pull["state"].lower()}. Run this command again.')
            if pull['mergeable'] == 'CONFLICTING':
                raise ReleaseError(f'#{number} conflicts with main. Close it, delete its branch and run this command again.')
            checks = [check for check in pull['statusCheckRollup'] if check.get('__typename') == 'CheckRun']
            failed = [check for check in checks if check['status'] == 'COMPLETED'
                      and check['conclusion'] not in ('SUCCESS', 'SKIPPED', 'NEUTRAL')]
            if failed:
                listed = '\n'.join(f'  {check["workflowName"]} / {check["name"]}: {check["detailsUrl"]}' for check in failed)
                raise ReleaseError(f'Checks of #{number} failed:\n{listed}\nRe-run or fix them, then run this command again.')
            if (checks and all(check['status'] == 'COMPLETED' for check in checks)
                    and needed <= {(check['workflowName'], check['name']) for check in checks}):
                return pull['headRefOid']
            time.sleep(POLL_SECONDS)

    def find_candidate(self) -> dict | None:
        """The newest finished or running candidate of this version, else the newest failed one."""
        failed = None
        for item in runs('release.yaml'):
            commit = item['head_sha']
            if (item['display_title'] != CANDIDATE_TITLE or not self.on_main(commit)
                    or self.version_at(commit) != self.cargo):
                continue
            if item['status'] != 'completed':
                return item
            if item['conclusion'] == 'success' and has_artifact(item['id'], 'release-candidate-manifest'):
                return item
            failed = failed or item
        return failed

    def ref_at(self, commit: str) -> str:
        """`main`, or a branch at the released commit when `main` has moved on."""
        if self.fetch_main() == commit:
            return 'main'
        run('git', 'push', '--quiet', '--force', 'origin', f'{commit}:refs/heads/{self.branch}')
        return self.branch

    def candidate(self, *, start: bool = True, fresh: bool = False) -> tuple[int, str]:
        """(run ID, commit) of the passed candidate that this release ships."""
        main = self.fetch_main()
        found = None if fresh else self.find_candidate()
        if found and found['conclusion'] == 'success':
            if found['head_sha'] != main:
                newer = output('git', 'rev-list', '--count', f'{found["head_sha"]}..{main}')
                say(f'Note: main has {newer} commits after the tested one. They are not in this release '
                    '(`prepare --fresh` tests and ships them).')
            return found['id'], found['head_sha']
        if not start:
            raise ReleaseError(f'{self.pep440} has no passed candidate. Run: scripts/release.py prepare {self.pep440}')
        if found and found['status'] != 'completed':
            number, commit = found['id'], found['head_sha']
        elif found and found['head_sha'] == main:
            number, commit = found['id'], main
            rerun(number, found['run_attempt'])
        else:
            number, commit = dispatch('release.yaml', 'main', main, CANDIDATE_TITLE), main
        wait_for_run(number, 'Release candidate', retry=True)
        return number, commit

    def docker_title(self, candidate: int, *, publish: bool) -> str:
        return f'{"Publish" if publish else "Test"} Docker images of candidate {candidate}'

    def docker_run(self, candidate: int, *, publish: bool) -> dict | None:
        """The newest run that passed or is still going, else the newest failed one."""
        title = self.docker_title(candidate, publish=publish)
        found = [item for item in runs('docker-build.yaml') if item['display_title'] == title]
        good = [item for item in found if item['status'] != 'completed' or item['conclusion'] == 'success']
        return next(iter(good or found), None)

    def start_docker(self, candidate: int, commit: str) -> int:
        """Build and test the images. Nothing reaches Docker Hub."""
        found = self.docker_run(candidate, publish=False)
        if found and (found['status'] != 'completed' or found['conclusion'] == 'success'):
            return found['id']
        return dispatch('docker-build.yaml', self.ref_at(commit), commit, self.docker_title(candidate, publish=False),
                        candidate_run_id=str(candidate), size_gate='enforce')

    def verify_download(self) -> None:
        """Check every downloaded byte against the sealed candidate with the released commit's own rules."""
        run(sys.executable, 'scripts/ci/release_gate.py', 'verify', '--artifacts', self.downloads,
            '--manifest', self.manifest, cwd=self.tree, env=clean_env())

    def select(self, candidate: int, commit: str) -> None:
        """Check out the tested commit and fetch the list of its files."""
        self.checkout(commit)
        shutil.rmtree(self.manifest.parent, ignore_errors=True)
        run('gh', 'run', 'download', candidate, '--name', 'release-candidate-manifest', '--dir', self.manifest.parent)
        self.selected.write_text(json.dumps({'candidate': candidate, 'commit': commit}))

    def selection(self) -> tuple[int, str] | None:
        """What `prepare` showed. `publish` must ship that, whatever ran since."""
        if not self.selected.exists():
            return None
        chosen = json.loads(self.selected.read_text())
        return chosen['candidate'], chosen['commit']

    def files(self) -> tuple[dict[str, str], dict[str, str]]:
        """SHA-256 of each package for PyPI and of each standalone binary, from the sealed list.

        The free-threaded wheel is experimental: never part of this command.
        """
        packages, binaries = {}, {}
        for name, sha256 in json.loads(self.manifest.read_text())['files'].items():
            folder, _, name = name.rpartition('/')
            if name.endswith(('.whl', '.tar.gz')) and 'cp314t' not in name:
                packages[name] = sha256
            elif folder.startswith('mrsm-') and name.startswith('mrsm-') and not name.endswith('.sha256'):
                binaries[name] = sha256
        return packages, binaries

    def collect(self, candidate: int, commit: str) -> None:
        """Download, verify and sort the packages."""
        self.notes.unlink(missing_ok=True)
        self.select(candidate, commit)
        for folder in (self.downloads, self.dist, self.binaries):
            shutil.rmtree(folder, ignore_errors=True)
            folder.mkdir()
        run('gh', 'run', 'download', candidate, '--pattern', 'wheels-*', '--pattern', 'mrsm-*', '--pattern', 'sdist',
            '--dir', self.downloads)
        self.verify_download()
        packages, binaries = self.files()
        for names, folder in ((packages, self.dist), (binaries, self.binaries)):
            for name in names:
                shutil.copy2(next(self.downloads.glob(f'*/{name}')), folder)
        for name in binaries:
            (self.binaries / name).chmod(0o755)  # GitHub's artifact archives drop the bit.
        (self.binaries / 'SHA256SUMS').write_text(''.join(f'{binaries[name]}  {name}\n' for name in sorted(binaries)))
        for wheel in self.dist.glob('*.whl'):
            single = self.home / 'one-wheel'
            shutil.rmtree(single, ignore_errors=True)
            single.mkdir()
            shutil.copy2(wheel, single)
            run(sys.executable, 'scripts/check_packaging.py', '--wheels', single, cwd=self.tree, env=clean_env(),
                stdout=subprocess.DEVNULL)
            shutil.rmtree(single)
        self.twine('check', *self.packages())
        self.notes.write_text(self.release_notes())

    def packages(self) -> list[Path]:
        """Wheels first: until the source package arrives, pip never compiles for a waiting platform."""
        return sorted(self.dist.iterdir(), key=lambda path: (path.suffix != '.whl', path.name))

    def collected(self) -> bool:
        """`collect` writes the notes last."""
        return self.notes.exists()

    def release_notes(self) -> str:
        """This version's part of the generated changelog, whose links work outside the website."""
        text = (self.tree / 'CHANGELOG.md').read_text()
        match = re.search(rf'^### {re.escape(self.cargo)}\n(.*?)(?=^#{{1,3}} |\Z)', text, re.S | re.M)
        if match is None:
            if self.prerelease:
                return (f'# {self.pep440}\n\nA prerelease for testing: `pip install --pre meerschaum=={self.pep440}`. '
                        'Linux x86_64 packages only; other platforms compile from source.\n')
            raise ReleaseError(f'CHANGELOG.md has no section for {self.cargo}.')
        body = re.sub(r'^####', '###', match.group(1).strip(), flags=re.M)
        if '### Installation' not in body:
            rust = tomllib.loads((self.tree / 'Cargo.toml').read_text())['workspace']['package']['rust-version']
            body += '\n\n' + INSTALLATION.format(rust=rust)
        return f'# {self.pep440}\n\n{body}\n'

    def twine(self, *args, env: dict | None = None) -> None:
        program = self.home / 'twine/bin/twine'
        if not program.exists():
            run(sys.executable, '-m', 'venv', self.home / 'twine')
            run(self.home / 'twine/bin/pip', 'install', '--quiet', '--disable-pip-version-check', 'twine')
        run(program, *args, env=env or clean_env())

    def docs_marker(self, commit: str) -> str:
        return f'{self.pep440} {commit}\n'

    def build_docs(self, commit: str) -> None:
        """The website and the API reference, from the released commit and its tested extension."""
        marker = self.tree / 'docs/site/version.txt'
        if marker.exists() and marker.read_text() == self.docs_marker(commit):
            return
        wheel = next(self.dist.glob('*manylinux*_x86_64.whl'))
        extension = 'meerschaum/_core/_native.abi3.so'
        with zipfile.ZipFile(wheel) as archive:
            (self.tree / extension).write_bytes(archive.read(extension))
        log = self.home / 'docs.log'
        say(f'Building the docs (log: {log})')
        with log.open('w') as stream:
            run('scripts/docs.sh', cwd=self.tree, stdout=stream, stderr=subprocess.STDOUT,
                env=clean_env(PYTHONPATH=str(self.tree), TMPDIR=str(self.home), PYTHON_BIN=sys.executable))
        marker.write_text(self.docs_marker(commit))

    def prepare(self, title: str | None, *, fresh: bool) -> None:
        self.preflight()
        self.merge_bump(title)
        candidate, commit = self.candidate(fresh=fresh)
        images = self.start_docker(candidate, commit)
        if not (self.collected() and self.selection() == (candidate, commit)):
            self.collect(candidate, commit)
        self.build_docs(commit)
        wait_for_run(images, 'Docker candidate', retry=True)

    # -------------------------------------------------------- what is published

    def missing_packages(self) -> set[str]:
        body = fetch(f'https://pypi.org/pypi/meerschaum/{self.pep440}/json')
        published = {item['filename']: item['digests']['sha256'] for item in json.loads(body)['urls']} if body else {}
        packages, _ = self.files()
        for name, sha256 in packages.items():
            if published.get(name, sha256) != sha256:
                raise ReleaseError(f'PyPI has a different {name}. A file name cannot be reused: release a new version.')
        return packages.keys() - published.keys()

    def missing_crates(self) -> list[str]:
        names = [name for name, package in member_manifests(self.tree).items() if package.get('publish') is not False]
        missing = []
        for name in names:
            body = fetch(f'https://index.crates.io/{name[:2]}/{name[2:4]}/{name}') or b''
            if self.cargo not in {json.loads(line)['vers'] for line in body.splitlines() if line}:
                missing.append(name)
        return missing

    def missing_assets(self) -> set[str] | None:
        """None when there is no GitHub release yet."""
        shown = subprocess.run(['gh', 'release', 'view', self.tag, '--json', 'assets,isDraft'], cwd=REPO, text=True,
                               capture_output=True)
        if shown.returncode:
            if 'not found' in shown.stderr:
                return None
            raise ReleaseError(shown.stderr.strip())
        shown = json.loads(shown.stdout)
        uploaded = {item['name'] for item in shown['assets'] if item['state'] == 'uploaded'}
        missing = {*self.files()[1], 'SHA256SUMS'} - uploaded
        # A draft is an upload that was interrupted: `edit` still has to publish it.
        return missing or ({'draft'} if shown['isDraft'] else set())

    def published(self, channel: str, candidate: int, commit: str) -> bool:
        """Read from the registry itself, never from a local record."""
        if channel == 'pypi':
            return not self.missing_packages()
        if channel == 'crates':
            return not self.missing_crates()
        if channel == 'github':
            return self.tagged_commit() == commit and self.missing_assets() == set()
        if channel == 'docker':
            found = self.docker_run(candidate, publish=True)
            return bool(found and found['conclusion'] == 'success')
        body = fetch(f'{SITE}/version.txt?{int(time.time())}')
        return body is not None and body.decode(errors='replace') == self.docs_marker(commit)

    # -------------------------------------------------------- publish

    def publish_pypi(self, candidate: int, commit: str) -> None:
        token = credentials('PYPI_TOKEN')['PYPI_TOKEN']
        missing = self.missing_packages()
        for path in (path for path in self.packages() if path.name in missing):
            self.twine('upload', '--non-interactive', '--disable-progress-bar', path,
                       env=clean_env(TWINE_USERNAME='__token__', TWINE_PASSWORD=token))

    def publish_crates(self, candidate: int, commit: str) -> None:
        missing = set(self.missing_crates())
        skip = [part for name in member_manifests(self.tree) if name not in missing for part in ('--exclude', name)]
        # The candidate's `crates` job has compiled these same packages.
        checked = json.loads(self.manifest.read_text())['checks'].get('crates')
        verify = ['--no-verify'] if checked == 'success' else []
        run('cargo', 'publish', '--workspace', *skip, '--locked', *verify, cwd=self.tree,
            env=clean_env(CARGO_REGISTRY_TOKEN=credentials('CRATES_IO_TOKEN')['CRATES_IO_TOKEN']))

    def publish_github(self, candidate: int, commit: str) -> None:
        tagged = self.tagged_commit()
        if tagged not in (None, commit):
            raise ReleaseError(f'{self.tag} is already at {tagged}, not at the tested {commit}.')
        if not tagged:
            # Push only this tag; a leftover local one must not decide the commit.
            run('git', 'tag', '--force', '-m', self.tag, self.tag, commit)
            run('git', 'push', 'origin', f'refs/tags/{self.tag}')
        kind = '--prerelease' if self.prerelease else '--latest'
        missing = self.missing_assets()
        if missing is None:
            run('gh', 'release', 'create', self.tag, kind, '--verify-tag', '--title', self.tag,
                '--notes-file', self.notes, *sorted(self.binaries.iterdir()))
            return
        if files := [path for path in sorted(self.binaries.iterdir()) if path.name in missing]:
            run('gh', 'release', 'upload', self.tag, '--clobber', *files)
        run('gh', 'release', 'edit', self.tag, '--draft=false', kind)

    def publish_docker(self, candidate: int, commit: str) -> int:
        """Start copying the tested images. The caller waits for the run."""
        found = self.docker_run(candidate, publish=True)
        if found and found['status'] != 'completed':
            return found['id']
        images = self.docker_run(candidate, publish=False)
        if not images or images['conclusion'] != 'success':
            raise ReleaseError(f'The Docker images have not passed. Run: scripts/release.py prepare {self.pep440}')
        return dispatch('docker-build.yaml', self.ref_at(commit), commit, self.docker_title(candidate, publish=True),
                        publish='true', candidate_run_id=str(candidate), image_run_id=str(images['id']),
                        size_gate='enforce')

    def publish_docs(self, candidate: int, commit: str) -> None:
        self.build_docs(commit)
        settings = credentials('MRSM_DOCS_SSH', 'MRSM_DOCS_DIR')
        # Unpack beside the live folders and swap, so an interrupted upload changes nothing.
        remote = (f'set -e; cd {shlex.quote(settings["MRSM_DOCS_DIR"])}; rm -rf .incoming; mkdir .incoming; '
                  'tar -xzf - -C .incoming; for d in site pdoc; do rm -rf $d.old; '
                  'if [ -d $d ]; then mv $d $d.old; fi; mv .incoming/$d $d; done; rm -rf site.old pdoc.old .incoming')
        archive = self.home / 'docs.tar.gz'
        run('tar', '-C', self.tree / 'docs', '-czf', archive, 'site', 'pdoc')
        with archive.open('rb') as stream:
            run('ssh', *shlex.split(settings['MRSM_DOCS_SSH']), remote, stdin=stream)
        archive.unlink()

    def plan(self, channels: list[str], candidate: int, commit: str) -> list[str]:
        """Print exactly what publishing would do. Returns the channels that are left."""
        title = output('git', 'log', '-1', '--format=%s', commit)
        say(f'\nRelease {self.pep440}\n  commit     {commit} {title}\n  candidate  run {candidate}, every check passed')
        for name in sorted(name for names in self.files() for name in names):
            say(f'  file       {name}')
        left = [channel for channel in channels if not self.published(channel, candidate, commit)]
        say('')
        for channel in channels:
            detail = CHANNELS[channel]
            if channel == 'docker':
                detail += ' (version tags only)' if self.prerelease else ' and move latest, full, slim and the other shared tags'
            say(f'  {"[ ]" if channel in left else "[x]"} {channel:7} {detail}')
        say('')
        return left

    def publish(self, channels: list[str], candidate: int, commit: str) -> None:
        left = [channel for channel in CHANNELS if channel in channels
                and not self.published(channel, candidate, commit)]
        images = None
        for channel in left:
            say(f'\n==> {channel}: {CHANNELS[channel]}')
            started = getattr(self, f'publish_{channel}')(candidate, commit)
            if channel == 'docker':
                images = started
        if images:
            wait_for_run(images, 'Docker publication', retry=False)
        self.confirm(channels, candidate, commit)

    def confirm(self, channels: list[str], candidate: int, commit: str) -> None:
        """Read everything back. Registries can take a minute to show an upload."""
        left = channels
        for attempt in range(10):
            left = [channel for channel in left if not self.published(channel, candidate, commit)]
            if not left:
                break
            time.sleep(POLL_SECONDS)
        if left:
            raise ReleaseError(f'Not visible yet: {", ".join(left)}. Run the same command again to finish them.')
        if 'pypi' in channels:
            self.check_install()
        say(f'\nPublished and read back: {", ".join(channels)}')

    def check_install(self) -> None:
        folder = self.home / 'install-check'
        shutil.rmtree(folder, ignore_errors=True)
        run(sys.executable, '-m', 'venv', folder)
        (folder / 'root').mkdir()
        (folder / 'plugins').mkdir()
        run(folder / 'bin/pip', 'install', '--quiet', '--no-cache-dir', '--disable-pip-version-check',
            '--only-binary', ':all:', f'meerschaum=={self.pep440}')
        shown = output(folder / 'bin/mrsm', '--version', cwd=folder, env=clean_env(
            MRSM_ROOT_DIR=str(folder / 'root'), MRSM_PLUGINS_DIR=str(folder / 'plugins')))
        if self.pep440 not in shown:
            raise ReleaseError(f'pip installed a package that reports {shown!r}.')
        shutil.rmtree(folder)
        say(f'pip install meerschaum=={self.pep440} works')

    def clean(self) -> None:
        """Remove this release's checkout, files and branch. Published things stay."""
        if self.tree.exists():
            run('git', 'worktree', 'remove', '--force', self.tree)
        shutil.rmtree(self.home, ignore_errors=True)
        Path(f'{self.home}.lock').unlink(missing_ok=True)
        if output('git', 'ls-remote', 'origin', f'refs/heads/{self.branch}'):
            run('git', 'push', '--quiet', 'origin', '--delete', self.branch)


# ------------------------------------------------------------------ command line

def channel_list(text: str) -> list[str]:
    names = [name.strip() for name in text.split(',') if name.strip()]
    if not names or (unknown := set(names) - set(CHANNELS)):
        raise argparse.ArgumentTypeError(f'choose from {",".join(CHANNELS)}' if not names
                                         else f'unknown: {", ".join(sorted(unknown))}; choose from {",".join(CHANNELS)}')
    return [name for name in CHANNELS if name in names]


def approved(release: Release, left: list[str], *, ask: Callable[[str], str] = input) -> bool:
    """A person types the version. Nothing else counts, least of all Enter."""
    return ask(f'Publishing cannot be undone. Type {release.pep440} to publish {", ".join(left)}: ').strip() == release.pep440


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest='command', required=True)
    prepare = commands.add_parser('prepare', help='do everything up to publishing, then stop')
    prepare.add_argument('--title', help='a short summary for the version commit')
    prepare.add_argument('--fresh', action='store_true', help='test the newest main again instead of an existing candidate')
    publish = commands.add_parser('publish', help='publish a prepared release; agents need the maintainer\'s approval '
                                                  'of each channel first')
    publish.add_argument('--channels', type=channel_list, required=True, help=f'comma-separated: {",".join(CHANNELS)}')
    commands.add_parser('status', help='show what is published')
    commands.add_parser('clean', help='remove the local files and the release branch')
    for command in commands.choices.values():
        command.add_argument('version', help='for example 5.3.1 or 5.4.0rc1')
    args = parser.parse_args(argv)
    try:
        release = Release(args.version)
        release.home.parent.mkdir(parents=True, exist_ok=True)
        with Path(f'{release.home}.lock').open('w') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise ReleaseError(f'Another release.py is working on {release.pep440}.') from error
            return execute(release, args)
    except ReleaseError as error:
        print(f'\nrelease: {error}', file=sys.stderr)
    except subprocess.CalledProcessError as error:
        print(f'\nrelease: `{Path(str(error.cmd[0])).name}` failed (exit {error.returncode}). '
              'Run the same command again to continue.', file=sys.stderr)
    except KeyboardInterrupt:
        print('\nrelease: stopped. Run the same command again to continue.', file=sys.stderr)
    return 1


def execute(release: Release, args: argparse.Namespace) -> int:
    if args.command == 'clean':
        release.clean()
        return 0
    if args.command == 'prepare':
        release.prepare(args.title, fresh=args.fresh)
    candidate, commit = release.selection() or release.candidate(start=False)
    if args.command == 'status':
        release.select(candidate, commit)
    elif not release.collected():
        release.collect(candidate, commit)
    else:
        release.checkout(commit)
        release.verify_download()
    channels = getattr(args, 'channels', None) or list(CHANNELS)
    left = release.plan(channels, candidate, commit)
    if args.command == 'status' or not left:
        return 0
    if sys.stdin.isatty():
        if not approved(release, left):
            say('Nothing was published.')
            return 0
    elif args.command == 'prepare':
        say(f'Nothing is published. After approval:\n  python3 scripts/release.py publish {release.pep440} '
            f'--channels {",".join(left)}')
        return 0
    release.publish(channels, candidate, commit)
    if channels == list(CHANNELS):
        release.clean()
    else:
        say(f'When everything is published: python3 scripts/release.py clean {release.pep440}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
