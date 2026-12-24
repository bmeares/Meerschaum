---
name: release
description: Meerschaum release process. Two sections - 5.x (cut from main with scripts/release.py - version bump, release candidate, approval, then PyPI, crates.io, tag and GitHub release, Docker, docs) and v4.x (dev to main PR, build.sh, twine). Use when cutting or staging a Meerschaum release or preparing a release commit.
---

# Meerschaum 5.x release process (cut from `main`)

`scripts/release.py` does the whole release. It stops before anything is published.

```bash
python3 scripts/release.py prepare 5.3.1 --title "Fix the thing"      # an hour or more, publishes nothing
python3 scripts/release.py publish 5.3.1 --channels pypi,crates,github,docker,docs
python3 scripts/release.py status 5.3.1                               # what is published
python3 scripts/release.py clean 5.3.1                                # remove local files and the release branch
```

## Approval

**Publish only what the maintainer approved for this release.** Each approval covers one version and the
channels it names. An agent's steps:

1. Ask before `prepare`: it pushes a branch, opens a PR and merges the version bump into `main`.
2. Run `prepare` in the background (it can take two hours) and show the maintainer the plan it prints.
3. Ask once, with the full list: PyPI, crates.io, tag and GitHub release, Docker Hub (a final release also
   moves `latest`, `full`, `slim` and the other shared tags), the website. Upgrading a running host is
   never part of `publish`; list it separately.
4. Run `publish` with exactly the approved channels.

On a terminal the script asks a person to type the version instead. Never type it, or feed it, for them.

## Before `prepare`

- Merge every change through its own PR first. The release PR holds only the version bump, so its checks take minutes.
- Write the notes on `main` in `docs/zensical/changelog/v5.md`, following `.claude/skills/docs/SKILL.md`. Collect them
  under one section marked `Not released yet.`; `prepare` renames that section to the version it releases,
  because a release ships everything on `main`. For a prerelease the section stays unreleased.
- Look at the newest `macos` run on `main`: a compile error there would fail the candidate.
- Versions use the Python spelling: `5.3.1`, `5.4.0rc1`. The script writes Cargo's `5.4.0-rc.1` itself.

## What it does

| Step | Detail |
|---|---|
| Version | `Cargo.toml` with its `=` pins, `Cargo.lock` (workspace entries only), `_version.py`, the PyPI classifier, the changelog. One commit, one PR, merged when its checks pass. Skipped when `main` already has the version |
| Candidate | `release.yaml` on the merged commit: every wheel and binary, all Rust and Python suites, docs, the isolated-member gate, and `crates` (compiles each crate from its packaged source). A failure gets one automatic repeat of its failed jobs |
| Docker candidate | `docker-build.yaml` on that candidate: builds, smokes and size gates, staged on GHCR |
| Collect | Downloads the packages and checks every byte against the sealed manifest, `twine check`, builds the website and API reference from the tested commit and wheel |
| Publish | PyPI, crates.io, the tag and GitHub release with the binaries and `SHA256SUMS`, the tested Docker digests, the website. Then reads each one back and installs the wheel in a clean venv |

Every step reads its state from git, GitHub and the registries, so **after any failure run the same command again**.
`publish` ships the candidate that `prepare` showed, even if a newer one exists. Files are in
`~/.cache/mrsm-release/<version>/` (`notes.md` is the text of the GitHub release and can be edited before publishing).

A fix that lands on `main` after a failed candidate starts a new one by itself. To replace a candidate that
passed, use `prepare --fresh`.

**Platforms.** `scripts/ci/release_matrix.py` decides. A final has six wheels (Linux glibc and musl on x86_64 and arm64,
macOS arm64, Windows x86_64), the source package and four binaries. A prerelease has Linux x86_64 only, and never
moves Docker's shared tags or GitHub's "latest".

## Local settings (`.env`)

Credentials and host-specific values never appear in this skill or in any tracked file. They live in the
gitignored `.env` of the main checkout. Never print, `cat`, copy or commit it; check a variable with
`[ -n "$NAME" ] && echo set`. Ask the maintainer to add a missing one.

| Variable | Used for | Meaning |
|---|---|---|
| `PYPI_TOKEN` | PyPI, v4 §5 | PyPI API token |
| `CRATES_IO_TOKEN` | crates.io | crates.io API token |
| `DOCKER_USERNAME` | v4 §7 | the Docker Hub account that pushes `bmeares/meerschaum` (5.x publishes with the repository's secrets) |
| `MRSM_DOCS_SSH` | docs, v4 §7 | the `ssh` arguments that reach the host serving the docs site (`-p <port> <user>@<host>`) |
| `MRSM_DOCS_DIR` | docs, v4 §7 | the directory on that host holding the built `site/` and `pdoc/` that nginx serves (absolute, or relative to the login directory). It is not a checkout |
| `MRSM_RUNNER_DIR` | v4 §4 | the directory of the self-hosted GitHub Actions runner |

`prepare` also needs `gh` signed in, `cargo`, and `pdoc` for the Python that runs it.

## When something goes wrong

- **A published version cannot be replaced.** PyPI never accepts a file name twice and crates.io can only yank
  (`cargo yank --version <v> <crate>`). Fix it on `main` and release the next version.
- **crates.io stopped halfway:** run `publish` again. It skips the crates that arrived. `crates/README.md`
  "Publishing" lists the order for doing it by hand.
- **A staged Docker digest is missing or a candidate expired** (90 days): `prepare --fresh` if nothing is published yet;
  otherwise dispatch `docker-build.yaml` with `candidate_run_id` again, then `publish --channels docker`.
- **The Mac runner is offline:** the candidate waits for it. `gh variable set MACOS_RUNNER --body hosted` uses GitHub's
  Macs for new runs.
- **Never build or run Docker images on the docs host**, and never prune the shared Docker daemon of the CI host.
- **No local Cargo builds or shared-service tests while CI runs on the same host.** `prepare` compiles nothing locally.
- How the workflows, the sealed manifest and the Docker promotion work: `docs/design/v5-build.md`.
- The experimental free-threaded `cp314t` wheel is not part of the command. Build it with
  `gh workflow run release.yaml --ref main -f experimental=true` if the maintainer asks for it.

---

# Meerschaum 4.x release process (legacy: v4.x releases from `dev` to `main`)

**This section is for 4.x releases only.** 5.x uses the section above (cut from `main`, CI-built wheels,
crates.io): do not use `scripts/build.sh` + `twine upload dist/*` for 5.x (it builds one local
`linux_x86_64` wheel that PyPI rejects).

Follow these steps in order. The finished state: version bumped in `meerschaum/config/_version.py`, PR merged into `main` with CI passing, git tag pushed, GitHub release created, package on PyPI, Docker images on DockerHub, docs rebuilt on prod.

## 1. Bump version

Edit `meerschaum/config/_version.py` (`__version__ = "X.Y.Z"`).

## 2. Update the changelog

Edit `docs/zensical/news/changelog.md` (the source of truth — root `CHANGELOG.md` is generated from it by `scripts/docs.sh`, which `scripts/build.sh` calls). Follow the existing style exactly:

- New `### vX.Y.Z` heading under the current release-cycle `##` section, above the previous version.
- One bullet per change: `- **Bolded title ending with a period.**` followed by **two trailing spaces** (markdown line break), then an indented explanation paragraph on the next line.
- Code blocks and examples are fine inside a bullet's explanation (indented to match).

Do NOT hand-edit root `CHANGELOG.md`; it's overwritten by the build.

## 3. Stage the release branch and PR

`dev` is recreated fresh from `main` for each release:

```bash
git checkout main && git pull
git branch -D dev
git checkout -b dev
# ...commit release changes (version bump, changelog, fixes)...
```

Before the final commit, run `./scripts/build.sh` — it may update `requirements/*.txt` and regenerate `CHANGELOG.md`; commit those too.

Push and open a PR from `dev` to `main`:

- **Title:** relevant gitmoji + version + short summary, e.g. `🐛 v3.4.6 Derive venvs path from root when MRSM_VENVS_DIR is unset`.
- **Body:** the changelog notes for this version verbatim, except the version heading uses one `#` instead of `###`.

## 4. CI

The PR triggers `.github/workflows/pytest.yaml` on a self-hosted runner (`$MRSM_RUNNER_DIR/run.sh`, from `.env`). It runs `./scripts/test.sh db` with `MRSM_TEST_FLAVORS=all` against the databases in `tests/docker-compose.yaml`.

If tests fail unexpectedly (stale DB state), reset the test databases:

```bash
cd tests/
docker compose down -v
docker compose up -d
```

Never run two test.sh invocations concurrently (shared `test_root` + API port 8989).

## 5. Merge, build, publish to PyPI

Once CI is green, mark the PR ready (release PRs often start as drafts) and merge:

```bash
gh pr ready <number>
gh pr merge <number> --squash
git checkout main && git pull
./scripts/build.sh          # cleans, builds docs, regenerates requirements, builds wheel + sdist into dist/
```

Publish (token in `.env` as `PYPI_TOKEN`):

```bash
set -a; source .env; set +a
TWINE_USERNAME=__token__ TWINE_PASSWORD="$PYPI_TOKEN" twine upload dist/*
```

## 6. Tag and GitHub release

```bash
git tag -m "vX.Y.Z" vX.Y.Z   # -m required: git config forces annotated tags
git push origin main --tags
```

Create a GitHub release for the tag (`gh release create vX.Y.Z --title "<same as PR title>" --notes-file <notes>`). The release description = the PR body = the changelog notes, with the version heading demoted to a single `#`.

## 7. Docker images and docs

Docker images are built and pushed from the build host (logged in to Docker Hub with a personal access token,
see the 5.x section), not from the docs host: `./scripts/docker/buildx.sh --push` from a checkout of the release tag.

The docs host keeps only the built `site/` and `pdoc/`: build the docs locally (`./scripts/build.sh` calls
`docs.sh`) and upload them with:

```bash
set -a; source .env; set +a
tar -C docs -czf - site pdoc | ssh $MRSM_DOCS_SSH "set -e; cd '$MRSM_DOCS_DIR'; rm -rf .incoming; mkdir .incoming; tar -xzf - -C .incoming; for d in site pdoc; do rm -rf \$d.old; if [ -d \$d ]; then mv \$d \$d.old; fi; mv .incoming/\$d \$d; done; rm -rf site.old pdoc.old .incoming"
```

Optionally run `./scripts/setup.sh` locally to ensure latest dev packages before building.

## Checklist

- [ ] `meerschaum/config/_version.py` bumped
- [ ] `docs/zensical/news/changelog.md` updated (style matched)
- [ ] `./scripts/build.sh` run before final commit (requirements + CHANGELOG.md regenerated)
- [ ] PR `dev` → `main`, gitmoji title, changelog-verbatim body, CI green, merged
- [ ] Wheel/sdist built from `main` and uploaded to PyPI via twine
- [ ] `vX.Y.Z` tag pushed; GitHub release created with same notes
- [ ] Docker images built and pushed from the build host
- [ ] Docs rebuilt on the docs host
