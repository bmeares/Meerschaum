---
name: release
description: Meerschaum release process. Two sections - 5.x (the Rust/maturin train cut from main - version bump across Cargo and Python, CI wheels for the exact commit, sdist, PyPI, crates.io workspace publish, Docker, tag and GitHub pre-release) and v4.x (dev to main PR, build.sh, twine). Use when cutting or staging a Meerschaum release or preparing a release commit.
---

# Meerschaum 5.x release process (cut from `main`)

**Nothing in this section publishes by itself, and nothing may be published without the user's explicit
authorization for that exact step** (PyPI, crates.io, DockerHub, a pushed git tag, a GitHub release). Steps
that publish are marked **[needs explicit user authorization]**; DockerHub is always a separate
authorization. Agents stage and verify; the maintainer (or an agent the maintainer tells to) runs the
marked steps.

## Local settings (`.env`)

Credentials and host-specific values never appear in this skill or in any tracked file. They live in the
repository's gitignored `.env`, which the steps below load with `set -a; source .env; set +a`. Never print,
`cat`, copy or commit it; check that a variable is set with `[ -n "$NAME" ] && echo set`. Ask the
maintainer to add a missing one.

| Variable | Used in | Meaning |
|---|---|---|
| `PYPI_TOKEN` | 5.4, v4 §5 | PyPI API token |
| `CRATES_IO_TOKEN` | 5.5 | crates.io API token (`cargo login` reads it from stdin) |
| `DOCKER_USERNAME` | 5.7, v4 §7 | the Docker Hub account that pushes `bmeares/meerschaum` |
| `MRSM_DOCS_SSH` | 5.8, v4 §7 | the `ssh` arguments that reach the host serving the docs site (`-p <port> <user>@<host>`) |
| `MRSM_DOCS_DIR` | 5.8, v4 §7 | the directory on that host holding the built `site/` and `pdoc/` that nginx serves (absolute, or relative to the login directory). It is not a checkout |
| `MRSM_RUNNER_DIR` | v4 §4 | the directory of the self-hosted GitHub Actions runner |

State at the end of an rc: one commit on `main`
carrying the bumped versions; that commit's CI green; a fresh artifact directory holding the wheels built by CI for that
commit plus the sdist; the packages on PyPI and crates.io; the annotated tag `v5.0.0rc1` and a GitHub
pre-release. Tag spelling: `v<PEP 440 version>`, i.e. `v5.0.0rc1`, `v5.0.0` (the `v5*` tag trigger of
`release.yaml` verifies the sealed candidate without rebuilding or publishing).

Versions have two spellings that must agree (`scripts/check_packaging.py` enforces it): Cargo
`5.0.0-rc.1` (use the dot form; Cargo sorts `rc.10` after `rc.2` but `rc10` before `rc2`) and PEP 440
`5.0.0rc1`. A final is `5.0.0` in both. Pre-release installs need `pip install --pre meerschaum` (or
`meerschaum==5.0.0rc1`) and `cargo install meerschaum --locked --version 5.0.0-rc.1` (cargo never picks a
pre-release without the explicit version). `rc2` is `5.0.0-rc.2` / `5.0.0rc2`.

**Platform policy: prereleases publish Linux x86_64 artifacts only.**
This applies to Docker (`linux/amd64`), Python wheels (glibc and musl, plus experimental cp314t if
its checks pass), and the standalone CLI binary (`x86_64-unknown-linux-gnu`). The sdist and all
15 crates.io packages remain platform independent. Final releases retain the complete platform
matrix below. `scripts/ci/release_matrix.py` reads the Cargo version for both workflows, including
manual dispatches; do not manually re-enable other prerelease architectures.

Final-release wheel platforms (`.github/workflows/wheels.yaml`, GitHub-hosted runners only): Linux x86_64 and
Linux arm64 (`manylinux_2_28`, native `ubuntu-24.04-arm`), the same two for musl libc (`musllinux_1_2`, built
in the `rust-musl-cross` containers on `ubuntu-latest`, the aarch64 one smoke-tested natively on
`ubuntu-24.04-arm` in an Alpine container), macOS arm64, Windows x86_64, all one
`cp311-abi3` wheel per platform, plus one experimental free-threaded `cp314t` Linux x86_64 wheel and the
sdist. Standalone `mrsm` binaries (the `cargo install meerschaum` program) are built for four targets
(`x86_64-unknown-linux-gnu` and `aarch64-unknown-linux-gnu` in `manylinux_2_28` containers, so the glibc floor is 2.28;
`aarch64-apple-darwin`; `x86_64-pc-windows-msvc`) as GitHub release assets, not on PyPI.
**Not built:** macOS x86_64 (dropped after 5.3.0), Windows arm64, Linux arm64 free-threaded, musl standalone binaries. Docker images build
natively per architecture on GitHub-hosted runners (`ubuntu-24.04`, `ubuntu-24.04-arm`) with a GHCR
build cache; `buildx.sh --merge` joins the selected platforms (5.7).

## 5.1 Prepare the release commit

Prepare the release on a branch (`release/<version>`, or the feature branch of a pre-release) that
reaches `main` through a reviewed PR; do not commit or tag as an agent unless the maintainer says so.

```bash
export PATH="$HOME/.cargo/bin:$PATH" CARGO_INCREMENTAL=0
OLD_CARGO=5.1.1      OLD_PEP=5.1.1          # the current values (Cargo.toml / _version.py)
NEW_CARGO=5.1.2      NEW_PEP=5.1.2          # a pre-release: 5.2.0-rc.1 and 5.2.0rc1
```

1. **Bump the version everywhere it is a literal** (the Cargo workspace version is the single source of
   truth; the internal `=` pins must equal it):

   ```bash
   sed -i "s/$OLD_CARGO/$NEW_CARGO/g" Cargo.toml        # [workspace.package] + the 14 `=` pins
   sed -i "s/$OLD_PEP/$NEW_PEP/g" meerschaum/config/_version.py
   cargo update --workspace                              # Cargo.lock: only the 16 workspace entries change
   git diff --stat Cargo.lock                            # expect exactly the 16 `version =` lines
   ```

   Then list the remaining literals and fix the ones that are not history (a manifest fixture's
   `meerschaum_version`, the example plugins, prose that states the current version):

   ```bash
   git grep -nF -e "$OLD_CARGO" -e "$OLD_PEP" -- . \
     ':!scripts/bench/results' ':!CHANGELOG.md' ':!docs/zensical/changelog' ':!Cargo.lock' \
     ':!scripts/check_packaging.py' ':!crates/meerschaum-py/src/build_info.rs' ':!docs/design/v5.0.0.md' \
     ':!.agents' ':!.claude'
   ```

   Expect `"meerschaum_version"` literals in native example and test plugins, and prose that states the
   current version. `build_info.rs` and `check_packaging.py` only use the strings as examples and test
   vectors; leave them. Historical benchmark results keep the version they were measured with.
2. **PyPI classifier.** `pyproject.toml` carries `Development Status :: 4 - Beta` for the pre-releases of a
   new minor version and `Development Status :: 5 - Production/Stable` for finals and patch releases. Also re-read `requires-python` (`>=3.11`), the `Programming Language :: Python :: 3.x`
   classifiers (3.11 to 3.15; the smoke matrix covers 3.11 and 3.14), and `license = "Apache-2.0"` with
   `license-files` (PEP 639; `twine check` validates it).
3. **Changelog.** Edit `docs/zensical/changelog/v5.md` (source of truth) following `.claude/skills/docs/SKILL.md`: brief 1–2 sentence bullets with bold lead-ins, short code/CLI examples where helpful, concise upgrade callouts, and links to reference pages instead of long prose walls. Collapse older minor series under `<details markdown="1">`. Then run `python3 scripts/generate_changelog.py` (or `./scripts/docs.sh`) and commit the regenerated root `CHANGELOG.md`.
4. **Local checks.**

   ```bash
   python3 scripts/check_packaging.py          # versions, console scripts, extras, lockstep pins, crates.io metadata
   scripts/rust/ci.sh doc                     # public Rust docs must pass before freezing the candidate
   scripts/rust/ci.sh package                   # cargo package --workspace --no-verify + size/content checks
   scripts/parity/check_fixture_hygiene.sh      # fixture directories
   scripts/parity/check_fixture_hygiene.sh --public   # every tracked file, Markdown and Python included
   ```

   `scripts/rust/ci.sh publish-dry-run` builds every tarball against crates.io (no `[patch]`, plain sqlx)
   and mutates the shared `target/` and `$CARGO_HOME`: run it yourself when nothing else is building (tens
   of minutes), after `package`. It is the only check that the published crates compile against the
   released sqlx, so do it before step 5.5.
5. Commit (`🦀 v5.1.2: ...`) and push the branch: **[needs explicit user authorization to push]**. Open the PR
   to `main` (gitmoji title, changelog-verbatim body); after review and green CI, merge it and run 5.2 on the
   merged commit. Keep fixes in ordinary PRs: a PR with only the version bump, changelog and docs runs
   the packaging and docs checks, not the Rust and Python suites, which the candidate runs in full.
   A PR also runs the isolated-member workflow gate (`pytest / isolated-gate`) when it touches what the
   gate covers, and `cargo check` for macOS (workflow `macos`) when it touches Rust code. Nothing waits
   for the macOS check, so look at it before merging: *failed* is a compile error that would fail the
   candidate; *cancelled* means that no Mac was free, so check that the Mac is online before 5.2.

## 5.2 CI on the release commit

Dispatch the single release candidate workflow on the exact branch commit:

```bash
SHA=$(git rev-parse HEAD)
git push origin main && gh workflow run release.yaml --ref main   # dispatch immediately after the push
# Optional: add -f experimental=true for the separately gated Linux cp314t wheel.
gh run list --workflow release.yaml --limit 3 --json databaseId,status,conclusion,headSha
```

Do not cancel the push/PR checks of this commit for runner capacity: their hosted `changes` job
sees the running candidate, waits for it (up to 2 hours) and then reuses it (no self-hosted time), so
they finish green right after the candidate. They look for it for 45 seconds after the push. Only a
run that had already started its ordinary checks before the dispatch existed needs `gh run cancel` +
`gh run rerun`. If the candidate fails, the push still takes over the jobs that the merged PR's run
passed on the identical tree. A push run superseded by its PR run
(shared concurrency group) can be re-run any time after the candidate; it reuses it in a minute.

For a final release use `--ref main` after its reviewed PR merge. The candidate runs reusable
`wheels.yaml`, full `rust.yaml`, full `pytest.yaml` against the already-built release wheel/CLI,
strict `docs.yaml`, and `isolated-gate.yaml` (the isolated-member workflow gate on that wheel/CLI;
its `isolated-gate-<attempt>` artifact holds each named step's result and synthetic screenshots). Its gate verifies every required platform and writes
`release-candidate-manifest`; no publishing occurs. Require exact `headSha == $SHA`, success,
and the candidate manifest. A successful verify-only run without that manifest is not a gate.

The console browser suite is required in the core lane for releases and nightly runs; missing
Playwright, Chromium or the verified native console fixture fails these runs. The fixture is
built once with the existing CLI producer and is separate from shipping artifacts. Ordinary
PRs keep the faster API-host coverage and do not build the fixture.
Python backend lanes have isolated roots, projects, volumes and ports, a shared 16-worker budget,
and a disjoint/exhaustive collection proof. Their artifacts retain collection/ownership evidence.
Artifact consumers check actual commit/tree, target/profile and every payload digest. PRs keep
synthetic merge validation. The release tests do not compile another optimized extension/CLI.
No local Cargo or shared-service tests while self-hosted CI is active.

Ordinary pushes/PRs run the fast policy; nightly runs and this release call retain full coverage.
Individual workflow dispatches are useful for diagnosis but do not replace the sealed full gate.

To rehearse artifact verification without building or tagging:

```bash
gh workflow run release.yaml --ref main -f candidate_run_id=RUN_ID
```

A pushed `v5*` tag only verifies the successful unexpired candidate for that exact commit and
matching version. `wheels.yaml` and `rust.yaml` no longer rebuild on a tag. No workflow publishes
PyPI/crates.io/GitHub releases; Docker still requires its explicit publish input and authorization.

### Option, not yet tried: test the release branch, then fast-forward `main`

The flow above tests the merged commit, so the candidate starts only after the merge. The candidate can
instead run on the release branch's commit, and `main` then moves to that same commit. Commit and tree
stay identical, so no provenance check changes. **Nobody has run this yet**: it was only read through in
the code. Try it first on a release where falling back to the flow above is acceptable. Each push and
dispatch needs the same authorization as above; the last push updates `main` directly, so name it when
you ask.

```bash
git fetch origin && git rebase origin/main          # exactly one release commit on top of main
git push origin HEAD:release/5.3.1                  # open the PR from this branch
SHA=$(git rev-parse HEAD)
gh workflow run release.yaml --ref release/5.3.1    # right after the push: the PR's checks wait for it and reuse it
# When the candidate is green (RUN is its run id, its headSha must equal $SHA):
gh workflow run docker-build.yaml --ref release/5.3.1 -f candidate_run_id=RUN -f size_gate=enforce
git push origin "$SHA:refs/heads/main"              # refused unless it is a fast-forward
```

- **Do not use the PR's merge button.** Squash and rebase merges create another commit, and the artifacts
  belong to `$SHA`. GitHub marks the PR as merged when `$SHA` reaches `main`. After an accidental
  squash merge, use the flow above: dispatch the candidate on `main`.
- **If `main` moved, the last push is refused.** Never force it: rebase, push the branch and run a new
  candidate.
- `main` has no branch protection that checks the run, so confirm the PR's review, the candidate's
  success and its `headSha` yourself before the last push.
- The checks of the push to `main` find the finished candidate by its commit and reuse it. Tagging and
  publishing continue as in 5.3 and later.

## 5.3 Collect the artifacts of that exact commit

Use a fresh directory (never the repository's `dist/`, which can hold older files):

```bash
RUN=<the full release candidate run id>   # gh run list --workflow release.yaml --limit 3
gh run view "$RUN" --json headSha,conclusion          # headSha must equal $SHA, conclusion success
REL=$(mktemp -d "$HOME/.cache/mrsm-release-5.0.0rc1.XXXX"); mkdir "$REL/dl" "$REL/dist"
gh run download "$RUN" --pattern 'wheels-*' --pattern 'mrsm-*' --pattern sdist --pattern release-candidate-manifest --dir "$REL/dl"
find "$REL/dl" -name '*.whl' -o -name '*.tar.gz' | grep -v cp314t | xargs -I{} cp {} "$REL/dist/"
ls -l "$REL/dist"
```

For a prerelease, expect two abi3 wheels (`manylinux_2_28_x86_64`, `musllinux_1_2_x86_64`)
and the sdist: three files, or four with a passing experimental cp314t wheel. Expect only the
`x86_64-unknown-linux-gnu` standalone binary and its checksum.

For a final release, expect: `meerschaum-<ver>-cp311-abi3-manylinux_2_28_x86_64.whl`, `...manylinux_2_28_aarch64.whl`,
`...musllinux_1_2_x86_64.whl`, `...musllinux_1_2_aarch64.whl`, `...macosx_*_arm64.whl`,
`...win_amd64.whl` and `meerschaum-<ver>.tar.gz` (seven files).

The standalone binaries are in the same download (`mrsm-<ver>-<target>[.exe]` in `$REL/dl/mrsm-<ver>-<target>/`,
with a `.sha256` each). They are release assets of the GitHub pre-release (5.6), never uploaded to PyPI.
The artifact zip drops the executable bit:

```bash
mkdir "$REL/bin"; cp "$REL"/dl/mrsm-*/mrsm-* "$REL/bin/"
(cd "$REL/bin" && find . -maxdepth 1 -type f ! -name '*.sha256' -exec chmod +x {} + && cat *.sha256 > SHA256SUMS && sha256sum -c SHA256SUMS)
ls -l "$REL/bin"       # rc: 1 binary + checksum; final: 4 binaries + checksums; SHA256SUMS
```

**The free-threaded `cp314t` wheel** (`wheels-ubuntu-latest-cp314t`) is uploaded only if both its `build`
entry and `smoke (free-threaded, py3.14t)` passed on this commit; both are `continue-on-error`, so check
the jobs, not the workflow conclusion:

```bash
gh run view "$RUN" --json jobs -q '.jobs[] | select(.name | test("cp314t|free-threaded")) | [.name, .conclusion] | @tsv'
```

If both say `success`, `cp $REL/dl/wheels-ubuntu-latest-cp314t/*.whl $REL/dist/`; otherwise leave it out
and say so in the release notes.

Then verify the set:

```bash
python3 scripts/check_packaging.py                    # run from the checkout at $SHA
for w in "$REL"/dist/meerschaum-*.whl; do d=$(mktemp -d "$REL/one.XXXX"); cp "$w" "$d/" \
  && python3 scripts/check_packaging.py --wheels "$d" || break; done        # the checker wants exactly one wheel per directory
python3 -m venv "$REL/tw" && "$REL/tw/bin/pip" install -U twine && "$REL/tw/bin/twine" check "$REL"/dist/*
```

The sdist built by CI is the one to upload (`maturin sdist --out <dir>` or `python -m build --sdist`
locally give the same file; a local `python -m build` wheel is `linux_x86_64` and PyPI rejects it, so never
upload anything from `scripts/build.sh`'s `dist/`). The sdist excludes `crates/meerschaum-py/tests/**`
and has no `rust-toolchain.toml` (the manifests carry `rust-version = "1.95"`: read it from `Cargo.toml`, it moves with the toolchain). Building from it needs a
Rust toolchain and network access to crates.io. A pre-release `pip install` of a wheel never compiles anything.

## 5.4 PyPI **[needs explicit user authorization]**

```bash
set -a; source .env; set +a     # PYPI_TOKEN (never printed, never committed)
TWINE_USERNAME=__token__ TWINE_PASSWORD="$PYPI_TOKEN" "$REL/tw/bin/twine" upload "$REL"/dist/*
```

Optional dress rehearsal on TestPyPI first (a separate token): `twine upload --repository testpypi ...`
(the project name may be taken there). Upload is irreversible for a given filename: PyPI never lets a
file name be reused, even after a delete; a bad rc is yanked (web UI) and replaced by `rc2`. Verify from a
clean venv: `pip install --pre --no-cache-dir meerschaum==5.0.0rc1 && mrsm --version`.

## 5.5 crates.io **[needs explicit user authorization]**

Publish from Linux or macOS (the crates' `LICENSE`/`NOTICE` are symlinks). `meerschaum-py` is
`publish = false` (the extension ships in the PyPI wheel). Log in once
(`set -a; source .env; set +a; printf '%s' "$CRATES_IO_TOKEN" | cargo login`, token never printed), then **primary command**, which publishes the 15 crates in dependency order and waits for the
index between them:

```bash
cargo publish --workspace --exclude meerschaum-py --locked
```

Fallback and recovery: `cargo publish` of a version that exists fails, so after a partial failure publish
the remaining crates one by one in this order (each level only needs the levels above it; crates in one
level can go in any order except where a dev-dependency says otherwise, below), waiting until `cargo search`/the index shows the previous level:

| Level | Crates |
|---|---|
| 1 | `meerschaum-core` |
| 2 | `meerschaum-kernel`, `meerschaum-jobs`, `meerschaum-compose` |
| 3 | `meerschaum-connector` |
| 4 | `meerschaum-connector-sql` (first: `-worker` and `-web` dev-depend on it), `meerschaum-connector-api`, `meerschaum-plugin`, `meerschaum-worker` (after `-connector-sql`) |
| 5 | `meerschaum-connector-valkey` (first: `-engine` dev-depends on it), `meerschaum-engine` (after `-connector-valkey`), `meerschaum-server` |
| 6 | `meerschaum-web` |
| 7 | `meerschaum-cli` |
| 8 | `meerschaum` (the front crate) |

```bash
cargo publish -p meerschaum-core --locked      # then the next one, ...
```

Consequences to state before publishing: (1) `scripts/rust/ci.sh publish-dry-run` checks that all published
crates compile from their packaged tarballs against crates.io. (2) Publishing cannot be undone:
a version can only be yanked (`cargo yank --version 5.0.0-rc.1 <crate>`), never reused, so a fix is `rc.2`
for all crates (lockstep `=` pins). (3) `cargo install meerschaum --version 5.0.0-rc.1 --locked` builds the
`mrsm` binary from the front crate. (4) CI never runs `cargo publish`.

## 5.6 Tag and GitHub pre-release **[needs explicit user authorization]**

After PyPI and crates.io succeeded, on the exact successfully sealed release commit:

```bash
git tag -m "v5.0.0rc1" v5.0.0rc1 "$SHA"      # -m required: git config forces annotated tags
git push origin v5.0.0rc1                     # verifies the sealed exact-commit artifacts; no rebuild
mapfile -t release_assets < <(find "$REL/bin" -maxdepth 1 -type f ! -name '*.sha256' -print)
gh release create v5.0.0rc1 --prerelease --verify-tag --title "v5.0.0rc1" --notes-file <notes> \
  "${release_assets[@]}"
```

The selected binaries (one for a prerelease, four for a final; built once on the release commit by the `release.yaml` candidate's wheel workflow) and `SHA256SUMS` are attached as the release
assets. Say in the notes that the macOS binary is not signed or notarized (Gatekeeper asks once:
`xattr -d com.apple.quarantine mrsm-...`, documented under Setup in the docs), that `cargo install meerschaum --locked` (Rust 1.95 or newer) and
`pip install meerschaum` are the supported installs, and that the Linux binaries need glibc 2.28 or newer.

For an rc, write release-specific GitHub notes separately; the changelog keeps one unreleased
entry for the coming final (`v5.2.0`). For a final, use the changelog notes with the heading demoted to one `#`. For an rc **always**
pass `--prerelease` (and not `--latest`). Do not `git push origin --tags` (it would push unrelated tags).

## 5.7 Docker **[needs explicit user authorization, separate from 5.4 to 5.6]**

Use the same clean release commit for the Docker runs. The SDK candidate must have
passed every full gate before Docker consumes its sealed wheel and CLI. Local
`buildx.sh` builds still default to source for development.

```bash
# The candidate run uses no Docker Hub credentials (it stages on GHCR with the workflow token).
gh workflow run docker-build.yaml --ref main -f candidate_run_id=SDK_RUN_ID -f size_gate=enforce
# With authorization to write temporary Docker Hub tags, rehearse the first promotion.
gh workflow run docker-build.yaml --ref main -f rehearse=true -f candidate_run_id=SDK_RUN_ID -f image_run_id=DOCKER_RUN_ID
# After the Docker candidate passes, and publication is authorized:
gh workflow run docker-build.yaml --ref main -f publish=true -f candidate_run_id=SDK_RUN_ID -f image_run_id=DOCKER_RUN_ID -f size_gate=enforce
```

Dispatch the Docker candidate as soon as the SDK candidate succeeds and do the dev host upgrade and
other preparation while it runs (14 minutes with a warm GHCR cache, 21 cold).

Before the first publication through this workflow, require a successful rehearsal. Rehearsal tags
end in `-check-<run>-<attempt>`. See `docs/design/v5-build.md` "Docker publication" for GHCR access,
the verification steps and the self-hosted fallback.

The candidate run builds each architecture on hosted runners, pushes it to the GHCR staging
repository (`ghcr.io/<owner>/<repo>/candidate`), runs every smoke, size gate and the facade smoke on
the images pulled back by digest, and records the digests in `docker-candidate-<arch>`. The amd64
`full` digest is pulled on the self-hosted runner for the installed Team executor suite
(`docker-executors-amd64`). The publish run verifies the same SDK and both receipts, checks that the
digests are still staged, copies exactly those digests to Docker Hub registry to registry, checks the
published digests, and merges the selected architectures. Docker Hub secrets are used only by the
publication jobs. SDK binaries are copied unchanged from the release artifacts.

Candidate receipts and their complete SDK payloads must remain unexpired. A staged digest that is
missing stops publication: dispatch a new candidate run (every gate runs again) and publish that run.

Prereleases select Linux amd64 and version-qualified tags only. Finals also build arm64 natively and
update floating tags after every architecture passes. Capture `latest` before a prerelease and verify
it remains unchanged afterward. On the self-hosted runner, do not prune the shared daemon or touch
unrelated containers, images or builders.

## 5.8 Docs

`./scripts/docs.sh` (also run by `./scripts/build.sh`) rebuilds the site docs and regenerates root
`CHANGELOG.md`. The docs host keeps only the built output (no checkout, no docs toolchain), so build
locally from the release tag and upload it **[needs explicit user authorization]**:

```bash
set -a; source .env; set +a
./scripts/docs.sh                    # from a checkout of the release tag: writes docs/site and docs/pdoc
tar -C docs -czf - site pdoc | ssh $MRSM_DOCS_SSH "set -e; cd '$MRSM_DOCS_DIR'; rm -rf .incoming; mkdir .incoming; tar -xzf - -C .incoming; for d in site pdoc; do rm -rf \$d.old; if [ -d \$d ]; then mv \$d \$d.old; fi; mv .incoming/\$d \$d; done; rm -rf site.old pdoc.old .incoming"
curl -sI https://meerschaum.io/ https://docs.meerschaum.io/ | grep -E '^HTTP'
```

Never build or run Docker images on the docs host. Commit the regenerated `CHANGELOG.md` and `requirements/*.txt`
in the release commit (5.1), not after the tag.

## 5.9 Final and patch release differences

- The version has no pre-release part (`5.1.2` in Cargo and PEP 440); classifier
  `5 - Production/Stable`; the changelog entry is final.
- The release commit is the merge of its PR into `main` (5.1 step 5). The tag is `v5.1.2` and the GitHub
  release is created without `--prerelease` (with `--latest`).
- `pip install meerschaum` (no `--pre`) and `cargo install meerschaum --locked` now resolve to it.
- Docker: only now do `latest`, `full`, `minimal`, `slim`, `rust`, `rust-full` and `api` move (`buildx.sh --merge`, run by the `publish` job of
  `docker-build.yaml`, does it for a non-pre-release version): needs its own authorization and a passing size gate and façade smoke.
- Re-run the full gate: all flavors, parity, packaging, `publish-dry-run`.

## 5.10 Checklist (5.x)

- [ ] Versions bumped (Cargo, lockstep pins, Cargo.lock, `_version.py`, literals), classifier right for rc/final
- [ ] `check_packaging.py`, `ci.sh package`, `publish-dry-run`, fixture hygiene pass
- [ ] Complete `release.yaml` gate (wheels, Rust, Python, docs) green, exact SHA and candidate manifest verified
- [ ] `dist/`: rc: 2 Linux x86_64 abi3 wheels; final: 6 platform wheels (+ `cp314t` only if build and smoke passed) + sdist from that run, `twine check` ok
- [ ] **PyPI** uploaded (authorized), verified in a clean venv with `--pre`
- [ ] **crates.io** `cargo publish --workspace --exclude meerschaum-py` done (authorized), `cargo install meerschaum --locked --version ...` verified
- [ ] **Tag** `v5.0.0rc1` pushed and **GitHub pre-release** created with the selected binaries + `SHA256SUMS` attached (authorized)
- [ ] **Docker** (separately authorized), candidate and publish runs of `docker-build.yaml`: version-qualified tags only for an rc; `latest` unchanged
- [ ] Docs rebuilt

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
see 5.7), not from the docs host: `./scripts/docker/buildx.sh --push` from a checkout of the release tag.

The docs host keeps only the built `site/` and `pdoc/`: build the docs locally (`./scripts/build.sh` calls
`docs.sh`) and upload them with the `tar | ssh` command in 5.8.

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
