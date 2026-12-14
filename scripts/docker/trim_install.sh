#!/usr/bin/env bash
# Usage: scripts/docker/trim_install.sh PREFIX
#
# Shrinks a `pip install --prefix=PREFIX --no-compile` tree for the Docker images (the §12.1 size
# gate). Run in the builder stage, never in the final image.
# MRSM_KEEP_HEADERS=1 retains development headers in full; slim omits them. It removes only
# files that are not needed at run time:
#
#   - `__pycache__` directories and `.pyc` files (the images install with `--no-compile`: the byte
#     code of pandas, pyarrow, plotly, dash, ... would add ~125 MB; Python compiles on first
#     import into $PYTHONPYCACHEPREFIX instead, see the Dockerfile);
#   - the `tests` directories that wheels ship (pandas/tests alone is ~15 MB);
#   - C/C++ headers and Cython sources (`include/` directories, `*.h`, `*.hpp`, `*.pxd`, `*.pxi`,
#     `*.pyx`), which only matter to someone compiling against the package;
#   - debug and symbol sections of every shared library (`strip --strip-unneeded`), which keeps
#     the dynamic symbol table and so cannot change behavior (~110 MB for the `[full]` extras).
#
# It keeps every `*.dist-info` (except SBOMs and `sqlglotc` when pure-Python `sqlglot` is
# present, so `pip list`, `importlib.metadata` and `prune venvs` still see the distributions),
# `jedi/third_party/typeshed/stdlib` for `ptpython` completions, `meerschaum`'s own `.pyi` stubs,
# and the `meerschaum/_core/_native` extension byte for byte (maturin already stripped it; the
# image's extension has the same SHA-256 as the released wheel's).
set -euo pipefail

prefix="${1:?usage: trim_install.sh PREFIX}"
before=$(du -sm "$prefix" | cut -f1)

find "$prefix" -type d -name __pycache__ -prune -exec rm -rf {} +
find "$prefix" -type f -name '*.pyc' -delete
find "$prefix" -path '*/site-packages/*' -type d \( -name tests -o -name test -o -name mycli_test \) -prune -exec rm -rf {} +
find "$prefix" -path '*/site-packages/*.dist-info/sboms' -type d -prune -exec rm -rf {} +

if [ "${MRSM_KEEP_HEADERS:-}" != 1 ]; then
  find "$prefix" -path '*/site-packages/*' -type d -name include -prune -exec rm -rf {} +
  find "$prefix" -path '*/site-packages/*' -type f \
    \( -name '*.h' -o -name '*.hpp' -o -name '*.pxd' -o -name '*.pxi' -o -name '*.pyx' -o -name '*.a' \) -delete
fi

# Replace source maps with valid empty source maps (Dash component packages stat `.js.map`
# entries in `_js_dist`), and strip unminified Dash dev bundles and JupyterLab Plotly copies.
find "$prefix" -path '*/site-packages/*' -type f \( -name '*.js.map' -o -name '*.css.map' \) \
  -exec sh -c 'for f; do printf '\''{"version":3,"sources":[],"mappings":""}\n'\'' > "$f"; done' _ {} +
rm -f "$prefix"/lib*/python*/site-packages/dash/dash-renderer/build/dash_renderer.dev.js
find "$prefix" -path '*/site-packages/dash/deps/*.js' ! -name '*.min.js' -type f -delete
rm -rf "$prefix"/lib*/python*/site-packages/plotly/package_data/widgetbundle.js \
       "$prefix"/lib*/python*/site-packages/plotly/labextension \
       "$prefix"/share/jupyter/labextensions

# Drop the ~51 MB compiled `sqlglotc` mirror when pure-Python `sqlglot` is also installed (`mycli`).
if ls -d "$prefix"/lib/python*/site-packages/sqlglot >/dev/null 2>&1; then
  rm -rf "$prefix"/lib64/python*/site-packages/sqlglot \
         "$prefix"/lib64/python*/site-packages/sqlglotc*.dist-info
fi

# Drop third-party typing stubs (keep stdlib typeshed for ptpython and keep `meerschaum/` untouched).
rm -rf "$prefix"/lib*/python*/site-packages/jedi/third_party/typeshed/third_party
find "$prefix" -path '*/site-packages/*' \
  ! -path '*/site-packages/meerschaum/*' \
  ! -path '*/site-packages/jedi/third_party/typeshed/stdlib/*' \
  -type f -name '*.pyi' -delete

# Drop PyArrow C++ test module and symlink-deduplicate identical `libarrow_python*.so*` copies.
rm -f "$prefix"/lib*/python*/site-packages/pyarrow/_pyarrow_cpp_tests*.so
for pyarrow_dir in "$prefix"/lib*/python*/site-packages/pyarrow; do
  [ -d "$pyarrow_dir" ] || continue
  python3 - "$pyarrow_dir" <<'PY'
import hashlib, os, pathlib, sys
root = pathlib.Path(sys.argv[1])
seen: dict[tuple[str, int, str], pathlib.Path] = {}
for path in sorted(root.glob('libarrow_python*.so*'), key=lambda p: (-len(p.name), p.name)):
    if path.is_symlink() or not path.is_file():
        continue
    stem = path.name.split('.so', 1)[0]
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    key = (stem, path.stat().st_size, digest)
    canonical = seen.get(key)
    if canonical is None:
        seen[key] = path
    else:
        path.unlink()
        os.symlink(canonical.name, path)
PY
done

# Strip each shared library individually so one non-ELF file cannot abort stripping a batch.
find "$prefix" -path '*/site-packages/*' ! -path '*/site-packages/meerschaum/_core/*' \
  -type f \( -name '*.so' -o -name '*.so.*' \) \
  -exec sh -c 'for f; do strip --strip-unneeded "$f" 2>/dev/null || true; done' _ {} +

after=$(du -sm "$prefix" | cut -f1)
echo "trim_install: $prefix ${before} MB -> ${after} MB"
