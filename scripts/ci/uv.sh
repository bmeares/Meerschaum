#!/usr/bin/env bash
# Print the path of `uv`, installing it into ~/.local/bin on the first run.
set -euo pipefail
export PATH="$PATH:$HOME/.local/bin:$HOME/.cargo/bin"
if ! command -v uv >/dev/null 2>&1; then
  echo "uv.sh: installing uv into ~/.local/bin" >&2
  curl -LsSf https://astral.sh/uv/install.sh | env UV_NO_MODIFY_PATH=1 sh >&2
fi
command -v uv
