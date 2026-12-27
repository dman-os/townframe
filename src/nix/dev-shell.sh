# Sourced by the shell hook of the `default` and `android` dev shells (./devshells.nix), from the
# root of the checkout. The first argument is the pinned mbx package.
# shellcheck shell=bash

# Scripts in `x/` run by name.
export PATH="$PATH:$PWD/x"

# Plain `cargo` is mbx's shim, which finds the real Cargo further down PATH. A build that skips
# mbx in a target directory it manages dirties the fingerprints there, so the shim comes first.
# All worktrees of a machine must run one mbx version, so a system install wins over the pin.
if [ -x /opt/mbx/current/libexec/mbx/cargo ]; then
  export PATH="/opt/mbx/current/bin:/opt/mbx/current/libexec/mbx:$PATH"
else
  export PATH="$1/libexec/mbx:$PATH"
fi

# `nix develop` points TMPDIR at /tmp. A machine with a separate build disk (alpha) has this
# directory on it, which keeps the temporary files of builds off the root filesystem.
if [ -d "$HOME/build/tmp" ] && [ -w "$HOME/build/tmp" ]; then
  export TMPDIR="$HOME/build/tmp"
fi

if [ -d .githooks ] && [ "$(git config core.hooksPath)" != .githooks ]; then
  git config core.hooksPath .githooks
fi

if [ -e .env ]; then
  source x/load-dotenv-safe.sh .env
fi

# `nix develop` starts bash; continue in the user's own shell. `nix develop --command` and direnv
# do not start an interactive bash, so they are left alone. Nix sets SHELL to its bash, hence the
# lookup. Keep this last: nothing after it runs.
if [[ $- == *i* && -z "${NIX_SHELL_NO_EXEC:-}" ]]; then
  exec "$(getent passwd "$USER" | cut -d: -f7)"
fi
