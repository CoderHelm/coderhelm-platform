#!/bin/sh
# Installs the CoderHelm runner, which runs your CoderHelm tickets on this
# machine with your own Claude Code, then connects the machine to CoderHelm.
#
#   curl -fsSL https://coderhelm.com/install | sh
#   curl -fsSL https://coderhelm.larkspur.dev/api/runner/install.sh | sh -s -- --server https://coderhelm.larkspur.dev
#
# Options:
#   --server URL     your CoderHelm address, for a self-hosted install
#                    (default https://api.coderhelm.com)
#   --version X.Y.Z  a runner release (default: the newest one)
#   --no-setup       install only; run `coderhelm setup` yourself later
#   --no-modify-path leave your shell's startup files alone (then add
#                    ~/.coderhelm/bin to PATH yourself)
#
# What it checks before anything is installed (docs/local-runs/security.md):
#
# - The runner comes only from GitHub releases of CoderHelm/coderhelm-platform
#   (tags runner-vX.Y.Z), over HTTPS, redirects included. Whichever address
#   served this script, it never downloads the runner from anywhere else, so
#   a CoderHelm install (hosted or self-hosted) can't hand out a binary.
# - SHA256SUMS must carry a keyless signature whose certificate names exactly
#   this repository's .github/workflows/runner-release.yml on refs/tags/<tag>,
#   run on the commit that tag points to, issued by GitHub Actions' OIDC
#   issuer, and logged in Rekor. cosign checks it; these are the identity
#   rules of the self-host installer (installer/lib/release.mjs cosignArgs),
#   for the runner's own workflow.
# - The archive must match its line in that signed SHA256SUMS.
# - There is no switch that skips either check. Without cosign it stops.
# - It never replaces a newer runner with an older one.
# - It refuses to run as root: the runner is per person, under ~/.coderhelm.
#
# Everything is in main(), called on the last line, so a download cut short
# runs nothing.

set -eu

REPO="CoderHelm/coderhelm-platform"
WORKFLOW="$REPO/.github/workflows/runner-release.yml"
ISSUER="https://token.actions.githubusercontent.com"
DEFAULT_SERVER="https://api.coderhelm.com"
API="https://api.github.com/repos/$REPO"
DOWNLOAD="https://github.com/$REPO/releases/download"

say() {
  printf '%s\n' "$*"
}

fail() {
  printf 'coderhelm install: %s\n' "$*" >&2
  exit 1
}

usage() {
  say "Usage: sh install.sh [--server URL] [--version X.Y.Z] [--no-setup] [--no-modify-path]"
}

# HTTPS only, also after a redirect; a brief GitHub error is tried again.
fetch() {
  curl --proto '=https' --proto-redir '=https' --tlsv1.2 -fsSL --retry 3 --retry-delay 2 "$@"
}

# X.Y.Z or X.Y.Z-pre, nothing else (so it can't reach a URL or a path as anything else).
valid_version() {
  printf '%s\n' "$1" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$'
}

# The first X.Y.Z (with any -pre) in a line of text, or nothing.
version_in() {
  printf '%s\n' "$1" | sed -n 's/^[^0-9]*\([0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*\(-[0-9A-Za-z.-]*\)\{0,1\}\).*/\1/p' | head -n 1
}

# Prints -1, 0 or 1 as version $1 sorts below, with or above $2. A release
# sorts above its own pre-releases (1.2.0 above 1.2.0-rc.1).
vercmp() {
  a_core=${1%%-*}
  b_core=${2%%-*}
  a_pre=""
  b_pre=""
  case "$1" in *-*) a_pre=${1#*-} ;; esac
  case "$2" in *-*) b_pre=${2#*-} ;; esac
  old_ifs=$IFS
  IFS=.
  # shellcheck disable=SC2086 # split on dots on purpose
  set -- $a_core $b_core
  IFS=$old_ifs
  for _ in 1 2 3; do
    a=$1
    b=$4
    if [ "$a" -gt "$b" ]; then echo 1; return; fi
    if [ "$a" -lt "$b" ]; then echo -1; return; fi
    shift
  done
  if [ "$a_pre" = "$b_pre" ]; then echo 0; return; fi
  if [ -z "$a_pre" ]; then echo 1; return; fi
  if [ -z "$b_pre" ]; then echo -1; return; fi
  if [ "$(printf '%s\n%s\n' "$a_pre" "$b_pre" | LC_ALL=C sort | head -n 1)" = "$a_pre" ]; then echo -1; else echo 1; fi
}

# Which archive this machine needs: coderhelm-<os>-<arch>.tar.gz.
platform() {
  os=$(uname -s)
  arch=$(uname -m)
  case "$os" in
    Darwin) os=macos ;;
    Linux) os=linux ;;
    MINGW* | MSYS* | CYGWIN* | Windows_NT)
      fail "CoderHelm runs need macOS or Linux; on Windows, use WSL2: run 'wsl --install', then this same command inside WSL." ;;
    *)
      fail "CoderHelm runs need macOS or Linux (this is $os). On Windows, use WSL2." ;;
  esac
  case "$arch" in
    arm64 | aarch64) arch=arm64 ;;
    x86_64 | amd64) arch=x86_64 ;;
    *) fail "No CoderHelm runner for $os on $arch: it needs an arm64 or x86_64 processor." ;;
  esac
  # A Mac with Apple silicon running this shell under Rosetta still gets the native runner.
  if [ "$os" = macos ] && [ "$arch" = x86_64 ] && [ "$(sysctl -n sysctl.proc_translated 2>/dev/null || echo 0)" = 1 ]; then
    arch=arm64
  fi
  if [ "$os" = linux ] && [ "$arch" = arm64 ]; then
    arch=aarch64
  fi
  echo "$os-$arch"
}

# The newest stable runner release on GitHub: the highest runner-vX.Y.Z tag
# that has a published release (a tag whose release failed is passed over).
# Read from the tags, not the release list, which the self-host releases
# fill up.
latest_version() {
  refs=$(fetch -H 'Accept: application/vnd.github+json' "$API/git/matching-refs/tags/runner-v") \
    || fail "couldn't read the runner releases from GitHub. Try again, or pass --version X.Y.Z."
  candidates=$(printf '%s\n' "$refs" | tr -d '\n' | tr ',' '\n' \
    | sed -n 's/^[[:space:]{[]*"ref"[[:space:]]*:[[:space:]]*"refs\/tags\/runner-v\([0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*\)"[[:space:]]*$/\1/p' \
    | sort -t . -k1,1nr -k2,2nr -k3,3nr | head -n 5)
  for v in $candidates; do
    if fetch -o /dev/null -H 'Accept: application/vnd.github+json' "$API/releases/tags/runner-v$v" 2>/dev/null; then
      echo "$v"
      return 0
    fi
  done
  fail "GitHub has no runner release yet."
}

# The commit a tag points to (through an annotated tag object), from GitHub.
tag_commit() {
  ref=$(fetch -H 'Accept: application/vnd.github+json' "$API/git/ref/tags/$1" | tr -d '\n') \
    || fail "couldn't look up $1 on GitHub. Is $1 a runner release?"
  type=$(printf '%s' "$ref" | sed -n 's/.*"object"[[:space:]]*:[[:space:]]*{[^}]*"type"[[:space:]]*:[[:space:]]*"\([a-z]*\)".*/\1/p')
  sha=$(printf '%s' "$ref" | sed -n 's/.*"object"[[:space:]]*:[[:space:]]*{[^}]*"sha"[[:space:]]*:[[:space:]]*"\([0-9a-f]\{40\}\)".*/\1/p')
  if [ "$type" = tag ]; then
    obj=$(fetch -H 'Accept: application/vnd.github+json' "$API/git/tags/$sha" | tr -d '\n') \
      || fail "couldn't read the tag $1 on GitHub."
    type=$(printf '%s' "$obj" | sed -n 's/.*"object"[[:space:]]*:[[:space:]]*{[^}]*"type"[[:space:]]*:[[:space:]]*"\([a-z]*\)".*/\1/p')
    sha=$(printf '%s' "$obj" | sed -n 's/.*"object"[[:space:]]*:[[:space:]]*{[^}]*"sha"[[:space:]]*:[[:space:]]*"\([0-9a-f]\{40\}\)".*/\1/p')
  fi
  if [ "$type" != commit ] || ! printf '%s\n' "$sha" | grep -Eq '^[0-9a-f]{40}$'; then
    fail "couldn't tell which commit $1 points to."
  fi
  echo "$sha"
}

sha256() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | cut -d ' ' -f 1
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | cut -d ' ' -f 1
  else
    fail "needs sha256sum or shasum to check the download."
  fi
}

# The version of the runner at $1, or nothing when it can't tell.
installed_version() {
  [ -x "$1" ] || return 0
  version_in "$("$1" --version 2>/dev/null || true)"
}

# Puts ~/.coderhelm/bin on PATH for every new terminal, the way rustup does
# for ~/.cargo/bin: one small file that adds the folder once
# (~/.coderhelm/env, and env.fish for fish), sourced from each shell's
# startup file. Safe to run again: a line already there isn't added twice,
# and the line does nothing once ~/.coderhelm is gone (`coderhelm
# uninstall` also takes it out). Says what it changed, in one line.
modify_path() {
  home_dir=$1
  # shellcheck disable=SC2016 # $HOME and $PATH are expanded by the shell that reads the file
  printf '%s\n' \
    '# Added by the CoderHelm installer: puts coderhelm on PATH.' \
    'case ":${PATH}:" in' \
    '  *:"$HOME/.coderhelm/bin":*) ;;' \
    '  *) export PATH="$HOME/.coderhelm/bin:$PATH" ;;' \
    'esac' > "$home_dir/env"
  # shellcheck disable=SC2016 # as above, for fish
  printf '%s\n' \
    '# Added by the CoderHelm installer: puts coderhelm on PATH.' \
    'if not contains -- "$HOME/.coderhelm/bin" $PATH' \
    '    set -gx PATH "$HOME/.coderhelm/bin" $PATH' \
    'end' > "$home_dir/env.fish"
  chmod 0644 "$home_dir/env" "$home_dir/env.fish"
  # shellcheck disable=SC2016 # written as it is, read by each shell
  line='if [ -f "$HOME/.coderhelm/env" ]; then . "$HOME/.coderhelm/env"; fi # coderhelm'
  changed=""
  # ~/.profile: login shells (sh, dash, and bash without a .bash_profile).
  # ~/.bash_profile when there is one (bash reads it instead of .profile).
  # ~/.bashrc: interactive bash, each new terminal on Linux.
  # .zshenv: every zsh, the default shell on macOS.
  files="$HOME/.profile"
  if [ -f "$HOME/.bash_profile" ]; then files="$files $HOME/.bash_profile"; fi
  if [ -f "$HOME/.bashrc" ] || command -v bash >/dev/null 2>&1; then files="$files $HOME/.bashrc"; fi
  case "${SHELL:-}" in */zsh) zsh_user=1 ;; *) zsh_user=0 ;; esac
  if [ "$zsh_user" = 1 ] || command -v zsh >/dev/null 2>&1; then files="$files ${ZDOTDIR:-$HOME}/.zshenv"; fi
  for f in $files; do
    grep -qsF "$line" "$f" && continue
    if [ -e "$f" ] && [ ! -w "$f" ]; then continue; fi
    printf '\n%s\n' "$line" >> "$f" 2>/dev/null || continue
    changed="$changed ~/${f#"$HOME"/}"
  done
  case "${SHELL:-}" in */fish) fish_user=1 ;; *) fish_user=0 ;; esac
  if [ "$fish_user" = 1 ] || command -v fish >/dev/null 2>&1 || [ -d "$HOME/.config/fish" ]; then
    conf="${XDG_CONFIG_HOME:-$HOME/.config}/fish/conf.d"
    if [ ! -f "$conf/coderhelm.fish" ] && mkdir -p "$conf" 2>/dev/null; then
      # shellcheck disable=SC2016 # as above, for fish
      printf '%s\n' 'if test -f "$HOME/.coderhelm/env.fish"; source "$HOME/.coderhelm/env.fish"; end # coderhelm' > "$conf/coderhelm.fish"
      changed="$changed ~/${conf#"$HOME"/}/coderhelm.fish"
    fi
  fi
  if [ -n "$changed" ]; then
    say "Added coderhelm to PATH for new terminals, in$changed."
  fi
}

main() {
  server=""
  version=""
  setup=1
  modify=1
  while [ $# -gt 0 ]; do
    case "$1" in
      --server) [ $# -ge 2 ] || fail "--server needs a URL."; server=$2; shift 2 ;;
      --server=*) server=${1#--server=}; shift ;;
      --version) [ $# -ge 2 ] || fail "--version needs X.Y.Z."; version=$2; shift 2 ;;
      --version=*) version=${1#--version=}; shift ;;
      --no-setup) setup=0; shift ;;
      --no-modify-path) modify=0; shift ;;
      -h | --help) usage; exit 0 ;;
      *) usage >&2; fail "unknown option $1" ;;
    esac
  done

  if [ -n "$server" ]; then
    server=${server%/}
    printf '%s\n' "$server" | grep -Eq '^https://[A-Za-z0-9.-]+(:[0-9]+)?(/[A-Za-z0-9._~/-]*)?$' \
      || fail "--server must be your CoderHelm address, starting with https:// (got $server)."
  fi
  version=${version#runner-}
  version=${version#v}
  if [ -n "$version" ]; then
    valid_version "$version" || fail "--version must be X.Y.Z (got $version)."
  fi

  [ "$(id -u)" != 0 ] || fail "run this as your own user, not root (no sudo): the runner and its files belong to one person."
  if [ -z "${HOME:-}" ] || [ ! -d "$HOME" ]; then fail "HOME isn't set to a folder."; fi
  command -v curl >/dev/null 2>&1 || fail "needs curl."
  command -v tar >/dev/null 2>&1 || fail "needs tar."

  target=$(platform)

  if ! command -v cosign >/dev/null 2>&1; then
    say "The runner is checked with cosign before it is installed: it proves this"
    say "download was built and signed by CoderHelm's release workflow on GitHub."
    say "cosign isn't installed. Install it, then run this command again:"
    say "  macOS:  brew install cosign"
    say "  Linux:  https://docs.sigstore.dev/cosign/system_config/installation/"
    say "Or install the runner with Homebrew, which checks it for you:"
    say "  brew tap coderhelm/tap && brew trust coderhelm/tap && brew install coderhelm && coderhelm setup"
    fail "not installing an unverified runner."
  fi

  [ -n "$version" ] || version=$(latest_version)
  tag="runner-v$version"

  home="$HOME/.coderhelm"
  bin_dir="$home/bin"
  dest="$bin_dir/coderhelm"

  current=$(installed_version "$dest")
  if [ -n "$current" ]; then
    case "$(vercmp "$current" "$version")" in
      1) fail "the runner here is $current, newer than $version: not replacing it with an older one. It updates itself; to start over, run 'coderhelm remove' and delete $dest first." ;;
      0) say "CoderHelm runner $version is already installed."
         version_ok=1 ;;
      *) : ;;
    esac
  fi

  if [ "${version_ok:-0}" != 1 ]; then
    commit=$(tag_commit "$tag")
    asset="coderhelm-$target.tar.gz"

    umask 077
    tmp=$(mktemp -d "${TMPDIR:-/tmp}/coderhelm-install.XXXXXX") || fail "couldn't make a temporary folder."
    trap 'rm -rf "$tmp"' EXIT
    trap 'rm -rf "$tmp"; exit 130' INT TERM

    say "Downloading the CoderHelm runner $version for $target..."
    for f in SHA256SUMS SHA256SUMS.sigstore.json "$asset"; do
      fetch -o "$tmp/$f" "$DOWNLOAD/$tag/$f" || fail "couldn't download $f for $tag. Is $version a runner release?"
    done

    say "Checking its signature..."
    if ! cosign verify-blob --bundle "$tmp/SHA256SUMS.sigstore.json" \
      --certificate-identity "https://github.com/$WORKFLOW@refs/tags/$tag" \
      --certificate-oidc-issuer "$ISSUER" \
      --certificate-github-workflow-repository "$REPO" \
      --certificate-github-workflow-ref "refs/tags/$tag" \
      --certificate-github-workflow-sha "$commit" \
      "$tmp/SHA256SUMS" >"$tmp/cosign.log" 2>&1; then
      sed 's/^/  /' "$tmp/cosign.log" >&2
      fail "the signature of $tag isn't CoderHelm's runner release workflow: not installing it."
    fi

    want=$(awk -v f="$asset" '$2 == f || $2 == "*" f { print $1 }' "$tmp/SHA256SUMS" | head -n 1)
    [ -n "$want" ] || fail "the signed SHA256SUMS of $tag lists no $asset: not installing it."
    got=$(sha256 "$tmp/$asset")
    [ "$got" = "$want" ] || fail "$asset doesn't match its signed checksum (got $got, expected $want): not installing it."

    mkdir "$tmp/x"
    tar -xzf "$tmp/$asset" -C "$tmp/x" coderhelm 2>/dev/null || fail "$asset has no coderhelm binary."
    if [ ! -f "$tmp/x/coderhelm" ] || [ -L "$tmp/x/coderhelm" ]; then fail "$asset has no coderhelm binary."; fi
    chmod 0755 "$tmp/x/coderhelm"
    built=$(installed_version "$tmp/x/coderhelm")
    [ "$built" = "$version" ] || fail "the binary in $asset says it is ${built:-no version}, not $version: not installing it."

    mkdir -p "$bin_dir"
    chmod 0700 "$home"
    cp "$tmp/x/coderhelm" "$bin_dir/.coderhelm.new"
    chmod 0755 "$bin_dir/.coderhelm.new"
    # The runner it replaces is kept for one rollback.
    if [ -f "$dest" ]; then
      mv -f "$dest" "$bin_dir/coderhelm.previous"
    fi
    mv -f "$bin_dir/.coderhelm.new" "$dest"
    # macOS: the notification helper, when the release carries it (a click
    # on a notification opens the run).
    if tar -xzf "$tmp/$asset" -C "$tmp/x" "CoderHelm Notifier.app" 2>/dev/null && [ -d "$tmp/x/CoderHelm Notifier.app" ]; then
      rm -rf "$home/CoderHelm Notifier.app"
      cp -R "$tmp/x/CoderHelm Notifier.app" "$home/CoderHelm Notifier.app"
    fi
    say "Installed the CoderHelm runner $version at $dest"
  fi

  on_path=0
  case ":${PATH:-}:" in *":$bin_dir:"*) on_path=1 ;; esac
  if [ "$modify" = 1 ]; then
    modify_path "$home"
  elif [ "$on_path" = 0 ]; then
    say "To run coderhelm by name, add $bin_dir to your PATH."
  fi
  # The rest of this run (setup, and the commands it names) finds it too.
  PATH="$bin_dir:$PATH"
  export PATH

  set -- setup
  if [ -n "$server" ] && [ "$server" != "$DEFAULT_SERVER" ]; then
    set -- setup --server "$server"
  fi
  # This terminal started before PATH changed: name the one line it needs.
  here=""
  if [ "$on_path" = 0 ] && [ "$modify" = 1 ]; then
    # shellcheck disable=SC2016 # shown as typed
    here='In this terminal, first run: . "$HOME/.coderhelm/env"'
  fi
  if [ "$setup" = 0 ]; then
    say "Next, connect this machine: coderhelm $*"
    [ -z "$here" ] || say "$here"
    return 0
  fi
  # Piped into sh, this script's input is the download, so setup gets the
  # terminal instead, as rustup, Deno and Homebrew do. The runner then gives
  # Claude's sign-in the terminal's own device: on macOS the /dev/tty alias
  # alone stops Claude Code with a kqueue EINVAL.
  rc=0
  if [ -t 0 ]; then
    "$dest" "$@" || rc=$?
  elif (: </dev/tty) 2>/dev/null; then
    "$dest" "$@" </dev/tty || rc=$?
  else
    say "No terminal to ask questions on. Connect this machine with: coderhelm $*"
    [ -z "$here" ] || say "$here"
    return 0
  fi
  if [ -n "$here" ]; then
    say "New terminals find coderhelm. $here"
  fi
  return "$rc"
}

main "$@"
