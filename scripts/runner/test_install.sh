#!/bin/sh
# Tests for scripts/runner/install.sh, with no network: curl, cosign, uname
# and id are stubs on a PATH that holds only the tools the script needs, and
# GitHub is a folder of fake answers and release files.
#
#   sh scripts/runner/test_install.sh
set -eu

HERE=$(cd "$(dirname "$0")" && pwd)
SCRIPT="$HERE/install.sh"
WORK=$(mktemp -d "${TMPDIR:-/tmp}/coderhelm-install-test.XXXXXX")
trap 'rm -rf "$WORK"' EXIT

PASS=0
FAILED=0
COMMIT=1111111111111111111111111111111111111111
TAGOBJ=2222222222222222222222222222222222222222

ok() {
  PASS=$((PASS + 1))
  printf 'ok   %s\n' "$1"
}
bad() {
  FAILED=$((FAILED + 1))
  printf 'FAIL %s\n' "$1"
  [ -f "$CASE/out" ] && sed 's/^/     | /' "$CASE/out"
  return 0
}

# A PATH with the real tools the script uses and nothing else (no cosign).
TOOLS="$WORK/tools"
mkdir -p "$TOOLS"
for t in sh sed grep awk tar gzip mktemp rm mkdir chmod cp mv cat head tail sort tr cut sha256sum shasum perl env dirname ls ln readlink; do
  p=$(command -v "$t" 2>/dev/null || true)
  case "$p" in /*) ln -s "$p" "$TOOLS/$t" ;; esac
done

STUBS="$WORK/stubs"
mkdir -p "$STUBS"
cat > "$STUBS/curl" <<'EOF'
#!/bin/sh
# Answers from $FAKE: the API under api/, release files under dl/<tag>/.
out=""
url=""
while [ $# -gt 0 ]; do
  case "$1" in
    -o) out=$2; shift 2 ;;
    -H | --proto | --proto-redir | --retry | --retry-delay) shift 2 ;;
    -*) shift ;;
    *) url=$1; shift ;;
  esac
done
echo "$url" >> "$FAKE/curl.log"
case "$url" in
  https://api.github.com/repos/CoderHelm/coderhelm-platform/git/matching-refs/tags/runner-v) f="$FAKE/api/matching.json" ;;
  https://api.github.com/repos/CoderHelm/coderhelm-platform/releases/tags/*) f="$FAKE/dl/${url##*/}/SHA256SUMS" ;;
  https://api.github.com/repos/CoderHelm/coderhelm-platform/git/ref/tags/*) f="$FAKE/api/ref-${url##*/}.json" ;;
  https://api.github.com/repos/CoderHelm/coderhelm-platform/git/tags/*) f="$FAKE/api/tag-${url##*/}.json" ;;
  https://github.com/CoderHelm/coderhelm-platform/releases/download/*)
    rest=${url#https://github.com/CoderHelm/coderhelm-platform/releases/download/}
    f="$FAKE/dl/$rest" ;;
  *) echo "curl: (6) no such host in this test: $url" >&2; exit 6 ;;
esac
[ -f "$f" ] || { echo "curl: (22) 404 $url" >&2; exit 22; }
if [ -n "$out" ]; then cat "$f" > "$out"; else cat "$f"; fi
EOF
cat > "$STUBS/cosign" <<'EOF'
#!/bin/sh
printf '%s\n' "$@" > "$FAKE/cosign.args"
exit "${COSIGN_RC:-0}"
EOF
cat > "$STUBS/uname" <<'EOF'
#!/bin/sh
case "$1" in -s) echo "$FAKE_OS" ;; -m) echo "$FAKE_ARCH" ;; *) echo "$FAKE_OS" ;; esac
EOF
cat > "$STUBS/id" <<'EOF'
#!/bin/sh
echo "${FAKE_UID:-501}"
EOF
cat > "$STUBS/sysctl" <<'EOF'
#!/bin/sh
echo "${FAKE_TRANSLATED:-0}"
EOF
chmod +x "$STUBS"/*

hash_of() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d ' ' -f 1; else shasum -a 256 "$1" | cut -d ' ' -f 1; fi
}

# A fake release runner-v$1 with an archive for every platform.
release() {
  v=$1
  d="$FAKE/dl/runner-v$v"
  mkdir -p "$d" "$FAKE/api"
  : > "$d/SHA256SUMS"
  for t in macos-arm64 macos-x86_64 linux-x86_64 linux-aarch64; do
    b="$WORK/build-$v-$t"
    mkdir -p "$b"
    # shellcheck disable=SC2016 # the fake runner's own script
    printf '#!/bin/sh\nif [ "$1" = --version ]; then echo "coderhelm %s"; exit 0; fi\necho "$@" > "$HOME/setup.args"\n' "$v" > "$b/coderhelm"
    chmod 0755 "$b/coderhelm"
    tar -czf "$d/coderhelm-$t.tar.gz" -C "$b" coderhelm
    printf '%s  %s\n' "$(hash_of "$d/coderhelm-$t.tar.gz")" "coderhelm-$t.tar.gz" >> "$d/SHA256SUMS"
  done
  echo '{"cert":"fake"}' > "$d/SHA256SUMS.sigstore.json"
  # An annotated tag, as GitHub's API pretty-prints it.
  cat > "$FAKE/api/ref-runner-v$v.json" <<EOF
{
  "ref": "refs/tags/runner-v$v",
  "object": {
    "sha": "$TAGOBJ",
    "type": "tag",
    "url": "https://api.github.com/repos/CoderHelm/coderhelm-platform/git/tags/$TAGOBJ"
  }
}
EOF
  cat > "$FAKE/api/tag-$TAGOBJ.json" <<EOF
{
  "tag": "runner-v$v",
  "object": {
    "sha": "$COMMIT",
    "type": "commit"
  }
}
EOF
}

# A fresh case: its own HOME, TMPDIR and fake GitHub.
new_case() {
  CASE="$WORK/case-$1"
  OS=Darwin ARCH=arm64 UID_=501 COSIGN_RC=0
  mkdir -p "$CASE/home" "$CASE/tmp" "$CASE/fake"
  FAKE="$CASE/fake"
  mkdir -p "$FAKE/api"
  # Tags as GitHub lists them; runner-v1.11.0 has no release (its build
  # failed), runner-v2.0.0-rc.1 is a pre-release, v9.9.9 is the self-host product.
  {
    printf '['
    for t in runner-v1.11.0 runner-v1.10.0 runner-v1.9.3 runner-v1.3.0 runner-v1.2.0 runner-v2.0.0-rc.1; do
      printf '\n  {\n    "ref": "refs/tags/%s",\n    "object": {\n      "sha": "%s",\n      "type": "tag"\n    }\n  },' "$t" "$TAGOBJ"
    done
    printf '\n  {\n    "ref": "refs/tags/runner-v9.9.9-x",\n    "object": {\n      "sha": "%s",\n      "type": "tag"\n    }\n  }\n]\n' "$TAGOBJ"
  } > "$FAKE/api/matching.json"
  for v in 1.2.0 1.3.0 1.9.3 1.10.0; do release "$v"; done
  : > "$FAKE/curl.log"
}

# Runs install.sh in the current case; leaves its exit code in $RC. The
# PATH it starts with is $RUN_PATH when set.
run() {
  set +e
  env -i HOME="$CASE/home" TMPDIR="$CASE/tmp" PATH="${RUN_PATH:-$STUBS:$TOOLS}" SHELL=/bin/zsh FAKE="$FAKE" CODERHELM_LINK_DIRS="" \
    FAKE_OS="${OS:-Darwin}" FAKE_ARCH="${ARCH:-arm64}" FAKE_UID="${UID_:-501}" COSIGN_RC="${COSIGN_RC:-0}" \
    sh "$SCRIPT" "$@" > "$CASE/out" 2>&1 < /dev/null
  RC=$?
  set -e
}

installed() {
  "$CASE/home/.coderhelm/bin/coderhelm" --version 2>/dev/null | sed 's/coderhelm //'
}

# ── Which archive each machine gets ──────────────────────────────────
for pair in Darwin:arm64:macos-arm64 Darwin:x86_64:macos-x86_64 Linux:x86_64:linux-x86_64 Linux:aarch64:linux-aarch64 Linux:arm64:linux-aarch64; do
  new_case "map-$pair"
  OS=${pair%%:*}; rest=${pair#*:}; ARCH=${rest%%:*}; want=${rest#*:}
  run --version 1.2.0 --no-setup
  if [ "$RC" = 0 ] && grep -q "/coderhelm-$want.tar.gz\$" "$FAKE/curl.log" && [ "$(installed)" = 1.2.0 ]; then
    ok "$OS $ARCH installs coderhelm-$want"
  else
    bad "$OS $ARCH installs coderhelm-$want"
  fi
done

for os in MINGW64_NT-10.0 MSYS_NT-10.0 CYGWIN_NT-10.0 Windows_NT; do
  new_case "win-$os"
  OS=$os; run --no-setup
  if [ "$RC" != 0 ] && grep -q WSL2 "$CASE/out" && ! grep -q releases/download "$FAKE/curl.log"; then
    ok "native Windows ($os) is refused with the WSL2 hint"
  else
    bad "native Windows ($os) is refused with the WSL2 hint"
  fi
done

new_case freebsd
OS=FreeBSD; run --no-setup
if [ "$RC" != 0 ] && grep -q "macOS or Linux" "$CASE/out"; then ok "another OS is refused"; else bad "another OS is refused"; fi

new_case i686
ARCH=i686; run --no-setup
if [ "$RC" != 0 ] && grep -q "arm64 or x86_64" "$CASE/out"; then ok "another processor is refused"; else bad "another processor is refused"; fi

# ── The signature and the checksum ───────────────────────────────────
new_case identity
run --version 1.2.0 --no-setup
expected="verify-blob
--bundle
$CASE/tmp/X/SHA256SUMS.sigstore.json
--certificate-identity
https://github.com/CoderHelm/coderhelm-platform/.github/workflows/runner-release.yml@refs/tags/runner-v1.2.0
--certificate-oidc-issuer
https://token.actions.githubusercontent.com
--certificate-github-workflow-repository
CoderHelm/coderhelm-platform
--certificate-github-workflow-ref
refs/tags/runner-v1.2.0
--certificate-github-workflow-sha
$COMMIT
$CASE/tmp/X/SHA256SUMS"
got=$(sed "s#$CASE/tmp/coderhelm-install\.[A-Za-z0-9]*#$CASE/tmp/X#" "$FAKE/cosign.args" 2>/dev/null || true)
if [ "$RC" = 0 ] && [ "$got" = "$expected" ]; then
  ok "cosign checks the exact workflow, tag, issuer and the tag's commit"
else
  bad "cosign checks the exact workflow, tag, issuer and the tag's commit"
  printf '%s\n' "$got" | sed 's/^/     got | /'
fi
if [ -z "$(ls -A "$CASE/tmp")" ]; then ok "the temporary folder is removed"; else bad "the temporary folder is removed"; fi
if grep -v -e '^https://api\.github\.com/repos/CoderHelm/coderhelm-platform/' -e '^https://github\.com/CoderHelm/coderhelm-platform/releases/download/' "$FAKE/curl.log" | grep -q .; then
  bad "downloads come only from this repository's GitHub releases"
else
  ok "downloads come only from this repository's GitHub releases"
fi
if grep -qF "  https://github.com/CoderHelm/coderhelm-platform/releases/download/runner-v1.2.0/SHA256SUMS" "$CASE/out" \
  && grep -q "ok   the signature is CoderHelm's runner release workflow for runner-v1.2.0" "$CASE/out" \
  && grep -q "ok   coderhelm-.*matches its signed checksum" "$CASE/out" \
  && grep -q "Installed the CoderHelm runner 1.2.0 at $CASE/home/.coderhelm/bin/coderhelm" "$CASE/out"; then
  ok "it says what it downloads, from where, and each check's result"
else
  bad "it says what it downloads, from where, and each check's result"
fi
# shellcheck disable=SC2012 # one known file name
mode=$(ls -l "$CASE/home/.coderhelm/bin/coderhelm" | cut -c1-10)
if [ "$mode" = "-rwxr-xr-x" ]; then ok "the runner is installed 0755"; else bad "the runner is installed 0755 (got $mode)"; fi

new_case mismatch
d="$FAKE/dl/runner-v1.2.0"
sed "s/^[0-9a-f]*  coderhelm-macos-arm64/$(printf '%064d' 0)  coderhelm-macos-arm64/" "$d/SHA256SUMS" > "$d/S" && mv "$d/S" "$d/SHA256SUMS"
run --version 1.2.0 --no-setup
if [ "$RC" != 0 ] && grep -q "doesn't match its signed checksum" "$CASE/out" && [ ! -e "$CASE/home/.coderhelm/bin/coderhelm" ]; then
  ok "a checksum mismatch is refused and nothing is installed"
else
  bad "a checksum mismatch is refused and nothing is installed"
fi

new_case unlisted
d="$FAKE/dl/runner-v1.2.0"
grep -v macos-arm64 "$d/SHA256SUMS" > "$d/S" && mv "$d/S" "$d/SHA256SUMS"
run --version 1.2.0 --no-setup
if [ "$RC" != 0 ] && grep -q "lists no coderhelm-macos-arm64" "$CASE/out" && [ ! -e "$CASE/home/.coderhelm/bin/coderhelm" ]; then
  ok "an archive missing from SHA256SUMS is refused"
else
  bad "an archive missing from SHA256SUMS is refused"
fi

new_case badsig
COSIGN_RC=1; run --version 1.2.0 --no-setup
if [ "$RC" != 0 ] && grep -q "isn't CoderHelm's runner release workflow" "$CASE/out" && [ ! -e "$CASE/home/.coderhelm/bin/coderhelm" ]; then
  ok "a signature cosign refuses is refused"
else
  bad "a signature cosign refuses is refused"
fi

new_case nocosign
mv "$STUBS/cosign" "$WORK/cosign.off"
run --version 1.2.0 --no-setup
mv "$WORK/cosign.off" "$STUBS/cosign"
if [ "$RC" != 0 ] && grep -q "brew install cosign" "$CASE/out" && grep -q "not installing an unverified runner" "$CASE/out" \
  && ! grep -q releases/download "$FAKE/curl.log" && [ ! -e "$CASE/home/.coderhelm/bin/coderhelm" ]; then
  ok "no cosign: it says how to get it and installs nothing"
else
  bad "no cosign: it says how to get it and installs nothing"
fi

new_case lightweight
cat > "$FAKE/api/ref-runner-v1.2.0.json" <<EOF
{"ref":"refs/tags/runner-v1.2.0","object":{"sha":"$COMMIT","type":"commit"}}
EOF
run --version 1.2.0 --no-setup
if [ "$RC" = 0 ] && grep -qx "$COMMIT" "$FAKE/cosign.args"; then ok "a tag that names its commit directly is read too"; else bad "a tag that names its commit directly is read too"; fi

# ── Who runs it, and which version ───────────────────────────────────
new_case root
UID_=0; run --version 1.2.0 --no-setup
if [ "$RC" != 0 ] && grep -q "not root" "$CASE/out" && [ ! -s "$FAKE/curl.log" ]; then ok "root is refused before any download"; else bad "root is refused before any download"; fi

new_case latest
run --no-setup
if [ "$RC" = 0 ] && [ "$(installed)" = 1.10.0 ]; then
  ok "the newest stable runner release is picked (1.10.0 above 1.9.3; not a tag with no release, nor an rc)"
else
  bad "the newest stable runner release is picked (1.10.0 above 1.9.3; not a tag with no release, nor an rc)"
fi

new_case downgrade
run --version 1.3.0 --no-setup
run --version 1.2.0 --no-setup
if [ "$RC" != 0 ] && grep -q "newer than 1.2.0" "$CASE/out" && [ "$(installed)" = 1.3.0 ]; then
  ok "a newer installed runner is never replaced with an older one"
else
  bad "a newer installed runner is never replaced with an older one"
fi

new_case upgrade
run --version 1.2.0 --no-setup
run --version 1.3.0 --no-setup
prev=$("$CASE/home/.coderhelm/bin/coderhelm.previous" --version 2>/dev/null || true)
if [ "$RC" = 0 ] && [ "$(installed)" = 1.3.0 ] && [ "$prev" = "coderhelm 1.2.0" ]; then
  ok "an upgrade keeps the previous runner for one rollback"
else
  bad "an upgrade keeps the previous runner for one rollback"
fi

new_case killed
run --version 1.2.0 --no-setup
mkdir "$CASE/kill"
# Stops the script just before the new runner goes into place.
cat > "$CASE/kill/mv" <<'EOF'
#!/bin/sh
case "$2" in */.coderhelm.new) kill -9 "$PPID"; exit 1 ;; esac
exec "$REAL_MV" "$@"
EOF
sed -i.bak "s#\"\$REAL_MV\"#$(command -v mv)#" "$CASE/kill/mv"
chmod +x "$CASE/kill/mv"
RUN_PATH="$CASE/kill:$STUBS:$TOOLS"
run --version 1.3.0 --no-setup
unset RUN_PATH
prev=$("$CASE/home/.coderhelm/bin/coderhelm.previous" --version 2>/dev/null || true)
if [ "$RC" != 0 ] && [ "$(installed)" = 1.2.0 ] && [ "$prev" = "coderhelm 1.2.0" ]; then
  ok "an upgrade killed halfway leaves a runner in place"
else
  bad "an upgrade killed halfway leaves a runner in place"
fi
run --version 1.3.0 --no-setup
if [ "$RC" = 0 ] && [ "$(installed)" = 1.3.0 ]; then ok "the upgrade works when it is run again"; else bad "the upgrade works when it is run again"; fi

new_case same
run --version 1.2.0 --no-setup
: > "$FAKE/curl.log"
run --version 1.2.0 --no-setup
if [ "$RC" = 0 ] && grep -q "already installed" "$CASE/out" && [ ! -s "$FAKE/curl.log" ]; then
  ok "the same version again downloads nothing"
else
  bad "the same version again downloads nothing"
fi

new_case wrongbinary
d="$FAKE/dl/runner-v1.2.0"
cp "$FAKE/dl/runner-v1.3.0/coderhelm-macos-arm64.tar.gz" "$d/coderhelm-macos-arm64.tar.gz"
grep -v macos-arm64 "$d/SHA256SUMS" > "$d/S"
printf '%s  coderhelm-macos-arm64.tar.gz\n' "$(hash_of "$d/coderhelm-macos-arm64.tar.gz")" >> "$d/S"
mv "$d/S" "$d/SHA256SUMS"
run --version 1.2.0 --no-setup
if [ "$RC" != 0 ] && grep -q "says it is 1.3.0, not 1.2.0" "$CASE/out"; then ok "a binary that names another version is refused"; else bad "a binary that names another version is refused"; fi

# ── Options ──────────────────────────────────────────────────────────
new_case server
run --version 1.2.0 --no-setup --server https://coderhelm.larkspur.dev/
if [ "$RC" = 0 ] && grep -q "coderhelm setup --server https://coderhelm.larkspur.dev\$" "$CASE/out"; then
  ok "--server is passed on to setup"
else
  bad "--server is passed on to setup"
fi

new_case badserver
run --version 1.2.0 --server http://coderhelm.larkspur.dev
if [ "$RC" != 0 ] && grep -q "starting with https://" "$CASE/out" && [ ! -s "$FAKE/curl.log" ]; then ok "a server that isn't https:// is refused"; else bad "a server that isn't https:// is refused"; fi

new_case badversion
run --version '1.2.0;rm -rf x' --no-setup
if [ "$RC" != 0 ] && grep -q "must be X.Y.Z" "$CASE/out"; then ok "a version that isn't X.Y.Z is refused"; else bad "a version that isn't X.Y.Z is refused"; fi

# ── PATH, set up by the installer (as rustup does) ───────────────────
# shellcheck disable=SC2016 # the line as it is written
LINE='if [ -f "$HOME/.coderhelm/env" ]; then . "$HOME/.coderhelm/env"; fi # coderhelm'
# shellcheck disable=SC2016 # the line as it is shown
PASTE_LINE='here, paste: export PATH="$HOME/.coderhelm/bin:$PATH"'
count_line() {
  grep -cF "$LINE" "$1" 2>/dev/null || true
}
# A fresh shell of each kind, with only the startup files to go on.
finds() {
  env -i HOME="$CASE/home" PATH=/usr/bin:/bin SHELL="$1" "$@" 2>/dev/null
}

new_case path
run --version 1.2.0 --no-setup
h="$CASE/home"
if [ "$RC" = 0 ] && [ "$(count_line "$h/.profile")" = 1 ] && [ "$(count_line "$h/.zshenv")" = 1 ] \
  && grep -q "Added coderhelm to PATH for new terminals, in ~/.profile ~/.zshenv." "$CASE/out"; then
  ok "PATH is added for zsh and login shells, said in one line"
else
  bad "PATH is added for zsh and login shells, said in one line"
fi
if [ -f "$h/.coderhelm/env" ] && [ -f "$h/.coderhelm/env.fish" ] && ! grep -q "Add the runner to your PATH" "$CASE/out"; then
  ok "nothing is left for the person to paste"
else
  bad "nothing is left for the person to paste"
fi
want="$h/.coderhelm/bin/coderhelm"
for sh in /bin/zsh /bin/bash /bin/sh; do
  [ -x "$sh" ] || continue
  case "$sh" in
    */zsh) got=$(finds "$sh" -c 'command -v coderhelm') ;;
    *) got=$(finds "$sh" -lc 'command -v coderhelm') ;;
  esac
  if [ "$got" = "$want" ]; then ok "a new $sh finds coderhelm"; else bad "a new $sh finds coderhelm (got '$got')"; fi
done

new_case pathagain
: > "$CASE/home/.bash_profile"
run --version 1.2.0 --no-setup
run --version 1.2.0 --no-setup
h="$CASE/home"
if [ "$RC" = 0 ] && [ "$(count_line "$h/.profile")" = 1 ] && [ "$(count_line "$h/.zshenv")" = 1 ] \
  && [ "$(count_line "$h/.bash_profile")" = 1 ] && ! grep -q "Added coderhelm" "$CASE/out"; then
  ok "running it again adds no line twice (and a .bash_profile gets one)"
else
  bad "running it again adds no line twice (and a .bash_profile gets one)"
fi
if [ -x /bin/bash ] && [ "$(finds /bin/bash -lc 'command -v coderhelm')" = "$h/.coderhelm/bin/coderhelm" ]; then
  ok "a login bash with a .bash_profile finds coderhelm"
elif [ ! -x /bin/bash ]; then
  ok "a login bash with a .bash_profile finds coderhelm (no bash here)"
else
  bad "a login bash with a .bash_profile finds coderhelm"
fi

new_case pathgone
run --version 1.2.0 --no-setup
rm -rf "$CASE/home/.coderhelm"
if [ ! -x /bin/zsh ] || ! env -i HOME="$CASE/home" PATH=/usr/bin:/bin /bin/zsh -c 'echo ok' 2>&1 | grep -qv '^ok$'; then
  ok "the startup line is silent once the runner is removed"
else
  bad "the startup line is silent once the runner is removed"
fi

new_case nomodify
run --version 1.2.0 --no-setup --no-modify-path
if [ "$RC" = 0 ] && [ ! -e "$CASE/home/.profile" ] && [ ! -e "$CASE/home/.zshenv" ] && grep -q "add $CASE/home/.coderhelm/bin to your PATH" "$CASE/out"; then
  ok "--no-modify-path touches no startup file and says what to add"
else
  bad "--no-modify-path touches no startup file and says what to add"
fi

new_case fish
mkdir -p "$CASE/home/.config/fish"
run --version 1.2.0 --no-setup
if grep -qF '.coderhelm/env.fish' "$CASE/home/.config/fish/conf.d/coderhelm.fish" 2>/dev/null; then
  ok "fish gets a conf.d file"
else
  bad "fish gets a conf.d file"
fi
if command -v fish >/dev/null 2>&1; then
  got=$(env -i HOME="$CASE/home" PATH=/usr/bin:/bin fish -c 'command -v coderhelm' 2>/dev/null)
  if [ "$got" = "$CASE/home/.coderhelm/bin/coderhelm" ]; then ok "a new fish finds coderhelm"; else bad "a new fish finds coderhelm (got '$got')"; fi
fi

# ── This terminal: the shell that ran `curl ... | sh` runs coderhelm ──
# The parent shell starts with an ordinary PATH, pipes the script into sh
# as the install command does, then runs `coderhelm --version` itself,
# sourcing nothing.
# shellcheck disable=SC2016 # the parent shell's own command line
same_terminal() {
  set +e
  env -i HOME="$CASE/home" TMPDIR="$CASE/tmp" PATH="$1" SHELL=/bin/zsh FAKE="$FAKE" CODERHELM_LINK_DIRS="" \
    FAKE_OS=Darwin FAKE_ARCH=arm64 FAKE_UID=501 COSIGN_RC=0 SCRIPT="$SCRIPT" \
    sh -c 'cat "$SCRIPT" | sh -s -- --version 1.2.0 --no-setup && coderhelm --version' > "$CASE/out" 2>&1 < /dev/null
  RC=$?
  set -e
}
link_of() {
  [ -L "$1" ] && readlink "$1"
}

new_case same
h="$CASE/home"
same_terminal "$STUBS:$TOOLS:$h/.local/bin"
if [ "$RC" = 0 ] && grep -qx "coderhelm 1.2.0" "$CASE/out" && [ "$(link_of "$h/.local/bin/coderhelm")" = "$h/.coderhelm/bin/coderhelm" ] \
  && grep -q "Linked coderhelm into $h/.local/bin, so it runs in this terminal now." "$CASE/out" && ! grep -qF "$PASTE_LINE" "$CASE/out"; then
  ok "curl | sh, then coderhelm in the same shell: it runs (linked into ~/.local/bin, made as PATH names it)"
else
  bad "curl | sh, then coderhelm in the same shell: it runs (linked into ~/.local/bin, made as PATH names it)"
fi
same_terminal "$STUBS:$TOOLS:$h/.local/bin"
if [ "$RC" = 0 ] && grep -qx "coderhelm 1.2.0" "$CASE/out" && ! grep -q "Linked" "$CASE/out" \
  && [ "$(link_of "$h/.local/bin/coderhelm")" = "$h/.coderhelm/bin/coderhelm" ] && [ "$(count_line "$h/.zshenv")" = 1 ]; then
  ok "running it again changes nothing and coderhelm still runs"
else
  bad "running it again changes nothing and coderhelm still runs"
fi

new_case firstfolder
h="$CASE/home"
mkdir -p "$h/bin" "$h/.local/bin" "$CASE/tools-of-mine"
same_terminal "$CASE/tools-of-mine:$h/bin:$STUBS:$TOOLS:$h/.local/bin"
if [ "$RC" = 0 ] && grep -qx "coderhelm 1.2.0" "$CASE/out" && [ "$(link_of "$h/bin/coderhelm")" = "$h/.coderhelm/bin/coderhelm" ] \
  && [ ! -e "$h/.local/bin/coderhelm" ] && [ ! -e "$CASE/tools-of-mine/coderhelm" ]; then
  ok "the first ordinary bin folder on PATH gets the link, and no other folder"
else
  bad "the first ordinary bin folder on PATH gets the link, and no other folder"
fi

new_case notmine
h="$CASE/home"
mkdir -p "$h/bin" "$h/.local/bin"
printf '#!/bin/sh\necho "another coderhelm"\n' > "$h/.local/bin/coderhelm"
chmod 0755 "$h/.local/bin/coderhelm"
same_terminal "$h/.local/bin:$h/bin:$STUBS:$TOOLS"
if grep -q "another coderhelm" "$h/.local/bin/coderhelm" && [ "$(link_of "$h/bin/coderhelm")" = "$h/.coderhelm/bin/coderhelm" ] \
  && grep -q "This terminal finds another coderhelm first, at $h/.local/bin/coderhelm." "$CASE/out"; then
  ok "someone else's coderhelm is left alone, the next folder is linked, and it says so"
else
  bad "someone else's coderhelm is left alone, the next folder is linked, and it says so"
fi

new_case oldlink
h="$CASE/home"
mkdir -p "$h/.local/bin"
ln -s "$h/.coderhelm/bin/coderhelm-gone" "$h/.local/bin/coderhelm"
same_terminal "$STUBS:$TOOLS:$h/.local/bin"
if [ "$RC" = 0 ] && grep -qx "coderhelm 1.2.0" "$CASE/out" && [ "$(link_of "$h/.local/bin/coderhelm")" = "$h/.coderhelm/bin/coderhelm" ]; then
  ok "a dangling old link is replaced"
else
  bad "a dangling old link is replaced"
fi

new_case nowritable
h="$CASE/home"
mkdir -p "$h/.local/bin" "$CASE/writable-but-not-a-bin-folder"
chmod 0555 "$h/.local/bin"
same_terminal "$CASE/writable-but-not-a-bin-folder:$STUBS:$TOOLS:$h/.local/bin"
chmod 0755 "$h/.local/bin"
if [ "$RC" != 0 ] && grep -qF "$PASTE_LINE" "$CASE/out" && [ "$(grep -c 'paste' "$CASE/out")" = 1 ] \
  && [ ! -e "$h/.local/bin/coderhelm" ] && [ ! -e "$CASE/writable-but-not-a-bin-folder/coderhelm" ] \
  && [ "$(count_line "$h/.zshenv")" = 1 ]; then
  ok "no writable ordinary folder on PATH: no link anywhere, one line to paste, new terminals still set"
else
  bad "no writable ordinary folder on PATH: no link anywhere, one line to paste, new terminals still set"
fi

new_case nomodifylink
h="$CASE/home"
RUN_PATH="$STUBS:$TOOLS:$h/.local/bin"
run --version 1.2.0 --no-setup --no-modify-path
RUN_PATH=""
if [ "$RC" = 0 ] && [ ! -e "$h/.local/bin/coderhelm" ] && [ -f "$h/.coderhelm/state/no-modify-path" ]; then
  ok "--no-modify-path makes no link either, and the runner is told to leave PATH alone"
else
  bad "--no-modify-path makes no link either, and the runner is told to leave PATH alone"
fi

# With a terminal, setup runs on it; with none (CI), it is named instead.
new_case setup
run --version 1.2.0
if [ "$RC" = 0 ] && { grep -qx setup "$CASE/home/setup.args" 2>/dev/null || grep -q "Connect this machine with: coderhelm setup" "$CASE/out"; }; then
  ok "setup runs after the install, or is named when there is no terminal"
else
  bad "setup runs after the install, or is named when there is no terminal"
fi

# ── The Homebrew formula ─────────────────────────────────────────────
new_case formula
d="$FAKE/dl/runner-v1.2.0"
set +e
sh "$HERE/homebrew_formula.sh" 1.2.0 "$d/SHA256SUMS" > "$CASE/formula.rb" 2> "$CASE/out"
RC=$?
set -e
want_arm=$(hash_of "$d/coderhelm-macos-arm64.tar.gz")
if [ "$RC" = 0 ] && grep -q 'version "1.2.0"' "$CASE/formula.rb" && grep -q "sha256 \"$want_arm\"" "$CASE/formula.rb" \
  && grep -q 'download/runner-v1.2.0/coderhelm-linux-aarch64.tar.gz' "$CASE/formula.rb" && ! grep -q '@[A-Z0-9_]*@' "$CASE/formula.rb"; then
  ok "the Homebrew formula is filled from SHA256SUMS"
else
  bad "the Homebrew formula is filled from SHA256SUMS"
fi
grep -v linux-x86_64 "$d/SHA256SUMS" > "$CASE/short"
set +e
sh "$HERE/homebrew_formula.sh" 1.2.0 "$CASE/short" > /dev/null 2> "$CASE/out"
RC=$?
set -e
if [ "$RC" != 0 ] && grep -q "no coderhelm-linux-x86_64" "$CASE/out"; then ok "a formula with a platform missing is refused"; else bad "a formula with a platform missing is refused"; fi

# ── The release's label ──────────────────────────────────────────────
# The lines of the release workflow that choose between a full release and a
# pre-release, run as they are.
new_case label
label=$(sed -n '/^ *pre=false$/,/esac$/p' "$HERE/../../.github/workflows/runner-release.yml")
labelled() {
  # shellcheck disable=SC2016 # for the script it writes
  printf '%s\n' "$label" 'echo "$pre"' > "$CASE/label.sh"
  got=$(TAG="$1" sh "$CASE/label.sh" 2>&1) || true
  echo "$1: pre-release is $got" > "$CASE/out"
  if [ "$got" = "$2" ]; then ok "$3"; else bad "$3"; fi
}
labelled runner-v0.1.31 false "a plain version is published as a full release"
labelled runner-v0.1.31-rc.1 true "a version with a suffix is published as a pre-release"

# GitHub's "latest" stays the self-hosted product's.
new_case latest
# shellcheck disable=SC2016 # a pattern
sed -n '/^ *latest=\$(gh api/,/esac$/p' "$HERE/../../.github/workflows/runner-release.yml" > "$CASE/lines"
latest_is() {
  # shellcheck disable=SC2016 # for the script it writes
  { echo 'set -e'; echo 'gh() { echo "$SAYS"; }'; cat "$CASE/lines"; } > "$CASE/latest.sh"
  if SAYS="$1" GITHUB_REPOSITORY=acme/web sh "$CASE/latest.sh" > "$CASE/out" 2>&1; then got=passes; else got=fails; fi
  if [ -s "$CASE/lines" ] && [ "$got" = "$2" ]; then ok "$3"; else bad "$3"; fi
}
latest_is v0.8.1 passes "a self-hosted release as GitHub's latest is right"
latest_is runner-v0.1.31 fails "a runner release as GitHub's latest is an error"

printf '\n%s passed, %s failed\n' "$PASS" "$FAILED"
[ "$FAILED" = 0 ]
