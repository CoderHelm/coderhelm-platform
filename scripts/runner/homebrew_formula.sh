#!/bin/sh
# Writes the Homebrew formula for a runner release, from
# packaging/homebrew/coderhelm.rb.tmpl, to standard output.
#
#   sh scripts/runner/homebrew_formula.sh X.Y.Z > Formula/coderhelm.rb
#   sh scripts/runner/homebrew_formula.sh X.Y.Z path/to/SHA256SUMS
#
# With only a version, it downloads that release's SHA256SUMS and checks its
# signature with cosign exactly as scripts/runner/install.sh does (this
# repository's runner-release.yml, on the tag, from the tag's commit), so a
# formula is never written from checksums nobody signed. Given a SHA256SUMS
# file, it uses it as it is: the runner release workflow passes the one it
# has just signed and verified.
set -eu

REPO="CoderHelm/coderhelm-platform"
HERE=$(cd "$(dirname "$0")" && pwd)
TEMPLATE="$HERE/../../packaging/homebrew/coderhelm.rb.tmpl"

fail() {
  printf 'homebrew_formula: %s\n' "$*" >&2
  exit 1
}

[ $# -ge 1 ] || fail "usage: homebrew_formula.sh X.Y.Z [SHA256SUMS]"
version=${1#runner-}
version=${version#v}
printf '%s\n' "$version" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$' || fail "$1 is not X.Y.Z"
tag="runner-v$version"

tmp=$(mktemp -d "${TMPDIR:-/tmp}/coderhelm-formula.XXXXXX")
trap 'rm -rf "$tmp"' EXIT

if [ $# -ge 2 ]; then
  sums=$2
  [ -f "$sums" ] || fail "no file $sums"
else
  command -v cosign >/dev/null 2>&1 || fail "needs cosign to check the release's signature (brew install cosign)."
  get() {
    curl --proto '=https' --proto-redir '=https' --tlsv1.2 -fsSL --retry 3 "$@"
  }
  for f in SHA256SUMS SHA256SUMS.sigstore.json; do
    get -o "$tmp/$f" "https://github.com/$REPO/releases/download/$tag/$f" || fail "couldn't download $f for $tag"
  done
  ref=$(get "https://api.github.com/repos/$REPO/git/ref/tags/$tag" | tr -d '\n')
  sha=$(printf '%s' "$ref" | sed -n 's/.*"object"[[:space:]]*:[[:space:]]*{[^}]*"sha"[[:space:]]*:[[:space:]]*"\([0-9a-f]\{40\}\)".*/\1/p')
  case "$ref" in
    *'"type": "tag"'* | *'"type":"tag"'*)
      sha=$(get "https://api.github.com/repos/$REPO/git/tags/$sha" | tr -d '\n' \
        | sed -n 's/.*"object"[[:space:]]*:[[:space:]]*{[^}]*"sha"[[:space:]]*:[[:space:]]*"\([0-9a-f]\{40\}\)".*/\1/p') ;;
  esac
  printf '%s\n' "$sha" | grep -Eq '^[0-9a-f]{40}$' || fail "couldn't tell which commit $tag points to"
  cosign verify-blob --bundle "$tmp/SHA256SUMS.sigstore.json" \
    --certificate-identity "https://github.com/$REPO/.github/workflows/runner-release.yml@refs/tags/$tag" \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com \
    --certificate-github-workflow-repository "$REPO" \
    --certificate-github-workflow-ref "refs/tags/$tag" \
    --certificate-github-workflow-sha "$sha" \
    "$tmp/SHA256SUMS" >&2 || fail "the signature of $tag's SHA256SUMS doesn't verify"
  sums="$tmp/SHA256SUMS"
fi

sum_of() {
  s=$(awk -v f="coderhelm-$1.tar.gz" '$2 == f || $2 == "*" f { print $1 }' "$sums" | head -n 1)
  printf '%s\n' "$s" | grep -Eq '^[0-9a-f]{64}$' || fail "SHA256SUMS has no coderhelm-$1.tar.gz"
  echo "$s"
}

mac_arm=$(sum_of macos-arm64)
mac_x86=$(sum_of macos-x86_64)
linux_arm=$(sum_of linux-aarch64)
linux_x86=$(sum_of linux-x86_64)
sed -e "s/@VERSION@/$version/g" \
  -e "s/@SHA256_MACOS_ARM64@/$mac_arm/" \
  -e "s/@SHA256_MACOS_X86_64@/$mac_x86/" \
  -e "s/@SHA256_LINUX_AARCH64@/$linux_arm/" \
  -e "s/@SHA256_LINUX_X86_64@/$linux_x86/" \
  "$TEMPLATE" > "$tmp/coderhelm.rb"
! grep -q '@[A-Z0-9_]*@' "$tmp/coderhelm.rb" || fail "a placeholder is left in the formula"
cat "$tmp/coderhelm.rb"
