#!/usr/bin/env bash
# Builds the Rust Lambdas (gateway, worker) the one way the merge queue, the
# deploy and the release all use, into <out>/gateway.zip and <out>/worker.zip.
# The toolchain is services/rust-toolchain.toml; the caller installs it, zig
# and cargo-zigbuild 0.24.0 (.github/actions/lambda-toolchain). This file is
# part of the Rust inputs digest (scripts/rust-inputs.mjs): changing how the
# Lambdas are built makes the next deploy and release build again.
#
# With a binary named, builds only that one, so the two can build side by
# side on two machines (CI's merge queue does). Features still resolve for
# the whole workspace (--workspace, the target flag only picks what to
# compile), exactly as when both are built together and as CI tests them,
# so each binary is the same either way.
#
#   bash scripts/rust-build.sh <out> [gateway|worker]
set -euo pipefail

out=$(mkdir -p "${1:?usage: rust-build.sh <out> [gateway|worker]}" && cd "$1" && pwd)
root=$(cd "$(dirname "$0")/.." && pwd)
case "${2:-}" in
  "") bins=(gateway worker) ;;
  gateway | worker) bins=("$2") ;;
  *) echo "unknown binary $2 (gateway or worker)" >&2; exit 1 ;;
esac

v=$(cargo-zigbuild --version 2>/dev/null | awk '{print $2}' || true)
[ "$v" = "0.24.0" ] || { echo "cargo-zigbuild 0.24.0 is needed (found ${v:-none})" >&2; exit 1; }

targets=()
for b in "${bins[@]}"; do targets+=(--bin "$b"); done
(cd "$root/services" && cargo zigbuild --locked --workspace --release --target aarch64-unknown-linux-musl "${targets[@]}")

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
for b in "${bins[@]}"; do
  cp "$root/services/target/aarch64-unknown-linux-musl/release/$b" "$tmp/bootstrap"
  rm -f "$out/$b.zip"
  (cd "$tmp" && zip -q -X "$out/$b.zip" bootstrap)
  rm "$tmp/bootstrap"
done
