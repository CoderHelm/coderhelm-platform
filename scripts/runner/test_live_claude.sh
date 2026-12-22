#!/bin/sh
# Runs the runner's sandbox test with real Claude Code clients: the oldest
# the runner allows and a current one, each pinned by its checksum. No
# account and no model: the test answers for the model itself. CI only.
# Usage: test_live_claude.sh <scratch folder>, from services/.
set -eu

case "$(uname -s)-$(uname -m)" in
Linux-x86_64)
	target=linux-x64
	old=fd1172ecca607e3f91343afcbbc14021832f0bfbad0009891c9e5fbcc222ea590eafb59157b8be0276ea0a14afa968517c2da4be8edefe73c8297c7568307acd
	new=092ad78a603d990af70309687201ead99d25220131db7212aa5e37e115f2adb54255285c839516289734c218caf6be6baeab274c78cd57c9543c63a6eaefad8d
	;;
Darwin-arm64)
	target=darwin-arm64
	old=183f395f43a4ebbe9be61ba2545bd9959c674836f2c410d1a5ccf371f1e7e3353fcc0a932d53e41104040466b80908690958233f53e1fd688edfa5a81fd4e6d0
	new=21274d2ccb51b0b72797b500bd74a340dccc7fb65b97a53a6c734f15e19cdfa158ef71a314cb9d74d076e4dc26e5834e6fbae4b6d3bfde3cea845446451c3c02
	;;
*)
	echo "no pinned Claude Code for this machine" >&2
	exit 1
	;;
esac

sum() {
	if command -v sha512sum >/dev/null 2>&1; then sha512sum "$1"; else shasum -a 512 "$1"; fi | cut -d' ' -f1
}

try() {
	dir="$1/claude-$2"
	mkdir -p "$dir"
	curl -fsSL --retry 3 -o "$dir.tgz" "https://registry.npmjs.org/@anthropic-ai/claude-code-$target/-/claude-code-$target-$2.tgz"
	if [ "$(sum "$dir.tgz")" != "$3" ]; then
		echo "Claude Code $2 isn't the pinned file" >&2
		exit 1
	fi
	tar -xzf "$dir.tgz" -C "$dir"
	echo "Claude Code $2"
	CODERHELM_CLAUDE_BIN="$dir/package/claude" cargo test -p coderhelm-runner --lib -- \
		--ignored --nocapture --exact live_claude::a_run_writes_its_work_and_none_of_gits_own_files >"$dir.log" 2>&1 || {
		cat "$dir.log"
		exit 1
	}
	cat "$dir.log"
	grep -q "1 passed" "$dir.log"
}

try "$1" 2.1.341 "$old"
try "$1" 2.1.355 "$new"
