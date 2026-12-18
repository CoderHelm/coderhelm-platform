#!/usr/bin/env bash
# Finds a Rust Lambda build (gateway.zip, worker.zip) that can be used instead
# of building again, checks it, and copies it into <out>. Prints hit=true or
# hit=false for $GITHUB_OUTPUT (with built_at, build_run and from on a hit);
# anything that doesn't check out is a miss, and the caller builds
# (scripts/rust-build.sh). Never fails the job.
#
# A build is a "rust-build" artifact: the two zips and rust-build.json, which
# names the Rust inputs digest (scripts/rust-inputs.mjs), the commit, the run
# that compiled them and their sha256.
#
#   queue    <out> <inputs> <commit>  CI's merge-queue run (ci.yml, job
#                                     "lambdas") for exactly <commit>: the
#                                     run the commit landed on main with. Used
#                                     only when that run is ci.yml, on a queue
#                                     branch of main in this repository, and
#                                     succeeded; its build is for <commit> and
#                                     these inputs; and each zip carries
#                                     GitHub's build provenance attestation
#                                     signed by ci.yml for <commit> on a queue
#                                     branch of main, on GitHub's own runners.
#   deploy   <out> <inputs> <commit>  the queue build of <commit> as above, or
#                                     else the newest deploy run (deploy.yml)
#                                     on main with the same inputs digest (a
#                                     commit with no Rust change)
#   release  <out> <inputs> <commit>  the queue build of <commit> as above, or
#                                     else the deploy run that deployed
#                                     exactly <commit>, whose build is for
#                                     <commit> and these inputs
#
# A deploy run counts when it is deploy.yml itself, on main of this
# repository, started by a push to main, its schedule or by hand (or by CI's
# run on main, as deploys started before the merge queue built the
# Lambdas), and its
# "CDK Deploy" job succeeded (the run itself may still be releasing).
#
# Needs GH_TOKEN with actions:read (and attestations read, which a public
# repository's token has), gh, jq and sha256sum.
set -uo pipefail

mode=${1:-}
out=${2:-}
inputs=${3:-}
commit=${4:-}
repo=${GITHUB_REPOSITORY:?}

miss() {
  echo "Not reusing a build: $1" >&2
  echo "hit=false"
  exit 0
}

[ -n "$out" ] || miss "no output directory"
[[ "$inputs" =~ ^[0-9a-f]{64}$ ]] || miss "the Rust inputs digest is unknown"
case "$mode" in
  queue | deploy | release) [[ "$commit" =~ ^[0-9a-f]{40}$ ]] || miss "no commit" ;;
  *) miss "unknown mode $mode" ;;
esac

work=$(mktemp -d)

# Downloads run $1's rust-build into $work/$1 and checks its manifest against
# the inputs and, when $2 is given, the commit; then each zip's sha256.
fetch() {
  local run=$1 want_commit=${2:-} d m f want
  local n
  n=$(gh api "repos/$repo/actions/runs/$run/artifacts" --jq '[.artifacts[] | select(.name == "rust-build" and (.expired | not))] | length' 2>/dev/null || echo 0)
  [ "$n" = 1 ] || return 1
  d="$work/$run"
  gh run download "$run" -R "$repo" -n rust-build -D "$d" >/dev/null 2>&1 || return 1
  m="$d/rust-build.json"
  [ -f "$m" ] || return 1
  [ "$(jq -r .inputs "$m")" = "$inputs" ] || { echo "run $run built other Rust inputs" >&2; return 1; }
  if [ -n "$want_commit" ]; then
    [ "$(jq -r .commit "$m")" = "$want_commit" ] || return 1
  fi
  for f in gateway.zip worker.zip; do
    want=$(jq -r --arg f "$f" '.files[$f] // ""' "$m")
    [[ "$want" =~ ^[0-9a-f]{64}$ ]] || return 1
    [ -f "$d/$f" ] && [ "$(sha256sum "$d/$f" | cut -d' ' -f1)" = "$want" ] || return 1
  done
}

hit() {
  local run=$1 from=$2 m="$work/$1/rust-build.json"
  mkdir -p "$out"
  cp "$work/$run/gateway.zip" "$work/$run/worker.zip" "$out/"
  jq -r '"built_at=\(.built_at)\nbuild_run=\(.build_run)"' "$m"
  echo "from=$from"
  echo "Reusing the build from $from run $run (compiled in run $(jq -r .build_run "$m") at $(jq -r .built_at "$m"))" >&2
  echo "hit=true"
  exit 0
}

# The merge-queue run that tested <commit> and built its Lambdas, with each
# zip's attestation checked against that workflow, commit and queue branch.
from_queue() {
  local runs run sha f att
  runs=$(gh api "repos/$repo/actions/workflows/ci.yml/runs?event=merge_group&status=success&head_sha=$commit&per_page=20" --jq \
    ".workflow_runs[] | select(.path == \".github/workflows/ci.yml\" and .event == \"merge_group\" and (.head_branch | startswith(\"gh-readonly-queue/main/\")) and .head_repository.full_name == \"$repo\" and .conclusion == \"success\") | [.id, .head_sha] | @tsv" 2>/dev/null) \
    || { echo "could not list CI's merge-queue runs" >&2; return 0; }
  while IFS=$'\t' read -r run sha; do
    [ -n "$run" ] && [ "$sha" = "$commit" ] || continue
    fetch "$run" "$commit" || continue
    for f in gateway.zip worker.zip; do
      att=$(gh attestation verify "$work/$run/$f" --repo "$repo" \
        --signer-workflow "$repo/.github/workflows/ci.yml" \
        --source-digest "$commit" --deny-self-hosted-runners --format json 2>/dev/null) \
        || { echo "run $run: $f has no attestation from ci.yml for $commit" >&2; continue 2; }
      jq -e 'all(.[]; .verificationResult.signature.certificate.sourceRepositoryRef | startswith("refs/heads/gh-readonly-queue/main/"))' <<< "$att" >/dev/null \
        || { echo "run $run: $f was attested outside the merge queue of main" >&2; continue 2; }
    done
    hit "$run" "merge-queue"
  done <<< "$runs"
}

# Deploy runs on main whose CDK Deploy succeeded; for one commit when $1 is given.
from_deploy() {
  local query="branch=main&per_page=30" runs run sha ok
  [ -n "${1:-}" ] && query="branch=main&head_sha=$1&per_page=20"
  runs=$(gh api "repos/$repo/actions/workflows/deploy.yml/runs?$query" --jq \
    ".workflow_runs[] | select(.path == \".github/workflows/deploy.yml\" and .head_branch == \"main\" and .head_repository.full_name == \"$repo\" and (.event == \"push\" or .event == \"schedule\" or .event == \"workflow_dispatch\" or .event == \"workflow_run\")) | [.id, .head_sha] | @tsv" 2>/dev/null) \
    || { echo "could not list deploy runs" >&2; return 0; }
  while IFS=$'\t' read -r run sha; do
    [ -n "$run" ] || continue
    [ -n "${1:-}" ] && [ "$sha" != "$1" ] && continue
    ok=$(gh api "repos/$repo/actions/runs/$run/jobs?per_page=100" --jq '[.jobs[] | select(.name == "CDK Deploy" and .conclusion == "success")] | length' 2>/dev/null || echo 0)
    [ "$ok" -gt 0 ] 2>/dev/null || continue
    fetch "$run" "$sha" || continue
    hit "$run" "deploy"
  done <<< "$runs"
}

case "$mode" in
  queue) from_queue ;;
  deploy) from_queue; from_deploy ;;
  release) from_queue; from_deploy "$commit" ;;
esac

miss "no checked build for these inputs (mode $mode)"
