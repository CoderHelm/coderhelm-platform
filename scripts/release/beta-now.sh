#!/usr/bin/env bash
# A beta of the commit main's hosted deploy shipped, now: one command.
#
# Finds the newest run of deploy.yml on main of the repository whose "CDK
# Deploy" job succeeded, and starts auto-release.yml by hand with mode beta
# and that commit. A person's beta never waits for the gap between betas
# (BETA_GAP_HOURS), and when main has moved on since, auto-release.yml cuts
# it in that commit's own deploy run, so the release is signed for exactly
# the deployed commit. Nothing is released twice: a commit that already has
# a release is skipped by the plan.
#
#   scripts/release/beta-now.sh [-R owner/repo] [--dry-run]
#
# Needs gh, signed in with permission to run the repository's workflows.
set -euo pipefail

repo=${GITHUB_REPOSITORY:-CoderHelm/coderhelm-platform}
dry=false
while [ $# -gt 0 ]; do
  case "$1" in
    -R | --repo) repo=${2:?-R needs owner/repo}; shift 2 ;;
    --dry-run) dry=true; shift ;;
    -h | --help) sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

# Deploy runs on main of this repository, newest first, as id<TAB>commit.
runs=$(gh api "repos/$repo/actions/workflows/deploy.yml/runs?branch=main&per_page=30" --jq \
  ".workflow_runs[] | select(.head_branch == \"main\" and .head_repository.full_name == \"$repo\" and (.event == \"push\" or .event == \"schedule\" or .event == \"workflow_dispatch\" or .event == \"workflow_run\")) | [.id, .head_sha] | @tsv")

commit="" run=""
while IFS=$'\t' read -r id sha; do
  [ -n "$id" ] || continue
  ok=$(gh api "repos/$repo/actions/runs/$id/jobs?per_page=100" --jq '[.jobs[] | select(.name == "CDK Deploy" and .conclusion == "success")] | length')
  if [ "$ok" -gt 0 ]; then commit=$sha run=$id; break; fi
done <<< "$runs"

if ! [[ "$commit" =~ ^[0-9a-f]{40}$ ]]; then
  echo "No successful CDK deploy of main found in the newest deploy runs: nothing to release." >&2
  exit 1
fi
echo "Deployed: $commit (deploy run $run)"

if [ "$dry" = true ]; then
  echo "Would run: gh workflow run auto-release.yml -R $repo --ref main -f mode=beta -f commit=$commit"
  exit 0
fi
gh workflow run auto-release.yml -R "$repo" --ref main -f mode=beta -f commit="$commit"
echo "Started auto-release.yml (mode beta, commit $commit): https://github.com/$repo/actions/workflows/auto-release.yml"
