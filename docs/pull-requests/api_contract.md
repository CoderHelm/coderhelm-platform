# /api/prs contract (platform PR and dashboard PR share this)

All times are RFC 3339 UTC strings. All example data invented (acme/web, octocat, the bookstore).

## GET /api/prs

Query (all optional): `org`, `repo` (owner/name), `turn` (you|person|coderhelm|machines|done),
`state` (one State code, or several joined by ","), `person` (a GitHub login: involves),
`q` (free text: title, repo, number, author, branch), `view` (my_turn|coderhelm_working|needs_decision|ready|stale),
`limit` (1..200, default 100), `cursor` (opaque string from `next`).

Team comes from the session only. 404 from an older backend means "not served yet".

```json
{
  "prs": [PrRow],
  "total": 37,
  "next": "o:100" ,
  "counts": {
    "turn":  {"you": 2, "person": 9, "coderhelm": 4, "machines": 6, "done": 1},
    "state": {"needs_review": 5, "checks_failing": 2, "unknown": 1},
    "repo":  {"acme/web": 20, "acme/api": 17},
    "org":   {"acme": 37},
    "views": {"my_turn": 2, "coderhelm_working": 4, "needs_decision": 1, "ready": 3, "stale": 2}
  },
  "viewer": "octocat",
  "synced_at": "2026-01-10T12:00:00Z",
  "sources": [{"name": "webhooks", "read": "ok", "detail": ""}, {"name": "reconcile", "read": "ok", "detail": "acme: 37 open pull requests read"}]
}
```
`counts` are over the scope (org/repo) BEFORE the turn/state/person/q/view filters, so the strip and the saved views always show their totals. `total` is after filters.

### PrRow
```json
{
  "key": "acme/web#318",
  "org": "acme", "repo": "acme/web", "number": 318,
  "title": "Round cart totals per currency",
  "url": "https://github.com/acme/web/pull/318",
  "author": {"login": "coderhelm[bot]", "coderhelm": true},
  "for": "octocat",
  "draft": false, "base": "main", "head": "fix/cart-rounding",
  "created_at": "...", "updated_at": "...",
  "state": "checks_failing",
  "state_label": "Checks failing",
  "stage": "blocked",
  "ready_at": "...",
  "turn": "coderhelm",
  "next": {"code": "checks_failing", "text": "Checks fail on lint: CoderHelm is fixing them, round 2.", "from": ["coderhelm"], "since": "...", "rule": "required_check"},
  "modifiers": ["stale", "stacked", "agent_authored", "large"],
  "people": [{"login": "octocat", "roles": ["requester", "reviewer"], "coderhelm": false}],
  "checks": {"total": 12, "passed": 10, "failed": 1, "running": 1, "required_failed": ["lint"], "known": true},
  "reviews": {"approvals": 1, "required": 2, "changes_requested_by": [], "requested": ["mara"], "coderhelm_verdict": "APPROVE"},
  "conflict": false,
  "open_threads": 0,
  "labels": ["hotfix"],
  "size": {"additions": 240, "deletions": 31},
  "last_action": {"actor": "coderhelm", "text": "pushed 2 commits", "at": "..."},
  "coderhelm": {"run_id": "...", "session_id": "...", "round": 2, "working": true, "what": "Fixing CI"},
  "links": [{"kind": "depends", "repo": "acme/api", "number": 12, "url": "https://github.com/acme/api/pull/12", "state": "needs_review"}],
  "waiting_since": "..."
}
```
`from` entries: `coderhelm`, `ci`, `queue`, `nobody`, `person:<login>`, `team:<org>/<slug>`, `author`.
`rule`: `repo_rule` | `codeowners` | `required_check` | `team_rule` | `branch_rule` | null.
`turn`: "you" when the viewer's login is in `from` (or is the author on an author turn).

### States (exactly one per PR, first match wins)
merged, closed, in_queue, left_queue, coderhelm_working, needs_decision, draft, waiting_on_pr,
conflicts, checks_failing, changes_requested, re_review, needs_reviewer, needs_review,
needs_code_owner, open_threads, checks_running, ready_auto_merge, ready_to_merge, unknown.

Turn per state: merged/closed = done; in_queue/checks_running/ready_auto_merge/unknown = machines;
coderhelm_working = coderhelm; the others = person or coderhelm (per PR, from `next.from`).

## GET /api/prs/detail?repo=acme/web&number=318
```json
{
  "pr": PrRow,
  "checklist": [{"key": "checks", "mark": "done|waiting|blocked|none", "text": "Required checks 12 of 12 pass", "source": "required_check"}],
  "ledger": {"open_secs": 97200, "spans": [{"who": "person:mara", "from": "...", "to": "...", "secs": 3600}], "totals": [{"who": "coderhelm", "secs": 2820}]},
  "timeline": [{"at": "...", "actor": "octocat", "coderhelm": false, "kind": "review", "text": "approved", "run_id": null}],
  "runs": [{"run_id": "...", "title": "Fix CI (lint)", "status": "running", "started_at": "...", "ended_at": null, "url": "/runs/detail?id=..."}],
  "synced_at": "..."
}
```
`kind`: opened, pushed, review, comment, check, queue, run, label, ready, draft, merged, closed, reviewers, state.
Timeline events with a `run_id` belong to that run's collapsible block. 404 when the PR isn't the team's.


## Stages (the overview's strip), from `common::pr_needs::stage_of`
`draft`, `first_review`, `in_review`, `blocked`, `coderhelm_working`, `approved` (null once merged or closed).
first_review = needs_reviewer/needs_review with no human review yet; in_review = the same after one, plus changes_requested, re_review, needs_code_owner, open_threads;
blocked = conflicts, checks_failing, waiting_on_pr, left_queue, needs_decision, unknown; approved = in_queue, checks_running, ready_auto_merge, ready_to_merge.
Every age and duration starts at `ready_at` (left draft, else created). Human review excludes the author, CoderHelm and every `[bot]`.

## Stored shapes the overview reads (shared Rust types; do not fork them)
All settings-table rows, `pk` = team id, body JSON in `doc`. Types live in `services/common/src/pr_record.rs` and `services/common/src/pr_history.rs`.

- Current row `PRREC#owner/repo#000318` (`pr_record::PrRecord`), no expiry while open, 3 days after close. Adds to the fields above:
  `ready_at`, `spans[] {who, state, turn, stage, from}` (the state and turn change log, newest 80),
  `review_log[] {who, state, sha, at, human, has_body}`, `request_log[] {who, at, removed_at}`,
  `check_log[] {rollup: red|pending|green, at}` (newest 150 each),
  `coderhelm {run_id, session_id, run_ids[], session_ids[]}`, `links[] {kind: stack_base|stack_child|plan|depends|contract|references|reverts, repo, number}`.
- History `PRHIST#owner/repo#000318` (`pr_history::History`), written on merge or close, kept 400 days:
  `repo, number, title, author, author_type (person|coderhelm|bot), created_at, ready_at, first_human_review_at, first_coderhelm_review_at, final_approval_at,
  merged, merged_at, closed_at, merged_by, changes_rounds, additions, deletions, coderhelm_role (author|fixer|reviewer|none), run_ids[], session_ids[], requester,
  spans[], review_log[], request_log[], check_log[], links[], reverted_by: [repo, number, at] | null, follow_ups: [[repo, number, at]]`.
  Helpers: `cycle_secs()`, `first_review_secs()`, `waiting_on_person_secs()`, `reworked()` (revert or follow-up within 14 days; a proxy).
  Attribute `closed_at` (number) for range filters; `pr_history::all_since(team, since)`.
- Daily snapshot `PRSNAP#<scope>#YYYY-MM-DD` (`pr_history::Snapshot`), scope = `acme` (org) or `acme/web`, kept 400 days, written nightly per team (first 300 repos):
  `scope, day, stages {stage: n}, turns {turn: n}, open, past_p85, arrivals, merges, closed_unmerged, review_requests, reviews_done, reverts, merges_by {author_type: n},
  pct {cycle: [p50,p85,p95] secs over 90 days, first_review: [p50,p85] over 8 weeks, stage_p85 {stage: secs}, merged}, inherited (repo under 30 merges uses the org's), young (org under 8 weeks: show external bands)`.
  Weekly counts are the 7 days to the snapshot. `pr_history::snapshots_of(team, scope, since_day)` reads them oldest first.
