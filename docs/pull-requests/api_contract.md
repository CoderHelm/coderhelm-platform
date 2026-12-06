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
    "first_read": {"reading": true, "repos_read": 3, "repos_total": 7, "done": false, "outcome": null},
  "backfill": [{"owner": "acme", "months_read": 9, "months_total": 14, "done": false, "paused_until": null, "paused_why": null, "repos": {"acme/web": 212, "acme/api": 97}, "updated_at": "..."}],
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

## First read (`first_read`)
`GET /api/prs` and `GET /api/prs/overview` return `first_read {reading, repos_read, repos_total, done, outcome}`: the team's first read of every open pull request in every repository the installation can see (`PRFIRST`, `pr_record::FirstRead`). While `reading`, the page says "reading your repositories (repos_read of repos_total)"; `repos_read` moves an organization at a time. A read with nothing to read ends done with `outcome` saying why (`no repositories to read`, `GitHub is not connected`), and the page says that instead of reading. A page GitHub answered only in part (a pull request returned null, or an error not naming one refused field) never counts the listing complete: those pull requests are read from the REST list of each repository's open pull requests, and nothing is removed unless the listing is whole. When the read never finished and nothing asked for it in the last ten minutes (an install from before this view), the request asks the worker for it (`PrRecordsSync`), claimed with a conditional write so one ask goes out at a time.

## History backfill (every pull request, whoever wrote it)
At install and on every hourly reconcile, the worker reads each organization's closed and merged pull requests, a month at a time from the newest, 14 months back (`PRBACKFILL#<owner>` holds the progress, `pr_history::Backfill`), into history rows. People's, bots' and CoderHelm's pull requests alike: the only filter is the repositories the installation can see (every repository row of the team, enabled for CoderHelm's work or not). At most 5 search pages per organization per sweep under `sweep:dashboard_prs` (60 requests an hour); a held budget or GitHub's rate limit pauses it (`paused_until`, `paused_why`) and the next sweep resumes from the stored page cursor. `GET /api/prs` returns the progress as `backfill`, with history rows written per repository.

## Health signals (from "Org pull request health signals")
On the current row (`PrRecord`):
- `last_author_action_at`, `last_reviewer_action_at`, `last_bot_event_at`: separate clocks. Bots, CI and CoderHelm move only the third, so a pull request only bots touch still reads idle.
- `files[]` (the sync reads up to 100 paths), `drift_behind`, `drift_overlap`: commits pushed to its base since its last push, and those touching its files (from the push's own file lists; reset by a push to the pull request).
- `check_attempts[] {name, sha, conclusion, at}`: every completed attempt; `pr_record::flaky_checks()` = failed then passed on the same commit.
- `category` (`feature` | `dependency` | `security`) and `severity` (`critical` | `high` | `moderate` | `low` | ""), from the author, labels and title. The SLA clock starts at `ready_at`.

On the history row (`History`):
- `coverage`: `human_approved` | `ai_only` | `non_owner_on_owned` | `bypass_or_exempt` | `no_review` (`pr_history::coverage_of`).
- `bypass`: the rule a merge went past ("merged before the required review", "merged with changes requested", "merged with required checks failing: ...", "merged while the branch's rules blocked it") or null; `merged_by_type` (`person` | `coderhelm` | `bot`), so CoderHelm's own bypasses show.
- `follow_ups[] {repo, number, at, reason}`: suspects, never cause, each with its reason; `reverted_by` is the certain link.
- `category`, `severity`, `flaky_checks[]`, `drift_behind`, `drift_overlap`.
- `run_outcome`: one of `first_try`, `after_fixes`, `rerun_only`, `gave_up`, `blocked`, `stopped` (`common::pr_runs::outcome`, from the run's recorded ending), and `stop_reason`, its ending code. Written when the pull request closes and again by the nightly reconcile for a run that ends later.
- `cost_micro_usd`: the pull request's runs' recorded cost together; `files[]` (up to 300), for single-reviewer paths and sensitive-path merges.

## Recorded at the source (`ya_overview_signals_recorded`)
- Default-branch CI `PRMAINCI#owner/repo` (`pr_ci::MainCi`), one per repository, from every `check_run`, `status` and `workflow_job` webhook on the default branch: the current head's checks, red `episodes[] {from, to, sha, checks, fixed_sha}` (newest 500, 400 days) and runner waits `queue[] {at, secs, label}` (`started_at` minus `created_at`, newest 2,000). A pull request is blocked by main when a check failing on it is failing on main now (`pr_ci::blocked_by_main`).
- Findings `PRFINDINGS#owner/repo#000318` (`pr_findings::PrFindings`), written by the reviewer each time it stores a review: each finding's tier (p0 blocking, p1 high, p2 other), when it was raised, acknowledged by a person, followed by a change to its lines, verified fixed (the reviewer found it gone at a later head), or dismissed (answered without a change).
- Settings `PRSETTINGS` (`pr_settings::PrSettings`), `GET`/`PUT /api/prs/settings` (changing needs agent settings): sensitive path patterns per repository (default `**/auth/**`, `**/payments/**`, `**/secrets/**`, `**/infra/**`, `**/migrations/**`), the SLA days, `digest {enabled, channel: slack|teams|email, to[]}` and `nudges {enabled}`, both off by default.
- Security alerts: open Dependabot findings with no pull request, from the security findings CoderHelm already keeps (`SECFINDING#`). Code scanning reads as `needs_permission` until the app holds the security events permission.

## Digest and nudges (`worker::passes::pr_notify`, both opt-in)
- Weekly digest: Monday from 13:00 UTC, once per ISO week (`PRDIGEST#<week>` claim), the overview read through the same `pr_overview_read::read` the page uses. Slack or Teams go to the team's update channels; email only to listed addresses that belong to team members.
- Nudges: a private email to the member whose GitHub login holds the turn, at the stage's p85 (the latest repository snapshot), then two and four working days later, then never again for that stage (`PRNUDGE#owner/repo#000318`); skipped when a person acted in the last working day.

Not stored yet (follow-ups): CODEOWNERS file versions (so `non_owner_on_owned` reads only GitHub's review decision today), policy events from the rule-suites API and audit log, KEV and EPSS beyond what security findings carry, a nightly flaky-check index, and review comment counts.

## Ordering and freshness (since the review of #985)
- `PrRecord.head_repo`: the head branch's repository. Stack links join head and base inside the same repository only, so a fork's branch never stacks the repository's pull requests.
- `PrRecord.decision_at`: when `review_decision` was read by the sync or worked out at a review or review request event; `decision_fresh()` says it is at least as new as the last review and request. History's `coverage` and `bypass` use the decision only when it is fresh.
- `PrRecord.checks_partial`, `threads_partial`: the sync's list was cut at its page size (100). A required check that may be on a later page makes the checks unknown, never running; conversations that may be on a later page make a conversation rule `unknown`.
- The sync never reopens a record an event closed, and it writes each field only when its search was read after the last event that wrote that field (`field_at`, one time per field: state, title, draft, head, base, labels, requested, reviews, review_decision, checks, conflict, auto_merge, queue, size). Reviews and review requests the sync reads replace the record's lists.
- `History.source`: `events` or `search`. A search row never thins an events row: `pr_history::merge` keeps the events row and fills only its empty fields.
- The detail endpoint decides with the same linked records as the list (`pr_view::decided`, `pr_view::detail_of`).
