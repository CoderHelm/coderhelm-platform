# The pull requests view

Every open pull request in a team's connected repositories, people's as much as CoderHelm's: where it is, who worked on it, the one state it is in, and what it needs next from whom. The dashboard's **Pull requests** page reads it from `GET /api/prs`.

## The record

One settings-table item per pull request (`pk` = team id, `sk = PRREC#<owner/repo>#<number>`), its body a JSON document written with a version check (`services/common/src/pr_record.rs`).

- **Written from the events CoderHelm already receives**, for every pull request: `pull_request`, `pull_request_review`, review and issue comments, `check_run`, `check_suite`, `status` and `push`. A `status` or `push` event finds its pull request through a pointer item by head commit (`PRRECHEAD#`) or branch (`PRRECREF#`).
- **Kept honest by a sync** (`services/worker/src/passes/pr_records.rs`): one GraphQL search per organization of the team's connected repositories. It fills what events don't carry (the review decision, the branch's rules, conflicts, open conversations), adds pull requests opened before the install, and removes records of pull requests no longer open (only when the search was read to its end, and never one an event touched in the last hour).
- **No expiry while open.** A closed or merged pull request is kept for three days.
- **What it holds:** the author; who worked on it (committers, reviewers, commenters, and who asked CoderHelm); requested reviewers and teams; each person's latest review; the review decision; the checks on the head against the branch's required checks; conflicts; draft; open conversations; labels; links to stacked pull requests, to the same run's other pull requests (`plan_repos`, `repo_ci`) and to the ones named under the description's Compatibility heading; CoderHelm's run; a timeline of the newest events; and the wait ledger (who held the turn, and since when).

## One state per pull request

`services/common/src/pr_needs.rs` decides the state from the facts, first match wins: merged, closed, in the merge queue, left the queue, CoderHelm working, needs a decision, draft, waiting on another pull request, conflicts, checks failing, changes requested, re-review, needs a reviewer, needs review, needs a code owner, open conversations, checks running, ready with auto-merge on, ready to merge. A pull request whose facts aren't known yet is **not synced yet** (`unknown`): shown and counted, never dropped.

Each state has a turn (a person, CoderHelm, the machines, or done) and one sentence that names the block, who acts, and the rule's source when a rule is the reason (the repository's rule, CODEOWNERS, a required check, the team's own rule). "Ready" is said only when every requirement is met.

The same function is the merge gates' decision: the run's pull request watch stores the standing it decides (`run_standing`), and the reviewer's auto-merge gate merges only what it says is ready. The list, the run page and the gate can't disagree.

## The API

- `GET /api/prs`: filters `org`, `repo`, `turn` (`you`, `person`, `coderhelm`, `machines`, `done`), `state`, `person`, `q`, `view` (`my_turn`, `coderhelm_working`, `needs_decision`, `ready`, `stale`); `limit` (up to 200) and `cursor`, with `next` on the response. Counts by turn, state, repository, organization and view come over the scope before the other filters.
- `GET /api/prs/detail?repo=&number=`: the row, the path to merge, the wait ledger and the timeline with CoderHelm's runs.

Both need the "view" capability. The team is always the session's; a record of another team never reaches a row (`docs/incidents/xw_every_open_pr_has_one_state.md`).

## Cost

- Reading the list costs no GitHub requests: it reads the team's records, its runs on them (one batched read) and the reviewer's records, and reuses them for 10 seconds per installation and team.
- The sync spends from the installation's shared GitHub budget as `sweep:dashboard_prs`: at most 30 requests an hour, at most 10 pages of 30 pull requests per organization each time, once an hour per team and once at install. It runs only while the budget leaves the runs their share.
- Each webhook costs one read and one write of its record.
