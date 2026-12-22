# The pull requests view

Every open pull request in a team's connected repositories, people's as much as CoderHelm's: where it is, who worked on it, the one state it is in, and what it needs next from whom. The dashboard's **Pull requests** page reads it from `GET /api/prs`.

## The record

One settings-table item per pull request (`pk` = team id, `sk = PRREC#<owner/repo>#<number>`), its body a JSON document written with a version check (`services/common/src/pr_record.rs`).

- **Written from the events CoderHelm already receives**, for every pull request: `pull_request`, `pull_request_review`, review and issue comments, `check_run`, `check_suite`, `status` and `push`. A `status` or `push` event finds its pull request through a pointer item by head commit (`PRRECHEAD#`) or branch (`PRRECREF#`).
- **Kept honest by a sync** (`services/worker/src/passes/pr_records.rs`): one GraphQL search per organization of every repository the installation can see, enabled for CoderHelm's work or not, CoderHelm's own included; nothing is filtered by author or label. It fills what events don't carry (the review decision, the branch's rules, conflicts, open conversations), adds pull requests opened before the install, and removes records of pull requests no longer open (only when the search was read to its end, and never one an event touched in the last hour).
- **Events and the sync never undo each other.** The sync never reopens a record an event closed; each field both write (state, title, draft, head, base, labels, review requests, reviews, review decision, checks, mergeability, auto-merge, the merge queue, size) keeps the time an event last wrote it, and the sync writes that field only when its search was read after that time. A queue, auto-merge or review change that lands while a page is in flight survives the page. The reviews and review requests the sync reads replace the record's lists, so a dismissed review leaves it. A list cut short by its page size is marked partial: a required check that may be on a later page reads as unknown, never as running. The review decision is also worked out at each review and review request event, and bypass and coverage use it only when it is newer than the last review.
- **No expiry while open.** A closed or merged pull request is kept for three days.
- **What it holds:** the author; who worked on it (committers, reviewers, commenters, and who asked CoderHelm); requested reviewers and teams; each person's latest review; the review decision; the checks on the head against the branch's required checks; conflicts; draft; open conversations; labels; links to stacked pull requests, to the same run's other pull requests (`plan_repos`, `repo_ci`) and to the ones named under the description's Compatibility heading; CoderHelm's run; a timeline of the newest events; and the wait ledger (who held the turn, and since when).

## History, the change log and the nightly snapshot

What the org overview reads, kept so the page never has to be migrated (`services/common/src/pr_history.rs`).

- **Every duration starts at ready for review**: when the pull request left draft, or its creation when it never was one. Human review leaves out the author, CoderHelm and every other bot.
- **The change log.** Each record keeps its turn changes (who held the turn, the state and the turn, and since when; the plain status is read from the state), every review submitted (people's and CoderHelm's, marked human or not), every review request with when it was taken back, and the head's checks turning red, pending or green. Time in each plain status and time waiting on a person are read from it.
- **History.** When a pull request merges or closes, its history row (`sk = PRHIST#<owner/repo>#<number>`) is written and kept 400 days: ready, first human review, CoderHelm's first review, final approval, merge or close and who merged, rounds of changes requested, size, author type, CoderHelm's part (author, fixer, reviewer or none) with its runs and review sessions, the change log, and links.
- **Reverts and follow-ups.** A merged revert ("Reverts owner/repo#n") marks the pull request it reverts; a merged pull request that names an earlier merged one within 14 days of its merge marks it as followed up. Both are labeled a proxy for a failed change.
- **Every pull request, whoever wrote it.** Nothing filters to CoderHelm's pull requests: the webhooks write people's, bots' and CoderHelm's alike, and the sync keeps every author in the team's connected repositories.
- **The history backfill.** At install and on every hourly reconcile, each organization's closed and merged pull requests of the last 14 months are read into history, a month at a time from the newest, at most 5 search pages per organization per sweep. A held budget or GitHub's rate limit pauses it with the reason and the time; the next sweep resumes from the stored page cursor. Once all 14 months are read, each sweep reads the pull requests closed since its last day. The list shows the progress per organization, with the history rows read per repository.
- **The nightly snapshot** (`sk = PRSNAP#<scope>#<day>`, kept 400 days), once a day per team and per org and repository (the first 300): open pull requests by plain status and turn, how many are past the scope's p85, arrivals, merges (by author type), closed without merging, reviews asked and done, reverts, and the percentiles: cycle time p50, p85 and p95 over 90 days, first human review p50 and p85 over 8 weeks, and each plain status's p85 (for nudges). A repository with fewer than 30 merges in 90 days uses its org's percentiles and says so; an org with less than 8 weeks of history is marked young, so the page shows external bands instead. The job reads only the team's own records and history (at most 25,000 history rows) and makes no GitHub requests.

## One state per pull request

`services/common/src/pr_needs.rs` decides the state from the facts, first match wins: merged, closed, in the merge queue, left the queue, CoderHelm working, needs a decision, draft, waiting on another pull request, conflicts, checks failing, changes requested, re-review, needs a reviewer, needs review, needs a code owner, open conversations, checks running, ready with auto-merge on, ready to merge. A pull request whose facts aren't known yet is **not synced yet** (`unknown`): shown and counted, never dropped.

Each state has a turn (a person, CoderHelm, the machines, or done) and one sentence that names the block, who acts, and the rule's source when a rule is the reason (the repository's rule, CODEOWNERS, a required check, the team's own rule). "Ready" is said only when every requirement is met.

The same function is the merge gates' decision: the run's pull request watch stores the standing it decides (`run_standing`), and the reviewer's auto-merge gate merges only what it says is ready. The list, the run page and the gate can't disagree.

## One plain status per pull request

Every open pull request also has one plain status (`pr_needs::Status`), worked out once from its state and used everywhere a person reads it: Ready to merge, CoderHelm needs an answer, Waiting for a review, Changes asked for, Checks failing, Has conflicts, Waiting on another pull request, Checks running, CoderHelm is working on it, Merging on its own, Draft, Forgotten (nobody has worked on it for 30 days) and Not read yet. "Ready to merge" carries who approved it (`approval`): a person, CoderHelm's review only, GitHub, or nobody when the repository requires no review. Who has to act is a separate fact (`turn`, `next.from`): a bot's pull request waits on anyone on the team, and CoderHelm's on the person who asked for it.

## The API

- `GET /api/prs`: filters `org`, `repo`, `turn` (`you`, `person`, `coderhelm`, `machines`, `done`), `state`, `status` (plain statuses, comma separated: what an overview group opens), `person`, `q`, `view` (`my_turn`, `coderhelm_working`, `needs_decision`, `ready`, `stale`, by plain status); `limit` (up to 200) and `cursor`, with `next` on the response. Counts by turn, state, plain status, repository, organization and view come over the scope before the other filters. Links from the old overview keep working: `stage=` opens the statuses it meant, `past=p85|p95` the ones open longer than that.
- `GET /api/prs/overview`: where every open pull request is in plain words, the merge rate and the trends (`docs/pull-requests/api_contract.md`).
- `GET /api/prs/detail?repo=&number=`: the row, the path to merge, the wait ledger and the timeline with CoderHelm's runs.

Both need the "view" capability. The team is always the session's; a record of another team never reaches a row (`docs/incidents/xw_every_open_pr_has_one_state.md`).

## Cost

- Reading the list costs no GitHub requests: it reads the team's records, its runs on them (one batched read) and the reviewer's records, and reuses them for 10 seconds per installation and team.
- The sync spends from the installation's shared GitHub budget as `sweep:dashboard_prs`: at most 60 requests an hour: at most 10 pages of 30 open pull requests and 5 pages of closed ones per organization each time, once an hour per team, once at install, and once when the page finds the team's first read never finished (an install from before this view): that ask is claimed so one goes out per ten minutes, and the page shows the read's progress, repositories read of all. It runs only while the budget leaves the runs their share.
- Each webhook costs one read and one write of its record.

## Getting any pull request ready to merge

`common::pr_care` keeps one record per pull request (`PRCARE#<repo>#<number>` in the settings
table): whether it is on, what CoderHelm is doing, what is red and whose fault that is, the tries
per failure and the status comment's id.

- **Start and stop** (`gateway/src/routes/pr_care.rs`): the dashboard, the API, the MCP tools and a
  comment all go through `start` and `stop`. GitHub answers whether the person may: only
  someone with write access can start it; who started it and the author can always stop it.
  An answer (from the page, the API, the MCP tools or `@coderhelm <answer>`) passes the same checks
  and goes on from where CoderHelm handed over; every later round is told it, under the rules. Forks, default and protected branches and archived repositories are
  refused with the reason. A stop marks the record first, then cancels the run.
- **Looks** (`worker/src/passes/pr_care.rs`): a webhook only queues a look. The look reads GitHub and
  `pr_care::next` picks one thing: resolve the conflict, fix the checks, answer the review comments,
  wait, or hand over. A sweep makes up for a webhook that never came.
- **The work** is the same as on CoderHelm's own pull requests: the CI, feedback and conflict rounds,
  on a run record marked `kept_pr`. Queries that look for CoderHelm's own pull requests leave those
  records out (`pr_care::NOT_KEPT`).
- **The gate** (`worker/src/clients/kept.rs` and `GitHubClient`): while such a run works, every write
  to GitHub passes one check. Right before a push it reads the pull request, the
  branch's protection, the head and last the record, and refuses when it is a fork or a protected
  branch, when someone pushed, when the care is off, or when any of it can't be read. It also refuses
  any forced update, a workflow file, and a change that makes a check ask less. Titles, labels, reviews, merges
  and other branches can't be touched at all.
- **Limits**: eight pushes, three tries at the same failure, two rounds over the same comments. Then
  it hands over with what it tried. A person's push gives it a fresh start.
- **Settings**: `PRCARE_MINE#<login>` (off until the person turns it on) and `PRCARE_REPO#<repo>`
  (allowed until an admin forbids it).
