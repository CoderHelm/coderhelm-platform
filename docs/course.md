# Navigator

Navigator is CoderHelm's project manager. It shows the team's Jira sprint (or a kanban board) with where every ticket is, holds work to the order the team sets, says what is stuck and why, and suggests what to do. This page is the internal reference for the engine. The code reading (inferred order, stuck detection, suggestions) is a separate module behind `common::course_model::CourseBrain`; the engine ships with `NoBrain`, so the page shows every fact and every binding rule and infers nothing until that lands.

## One engine

Ordering already existed twice: a plan's task that waits on another task (`plan_dependents`, released when that task's pull request merges) and a run waiting on the change its ticket builds on (`change_wait`, status `awaiting_change`). Navigator does not add a third mechanism. All of them are **rules** in one store, `common::order_rules`, told apart by `source`:

| Source | What it is | Binding | Who releases the work |
|---|---|---|---|
| `person` | Added in Navigator, Chat or an AI tool | yes | the gates below |
| `coderhelm_suggested` | Read from the code | only after a person accepts | the gates below |
| `jira_link` | A Jira "blocks" link | yes | the gates below |
| `plan` | A plan task waiting on another task | yes | `plan_dependents`, unchanged |
| `change_wait` | A run waiting on a change | yes | `change_wait`, unchanged |

How the old orderings were folded in without changing what they do:

- **One definition.** Which tasks wait on a task is `order_rules::released_by`; `plan_dependents::dependents_to_release` calls it. The release itself is still the task rows' (`PLAN_TICKET#` links, `status = waiting`, `PlanTaskContinue`).
- **Written and read as rules.** When a plan's state is refreshed (`worker/passes/plan_sync.rs`) its task waits are written as `plan-<plan>-<task>` rules; plans from before are read from their task rows (`plan_rules`) when Navigator reads. `change_wait::begin` writes `wait-<subject>-<object>`; a run already waiting is read from its `waiting_change` field (`from_dependency`). New `Dependency` fields default empty, so old rows read and say what they always said.
- **Never held twice.** The gates ignore `plan` and `change_wait` rules: the task is still "waiting" and the run is still `awaiting_change`, which already hold the work.
- **Loops across all of them.** The cycle check runs over every binding rule, so a person's rule that would close a loop with a plan's wait is refused. A plan or wait rule that would close a loop with a person's rule is left out of the store (logged) and the plan's own wait is unchanged.

Storage is the settings table: `ORDER#<id>` (one JSON document per rule), a guard row `ORDERVER` bumped in the same transaction as every write, so two writes that each pass the loop check but together close a loop cannot both land.

## Rules

`start_after` (condition `merged`, `on_staging`, `in_production`), `deploy_after` (`on_staging`, `in_production`), `parallel_with`, `after_sprint_out`. A loop is checked over three steps per ticket (start, merge, deploy): a start waits on the other's merge or deploy, a deploy rule holds the subject's merge until the other is deployed, and a ticket's own start precedes its merge precedes its deploy. So "B starts after A merges" together with "A's merge waits for B's deploy" is refused. `after_sprint_out` waits on every other sprint ticket.

A rule that cannot be judged (no deploy signal, a sprint nobody read) is **unknown** and holds the work, saying why. A deploy rule can carry `fallback_merged`, set only by a person, which counts "merged" as enough when deploys are unknown.

## Gates

- **Run start** (`worker/passes/order_gate.rs`, called in `orchestrate_ticket` right after the run record is written). Unmet binding start rules put the run in `awaiting_change` with a `Dependency` that carries the rule id and the words; the ticket hears one note. `change_wait::check_one` reads the ticket's rules again (`order_settle`) on every pull request event of the team, every deploy event, a person's change of the order (a rule added or removed, Start now, a different ticket to wait for), the 15-minute sweep and the self-heal sweep, and resumes the run when they hold, or when a person removes the rule. The first check to write `wait_released_at` sends the run on, so two at once start it once. While it waits, `waiting_change` follows the rule that holds it now. A rule added once the run has started doesn't pause it, and the answer says so. The gateway's trigger gate already treats `awaiting_change` as in flight, so the same ticket does not start twice.
- **Merge** (`await_merge::evaluate`, before the merge queue entry and the merge call). A binding deploy rule on a ticket the pull request is for (its title, branch, or its run's ticket) holds the merge; the gate state is `held_deploy_order` and the PR status comment says what it waits on. It is read again on the gate's slow timer.
- A failure to read the rules never holds anything.

## Facts: merged and deployed (`common::course_state`)

- A merge of **any** pull request is written down against the tickets in its title and branch (and its run's ticket), before waiting runs are asked to read again (`course_hooks::on_merge`). Merges from before come from the team's runs.
- A deploy is written down from `deployment_status` events and from completed deploy workflow runs of anyone (`course_hooks::on_deploy`): the newest success per repository and environment. The existing deploy analytics are untouched: they still count only deploys CoderHelm started.
- A pull request is deployed to an environment when that newest deploy's commit contains its merge commit: the same commit, or GitHub's compare says `ahead`/`identical`, kept per pair of commits (it never changes). A deploy that ended before the merge needs no compare. A repository with no recorded deploy is unknown with "connect deployments"; a failed compare is unknown, never "not deployed".
- A workflow run counts as a deploy only when its name says deploy and names staging or production, on the default branch. A deploy workflow whose environment the name does not say is not guessed; the `deployment_status` event names it.
- GitHub App: the `deployment_status` event is optional (`installer/lib/github-app.mjs`, setup checks warn, docs in `docs/self-host/github-app.md`). The hosted app's owner subscribes it on the app's Permissions and events page.

## Jira

No new scope and no new web trigger (either makes a major version every site admin must accept). The existing issues trigger takes `team_sprint` (JQL over the team's enabled projects: open sprints, one sprint by id, or the board for projects with no sprint; bounded to 4 pages of 50), `link` and `unlink` ("Blocks", written with `write:jira-work`). A board is a Jira project: without Jira Software's scope the app cannot list boards. Version 7.2.0 in `jira_app_features.json`; an app without it answers without `team_sprint` and Navigator says "Update the CoderHelm Jira app".

"Blocks" links are read as `jira_link` rules on every Navigator read (links from the last complete read are the truth; a read cut at 200 tickets changes none). Adding a start rule writes the link only when the person has a proven Jira link (`foryou_link::proven_jira`); otherwise the rule is kept and the answer says "Not written to Jira". Removing a person's rule removes its link when it can, and says when the link stays.

## API, tools, Chat

`GET /api/navigator`, `GET /api/navigator/item`, `GET /api/navigator/boards`, `POST /api/navigator/rules`, `DELETE /api/navigator/rules/:id`, `POST /api/navigator/suggestions/:id/accept`, `POST /api/navigator/suggestions/:id/dismiss`, `POST /api/navigator/items/:key/give-back` (`routes/course.rs`, `routes/give_start.rs`; viewers read, members change the order). Team comes from the session claims only. The routes are not in the public OpenAPI document (like For you), so they carry no `utoipa` annotation.

MCP tools call these routes as the person (`navigator_overview`, `navigator_item`, `navigator_stuck`, `navigator_suggestions`, `navigator_add_rule`, `navigator_remove_rule`, `navigator_accept_suggestion`, `navigator_dismiss_suggestion`, plus `for_you`, `for_you_give`, `for_you_nudge`). Chat has the read-only `work_navigator` tool, which calls the same functions. A suggestion's action is taken from the suggestions CoderHelm computes at that moment, never from the request; `give`, `ask_review` and `start` run the existing For you and run start code, so a Jira action needs the person's proven link.

## What the page is about

The Jira read is `sprint in openSprints()`, which on a project shared by several teams is every team's active sprint, the next sprint's planning and tickets carried over for years. `common::course_scope::choose` narrows it: only active sprints count, and the one that holds the most tickets the team's runs and pull requests touch wins (then the viewer's tickets, then size). The others are listed as `sprints` and counted in `left_out`; a sprint asked for by id is read whole. The open sprint's read leaves out what is Done in Jira, so the same sprint is also read by its id (`team_jira::peek`, kept like any board and never waited for) and its finished tickets are added (`course_scope::add_finished`). Until that first read lands the answer has `forecast.done_read: false`, with `done`, `likely_done` and `range` null. A kanban board is its in-progress columns only. If no ticket carries a sprint the page says so in one line (state `failed`), and if no sprint is active it says that; it never falls back to every open ticket.

`GET /api/navigator` takes `view=mine|everyone` (the page always sends one: the one its address names, else the one the person picked last on that browser, else `mine`; callers that send none, such as Chat and the MCP tools, get everyone). Mine is the tickets assigned to the viewer by a link or a match, given to CoderHelm by them, with a pull request of theirs, or whose pull request asks them to review (`course_wire::mine_keys`). With no linked or matched account (For you's exact full-name or email match, `foryou_link::linked_or_matched`), Mine is only the viewer's pull requests and the answer says so (`mine_basis` is `none`); the Jira account their own pull requests point at (two or more tickets, and more than half) is offered as `mine_suggested` for the page's "Is this you?" and is never used until they confirm it. The forecast, the stuck work, the unplanned list and the suggestions follow the view; `counts` carries both totals. The tickets with no plan yet are one line and a count (`unplanned_count`, `unplanned`), never a wall of keys. `updating: true` says that something the answer lacks is being read behind it, and the page looks again in two seconds.

## Speed

Jira's board is kept per team, projects and sprint (fresh 20 seconds, served older while a fresh read runs behind it, and a 6 second wait when nothing is kept, then a plain "Jira didn't answer in time"); it stays in the table for four days, so the first person in the morning sees yesterday's board at once instead of waiting; a read that failed isn't tried again for five minutes; the page says how old it is (`age_seconds`). A finished answer is kept 10 seconds, and 90 seconds stale; a rule, an accepted or hidden suggestion drops the team's kept answers. Jira starts as soon as the team's projects are known while the runs, pull requests, rules and facts are read beside it, and each ticket's merged and deployed state is read at once, 24 at a time. The reads' time is logged as `Navigator: reads done`. Finished answers are also kept in the settings table (`FYCACHE#nav#<hash>` rows, `foryou_cache`), so every gateway instance serves them; a GitHub or Jira webhook marks them touched (shown with their age and read again) and a rule, an accepted or hidden suggestion deletes the team's. For you's `?fresh=1` skips Navigator's short per-person memory and reads Jira again.

## Stuck means stuck

Finished work is never stuck: merged or deployed, Done in Jira (a stale run on it says nothing), a run that ended normally or was cancelled, a failed run whose ticket has a pull request (merged, or closed by a person), a pull request a person has already reviewed (a comment counts), red checks on a draft or while a run is fixing them, a ticket with a run in flight for sprint risk. A review wait counts from when the pull request was ready or last pushed, and the reason names the pull request and how long it has waited since it was opened.

## Forecast and waves

Stage is derived from the pull requests, the runs and Jira's category (`course_view::stage_of`). Waves are layers over the binding rules and where each ticket is now. The sprint forecast (`course_pace`) asks how each past sprint went on from the point this one is at now: how many of its tickets were finished after the same moment of it. Each of the last six closed sprints about as long as this one gives one answer, capped at the tickets open now; `likely_done` is done plus their average, and `range` is done plus the fewest and the most. There is no rule for late or early finishers: when someone's finishes come late, the counts at this point already say so.

Whose finishes they are (`pace.source`):

1. `team`: everyone's view counts all of them.
2. `own_jira`: a person's own view counts theirs, from Jira's record of who had each ticket when it was finished. A ticket CoderHelm held is credited to the person who gave it, and one done with the person's pull request is theirs whoever closed it: the same tickets Mine shows.
3. `own_pull_requests`: when Jira's record is undated (an app older than 7.22) or holds too little of theirs, their merged pull requests that name a ticket. This one can't tell a ticket that joined the sprint later, and `basis` says so.
4. `team_share`: when that is too little as well (under three sprints or five finished tickets), the team's numbers at their part of the open tickets.

Finished is the done part of the workflow, dated by the resolution or, where the workflow sets none, by the move into it. A ticket that joined a past sprint after that sprint's same point doesn't count, since it was not one of the tickets open then, and neither does one whose work had merged before it: Navigator already counted it done. A team's sprints are told from others' in the same project by the words that come back from sprint to sprint (`same_team`), so a nickname that changes each sprint doesn't matter. With only counts per sprint (an older app) the team's finishes are taken as even over its working days. With fewer than two such sprints or eight finished tickets, `likely_done` is null, never zero.

`pace.at_least` is done plus what all but the fewest of those sprints reached (the fewest is set aside from three sprints on), with how many reached it; `pace.all_in` is how many of them finished everything open now; `pace.open` is that number; `pace.halves` counts their finishes in the second half of a sprint and says whether that is most of them (six in ten, of at least ten). `curve` is the sprint day by day: the start of each working day, which is today, tickets done by the end of each day so far (by when each was merged, else moved to done; an undated one counts from today), and from today the average, the fewest and the most of what those sprints went on to finish by the end of each day. Its last day is `likely_done` and `range`. With too little history `curve` still holds the days and what is done.

`at_risk` is exactly what the forecast leaves out: stuck tickets first, then the not-started ones lowest in the order, then what is being built, then what is in review. `pace.past` holds each sprint's count, newest first, so the numbers can be checked. `basis` is the same in words, and adds one sentence when at least six in ten finishes come in the second half of a sprint. A person's finishes are only ever used in their own view and in the team's total. `added` is what joined the sprint after it started, null when the Jira app doesn't say. The past sprints are read behind a request, a few pages at a time, and kept six hours in memory and four days in the table; a request never waits for them.

A kanban board shows throughput (merges in four weeks) and the age of work in progress.
