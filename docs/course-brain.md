# Navigator's brain

Navigator project-manages a sprint: where each ticket is, what must come before
what, what is stuck and why, and what to do next. This note is the design of
the part that reads the codebase and decides. The routes, the order store and
the gates are the engine's (`docs/course.md`); the brain is a pure function
over facts the engine hands it (`services/common/src/course_model.rs`).

The rule that shapes everything: **every order rule, stuck item and
suggestion is grounded in a fact with evidence, or it is not made.** A ticket
with no plan gets no invented edge; the suggestion is "plan these to learn
their order".

## Modules

| Module | Job |
| --- | --- |
| `course_facts.rs` | Item facts, change facts, the extraction prompt and its check, the cache |
| `course_infer.rs` | Order rules from facts, with fixed rules |
| `navigator_stuck.rs` | Stuck detection, learned thresholds, the forecast |
| `course_suggest.rs` | Suggestions, ids, reviewer choice, the typed action each performs |
| `worker/src/passes/course_facts.rs` | The worker pass that reads plans and diffs and fills the cache |

Stuck detection extends For you (`foryou_signals.rs`), it does not copy it:
the failing checks are `failing_names`, the sprint's last two days are
`sprint_risk_days` (the function For you's `sprint_risk` item now runs), and
`course_items` gives a person their slice of the same stuck list.

## Facts

A **change fact** says what one item's plan or pull request does:

```
Fact { kind, key, repo, path, line?, quote }
ChangeFacts { item, source: plan|diff, head, schema, adds[], uses[], removes[],
              files[], neighbors[], graph_read }
```

Kinds: endpoint (`GET /orders/{}`), graphql, event, package, symbol, env,
table, column (`orders.delivery_window`), migration, flag, config, component.
Keys are normalized per kind (`norm_key`), and endpoints match by method and
by the route matcher the contract index already uses (`contracts::paths_match`).
`neighbors` are files one import hop from the item's files, read from the code
graph rows (`I#` and `RI#` in the graph partition); `graph_read` says whether
the graph was available, because an import hop that was not read proves
nothing.

**Where facts come from**, in order of trust:

1. A pull request's patches, by patterns alone (`facts_from_patches`): routes,
   events, GraphQL fields and variables through `contracts::extract` on the
   added lines, SQL migrations (`CREATE TABLE`, `ADD COLUMN`, `DROP COLUMN`),
   and the tables a query reads. No model.
2. A model reading a plan's `tasks.md` and `design.md`, or a diff's added
   lines, for what patterns cannot see (flags, settings, symbols, columns in
   queries).
3. When both exist for an item, the diff wins fact by fact (`ChangeFacts::merge`):
   what was written is truer than what was planned.

**The extraction prompt.** One system prompt (`course_facts::SYSTEM`) and one
user message (`prompt`): the item, the source, the repository, the files the
text names, and the text. The model answers one JSON object with `adds`,
`uses`, `removes` and `files`. Every fact must carry a `quote` copied from the
text. The reply is checked in code (`parse_reply`): a fact whose quote is not in
the text, whose file the text never names, or whose kind or key does not
normalize is dropped and counted. The model reads; it cannot assert.

**Model and cost.** The worker's `ModelProvider::primary_model_id()`, the same
tier "extraction, formatting and edits" already use (judgment steps stay on the
heavy model), through `provider::converse_simple` on the team's metered client:
no new provider, no new client, counted in the team's usage under the Navigator
feature. Input is capped at 24,000 characters per item, so one extraction is
about 6,000 input tokens and 800 output tokens. See the cost note in the pull
request for a sprint refresh.

**Cached by head.** Rows live in the settings table at `COURSE#<team>` /
`FACTS#<ITEM>#<plan|diff>`, stamped with the head (a pull request's head commit,
or a hash of the plan's text) and the schema version. `course_facts::refresh`
runs the reader only when the stored head or schema differs; the worker checks
the head before it fetches patches, so an unchanged pull request costs no
GitHub call and no model call. Every read checks the row's `team_id` is the
asking team's.

## Edges, derived with fixed rules

`course_infer::analyze` reads facts and nothing else.

| Facts | Result |
| --- | --- |
| B uses an endpoint, symbol, flag, setting, event, variable or component A adds | B `start_after` A, condition merged |
| B uses a table or column A's migration adds | B `deploy_after` A; the environment is where the repository is known to deploy (production, else staging); with no deploy signal the rule says "Deploy state unknown for repo: connect deployments" |
| A removes what B uses | A `start_after` B; when two or more items and at least half the sprint use it, A `after_sprint_out` |
| Facts read for both, files and tables disjoint, no import hop between them, graph read for both | `parallel_with` (at most 30 at once) |
| Two items change the same file | a conflict, with the further-along item first; never `parallel_with` |
| An item with no plan or pull request read | nothing; listed as `unplanned`, or as `for_people` with the reason when For you's fit says a person should do it (`foryou::for_a_person`) |

A pair is skipped when a rule between them exists. A pair that contradicts a
person's rule, closes a loop with binding rules, or where each item uses what
the other adds, gets no rule and is reported in `refused` with why. Output order
is fixed, so the same facts give the same rules. Every rule carries evidence
lines naming the repository, the file and the fact on both ends ("ABC-123 adds
column orders.delivery_window in db/migrations/0042.sql", "PROJ-123 uses column
orders.delivery_window in api/orders/list.ts").

## Stuck, with thresholds learned per team

Kinds and defaults: `run_stalled` (no event for 45 minutes), `needs_input_unanswered`
(4 weekday hours), `run_failed`, `review_waiting` (1 working day), `checks_red`
(4 hours, no push since), `approved_not_merged` (1 working day), `merge_queue_failed`,
`no_activity` (In progress in Jira 2 working days with no branch, run or pull
request), `sprint_risk` (For you's rule), `chain_at_risk` (forecast), and
`blocked_on_stuck` (a rule's object is itself stuck; the chain is shown).

**Learned thresholds.** With at least 8 of the team's own samples (run pauses,
answer times, first review waits, approval to merge), a threshold is the 85th
percentile (95th for a run's pause) times one and a half, held between half the
default and four times it. Fewer samples: the default, and the reason says
"for this team, 85% within 20 h" only when it was learned. Working time skips
Saturday and Sunday (`weekday_secs`).

**Forecast.** The median time in each stage still ahead of an item, from the
team's merged pull requests (needs 8 samples per stage), less the time already
spent in its current stage, pushed out after the binding rules it waits on,
counted in weekday time against the sprint end. A stage with too little history
makes the item "not estimated", never a guess. A kanban board has no end: stage
counts only.

## Suggestions and ranking

Kinds: `stuck`, `unblock`, `move_out`, `order`, `parallel`, `plan_more`,
`give_to_coderhelm`. Each carries text, why, evidence, keys, one action and a
fingerprint. Rank: stuck first (longest stuck, most items waiting on it), then
unblock, order, parallel, plan_more, give; ties break by id so the list never
reshuffles.

- **Stable ids.** `sg_` plus a hash of kind, keys and fingerprint. The
  fingerprint holds the facts the suggestion rests on, never a clock. "Not now"
  stores a dismissal (kind, keys, fingerprint); the suggestion is hidden while
  that fingerprint holds and returns when a fact changes.
- **give_to_coderhelm** uses the For you fit checklist (`foryou::fit`) and also
  needs the files the ticket names to be ones CoderHelm changed and a person
  merged with no changes requested.
- **Reviewer choice.** Among people who reviewed the pull request's files in the
  last 90 days, not its author and not already asked: the fewest reviews waiting,
  ties to who reviewed those files most recently. Nobody with that history means
  nobody is named.
- **Actions** are typed (`Accept`, `parse_action`) so the gateway calls one
  function for each, the same ones the routes, MCP tools and Chat call.
  `authorize` re-checks identity at accept time.
- **Identity.** A ticket action (`give`, `plan`, `start`, `split`, `move_out`,
  `retry`, `answer`) is offered only on the viewer's own ticket by a proven Jira
  link, or on an unassigned ticket when the viewer has one. On someone else's
  ticket the only action is `nudge`, a note to that person. A rule's Jira
  "blocks" link is written only when the viewer may act on the subject ticket.

## What this does not claim

No fact, no claim: items with no plan or diff get no edges and no independence;
a repository with no deploy signal gets a deploy rule that says so; a stage with
too little history gets no forecast; a reviewer with no history on the files is
not picked. The pass records what it read and what it dropped.

## Wired to the engine

The engine reads the team's board; the brain reads that board joined with what
only the gateway can fetch. `common::course_wire` is the one place they meet, so
the page, the MCP tools, Chat and For you cannot disagree.

- **Inputs the gateway fills.** The viewer and their Jira account (only when a
  signed code proved the link), each ticket's assignee account, the ticket
  details the fit checklist reads (description, type, priority, labels,
  components, points, repositories, whether the repository has tests), each pull
  request's failing check names and merge queue state, what each run waits for or
  failed on, the team's closed pull requests (the sample every threshold and the
  reviewer choice learn from), and the stored change facts.
- **One answer.** `course_wire::answer` builds the brain from those inputs and
  calls the analysis (rules, conflicts, refusals, unplanned items), the stuck
  detail, the forecast and the suggestions, and hands them to the engine's view.
  Accepting a suggestion reads the action again from the answer computed now and
  asks `authorize` before anything runs.
- **Reading again.** An item whose plan was never read, or whose run moved after
  its facts were read, or whose pull request head is not the head the facts were
  read at, is queued as a `course_facts` message. An item is asked for at most
  once in ten minutes. The worker compares heads before it fetches or asks.
- **Team isolation.** The stored facts of a team live in its own partition and
  every row is checked to be that team's before it is read; a row under another
  team's id is dropped even when its key names a ticket of this sprint.
- **For you.** The stuck items that name the person are added to their fix list
  (`foryou_signals::course_items`); the rest stay on Navigator.
