# For you

One person's own page in the dashboard: what needs them now (grouped by whose turn it is), their open sprint with a fit band per ticket, what CoderHelm is doing for them, their pull requests waiting on others, Later, three private numbers, and suggestions. The dashboard's **For you** page reads it from `GET /api/foryou`.

## Who it is for

Every route reads the session's team and the session's user. None takes a user, an email or a login (`docs/incidents/ya_for_you_is_only_yours.md`).

- **GitHub**: the login on the session (`claims.github_login`), set by GitHub sign-in or by the person's own link. **Link** on the Connected accounts card (and **Connect GitHub** on the page's first prompt) goes to `GET /auth/github?purpose=user_link&return_to=<page and query>`. The purpose and the return path ride in one sealed cookie (`__Host-coderhelm_link_intent`, `routes::link_intent`: signed with the install's session key, bound to the OAuth `state`, 15 minutes), so the callback, hosted and hybrid alike, knows this trip is a personal link before it reads anything. `auth::finish_user_link` then writes `github_id`, `github_login` and the `GHUSER#` index on the signed-in person's own user record, renews their session with the login, and redirects to the return path with `github_link=linked`. It never links an installation, never touches the team record, repositories or Jira connection (the callback's `installation_id` is not read), and never signs anyone in: with no standing session it returns with `github_link=expired`. A failure (cancelled on GitHub, install not set up for GitHub sign-in, a server error) returns to the same page with `github_link=<reason>` and the page says why, instead of the sign-in screen a signed-in person is sent past, to Runs. The return path is a path on the dashboard (`link_intent::safe_return_to`): one leading slash, no second slash or `://`, no backslash, ASCII only, at most 2,000 characters; anything else is dropped, never repaired. The sign-in flows use the same cookie, so a signed-out person who opened a page comes back to it. A self-hosted install's GitHub App needs `<install URL>/auth/github/callback` as a callback URL (the installer's manifest sets it; an older install adds it under the app's settings on GitHub); without the app's client id and secret the page says exactly that for an admin.
- **Jira**: the account the person linked themselves. On the dashboard, `POST /api/foryou/link/jira` makes a one-time code (16 characters, signed for the team, 15 minutes, stored by its hash under `FORYOU#CODE#`). In Jira, the app's **Link my CoderHelm account** issue action (`coderhelm-jira/src/link.js`) sends it with the account id Forge gives for the person who opened it, to `POST /webhooks/jira-link`, proven by the site's Forge secret. The code is checked against its signature first, then used up in the same delete that reads it. The link is two rows on the settings table: `FORYOU#JIRA#<user>` (the account id) and `linked_user` on the account's own `JIRAUSER#<accountId>` row. An account is linked to one person at a time. `DELETE /api/foryou/link/jira` removes both.
- **Jira, with Atlassian sign-in** (`routes::atlassian_link`): the dialog's lead button goes to `GET /auth/atlassian-link?return_to=<page and query>`, which sends the signed-in person to Atlassian's OAuth 2.0 (3LO) sign-in asking for one scope, `read:me` (no Jira scope, no `offline_access`). The callback `GET /auth/atlassian-link/callback` exchanges the code, reads the person's account id from `GET https://api.atlassian.com/me` and the sites the sign-in reaches from `GET https://api.atlassian.com/oauth/token/accessible-resources`, and drops the token: nothing about it is stored or logged. The account is linked only when the team's Jira site (`site_url` on its `JIRA#config`, read and never written) is one of those sites; otherwise the page says the account can't reach the team's site (`wrong_site`), and a team with no Jira site gets `no_site`. The link is recorded with method `atlassian`, the same strength as a code (`LinkMethod::Atlassian`: `is_proof`, rank 3), so it displaces a pick or a match, never another person's own code or Atlassian link (`taken`), and opens the same Jira actions (`foryou_link::proven_jira`); the account's row gets the Atlassian name when it has none. The trip is its own: a sealed `atlassian_link` purpose bound to the OAuth `state` (`routes::link_intent`, the same cookie and the same validated same-origin return path as the GitHub link, dropped and never repaired when it fails), and the way back adds one `atlassian_link=<linked|cancelled|expired|not_set_up|no_site|wrong_site|taken|provider|server|team_only>` word to the page's own address. It never goes through the team's Atlassian sign-in for Confluence (`mcp_remote`, the `ks-confluence` record), so it can never replace that token, and its only writes are the person's own link rows (`FORYOU#JIRA#<user>` and the account's `JIRAUSER#<id>`); `routes::atlassian_link_flows` proves the team's Jira connection, Atlassian token rows, GitHub installation, people, another team and another person's link stay byte-identical. The install's own Atlassian OAuth app (`atlassian_client_id`, `atlassian_client_secret`, the keys Confluence's sign-in reads) is used with the extra callback URL `<API URL>/auth/atlassian-link/callback`; without the two keys, or when the team's Jira site belongs to a self-hosted install that keeps its people, `POST /api/foryou/link/jira` answers `"atlassian": false` and the dialog shows only the code. The code flow below is the fallback.
- **Self-hosted installs**: the code is made, checked and kept on the install, where the people are. When the Jira site's app was set up with an install's id, `POST /webhooks/jira-link` forwards the request to that install unchanged (the install checks the Forge secret itself); when a hosted team's site is linked to an install, CoderHelm checks the site's Forge secret, removes it, and forwards the request signed. Either way it is sent once and the install's answer is handed back to the Jira screen (`hybrid::relay_now`, never queued for a retry); the install takes it as a `jira` relay event `link` or `site_link` (`hybrid_install::intake`) and links with `foryou_link::link_with_code`.
- **Automatic match, then correct it.** With no link, `GET /api/foryou` matches the person to the site's Jira users (the `JIRAUSER#` rows the Jira webhook keeps, `foryou_link::linked_or_matched`, the pure rule `common::foryou::auto_match`): first by the sign-in email (case ignored, exactly one Jira user), else by the person's display name when exactly one Jira user on the site has it. It is stored on the same two rows with the method (`method` on `FORYOU#JIRA#<user>`, `link_method` on the account row: `code`, `manual`, `email` or `name`) and logged. The page shows "Matched as <name> by email" with **Change** and **Not me**; a code or a pick shows "Linked as <name>". A match or a pick counts as linked for the sprint list, which is all it opens (that Jira account's name and the tickets assigned to it). Only a link made with the signed code is proof (`LinkMethod::is_proof`, `foryou_link::proven_jira`): starting runs (`give`), the needs list, and whose runs and questions are theirs (`Viewer::proven_jira`) use that and nothing else, so a wrong match or an unproven pick shows a person a sprint list and grants no action on anyone's tickets, and the person can fix it.
- **Rules.** A Jira account is never matched to two people: when another CoderHelm user also fits it (same email or same display name), nobody is linked and both see "Is this you?" (`accounts.jira.suggestion`; yes starts the code flow). A link made by a code (`POST /webhooks/jira-link`) or a pick (`POST /api/foryou/link/jira/pick`) wins over a match, and the code wins over a pick (`displace_weaker`: a code over a pick over a match, and the loser's rows go); a pick never takes a link made with a code or another person's pick (409), and a person's own weaker method never overwrites their own stronger one on the same account. **Not me** (`POST /api/foryou/link/jira/not-me`) removes a match and is remembered (`identity_no`), so the account is never matched to that person again; it does not remove a link made with a code or a pick (use Unlink).
- **Change.** `GET /api/foryou/link/jira/search?q=` lists the site's Jira users CoderHelm has seen whose name contains the words or whose email is exactly the words typed (at most 20, from two letters; the email is shown only as `d***@acme.example`), and `POST /api/foryou/link/jira/pick {account_id}` links the chosen one (`manual`; the id must be one of the site's seen users). The one-time code from a Jira issue is offered in the same sheet as the strongest proof. Atlassian lets people hide their email; a hidden email only means the name rule is tried.
- **Never the team's connection.** None of this reads or writes the team's Jira connection (`jira-config`), the team record or a GitHub installation; the gateway's `jira_match_flows` tests run the real handlers and assert those records are byte-identical afterwards.

## What it reads (nothing forked)

- **Pull requests**: the records `GET /api/prs` reads (`prs::read_all`, `pr_view::rows`, the state from `pr_needs::decide`), grouped by `common::foryou::pr_group`: reviews asked of you, your pull requests (and CoderHelm's for you) returned to you, and yours waiting on someone else. No GitHub calls.
- **Runs, held tool calls, Jira mentions and assigned tickets**: `chat_work_needs::gather`, with the runs read once and the linked account passed in, GitHub left to the records.
- **The open sprint**: the Jira app's get-issues trigger with `{ "sprint": { "account_id" } }`. The app runs as itself, so the account id is written into the JQL: `assignee = "<id>" AND sprint in openSprints() AND statusCategory != Done ORDER BY rank ASC`. Story points and the sprint field are found per site by type (`fieldIds`). An app without the mode answers without `sprint`: the page says the site's app is older.
- **History**: `pr_history::all_since` (90 days), for the review turnaround and the files a person changed.
- **Tests, from the repository**: for each sprint ticket's single repository (at most six a page), the file tree of its default branch and up to eight workflow files, through the team's GitHub app (`foryou_tests`, kept ten minutes per installation and repository). The test step CI runs comes from `common::test_env`, the test files from `setup::facts::is_test_path`; `common::foryou::tests_signal` says which, and the test files beside the files the ticket names.
- The heavy reads are kept 30 seconds per installation, team and user (`foryou::READS`); the person's settings are read fresh.

## The fit bands

`common::foryou::fit`, a checklist with reasons and what is missing, never a percentage:

- **Not suggested**: on the exclude list by title, type, labels or components (security, auth and permissions, personal data, incidents, production-critical, highest priority, three or more repositories), 8 points or more, or neither a repository nor acceptance criteria.
- **Good fit**: acceptance criteria, one repository known (a `coderhelm:<owner/repo>` label, a repository the ticket names, or where the project's earlier runs went), 3 points or less (or a short description with no estimate), files or an area named, and tests not known to be missing (a repository read with neither a CI test step nor test files has none CoderHelm can run).
- **Maybe (plan first)**: the rest.

## Signals

What changed that concerns one person, built by `common::foryou_signals::compute` from the records the page already reads (the default branches' red episodes in `pr_ci`, `pr_records`, `pr_needs`' state, the deploy records, the open security alerts, and the standing a CoderHelm run's merge watch stored). An item exists only for the people it concerns: it is built for the signed-in user and nobody else, never built for everyone and hidden on the page. Each has one primary action, a "someone's on it" line once a fix starts, and appears in one section only (a pull request a signal carries is dropped from the others).

| Signal (`kind`) | Section | Shown to | Primary action |
| --- | --- | --- | --- |
| `main_red` | Needs a fix | who merged or pushed the change that turned main red, the repository's owners (admin rights on GitHub), and the code owners of the files that change touched | Open failing check; more: Ask CoderHelm to fix, Revert |
| `deploy_failed` | Needs a fix | the authors and mergers of the changes in a failed deploy, until a later deploy of the environment succeeds | Open failed deploy; more: Revert (one merge only) |
| `security_sla` | Needs a fix | the repository's owners for an alert or security pull request past its deadline (`pr_overview::Sla`), and the person such a pull request waits on | Open alert or pull request |
| `sprint_risk` | Needs a fix | the assignee, in the last two days of the sprint, with no pull request naming the ticket | Give to CoderHelm (good or maybe fit), else Open ticket |
| `re_review` | Reviews | the reviewer whose review is on an older head after the author pushed; says what changed since (commits and files, read from GitHub's compare for at most five) | Review the changes |
| `checks_failing` | Returned to you | the author, only for checks failing on the head they last pushed, and not flaky, and not what main fails | Open failing check; more: Ask CoderHelm to fix (CoderHelm's own pull request). A check only something outside the code turns green (`next.code` `checks_wait_outside`) says what that is and what to do, and offers no fix |
| `needs_merge_main` | Returned to you | the author, for a conflict, or a base that moved 10 or more commits under files the pull request changes; names the files (`drift_files`) | Update from main |
| `approval_dismissed` | Returned to you | the author; says who approves again | Open pull request |
| `ready_to_merge` | Returned to you | the author, when the repository needs a person to merge | Open pull request; more: Merge |
| `update_held`, `merge_blocked` | CoderHelm asks | team admins only (`admin: true`): an install update waiting in review, and merges CoderHelm holds with GitHub's reason (`merge_standing` `blocked_why`) | Review the update, Open pull request |

CoderHelm runs waiting on a person stay in CoderHelm asks as before.

- **Main is red for someone else's blocked pull requests.** A person whose own open pull requests fail what main fails, and who is not shown the task, gets one line under Waiting on others ("3 of your PRs wait on red main in acme/api", `waiting_summary`), and those pull requests lose their Checks failing row.
- **A flaky check is a note, not a task.** A check that failed and then passed on the same head (`pr_record::flaky_checks`) is a muted line (`notes`) on the row the pull request already has.
- **Someone's on it.** An open pull request made after the red that reverts or names the failure, or a person's ask from the page (below), sets `on_it`; the primary action becomes Open their fix and the other actions go.

### `POST /api/foryou/act`

`{ key, op }`, with `op` one of `fix`, `revert`, `merge`. The request names no repository, pull request or commit: the item is read again from the person's own signals (the same function as the page), the op must be one the item offers, and the repository, pull request and merge commit come from the item and the team's records. Answers `{ effect, href? }`, or `410` when the item is no longer on the person's page (a 404 means an older backend without the route, which the dashboard hides the buttons for).

- `fix`: for a red main, a CoderHelm run on the default branch (the alert-run path, `trigger_gate` keeps it to one run per red head); for failing checks on CoderHelm's own pull request, a CI round on its run (the feedback path).
- `revert`: the worker (`passes::foryou_revert`, through `deploy_revert::propose`) opens CoderHelm's revert pull request with the evidence. CoderHelm never merges it. When later commits changed the same files it says so and opens nothing.
- `merge`: re-arms CoderHelm's auto-merge for the pull request (`merge_control::apply`, the path the pull request page uses), so the gate reads every condition again.

`fix` and `revert` need the runs capability; `merge` needs a member of the team that owns the repository. A person's ask is kept six hours (`FORYOU#ACT#<key>#<op>`, claimed with a conditional write): a second ask is refused while the first is live, and every row of that item says someone is on it. Incident: `docs/incidents/yg_for_you_signals_reach_only_who_they_concern.md`.

## Give to CoderHelm

- `GET /api/foryou/give?key=` previews: the fit, the repositories, the files named, the criteria, and the plan the ticket's newest run wrote (`plan.view`, from its `tasks.md` and `design.md`), or what happens when there is none yet.
- `POST /api/foryou/give {key, plan_first}` (the "runs" capability) accepts only a ticket in the person's own open sprint, writes `FORYOU#GIVE#<ticket>` (the owner, their Jira account, `plan_first`), and asks the Jira app (`{ "give": { key, label, account_id } }`) to add the team's trigger label. The app checks the ticket is assigned to that account first. Jira sends the change like any label, and the run starts on the label path (`jira_webhook::ticket_triggers`); `foryou_give::owner_for_event` credits the person who gave it as the requester, once, within 15 minutes. CoderHelm is the delegate; the ticket stays assigned to the person. Answered `202` at once.
- The give can say when CoderHelm starts (`routes/give_start.rs`): `start_after: {ticket, condition}` (`merged`, `on_staging`, `in_production`) saves a `start_after` order rule in place of the ones that hold the ticket now, and `start_now: true` removes those. With neither, the order stands. The rule and the give are one action: a rule that closes a loop starts nothing, a give Jira refuses takes the rule and the give row back, and a condition that is met already keeps no rule and starts. The run then waits the way any order rule holds one (`order_gate`, `change_wait`); there is no other wait. The answer is `state` (`waiting` or `starting`), `waits`, `met` and the words. `GET /api/foryou/give` carries `start: {after: true, waits}`: an older server has no `start`, so a page never sends it a give it would start at once.
- `POST /api/foryou/give/start {key, start_after?}` changes a ticket already given: now, or after another ticket. It asks the worker to read the waiting runs at once (`ChangeWaitCheck`); one check sends a run on (`wait_released_at`). A run that has started is refused with the reason.
- `POST /api/navigator/items/:key/give-back` closes the ticket's run (waiting or at work; its pull request stays open) and removes the give row. The order rules stay.
- A plan is written after the wait, not before it: it would be against code the other ticket is about to change, and the run plans again when it goes on.
- With `plan_first`, the worker stops once the plan passes its checks and asks `common::foryou::PLAN_QUESTION`. The stop judge settles it by rule (`Picture::plan_first_for`, `PersonOnly::PlanApproval`): no model call, no default, no deadline. This is the plan-only mode: the run plans, saves the plan and codes nothing. `GET /api/foryou/plan?run=` returns the plan as written (`common::plan_view`: the steps per repository with what is done, the files it names, its test steps) and, while the run waits, the question to answer (`awaiting_ok`). Approving it ("Approve the plan and start coding", `POST /api/runs/:id/answer`) starts the next run on that same plan (`resume_from`), which codes and marks the give approved; asking for a change plans again with the words given.
- The same `GET /api/foryou/plan` is the step checklist of a run at work: the implement pass ticks `- [x]` as it goes.

## Nudge

`POST /api/foryou/nudge {repo, number}` reminds the one person a pull request of yours waits on, as a GitHub comment that @mentions them and names who asked ("Hi @mara, a friendly reminder from @dana-ortiz ... @dana-ortiz can undo it", `common::foryou::nudge_text`). The pull request, the turn and the person are read again from the team's records; a team, CoderHelm or a check is never nudged. One per pull request a day: `FORYOU#NUDGE#<repo>#<number>` claimed with a `ttl` (`common::claim`). `DELETE` with the same body (only by whoever sent it) deletes the comment and frees the day. Team Slack channels are webhooks, which can neither mention a person nor take a message back, so they aren't used. Each waiting row carries `nudge {to, sent}`.

## Suggestions

One per row, on a new or changed item only (`common::foryou::reconcile`):

- **give**: a good-fit ticket in the sprint. The basis is the ticket's text, estimate, status and repositories.
- **review**: an open pull request in its first review with no reviewer asked, in files the person changed in at least two of their merged pull requests. Accepting asks GitHub to add them as a reviewer (`POST /api/foryou/suggestions {action: "accept"}`).

A suggestion stays about a week when nothing changes, then rests. A changed basis withdraws the old one with its reason; one no longer computed is withdrawn once with why ("Someone else picked it up: @mara took the review of acme/web#478"). Dismissing is one click; a reason then does one fixed thing (`DISMISS_REASONS`): already handled (hidden until the basis changes), not now (tomorrow 9:00), not me (never for that target), don't suggest this kind (the kind is muted until turned back on in Customize). Snooze: later today, tomorrow, after the sprint. Undo reverses the last change and its reason.

## The person's settings

`FORYOU#USER#<user>` holds the layout (section order, hidden sections, the right side's cards, the landing page), snoozed and done items, the last change per key for Undo, the suggestions shown with their basis, muted kinds, "not me" targets, and "Is this you?" answers. Written with a version check. `PUT /api/foryou/prefs`, `POST /api/foryou/items {key, action: snooze|done|undo}`, `POST /api/foryou/suggestions {key, action: dismiss|reason|snooze|undo|accept}`.

## GET /api/foryou

```json
{
  "viewer": {"name": "Dana Ortiz", "github": "dana-ortiz"},
  "header": {"needs": 6, "working": 2, "waiting": 3},
  "needs": {
    "fix": [NeedItem], "reviews": [NeedItem], "suggested_reviews": [NeedItem], "returned": [NeedItem], "asks": [NeedItem]
  },
  "sprint": {"state": "ok|not_linked|not_connected|app_old|failed", "detail": "", "meta": {"name": "Sprint 24", "project": "ENG", "end_date": "...", "days_left": 6, "points": 21}, "tickets": [Ticket]},
  "working": [{"run_id": "...", "ticket": "ENG-142", "repo": "acme/web", "title": "...", "started_at": "...", "stage": "planning|coding|ci|waiting", "stage_label": "CI", "note": "...", "waiting_on_you": false, "plan_first": false, "owner": "you", "delegate": "CoderHelm", "pr": {"url": "...", "number": "491"}, "href": "/runs/detail?id=..."}],
  "waiting_summary": [{"key": "red:acme/api", "text": "3 of your PRs wait on red main in acme/api", "repo": "acme/api", "count": 3, "href": "/prs?repo=acme/api"}],
  "waiting": [{"key": "pr:acme/api#477", "where": "acme/api#477", "title": "...", "next": {"who": "mara", "what": "needs review", "text": "...", "turn": "person"}, "since": "...", "by_coderhelm": false, "href": "...", "nudge_href": "...", "pr": {"repo": "acme/api", "number": 477}, "nudge": {"to": "mara", "sent": null}}],
  "later": [{"key": "...", "later": "snoozed|not_in_sprint|fyi", "title": "...", "where": "...", "snoozed_until": "...", "href": "..."}],
  "stats": {
    "waiting_on_you": {"count": 6, "oldest": {"where": "acme/web#482", "since": "..."}},
    "waiting_on_others": {"count": 3, "longest": {"where": "acme/api#477", "since": "..."}},
    "review_turnaround": {"median_secs": 15000, "reviews": 9, "days": 28},
    "team_review": {"median_secs": 21000, "reviews": 34, "days": 28}
  },
  "suggestions": [Suggestion],
  "suggestion_summary": {"count": 3, "kinds": [{"kind": "give", "count": 2, "text": "2 tickets CoderHelm can take"}], "top": [], "batch": {"kind": "give", "keys": ["WEB-42", "ENG-142"], "text": "Give both to CoderHelm"}},
  "withdrawn": [{"key": "review:acme/web#478", "kind": "review", "target": "pr:acme/web#478", "text": "...", "withdrawn_reason": "..."}],
  "accounts": {"github": {"state": "linked", "login": "dana-ortiz"}, "jira": {"state": "linked|not_linked|not_connected", "name": "Dana Ortiz", "suggestion": null}},
  "prefs": {"layout": {"order": [], "rail": [], "hidden": [], "landing": ""}, "muted_kinds": []},
  "synced_at": "...",
  "decisions_read": {"plans": true, "security": true},
  "sources": [{"name": "Jira", "read": "ok|failed|off|old", "detail": ""}],
  "next": {"item": NeedItem, "more": [NeedItem], "group": "answer|unblock|fix|reviews|security", "group_title": "Answer CoderHelm", "why": "First because the plan waits for you"},
  "groups": [
    {"key": "yours", "title": "Yours now", "count": 7, "items": [{"item": NeedItem, "more": [], "group": "fix", "group_title": "Finish your pull requests"}], "bundles": [{"id": "security", "count": 12, "title": "12 security findings to decide", "action": {"label": "Open Security", "href": "/security"}, "since": "...", "keys": ["security:..."]}]},
    {"key": "waiting", "title": "Waiting on others", "count": 3, "summaries": [WaitingSummary], "items": [Waiting]},
    {"key": "working", "title": "With CoderHelm", "count": 2, "lead": "...", "items": [{"kind": "run", "work": Work}, {"kind": "pr", "item": Waiting}]}
  ],
  "counts": {"needs": 8, "waiting": 3, "working": 2, "status": "8 things need you · 3 wait on others · 2 with CoderHelm."},
  "folded": [{"key": "sprint|suggested|later|unowned", "title": "Your sprint", "summary": "4 open · CoderHelm can take 2 · Sprint 24, 6 working days left", "count": 2}]
}
```

`next`, `groups`, `counts` and `folded` are the page's order, made by `routes/foryou_turns.rs` from the lists above with Navigator's last kept stuck slice added to `needs.fix`: the one thing to do first and why it is first (in the words of what it waits on: only a question, a paused run and a call to approve wait for an answer, and a pull request names what its standing waits on, `merge_standing::first_because`), then each thing once by whose turn it is (three or more security findings as one bundle that counts once; rows idle for over 30 days folded under `later` as `stale`, never counted), and the counts with the sentence under the title, naming only what isn't zero. A group with nothing in it is left out. The dashboard shows this order and the MCP server's `for_you` tool answers with it in short, so both say the same next thing. See [foryou-speed.md](foryou-speed.md#the-order).

`NeedItem`: `key`, `group` (`reviews|returned|asks`), `kind` (the pull request's state, or `question|plan|security|wait|approval|not_requested`), `code` (what it waits on: `next.code` of the pull request, or a run's standing or status; absent on other rows), `label`, `where`, `title`, `why`, `since`, `who`, `by_coderhelm`, `action {label, href}`, `href`, `pr`, `run_id`, `ticket`, `suggested`, `size {lines, minutes}` (a pull request you are asked to review: its changed lines and about how long they take to read).

The team's plans that wait on a person and the security findings only a person can settle are rows of `needs.asks` (`foryou_decisions`: `plan:<id>`, `security:<id>`), counted and snoozed like the rest. Each list has 2.5 seconds; one that is slow or fails is false in `decisions_read`, and the dashboard then reads it from its own endpoint. Approving, starting or deleting a plan and fixing, dismissing or reopening a finding makes the person's page again.

A run in `working` has `waiting_on_you` only when `needs.asks` holds its question. One that stopped for another reason, such as the team's token limit, reads "Paused" with why in `note`.

`Ticket`: `key`, `title`, `url`, `status`, `status_category`, `points`, `type`, `repos`, `repo_source` (`label|ticket|history`), `fit {band, label, kind, why[], missing[], excluded}` (only on a ticket not started and not with CoderHelm), `delegated {run_id, status, stage, label, waiting_on_you, plan_first}` (`stage` `starting` or `not_started` before the run appears), `note`.

`Suggestion`: `key`, `kind` (`give|review`), `target` (`ticket:ENG-142`, `pr:acme/billing#218`), `text`, `action`, `href`, `reason`, `evidence[] {text, href}`, `effect`, `effort`, `deadline`, `as_of`, `kind_words`, `dismiss_reasons[] {code, label, effect}`, `back_because`.

The stats are the session's own; nothing else computes them, and no route reads another person's. `team_review` is the one number about others: the median wait of everyone asked for a review, naming nobody, and null under five reviews.

## Permissions

`GET /api/foryou` and the preview need "view". Settings, marks, suggestions and linking are the person's own ("own_account"). Giving a ticket needs "runs"; a nudge and its undo need "reviews". The plan needs "view", like the run page's.
