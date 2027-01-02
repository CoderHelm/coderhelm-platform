# The coder's loop

How CoderHelm turns a ticket into a change: explore, measure, plan the smallest
change, implement, review it against the ticket, prove it. Each step has a check
in code, so the loop holds whatever the model writes.

## Why

Two pull requests show what went wrong.

- **A catalog ticket** asked to list a few books under a second category. The
  plan added a second lookup table and helpers beside the existing one, and made
  a link sync that only inserts replace and delete links. The build added
  warnings, counters and a log level change in shared code, plus a long test
  with fake hooks and an invented payload. The right change was a few table
  entries, an insert that does nothing on conflict, and one small test.
- **A web ticket's** end-to-end tests for a third-party payment widget were
  rewritten more than once, each time on a guess about the widget's page. When
  a criterion met the widget's behaviour, the test was changed instead of the
  page.

The causes were in the loop, not only in prompt wording:

- The planner was told to use "2-4 tool calls" on a simple ticket and not to read
  whole files. It never saw the map it should have extended.
- The data rules told every change that touched a pipeline to add counters and a
  warning for each skip, and a fix round enforced it.
- Nothing compared the diff with the ticket. The scope checks compared files with
  the plan, and the plan was already too wide.
- Nothing stopped the coder writing before it searched, or adding a twin of a
  structure that was already there.
- Outside pages were never measured, and nothing caught a test bent to a vendor
  against a criterion.

## The loop

1. **Explore.** Before the planner runs, the worker searches the repository for the
   ticket's own names (backticked code, identifiers, quoted names, capitalised
   names) and gives the planner the hits (`plan_shape::existing_for_ticket`).
   The planner is told to read the structure it extends in full, along with its
   writers and readers.

2. **Measure.** The plan has a `## Measure first` section listing every outside
   system the change or its tests rest on, and how each was measured: `probe_page`
   for a page (from #734), a read-only lookup for data, or `None`. A plan for a
   ticket about an embed, vendor, portal, webhook or partner that measured nothing
   is sent back.

3. **Plan the smallest change.** design.md has five sections:
   - `## Reuse`
   - `## Must not change`
   - `## Measure first`
   - `## Smallest change`
   - `## Proof`

   `plan_shape::plan_gaps` sends the plan back when a section is missing. It also
   sends it back when the plan:
   - adds a name parallel to one it reuses or one the search found;
   - deletes, overwrites, upserts or prunes when the ticket asks for none of that;
   - changes logging or adds reporting the ticket doesn't ask for;
   - would change a test to match an outside system while the ticket's acceptance
     criteria say what the product must do.

   The Reuse section also says, for each helper that writes data, whether it
   only inserts or replaces and deletes. The worker reads each reused helper's
   body (`minimal_change::write_semantics`: a `DELETE`, an `ON CONFLICT DO
   UPDATE`, a delete-then-insert, a relation `.set(`). A plan that reuses a
   replacing helper on a path that only inserts today is sent back unless the
   ticket asks to replace. The catalog run's plan named the right table, then
   reused the link helper that deletes every link it isn't given.

   The plan also writes `## Criteria map`: one line for each acceptance
   criterion (or Expected line, when the ticket has no acceptance list) that
   names a page or what a person sees, with the page, an end-to-end test in
   the repository's suite that loads it, and what it asserts
   (`common::e2e_proof`). A plan without that line, or with a unit test in
   place of the end-to-end test, is sent back (`plan_shape::criteria_gaps`).
   Unit tests may go with it; they never replace it. A ticket once asked
   for one total on one page and got many unit tests and no test of the
   page (`incidents::cp_criteria_proven_both_ways`).

   Whatever is still open after the one send-back stays on the decision.

4. **Implement.** In the coder's tool loop (`explore_guard`):
   - The first write of a build is refused until a search has run and the write
     names what it reuses (`reuses`).
   - An edit that adds a top-level map, helper or config beside a similar existing
     one is refused unless it says why (`why_new`).
   - An edit that adds a helper whose name or body nearly matches one this
     build already added (in that edit or an earlier one) is refused unless
     it names what they share (`shares`). The check above compares new code
     with old, so three near-identical helpers added together once passed it.

   Both are kept as evidence lines. The coder's prompt carries the same rules
   (`SMALLEST_CHANGE_RULES`). The data rules ask for reporting on a skip only when
   the ticket asks for it.

5. **Review against the ticket.** After the build, the habits check reads the diff
   against the base and the ticket (`minimal_change::check`). It flags:
   - parallel structures;
   - twin helpers: two new helpers in the same diff whose names parallel each
     other, or whose signatures and bodies nearly match
     (`minimal_change::twin_helpers`);
   - deleting or overwriting semantics where the base only added;
   - log level changes;
   - new counters and log calls nobody asked for;
   - tests out of proportion to the code;
   - large fake payloads with no probe record.

   Each goes to the fix round as "make it smaller". A `Wider than the ticket:
   <path>: <why>` line keeps an item, except deletes and invented payloads: only
   the ticket can ask for those. The reviewer runs the same check. Deletes, an
   unobserved payload, and a test assertion flipped to an outside page's
   behaviour against an acceptance criterion are required findings
   (`review_rules::SMALLEST_RULE`).

6. **Prove.**
   The first round works out how the repository's CI installs and
   runs its tests (`common::test_env`: the test job's working folder, Python
   and Node versions, install steps and test steps). It records this on the
   run (`test_setup`). Every sandbox build of every later round, and the proof
   step's runs, restore that install from a cache named by the install steps
   and the manifests' blob ids. Only the first build installs and saves it.
   The coder is told the environment is ready and how the tests run. One run
   reinstalled its dependencies on every build, many minutes of builds.
   The CI job chosen is the one whose tests run for the plan's files
   (`test_env::from_workflows_for`). A workflow filtered to other paths, or a
   job in a folder none of the files is in, is used only when nothing fits
   better. A web change in a monorepo was once given another package's install
   and test commands (`incidents::cm_test_env_for_the_change`).

   Each new or changed test runs in the sandbox with and without the
   change (`habits_check`). A test the runner finds nothing in goes back to the
   coder, and the coder quotes the run's output in its Evidence.
   These runs install through CI's job for the test files. Without one, a
   workspace member installs from the workspace root. They have a budget
   of their own: a short step owes them to a fresh step, which runs them
   before any other check. How many ran, and why the rest didn't, is
   counted on the run and in the pull request (`incidents::tq_tests_run`). End-to-end code
   against another company's page uses only what a probe observed (#734).

   A proof fix round that answers a gap by looking (a query, a page, a check
   run) is judged again with what it found, even when it wrote no code
   (`proof::round_answered`, `incidents::cn_proof_answer_judged`).

   **The preview, wherever it is published.** The head commit's preview is
   found where the team's host or CI already publishes it, never only from
   a workflow CoderHelm recognizes (`preview_find`): the commit's
   deployments and their newest status, deploy statuses, preview checks,
   bot comments (edited in place, read row by row for a monorepo), a
   description link, then the team's address template (Settings,
   Repositories, Preview access; `{pr}`, `{branch}`, `{branch_slug}`,
   `{sha}`, `{short_sha}`). Only what is tied to the head commit counts
   first; the changed app's preview is picked when several apps publish
   one; a preview still building is waited on, looked at every two minutes,
   for at most an hour (`preview::settle`). A protected preview is opened
   with the one secret the team saved there (a header, a query parameter or
   a password), sealed, handed to the sandbox once and sent only to the
   preview's own host (`preview_access`); a sign-in wall is said with where
   to give that access.

   **An Expo app, on a hosted simulator.** An app has no preview address, so
   its UI proof opens EAS Updates instead: the pull request's and, when the
   team turns `before` on (off by default: it takes half the simulator time),
   the base branch's after it, on the same finished development build, on
   an iOS simulator Expo hosts (`ui_proof::expo`, `passes::ui_proof_expo`).
   A team connects it per repository (`/repos/:owner/:name/expo-proof`): the
   EAS project, its build profile, how its update branches are named (`{pr}`
   or `{branch}`; the base's is the branch the pull request merges into
   unless the team names one), an Expo access token, a test account
   when the app needs one, and when it runs (`off`; `label`, the default; or
   `always`). The model writes the steps and CoderHelm's driver
   (`services/worker/ui_proof/expo.mjs`) runs them; no model key goes to
   Expo. It waits for the head's other checks, since one of them publishes
   the update, and opens only an update published from the head commit (or
   GitHub's test merge of it); with none yet it tries again every 5 minutes,
   3 times. Where a merge waits for the proof and those checks still run
   after an hour, it tries once with what is there; the check holds the
   merge with its reason, and the proof is made once they are done. A check
   on a blank screen proves nothing. One session a proof and
   one proof at a time on a pull request, stopped at the end and limited to
   the minutes the team set (3 to 8), fewer when the install left less of the
   sandbox's time. The packages are installed before the token and the test
   account are fetched. A pull request
   a person opened gets one too, only while it carries the label: what to
   show comes from its description, its Jira ticket or its title, the frames
   go on the "CoderHelm UI proof" check, and one comment says how it went,
   with the pull request's own frames and a link to the session's video on
   Expo.

   **A browser's UI proof** (`common::ui_proof`, `passes::ui_proof`, the
   driver `services/worker/ui_proof/driver.mjs`). The model writes each
   criterion's steps from the code and the change. A criterion it can't write
   steps for isn't checked, and its reason is shown; no check is made up from
   the plan's words, and a scenario that looks for them on the page is taken
   out. Each page of an app started in the sandbox is opened once, unrecorded
   and for up to 90 seconds, before anything is filmed or timed, and so are
   the pages behind its links where their address can be read. A check that
   misses while the app's own server still owes the page an answer waits for
   it once, inside its own share of the proof's time; a press is never made
   twice, and waits for the scripts the page is still getting. A film isn't
   waited for. An answer a script asked for that began and went quiet is, once;
   after that it counts as one the page keeps open. The page itself and its
   scripts never do. A request that is never answered at all can't be told from
   a page still being built, so a check that misses beside it couldn't be made.
   The driver records which hosts a page asked and never heard from, sockets
   and event streams included: a check that doesn't pass on such a page is "couldn't check" with those hosts
   named, never "failed". The sandbox's proxy marks its own refusals
   (`X-CoderHelm-Egress`), since a browser shows one of a plain http request
   like any site's answer. A video starts with the first picture that has something on it,
   and a blank one or one under 2 seconds isn't kept; the proof says why.

   "Failed" takes evidence (`ui_proof::verdict::Failure`, which nothing else
   can build): the page opened, every host it draws with was reached, the
   app's own server had answered, and what the check looks for is in the code
   of the side it ran on or on the page. A text that isn't near the change is
   looked for in the whole repository at the commit (`ui_proof::code`), only
   where code puts text on a page. An error of the app's own server (500 and
   up) counts against the change only when the base answered the same request
   at the same step well, so one on an address only the change asks is
   "couldn't be checked", and so is a check for a text the app puts together
   while it runs, which no code holds. Without all of it the
   criterion "couldn't be checked", and says what was missing. What a proof
   may cause is decided in one place, `ui_proof::decision::Decision`: the
   coder's round, the description, and whether the check holds the merge. The
   results can't be read outside `common::ui_proof`, and a test names any
   source that reads the run's record of a proof without being on its list.
   CI runs the whole proof in a headless browser on a made-up shop for every
   change to it ("UI proof in a real browser", part of "Rust (workspace)").

   A video a person asks for where the setting is off is theirs alone
   (`State::alone`; the watch's `Act::ShowVideo`): its result goes in its own block of
   the description and on its neutral check, and no coding round, ready
   decision or rebuilt description follows from it. With the setting on, what
   fails goes to the coder. When nothing can be checked, a person who asked
   still gets a look (`State::look`): the changed page opened on both sides
   and slowly scrolled to where they differ, with no result claimed. A page
   that asks to sign in is never in it. One rule (`asksToSignIn` in the
   driver) tells such a page, for a scenario and for a look: where the page
   went against where it was asked to go, what it was answered with, and
   whether its form is the sign-in itself. A page of the app with a password
   field of its own (a checkout, a registration, a changed password) isn't
   one, nor is a page where an earlier check of the scenario passed while the
   same form was on it. Unsure, the check couldn't be made and the look isn't
   kept. A scenario that comes to such a page, if only on its way to another,
   keeps no picture, video or trace of it; one whose own address it was
   written to open is the page under test. A closed shadow root written
   in a page's HTML can't be reached from outside, so what is private in it
   isn't painted over; an email address in a picture of it is still found by
   the OCR. A video that is
   missing says why (`Leg::no_video`). What is private is painted over before
   every picture, and only media the results name leave the sandbox. The
   setting is read again when the proof is there; turned off, what was made
   before stays as it is and nothing is made again.

   **Two ways, end to end.** Before the pull request is called done, once
   its preview is up and its own end-to-end checks passed, the pull request
   watch runs each criterion's test (the one the criteria map names, else a
   changed spec that loads the criterion's page) on the base branch's
   deployment (staging) and on the preview, in the sandbox, with the runner
   that reproduces a red check (`ci_repro::two_way`, from #754). Both results
   are kept on the run (`e2e_proof`), said on the run page, and written into
   the pull request: a proven criterion as a check with both results,
   anything else as unverified with what each side did
   (`description_facts::with_two_way`).
   - Fails on staging, passes on the preview: proven.
   - Passes on both: it doesn't test the ticket; back to the coder.
   - Fails on the preview, or no test of the page on the head: back to the
     coder.
   - A side that couldn't run (no browser, no network, no address):
     unverified, with the reason, on the pull request. Never a silent pass.

   Work it sends back is a fix round (`resume::queue_own_review_round`), and
   the ready decision waits while the proof runs or the round fixes it
   (`ready::decide`, `e2e_proof::standing`).

7. **Commit and push.**
   Each gate runs where the commit is made, not as a line in the prompt
   (`common::push_gate`, `passes/push_checks.rs`).

   - **The checks come from the repository.** `run_checks` adds the scripts
     of each package that owns a touched file: its test script, its type
     check (`check-types`, `typecheck`) and its lint. When a non-test file
     changed, the package's whole unit suite runs, because a shared helper
     breaks callers outside the diff. Only a change to nothing but test
     files runs just those files. This step replaces the test line taken
     from the first workflow that had one. On one pull request that line was
     another package's test command, which passed with no tests while the
     touched files' tests failed.
   - **A browser suite is CI's** (`common::browser_suite`). A package whose
     suite drives a browser, by its test script, its folder (`e2e/`) or a
     dependency on Playwright or Cypress, gets no test step in the sandbox.
     Its type check and lint still run. Unit tests beside an end-to-end suite
     still run: through the package's own unit script, or the unit half of a
     script that chains both. A fix only browser tests cover is pushed with
     `Unverified:` when its other checks pass, and CI judges it.
   - **Checks before every push** (`push_checks::before_push`, in every step
     of a CI fix round before `round::land`). If the checks ran on the fix's last edit
     and passed, the fix is pushed and the commit records what ran. If they
     failed, or never ran on the last edit, the fix is not pushed: the next
     attempt continues on the same edits with the failing output, in this step
     or a fresh one (`held_fix`). The same failures holding a fix twice end
     the round, and the run says a fix was made and what holds it. If the
     sandbox couldn't run them (the install failed, or there is no sandbox),
     the fix is pushed with an `Unverified:` line saying why and what ran.
   - **Whose failure it is** (`common::whose_failure`). Each check step's
     result is kept on the run with the tree it ran on (`sandbox_steps`). A
     red step that failed the same way on the code before the fix doesn't
     hold it: the fix is pushed with `Unverified:` and that reason. When the
     run has no result for that code, the red steps run on it once. A new
     failure always holds the fix, and so does one CI reported.
   - **A failing step's output** (`checks::script`). Failing steps share the
     kept output and passing ones take none. A test step prints its failing
     tests, then their errors, then the end of its output.
   - **The message matches the diff** (`round::land`,
     `push_gate::true_message`). A message is rewritten from the diff when
     it says revert, remove or drop while the diff adds test lines or more
     than it removes, when it says add while the diff only removes, or when
     it names a file the commit doesn't touch.
   - **A revert takes its tests with it** (`push_gate::removed_symbols`,
     `still_expected`). A commit that removes a definition a test still
     names is held until that test is reverted or updated in the same
     commit.
   - **Two fixes per failing test** (`push_gate::FixLedger`, kept on the run
     as `ci_test_fixes`). The failing tests are read from the failure report
     or the log (vitest, jest, Playwright, pytest, cargo, go), or, when they
     can't be, the failing checks are used. After two pushed fixes a test that
     is still red stops the rounds: the pull request and the run name the
     test and its error, and nothing more is pushed. The branch is never
     rolled back to an older green head, and a planned task is never taken
     out to turn CI green. Only a dependency run's newest set of bumps comes
     out (`resume::take_out_failing_bumps`). Several runs had rolled back,
     some of them with tests left behind that expected the reverted code.
   - **No log is no reason to stop** (`push_gate::logs_unread_brief`,
     `hold_no_logs`). When CI's job log can't be read, the fix brief gives
     the owning package's commands so the fixer reproduces the failure in the
     sandbox. Any sentence that blames the missing log is replaced.
   - **Fixtures use looked-up ids, and tests are sized to the behaviour**
     (`minimal_change::made_up_ids`, `repeated_cases`, in the habits check).
     Ids like `item-a` or `id-1` are sent back when the run's lookups
     returned real ids. Three or more added cases that differ only in their
     values are sent back as one case per behaviour. The size check (test
     lines against code lines) runs too; it fires on a run that added hundreds
     of test lines for a few dozen lines of code.

8. **Rounds agree.**
   Planned work that a review commit on the pull request took out is not
   built again by a planned-work round, and the run says which commit took it
   out. When an acceptance criterion of the ticket asks for it, the ticket
   wins: it is built, and the reply to the review says why
   (`round_agree`, `incidents::co_rounds_agree`).

9. **Scope is decided once.**
   The plan writes `## Out of scope` in design.md, one `- <item>: <why>` line
   each, naming the code that would show it (backticked names, paths, routes).
   A product question the ticket doesn't settle is decided there with its
   default; it is never asked in the pull request. The plan goes back when the
   section is missing, a question is left open, an item has no reason, an
   acceptance criterion asks for an item it leaves out, a task names an
   out-of-scope item, or a task is open-ended ("switch any other caller")
   (`scope_ledger::plan_gaps`).
   When the plan is generated, before any code, the run keeps a scope ledger
   (`common::scope_ledger`, run attribute `scope_ledger`): the ticket's
   acceptance criteria as read by `stop_judge::acceptance` (the same list the
   criteria-to-test mapping reads) are in scope, the plan's out-of-scope lines
   are out. A plan revision never rewrites it. Every later round is held to it:
   - the tests and scope check reads the diff, tests included, and sends back
     each out-of-scope item it brings in (tests are exempt from "inside the
     plan", never from the ledger);
   - a planned-work round never builds an item the ledger leaves out, next to
     `round_agree`'s rule for what a review took out;
   - a round that must build one writes `Scope change: <item>: <why>`; it is
     accepted only when the why cites an acceptance criterion or a person's
     comment on the pull request, and the ledger records who moved it in.
   (`incidents::sl_scope_decided_once`)

   What people say decides scope as they say it (`Ledger::take_people`).
   When the ledger is seeded, and on each round's comments (the habits check
   and the planned-work rounds), an out-of-scope entry that a person's answer
   or comment asks for moves into scope and records who asked. No
   `Scope change:` line is needed. From then on, a diff that takes that work
   out is a breach that goes back to be put back. A comment that keeps the
   item out moves nothing. One run agreed with a reviewer's answer
   and then reverted the work the answer asked for
   (`incidents::sn_person_answer_moves_scope`).

10. **The description describes the head.**
   On every push the description is rebuilt from the head's facts
   (`description::build`; Problem, Changes, Risk, Verification). The written
   text is held to the head and the ledger (`description_facts::hold_scope`):
   - sections about earlier attempts, pushes and waits go; the revert and
     "CI is failing" lines stay for `ci_lines`, which drops them once untrue;
   - a sentence saying something is out of scope, untouched or put back while
     the diff changes it goes (`scope_ledger::contradictions`), and a change
     to a file not in the diff goes (`pr_claims`);
   - open product questions become out-of-scope defaults;
   - the written notes fit a length scaled to the changed lines of code, tests
     and generated files left out (150 to 600 words), with the run page for
     the rest.
   Changes ends with one Out of scope line rendered from the ledger. An item
   the diff brings back is never shown as out of scope; it is listed as not
   verified until it is taken out or moved in. `pr_body::defects` fails a body
   that asks an open product question.
   What a person asked to have in the description stays at every rebuild, in
   its own block (`common::asked_words`): up to eight short lines, marked as
   added on request, until somebody asks to have a line changed or taken out.
   The reply to them says what the description shows (`description::landed`).
   (`incidents::sm_description_of_the_head`)

11. **A bug is reproduced before it is planned.**
   For a bug, the planner has `reproduce_on_base` (`passes::reproduce`). The
   tool runs one call or command in the sandbox on the base branch's head, in
   the run's test environment, and returns its exit code and output. Each run
   is kept.

   design.md has a `## Reproduce` section (`common::repro_first::reproduce_gaps`)
   with these fields:
   - `Inputs:` lists the ticket's ids and names, with every stored variant a
     read-only lookup found, and says where they came from.
   - `Ran on base:` is a command this run ran with the tool.
   - `Output:` quotes what that command printed.
   - `Wrong line:` names the `path:line` where the existing code goes wrong.

   A run that tried and can't reproduce writes `Unverified:` with why. It is
   kept as unverified, never skipped silently.

   The fix goes in the mechanism the wrong line is in (`reuse_gaps`).
   `## Smallest change` names it, or says why it can't hold the fix. A plan
   that adds a new resolution path beside it (a keyword match, a new
   resolver) goes back.

   A question the plan decides with a default goes back unless it carries
   `Looked up: <what it showed>` or `No lookup settles it: <why>`. This
   applies when a page load or a query would answer it (`question_gaps`).

   After the build:
   - **Diff size.** A diff that changes more than 40 lines of code (map and
     list entries aside) for a ticket that names 1 to 12 records goes back to
     be narrowed (`minimal_change::whole_path`). A `Wider than the ticket:`
     line keeps it, with the reason.
   - **Fail on the base.** Each new test runs on the base and on the head the
     way CI runs it. That includes a CI loop that runs each test file in
     turn (`TestEnv::file_command`, `habits_check::file_cmd`). A
     bug fix that no test was shown to fail on the base for says `Unverified:`
     in its description.

   (`incidents::rp_reproduce_before_planning`)

## Which repo, and when a wait ends

- **The ticket's repo.** A Jira ticket that names its repo (a `Repo:` line, or a
  title naming one connected repo) runs there. That comes before the project's
  default repo and the model's pick, and the plan's repo check never moves the
  run away from it (`repo_pick::ticket_named_repo`).
- **Work in another repo.** When the plan puts part of the change in another
  connected repo, that repo gets its own linked pull request in the same run,
  if the team's agent permissions allow it (`infra_repo::link_named_change`).
  An outside step that asks for a pull request elsewhere is never run against
  this pull request; it says why (`outside_work::other_repo_pr`).
- **A retry starts in the ticket's repo.** No repo switch, after planning or
  before implementing, leaves the repo the ticket names
  (`repo_pick::switch_blocked`). A Retry of a run that worked in another repo
  plans again here and keeps the ticket's branch already here; CoderHelm's own
  pull request that run left in the other repo is closed once, after the
  agent-permission check, with a short note (`repo_pick::retry_start`,
  `incidents::vs_retry_starts_in_the_named_repo`).
- **Review and plan agree.** Hunks that shorten a file a review comment asks to
  cut down are kept by the scope check. A quoted template line is never a test
  command. Planned work in a file CoderHelm's review asked for less of, or in a
  file whose review fix a round was refused for undoing, is not planned work
  left (`round_agree::settled_by_review`, `finish_planned::drop_settled`).
- **Every wait ends.** An outside step stops waiting after 30 minutes when the
  workflow it started never shows up, 6 hours when its run never ends, a day
  when an approval is never answered, or at once when the pull request merges
  or closes. The run page says what it waits on and until when. The CI wait
  follows the current head (`ci_watch::for_head`). Without Actions: write no
  re-run is tried; the run says so once (`outside_exec::actions_write_missing`).
- **No wait is left without a chain.** A hand-off clears the due check it
  armed. A run still waiting on CI with no check due and no write for an hour
  (`ci_watch::parked`), such as one handed off before a release changed how
  waits end, is picked back up by the self-heal sweep with one resume, at most
  three times (`resume::redrive_parked_waits`).
- **An outage of CoderHelm's own servers never ends a run.** When the token
  broker of a hybrid install doesn't answer (any answer without CoderHelm's
  own reason is an outage, whatever its status), recovery tries the same pass
  again no sooner than the broker is asked again, and the run guard doesn't
  count those tries (`run_guard::NextStep::Retry`). Out of tries, or when a
  stopped run's pull request can't be opened for it, the run waits: on its
  pull request when it has one (with a resume that reads its checks), else
  parked at its step, looking again every few minutes by itself
  (`run_guard::wait_out_unreachable`). Only "no branch" and "no work" end a
  stopped run (`stop_pr::OpenError`).
- **A status write keeps its plan gate.** `run_status` and `needs_input`
  come last of a request's expressions and return a `StatusUpdate` that only
  takes values and is sent: a caller's condition is set before them, joined
  with the plan gate, and none can be set after. Every caller is checked
  against DynamoDB's rule that each name and value given is used
  (`run_ending::placeholders`).

(`incidents::vq_two_repo_ticket_runs_end`, `incidents::vr_parked_ci_wait_picked_up`,
`incidents::ze_outage_never_ends_a_run`, `incidents::zf_ending_write_keeps_its_gate`)

## Two attempts at a risky ticket

For a kind of work where the allocator's own record shows two lighter-model
attempts paying per dollar (`rewards::attempts::decide`), a risky ticket is
tried twice. Right after triage the run makes the pair's record (one per
ticket, `common::two_attempts::PairRecord`) and sends the second attempt as
its own run, linked to the first (`attempt_of`, `attempt_no`), on its own
branch (`-a2`), with half of the earned budget and a prompt strategy other
than the first's. If the second cannot be sent, the record is taken back and
the ticket has one attempt with its whole budget.

- **One ticket's work.** The one-run guards admit the second attempt exactly
  once, because the pair names it; a third attempt is never started and a
  ticket never has two open pairs. Neither attempt takes the other's pull
  request or branch as its own earlier work.
- **Drafts until chosen.** Both pull requests are drafts labelled
  `coderhelm-attempt`. The ready decision (`ready::decide`) waits while the
  pair is open, and sends neither to review, so only the one that is kept is
  ever marked ready.
- **One voice.** While the pair is open neither run comments on the ticket;
  the pair's one comment comes from the selection, and afterwards the kept
  attempt speaks.
- **The selection** (`passes::two_attempts::sweep`, on the maintenance tick)
  runs when both attempts have settled their checks or hit their limits, or
  after eight hours. A person's choice first, then CI, then the separate
  Claude judge only on a tie CI cannot break, then the cheaper attempt. The
  kept attempt goes through the normal ready, review and merge path. The
  other's pull request gets one short line and is closed, its branch is
  deleted, and its run ends as a sibling-lost handback that counts for no
  strategy. If one attempt stops the other goes on alone; if both stop the
  ticket hears one outcome.
- **Bounded.** The halves never pass the earned budget, the daily and
  lifetime limits or the feature's ceiling. An admin's off switch stops new
  pairs only; a pair in flight finishes.

(`incidents::zn_two_attempts_are_one_tickets_work`)

## What is deterministic

Everything above except the model's own writing: the searches, section checks,
word checks, definition parsing, diff checks and refusals are plain code with unit
tests. `incidents::bz_smallest_change` replays both pull requests through the plan
gate, the coder's guard, the habits check and the reviewer. The plans and diffs
as they were are sent back; the small ones pass.

## Sources

- Claude Code best practices: explore, then plan, then code; give the agent a way
  to verify; review against the spec. https://code.claude.com/docs/en/best-practices
- Claude prompting best practices: the minimum complexity the task needs; don't
  touch code you weren't asked to change; tests check correctness and don't define
  the solution.
  https://platform.claude.com/docs/en/build-with-claude/prompt-engineering/claude-prompting-best-practices
- Building effective agents: ground truth from the environment at each step; tools
  that are hard to misuse. https://www.anthropic.com/engineering/building-effective-agents
- SWE-agent: search tools, a bounded file viewer, and edits checked as they are
  made. https://arxiv.org/abs/2405.15793
- OpenHands: agents that browse and run code in a sandbox to see the real system.
  https://arxiv.org/abs/2407.16741
- Agentless: find the files, then the functions, then the lines, before editing;
  keep only reproduction tests that fail on the original code.
  https://arxiv.org/abs/2407.01489
- Aider: a repository map so the model reuses what exists; edits that send only
  the changed parts. https://aider.chat/docs/repomap.html,
  https://aider.chat/docs/more/edit-formats.html
- Google engineering practices: one self-contained change per CL; reviewers look
  for over-engineering and features nobody asked for.
  https://google.github.io/eng-practices/review/developer/small-cls.html,
  https://google.github.io/eng-practices/review/reviewer/looking-for.html
