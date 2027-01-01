"""
Stuck Run Cleanup Lambda

Triggered by EventBridge every 10 minutes. Scans for runs stuck in
"running" status longer than the Lambda timeout (15 min) + buffer.
Marks them as failed so they don't block the dashboard forever.

A failed run always says why (`error_message`) and in which pass
(`failed_pass`), like every other failure (services/common/src/run_fail.rs).
The pass is the last one the run is known to have reached: the record's
`current_pass`, else the last entry of its `pass_history`, else its
checkpoint, else its newest pass trace. A run that reached none of them
stopped before its first pass, and the message says so instead of
"during unknown pass".

Fix rounds (services/common/src/run_round.rs): a CI fix, review fix or
feedback round on an open pull request has its own time budget, recorded on
the run as `round` with a `deadline_at`. The sweep leaves a run alone until
that deadline (plus a grace period) has passed, however long the run itself
has existed. And a stuck run whose pull request is open is never marked
failed: it is completed with `round_incomplete` saying the last round didn't
finish, so the person sees "Pull request open; the last fix round didn't
finish" and can resume it.

Runs waiting on a person (services/common/src/run_wait.rs): a `needs_input`
run always names what it waits for (`waiting_on`: its questions, or one
action such as reviewing its pull request). The sweep reads every
`needs_input` run too:
- one that names nothing (written before that rule, or by hand) is reported
  (`run_waiting_unasked` in the log, counted by the monitoring stack) and
  given a named wait: the review of its pull request when it has one, else
  a Retry with the reason it stopped. The reason is the run's
  `error_message`, else its `outside_change_report`, else its own last
  progress note (runs that stopped on an open pull request or an unsure fix
  location wrote it only there). The worker then sends the usual
  `run.needs_input` notification for it. A wait named earlier without a
  reason gets the reason filled in, with no new notification;
- one still waiting WAIT_REMIND_AFTER_HOURS after its wait started gets one
  reminder through the same notification.
"""

import json
import logging
import os
from datetime import datetime, timezone, timedelta

logger = logging.getLogger()
logger.setLevel(logging.INFO)

RUNS_TABLE = os.environ.get("RUNS_TABLE_NAME", "coderhelm-prod-runs")
TRACES_TABLE = os.environ.get("TRACES_TABLE_NAME", "")
CHECKPOINTS_TABLE = os.environ.get("CHECKPOINTS_TABLE_NAME", "")
MAX_RUN_MINUTES = int(os.environ.get("MAX_RUN_MINUTES", "20"))
# awaiting_ci can legitimately last a while (slow CI); only reap it well past
# the worker's own 24h wall cap, in case no resume ever fired to enforce it.
MAX_AWAITING_CI_HOURS = int(os.environ.get("MAX_AWAITING_CI_HOURS", "26"))

# The only statuses the sweep touches. A run a person ended (cancelled or
# closed) is never swept, and neither is any other finished run.
SWEPT_STATUSES = ("running", "awaiting_ci")

# Runs waiting on a person. Mirrors services/common/src/run_wait.rs (a test
# there reads these lines).
NEEDS_INPUT = "needs_input"
COMPLETED = "completed"
FAILED = "failed"
WAITING_ON_FIELD = "waiting_on"
REMINDED_FIELD = "wait_reminded_at"
WAIT_REMIND_AFTER_HOURS = 24
QUESTIONS_FIELD = "questions"
# A judged question's default and deadline (worker stop_judge::keep_ask_deadline)
# and the sweep's claim on it: settle_waiting reads them, so the scan must too.
# The scan once left them out, every deadline read as absent, and no default
# was ever taken.
WAIT_FIELDS = ("ask_default", "ask_deadline", "ask_default_taken_at")
# The worker's queue: the reminder and the notice for a named wait go out as
# a `run_waiting` message (services/common/contract/worker_messages.json).
TICKET_QUEUE_URL = os.environ.get("TICKET_QUEUE_URL", "")

# Values of current_pass that name a state, not a pass the run was doing.
NOT_A_PASS = {"", "unknown", "cancelled", "closed", "done", "awaiting_ci"}
BEFORE_FIRST_PASS = "before its first pass"

# Mirrors services/common/src/run_round.rs (a test there reads these lines).
ROUND_FIELD = "round"
INCOMPLETE_FIELD = "round_incomplete"
ROUND_BUDGET_SECONDS = 750
# A ticket run works in steps (services/worker/src/passes/steps.rs): each
# step queues the next as a new message and records `step_queued_at`. A step
# that is queued and hasn't started (a full queue) is not stuck; past this
# long, it is.
STEP_QUEUED_FIELD = "step_queued_at"
MAX_STEP_QUEUED_HOURS = int(os.environ.get("MAX_STEP_QUEUED_HOURS", "6"))
ROUND_SWEEP_GRACE_SECONDS = 300

# A run whose plan still owes a repository (services/common/src/plan_repos.rs,
# `plan_owed`) and that sits in "running" with no step is the worker's own
# plan sweep's to restart (services/worker/src/passes/plan_continue.rs,
# ORPHAN_LEASE_SECS, 20 minutes): this sweep leaves it alone for longer, and
# still ends it past this if the worker never did. A test there reads it.
PLAN_OWED_FIELD = "plan_owed"
MAX_PLAN_ORPHAN_MINUTES = 60

# The absolute ceiling of a run. Mirrors services/worker/src/passes/run_ceiling.rs
# (a test there reads these lines). The worker refuses a run over it at its one
# entry point and at every model call; this reads the same counts from outside
# the worker, so a run still stops if the worker's own checks are broken.
MAX_RUN_PASSES = 300
MAX_RUN_CONTINUATIONS = 50
MAX_RUN_WORKED_SECS = 57600
MAX_RUN_SPEND_USD = 200.0
MAX_RUN_TOKENS = 4000000
MAX_RUN_DAY_TOKENS = 2000000
ROUND_LABELS = {
    "ci_fix": "CI fix round",
    "review_fix": "review fix round",
    "feedback": "feedback round",
    "security_fix": "security fix round",
    "conflict_fix": "conflict round",
    "planned_work": "planned-work round",
}

_dynamodb = None
_sqs = None


def _db():
    global _dynamodb
    if _dynamodb is None:
        import boto3

        _dynamodb = boto3.resource("dynamodb")
    return _dynamodb


def _queue():
    global _sqs
    if _sqs is None:
        import boto3

        _sqs = boto3.client("sqs")
    return _sqs


def _json(value):
    try:
        return json.loads(value) if isinstance(value, str) and value else None
    except ValueError:
        return None


def asks_something(run):
    """True when a run record names what it waits for: questions to answer
    or a named action (the same test as run_wait::asks_something)."""
    asked = _json(run.get(QUESTIONS_FIELD)) or {}
    questions = asked.get("questions") if isinstance(asked, dict) else None
    if any(
        isinstance(q, dict) and str(q.get("question") or "").strip()
        for q in (questions or [])
    ):
        return True
    wait = _json(run.get(WAITING_ON_FIELD))
    return isinstance(wait, dict) and bool(str(wait.get("action") or "").strip())


# What the sweep writes when a run names no reason anywhere, and the notes
# it adds itself: neither is a run's own reason for stopping.
NOTHING_SAID = "It stopped waiting on a person without saying what for."
SWEEP_NOTES = ("This run was waiting with nothing asked", "Reminder: still waiting")
OUTSIDE_CHANGE_FIELD = "outside_change_report"
NOTES_FIELD = "progress_notes"
REASON_CHARS = 400


def _one_line(text):
    return " ".join(str(text or "").split())


def _cut(text):
    text = _one_line(text)
    return text if len(text) <= REASON_CHARS else text[: REASON_CHARS - 1].rstrip() + "…"


def without_json(text):
    """`text` with any raw JSON object or array taken out, as
    common::rendered::without_json does: an API error's body never reaches
    the reader. A bracket holding no `"key":` is prose and is kept."""
    out, span, depth = [], [], 0
    for c in str(text or ""):
        if depth == 0 and c not in "{[":
            out.append(c)
            continue
        if c in "{[":
            depth += 1
        elif c in "}]":
            depth = max(0, depth - 1)
        span.append(c)
        if depth == 0:
            chunk = "".join(span)
            if '":' not in chunk:
                out.append(chunk)
            span = []
    chunk = "".join(span)
    if '":' not in chunk:
        out.append(chunk)
    joined = " ".join("".join(out).split()).replace(" .", ".").replace(" ,", ",")
    return joined.replace(":.", ".").replace(",.", ".").strip().rstrip(":,; ")


def outside_change_reason(report):
    """The headline and finding of a run's outside-change report (markdown:
    a bold headline, then "**What I found:** ..."), as one line."""
    lines = [ln.strip() for ln in str(report or "").splitlines() if ln.strip()]
    if not lines:
        return ""
    head = lines[0].strip("*# ").rstrip(".")
    found = next(
        (ln.split(":**", 1)[1].strip() for ln in lines[1:] if ln.lower().startswith("**what i found:**")),
        "",
    )
    return _cut(f"{head}: {found}" if found else f"{head}.")


# Progress notes that record a step done, never a reason to stop.
STEP_NOTES = ("Triaged as", "Plan generated", "Plan reviewed by", "Planning again")


def last_stop_note(notes):
    """The run's own last progress note (the sweep's notes skipped): the run
    stopped right after it, so it says why. A routine step note says only
    where it stopped. Notes are dicts with a `message`, oldest first (worker
    run_lists::append_note)."""
    for n in reversed(notes if isinstance(notes, list) else []):
        msg = _one_line(n.get("message") if isinstance(n, dict) else n)
        if not msg or msg.startswith(SWEEP_NOTES):
            continue
        if msg.startswith(STEP_NOTES):
            return _cut(f"It stopped right after its last step ({msg.rstrip('.')}) without saying why.")
        return _cut(msg)
    return ""


def stop_reason(run):
    """Why a waiting run stopped, from the newest place the worker records
    it: its error_message, its outside-change report, else its last own
    progress note. Empty when none says."""
    return (
        _cut(run.get("error_message"))
        or outside_change_reason(run.get(OUTSIDE_CHANGE_FIELD))
        or last_stop_note(run.get(NOTES_FIELD))
    )


def named_wait(run, now_iso):
    """The wait for a needs_input run that named none: its pull request's
    review when it has one (it did its work), else a Retry with its reason.
    The words mirror WaitingOn::review_pr and mark_run_stopped_by_guard."""
    reason = stop_reason(run)
    if has_pull_request(run):
        try:
            number = int(run.get("pr_number") or 0)
        except (TypeError, ValueError):
            number = 0
        action = f"Review pull request #{number}" if number > 0 else "Review the pull request"
        if reason:
            # An API error's JSON body is no reading for a person, and the
            # pull request's draft state is CoderHelm's to change.
            detail = (
                f"Open on the pull request: {without_json(reason).rstrip('.')}. Push a fix or "
                "comment on it, and CoderHelm picks it up from there."
            )
        else:
            detail = (
                "The work is on the pull request. Review it, push a fix or comment on it, and "
                "CoderHelm picks it up from there."
            )
        return {
            "action": action,
            "detail": detail,
            "url": str(run.get("pr_url") or ""),
            "since": now_iso,
        }
    return {
        "action": "Read why CoderHelm stopped this run, then press Retry or close it",
        "detail": reason or NOTHING_SAID,
        "since": now_iso,
    }


def said_nothing(run):
    """A wait this sweep named earlier without a reason, for a run whose
    record now gives one: the wait's detail is filled in (no new notice)."""
    wait = _json(run.get(WAITING_ON_FIELD))
    return isinstance(wait, dict) and wait.get("detail") == NOTHING_SAID and bool(stop_reason(run))


def wait_since(run):
    """When the current wait started: its waiting_on's `since`, else when its
    questions were asked, else when the run was created. Never the last
    update: every note moves updated_at, the reminder's own note included,
    so a wait counted from it was due its "one" reminder again every day."""
    wait = _json(run.get(WAITING_ON_FIELD)) or {}
    since = _parse_time(wait.get("since")) if isinstance(wait, dict) else None
    asked = _json(run.get(QUESTIONS_FIELD)) or {}
    asked_at = _parse_time(asked.get("asked_at")) if isinstance(asked, dict) else None
    return since or asked_at or _parse_time(run.get("created_at") or run.get("updated_at"))


def reminder_due(run, now):
    """One reminder, WAIT_REMIND_AFTER_HOURS into the wait (run_wait::reminder_due).
    A run paused on the team's token limit (its wait carries a `pause`) waits
    on nobody: it resumes by itself when the month turns or the limit is
    raised, so it gets no reminder."""
    wait = _json(run.get(WAITING_ON_FIELD)) or {}
    if isinstance(wait, dict) and wait.get("pause"):
        return False
    since = wait_since(run)
    if since is None or now - since < timedelta(hours=WAIT_REMIND_AFTER_HOURS):
        return False
    reminded = _parse_time(run.get(REMINDED_FIELD))
    return not (reminded is not None and reminded >= since)


def waiting_message(run, why):
    """The worker message that sends the notification (contract: run_waiting)."""
    return {"type": "run_waiting", "team_id": run["team_id"], "run_id": run["run_id"], "why": why}


def _send_waiting(run, why):
    if not TICKET_QUEUE_URL:
        logger.warning(f"No TICKET_QUEUE_URL: the {why} notice for {run['run_id']} isn't sent")
        return False
    try:
        _queue().send_message(
            QueueUrl=TICKET_QUEUE_URL, MessageBody=json.dumps(waiting_message(run, why))
        )
        return True
    except Exception as e:
        logger.error(f"Could not queue the {why} notice for {run['run_id']}: {e}")
        return False


def deadline_passed(run, now):
    """A question the stop judge let the run ask carries a default and a
    deadline (worker passes::stop_judge::keep_ask_deadline). Once it passes
    with no answer, reversible work goes ahead with the default."""
    if not str(run.get("ask_default", "")).strip():
        return False
    due = _parse_time(run.get("ask_deadline"))
    return due is not None and now >= due


def take_default(runs_table, run, now):
    """Claims the deadline once (the worker restarts the ticket with the
    default as its answer). Returns True when this sweep claimed it."""
    key = {"team_id": run["team_id"], "run_id": run["run_id"]}
    try:
        runs_table.update_item(
            Key=key,
            UpdateExpression="SET ask_default_taken_at = :now",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":now": now.isoformat(), ":ni": NEEDS_INPUT},
            ConditionExpression="#s = :ni AND attribute_not_exists(ask_default_taken_at)",
        )
    except _db().meta.client.exceptions.ConditionalCheckFailedException:
        return False
    except Exception as e:
        logger.error(f"Could not claim the deadline of {run['run_id']}: {e}")
        return False
    return _send_waiting(run, "deadline")


def settle_waiting(runs_table, run, now):
    """A needs_input run: take a passed question deadline's default, name
    its wait when it names none, say why on a wait named without a reason,
    or remind once. Returns "defaulted", "named", "explained", "reminded"
    or ""."""
    run_id = run["run_id"]
    key = {"team_id": run["team_id"], "run_id": run_id}
    now_iso = now.isoformat()
    if deadline_passed(run, now) and not run.get("ask_default_taken_at"):
        if take_default(runs_table, run, now):
            logger.info(f"Run {run_id}: question deadline passed, going ahead with the default")
            return "defaulted"
    try:
        if not asks_something(run):
            wait = named_wait(run, now_iso)
            # The metric filter in the monitoring stack counts this text.
            logger.warning(
                f"run_waiting_unasked: {run_id} waited on a person with nothing asked "
                f"(since {run.get('updated_at', 'N/A')}); now waits for: {wait['action']}"
            )
            runs_table.update_item(
                Key=key,
                UpdateExpression="SET #w = :w",
                ExpressionAttributeNames={"#s": "status", "#w": WAITING_ON_FIELD},
                ExpressionAttributeValues={":w": json.dumps(wait), ":ni": NEEDS_INPUT},
                ConditionExpression="#s = :ni",
            )
            _send_waiting(run, "named")
            return "named"
        if said_nothing(run):
            wait = _json(run.get(WAITING_ON_FIELD))
            wait["detail"] = named_wait(run, now_iso)["detail"]
            runs_table.update_item(
                Key=key,
                UpdateExpression="SET #w = :w",
                ExpressionAttributeNames={"#s": "status", "#w": WAITING_ON_FIELD},
                ExpressionAttributeValues={":w": json.dumps(wait), ":ni": NEEDS_INPUT},
                ConditionExpression="#s = :ni",
            )
            logger.info(f"Run {run_id}: its wait now says why it stopped")
            return "explained"
        if reminder_due(run, now):
            since = wait_since(run)
            runs_table.update_item(
                Key=key,
                UpdateExpression="SET #r = :now",
                ExpressionAttributeNames={"#s": "status", "#r": REMINDED_FIELD},
                ExpressionAttributeValues={
                    ":now": now_iso,
                    ":ni": NEEDS_INPUT,
                    ":since": since.isoformat(),
                },
                # Once per wait, even when two sweeps overlap.
                ConditionExpression="#s = :ni AND (attribute_not_exists(#r) OR #r < :since)",
            )
            _send_waiting(run, "reminder")
            return "reminded"
    except _db().meta.client.exceptions.ConditionalCheckFailedException:
        logger.info(f"Run {run_id} moved on or was reminded already")
    except Exception as e:
        logger.error(f"Could not settle the waiting run {run_id}: {e}")
    return ""


def last_known_pass(run, checkpoint_pass="", trace_pass=""):
    """The last pass the run is known to have reached, or "" if none."""
    current = (run.get("current_pass") or "").strip()
    if current not in NOT_A_PASS:
        return current
    for entry in reversed(run.get("pass_history") or []):
        p = (entry.get("pass") or "").strip() if isinstance(entry, dict) else ""
        if p not in NOT_A_PASS:
            return p
    for p in (checkpoint_pass, trace_pass):
        p = (p or "").strip()
        # Checkpoints name a pass mid-way as "implement_started".
        p = p.removesuffix("_started")
        if p not in NOT_A_PASS:
            return p
    return ""


def failure_message(pass_name):
    if pass_name:
        return f"Run timed out during {pass_name} pass (auto-cleanup)"
    return (
        "Run stopped before its first pass started (auto-cleanup); "
        "the worker never reported progress"
    )


def _parse_time(value):
    try:
        t = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def round_in_budget(run, now):
    """True while the run's fix round is inside its own budget (plus grace).

    A round's clock starts when the round does, never when the run started:
    a run that is days old can be working a fresh round.
    """
    rnd = run.get(ROUND_FIELD) or {}
    if not isinstance(rnd, dict) or rnd.get("state", "running") != "running":
        return False
    deadline = _parse_time(rnd.get("deadline_at"))
    if deadline is None:
        started = _parse_time(rnd.get("started_at"))
        if started is None:
            return False
        deadline = started + timedelta(seconds=ROUND_BUDGET_SECONDS)
    return now < deadline + timedelta(seconds=ROUND_SWEEP_GRACE_SECONDS)


def round_is_dead(run, now):
    """True when a round that has a branch for its work can't go on by
    itself: it is past its budget, or it was parked and nothing came for it
    in as long as a step may be queued. While a round of the run is with a
    machine it never is, however long that machine sleeps or stays offline:
    only the worker's local-run check ends that wait."""
    if run.get("executor") == "local" and (run.get("local_state") or "") not in LOCAL_OVER_STATES:
        return False
    rnd = run.get(ROUND_FIELD) or {}
    if not isinstance(rnd, dict) or not rnd.get("wip_branch") or round_in_budget(run, now):
        return False
    moved = max(
        (t for t in map(_parse_time, (rnd.get("started_at"), run.get("updated_at"))) if t),
        default=None,
    )
    quiet = timedelta(hours=MAX_STEP_QUEUED_HOURS)
    if moved is None or (rnd.get("state") == "pending" and now < moved + quiet):
        return False
    return _epoch(run.get("writer_until")) < int(now.timestamp())


def leave_dead_round(runs_table, run, now):
    """A fix waits for a round that can't go on by itself, on a run that has
    ended: the run says that the round didn't finish, with the branch its work
    is on, and its page offers Retry. Before that nothing would ever clear the
    round, and the fix waited for good."""
    waits = run.get("local_follow_next") or "[]"
    if waits == "[]" or run.get(INCOMPLETE_FIELD) or not round_is_dead(run, now):
        return
    try:
        runs_table.update_item(
            Key={"team_id": run["team_id"], "run_id": run["run_id"]},
            UpdateExpression="SET #inc = :inc REMOVE #round",
            ConditionExpression="#s = :status AND #round = :round AND attribute_not_exists(#inc) "
            "AND (attribute_not_exists(writer_until) OR writer_until < :secs)",
            ExpressionAttributeNames={
                "#s": "status", "#inc": INCOMPLETE_FIELD, "#round": ROUND_FIELD,
            },
            ExpressionAttributeValues={
                ":inc": incomplete_record(run, last_known_pass(run), now.isoformat()),
                ":status": run["status"],
                ":round": run[ROUND_FIELD],
                ":secs": int(now.timestamp()),
            },
        )
        logger.warning(f"Run {run['run_id']}: its last round can't go on; left to Retry")
    except _db().meta.client.exceptions.ConditionalCheckFailedException:
        logger.info(f"Run {run['run_id']}: its round moved on")
    except Exception as e:
        logger.error(f"Run {run['run_id']}: its dead round stays: {e}")


def step_queued(run, now):
    """True while the run's next step is queued and hasn't started yet.

    A step that starts updates `updated_at`, so a queued time after the last
    update means no step is running and one is waiting for the queue. A step
    that started and then died (a crash) has its queued time before the last
    update, and the run is swept as usual.
    """
    queued = _parse_time(run.get(STEP_QUEUED_FIELD))
    if queued is None:
        return False
    updated = _parse_time(run.get("updated_at") or run.get("created_at"))
    if updated is not None and queued < updated:
        return False
    return now < queued + timedelta(hours=MAX_STEP_QUEUED_HOURS)


def plan_owed_wait(run, now):
    """True while a "running" run that owes a repository of its plan is the
    worker's plan sweep's to restart, not this sweep's to end."""
    try:
        owed = int(run.get(PLAN_OWED_FIELD) or 0)
    except (TypeError, ValueError):
        owed = 0
    if owed <= 0:
        return False
    updated = _parse_time(run.get("updated_at") or run.get("created_at"))
    if updated is None:
        return False
    return now < updated + timedelta(minutes=MAX_PLAN_ORPHAN_MINUTES)


# A run on a person's machine waits for that machine (`local_runs`): the
# worker's own check (`LocalTick`) moves it to the cloud when the wait is
# over, so this sweep leaves it alone while it legitimately waits.
LOCAL_WAITING_STATES = (
    "queued",
    "offered",
    "awaiting_start",
    "waiting_for_machine",
    "running",
    "uploading",
    "checking",
    "limit",
    "needs_answer",
    "interrupted",
    "held_files",
)
# Past its fallback time or lease, the worker's check is given this long to
# move the run before the sweep treats it as stuck.
LOCAL_GRACE_SECONDS = 30 * 60
# A run that waits for a person with no time for the cloud to take it is left
# for at most this long without moving (PERSON_WAIT_SECS in
# services/common/src/local_runs/store.rs: a test there reads this file).
LOCAL_PERSON_WAIT_HOURS = 72


# Set on a run this sweep ends after such a wait (`RunRecord::wait_ended`).
WAIT_ENDED_FIELD = "local_wait_ended"
# No machine has a round of the run any more.
LOCAL_OVER_STATES = ("", "pushed", "moved_to_cloud")
LOCAL_PERSON_STATES = ("limit", "needs_answer", "awaiting_start", "held_files")


def person_wait_ending(run):
    """Why a run ends that waited for its person as long as it may, and where
    its work is, or None. Its Retry goes on with the same run
    (`retry_wait` in services/gateway/src/routes/api.rs)."""
    if run.get("executor") != "local" or _epoch(run.get("lease_until")):
        return None
    state = run.get("local_state") or ""
    updated = _parse_time(run.get("updated_at") or run.get("created_at"))
    if updated is None or _epoch(run.get("local_fallback_at")) and state != "held_files":
        return None
    waited = f"This run waited {LOCAL_PERSON_WAIT_HOURS // 24} days for someone to"
    if state == "held_files":
        return (
            f"{waited} keep or drop its files, and nobody did. Nothing was removed: its work "
            "is kept, and Retry asks about the files again."
        )
    if state in ("queued", "offered"):
        # Somebody pressed Start, and the machine stayed away.
        waited = f"This run waited {LOCAL_PERSON_WAIT_HOURS // 24} days for its machine to take it, and it never did."
    elif state == "awaiting_start":
        waited = f"{waited} start it again on its machine or in the cloud, and nobody did."
    else:
        return None
    if run.get("local_round_kind") == "plan":
        kept = "It was still planning, and Retry plans it in CoderHelm's cloud."
    elif has_pull_request(run):
        kept = "Nothing on its pull request was removed, and Retry does this round in CoderHelm's cloud."
    elif run.get("local_checkpoint"):
        kept = (
            "Nothing was removed: the work it sent from the machine is kept, and Retry goes on "
            "from it in CoderHelm's cloud."
        )
    else:
        kept = "It had sent no work from the machine yet, and Retry goes on in CoderHelm's cloud."
    return f"{waited} {kept}"


def _epoch(value):
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


# Finished work from a person's machine on its way to its branch: the landing
# is kept on the run (`local_landing`) until it is done, and sent again when
# nothing has worked on it for this long. A landing that is being worked on
# renews its lease, and one sent twice lands once (`local_runs::landing`).
LANDING_QUIET_SECONDS = 10 * 60
LANDING_MAX_SENDS = 5
# While somebody's comment waits for it, it is sent some more after that: this
# long after the one before.
LANDING_SLOW_SECONDS = [3600, 86400, 86400, 86400]


def pending_landing(run):
    """The kept landing of the run's current round, or None."""
    # The cloud has the run and its work is still kept: it stopped on its way
    # there.
    moving = run.get("executor") == "cloud"
    if not moving and run.get("executor") != "local":
        return None
    try:
        landing = json.loads(run.get("local_landing") or "")
    except ValueError:
        return None
    if not isinstance(landing, dict) or not landing.get("upload_key"):
        return None
    # Whoever moved the run on without it is done with it.
    if run.get("local_landing_epoch") is None or _epoch(run["local_landing_epoch"]) != _epoch(
        run.get("lease_epoch")
    ):
        return None
    # An earlier round's work comes back when its machine didn't check it
    # again (`cloud` says why).
    this_round = _epoch(run.get("local_round")) == landing.get("round")
    if not moving and not this_round and not landing.get("cloud"):
        return None
    return landing


def land_again(runs_table, run, now):
    """True while the run's finished work is still being landed; sends the
    landing again when it went quiet. False once that was tried enough: the
    run then ends as any stuck one, and its Retry lands the work. While a
    comment waits for it, it is still sent now and then."""
    landing = pending_landing(run)
    if landing is None:
        return False
    if step_queued(run, now):
        # The step that goes on from it waits in the queue, and takes the
        # landing off the run when it starts.
        return True
    ts = int(now.timestamp())
    last = max(_epoch(run.get("lease_until")), _epoch(run.get("local_landing_sent_at")))
    if ts < last + LANDING_QUIET_SECONDS:
        return True
    if _epoch(run.get("local_landing_sends")) >= LANDING_MAX_SENDS or not TICKET_QUEUE_URL:
        keep_trying(runs_table, run, landing, ts, last)
        return False
    send_landing(runs_table, run, landing, ts)
    return True


def send_landing(runs_table, run, landing, ts):
    try:
        runs_table.update_item(
            Key={"team_id": run["team_id"], "run_id": run["run_id"]},
            UpdateExpression="SET local_landing_sent_at = :now ADD local_landing_sends :one",
            ConditionExpression="local_landing = :landing AND #s = :status",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={
                ":now": ts,
                ":one": 1,
                ":landing": run["local_landing"],
                ":status": run.get("status", ""),
            },
        )
        _queue().send_message(
            QueueUrl=TICKET_QUEUE_URL, MessageBody=json.dumps({**landing, "type": "LocalLand"})
        )
        logger.info(f"Run {run['run_id']}: its finished work is sent to land again")
    except _db().meta.client.exceptions.ConditionalCheckFailedException:
        logger.info(f"Run {run['run_id']}: its landing moved on")
    except Exception as e:
        logger.error(f"Landing of {run['run_id']} not sent again: {e}")


def keep_trying(runs_table, run, landing, ts, last):
    """Comments wait for work that isn't on its branch: it is sent again after
    an hour, then a day apart, and the worker tells who wrote them
    (`fix_route::tell_not_landed`). After that it needs a person."""
    waits = run.get("local_follow_next") or "[]"
    if waits == "[]" or not TICKET_QUEUE_URL:
        return
    slow = _epoch(run.get("local_landing_sends")) - LANDING_MAX_SENDS
    over = slow >= len(LANDING_SLOW_SECONDS)
    if not over and ts >= last + LANDING_SLOW_SECONDS[slow]:
        send_landing(runs_table, run, landing, ts)
        return
    key = landing["upload_key"]
    told = run.get("local_told_landing") or ""
    if told == f"{key}#over" or (told == key and not over):
        return
    # A run that still counts as working has no button to name yet; and what
    # nobody could be told in a day isn't asked for any more.
    if run.get("status") == SWEPT_STATUSES[0] or ts >= last + 86400:
        return
    if not a_person_waits(waits):
        return
    try:
        _send_given_back(run)
    except Exception as e:
        logger.error(f"Run {run['run_id']}: who waits for its work wasn't told: {e}")


def a_person_waits(waits):
    """Whether one of the kept messages is a person's comment: only they are
    answered."""
    try:
        by = [(n.get("message") or {}).get("trigger_author") for n in json.loads(waits)]
    except (ValueError, AttributeError, TypeError):
        return False
    return any(b and not b.endswith("[bot]") for b in by)


def leave_to_retry(runs_table, run, now):
    """A run that is completed or waits for a person, and whose finished
    round never landed, says so: its page then offers Retry, which lands the
    work."""
    if run.get(INCOMPLETE_FIELD):
        return
    try:
        runs_table.update_item(
            Key={"team_id": run["team_id"], "run_id": run["run_id"]},
            UpdateExpression="SET #inc = :inc",
            ConditionExpression="#s = :status AND local_landing = :landing",
            ExpressionAttributeNames={"#s": "status", "#inc": INCOMPLETE_FIELD},
            ExpressionAttributeValues={
                ":inc": incomplete_record(run, last_known_pass(run), now.isoformat()),
                ":status": run["status"],
                ":landing": run["local_landing"],
            },
        )
        logger.warning(f"Run {run['run_id']}: its finished round never landed; left to Retry")
    except _db().meta.client.exceptions.ConditionalCheckFailedException:
        logger.info(f"Run {run['run_id']}: its landing moved on")
    except Exception as e:
        logger.error(f"Run {run['run_id']} not marked for Retry: {e}")


# A run its person gave back with their work on its branch: the branch is
# kept on the run (`local_given_branch`, services/common/src/local_runs/given.rs)
# until the worker went on from it. The message that starts it is sent again
# when nothing happened for this long; one sent twice starts the run once.
GIVEN_QUIET_SECONDS = 10 * 60
GIVEN_MAX_SENDS = 36


def _send_given_back(run):
    _queue().send_message(
        QueueUrl=TICKET_QUEUE_URL,
        MessageBody=json.dumps(
            {
                "type": "LocalTick",
                "team_id": run["team_id"],
                "run_id": run["run_id"],
                "round": _epoch(run.get("local_round")),
                "tick": {"what": "given_back"},
            }
        ),
    )


def release_waiting(run):
    """A given-back run was ended here: the worker looks at what was said
    while its person had it."""
    if not run.get("local_given_branch") or not TICKET_QUEUE_URL:
        return
    try:
        _send_given_back(run)
    except Exception as e:
        logger.error(f"Run {run['run_id']}: what waited for it wasn't sent: {e}")


def given_back_again(runs_table, run, now):
    """True while a given-back run still has to go on from its branch: the
    sweep sends it again and never ends it. False when there is no such
    branch, or once it was sent often enough."""
    branch = run.get("local_given_branch") or ""
    if not branch or run.get("status") not in SWEPT_STATUSES or run.get("local_state") == "taken_over":
        return False
    if step_queued(run, now):
        # Its next step waits in the queue.
        return True
    ts = int(now.timestamp())
    if ts < _epoch(run.get("local_given_sent_at")) + GIVEN_QUIET_SECONDS:
        return True
    if _epoch(run.get("local_given_sends")) >= GIVEN_MAX_SENDS or not TICKET_QUEUE_URL:
        return False
    try:
        runs_table.update_item(
            Key={"team_id": run["team_id"], "run_id": run["run_id"]},
            UpdateExpression="SET local_given_sent_at = :now ADD local_given_sends :one",
            ConditionExpression="local_given_branch = :branch AND #s = :status",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={
                ":now": ts, ":one": 1, ":branch": branch, ":status": run["status"],
            },
        )
        _send_given_back(run)
        logger.info(f"Run {run['run_id']}: given back, and told to go on again")
    except _db().meta.client.exceptions.ConditionalCheckFailedException:
        logger.info(f"Run {run['run_id']}: it went on from its branch")
    except Exception as e:
        logger.error(f"Given-back run {run['run_id']} not sent again: {e}")
    return True


def given_back_ending(run):
    """Why a given-back run that never went on ends, with where the work is.
    Empty for any other run."""
    branch = run.get("local_given_branch") or ""
    if not branch or run.get("local_state") == "taken_over":
        return ""
    return (
        f"CoderHelm couldn't go on after you gave this run back. Your work is on `{branch}`; "
        "nothing was removed."
    )


def local_wait(run, now):
    """True while a run on a person's machine legitimately waits: within its
    fallback time or hold, or under a live lease (plus grace), or waiting
    for its person's answer or plan reset."""
    if run.get("executor") != "local":
        return False
    state = run.get("local_state") or ""
    if state not in LOCAL_WAITING_STATES:
        return False
    ts = int(now.timestamp())
    if _epoch(run.get("lease_until")) + LOCAL_GRACE_SECONDS >= ts:
        return True
    if _epoch(run.get("local_fallback_at")) + LOCAL_GRACE_SECONDS >= ts:
        return True
    untimed = state in ("queued", "offered") and not _epoch(run.get("local_fallback_at"))
    if untimed or state in LOCAL_PERSON_STATES:
        updated = _parse_time(run.get("updated_at") or run.get("created_at"))
        return updated is not None and now < updated + timedelta(hours=LOCAL_PERSON_WAIT_HOURS)
    return False


def _million(n):
    """A token count in words: "4 million", or the number when it is not whole millions."""
    return f"{n // 1000000} million" if n % 1000000 == 0 else f"{n:,}"


def over_ceiling(run):
    """(code, what) when the run is over its ceiling, else None. The team's
    own token limits are on the run record (the worker writes them with each
    step's tokens); a run without them has the defaults."""
    def num(name):
        try:
            return float(run.get(name) or 0)
        except (TypeError, ValueError):
            return 0.0

    run_limit = int(num("ceil_limit_run")) or MAX_RUN_TOKENS
    day_limit = int(num("ceil_limit_day")) or MAX_RUN_DAY_TOKENS
    if max(num("ceil_tokens"), num("tokens_in") + num("tokens_out")) > run_limit:
        return ("ceiling_tokens", f"the limit of {_million(run_limit)} tokens of model use")
    if run.get("ceil_day") == datetime.now(timezone.utc).strftime("%Y-%m-%d") and num("ceil_day_tokens") > day_limit:
        return ("ceiling_day_tokens", f"the limit of {_million(day_limit)} tokens in a day")
    if num("ceil_spend_usd") > MAX_RUN_SPEND_USD:
        return ("ceiling_spend", f"the limit of ${MAX_RUN_SPEND_USD:.0f} of model use")
    if num("ceil_worked_secs") > MAX_RUN_WORKED_SECS:
        return ("ceiling_worked_time", f"the limit of {MAX_RUN_WORKED_SECS // 3600} hours of work")
    if num("ceil_passes") > MAX_RUN_PASSES:
        return ("ceiling_passes", f"the limit of {MAX_RUN_PASSES} steps of work")
    if num("ceil_continuations") > MAX_RUN_CONTINUATIONS:
        return ("ceiling_continuations", f"the limit of {MAX_RUN_CONTINUATIONS} continuations")
    return None


def over_ceiling_reason(what, run, branch=""):
    """The reason on the run page. The sweep has no GitHub access, so it says
    where the work is; pressing Retry starts a new run from it."""
    if has_pull_request(run):
        where = f"Everything it did is on its draft pull request ({run.get('pr_url') or run.get('pr_number')})."
    elif branch:
        where = (
            f"Everything it did is on branch `{branch}`; no pull request opened, so open one "
            "from there or press Retry."
        )
    else:
        where = "No pull request opened."
    return f"CoderHelm ended this run: it reached {what}, and nothing further runs on it. {where} Retry starts a new run from there."


# The run attribute every ending keeps (services/common/src/run_ending.rs,
# FIELD_ENDING): a test there reads this file.
ENDING_FIELD = "run_ending"


def run_ending(kind, reason, status, evidence, tried=""):
    """The ending this sweep writes, in the shape the one gate writes it
    (`common::run_ending`): done, waiting or stopped, with its evidence."""
    ending = {"kind": kind, "reason": reason, "status": status, "evidence": evidence[:1500]}
    if kind == "stopped":
        ending["tried"] = tried or "nothing before it stopped"
        ending["retries"] = 0
    return ending


def over_ceiling_update(run_id, code, reason, now_iso):
    """The update that hands a run over its ceiling to a person. `guard_open`
    keeps any queued step of it from starting again."""
    return (
        "SET #s = :new, status_run_id = :sri, run_ending = :run_ending, error_message = :err, "
        "current_pass = :cp, updated_at = :now, guard_open = :yes, loop_stop_reason = :code, "
        "loop_stop_detail = :err, loop_stopped_at = :now, waiting_on = :wo",
        {
            ":new": NEEDS_INPUT,
            ":sri": f"{NEEDS_INPUT}#{run_id}",
            ":run_ending": run_ending(
                "waiting", "person", NEEDS_INPUT, f"the team: read why CoderHelm ended this run. {reason}"
            ),
            ":err": reason,
            ":cp": "done",
            ":now": now_iso,
            ":yes": True,
            ":code": code,
            # Waiting on a person, by name: never for nothing.
            ":wo": json.dumps(
                {
                    "action": "Read why CoderHelm ended this run, then press Retry or close it",
                    "detail": reason,
                    "since": now_iso,
                }
            ),
        },
    )


def has_pull_request(run):
    try:
        number = int(run.get("pr_number") or 0)
    except (TypeError, ValueError):
        number = 0
    return number > 0 or bool((run.get("pr_url") or "").strip())


def round_kind(run, pass_name):
    """The round a stuck run was working: the one it recorded, else the one
    its pass points to (the same mapping as run_round::Kind::of_pass)."""
    rnd = run.get(ROUND_FIELD) or {}
    kind = rnd.get("kind") if isinstance(rnd, dict) else ""
    if kind in ROUND_LABELS:
        return kind
    p = (pass_name or "").split(":")[0]
    if p in ("ci_fix", "test"):
        return "ci_fix"
    if p == "feedback":
        return "feedback"
    if p in ("security_fix", "conflict_fix", "planned_work"):
        return p
    return "review_fix"


def incomplete_reason(kind, pass_name):
    label = ROUND_LABELS.get(kind, "fix round")
    where = f" during the {pass_name} pass" if pass_name else ""
    return f"the {label} stopped{where} without reporting back (time limit)"


def refused_ending(run):
    """Why a run ends whose machine sent work that CoderHelm refused, or None."""
    if run.get("executor") != "local" or run.get("local_state") != "refused":
        return None
    return "CoderHelm refused the work its machine sent, and nothing of it was pushed"


def incomplete_record(run, pass_name, now_iso):
    """The `round_incomplete` map for a stuck run whose pull request is open.
    A run without a round on it was resuming the unfinished one it already
    names: what that one was asked, and its work, stay with it."""
    rnd = run.get(ROUND_FIELD) or run.get(INCOMPLETE_FIELD) or {}
    if not isinstance(rnd, dict):
        rnd = {}
    kind = round_kind({ROUND_FIELD: rnd}, pass_name)
    return {
        "kind": kind,
        "number": rnd.get("number", 0),
        "reason": refused_ending(run) or incomplete_reason(kind, pass_name),
        "pushed": [],
        "files": [],
        "at": now_iso,
        "feedback": rnd.get("feedback", ""),
        "scoped": rnd.get("scoped", True),
        # The round's work so far stays on its WIP branch, never the PR's.
        "wip_branch": rnd.get("wip_branch", ""),
        "base_sha": rnd.get("base_sha", ""),
        "held": bool(rnd.get("held")),
        "asked": rnd.get("asked") or [],
        "stalled": rnd.get("stalled", 0),
        "took_up": rnd.get("took_up", ""),
    }


def status_line(reason):
    return f"Pull request open; the last fix round didn't finish: {reason.rstrip('.')}."


def _checkpoint_pass(team_id, run_id):
    if not CHECKPOINTS_TABLE:
        return ""
    try:
        item = (
            _db()
            .Table(CHECKPOINTS_TABLE)
            .get_item(Key={"team_id": team_id, "sk": f"RUN#{run_id}"})
            .get("Item")
            or {}
        )
        return item.get("last_pass", "")
    except Exception as e:  # best effort: the message still names a pass or says none
        logger.warning(f"Could not read checkpoint for {run_id}: {e}")
        return ""


def _checkpoint_branch(team_id, run_id):
    if not CHECKPOINTS_TABLE:
        return ""
    try:
        item = (
            _db()
            .Table(CHECKPOINTS_TABLE)
            .get_item(Key={"team_id": team_id, "sk": f"RUN#{run_id}"})
            .get("Item")
            or {}
        )
        return item.get("branch", "")
    except Exception as e:  # best effort: the reason still says what happened
        logger.warning(f"Could not read checkpoint for {run_id}: {e}")
        return ""


def _hand_off_over_ceiling(runs_table, run, code, what, now):
    team_id = run["team_id"]
    run_id = run["run_id"]
    reason = over_ceiling_reason(what, run, _checkpoint_branch(team_id, run_id))
    update, values = over_ceiling_update(run_id, code, reason, now.isoformat())
    values[":orig"] = run.get("status", "running")
    # The metric filter in the monitoring stack counts this text.
    logger.warning(f"run_loop_stopped: {run_id} over its ceiling ({code})")
    try:
        runs_table.update_item(
            Key={"team_id": team_id, "run_id": run_id},
            UpdateExpression=update,
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues=values,
            ConditionExpression="#s = :orig",
        )
        release_waiting(run)
        return True
    except _db().meta.client.exceptions.ConditionalCheckFailedException:
        logger.info(f"Run {run_id} already resolved (race condition)")
    except Exception as e:
        logger.error(f"Failed to end {run_id} over its ceiling: {e}")
    return False


def _trace_pass(team_id, run_id):
    if not TRACES_TABLE:
        return ""
    try:
        from boto3.dynamodb.conditions import Key

        items = (
            _db()
            .Table(TRACES_TABLE)
            .query(
                KeyConditionExpression=Key("team_id").eq(team_id)
                & Key("sk").begins_with(f"RUN#{run_id}#PASS#")
            )
            .get("Items", [])
        )
        items.sort(key=lambda i: i.get("timestamp", ""))
        # "ci_fix:2" -> "ci_fix"
        return items[-1].get("pass", "").split(":")[0] if items else ""
    except Exception as e:
        logger.warning(f"Could not read traces for {run_id}: {e}")
        return ""


def handler(event, context):
    """Scan for stuck runs and mark them as failed."""
    runs_table = _db().Table(RUNS_TABLE)
    now = datetime.now(timezone.utc)
    running_cutoff = (now - timedelta(minutes=MAX_RUN_MINUTES)).isoformat()
    awaiting_cutoff = (now - timedelta(hours=MAX_AWAITING_CI_HOURS)).isoformat()

    # Sweep two stuck states:
    #  - "running" past the Lambda timeout (worker died mid-pass)
    #  - "awaiting_ci" past the wall cap (no resume ever fired — missed CI
    #    webhook + lost safety-net resume). The reaper only scanned "running"
    #    before, so awaiting_ci runs sat forever.
    stuck_runs = []
    over_count = 0
    waiting = {"named": 0, "explained": 0, "reminded": 0, "defaulted": 0}
    scan_kwargs = {
        # A fix round lands on a run that is completed otherwise, and a
        # comment can wait for the finished work of one that failed. A fix
        # can also wait for a round that will never go on.
        "FilterExpression": "#s = :running OR #s = :awaiting OR #s = :ni "
        "OR ((#s = :done OR #s = :failed) AND (local_landing > :none "
        "OR (attribute_exists(#round) AND local_follow_next > :none)))",
        "ExpressionAttributeNames": {"#s": "status"},
        "ExpressionAttributeValues": {
            ":running": SWEPT_STATUSES[0],
            ":awaiting": SWEPT_STATUSES[1],
            ":ni": NEEDS_INPUT,
            ":done": COMPLETED,
            ":failed": FAILED,
            ":none": "",
        },
        "ProjectionExpression": (
            "team_id, run_id, created_at, updated_at, title, current_pass, pass_history, #s, "
            "step_queued_at, plan_owed, ceil_passes, ceil_continuations, ceil_worked_secs, ceil_spend_usd, ceil_tokens, tokens_in, tokens_out, ceil_day, ceil_day_tokens, ceil_limit_run, ceil_limit_day, "
            "#round, pr_number, pr_url, error_message, #q, #w, #r, #oc, #notes, "
            "executor, local_state, lease_until, local_fallback_at, "
            "local_round, local_round_kind, local_landing, local_landing_sends, local_landing_sent_at, "
            "local_landing_epoch, lease_epoch, round_incomplete, "
            "local_follow_next, local_told_landing, writer_until, "
            "local_checkpoint, local_given_branch, local_given_sent_at, local_given_sends, "
            + ", ".join(WAIT_FIELDS)
        ),
    }
    scan_kwargs["ExpressionAttributeNames"]["#round"] = ROUND_FIELD
    scan_kwargs["ExpressionAttributeNames"]["#q"] = QUESTIONS_FIELD
    scan_kwargs["ExpressionAttributeNames"]["#w"] = WAITING_ON_FIELD
    scan_kwargs["ExpressionAttributeNames"]["#r"] = REMINDED_FIELD
    scan_kwargs["ExpressionAttributeNames"]["#oc"] = OUTSIDE_CHANGE_FIELD
    scan_kwargs["ExpressionAttributeNames"]["#notes"] = NOTES_FIELD

    while True:
        resp = runs_table.scan(**scan_kwargs)
        for item in resp.get("Items", []):
            updated = item.get("updated_at", item.get("created_at", ""))
            status = item.get("status", "")
            if status == COMPLETED:
                # Only its finished work is looked at: sent again, or Retry
                # lands it.
                if pending_landing(item) and not land_again(runs_table, item, now):
                    leave_to_retry(runs_table, item, now)
                elif not pending_landing(item):
                    leave_dead_round(runs_table, item, now)
                continue
            if status == FAILED:
                # Its page offers Retry, which lands the work. While somebody's
                # comment waits for that work, it is still sent.
                if (item.get("local_follow_next") or "[]") != "[]":
                    if not land_again(runs_table, item, now) and not pending_landing(item):
                        leave_dead_round(runs_table, item, now)
                continue
            if status == NEEDS_INPUT and pending_landing(item):
                if land_again(runs_table, item, now):
                    continue
                leave_to_retry(runs_table, item, now)
                # Its person is still reminded, but a question's default
                # would start work in the place of the finished work.
                item = {k: v for k, v in item.items() if k != "ask_deadline"}
            if status == NEEDS_INPUT:
                # Waiting on a person: never failed or completed here, only
                # named when it names nothing, and reminded once.
                done = settle_waiting(runs_table, item, now)
                if done:
                    waiting[done] += 1
                continue
            if item.get("local_state") == "taken_over":
                # Its person has it, for as long as they need.
                continue
            cutoff = running_cutoff if status == "running" else awaiting_cutoff
            # First, whatever else is true of the run: its ceiling isn't a
            # question of how long ago it last moved.
            over = over_ceiling(item)
            if over:
                if _hand_off_over_ceiling(runs_table, item, over[0], over[1], now):
                    over_count += 1
                continue
            if land_again(runs_table, item, now):
                # Its finished work is on its way to its branch.
                continue
            if given_back_again(runs_table, item, now):
                # Its person's work is on its branch, and it goes on from there.
                continue
            if local_wait(item, now):
                # A person's machine has it, or it waits for one: the
                # worker's local-run check moves it when the wait is over.
                continue
            if status == "running" and round_in_budget(item, now):
                # Its fix round is still inside its own budget.
                continue
            if status == "running" and step_queued(item, now):
                # Its next step is queued and hasn't started.
                continue
            if status == "running" and plan_owed_wait(item, now):
                # Its plan owes a repository: the worker's plan sweep
                # queues that step first.
                continue
            if updated and updated < cutoff:
                stuck_runs.append(item)

        if "LastEvaluatedKey" not in resp:
            break
        scan_kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]

    if not stuck_runs:
        logger.info("No stuck runs found")
        return {
            "stuck_count": 0,
            "over_ceiling": over_count,
            "waiting_named": waiting["named"],
            "waiting_explained": waiting["explained"],
            "waiting_reminded": waiting["reminded"],
            "waiting_defaulted": waiting["defaulted"],
        }

    logger.info(f"Found {len(stuck_runs)} stuck runs")

    failed_count = 0
    for run in stuck_runs:
        team_id = run["team_id"]
        run_id = run["run_id"]
        title = run.get("title", "unknown")
        orig_status = run.get("status", "running")
        pass_name = last_known_pass(run)
        if not pass_name:
            pass_name = last_known_pass(
                run, _checkpoint_pass(team_id, run_id), _trace_pass(team_id, run_id)
            )

        logger.warning(
            f"Unsticking run {run_id}: '{title}' stuck in {orig_status}/{pass_name or '-'} "
            f"(last updated: {run.get('updated_at', 'N/A')})"
        )

        waited = person_wait_ending(run)
        names = {"#s": "status"}
        values = {":now": datetime.now(timezone.utc).isoformat(), ":orig": orig_status}
        # A stuck "running" run is a hard failure, unless its pull request is
        # open: then a fix round on it stopped, and the run says so instead
        # of failing. A stuck "awaiting_ci" run is finalized as completed (its
        # PR exists — hand it to a human).
        if orig_status == "running" and has_pull_request(run):
            now_iso = datetime.now(timezone.utc).isoformat()
            record = incomplete_record(run, pass_name, now_iso)
            if waited:
                record["reason"] = waited
            names["#round"] = ROUND_FIELD
            names["#inc"] = INCOMPLETE_FIELD
            update = (
                "SET #s = :new, status_run_id = :sri, run_ending = :run_ending, #inc = :inc, "
                "current_pass = :cp, updated_at = :now REMOVE #round"
            )
            values.update(
                {
                    ":new": "completed",
                    ":sri": f"completed#{run_id}",
                    ":run_ending": run_ending(
                        "done", "pr", "completed", f"pull request {run.get('pr_url') or run.get('pr_number')}"
                    ),
                    ":inc": record,
                    ":cp": "done",
                }
            )
            logger.warning(f"Run {run_id}: {status_line(record['reason'])}")
        elif orig_status == "awaiting_ci":
            update = (
                "SET #s = :new, status_run_id = :sri, run_ending = :run_ending, "
                "error_message = :err, updated_at = :now"
            )
            values.update(
                {
                    ":new": "completed",
                    ":sri": f"completed#{run_id}",
                    ":run_ending": run_ending(
                        "done", "pr", "completed", f"pull request {run.get('pr_url') or run.get('pr_number')}"
                    ),
                    ":err": given_back_ending(run)
                    or waited
                    or refused_ending(run)
                    or "CI did not conclude within 26h — finalized for human review (auto-cleanup)",
                }
            )
            dead = round_is_dead(run, now)
            if dead:
                names["#round"] = ROUND_FIELD
            if pending_landing(run) or waited or dead:
                # Its finished fix round never landed, or nobody went on with
                # it: Retry does.
                names["#inc"] = INCOMPLETE_FIELD
                update += ", #inc = :inc"
                values[":inc"] = incomplete_record(run, pass_name, values[":now"])
                if waited:
                    values[":inc"]["reason"] = waited
            if dead:
                update += " REMOVE #round"
        else:
            why = given_back_ending(run) or waited or refused_ending(run) or failure_message(pass_name)
            update = (
                "SET #s = :new, status_run_id = :sri, run_ending = :run_ending, "
                "error_message = :err, failed_pass = :pass, updated_at = :now"
            )
            values.update(
                {
                    ":new": "failed",
                    ":sri": f"failed#{run_id}",
                    ":run_ending": run_ending(
                        "stopped", "error:transient", "failed", why
                    ),
                    ":err": why,
                    ":pass": pass_name or BEFORE_FIRST_PASS,
                }
            )

        if waited:
            # Retry goes on with this run, and no machine is offered it.
            head, removed, tail = update.partition(" REMOVE ")
            update = f"{head}, {WAIT_ENDED_FIELD} = :now{removed}{tail}"

        # Only while it is as it was read: it may have finished, or its person
        # or a machine may have gone on with it since.
        still = ["#s = :orig"]
        # A round that has just begun, or any other step, moves `updated_at`.
        for field, name in (
            ("local_state", ":was_state"),
            ("lease_epoch", ":was_epoch"),
            ("updated_at", ":was"),
        ):
            if run.get(field) is None:
                still.append(f"attribute_not_exists({field})")
            else:
                still.append(f"{field} = {name}")
                values[name] = run[field]

        try:
            runs_table.update_item(
                Key={"team_id": team_id, "run_id": run_id},
                UpdateExpression=update,
                ExpressionAttributeNames=names,
                ExpressionAttributeValues=values,
                ConditionExpression=" AND ".join(still),
            )
            failed_count += 1
            release_waiting(run)
        except _db().meta.client.exceptions.ConditionalCheckFailedException:
            logger.info(f"Run {run_id} already resolved (race condition)")
        except Exception as e:
            logger.error(f"Failed to unstick {run_id}: {e}")

    logger.info(f"Unstuck {failed_count}/{len(stuck_runs)} runs")
    return {
        "stuck_count": len(stuck_runs),
        "unstuck_count": failed_count,
        "over_ceiling": over_count,
        "waiting_named": waiting["named"],
        "waiting_explained": waiting["explained"],
        "waiting_reminded": waiting["reminded"],
        "waiting_defaulted": waiting["defaulted"],
    }
