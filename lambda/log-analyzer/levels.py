"""
Whether a log line is a problem at all, read from the line itself before
any word in it is.

The discovery queries pick lines by words ("error", "timeout", ...), and
words lie: a deploy that uploads `errors/404.html`, a job that logs
"[INFO] error spike in ...", a metrics record whose container is called
`error-worker`. Before a line is evidence, its own level and shape are read:

- its level, as the program that wrote it set it (`own_level`): a line
  written at TRACE, DEBUG, INFO or NOTICE is normal output, unless it carries
  a stack trace (some programs print exceptions at INFO);
- aws-cli transfer output (`aws s3 sync` / `cp`): "Completed 1.2 KiB/9.2 KiB
  (...) with 3 file(s) remaining" progress and "upload: a to s3://b" lines,
  unless the line says a transfer failed;
- metrics records: CloudWatch embedded metric format (`_aws.CloudWatchMetrics`)
  and Container Insights performance records (`{"Version":"0","Type":
  "Container", ...}`), which are numbers, not messages.

`normal_output(line)` says which, in a few words, or None when the line may
be a problem. `QUERY_FILTERS` are the same checks as Insights filters, so the
query's 100 rows are not spent on such lines; every one of them only drops
lines `normal_output` also calls normal (the Python check is the authority,
and runs on every row the queries return).

Pure functions only.
"""

import json
import re

# Levels a program writes when nothing is wrong.
QUIET_LEVELS = ("trace", "debug", "info", "notice")

_LEVEL_WORDS = {
    "trace": "trace", "debug": "debug", "info": "info", "information": "info",
    "notice": "notice", "warn": "warn", "warning": "warn", "error": "error",
    "err": "error", "fatal": "fatal", "critical": "fatal", "crit": "fatal",
    "panic": "fatal", "severe": "fatal", "emerg": "fatal", "alert": "fatal",
}

# A level token: the word alone, optionally in brackets, ending the token or
# followed by a colon.
_TOKEN = re.compile(r"^\[?([A-Za-z]+)\]?:?$")
# Python's Lambda runtime and many loggers: "[INFO]\t...", "[info] ...".
_BRACKETED = re.compile(r"^\[([A-Za-z]+)\]")
# logfmt: level=info, lvl="debug"
_LOGFMT = re.compile(r"(?:^|\s)(?:level|lvl|severity)=\"?([A-Za-z]+)")
# A JSON line's level key, when it can't be parsed (cut short).
_JSON_LEVEL = re.compile(r"\"(?:level|levelname|severity|log\.level|lvl)\"\s*:\s*\"([A-Za-z]+)\"")

# A stack trace: Python, JavaScript, Java and Rust.
_TRACE = re.compile(
    r"Traceback \(most recent call last\)|\n\s+at \S|panicked at|^\s+at \S+\(|Exception in thread"
)

# aws-cli s3 transfer output.
_PROGRESS = re.compile(r"^Completed [\d.]+ ?[KMGTP]?i?B/~?[\d.]+ ?[KMGTP]?i?B\b")
_TRANSFER = re.compile(r"^(?:upload|copy|download|move|delete): \S")
_TRANSFER_FAILED = re.compile(r"(?i)failed:|fatal error|an error occurred|Traceback")

# Container Insights performance record types.
_PERF_TYPES = (
    "Container", "Task", "Service", "Cluster", "ContainerInstance", "Instance",
    "InstanceFS", "InstanceDiskIO", "InstanceNet", "Node", "NodeFS", "NodeDiskIO",
    "NodeNet", "Pod", "PodNet", "ClusterService", "ClusterNamespace", "TaskDefinition",
)
# Its head, with or without quotes (a stored literal has them stripped).
_PERF_HEAD = re.compile(
    r'^\{\s*"?Version"?\s*:\s*"?0"?\s*,\s*"?Type"?\s*:\s*"?(' + "|".join(_PERF_TYPES) + r')"?\s*[,}]'
)
_EMF = re.compile(r'"_aws"\s*:\s*\{.*"CloudWatchMetrics"\s*:', re.S)


def _level(word):
    return _LEVEL_WORDS.get((word or "").lower())


def _json_level(line):
    if not line.startswith("{"):
        return None
    try:
        obj = json.loads(line)
    except ValueError:
        m = _JSON_LEVEL.search(line)
        return _level(m.group(1)) if m else None
    if not isinstance(obj, dict):
        return None
    for key in ("level", "levelname", "severity", "log.level", "lvl"):
        value = obj.get(key)
        if isinstance(value, str) and _level(value):
            return _level(value)
    log = obj.get("log")
    if isinstance(log, dict) and isinstance(log.get("level"), str):
        return _level(log["level"])
    return None


def own_level(line):
    """The level the writer gave `line` ("trace", "debug", "info", "notice",
    "warn", "error" or "fatal"), or None when the line doesn't say.

    Read from the line's head only, never from a word in its message:
    - `[LEVEL]` at the start (Python's Lambda runtime and many loggers);
    - a JSON line's own level key (structured logs);
    - the first, second or third token when the tokens before it are a time
      and an id (Node's Lambda runtime "time<TAB>id<TAB>INFO<TAB>", Rust's
      tracing "time  INFO target:", Go's zap "time<TAB>info<TAB>", Python's
      logging "date time,ms INFO name:"); a lower-case word counts there
      only between tabs or before a colon, so "time load info for x" is no
      level;
    - logfmt's `level=`.
    """
    if not isinstance(line, str):
        return None
    text = line.lstrip()
    m = _BRACKETED.match(text)
    if m and _level(m.group(1)):
        return _level(m.group(1))
    js = _json_level(text)
    if js:
        return js
    head = text.split("\n", 1)[0]
    parts = re.split(r"(\s+)", head, maxsplit=6)
    words, seps = parts[0::2], parts[1::2] + [""]
    for i, word in enumerate(words[:3]):
        # What may come before a level: a time, then at most an id.
        if i == 1 and not word_is_time(words[0]):
            break
        if i == 2 and not (re.search(r"\d", words[1]) or "\t" in seps[0]):
            break
        tm = _TOKEN.match(word)
        lvl = _level(tm.group(1)) if tm else None
        if not lvl:
            continue
        plain = tm.group(1)
        if plain.isupper() or "\t" in seps[i] or word.endswith(":") or word.startswith("["):
            return lvl
        break
    m = _LOGFMT.search(head)
    if m and _level(m.group(1)):
        return _level(m.group(1))
    return None


def word_is_time(word):
    """A timestamp-like token: it starts with a digit."""
    return word[:1].isdigit()


def _transfer_output(line):
    """aws-cli transfer output: it starts with progress or a finished
    transfer, and nothing in it says a transfer failed."""
    text = line.lstrip()
    if _TRANSFER_FAILED.search(text):
        return False
    return bool(_PROGRESS.match(text) or _TRANSFER.match(text))


def metrics_record(line):
    """Whether `line` is a metrics record, not a message."""
    text = (line or "").lstrip()
    if not text.startswith("{"):
        return False
    return bool(_PERF_HEAD.match(text) or _EMF.search(text))


def normal_output(line):
    """Why `line` is normal output and no problem ("logged at INFO",
    "aws-cli transfer progress", "a metrics record"), or None when it may be
    one."""
    if not isinstance(line, str) or not line.strip():
        return None
    if metrics_record(line):
        return "a metrics record"
    if _transfer_output(line):
        return "aws-cli transfer progress"
    lvl = own_level(line)
    if lvl in QUIET_LEVELS and not _TRACE.search(line):
        return f"logged at {lvl.upper()}"
    return None


def all_normal(lines):
    """The reason when every one of `lines` (at least one) is normal output,
    else None."""
    reasons = []
    for line in lines:
        r = normal_output(line)
        if r is None:
            return None
        if r not in reasons:
            reasons.append(r)
    return " and ".join(reasons) if reasons else None


# The same checks as Insights filters (see the module notes): each drops only
# lines normal_output calls normal. (drop a line like this, unless it is
# also like this); Insights' regexes and Python's read these the same way.
_TRACE_Q = r"Traceback \(most recent call last\)|\n\s+at \S|panicked at|^\s+at \S+\(|Exception in thread"
QUERY_RULES = [
    # [INFO] / [DEBUG] at the head, or Node's "time<TAB>id<TAB>INFO<TAB>",
    # without a stack trace.
    (r"(?i)^\s*\[(trace|debug|info|information|notice)\]|^\d\S*\t\S+\t(trace|debug|info|notice)\t", _TRACE_Q),
    # aws-cli transfer progress and finished transfers, with no failure.
    (r"^(Completed [\d.]+ ?[KMGTP]?i?B/~?[\d.]+ ?[KMGTP]?i?B|(upload|copy|download|move|delete): \S)",
     r"(?i)failed:|fatal error|an error occurred|Traceback"),
    # Container Insights performance records.
    (r'^\{"Version":"0","Type":"(' + "|".join(_PERF_TYPES) + r')"[,}]', None),
]


def _insights(regex):
    return "/" + regex.replace("/", "\\/") + "/"


QUERY_FILTERS = [
    f"filter not (@message like {_insights(drop)} and @message not like {_insights(unless)})"
    if unless else f"filter @message not like {_insights(drop)}"
    for drop, unless in QUERY_RULES
]
