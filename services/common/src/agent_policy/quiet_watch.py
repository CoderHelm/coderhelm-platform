"""Runs a sandbox check command and says what it waits on when it goes quiet.

The worker passes this file to each check build (base64 in an environment
variable). The buildspec runs it in place of the check command itself. It
runs $CHECKS_CMD, passing its output through line by line, and:

- prints each host the network allowlist refuses as soon as the proxy
  refuses it (CODERHELM_EGRESS_BLOCKED host), not only after the command
  ends;
- when the command prints nothing and its processes use next to no CPU for
  $CHECK_QUIET_SECS seconds (it is waiting, not working), prints what it is
  waiting on: the refused hosts so far, its last output and its process
  tree, between ===CODERHELM_QUIET secs=N=== and ===CODERHELM_QUIET_END===,
  then stops the command and exits 124;
- copies what the command writes to CoderHelm's own step logs
  (/tmp/coderhelm*.log, /tmp/ch-*.log) line by line as
  CODERHELM_LIVE {"f": log, "t": line}, for the run's terminal. A check
  script sends each step's output to such a file, so without this nothing
  shows until every step has ended. The worker leaves these lines out of
  the result it reads.

A command that keeps printing, or keeps a CPU busy (a long type check that
prints only at the end), is never stopped here.

Python 3 standard library only: the build image has nothing else.
"""

import collections
import glob
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time

QUIET_SECS = 180
# CPU time (seconds) the command's processes must use in one sample for
# them to count as working rather than waiting.
BUSY_CPU = 0.1
SAMPLE_SECS = 5
EGRESS_LOG = os.environ.get("CODERHELM_EGRESS_LOG", "/tmp/egress.log")
BLOCKED = "CODERHELM_EGRESS_BLOCKED "
LAST_LINES = 12
MAX_LINE = 300
MAX_PROCS = 25
LIVE = "CODERHELM_LIVE "
LIVE_LOGS = os.environ.get("CODERHELM_LIVE_LOGS", "/tmp/coderhelm*.log:/tmp/ch-*.log")
# The most copied for the terminal in one build, and one line's length.
LIVE_BYTES = 200 * 1024
LIVE_LINE = 4000
# The most kept of a line that hasn't ended.
LIVE_HELD = 64 * 1024

lock = threading.Lock()
last_output = time.monotonic()
last_lines = collections.deque(maxlen=LAST_LINES)
hosts = []


def emit(line):
    sys.stdout.write(line + "\n")
    sys.stdout.flush()


def quiet_secs():
    try:
        v = int(os.environ.get("CHECK_QUIET_SECS", ""))
    except ValueError:
        return QUIET_SECS
    return v if v >= 30 else QUIET_SECS


def pass_output(stream):
    """Copies the command's output through, noting when it last spoke."""
    global last_output
    for raw in iter(stream.readline, b""):
        line = raw.decode("utf-8", "replace").rstrip("\r\n")
        with lock:
            last_output = time.monotonic()
            if line.strip():
                last_lines.append(line[:MAX_LINE])
        emit(line)


def watch_egress(done):
    """Prints each newly refused host as the proxy logs it."""
    pos = 0
    while not done.is_set():
        try:
            with open(EGRESS_LOG, "rb") as f:
                f.seek(pos)
                chunk = f.read()
                pos = f.tell()
        except OSError:
            chunk = b""
        for raw in chunk.decode("utf-8", "replace").splitlines():
            if not raw.startswith(BLOCKED):
                continue
            host = raw[len(BLOCKED):].strip()
            with lock:
                new = host and host not in hosts
                if new:
                    hosts.append(host)
            if new:
                emit(BLOCKED + host)
        done.wait(1)


class StepLogs:
    """Follows CoderHelm's step logs and copies their new lines."""

    def __init__(self):
        # Logs already there are another command's.
        self.at = {p: self.size(p) for p in self.paths()}
        self.part = {}
        self.sent = 0
        self.cut = False

    @staticmethod
    def size(path):
        try:
            return os.path.getsize(path)
        except OSError:
            return 0

    @staticmethod
    def paths():
        out = []
        for pat in LIVE_LOGS.split(":"):
            out.extend(p for p in glob.glob(pat) if not os.path.islink(p))
        return sorted(set(out), key=lambda p: (StepLogs.made(p), p))

    @staticmethod
    def made(path):
        try:
            return os.stat(path).st_mtime
        except OSError:
            return 0

    def line(self, name, raw):
        if self.cut:
            return
        text = raw.decode("utf-8", "replace").rstrip("\r\n")
        if len(text) > LIVE_LINE:
            # Cut between words: half a secret would not be known as one.
            words = text[:LIVE_LINE].rsplit(None, 1)
            text = (words[0] if len(words) > 1 else "") + " [the rest of a long line]"
        self.sent += len(text) + 1
        if self.sent > LIVE_BYTES:
            self.cut = True
            emit(LIVE + json.dumps({"cut": True}))
            return
        emit(LIVE + json.dumps({"f": name, "t": text}))

    def copy(self, last=False):
        for p in self.paths():
            if self.cut:
                return
            try:
                with open(p, "rb") as f:
                    f.seek(self.at.get(p, 0))
                    chunk = f.read(LIVE_BYTES)
                    self.at[p] = f.tell()
            except OSError:
                continue
            name = os.path.basename(p)[:-4]
            # Only whole lines: a secret printed in two writes is looked for
            # in the line as it ends, never in its halves.
            lines = (self.part.get(p, b"") + chunk).split(b"\n")
            rest = lines.pop()
            for raw in lines:
                self.line(name, raw)
            if len(rest) > LIVE_HELD:
                # A progress bar draws over itself: its last state is enough.
                over = rest.rfind(b"\r", 0, len(rest) - 1)
                rest = rest[over + 1:] if over >= 0 else b""
            if rest and last:
                self.line(name, rest)
                rest = b""
            self.part[p] = rest


def watch_steps(logs, done):
    while not done.is_set():
        logs.copy()
        done.wait(0.5)


def procs_of(sid):
    """(pid, ppid, cpu seconds, command) of every process in session `sid`."""
    out = []
    tick = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100
    try:
        pids = [p for p in os.listdir("/proc") if p.isdigit()]
    except OSError:
        return out
    for p in pids:
        try:
            with open("/proc/%s/stat" % p) as f:
                stat = f.read()
            fields = stat[stat.rfind(")") + 2:].split()
            ppid, session = int(fields[1]), int(fields[3])
            if session != sid:
                continue
            cpu = (int(fields[11]) + int(fields[12])) / float(tick)
            with open("/proc/%s/cmdline" % p, "rb") as f:
                cmd = f.read().replace(b"\0", b" ").decode("utf-8", "replace").strip()
            out.append((int(p), ppid, cpu, cmd or stat[stat.find("(") + 1:stat.rfind(")")]))
        except (OSError, ValueError, IndexError):
            continue
    return out


def tree_lines(procs, root):
    """The process tree under `root`, indented, one line each."""
    kids = collections.defaultdict(list)
    for pid, ppid, _cpu, cmd in procs:
        kids[ppid].append((pid, cmd))
    lines = []

    def walk(pid, cmd, depth):
        if len(lines) >= MAX_PROCS:
            return
        lines.append(("  " * depth + "%d %s" % (pid, cmd))[:MAX_LINE])
        for k, c in sorted(kids.get(pid, [])):
            walk(k, c, depth + 1)

    for pid, _ppid, _cpu, cmd in procs:
        if pid == root:
            walk(pid, cmd, 0)
    return lines


def report(secs, procs, root):
    with lock:
        refused = list(hosts)
        last = list(last_lines)
    emit("===CODERHELM_QUIET secs=%d===" % secs)
    for h in refused:
        emit("CODERHELM_QUIET_HOST " + h)
    for line in last:
        emit("CODERHELM_QUIET_LAST " + line)
    for line in tree_lines(procs, root):
        emit("CODERHELM_QUIET_PROC " + line)
    emit("===CODERHELM_QUIET_END===")


def stop(child):
    for sig, wait in ((signal.SIGTERM, 5), (signal.SIGKILL, 5)):
        try:
            os.killpg(child.pid, sig)
        except OSError:
            return
        try:
            child.wait(timeout=wait)
            return
        except subprocess.TimeoutExpired:
            continue


def main():
    global last_output
    cmd = os.environ.get("CHECKS_CMD", "")
    shell = shutil.which("bash") or "/bin/sh"
    secs = quiet_secs()
    logs = StepLogs()
    child = subprocess.Popen(
        [shell, "-c", cmd],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    reader = threading.Thread(target=pass_output, args=(child.stdout,), daemon=True)
    reader.start()
    done = threading.Event()
    threading.Thread(target=watch_egress, args=(done,), daemon=True).start()
    steps_done = threading.Event()
    steps = threading.Thread(target=watch_steps, args=(logs, steps_done), daemon=True)
    steps.start()

    def last_steps():
        steps_done.set()
        steps.join(timeout=5)
        if not steps.is_alive():
            logs.copy(last=True)

    last_cpu = None
    last_sample = time.monotonic()
    while child.poll() is None:
        time.sleep(1)
        now = time.monotonic()
        if now - last_sample >= SAMPLE_SECS:
            last_sample = now
            cpu = sum(c for _p, _pp, c, _cmd in procs_of(child.pid))
            if last_cpu is not None and cpu - last_cpu >= BUSY_CPU:
                # Working without printing: not waiting.
                with lock:
                    last_output = now
            last_cpu = cpu
        with lock:
            quiet_for = now - last_output
        if quiet_for >= secs:
            report(secs, procs_of(child.pid), child.pid)
            stop(child)
            last_steps()
            done.set()
            reader.join(timeout=5)
            sys.exit(124)
    last_steps()
    reader.join(timeout=10)
    # The proxy's last refusals reach the log before the command's end.
    time.sleep(1.2)
    done.set()
    sys.exit(child.returncode)


if __name__ == "__main__":
    main()
