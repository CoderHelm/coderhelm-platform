"""The first program in a cloud machine. It answers AWS's own calls (the image is ready, a machine starts, pauses, comes
back) on port 7680, which no token opens, and does one thing: when a machine starts it fetches the machine's job, puts
the repository in place and becomes the environment's program, which ends in the live view.

Before that call it holds nothing of anyone: AWS keeps a picture of it from then, and every machine starts from it. The
link to the job is used once and never printed."""
import json, os, subprocess, sys, tempfile, threading, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("BOOT_PORT", "7680"))
REPO = os.environ.get("BOOT_REPO", "/workspace/repo")
HERE = os.path.dirname(os.path.abspath(__file__))
HOOKS = "/aws/lambda-microvms/runtime/v1/"
PROXY = "http://127.0.0.1:3128"
started = threading.Lock()


def fetch(url):
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(url, timeout=120) as r:
        return r.read()


def git(*args):
    subprocess.run(["git", "-c", "user.name=CoderHelm", "-c", "user.email=machine@coderhelm.invalid", "-c", "commit.gpgsign=false",
                    "-c", "core.hooksPath=/dev/null", *args], cwd=REPO, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def place(source):
    """The source as a repository with one commit: a change is what differs from it."""
    os.makedirs(REPO, exist_ok=True)
    with tempfile.NamedTemporaryFile(suffix=".tgz") as f:
        f.write(source)
        f.flush()
        # tar refuses names that lead out of the folder.
        subprocess.run(["tar", "xzf", f.name, "-C", REPO, "--strip-components=1", "--no-same-owner"], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    git("init", "-q")
    # Every file of the source, also one the repository's own ignore list names.
    git("add", "-A", "-f")
    git("commit", "-q", "--allow-empty", "-m", "The branch as it was")


def limit(hosts, env):
    """The team's network limit, as in the build sandbox: the tools that honor a proxy reach the listed hosts only."""
    p = subprocess.Popen([sys.executable, os.path.join(HERE, "egress_proxy.py")], env=dict(env, EGRESS_ALLOW=hosts), stdout=subprocess.PIPE, text=True)
    for line in p.stdout:
        if "CODERHELM_EGRESS_READY" in line:
            break
    else:
        raise RuntimeError("the network limit didn't start")
    # The proxy goes on writing the hosts it refused; nobody reads them here.
    threading.Thread(target=lambda: [None for _ in p.stdout], daemon=True).start()
    names = ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy", "npm_config_proxy", "npm_config_https_proxy", "YARN_HTTP_PROXY", "YARN_HTTPS_PROXY")
    env.update({n: PROXY for n in names}, NO_PROXY="localhost,127.0.0.1", no_proxy="localhost,127.0.0.1", PLAYWRIGHT_DOWNLOAD_HOST=PROXY + "/__coderhelm/playwright")


def work(payload):
    step = "job"
    try:
        job = json.loads(fetch(json.loads(payload)["job"]))
        step = "source"
        place(fetch(job["source"]))
        env = {k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "BOOT_"))}
        env.setdefault("HOME", "/root")
        if job["network"] is not None:
            step = "network"
            limit(job["network"], env)
        step = "environment"
        with tempfile.NamedTemporaryFile("w", suffix=".py", delete=False) as f:
            f.write(job["program"])
        if job["archive"]:
            env["CLOUD_ENV_GET_URL"] = job["archive"]
        code = subprocess.run([sys.executable, f.name], cwd=REPO, env=env, stdin=subprocess.DEVNULL).returncode
        print("the live view ended: %d" % code, flush=True)
    except Exception as e:  # noqa: BLE001 the reason is said without its text: that can hold a link
        print("not started: %s: %s" % (step, type(e).__name__), flush=True)


class Hook(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        if self.path == HOOKS + "run":
            # Once: a program in the machine can call this port too.
            if started.acquire(blocking=False):
                try:
                    payload = json.loads(raw)["runHookPayload"]
                except (ValueError, KeyError, TypeError):
                    payload = "{}"
                threading.Thread(target=work, args=(payload,), daemon=True).start()
        self.send_response(200 if self.path.startswith(HOOKS) else 404)
        self.send_header("Content-Length", "0")
        self.end_headers()


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", PORT), Hook).serve_forever()
