"""The machine's first program, run for real beside a small file server: `python3 boot_test.py`. No network, no root."""
import http.server, io, json, os, pathlib, shutil, signal, socket, subprocess, sys, tarfile, tempfile, threading, time, unittest, urllib.error, urllib.request

HERE = pathlib.Path(__file__).resolve().parent
PROXY = HERE.parent.parent / "services/common/src/agent_policy/egress_proxy.py"
HOOKS = "/aws/lambda-microvms/runtime/v1/"
PROGRAM = """import json, os, subprocess
def git(*a): return subprocess.run(["git", *a], stdout=subprocess.PIPE, text=True).stdout
with open(os.path.join(os.environ["OUT"]), "a") as f:
    f.write(json.dumps({"cwd": os.getcwd(), "env": dict(os.environ), "log": git("log", "--format=%s"), "changed": git("status", "--porcelain"), "files": git("ls-files")}) + "\\n")
"""


class Files(http.server.BaseHTTPRequestHandler):
    kept = {}

    def log_message(self, *a):
        pass

    def do_GET(self):
        b = self.kept.get(self.path)
        self.send_response(200 if b is not None else 404)
        self.send_header("Content-Length", str(len(b or b"")))
        self.end_headers()
        self.wfile.write(b or b"")


def tarball(**files):
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w:gz") as t:
        for name, text in files.items():
            i = tarfile.TarInfo("fernway-shop-abc123/" + name.replace("__", "."))
            i.size = len(text)
            t.addfile(i, io.BytesIO(text.encode()))
    return out.getvalue()


def free():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Boot(unittest.TestCase):
    def setUp(self):
        self.files = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Files)
        threading.Thread(target=self.files.serve_forever, daemon=True).start()
        self.addCleanup(self.files.server_close)
        self.addCleanup(self.files.shutdown)
        self.url = "http://127.0.0.1:%d" % self.files.server_port
        Files.kept = {"/src": tarball(app="main", __gitignore="dist\n", dist="kept by the branch")}
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.at = pathlib.Path(tmp.name)
        shutil.copy(HERE / "boot.py", self.at)

    def up(self, proxy=False):
        if proxy:
            shutil.copy(PROXY, self.at)
        self.port = free()
        env = {"PATH": os.environ["PATH"], "HOME": str(self.at), "OUT": str(self.at / "out"), "BOOT_PORT": str(self.port), "BOOT_REPO": str(self.at / "repo"), "AWS_LAMBDA_THING": "x"}
        self.p = subprocess.Popen([sys.executable, str(self.at / "boot.py")], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True)
        self.addCleanup(self.p.stdout.close)
        self.addCleanup(self.p.wait)
        # The programs it started with it.
        self.addCleanup(os.killpg, self.p.pid, signal.SIGKILL)
        for _ in range(100):
            with socket.socket() as s:
                if s.connect_ex(("127.0.0.1", self.port)) == 0:
                    return
            time.sleep(0.05)
        self.fail("it didn't start")

    def hook(self, name, body=None):
        r = urllib.request.Request("http://127.0.0.1:%d%s" % (self.port, name), data=json.dumps(body or {}).encode(), method="POST")
        try:
            with urllib.request.urlopen(r, timeout=10) as a:
                return a.status
        except urllib.error.HTTPError as e:
            return e.code

    def job(self, **more):
        Files.kept["/job"] = json.dumps(dict(dict(source=self.url + "/src", program=PROGRAM, archive=None, network=None), **more)).encode()
        return {"runHookPayload": json.dumps({"job": self.url + "/job"})}

    def said(self):
        """Its own last word, past what the programs it started print."""
        for line in self.p.stdout:
            if line.startswith(("the live view", "not started")):
                return line.strip()

    def ran(self):
        out = self.at / "out"
        return [json.loads(x) for x in out.read_text().splitlines()] if out.exists() else []

    def test_the_job_runs_in_the_repository_with_one_commit(self):
        self.up()
        self.assertEqual(self.hook(HOOKS + "ready"), 200)
        self.assertEqual(self.ran(), [])
        self.assertEqual(self.hook(HOOKS + "run", self.job(archive=self.url + "/env")), 200)
        self.assertEqual(self.said(), "the live view ended: 0")
        [r] = self.ran()
        self.assertEqual(os.path.realpath(r["cwd"]), os.path.realpath(self.at / "repo"))
        self.assertEqual((r["log"], r["changed"]), ("The branch as it was\n", ""))
        self.assertEqual(r["files"].split(), [".gitignore", "app", "dist"])
        self.assertEqual(r["env"]["CLOUD_ENV_GET_URL"], self.url + "/env")
        self.assertEqual([k for k in r["env"] if k.startswith("AWS_")], [])
        self.assertNotIn("HTTP_PROXY", r["env"])

    def test_only_the_first_start_does_anything(self):
        self.up()
        self.hook(HOOKS + "run", self.job())
        self.said()
        self.assertEqual(self.hook(HOOKS + "run", self.job()), 200)
        self.assertEqual(self.hook(HOOKS + "suspend"), 200)
        self.assertEqual(self.hook("/run", self.job()), 404)
        time.sleep(0.5)
        self.assertEqual(len(self.ran()), 1)

    def test_a_job_that_cant_be_read_says_where_it_stopped_and_no_link(self):
        self.up()
        self.hook(HOOKS + "run", self.job(source=self.url + "/gone?signature=fixture"))
        self.assertEqual(self.said(), "not started: source: HTTPError")

    def test_a_network_limit_that_cant_start_stops_the_machine_from_opening(self):
        self.up()
        self.hook(HOOKS + "run", self.job(network="github.com"))
        self.assertEqual(self.said(), "not started: network: RuntimeError")
        self.assertEqual(self.ran(), [])

    def test_a_limited_teams_tools_go_through_the_proxy(self):
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", 3128)) == 0:
                self.skipTest("something else uses the proxy's port")
        self.up(proxy=True)
        self.hook(HOOKS + "run", self.job(network="github.com"))
        self.assertEqual(self.said(), "the live view ended: 0")
        self.assertEqual(self.ran()[0]["env"]["https_proxy"], "http://127.0.0.1:3128")


if __name__ == "__main__":
    unittest.main()
