"""The environment runner, run for real in a folder: `python3 runner_test.py`. No network, no root, no services."""
import base64, hashlib, http.server, io, json, os, pathlib, subprocess, sys, tarfile, tempfile, threading, unittest

HERE = pathlib.Path(__file__).resolve().parent
SECRET = "fixture-not-a-real-value-7Qz9"


class Store(http.server.BaseHTTPRequestHandler):
    kept = {}

    def log_message(self, *a):
        pass

    def do_GET(self):
        b = self.kept.get(self.path)
        self.send_response(200 if b is not None else 404)
        self.send_header("Content-Length", str(len(b or b"")))
        self.end_headers()
        self.wfile.write(b or b"")

    def do_PUT(self):
        self.kept[self.path] = self.rfile.read(int(self.headers["Content-Length"]))
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()


class Runner(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Store)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.url = "http://127.0.0.1:%d" % cls.server.server_port

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        Store.kept.clear()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        # A service runs as its own user and has to reach its files, as it can in the sandbox.
        os.chmod(self.tmp.name, 0o755)

    def go(self, plan, repo, links, name="a"):
        at = pathlib.Path(self.tmp.name)
        full = dict(dict(mode="run", tools={}, packages=[], services=[], steps=[], env={}, checks=[], command="true", locks=[], sha=hashlib.sha256(Store.kept.get("/env", b"")).hexdigest(), most_bytes=1 << 30), **plan)
        full["steps"] = [dict(dict(dir="", secrets=[]), **s) for s in full["steps"]]
        body = (HERE / "runner.py").read_text() + "\nPLAN = json.loads(%r)\nmain()\n" % json.dumps(full)
        (at / "r.py").write_text(body)
        env = {"PATH": os.environ["PATH"], "HOME": str(at / "realhome"), "CODERHELM_CLOUD": str(at / ("env-" + name))}
        env.update({k: self.url + v for k, v in links.items()})
        p = subprocess.run([sys.executable, str(at / "r.py")], cwd=repo, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=900)
        events = [json.loads(x[len("===CODERHELM_ENV "):-3]) for x in p.stdout.splitlines() if x.startswith("===CODERHELM_ENV ")]
        return p.returncode, p.stdout, events

    def repo(self, name, **files):
        d = pathlib.Path(self.tmp.name) / name
        d.mkdir()
        for f, text in files.items():
            (d / f).write_text(text)
        return d

    def prepare(self, steps, **more):
        Store.kept["/secrets"] = json.dumps({"PACKAGES_TOKEN": SECRET}).encode()
        return self.go(dict(mode="prepare", steps=steps, **more), self.repo("prep", app="main"), {"CLOUD_ENV_SECRETS_URL": "/secrets", "CLOUD_ENV_PUT_URL": "/env"})

    def kinds(self, events):
        return [e["event"] for e in events]

    def test_what_setup_made_is_there_for_a_later_command_and_the_branch_keeps_its_own_files(self):
        code, out, ev = self.prepare([
            {"name": "Install", "run": 'mkdir -p modules/x && echo one > modules/x/i && echo made > made && echo tool > "$HOME/.tool"'},
            {"name": "Uses the token", "run": 'test -n "$PACKAGES_TOKEN" && echo ok > ok', "secrets": ["PACKAGES_TOKEN"]}], checks=["cat made", "false"])
        self.assertEqual(code, 0, out)
        self.assertEqual(self.kinds(ev), ["secrets_read", "step", "step", "saved", "ready", "check", "check"])
        self.assertEqual([e["code"] for e in ev if e["event"] == "check"], [0, 1])
        code, out, ev = self.go(dict(command='cat modules/x/i ok app made "$HOME/.tool"; exit 7'), self.repo("branch", app="branch", made="the branch's"), {"CLOUD_ENV_GET_URL": "/env"}, "b")
        self.assertEqual(code, 7, out)
        self.assertIn("one\nok\nbranchthe branch'stool", out)
        self.assertEqual(self.kinds(ev), ["restored"])

    def test_only_the_step_that_names_a_secret_gets_it(self):
        code, out, _ = self.prepare([
            {"name": "Without", "run": 'test -z "$PACKAGES_TOKEN" && ! env | grep -q secrets'},
            {"name": "With", "run": 'test "$PACKAGES_TOKEN" = "%s"' % SECRET, "secrets": ["PACKAGES_TOKEN"]},
            {"name": "After", "run": 'test -z "$PACKAGES_TOKEN"'}], checks=['test -z "$PACKAGES_TOKEN"'])
        self.assertEqual(code, 0, out)
        self.assertNotIn(SECRET, out)
        self.assertIn('"code": 0', out)

    def test_a_secret_left_behind_stops_the_build_and_nothing_is_kept(self):
        b64 = lambda pre: "printf '%s%%s' \"$PACKAGES_TOKEN\" | base64 > left" % pre
        for how in ('echo "//r/:_auth=$PACKAGES_TOKEN" > "$HOME/.npmrc"', 'mkdir deep && echo "$PACKAGES_TOKEN" > deep/f', b64(""), b64("u:"), b64("ab:"),
                    'ln -s "$PACKAGES_TOKEN" link', 'touch "x-$PACKAGES_TOKEN"', '(head -c 1048570 /dev/zero; printf %s "$PACKAGES_TOKEN") > big'):
            with self.subTest(how):
                self.setUp()
                code, out, ev = self.prepare([{"name": "Leaves it", "run": how, "secrets": ["PACKAGES_TOKEN"]}])
                self.assertEqual(code, 1, out)
                self.assertEqual(ev[-1]["step"], "Looking for secrets", out)
                self.assertNotIn("/env", Store.kept)
                self.assertNotIn(SECRET, out)

    def test_a_printed_secret_is_hidden_in_any_form(self):
        code, out, ev = self.prepare([{"name": "Prints", "run": 'echo "$PACKAGES_TOKEN"; printf "x:%s" "$PACKAGES_TOKEN" | base64; exit 3', "secrets": ["PACKAGES_TOKEN"]}])
        self.assertEqual(code, 1)
        self.assertNotIn(SECRET, out)
        self.assertNotIn(base64.b64encode(("x:" + SECRET).encode()).decode(), out)
        self.assertEqual((ev[-1]["event"], ev[-1]["step"], ev[-1]["code"]), ("failed", "Prints", 3))
        self.assertEqual(ev[-1]["last"][0], "***")

    def test_a_command_never_runs_a_step_that_takes_a_secret(self):
        code, out, ev = self.go(dict(steps=[{"name": "A", "run": "echo a > a"}, {"name": "B", "run": "echo b > b", "secrets": ["PACKAGES_TOKEN"]}], command="ls"), self.repo("r"), {})
        self.assertEqual(code, 0)
        self.assertEqual(self.kinds(ev), ["fresh", "step", "skipped"])
        self.assertTrue(out.endswith("a\n"), out)

    def test_steps_run_again_only_when_the_branch_changed_a_lock_file(self):
        steps = [{"name": "Install", "run": "echo x >> ran"}]
        self.assertEqual(self.prepare(steps)[0], 0)
        # What git calls a file holding "one".
        locks = [["app", "43dd47ea691c90a5fa7827892c70241913351963"]]
        for text, want in (("one", ["restored"]), ("two", ["restored", "moved", "step"])):
            code, out, ev = self.go(dict(steps=steps, locks=locks), self.repo(text, app=text), {"CLOUD_ENV_GET_URL": "/env"}, text)
            self.assertEqual((code, self.kinds(ev)), (0, want), out)

    def test_a_bad_step_is_named_with_its_last_lines(self):
        code, out, ev = self.prepare([{"name": "Install", "run": "echo no such package; exit 9"}])
        self.assertEqual((code, ev[-1]["step"], ev[-1]["code"], ev[-1]["last"]), (1, "Install", 9, ["no such package"]))
        for d in ("../..", "missing"):
            self.setUp()
            self.assertEqual(self.prepare([{"name": "S", "run": "true", "dir": d}])[0], 1)

    def test_a_program_a_step_leaves_running_does_not_hold_it(self):
        code, out, _ = self.prepare([{"name": "Serves", "run": "sleep 40 & echo up"}])
        self.assertEqual(code, 0, out)

    def test_an_archive_that_was_changed_is_not_unpacked(self):
        code, out, ev = self.prepare([{"name": "Install", "run": "echo one > made"}])
        self.assertEqual(ev[-2]["sha"], hashlib.sha256(Store.kept["/env"]).hexdigest(), out)
        for sha in ("0" * 64, ""):
            code, out, ev = self.go(dict(command="ls", sha=sha), self.repo("r" + sha), {"CLOUD_ENV_GET_URL": "/env"}, "b" + sha)
            self.assertEqual((code, self.kinds(ev)), (0, ["altered", "fresh"]), out)
            self.assertNotIn("made", out)

    def archive(self, entries):
        """A tar of (name, type, text or link target)."""
        b = io.BytesIO()
        with tarfile.open(fileobj=b, mode="w") as t:
            for name, kind, text in entries:
                m = tarfile.TarInfo(name)
                m.type = kind
                if kind == tarfile.REGTYPE:
                    m.size = len(text)
                    t.addfile(m, io.BytesIO(text.encode()))
                else:
                    m.linkname = text
                    t.addfile(m)
        return b.getvalue()

    def test_nothing_is_unpacked_outside_its_folder(self):
        import gzip
        out = pathlib.Path(self.tmp.name) / "outside"
        out.mkdir()
        hostile = [("../outside/a", tarfile.REGTYPE, "x"), (str(out / "b"), tarfile.REGTYPE, "x"),
                   ("way", tarfile.SYMTYPE, str(out)), ("way/c", tarfile.REGTYPE, "x"),
                   ("up", tarfile.SYMTYPE, "../outside"), ("up/d", tarfile.REGTYPE, "x")]
        for i, inner in enumerate((False, True)):
            tar = self.archive(hostile)
            if inner:
                b = io.BytesIO()
                with tarfile.open(fileobj=b, mode="w") as t:
                    m = tarfile.TarInfo("repo.tar")
                    m.size = len(tar)
                    t.addfile(m, io.BytesIO(tar))
                tar = b.getvalue()
            Store.kept["/env"] = gzip.compress(tar)
            self.go({}, self.repo("h%d" % i), {"CLOUD_ENV_GET_URL": "/env"}, "h%d" % i)
            self.assertEqual(list(out.iterdir()), [], "inner" if inner else "outer")

    def test_a_link_in_the_branch_does_not_lead_what_setup_made_out_of_it(self):
        self.prepare([{"name": "Install", "run": "mkdir modules && echo x > modules/i && echo y > plain"}])
        out = pathlib.Path(self.tmp.name) / "outside"
        out.mkdir()
        r = self.repo("linked")
        (r / "modules").symlink_to(out)
        code, text, ev = self.go(dict(command="cat plain"), r, {"CLOUD_ENV_GET_URL": "/env"}, "c")
        self.assertEqual((code, self.kinds(ev)), (0, ["restored"]), text)
        self.assertIn("y", text)
        self.assertEqual(list(out.iterdir()), [])

    def test_the_links_never_reach_the_teams_code(self):
        code, out, _ = self.go(dict(command="env"), self.repo("r"), {"CLOUD_ENV_GET_URL": "/env", "CLOUD_ENV_PUT_URL": "/env", "CLOUD_ENV_SECRETS_URL": "/secrets"})
        self.assertNotIn(self.url, out)

    @unittest.skipUnless(os.environ.get("CLOUD_ENV_SERVICES"), "installs real packages as root: CI runs it in a container like the sandbox's")
    def test_real_tools_and_services_keep_what_setup_put_in_them(self):
        plan = dict(tools={"node": "22"}, packages=["jq"], services=[
            {"kind": "postgres", "version": "", "user": "shop", "password": "shop", "database": "shop_test", "host": "db", "port": 0},
            {"kind": "redis", "version": "", "user": "", "password": "", "database": "", "host": "", "port": 0}])
        sql = "PGPASSWORD=shop psql -h db -U shop shop_test -Atqc "
        code, out, ev = self.prepare([{"name": "Fill", "run": "node --version && " + sql + "'create table gifts (note text)' && " + sql + "\"insert into gifts values ('ribbon')\" && redis-cli set gift card"}], **plan)
        self.assertEqual((code, ev[-1]["event"]), (0, "ready"), out)
        # Another machine: nothing of the first one's services or files is there.
        subprocess.run("pkill -x postgres; pkill redis-server; sleep 2; rm -rf " + str(pathlib.Path(self.tmp.name) / "env-a"), shell=True)
        code, out, ev = self.go(dict(plan, command=sql + "'select note from gifts' && redis-cli get gift && node --version && echo '{\"a\": 5}' | jq .a"), self.repo("run"), {"CLOUD_ENV_GET_URL": "/env"}, "b")
        self.assertEqual((code, self.kinds(ev)), (0, ["restored"]), out)
        for want in ("ribbon", "card", "v22.", "5"):
            self.assertIn(want, out)


if __name__ == "__main__":
    unittest.main()
