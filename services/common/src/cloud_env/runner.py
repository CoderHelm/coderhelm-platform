"""Prepares a cloud environment, or runs one command inside it. Sent to the
sandbox with its plan (JSON) as the last line: PLAN = {...}.

prepare: tools, packages, services, setup steps, then a search of everything
         kept for the secrets the steps used, one archive, and the checks.
run:     the archive restored, services started, then the command, whose
         exit code is this program's.

The links come in the environment and are taken out of it before any of the
team's code runs. What it says about itself is one line each:
===CODERHELM_ENV {"event": ...}===. The team's code runs beside it as root,
so those lines are a report, never a permission.
"""
import base64, glob, hashlib, json, os, re, shutil, signal, socket, subprocess, sys, tarfile, tempfile, threading, time, urllib.parse, urllib.request

ROOT = os.getcwd()
E = os.environ.get("CODERHELM_CLOUD", "/tmp/coderhelm-cloud")
LINKS = {k: os.environ.pop(k, "") for k in ("CLOUD_ENV_GET_URL", "CLOUD_ENV_PUT_URL", "CLOUD_ENV_SECRETS_URL")}
MISE = "v2026.12.15"
MISE_SHA = {"x86_64": ("x64", "9dc994017cf6af3c8f73cd9ab06539bc76282561259d6b34af4577e36a08eaec"),
            "aarch64": ("arm64", "325f3dc74db7a37945af0468d0a37b08af5fa30f29c81b765c53e1d4e812488b")}
NEEDS = {"postgres": "postgresql", "mysql": "mysql-server", "redis": "redis-server"}
PORTS = {"postgres": 5432, "mysql": 3306, "redis": 6379}
secrets = {}
forms = []


def tell(event, **more):
    print("===CODERHELM_ENV " + mask(json.dumps(dict(event=event, **more))) + "===", flush=True)


def hidden():
    """Every form of a secret this looks for: whole, each of its lines, and encoded."""
    if len(forms) == 0 and secrets:
        forms.extend(all_forms())
    return forms


def all_forms():
    out = set()
    for v in secrets.values():
        for part in [v] + v.splitlines():
            if len(part.strip()) < 8:
                continue
            raw = part.strip()
            out.add(raw)
            out.add(json.dumps(raw)[1:-1])
            out.add(urllib.parse.quote(raw, safe=""))
            for shift in range(3):
                # Base64 reads three bytes at a time: the part of it that doesn't depend on its neighbours.
                e = base64.b64encode(b"\0" * shift + raw.encode()).decode().rstrip("=")
                cut = e[0 if shift == 0 else 4:]
                cut = cut[:len(cut) // 4 * 4]
                if len(cut) >= 12:
                    out.add(cut)
                    out.add(cut.replace("+", "-").replace("/", "_"))
    return sorted(out, key=len, reverse=True)


def mask(text):
    for h in hidden():
        text = text.replace(h, "***")
    return text


class Failed(Exception):
    pass


def fetch(url):
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(url, timeout=120) as r:
        return r.read()


def sh(name, script, env, cwd=None, quiet=False, limit=1500):
    """One step, its output shown as it comes, without a secret in it. Returns the exit code and the last lines."""
    p = subprocess.Popen(["bash", "-c", script], cwd=cwd or ROOT, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT, text=True, errors="replace", start_new_session=True)
    late = []

    def end():
        late.append(1)
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except OSError:
            pass
    timer = threading.Timer(limit, end)
    timer.start()
    last = []

    def read():
        for line in p.stdout:
            line = mask(line.rstrip("\n"))
            last.append(line[:400])
            del last[:-30]
            if not quiet:
                print(line, flush=True)
    reader = threading.Thread(target=read, daemon=True)
    reader.start()
    try:
        code = p.wait()
        # A program the step left running keeps the output open: the step is over all the same.
        reader.join(3)
    finally:
        timer.cancel()
    last = list(last)
    if late:
        last.append("Stopped after %d minutes." % (limit // 60))
    return code, last


def must(name, script, env, **kw):
    code, last = sh(name, script, env, **kw)
    if code != 0:
        raise Failed(json.dumps({"step": name, "code": code, "last": last}))


def base_env():
    env = dict(os.environ)
    if not (PLAN["steps"] or PLAN["tools"] or LINKS["CLOUD_ENV_GET_URL"]):
        # Only services: the command keeps the folders it has.
        env.update(PLAN["env"])
        return env
    home = os.path.join(E, "home")
    os.makedirs(home, exist_ok=True)
    env.update(HOME=home, npm_config_cache=E + "/npm", npm_config_store_dir=E + "/pnpm-store", YARN_CACHE_FOLDER=E + "/yarn",
               PIP_CACHE_DIR=E + "/pip", MISE_DATA_DIR=E + "/mise", MISE_YES="1", DEBIAN_FRONTEND="noninteractive")
    env.update(PLAN["env"])
    return env


def tools(env):
    """The language versions, each kept in the archive."""
    want = ["%s@%s" % (k, v) for k, v in sorted(PLAN["tools"].items())]
    if not want:
        return env
    mise = E + "/bin/mise"
    if not os.path.exists(mise):
        os.makedirs(E + "/bin", exist_ok=True)
        arch, sha = MISE_SHA[os.uname().machine]
        must("Language versions", 'set -e; f=$(mktemp); curl -fsSL --retry 3 -o "$f" https://github.com/jdx/mise/releases/download/%s/mise-%s-linux-%s.tar.gz; '
             'echo "%s  $f" | sha256sum -c - >/dev/null; tar xzf "$f" -C "$E_BIN" --strip-components=2 mise/bin/mise; rm "$f"' % (MISE, MISE, arch, sha), dict(env, E_BIN=E + "/bin"))
    names = " ".join(want)
    must("Language versions", "%s install %s" % (mise, names), env)
    out = subprocess.run([mise, "env", "--json"] + want, env=env, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    if out.returncode == 0:
        env = dict(env, **{k: str(v) for k, v in json.loads(out.stdout).items()})
    return env


def packages(env):
    """System packages and the services' programs. Their downloads stay in the archive, so a later command installs them without the network."""
    want, names = list(PLAN["packages"]), [s["kind"] for s in PLAN["services"]]
    pg = next((s["version"].split(".")[0] for s in PLAN["services"] if s["kind"] == "postgres" and s["version"]), "")
    for n in names:
        want.append("postgresql-" + pg if n == "postgres" and pg else NEEDS[n])
    if not want:
        return
    keep = E + "/apt"
    os.makedirs(keep + "/archives/partial", exist_ok=True)
    os.makedirs(keep + "/lists/partial", exist_ok=True)
    # A service starts from here, on its own files, never from the package's own start-up.
    script = 'set -e\nprintf "#!/bin/sh\\nexit 101\\n" > /usr/sbin/policy-rc.d; chmod +x /usr/sbin/policy-rc.d\n'
    script += 'mkdir -p /etc/postgresql-common; [ -f /etc/postgresql-common/createcluster.conf ] || echo "create_main_cluster = false" > /etc/postgresql-common/createcluster.conf\n'
    if pg:
        script += ('if ! apt-cache show postgresql-%s >/dev/null 2>&1; then . /etc/os-release\n'
                   '[ -f "$K/pgdg.asc" ] || curl -fsSL --retry 3 -o "$K/pgdg.asc" https://www.postgresql.org/media/keys/ACCC4CF8.asc\n'
                   'echo "deb [signed-by=$K/pgdg.asc] https://apt.postgresql.org/pub/repos/apt $VERSION_CODENAME-pgdg main" > /etc/apt/sources.list.d/pgdg.list; fi\n') % pg
    script += ('O="-o Dir::Cache::archives=$K/archives -o Dir::State::lists=$K/lists -o APT::Keep-Downloaded-Packages=true -o APT::Sandbox::User=root -o Dpkg::Options::=--force-confold"\n'
               'ls $K/lists/*Packages* >/dev/null 2>&1 || apt-get $O update -qq\n'
               'apt-get $O install -y -qq --no-install-recommends ' + " ".join(want) + '\n')
    must("System packages", script, dict(env, K=keep), quiet=True)


def up(port):
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex(("127.0.0.1", port)) == 0


def as_user(user, script):
    return "su %s -s /bin/bash -c %s" % (user, quote(script))


def quote(s):
    return "'" + s.replace("'", "'\\''") + "'"


def port_of(s):
    return s.get("port") or PORTS[s["kind"]]


def start(env):
    """Each service on its usual port, with its files in the archive: what a setup step put in a database is there for every command."""
    for s in PLAN["services"]:
        kind, name = s["kind"], "Service: " + s["kind"]
        data, port = "%s/services/%s" % (E, kind), port_of(s)
        if s.get("host") and s["host"] != "localhost":
            with open("/etc/hosts", "a") as h:
                h.write("127.0.0.1 %s\n" % s["host"])
        if up(port):
            continue
        os.makedirs(data, exist_ok=True)
        os.chmod(E, 0o755)
        fresh = not os.listdir(data)
        user, password, db = s.get("user") or "", s.get("password") or "", s.get("database") or ""
        if kind == "postgres":
            user = user or "postgres"
            bins = sorted(glob.glob("/usr/lib/postgresql/*/bin"), key=lambda p: int(re.sub(r"\D", "", p.split("/")[-2]) or 0))
            pinned = [b for b in bins if s["version"] and "/%s/" % s["version"].split(".")[0] in b]
            at = (pinned or bins)[-1]
            shutil.chown(data, "postgres", "postgres")
            os.chmod(data, 0o700)
            if fresh:
                must(name, as_user("postgres", "%s/initdb -D %s -U postgres --auth=trust -E UTF8 >/dev/null" % (at, data)), env, quiet=True)
            must(name, as_user("postgres", "%s/pg_ctl -D %s -w -t 60 -l %s/log -o '-k /tmp -p %d -c fsync=off' start >/dev/null" % (at, data, data, port)), env, quiet=True)
            if fresh:
                sql = ""
                if user != "postgres":
                    sql += "create role %s superuser login;" % ident(user)
                if password:
                    sql += "alter role %s password %s;" % (ident(user), literal(password))
                want = db or user
                must(name, as_user("postgres", "psql -h /tmp -p %d -v ON_ERROR_STOP=1 -qc %s" % (port, quote(sql or "select 1"))), env, quiet=True)
                if want != "postgres":
                    must(name, as_user("postgres", "createdb -h /tmp -p %d -O %s %s" % (port, quote(user), quote(want))), env, quiet=True)
        elif kind == "redis":
            must(name, "redis-server --daemonize yes --bind 127.0.0.1 --port %d --dir %s --dbfilename dump.rdb >/dev/null" % (port, data), env, quiet=True)
        elif kind == "mysql":
            shutil.chown(data, "mysql", "mysql")
            os.makedirs("/var/run/mysqld", exist_ok=True)
            shutil.chown("/var/run/mysqld", "mysql", "mysql")
            if fresh:
                must(name, "mysqld --initialize-insecure --user=mysql --datadir=%s" % data, env, quiet=True)
            subprocess.Popen(["mysqld", "--user=mysql", "--datadir=" + data, "--port=%d" % port, "--bind-address=127.0.0.1"],
                             stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
        for _ in range(120):
            if up(port):
                break
            time.sleep(0.5)
        else:
            raise Failed(json.dumps({"step": name, "code": 1, "last": ["%s didn't start within a minute." % kind]}))
        if kind == "mysql" and fresh:
            sql = "create database if not exists `%s`;" % db if db else ""
            if user and user != "root":
                sql += "create user '%s'@'%%' identified by %s; grant all on *.* to '%s'@'%%';" % (user, literal(password), user)
            sql += "create user if not exists 'root'@'127.0.0.1' identified by %s; grant all on *.* to 'root'@'127.0.0.1' with grant option;" % literal(password if user in ("", "root") else "")
            must(name, "for i in $(seq 1 60); do mysqladmin -uroot ping >/dev/null 2>&1 && break; sleep 0.5; done; mysql -uroot -e %s" % quote(sql), env, quiet=True)


def ident(s):
    return '"' + s.replace('"', '""') + '"'


def literal(s):
    return "'" + s.replace("\\", "\\\\").replace("'", "''") + "'"


def halt():
    """Services end cleanly, so their files can be kept."""
    for s in PLAN["services"]:
        kind, data = s["kind"], "%s/services/%s" % (E, s["kind"])
        if kind == "postgres":
            subprocess.run(as_user("postgres", "$(ls -d /usr/lib/postgresql/*/bin | tail -1)/pg_ctl -D %s -m fast -w stop" % data), shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        elif kind == "redis":
            subprocess.run("redis-cli -p %d shutdown save" % port_of(s), shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        elif kind == "mysql":
            subprocess.run("mysqladmin -uroot shutdown", shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(60):
            if not up(port_of(s)):
                break
            time.sleep(0.5)


def steps(env, with_secrets):
    skipped = []
    for s in PLAN["steps"]:
        if s["secrets"] and not with_secrets:
            skipped.append(s["name"])
            continue
        cwd = os.path.realpath(os.path.join(ROOT, s["dir"]))
        if cwd != ROOT and not cwd.startswith(ROOT + os.sep):
            raise Failed(json.dumps({"step": s["name"], "code": 1, "last": ["The folder %s is outside the repository." % s["dir"]]}))
        if not os.path.isdir(cwd):
            raise Failed(json.dumps({"step": s["name"], "code": 1, "last": ["There is no folder %s in the repository." % s["dir"]]}))
        missing = [n for n in s["secrets"] if n not in secrets]
        if missing:
            raise Failed(json.dumps({"step": s["name"], "code": 1, "last": ["This step needs %s, which isn't saved." % ", ".join(missing)]}))
        t = time.time()
        print("+ " + s["name"], flush=True)
        must(s["name"], s["run"], dict(env, **{n: secrets[n] for n in s["secrets"]}), cwd=cwd)
        tell("step", name=s["name"], seconds=round(time.time() - t))
    return skipped


def listing():
    """Every file of the repository folder, as it was before setup."""
    out = set()
    for d, dirs, files in os.walk(ROOT):
        for n in dirs + files:
            out.add(os.path.relpath(os.path.join(d, n), ROOT))
    return out


def added(before):
    """What setup made in the repository folder: whole new folders by their top, so a package folder is one entry."""
    out = []
    for d, dirs, files in os.walk(ROOT):
        for n in list(dirs) + files:
            rel = os.path.relpath(os.path.join(d, n), ROOT)
            if rel not in before:
                out.append(rel)
                if n in dirs:
                    dirs.remove(n)
    return out


def leaks(paths):
    """The first file that holds a secret, or nothing."""
    find = [h.encode() for h in hidden()]
    if not find:
        return ""
    most = max(len(f) for f in find)

    def files():
        for p in paths:
            if os.path.isdir(p) and not os.path.islink(p):
                for d, _, fs in os.walk(p):
                    for f in fs:
                        yield os.path.join(d, f)
            else:
                yield p
    for f in files():
        if any(h in f.encode(errors="replace") for h in find):
            return f
        if os.path.islink(f):
            if any(h in os.readlink(f).encode(errors="replace") for h in find):
                return f
            continue
        if not os.path.isfile(f):
            continue
        tail = b""
        with open(f, "rb") as h:
            while True:
                chunk = h.read(1 << 20)
                if not chunk:
                    break
                if any(x in tail + chunk for x in find):
                    return f
                tail = chunk[-most:]
    return ""


def save(new):
    out = tempfile.mktemp(suffix=".tgz")
    listed = E + "/repo-files"
    with open(listed, "w") as f:
        f.write("\0".join(new))
    if new:
        must("Saving", 'tar cf "$E/repo.tar" --null -T "$E/repo-files"', dict(os.environ, E=E), quiet=True)
    must("Saving", 'tar czpf %s -C "$E" .' % quote(out), dict(os.environ, E=E), quiet=True)
    size = os.path.getsize(out)
    if size > PLAN["most_bytes"]:
        raise Failed(json.dumps({"step": "Saving", "code": 1, "last": ["The environment is %.1f GB, over the limit of %.0f GB." % (size / 1e9, PLAN["most_bytes"] / 1e9)]}))
    sha = digest(out)
    link = LINKS["CLOUD_ENV_PUT_URL"]
    r = subprocess.run(["curl", "-fsS", "--retry", "3", "--noproxy", "*", "-T", out, "-K", "-"], input='url = "%s"\n' % link, text=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    os.remove(out)
    if r.returncode != 0:
        raise Failed(json.dumps({"step": "Saving", "code": r.returncode, "last": ["The prepared environment couldn't be stored."]}))
    tell("saved", bytes=size, sha=sha)


def restore():
    if not LINKS["CLOUD_ENV_GET_URL"]:
        return False
    at = tempfile.mktemp(suffix=".tgz")
    r = subprocess.run(["curl", "-fsS", "--retry", "2", "--noproxy", "*", "-o", at, "-K", "-"], input='url = "%s"\n' % LINKS["CLOUD_ENV_GET_URL"], text=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if r.returncode != 0:
        return False
    if not PLAN.get("sha") or digest(at) != PLAN["sha"]:
        # Not what was kept: nothing of it is unpacked, and the steps run again.
        os.remove(at)
        tell("altered")
        return False
    ok = unpack(["-z"], at, E)
    os.remove(at)
    if ok and os.path.exists(E + "/repo.tar"):
        # The branch's own files win: only what setup added is put back.
        unpack(["-k"], E + "/repo.tar", ROOT, kept=True)
    return ok


def digest(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def unpack(how, archive, into, kept=False):
    """Unpacks inside `into` only. tar itself refuses names that climb out and links it made that lead out;
    what it doesn't refuse is a link that was there before, so those names are left out here."""
    into = os.path.realpath(into)
    cmd = ["tar", "-x", "-p", *how, "-f", archive, "-C", into]
    if kept:
        with tarfile.open(archive) as t:
            fine = [m.name for m in t if inside(into, m.name)]
        with open(E + "/put-back", "w") as f:
            f.write("\0".join(fine))
        if not fine:
            return True
        cmd += ["--null", "-T", E + "/put-back"]
    return subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0


def inside(root, name):
    if name.startswith("/") or ".." in name.split("/"):
        return False
    parent = os.path.realpath(os.path.join(root, os.path.dirname(name)))
    return parent == root or parent.startswith(root + os.sep)


def prepare():
    global secrets
    if LINKS["CLOUD_ENV_SECRETS_URL"]:
        secrets = json.loads(fetch(LINKS["CLOUD_ENV_SECRETS_URL"]))
        tell("secrets_read")
    before = listing()
    env = base_env()
    packages(env)
    env = tools(env)
    start(env)
    steps(env, True)
    halt()
    new = added(before)
    at = leaks([E] + [os.path.join(ROOT, n) for n in new])
    if at:
        raise Failed(json.dumps({"step": "Looking for secrets", "code": 1, "last": [
            "A setup step left a secret in %s. Remove it at the end of the step, so it isn't kept with the environment." % mask(at.replace(E + "/home", "~").replace(ROOT + "/", ""))]}))
    save(new)
    tell("ready")
    start(env)
    for c in PLAN["checks"]:
        code, last = sh(c, c, env)
        tell("check", command=c, code=code, last=last[-12:] if code else [])


def moved():
    """The first lock file that isn't the one the environment was prepared with, named as git names its content."""
    for path, want in PLAN["locks"]:
        try:
            with open(os.path.join(ROOT, path), "rb") as f:
                b = f.read()
        except OSError:
            return path
        if hashlib.sha1(b"blob %d\0" % len(b) + b).hexdigest() != want:
            return path
    return ""


def run():
    env = base_env()
    had = restore()
    new = moved() if had else ""
    tell("restored" if had else "fresh")
    if new:
        tell("moved", path=new)
    try:
        packages(env)
        env = tools(env)
        start(env)
        if new or not had:
            for name in steps(env, False):
                tell("skipped", name=name)
    except Failed as f:
        tell("failed", **json.loads(str(f)))
    sys.stdout.flush()
    os.execvpe("bash", ["bash", "-c", PLAN["command"]], env)


def main():
    os.makedirs(E, exist_ok=True)
    if PLAN["mode"] == "run":
        return run()
    try:
        prepare()
    except Failed as f:
        tell("failed", **json.loads(str(f)))
        sys.exit(1)
    except Exception as e:
        tell("failed", step="Setup", code=1, last=[type(e).__name__])
        sys.exit(1)

