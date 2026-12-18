"""The probe API, end to end: who API Gateway refuses and who reaches the
backend, then the authorizer's added latency (same backend, with and without
it). Reads state/ from up.sh; prints no secret."""
import base64, hashlib, hmac, http.client, json, os, statistics, sys, time

D = os.path.dirname(os.path.abspath(__file__))
S = os.path.join(D, "state")
URL = open(os.path.join(S, "url")).read().strip()
HOST = URL.split("//")[1]
SECRET = json.load(open(os.path.join(S, "secret.json")))["jwt_secret"]
KEY = json.load(open(os.path.join(S, "apikey.json")))["token"]
WEBHOOK = open(os.path.join(S, "webhook_secret")).read().strip()


def b64(b):
    return base64.urlsafe_b64encode(b).decode().rstrip("=")


def jwt(claims, secret=SECRET):
    h = b64(json.dumps({"alg": "HS256", "typ": "JWT"}).encode())
    p = b64(json.dumps(claims).encode())
    sig = hmac.new(secret.encode(), f"{h}.{p}".encode(), hashlib.sha256).digest()
    return f"{h}.{p}.{b64(sig)}"


now = int(time.time())
SESSION = jwt({"sub": "USER#u-probe", "team_id": "TEAM#t-probe", "email": "dev@example.org", "role": "member", "aud": "coderhelm-dashboard", "iat": now, "exp": now + 3600})
EXPIRED = jwt({"sub": "USER#u-probe", "team_id": "TEAM#t-probe", "email": "dev@example.org", "role": "member", "aud": "coderhelm-dashboard", "iat": now - 900000, "exp": now - 60})
FORGED = jwt({"sub": "USER#u-probe", "team_id": "TEAM#t-probe", "aud": "coderhelm-dashboard", "iat": now, "exp": now + 3600}, secret="not-the-installs-secret-at-all-0000")
MCP = jwt({"sub": "USER#u-probe", "team_id": "TEAM#t-probe", "aud": "coderhelm-mcp", "iss": URL, "iat": now, "exp": now + 3600})

conn = http.client.HTTPSConnection(HOST, timeout=30)


def call(method, path, headers=None, body=None):
    global conn
    for attempt in range(2):
        try:
            t0 = time.perf_counter()
            conn.request(method, path, body=body, headers=headers or {})
            r = conn.getresponse()
            data = r.read()
            return r.status, data.decode(errors="replace"), (time.perf_counter() - t0) * 1000
        except (http.client.HTTPException, OSError):
            conn.close()
            conn = http.client.HTTPSConnection(HOST, timeout=30)
    raise RuntimeError("no answer")


def cookie(t):
    return {"Cookie": f"theme=dark; __Host-coderhelm_session={t}"}


def gh(body, secret=WEBHOOK):
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


body = b'{"action":"opened","number":7}'
CASES = [
    # (what, method, path, headers, body, want status, reaches backend)
    ("/api, no credential", "GET", "/api/runs", {}, None, 403, False),
    ("/api, session signed by the install", "GET", "/api/runs", cookie(SESSION), None, 200, True),
    ("/api, POST with the session", "POST", "/api/runs/r-1/retry", cookie(SESSION), b"{}", 200, True),
    ("/api, expired session signed by the install (gateway answers 401)", "GET", "/api/runs", cookie(EXPIRED), None, 200, True),
    ("/api, session signed with another secret", "GET", "/api/runs", cookie(FORGED), None, 403, False),
    ("/api, garbage cookie", "GET", "/api/runs", cookie("not-a-token"), None, 403, False),
    ("/api, API key on record", "GET", "/api/runs", {"Authorization": f"Bearer {KEY}"}, None, 200, True),
    ("/api, API key not on record", "GET", "/api/runs", {"Authorization": "Bearer chk_" + "a" * 26 + "_" + "b" * 43}, None, 403, False),
    ("/api, runner-style bearer token signed by the install", "POST", "/api/runner/poll", {"Authorization": f"Bearer {SESSION}"}, b"{}", 200, True),
    ("/api/me, no credential (health check, sign-in page)", "GET", "/api/me", {}, None, 200, True),
    ("/api/me, forged session", "GET", "/api/me", cookie(FORGED), None, 403, False),
    ("public route, no credential", "GET", "/api/runner/install.sh", {}, None, 200, True),
    ("/mcp, no credential (MCP sign-in challenge)", "POST", "/mcp", {"Content-Type": "application/json"}, b"{}", 200, True),
    ("/mcp, MCP token signed by the install", "POST", "/mcp", {"Authorization": f"Bearer {MCP}"}, b"{}", 200, True),
    ("/mcp, forged bearer", "POST", "/mcp", {"Authorization": f"Bearer {FORGED}"}, b"{}", 403, False),
    ("/mcp, API key (never an MCP credential)", "POST", "/mcp", {"Authorization": f"Bearer {KEY}"}, b"{}", 403, False),
    ("GitHub webhook, valid signature", "POST", "/webhooks/github", {"X-Hub-Signature-256": gh(body), "X-GitHub-Event": "issues"}, body, 202, True),
    ("GitHub webhook, well formed but wrong signature (gateway refuses)", "POST", "/webhooks/github", {"X-Hub-Signature-256": gh(body, "wrong"), "X-GitHub-Event": "issues"}, body, 401, True),
    ("GitHub webhook, no signature header", "POST", "/webhooks/github", {"X-GitHub-Event": "issues"}, body, 401, False),
    ("GitHub webhook, malformed signature header", "POST", "/webhooks/github", {"X-Hub-Signature-256": "sha256=nothex", "X-GitHub-Event": "issues"}, body, 403, False),
    ("CI route, no token", "GET", "/webhooks/ci/tests/quarantine", {}, None, 401, False),
    ("CI route, a token GitHub didn't sign", "GET", "/webhooks/ci/tests/quarantine", {"Authorization": f"Bearer {SESSION}"}, None, 401, False),
]


def functional():
    fails = 0
    for what, m, p, h, b, want, reaches in CASES:
        st, text, _ = call(m, p, h, b)
        reached = '"reached":"backend"' in text
        ok = st == want and reached == reaches
        fails += not ok
        print(f"{'ok  ' if ok else 'FAIL'} {st} {'backend' if reached else 'API Gateway'}  {what}" + ("" if ok else f"   (wanted {want}; body {text[:120]})"))
    return fails


def pct(xs, q):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(q * (len(xs) - 1))))]


def latency(n):
    pairs = {
        "no authorizer (GET /api/runner/install.sh)": ("GET", "/api/runner/install.sh", {}),
        "session cookie (GET /api/runs)": ("GET", "/api/runs", cookie(SESSION)),
        "API key, remembered (GET /api/runs)": ("GET", "/api/runs", {"Authorization": f"Bearer {KEY}"}),
    }
    for m, p, h in pairs.values():
        for _ in range(10):
            call(m, p, h)
    out = {k: [] for k in pairs}
    for _ in range(n):
        for k, (m, p, h) in pairs.items():
            st, _, ms = call(m, p, h)
            assert st == 200, (k, st)
            out[k].append(ms)
    base = statistics.median(out[next(iter(pairs))])
    print(f"\nlatency over {n} requests each, interleaved, one kept-alive connection (ms):")
    for k, xs in out.items():
        med = statistics.median(xs)
        print(f"  {k:45s} p50 {med:6.1f}  p90 {pct(xs, .9):6.1f}  p99 {pct(xs, .99):6.1f}  mean {statistics.mean(xs):6.1f}  added p50 {med - base:+5.1f}")


if __name__ == "__main__":
    f = functional()
    if len(sys.argv) > 1:
        latency(int(sys.argv[1]))
    sys.exit(1 if f else 0)
