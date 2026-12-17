// node --test scripts/rust-inputs.test.mjs
// The Rust inputs digest on throwaway repositories: what changes it, what
// doesn't, and what it refuses to vouch for ("unknown").
import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const SCRIPT = path.join(path.dirname(fileURLToPath(import.meta.url)), "rust-inputs.mjs");

function repo(files) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "rust-inputs-"));
  const g = (...a) => execFileSync("git", a, { cwd: dir, encoding: "utf8" });
  g("init", "-q");
  g("config", "user.email", "ci@example.com");
  g("config", "user.name", "ci");
  g("config", "commit.gpgsign", "false");
  const base = {
    "scripts/rust-build.sh": "cargo zigbuild\n",
    ".github/actions/lambda-toolchain/action.yml": "name: Lambda build toolchain\n",
    ".github/workflows/deploy.yml": "name: Deploy\n",
    "services/Cargo.toml": "[workspace]\n",
    "services/worker/src/main.rs": "fn main() {}\n",
    "docs/readme.md": "hello\n",
    "selfhost/versions.json": '{"dashboardRef":"a"}\n',
  };
  const write = (fs_) => {
    for (const [p, body] of Object.entries(fs_)) {
      if (body === null) {
        fs.rmSync(path.join(dir, p), { force: true });
        continue;
      }
      fs.mkdirSync(path.dirname(path.join(dir, p)), { recursive: true });
      fs.writeFileSync(path.join(dir, p), body);
    }
    g("add", "-A");
    g("commit", "-q", "--allow-empty", "-m", "c");
    return execFileSync("node", [SCRIPT], { cwd: dir, encoding: "utf8" }).trim();
  };
  const first = write({ ...base, ...files });
  return { first, change: write };
}

test("a pin or docs change keeps the digest; a source change moves it", () => {
  const r = repo({});
  assert.match(r.first, /^[0-9a-f]{64}$/);
  assert.equal(r.change({ "selfhost/versions.json": '{"dashboardRef":"b"}\n', "docs/readme.md": "x\n" }), r.first);
  assert.notEqual(r.change({ "services/worker/src/main.rs": "fn main() { }\n" }), r.first);
});

test("the build command and the toolchain are inputs; the workflows that run them are not", () => {
  const r = repo({});
  const a = r.change({ "scripts/rust-build.sh": "cargo zigbuild --release\n" });
  assert.notEqual(a, r.first);
  const b = r.change({ ".github/actions/lambda-toolchain/action.yml": "name: Lambda build toolchain 2\n" });
  assert.notEqual(b, a);
  assert.equal(r.change({ ".github/workflows/deploy.yml": "name: Deploy 2\n" }), b);
});

test("a file a source includes from outside services/ is an input", () => {
  const r = repo({
    "services/worker/src/lib.rs": 'const P: &str = include_str!("../../../lambda/prices.json");\n',
    "lambda/prices.json": "{}\n",
  });
  assert.match(r.first, /^[0-9a-f]{64}$/);
  assert.notEqual(r.change({ "lambda/prices.json": "{\"a\":1}\n" }), r.first);
});

test("what a build script embeds from outside services/ is an input, the whole folder", () => {
  const r = repo({
    "services/worker/build.rs":
      'fn main() { let d = root.join("../../vendor/floorplan"); out.push_str(&format!("include_bytes!({:?})", p)); }\n',
    "vendor/floorplan/VERSION": "1\n",
    "vendor/floorplan/lib/a.js": "a\n",
  });
  assert.match(r.first, /^[0-9a-f]{64}$/);
  assert.notEqual(r.change({ "vendor/floorplan/lib/a.js": "b\n" }), r.first);
});

test("a build script path it can't follow is unknown", () => {
  assert.equal(repo({ "services/worker/build.rs": 'fn main() { root.join("..").join("..").join("vendor"); }\n' }).first, "unknown");
  assert.equal(repo({ "services/worker/build.rs": 'fn main() { PathBuf::from("/opt/vendor"); }\n' }).first, "unknown");
  assert.equal(repo({ "services/worker/build.rs": 'fn main() { root.join("../../vendor/missing"); }\n' }).first, "unknown");
});

test("a concat! fixture inside services/ is followed; one that can climb out is not", () => {
  const ok = {
    "services/common/src/t/mod.rs":
      'macro_rules! f { ($n:literal) => { include_str!(concat!("../fixtures/", $n, ".json")) }; }\nfn a() { f!("one"); }\n',
    "services/common/src/fixtures/one.json": "{}\n",
  };
  assert.match(repo(ok).first, /^[0-9a-f]{64}$/);
  assert.equal(
    repo({ ...ok, "services/common/src/t/mod.rs": ok["services/common/src/t/mod.rs"] + 'fn b() { f!("../../../../docs/readme"); }\n' }).first,
    "unknown",
  );
  assert.equal(
    repo({ "services/common/src/t/mod.rs": 'const X: &str = include_str!(concat!("../../../../docs/", "readme.md"));\n' }).first,
    "unknown",
  );
});

test("an include built from something else is unknown", () => {
  assert.equal(repo({ "services/worker/src/lib.rs": "const X: &str = include_str!(env!(\"F\"));\n" }).first, "unknown");
});
