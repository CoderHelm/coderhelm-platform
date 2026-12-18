#!/usr/bin/env node
// Prints one sha256 for everything the Rust Lambdas (gateway, worker) are
// built from at a commit: every file under services/ (sources, Cargo.toml,
// Cargo.lock, rust-toolchain.toml), every file outside it that the code pulls
// in with include_str!/include_bytes! or that a build script reads and embeds
// (worker/build.rs: vendor/floorplan), scripts/rust-build.sh (the build
// command) and .github/actions/lambda-toolchain/action.yml (its toolchain,
// the one CI's merge-queue build, the deploy and the release all set up).
// Two commits with the same digest build the same Lambdas, so the deploy
// takes the merge queue's build (or an earlier deploy's) and the release
// takes the same build (.github/workflows/ci.yml, deploy.yml, release.yml).
//
// Reads git objects only (not the working tree). Anything it can't follow
// (an include whose path is built at compile time outside services/, a path
// a build script builds from ".." alone or an absolute path, a file named
// that doesn't exist) makes the digest "unknown": callers then build.
// scripts/rust-inputs.test.mjs holds the cases.
//
//   node scripts/rust-inputs.mjs [commit]      # default HEAD
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import path from "node:path";

const commit = process.argv[2] || "HEAD";
const git = (args, input) =>
  execFileSync("git", args, { input, maxBuffer: 1 << 28, encoding: input === undefined ? "utf8" : "buffer" });

// mode type sha<TAB>path, for every file under services/ at the commit.
const tree = git(["ls-tree", "-r", "--full-tree", commit, "--", "services"])
  .split("\n")
  .filter(Boolean)
  .map((l) => {
    const [meta, p] = l.split("\t");
    const [mode, type, sha] = meta.split(" ");
    return { mode, type, sha, path: p };
  });
if (!tree.length) {
  console.log("unknown");
  process.exit(0);
}

// Read every .rs blob in one git process.
const rs = tree.filter((e) => e.type === "blob" && e.path.endsWith(".rs"));
const batch = git(["cat-file", "--batch"], Buffer.from(rs.map((e) => e.sha).join("\n") + "\n"));
const texts = [];
let at = 0;
for (let i = 0; i < rs.length; i++) {
  const nl = batch.indexOf(10, at);
  const size = Number(batch.subarray(at, nl).toString().split(" ")[2]);
  texts.push(batch.subarray(nl + 1, nl + 1 + size).toString("utf8"));
  at = nl + 1 + size + 1;
}

// How they're built: the build command, and the toolchain every builder
// sets up for it (Rust, zig, cargo-zigbuild).
const BUILD_FILES = ["scripts/rust-build.sh", ".github/actions/lambda-toolchain/action.yml"];

const unknown = () => {
  console.log("unknown");
  process.exit(0);
};
const LITERAL = /"((?:[^"\\]|\\.)*)"/g;
const inServices = (p) => p.startsWith("services/");
const escapes = (p) => p === ".." || p.startsWith("../");

// include_str!/include_bytes! in the crates' sources. A plain literal path is
// read as written. concat!("<dir>/", $arg, ...) (a macro building a fixture
// name) is read only when <dir> stays under services/, which is hashed
// whole, and no other string in the file climbs out with "..": its
// arguments come from that file's literals.
const INCLUDE = /include_(?:str|bytes)!\s*\(\s*(concat!\s*\()?([^)]*)\)/g;
const outside = new Set();
for (let i = 0; i < rs.length; i++) {
  const file = rs[i].path;
  const dir = path.posix.dirname(file);
  // A build script's include_bytes!({:?}) is text it writes, not an include:
  // what build scripts read is handled below.
  if (path.posix.basename(file) === "build.rs") continue;
  for (const m of texts[i].matchAll(INCLUDE)) {
    if (m[1]) {
      const pieces = m[2].split(",").map((x) => x.trim()).filter(Boolean);
      const first = /^"([^"\\]+)"$/.exec(pieces[0] || "");
      if (!first || !pieces.slice(1).every((x) => /^\$[A-Za-z_][A-Za-z0-9_]*$/.test(x) || /^"[^"\\.]*(\.[^"\\./][^"\\]*)?"$/.test(x))) unknown();
      const p = path.posix.normalize(path.posix.join(dir, first[1]));
      if (!inServices(p)) unknown();
      const rest = texts[i].replace(INCLUDE, "");
      for (const l of rest.matchAll(LITERAL)) if (l[1].includes("..")) unknown();
      continue;
    }
    const lit = /^\s*"([^"\\]+)"\s*,?\s*$/.exec(m[2]);
    if (!lit) unknown();
    const p = path.posix.normalize(path.posix.join(dir, lit[1]));
    if (escapes(p)) unknown();
    if (!inServices(p)) outside.add(p);
  }
}

// Build scripts (services/*/build.rs) read files at build time and embed
// them (worker/build.rs: vendor/floorplan, whole). Every string in one that
// names a path climbing out of its crate is resolved, and whatever it names
// outside services/, a file or a folder, is hashed whole. A string that is
// only ".." segments or an absolute path can't be followed: the digest is
// then unknown.
for (let i = 0; i < rs.length; i++) {
  if (path.posix.basename(rs[i].path) !== "build.rs") continue;
  const crate = path.posix.dirname(rs[i].path);
  for (const l of texts[i].matchAll(LITERAL)) {
    const v = l[1];
    if (/^(\.\.\/?)+$/.test(v) || /^\/[A-Za-z0-9_.-]/.test(v)) unknown();
    if (!v.startsWith("../")) continue;
    const p = path.posix.normalize(path.posix.join(crate, v));
    if (escapes(p)) unknown();
    if (!inServices(p)) outside.add(p);
  }
}

// Every file under each outside path (a file lists itself). A path that
// doesn't exist at the commit makes the digest unknown.
const extra = [];
const seen = new Set(tree.map((e) => e.path));
for (const p of [...outside, ...BUILD_FILES].sort()) {
  const lines = git(["ls-tree", "-r", "--full-tree", commit, "--", p]).split("\n").filter(Boolean);
  if (!lines.length) unknown();
  for (const line of lines) {
    const [meta, file] = line.split("\t");
    if (seen.has(file)) continue;
    seen.add(file);
    const [mode, type, sha] = meta.split(" ");
    extra.push({ mode, type, sha, path: file });
  }
}

const h = createHash("sha256");
h.update("coderhelm-rust-inputs v3\n");
for (const e of [...tree, ...extra].sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0))) {
  h.update(`${e.mode} ${e.type} ${e.sha}\t${e.path}\n`);
}
console.log(h.digest("hex"));
