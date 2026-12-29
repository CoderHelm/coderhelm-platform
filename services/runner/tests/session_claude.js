#!/usr/bin/env node
// A stand-in for `claude` in the tests of a whole round (src/run_rounds.rs).
// `steps.json` beside it says what the session does: `install` runs
// `npm install` in the copy, `ask` calls `run_setup` that many times, `in`
// names the folders it changes something in (else the one it is in), `locked`
// the one where a git command left its lock, `ends` is how the session ends when
// that isn't well.
// What it saw goes to `did.json`.
const fs = require("fs");
const net = require("net");
const path = require("path");
const readline = require("readline");
const { spawnSync } = require("child_process");

const args = process.argv.slice(2);
if (args[0] === "--version") {
  console.log("2.1.352 (Claude Code)");
  process.exit(0);
}
const beside = (f) => path.join(__dirname, f);
const steps = JSON.parse(fs.readFileSync(beside("steps.json"), "utf8"));
const packages = () =>
  Object.fromEntries(
    ["larkspur-dates", "larkspur-money", "larkspur-private"].map((n) => {
      try {
        return [n, require(path.resolve("node_modules", n))];
      } catch {
        return [n, null];
      }
    }),
  );
// Where npm keeps its downloads: there already, and open to the sandbox.
const settings = JSON.parse(fs.readFileSync(args[args.indexOf("--settings") + 1], "utf8"));
const caches = path.dirname(process.env.npm_config_cache || "/");
const did = {
  before: packages(),
  said: [],
  cache: {
    there: caches !== "/" && fs.existsSync(caches),
    open: (settings.sandbox.filesystem.allowWrite || []).includes(caches),
  },
};

async function bridge() {
  const file = args[args.indexOf("--mcp-config") + 1];
  const own = JSON.parse(fs.readFileSync(file, "utf8")).mcpServers.coderhelm.args;
  const value = (k) => own[own.indexOf(k) + 1];
  const socket = net.connect(value("--socket"));
  socket.write(value("--nonce") + "\n");
  const lines = readline.createInterface({ input: socket })[Symbol.asyncIterator]();
  let id = 0;
  const call = async (method, params) => {
    id += 1;
    socket.write(JSON.stringify({ jsonrpc: "2.0", id, method, params }) + "\n");
    return JSON.parse((await lines.next()).value).result;
  };
  did.tools = (await call("tools/list", {})).tools.map((t) => t.name);
  for (let i = 0; i < (steps.ask || 0); i += 1) {
    const r = await call("tools/call", { name: "run_setup", arguments: {} });
    did.said.push({ text: r.content[0].text, error: r.isError });
  }
  socket.end();
}

async function main() {
  const input = readline.createInterface({ input: process.stdin });
  did.prompt = (await input[Symbol.asyncIterator]().next()).value;
  if (steps.install) {
    // The registry tells the session's requests apart by this name.
    const env = { ...process.env, IN_SESSION: "1", npm_config_user_agent: "in-session" };
    const r = spawnSync("npm", ["install"], { encoding: "utf8", env });
    did.install = { code: r.status, text: r.stdout + r.stderr };
  }
  await bridge();
  did.after = packages();
  for (const at of steps.in || ["."]) fs.writeFileSync(path.join(at, "change.txt"), "changed\n");
  if (steps.locked) {
    const own = fs.readFileSync(path.join(steps.locked, ".git"), "utf8").trim().slice(8);
    fs.writeFileSync(path.join(own, "index.lock"), "");
  }
  fs.writeFileSync(beside("did.json"), JSON.stringify(did));
  const session_id = "5d1c7a8e-0000-4000-8000-000000000412";
  const out = [
    { type: "system", subtype: "init", session_id, model: "claude", tools: [], mcp_servers: [] },
    { type: "result", subtype: steps.ends || "success", is_error: Boolean(steps.ends), num_turns: 1, result: "Done.", session_id },
  ];
  fs.writeSync(1, out.map((l) => JSON.stringify(l) + "\n").join(""));
  process.exit(0);
}
main();
