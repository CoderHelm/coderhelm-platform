// The Jira app is Jira-only: no Confluence scope, module or call. Confluence
// goes through the Atlassian connection in CoderHelm, so a release of this
// app never asks an admin for access to a second Atlassian product.

const test = require("node:test");
const assert = require("node:assert");
const fs = require("node:fs");
const path = require("node:path");

const root = path.join(__dirname, "..");
const manifest = fs.readFileSync(path.join(root, "manifest.yml"), "utf8");

test("the manifest asks for no Confluence scope", () => {
  assert.doesNotMatch(manifest, /confluence/i);
  const scopes = manifest.split("scopes:")[1].split("external:")[0];
  assert.deepStrictEqual(
    scopes.split("\n").map((l) => l.trim()).filter((l) => l.startsWith("- ")).map((l) => l.slice(2)),
    ["read:jira-work", "write:jira-work", "storage:app", "read:attachment:jira"],
  );
});

test("no source file calls Confluence", () => {
  for (const f of fs.readdirSync(path.join(root, "src"))) {
    if (!f.endsWith(".js")) continue;
    assert.doesNotMatch(fs.readFileSync(path.join(root, "src", f), "utf8"), /requestConfluence/, f);
  }
});

test("Link my CoderHelm account is an issue action that adds no scope or web trigger", () => {
  assert.match(manifest, /jira:issueAction:\n\s+- key: coderhelm-link-account\n\s+title: Link my CoderHelm account/);
  assert.match(manifest, /handler: link-resolver\.handler/);
  // A new web trigger or scope would make a major version every site admin
  // must accept; linking needs neither (it posts to the gateway the app
  // already reaches).
  const triggers = manifest.split("webtrigger:")[1].split("jira:issueAction:")[0];
  assert.equal((triggers.match(/- key:/g) || []).length, 5);
});

test("the plan tickets release adds only the deleted-issue event: no scope, egress or web trigger", () => {
  const trigger = manifest.split("- key: coderhelm-jira-trigger")[1].split("- key:")[0];
  assert.deepStrictEqual(
    trigger.split("\n").map((l) => l.trim()).filter((l) => l.startsWith("- avi:")).map((l) => l.slice(2)),
    ["avi:jira:created:issue", "avi:jira:assigned:issue", "avi:jira:updated:issue", "avi:jira:commented:issue", "avi:jira:deleted:issue"],
  );
  const external = manifest.split("external:")[1].split("app:")[0];
  assert.deepStrictEqual(
    external.split("\n").map((l) => l.trim()).filter((l) => l.startsWith("- ")),
    ["- https://api.coderhelm.com"],
  );
  assert.doesNotMatch(manifest, /jira-software|write:sprint/);
});
