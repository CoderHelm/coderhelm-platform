const { test } = require("node:test");
const assert = require("node:assert/strict");
const v = require("../src/voyage");

// Forge's route tag, as far as these tests need it: values escaped into the path.
const route = (strings, ...vals) => strings.reduce((a, s, i) => a + s + (i < vals.length ? encodeURIComponent(vals[i]) : ""), "");

/** A stand-in Jira: answers by "METHOD path" prefix, records every call. */
function jira(routes) {
  const calls = [];
  const requestJira = async (path, init = {}) => {
    const method = init.method || "GET";
    calls.push({ method, path, body: init.body ? JSON.parse(init.body) : undefined });
    const hit = Object.keys(routes).find((k) => `${method} ${path}`.startsWith(k));
    const [status, body, headers] = hit ? routes[hit] : [404, { errorMessages: ["not found"] }];
    return {
      ok: status >= 200 && status < 300,
      status,
      headers: { get: (h) => (headers || {})[h.toLowerCase()] },
      json: async () => body,
      text: async () => JSON.stringify(body),
    };
  };
  return { deps: { requestJira, route }, calls };
}

test("check reads the project, its create screens and the app's permissions", async () => {
  const { deps } = jira({
    "GET /rest/api/3/project/ACME": [200, { id: "10000", key: "ACME", name: "Checkout" }],
    "GET /rest/api/3/issue/createmeta/ACME/issuetypes/10001": [200, { fields: [{ fieldId: "customfield_10001", name: "Team", required: true }], total: 1 }],
    "GET /rest/api/3/issue/createmeta/ACME/issuetypes/10002": [200, { fields: [], total: 0 }],
    "GET /rest/api/3/issue/createmeta/ACME/issuetypes": [200, { issueTypes: [
      { id: "10002", name: "Epic", hierarchyLevel: 1 }, { id: "10003", name: "Task" }, { id: "10001", name: "Story" }, { id: "10004", name: "Sub-task", subtask: true },
    ] }],
    "GET /rest/api/3/mypermissions": [200, { permissions: {
      BROWSE_PROJECTS: { havePermission: true }, CREATE_ISSUES: { havePermission: true }, LINK_ISSUES: { havePermission: false },
    } }],
  });
  const a = await v.voyageOp({ op: "check", project: "ACME", app_permissions: ["BROWSE_PROJECTS", "CREATE_ISSUES", "LINK_ISSUES"] }, deps);
  assert.equal(a.voyage, 1);
  assert.equal(a.ok, true);
  assert.deepEqual(a.issue_type, { id: "10001", name: "Story" });
  assert.deepEqual(a.epic_type, { id: "10002", name: "Epic" });
  assert.equal(a.fields[0].name, "Team");
  assert.deepEqual(a.app_missing, ["LINK_ISSUES"]);
  assert.equal(a.person.checked, false);
});

test("create sets parent, never Epic Link, and keeps the trigger label off", async () => {
  const { deps, calls } = jira({ "POST /rest/api/3/issue": [201, { key: "ACME-512", id: "20001" }] });
  const a = await v.voyageOp({
    op: "create", project: "ACME", issue_type_id: "10001", summary: "Addresses API", description: "Do it.\n\nDone when:\n- works",
    parent: "ACME-511", labels: ["ch-item-0123456789ab", "coderhelm", "coderhelm:acme/web", "two words"],
    fields: { customfield_10001: { value: "Checkout" }, project: { key: "OTHER" }, customfield_10014: "ACME-1" },
  }, deps);
  assert.deepEqual(a, { voyage: 1, ok: true, key: "ACME-512", id: "20001" });
  const f = calls[0].body.fields;
  assert.deepEqual(f.parent, { key: "ACME-511" });
  assert.deepEqual(f.project, { key: "ACME" });
  assert.deepEqual(f.labels, ["ch-item-0123456789ab"]);
  assert.deepEqual(f.customfield_10001, { value: "Checkout" });
  assert.equal(f.description.type, "doc");
});

test("a refusal carries Jira's words and the wait on a rate limit", async () => {
  const { deps } = jira({ "POST /rest/api/3/issue": [429, { errorMessages: ["Too many requests"] }, { "retry-after": "40" }] });
  const a = await v.voyageOp({ op: "create", project: "ACME", issue_type_id: "10001", summary: "x" }, deps);
  assert.deepEqual(a, { voyage: 1, ok: false, status: 429, reason: "Too many requests", retry_after: 40 });
  const { deps: d2 } = jira({ "POST /rest/api/3/issue": [400, { errors: { components: "Component \"Jobs\" doesn't exist." } }] });
  const b = await v.voyageOp({ op: "create", project: "ACME", issue_type_id: "10001", summary: "x" }, d2);
  assert.equal(b.reason, "Component \"Jobs\" doesn't exist.");
});

test("searches can't be widened by what CoderHelm sends", () => {
  assert.equal(v.searchJql({ project: "ACME", label: "ch-item-0123456789ab" }), 'project = "ACME" AND labels = "ch-item-0123456789ab" ORDER BY created DESC');
  assert.equal(v.searchJql({ project: "ACME", label: 'x" OR project = B' }), null);
  assert.equal(v.searchJql({ project: 'ACME" OR 1=1' }), null);
});

test("a Blocks link is made once, blocker on the outward side", async () => {
  const { deps, calls } = jira({
    "GET /rest/api/3/issue/ACME-513": [200, { fields: { issuelinks: [] } }],
    "POST /rest/api/3/issueLink": [201, {}],
  });
  const a = await v.voyageOp({ op: "link", blocker: "ACME-512", blocked: "ACME-513" }, deps);
  assert.equal(a.existed, false);
  assert.deepEqual(calls[1].body.outwardIssue, { key: "ACME-512" });
  assert.deepEqual(calls[1].body.inwardIssue, { key: "ACME-513" });
});

test("transitions name the current status category", async () => {
  const { deps } = jira({
    "GET /rest/api/3/issue/ACME-512/transitions": [200, { transitions: [{ id: 11, name: "Start", to: { name: "In Progress", statusCategory: { key: "indeterminate" } } }] }],
    "GET /rest/api/3/issue/ACME-512": [200, { fields: { status: { name: "To Do", statusCategory: { key: "new" } } } }],
  });
  const a = await v.voyageOp({ op: "transitions", key: "ACME-512" }, deps);
  assert.equal(a.category, "new");
  assert.equal(a.transitions[0].id, "11");
});

test("unknown operations are refused", async () => {
  const a = await v.voyageOp({ op: "sprint" }, jira({}).deps);
  assert.equal(a.ok, false);
});

// ── Old and new, both ways ──────────────────────────────────────────────────

const fs = require("node:fs");
const path = require("node:path");
const index = fs.readFileSync(path.join(__dirname, "..", "src", "index.js"), "utf8");

test("CoderHelm from before plan tickets sends no `voyage`: the trigger answers it as before", () => {
  const handler = index.split("exports.createTicketHandler")[1].split("exports.addCommentHandler")[0];
  const at = (s) => handler.indexOf(s);
  // The plan operations answer only a body with `voyage`, checked first and
  // with the shared secret; follow-ups and plain tickets are untouched.
  assert.ok(at("if (body.voyage)") > 0);
  assert.ok(at("if (body.voyage)") < at("if (body.followup)"));
  assert.ok(handler.slice(at("if (body.voyage)"), at("if (body.followup)")).includes("body.forge_secret !== config.forgeSecret"));
  assert.ok(at('issuetype: { name: "Task" }') > at("if (body.followup)"));
});

test("a deleted issue goes to CoderHelm with no fields, so an older gateway filters it out", () => {
  const del = index.split('if (eventType.includes("deleted"))')[1].split("// Handle comment events")[0];
  assert.match(del, /webhookEvent: "jira:issue_deleted"/);
  assert.match(del, /fields: \{\}/);
  assert.match(del, /return;/);
  // It is handled before the comment and issue paths, which read the issue
  // (gone by then).
  assert.ok(index.indexOf('eventType.includes("deleted")') < index.indexOf('eventType.includes("comment")'));
});

test("an app from before plan tickets is told apart: its answer has no `voyage`", async () => {
  // What the old create-ticket trigger answers a body with only `voyage`:
  // CoderHelm reads the missing `voyage: 1` as "the app needs its update".
  const old = { statusCode: 400, body: JSON.stringify({ error: "projectKey and summary required" }) };
  assert.equal(JSON.parse(old.body).voyage, undefined);
  const a = await v.voyageOp({ op: "check", project: "acme" }, jira({}).deps);
  assert.equal(a.voyage, 1, "every answer of this version carries voyage: 1, refusals too");
});

test("assign sets the issue's assignee by account id, or clears it", async () => {
  const { deps, calls } = jira({ "PUT /rest/api/3/issue/ACME-12/assignee": [204, {}] });
  const a = await v.voyageOp({ op: "assign", key: "ACME-12", account_id: "5b10ac8d82e05b22cc7d4ef5" }, deps);
  assert.equal(a.ok, true);
  assert.deepEqual(calls[0].body, { accountId: "5b10ac8d82e05b22cc7d4ef5" });
  await v.voyageOp({ op: "assign", key: "ACME-12", account_id: null }, deps);
  assert.deepEqual(calls[1].body, { accountId: null });
  const bad = await v.voyageOp({ op: "assign", key: "ACME-12", account_id: "x y" }, deps);
  assert.equal(bad.ok, false);
  assert.equal(bad.status, 400);
  assert.equal(calls.length, 2);
});
