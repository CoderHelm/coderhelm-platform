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

test("unlink deletes only the Blocks link from the blocker, by its id", async () => {
  const { deps, calls } = jira({
    "GET /rest/api/3/issue/ACME-513": [200, { fields: { issuelinks: [
      { id: "10077", type: { name: "Relates" }, inwardIssue: { key: "ACME-512" } },
      { id: "10078", type: { name: "Blocks" }, inwardIssue: { key: "ACME-512" } },
    ] } }],
    "DELETE /rest/api/3/issueLink/10078": [204, {}],
  });
  const a = await v.voyageOp({ op: "unlink", blocker: "ACME-512", blocked: "ACME-513" }, deps);
  assert.equal(a.ok, true);
  assert.equal(a.existed, true);
  assert.equal(calls[1].method, "DELETE");
});

test("unlink with no such link deletes nothing", async () => {
  const { deps, calls } = jira({
    "GET /rest/api/3/issue/ACME-513": [200, { fields: { issuelinks: [] } }],
  });
  const a = await v.voyageOp({ op: "unlink", blocker: "ACME-512", blocked: "ACME-513" }, deps);
  assert.equal(a.existed, false);
  assert.equal(calls.length, 1);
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

// ── Epic sync ────────────────────────────────────────────────────────────────

const FIELDS = [
  { id: "customfield_10019", name: "Rank" },
  { id: "customfield_10016", name: "Story point estimate", schema: { custom: "com.pyxis.greenhopper.jira:jsw-story-points" } },
];

test("epic reads the epic and its project, and refuses an issue that isn't one", async () => {
  const { deps } = jira({
    "GET /rest/api/3/issue/ACME-511": [200, { fields: { summary: "Saved addresses", status: { name: "In Progress", statusCategory: { key: "indeterminate" } },
      issuetype: { name: "Epic", hierarchyLevel: 1 }, project: { key: "ACME" } } }],
    "GET /rest/api/3/issue/ACME-512": [200, { fields: { summary: "API", issuetype: { name: "Story", hierarchyLevel: 0 }, project: { key: "ACME" } } }],
    "GET /rest/api/3/project/ACME": [200, { key: "ACME", style: "classic", archived: false }],
  });
  const a = await v.voyageOp({ op: "epic", key: "ACME-511" }, deps);
  assert.deepEqual(a.epic, { key: "ACME-511", summary: "Saved addresses", status: "In Progress", category: "indeterminate",
    project: { key: "ACME", style: "classic", archived: false } });
  const b = await v.voyageOp({ op: "epic", key: "ACME-512" }, deps);
  assert.equal(b.ok, false);
  assert.match(b.reason, /ACME-512 is a Story, not an epic/);
  assert.equal((await v.voyageOp({ op: "epic", key: "nope" }, deps)).status, 400);
});

test("children are read by rank a page at a time, sub-tasks left out, with points and blocks links", async () => {
  const { deps, calls } = jira({
    "GET /rest/api/3/field": [200, FIELDS],
    "POST /rest/api/3/search/jql": [200, { nextPageToken: "tok-2", isLast: false, issues: [
      { key: "ACME-512", fields: { summary: "API", description: { type: "doc", content: [] }, status: { name: "To Do", statusCategory: { key: "new" } },
        resolution: null, assignee: { displayName: "Sam Lee", accountId: "acct-sam-0001" }, issuetype: { name: "Story", hierarchyLevel: 0 },
        parent: { key: "ACME-511" }, customfield_10019: "0|i0001:", customfield_10016: 3,
        issuelinks: [{ type: { name: "Blocks" }, inwardIssue: { key: "ACME-510" } }, { type: { name: "Relates" }, inwardIssue: { key: "ACME-9" } }] } },
      { key: "ACME-540", fields: { summary: "Copy", issuetype: { name: "Sub-task", subtask: true }, parent: { key: "ACME-511" } } },
    ] }],
  });
  const a = await v.voyageOp({ op: "children", key: "ACME-511", page: "tok-1" }, deps);
  assert.equal(a.ok, true);
  assert.equal(a.next, "tok-2");
  assert.equal(a.issues.length, 1);
  const c = a.issues[0];
  assert.equal(c.rank, "0|i0001:");
  assert.equal(c.points, 3);
  assert.deepEqual(c.blocked_by, ["ACME-510"]);
  assert.deepEqual(c.assignee, { displayName: "Sam Lee", accountId: "acct-sam-0001" });
  assert.equal(c.parent, "ACME-511");
  const search = calls.find((x) => x.path.startsWith("/rest/api/3/search/jql")).body;
  assert.equal(search.jql, "parent = ACME-511 ORDER BY Rank ASC");
  assert.equal(search.nextPageToken, "tok-1");
  assert.ok(search.fields.includes("customfield_10019") && search.fields.includes("customfield_10016"));
});

test("children fall back to Epic Link where the site refuses parent, and say when there are no more", async () => {
  let n = 0;
  const route2 = (strings, ...vals) => strings.reduce((a, s, i) => a + s + (i < vals.length ? encodeURIComponent(vals[i]) : ""), "");
  const jqls = [];
  const requestJira = async (path, init = {}) => {
    if (path.startsWith("/rest/api/3/field")) return { ok: true, status: 200, json: async () => [] };
    const body = JSON.parse(init.body);
    jqls.push(body.jql);
    n += 1;
    if (n === 1) return { ok: false, status: 400, json: async () => ({}), text: async () => '{"errorMessages":["Field \'parent\' does not support searching"]}' };
    return { ok: true, status: 200, json: async () => ({ isLast: true, issues: [] }) };
  };
  const a = await v.voyageOp({ op: "children", key: "ACME-511" }, { requestJira, route: route2 });
  assert.equal(a.ok, true);
  assert.equal(a.next, null);
  assert.deepEqual(jqls, ["parent = ACME-511 ORDER BY created ASC", '"Epic Link" = ACME-511 ORDER BY created ASC']);
});

test("issues says where each one went, or that Jira won't show it", async () => {
  const { deps } = jira({
    "GET /rest/api/3/issue/ACME-512": [200, { fields: { parent: { key: "ACME-600" }, issuetype: { name: "Story", hierarchyLevel: 0 } } }],
    "GET /rest/api/3/issue/ACME-513": [404, { errorMessages: ["Issue does not exist"] }],
    "GET /rest/api/3/issue/ACME-514": [403, { errorMessages: ["You do not have permission"] }],
  });
  const a = await v.voyageOp({ op: "issues", keys: ["ACME-512", "ACME-513", "ACME-514", "bad"] }, deps);
  assert.deepEqual(a.issues, [
    { key: "ACME-512", found: true, status: 200, parent: "ACME-600", issue_type: "Story", hierarchy: 0 },
    { key: "ACME-513", found: false, status: 404 },
    { key: "ACME-514", found: false, status: 403 },
  ]);
});

test("edit writes a summary and description without notifying, and passes Jira's refusal on", async () => {
  const { deps, calls } = jira({ "PUT /rest/api/3/issue/ACME-512": [204, {}] });
  const a = await v.voyageOp({ op: "edit", key: "ACME-512", summary: "  Addresses API  ", description: "Do it." }, deps);
  assert.equal(a.ok, true);
  assert.equal(calls[0].path, "/rest/api/3/issue/ACME-512?notifyUsers=false");
  assert.equal(calls[0].body.fields.summary, "Addresses API");
  assert.equal(calls[0].body.fields.description.type, "doc");
  const { deps: d2 } = jira({ "PUT /rest/api/3/issue/ACME-512": [400, { errors: { summary: "Field 'summary' cannot be set. It is not on the appropriate screen, or unknown." } }] });
  const b = await v.voyageOp({ op: "edit", key: "ACME-512", summary: "x" }, d2);
  assert.equal(b.ok, false);
  assert.match(b.reason, /not on the appropriate screen/);
});

test("comment posts the text as a document", async () => {
  const { deps, calls } = jira({ "POST /rest/api/3/issue/ACME-512/comment": [201, { id: "1" }] });
  assert.equal((await v.voyageOp({ op: "comment", key: "ACME-512", text: "CoderHelm merged it." }, deps)).ok, true);
  assert.equal(calls[0].body.body.type, "doc");
  assert.equal((await v.voyageOp({ op: "comment", key: "ACME-512", text: "" }, deps)).status, 400);
});

test("transitions carry their screen's fields and a transition can set a resolution", async () => {
  const { deps, calls } = jira({
    "GET /rest/api/3/issue/ACME-512?fields=status": [200, { fields: { status: { name: "In Review", statusCategory: { key: "indeterminate" } } } }],
    "GET /rest/api/3/issue/ACME-512/transitions": [200, { transitions: [{ id: "31", name: "Done", to: { name: "Done", statusCategory: { key: "done" } },
      fields: { resolution: { required: true, allowedValues: [{ name: "Done" }, { name: "Won't Do" }] } } }] }],
    "POST /rest/api/3/issue/ACME-512/transitions": [204, {}],
  });
  const a = await v.voyageOp({ op: "transitions", key: "ACME-512" }, deps);
  assert.ok(calls[1].path.endsWith("?expand=transitions.fields"));
  assert.deepEqual(a.transitions[0].fields.resolution, { required: true, hasDefaultValue: false, allowedValues: [{ name: "Done" }, { name: "Won't Do" }] });
  await v.voyageOp({ op: "transition", key: "ACME-512", id: "31", resolution: "Done" }, deps);
  assert.deepEqual(calls[2].body, { transition: { id: "31" }, fields: { resolution: { name: "Done" } } });
});

test("epics lists the open epics of the team's projects, a page at a time, oldest first", async () => {
  const { deps, calls } = jira({
    "POST /rest/api/3/search/jql": [200, { issues: [
      { key: "ACME-511", fields: { summary: "Saved addresses", status: { name: "In Progress", statusCategory: { key: "indeterminate" } }, issuetype: { name: "Epic", hierarchyLevel: 1 }, project: { key: "ACME" } } },
      { key: "ACME-512", fields: { summary: "Not an epic", status: { name: "To Do", statusCategory: { key: "new" } }, issuetype: { name: "Story", hierarchyLevel: 0 }, project: { key: "ACME" } } },
    ], nextPageToken: "abc=", isLast: false }],
  });
  const a = await v.voyageOp({ op: "epics", projects: ["acme", "OPS", "bad key", "ACME"], page: "tok" }, deps);
  assert.equal(a.ok, true);
  assert.deepEqual(a.epics, [{ key: "ACME-511", summary: "Saved addresses", status: "In Progress", category: "indeterminate", project: "ACME", hierarchy: 1 }]);
  assert.equal(a.next, "abc=");
  assert.equal(calls[0].body.jql, 'project in ("ACME","OPS") AND issuetype = Epic AND statusCategory != Done ORDER BY created ASC');
  assert.equal(calls[0].body.nextPageToken, "tok");
  assert.deepEqual(calls[0].body.fields, ["summary", "status", "issuetype", "project"]);
});

test("epics says when there are no more, refuses no project, and passes Jira's refusal on", async () => {
  const { deps } = jira({ "POST /rest/api/3/search/jql": [200, { issues: [], isLast: true }] });
  const a = await v.voyageOp({ op: "epics", projects: ["ACME"] }, deps);
  assert.deepEqual(a, { voyage: 1, ok: true, epics: [], next: null });
  assert.equal((await v.voyageOp({ op: "epics", projects: ["not a key"] }, deps)).status, 400);
  const { deps: d2 } = jira({ "POST /rest/api/3/search/jql": [429, { errorMessages: ["Rate limited"] }, { "retry-after": "30" }] });
  const b = await v.voyageOp({ op: "epics", projects: ["ACME"] }, d2);
  assert.equal(b.ok, false);
  assert.equal(b.status, 429);
  assert.equal(b.retry_after, 30);
});

test("the app calls no Jira endpoint that needs a scope it doesn't have (Forge's lint stops the release)", () => {
  const fs = require("node:fs");
  const path = require("node:path");
  const dir = path.join(__dirname, "..", "src");
  // Endpoints that need read:jira-user, which the manifest doesn't ask for.
  const needUser = ["/rest/api/3/user/permission/search", "/rest/api/3/user/search", "/rest/api/3/user/assignable/search"];
  for (const f of fs.readdirSync(dir).filter((n) => n.endsWith(".js"))) {
    const code = fs.readFileSync(path.join(dir, f), "utf8");
    for (const e of needUser) assert.ok(!code.includes(e), `${f} calls ${e}`);
  }
});

test("check says the person's own permissions aren't read, and why", async () => {
  const { deps, calls } = jira({
    "GET /rest/api/3/project/ACME": [200, { id: "10000", key: "ACME", name: "Checkout" }],
    "GET /rest/api/3/issue/createmeta/ACME/issuetypes/10001": [200, { fields: [], total: 0 }],
    "GET /rest/api/3/issue/createmeta/ACME/issuetypes": [200, { issueTypes: [{ id: "10001", name: "Story" }] }],
    "GET /rest/api/3/mypermissions": [200, { permissions: {} }],
  });
  const a = await v.voyageOp({ op: "check", project: "ACME", account_id: "557058:a1b2c3d4", person_permissions: ["CREATE_ISSUES"] }, deps);
  assert.deepEqual(a.person, { checked: false, why: "Jira doesn't let the app read other people's permissions." });
  assert.ok(calls.every((c) => !c.path.includes("/user/")));
});
