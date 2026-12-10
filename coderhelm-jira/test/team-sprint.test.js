// Navigator reads a team's whole sprint or board and writes "Blocks" links through
// the app's one existing issues trigger: no new web trigger and no new scope,
// so this is a minor version every site receives by itself. Everything here is
// invented (ACME).

const { test } = require("node:test");
const assert = require("node:assert/strict");
const Module = require("node:module");

const {
  projectKeys,
  teamSprintJql,
  paceJql,
  paceOf,
  blockLinksOf,
  statusSinceOf,
  teamIssueOf,
  teamFields,
  linkRequest,
  existingBlockLink,
  MAX_TEAM_PAGES,
  TEAM_PAGE_SIZE,
} = require("../src/issues");

// ── Pure helpers ─────────────────────────────────────────────────────────────

test("project keys are keys, once each, so they can't end the JQL string", () => {
  assert.deepEqual(projectKeys(["ACME", "ACME", "web", 'X" OR 1=1', "SHOP_2"]), ["ACME", "SHOP_2"]);
  assert.deepEqual(projectKeys(null), []);
  assert.equal(projectKeys(Array.from({ length: 40 }, (_, i) => `P${i}`)).length, 20);
});

test("the sprint JQL names the projects and the open sprint; a board has no sprint clause", () => {
  assert.equal(
    teamSprintJql(["ACME", "SHOP"], "scrum", null),
    'project in ("ACME", "SHOP") AND sprint in openSprints() AND statusCategory != Done ORDER BY rank ASC',
  );
  assert.equal(
    teamSprintJql(["ACME"], "scrum", "active"),
    'project in ("ACME") AND sprint in openSprints() AND statusCategory != Done ORDER BY rank ASC',
  );
  assert.equal(teamSprintJql(["ACME"], "scrum", 41), 'project in ("ACME") AND sprint = 41 ORDER BY rank ASC');
  assert.equal(teamSprintJql(["ACME"], "scrum", "41 OR project = SECRET"), null);
  assert.equal(teamSprintJql(["ACME"], "kanban", null), 'project in ("ACME") AND statusCategory != Done ORDER BY rank ASC');
  assert.equal(teamSprintJql([], "scrum", null), null);
  assert.doesNotMatch(teamSprintJql(["ACME"], "scrum", null), /currentUser/);
});

test("Blocks links are read both ways and other link types are ignored", () => {
  const raw = {
    fields: {
      issuelinks: [
        { type: { name: "Blocks" }, outwardIssue: { key: "ACME-3" } },
        { type: { name: "Blocks" }, inwardIssue: { key: "ACME-1" } },
        { type: { name: "Relates" }, outwardIssue: { key: "ACME-9" } },
        { type: { name: "Blocks" }, outwardIssue: { key: "ACME-3" } },
      ],
    },
  };
  assert.deepEqual(blockLinksOf(raw), { blocks: ["ACME-3"], blocked_by: ["ACME-1"] });
  assert.deepEqual(blockLinksOf({}), { blocks: [], blocked_by: [] });
});

test("the time an issue entered its status is the newest status change", () => {
  const raw = {
    changelog: {
      histories: [
        { created: "2026-12-01T09:00:00.000+0000", items: [{ field: "status" }] },
        { created: "2026-12-03T09:00:00.000+0000", items: [{ field: "assignee" }] },
        { created: "2026-12-02T09:00:00.000+0000", items: [{ field: "status" }] },
      ],
    },
  };
  assert.equal(statusSinceOf(raw), "2026-12-02T09:00:00.000+0000");
  assert.equal(statusSinceOf({}), "", "unknown stays empty, never a guess");
});

test("a team issue carries the sprint's dates, its links and when it entered its status", () => {
  const ids = { points: "customfield_10016", sprint: "customfield_10020" };
  const raw = {
    key: "ACME-12",
    fields: {
      summary: "Show delivery windows",
      status: { name: "In Progress", statusCategory: { key: "indeterminate" } },
      assignee: { accountId: "557058:a1", displayName: "Dana Ortiz" },
      customfield_10020: [{ id: 41, name: "Sprint 41", state: "active", startDate: "2026-12-01T00:00:00.000Z", endDate: "2026-12-15T00:00:00.000Z" }],
      issuelinks: [{ type: { name: "Blocks" }, inwardIssue: { key: "ACME-9" } }],
      created: "2026-11-20T10:00:00.000+0000",
    },
    changelog: { histories: [{ created: "2026-12-02T09:00:00.000+0000", items: [{ field: "status" }] }] },
  };
  const i = teamIssueOf(raw, ids);
  assert.equal(i.sprint.start_date, "2026-12-01T00:00:00.000Z");
  assert.equal(i.sprint.end_date, "2026-12-15T00:00:00.000Z");
  assert.deepEqual(i.blocked_by, ["ACME-9"]);
  assert.equal(i.status_since, "2026-12-02T09:00:00.000+0000");
  assert.equal(i.assignee, "Dana Ortiz");
  assert.ok(teamFields(ids).includes("issuelinks"));
});

test("a link request is two different issue keys, and nothing else", () => {
  assert.deepEqual(linkRequest({ blocker: "ACME-1", blocked: "ACME-2" }), { blocker: "ACME-1", blocked: "ACME-2" });
  assert.equal(linkRequest({ blocker: "ACME-1", blocked: "ACME-1" }), null);
  assert.equal(linkRequest({ blocker: "acme-1", blocked: "ACME-2" }), null);
  assert.equal(linkRequest({ blocker: "ACME-1", blocked: 'ACME-2" OR 1=1' }), null);
  assert.equal(linkRequest(null), null);
  const have = { fields: { issuelinks: [{ id: "10031", type: { name: "Blocks" }, inwardIssue: { key: "ACME-1" } }] } };
  assert.deepEqual(existingBlockLink(have, "ACME-1"), { id: "10031" });
  assert.equal(existingBlockLink(have, "ACME-5"), null);
});

// ── The trigger, with Jira faked ─────────────────────────────────────────────

function fakeJira(script) {
  const calls = [];
  const api = {
    storage: {
      get: async (k) => (k === "coderhelm-config" ? { forgeSecret: "s3cret" } : null),
      set: async () => {},
    },
    // The tagged template `route` joins its parts into the path.
    route: (strings, ...vals) => strings.reduce((acc, part, i) => acc + part + (i < vals.length ? vals[i] : ""), ""),
    asApp: () => ({
      requestJira: async (path, opts = {}) => {
        const body = opts.body ? JSON.parse(opts.body) : null;
        calls.push({ path, method: opts.method || "GET", body });
        const out = script(path, opts.method || "GET", body, calls.length);
        return { ok: out.status === undefined || out.status < 300, status: out.status || 200, json: async () => out.json };
      },
    }),
  };
  return { api, calls };
}

function loadRelease(api) {
  const real = Module._load;
  Module._load = function (request, ...rest) {
    if (request === "@forge/api") return api;
    return real.call(this, request, ...rest);
  };
  try {
    delete require.cache[require.resolve("../src/release")];
    return require("../src/release");
  } finally {
    Module._load = real;
  }
}

const FIELDS = [
  { id: "customfield_10020", name: "Sprint", schema: { type: "array", custom: "com.pyxis.greenhopper.jira:gh-sprint" } },
  { id: "customfield_10016", name: "Story point estimate", schema: { type: "number", custom: "com.pyxis.greenhopper.jira:jsw-story-points" } },
];

const issue = (n, extra = {}) => ({
  key: `ACME-${n}`,
  fields: { summary: `Task ${n}`, status: { name: "To Do", statusCategory: { key: "new" } }, ...extra },
});

const call = (release, body) => release.getIssuesHandler({ body: JSON.stringify({ forge_secret: "s3cret", ...body }) });
const parsed = (res) => JSON.parse(res.body);

test("a sprint read asks for the team's projects only, and the answer says it is a team sprint", async () => {
  const { api, calls } = fakeJira((path, method, body) => {
    if (path === "/rest/api/3/field") return { json: FIELDS };
    return { json: { issues: [issue(1), issue(2)], isLast: true } };
  });
  const release = loadRelease(api);
  const res = parsed(await call(release, { team_sprint: { projects: ["ACME"], kind: "scrum" } }));
  assert.equal(res.team_sprint.found, true);
  assert.equal(res.team_sprint.kind, "scrum");
  assert.equal(res.team_sprint.truncated, false);
  assert.equal(res.issues.length, 2);
  const search = calls.find((c) => c.path === "/rest/api/3/search/jql");
  assert.match(search.body.jql, /^project in \("ACME"\) AND sprint in openSprints\(\)/);
  assert.equal(search.body.expand, "changelog");
  assert.equal(search.body.maxResults, TEAM_PAGE_SIZE);
});

test("a read stops at the page limit and says it was cut", async () => {
  let page = 0;
  const { api, calls } = fakeJira((path) => {
    if (path === "/rest/api/3/field") return { json: FIELDS };
    page += 1;
    return { json: { issues: [issue(page)], isLast: false, nextPageToken: `t${page}` } };
  });
  const release = loadRelease(api);
  const res = parsed(await call(release, { team_sprint: { projects: ["ACME"], kind: "scrum" } }));
  assert.equal(res.team_sprint.truncated, true);
  assert.equal(calls.filter((c) => c.path === "/rest/api/3/search/jql").length, MAX_TEAM_PAGES);
  assert.equal(res.issues.length, MAX_TEAM_PAGES);
  assert.equal(calls.filter((c) => c.path === "/rest/api/3/search/jql")[1].body.nextPageToken, "t1");
});

test("auto falls back to the board when the projects have no sprint", async () => {
  const { api, calls } = fakeJira((path, method, body) => {
    if (path === "/rest/api/3/field") return { json: FIELDS };
    if (/openSprints/.test(body.jql)) return { json: { issues: [], isLast: true } };
    return { json: { issues: [issue(5)], isLast: true } };
  });
  const release = loadRelease(api);
  const res = parsed(await call(release, { team_sprint: { projects: ["ACME"] } }));
  assert.equal(res.team_sprint.kind, "kanban");
  assert.equal(res.issues.length, 1);
  assert.match(calls.filter((c) => c.path.endsWith("search/jql")).pop().body.jql, /statusCategory != Done/);
});

test("an open sprint with nothing left to do is an empty sprint, never the whole backlog", async () => {
  const done = issue(9, { status: { name: "Done", statusCategory: { key: "done" } } });
  const { api, calls } = fakeJira((path, method, body) => {
    if (path === "/rest/api/3/field") return { json: FIELDS };
    if (/openSprints/.test(body.jql) && /statusCategory != Done/.test(body.jql)) return { json: { issues: [], isLast: true } };
    if (/openSprints/.test(body.jql)) return { json: { issues: [done], isLast: true } };
    return { json: { issues: [issue(5)], isLast: true } };
  });
  const release = loadRelease(api);
  const res = parsed(await call(release, { team_sprint: { projects: ["ACME"] } }));
  assert.equal(res.team_sprint.kind, "scrum");
  assert.equal(res.issues.length, 0);
  assert.ok(calls.every((c) => !c.body || !/^project in \("ACME"\) AND statusCategory != Done/.test(c.body.jql)), "the backlog was not read");
});

test("a sprint asked for by id that is empty stays that sprint", async () => {
  const { api } = fakeJira((path) => (path === "/rest/api/3/field" ? { json: FIELDS } : { json: { issues: [], isLast: true } }));
  const release = loadRelease(api);
  const res = parsed(await call(release, { team_sprint: { projects: ["ACME"], sprint_id: 41 } }));
  assert.equal(res.team_sprint.kind, "scrum");
  assert.equal(res.issues.length, 0);
});

test("a project whose open sprint is all Done is still a scrum board", async () => {
  const done = issue(9, { status: { name: "Done", statusCategory: { key: "done" } } });
  const { api } = fakeJira((path, method, body) => {
    if (path.startsWith("/rest/api/3/project/")) return { json: { name: "Acme Web" } };
    if (path === "/rest/api/3/field") return { json: FIELDS };
    return { json: { issues: /openSprints/.test(body.jql) ? [done] : [] } };
  });
  const release = loadRelease(api);
  const res = parsed(await call(release, { team_sprint: { projects: ["ACME"], boards: true } }));
  assert.equal(res.team_sprint.boards[0].kind, "scrum");
});

test("a refused search is said, never an empty sprint", async () => {
  const { api } = fakeJira((path) => (path === "/rest/api/3/field" ? { json: FIELDS } : { status: 403, json: {} }));
  const release = loadRelease(api);
  const res = parsed(await call(release, { team_sprint: { projects: ["ACME"], kind: "scrum" } }));
  assert.equal(res.team_sprint.found, false);
  assert.match(res.team_sprint.why, /403/);
});

test("a read with a wrong secret or no projects answers nothing", async () => {
  const { api } = fakeJira(() => ({ json: {} }));
  const release = loadRelease(api);
  const bad = await release.getIssuesHandler({ body: JSON.stringify({ forge_secret: "nope", team_sprint: { projects: ["ACME"] } }) });
  assert.equal(bad.statusCode, 403);
  const none = parsed(await call(release, { team_sprint: { projects: ["x y"] } }));
  assert.equal(none.team_sprint.found, false);
});

test("boards are the team's projects, scrum when a sprint is open", async () => {
  const { api } = fakeJira((path, method, body) => {
    if (path.startsWith("/rest/api/3/project/")) return { json: { name: path.endsWith("ACME") ? "Acme Web" : "Acme Ops" } };
    if (path === "/rest/api/3/field") return { json: FIELDS };
    if (/"ACME"/.test(body.jql)) {
      return { json: { issues: [issue(1, { customfield_10020: [{ id: 41, name: "Sprint 41", state: "active" }] })] } };
    }
    return { json: { issues: [] } };
  });
  const release = loadRelease(api);
  const res = parsed(await call(release, { team_sprint: { projects: ["ACME", "OPS"], boards: true } }));
  assert.deepEqual(
    res.team_sprint.boards.map((b) => [b.id, b.name, b.kind]),
    [["ACME", "Acme Web", "scrum"], ["OPS", "Acme Ops", "kanban"]],
  );
  assert.deepEqual(res.team_sprint.boards[0].sprints, [{ id: "41", name: "Sprint 41", state: "active" }]);
  assert.deepEqual(res.team_sprint.boards[1].sprints, []);
});

test("a Blocks link is written with the blocker on the outward side, once", async () => {
  let linked = false;
  const { api, calls } = fakeJira((path, method) => {
    if (path.startsWith("/rest/api/3/issue/ACME-2?fields=issuelinks")) return { json: { fields: { issuelinks: [] } } };
    if (path === "/rest/api/3/issueLink" && method === "POST") {
      linked = true;
      return { status: 201, json: {} };
    }
    return { json: {} };
  });
  const release = loadRelease(api);
  const res = parsed(await call(release, { link: { blocker: "ACME-1", blocked: "ACME-2" } }));
  assert.deepEqual(res.link, { ok: true, existed: false });
  assert.ok(linked);
  const post = calls.find((c) => c.method === "POST");
  assert.deepEqual(post.body, { type: { name: "Blocks" }, inwardIssue: { key: "ACME-2" }, outwardIssue: { key: "ACME-1" } });
});

test("a link that is already there is left alone, and one Jira refuses is said", async () => {
  const there = fakeJira((path) => ({ json: { fields: { issuelinks: [{ id: "77", type: { name: "Blocks" }, inwardIssue: { key: "ACME-1" } }] } } }));
  const r1 = parsed(await call(loadRelease(there.api), { link: { blocker: "ACME-1", blocked: "ACME-2" } }));
  assert.deepEqual(r1.link, { ok: true, existed: true });
  assert.equal(there.calls.filter((c) => c.method === "POST").length, 0);

  const refused = fakeJira((path, method) => (method === "POST" ? { status: 403, json: {} } : { json: { fields: { issuelinks: [] } } }));
  const r2 = parsed(await call(loadRelease(refused.api), { link: { blocker: "ACME-1", blocked: "ACME-2" } }));
  assert.equal(r2.link.ok, false);
  assert.match(r2.link.why, /403/);

  const bad = parsed(await call(loadRelease(there.api), { link: { blocker: "ACME-1", blocked: "ACME-1" } }));
  assert.equal(bad.link.ok, false);
});

test("a removed rule takes its Blocks link away, by the link's own id", async () => {
  const { api, calls } = fakeJira((path, method) => {
    if (method === "DELETE") return { status: 204, json: {} };
    return { json: { fields: { issuelinks: [{ id: "10031", type: { name: "Blocks" }, inwardIssue: { key: "ACME-1" } }] } } };
  });
  const res = parsed(await call(loadRelease(api), { unlink: { blocker: "ACME-1", blocked: "ACME-2" } }));
  assert.deepEqual(res.unlink, { ok: true, existed: true });
  assert.equal(calls.find((c) => c.method === "DELETE").path, "/rest/api/3/issueLink/10031");
});

// ── The team's pace ──────────────────────────────────────────────────────────

const DAY = 86_400_000;
const sprintOf = (id, startDay, endDay) => ({
  id,
  name: `ACME Sprint ${id}`,
  state: "closed",
  startDate: new Date(Date.UTC(2026, 9, startDay)).toISOString(),
  endDate: new Date(Date.UTC(2026, 9, endDay)).toISOString(),
  completeDate: new Date(Date.UTC(2026, 9, endDay)).toISOString(),
});
const finished = (day, sprints) => ({ fields: { resolutiondate: new Date(Date.UTC(2026, 9, day, 12)).toISOString(), customfield_10020: sprints } });

test("the pace JQL reads closed sprints only, inside a look-back", () => {
  assert.match(paceJql(["ACME"]), /sprint in closedSprints\(\) AND resolutiondate >= -120d/);
  assert.equal(paceJql(["x y"]), null);
});

test("finished counts are per closed sprint, by when the issue was resolved", () => {
  const a = sprintOf(1, 1, 14);
  const b = sprintOf(2, 15, 28);
  const rows = paceOf(
    [
      finished(3, [a]),
      finished(10, [a]),
      // Carried over: resolved in sprint 2, though it was in both.
      finished(20, [a, b]),
      finished(21, [b]),
      // Resolved long after the sprint closed: not that sprint's finish.
      finished(29, [a]),
    ],
    "customfield_10020",
  );
  assert.deepEqual(rows.map((r) => [r.id, r.done]), [[2, 2], [1, 2]]);
  assert.equal(rows[0].end - rows[0].start, 13 * DAY / 1000);
});

test("only the newest three sprints are kept, and a sprint with no dates is skipped", () => {
  const sprints = [1, 2, 3, 4].map((n) => sprintOf(n, n * 3, n * 3 + 2));
  const rows = paceOf([finished(5, sprints), finished(6, [{ id: 9, state: "closed" }])], "customfield_10020");
  assert.deepEqual(rows.map((r) => r.id), [4, 3, 2]);
});

test("the pace read answers the finished counts and says when it was cut short", async () => {
  const a = sprintOf(1, 1, 14);
  const { api, calls } = fakeJira((path) => (path === "/rest/api/3/field" ? { json: FIELDS } : { json: { issues: [finished(3, [a])], isLast: true } }));
  const release = loadRelease(api);
  const res = parsed(await call(release, { team_sprint: { projects: ["ACME"], pace: true } }));
  assert.equal(res.team_sprint.found, true);
  assert.equal(res.team_sprint.pace.truncated, false);
  assert.equal(res.team_sprint.pace.sprints[0].done, 1);
  assert.deepEqual(calls.filter((c) => c.path.endsWith("search/jql"))[0].body.fields, ["resolutiondate", "customfield_10020"]);
});
