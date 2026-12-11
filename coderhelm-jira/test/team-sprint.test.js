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
  finishedJql,
  finishesOf,
  holderAt,
  sprintSinceOf,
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

test("the newest sprints come first, named, and one with no dates is skipped", () => {
  const sprints = [1, 2, 3, 4].map((n) => sprintOf(n, n * 3, n * 3 + 2));
  const rows = paceOf([finished(5, sprints), finished(6, [{ id: 9, state: "closed" }])], "customfield_10020");
  assert.deepEqual(rows.map((r) => r.id), [4, 3, 2, 1]);
  // The name tells one team's sprints from another's in the same project.
  assert.equal(rows[0].name, "ACME Sprint 4");
});

test("a sprint only part of which was read is left out, not counted low", () => {
  const rows = paceOf([finished(20, [sprintOf(1, 1, 14), sprintOf(2, 15, 28)])], "customfield_10020", Date.UTC(2026, 9, 5));
  assert.deepEqual(rows.map((r) => r.id), [2]);
});

test("when an issue joined the sprint is read from its changelog", () => {
  const moved = (created, from, to) => ({ created, items: [{ field: "Sprint", from, to }] });
  const raw = (histories, extra = {}) => ({ fields: { created: "2026-11-20T10:00:00.000+0000" }, changelog: { histories, ...extra } });
  // Carried from sprint 40 into 41, then 42 added beside it.
  const joined = raw([moved("2026-12-03T09:00:00.000+0000", "40", "40, 41"), moved("2026-12-05T09:00:00.000+0000", "40, 41", "40, 41, 42")]);
  assert.equal(sprintSinceOf(joined, 41), "2026-12-03T09:00:00.000+0000");
  // It was in 40 before its first move: since it was created.
  assert.equal(sprintSinceOf(joined, 40), "2026-11-20T10:00:00.000+0000");
  // 41 is not 4, and 4 is in nothing.
  assert.equal(sprintSinceOf(joined, 4), "");
  // Created in the sprint: no change was ever written.
  assert.equal(sprintSinceOf(raw([]), 41), "2026-11-20T10:00:00.000+0000");
  // A changelog that was cut short, or none at all, says nothing.
  assert.equal(sprintSinceOf(raw([], { total: 120 }), 41), "");
  assert.equal(sprintSinceOf({ fields: { created: "2026-11-20T10:00:00.000+0000" } }, 41), "");
});

test("the pace read answers the finished counts and says when it was cut short", async () => {
  // Dated from today: a sprint from before the look-back is left out.
  const ago = (days) => new Date(Date.now() - days * DAY).toISOString();
  const a = { id: 1, name: "ACME Sprint 1", state: "closed", startDate: ago(30), endDate: ago(16), completeDate: ago(16) };
  const done = { fields: { resolutiondate: ago(20), customfield_10020: [a] } };
  const { api, calls } = fakeJira((path) => (path === "/rest/api/3/field" ? { json: FIELDS } : { json: { issues: [done], isLast: true } }));
  const release = loadRelease(api);
  const res = parsed(await call(release, { team_sprint: { projects: ["ACME"], pace: true } }));
  assert.equal(res.team_sprint.found, true);
  assert.equal(res.team_sprint.pace.truncated, false);
  assert.equal(res.team_sprint.pace.sprints[0].done, 1);
  assert.deepEqual(calls.filter((c) => c.path.endsWith("search/jql"))[0].body.fields, ["resolutiondate", "customfield_10020"]);
});

// A site gets this app before its CoderHelm server is updated, so everything an
// older server reads stays where it was; new fields only come beside it.
test("a server from before this version still finds every field it reads", async () => {
  const ago = (days) => new Date(Date.now() - days * DAY).toISOString();
  const open = { id: 41, name: "Sprint 41", state: "active", startDate: ago(5), endDate: ago(-9) };
  const raw = {
    key: "ACME-12",
    fields: {
      summary: "Show delivery windows",
      status: { name: "In Progress", statusCategory: { key: "indeterminate" } },
      assignee: { accountId: "557058:a1", displayName: "Dana Ortiz" },
      customfield_10020: [open],
      issuelinks: [],
      created: ago(20),
    },
    changelog: { histories: [] },
  };
  const closed = Array.from({ length: 14 }, (_, n) => ({ id: n + 1, name: `ACME Sprint ${n + 1}`, state: "closed", startDate: ago(110 - n * 7), endDate: ago(104 - n * 7), completeDate: ago(104 - n * 7) }));
  const pastIssues = closed.map((s, n) => ({ fields: { resolutiondate: ago(107 - n * 7), customfield_10020: [s] } }));
  const { api } = fakeJira((path, _method, body) => {
    if (path === "/rest/api/3/field") return { json: FIELDS };
    const pace = String((body && body.jql) || "").includes("closedSprints");
    return { json: { issues: pace ? pastIssues : [raw], isLast: true } };
  });
  const release = loadRelease(api);
  const board = parsed(await call(release, { team_sprint: { projects: ["ACME"] } }));
  assert.equal(board.team_sprint.found, true);
  assert.equal(board.issues.length, 1);
  for (const k of ["key", "summary", "status", "status_category", "assignee", "assignee_id", "description", "points", "status_since", "sprint", "blocks", "blocked_by"]) {
    assert.ok(k in board.issues[0], `the ticket's ${k}`);
  }
  const { pace } = parsed(await call(release, { team_sprint: { projects: ["ACME"], pace: true } })).team_sprint;
  assert.equal(typeof pace.truncated, "boolean");
  assert.equal(pace.sprints.length, 12);
  for (const s of pace.sprints) {
    for (const k of ["start", "end", "done"]) assert.equal(typeof s[k], "number", `a past sprint's ${k}`);
    assert.ok(s.end > s.start);
  }
});

// ── Each finished ticket, dated ──────────────────────────────────────────────

const when = (day, hour = 12) => new Date(Date.UTC(2026, 9, day, hour)).toISOString();
const unix = (iso) => Date.parse(iso) / 1000;
const ended = (n, day, sprints, extra = {}, histories = []) => ({
  key: `ACME-${n}`,
  fields: {
    created: when(1, 0),
    resolutiondate: when(day),
    statuscategorychangedate: when(day),
    assignee: { accountId: "acct-ana", accountType: "atlassian" },
    customfield_10020: sprints,
    ...extra,
  },
  changelog: { histories },
});
const handed = (day, from, to) => ({ created: when(day), items: [{ field: "assignee", from, to }] });

test("finished means the done part of the workflow, resolution or not", () => {
  assert.equal(
    finishedJql(["ACME"]),
    'project in ("ACME") AND sprint in closedSprints() AND statusCategory = Done AND statusCategoryChangedDate >= -120d ORDER BY statusCategoryChangedDate DESC',
  );
  assert.equal(finishedJql([]), null);
  const a = sprintOf(1, 1, 14);
  const r = finishesOf([ended(1, 5, [a]), ended(2, 9, [a], { resolutiondate: null })], "customfield_10020");
  assert.deepEqual(r.finishes.map((f) => [f.key, f.at]), [["ACME-1", unix(when(5))], ["ACME-2", unix(when(9))]]);
  assert.deepEqual(r.sprints.map((s) => s.name), ["ACME Sprint 1"]);
  // How far back the page reaches is its last ticket.
  assert.equal(r.from, unix(when(9)));
});

test("a finished ticket says when it joined each sprint it was in", () => {
  const [a, b] = [sprintOf(1, 1, 14), sprintOf(2, 15, 28)];
  const moved = { created: when(16), items: [{ field: "Sprint", from: "1", to: "1, 2" }] };
  const r = finishesOf([ended(1, 20, [a, b], {}, [moved])], "customfield_10020");
  assert.deepEqual(r.finishes[0].in, [[1, unix(when(1, 0))], [2, unix(when(16))]]);
  // A sprint still open, or one with no dates, is not a past sprint.
  assert.deepEqual(finishesOf([ended(2, 5, [{ id: 9, state: "active" }, { id: 8, state: "closed" }])], "customfield_10020").finishes, []);
});

test("the credit is whoever had the ticket when it was finished", () => {
  const a = [sprintOf(1, 1, 14)];
  const at = Date.parse(when(5));
  // Handed to Ana before it was finished, then on to someone else after.
  const on = ended(1, 5, a, { assignee: { accountId: "acct-cleo" } }, [handed(8, "acct-bo", "acct-cleo"), handed(6, "acct-ana", "acct-bo"), handed(2, "acct-cleo", "acct-ana")]);
  assert.equal(holderAt(on, at), "acct-ana");
  // Never handed on: who has it now.
  assert.equal(holderAt(ended(2, 5, a, {}, [handed(2, "acct-cleo", "acct-ana")]), at), "acct-ana");
  // An app's, or nobody's, is left for CoderHelm to credit.
  assert.equal(holderAt(ended(3, 5, a, { assignee: { accountId: "acct-app", accountType: "app" } }), at), "");
  assert.equal(holderAt(ended(4, 5, a, { assignee: null }), at), "");
  assert.equal(holderAt(ended(5, 5, a, {}, [handed(6, "", "acct-ana")]), at), "");
});

test("finished tickets are answered a few pages at a time, and the older question still gets counts", async () => {
  const a = sprintOf(1, 1, 14);
  const { api, calls } = fakeJira((path, method, body) => {
    if (path === "/rest/api/3/field") return { json: FIELDS };
    const n = Number(body.nextPageToken || 0);
    return { json: { issues: [ended(n + 1, 12 - n, [a])], isLast: n === 2, ...(n === 2 ? {} : { nextPageToken: String(n + 1) }) } };
  });
  const release = loadRelease(api);
  const ask = async (next) => parsed(await call(release, { team_sprint: { projects: ["ACME"], pace: true, finishes: true, ...(next ? { next } : {}) } })).team_sprint.pace;
  const one = await ask();
  assert.deepEqual([one.finishes.map((f) => f.key), one.next], [["ACME-1", "ACME-2"], "2"]);
  const two = await ask(one.next);
  assert.deepEqual([two.finishes.map((f) => f.key), two.next], [["ACME-3"], ""]);
  const sent = calls.filter((c) => c.path.endsWith("search/jql"));
  assert.ok(sent.every((c) => c.body.expand === "changelog" && c.body.fields.includes("statuscategorychangedate")));
  const counts = parsed(await call(release, { team_sprint: { projects: ["ACME"], pace: true } })).team_sprint.pace;
  assert.ok(Array.isArray(counts.sprints) && counts.finishes === undefined);
});

test("a site that refuses the date it moved to done is asked for resolved tickets instead", async () => {
  const a = sprintOf(1, 1, 14);
  const { api, calls } = fakeJira((path, method, body) => {
    if (path === "/rest/api/3/field") return { json: FIELDS };
    if (/statusCategoryChangedDate/.test(body.jql)) return { status: 400, json: {} };
    const n = Number(body.nextPageToken || 0);
    return { json: { issues: [ended(n + 1, 12 - n, [a])], isLast: n === 2, ...(n === 2 ? {} : { nextPageToken: String(n + 1) }) } };
  });
  const release = loadRelease(api);
  const ask = async (next) => parsed(await call(release, { team_sprint: { projects: ["ACME"], pace: true, finishes: true, ...(next ? { next } : {}) } })).team_sprint;
  const one = await ask();
  assert.deepEqual([one.pace.finishes.length, one.pace.next], [2, "r:2"]);
  assert.equal((await ask(one.pace.next)).pace.finishes[0].key, "ACME-3");
  assert.match(calls.at(-1).body.jql, /statusCategory = Done AND resolutiondate >= -120d/);
  assert.equal(calls.at(-1).body.nextPageToken, "2");
  // Any other refusal is said.
  const closed = fakeJira((path) => (path === "/rest/api/3/field" ? { json: FIELDS } : { status: 403, json: {} }));
  const no = parsed(await call(loadRelease(closed.api), { team_sprint: { projects: ["ACME"], pace: true, finishes: true } }));
  assert.equal(no.team_sprint.found, false);
  assert.match(no.team_sprint.why, /403/);
});
