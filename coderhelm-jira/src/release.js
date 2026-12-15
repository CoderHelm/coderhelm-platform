// Jira issue lookups for CoderHelm (release notes and Chat). Release notes
// reach Confluence through the Atlassian connection in CoderHelm, not this app.
//
// The web trigger is called by the CoderHelm backend and require the
// shared secret the admin saved on the settings page (same secret the gateway
// verifies on forge-register).

const api = require("@forge/api");
const { storage, route } = api;
const {
  jqlFor,
  mineJql,
  issueOf,
  MAX_SEARCH,
  MAX_MINE,
  sprintJql,
  fieldIds,
  sprintIssueOf,
  sprintFields,
  MAX_SPRINT,
  giveRequest,
  labelSteps,
  projectKeys,
  teamSprintJql,
  PACE_LOOKBACK_DAYS,
  paceJql,
  paceOf,
  finishedJql,
  resolvedJql,
  finishedFields,
  finishesOf,
  openSprintProbeJql,
  teamIssueOf,
  teamFields,
  sprintDetail,
  linkRequest,
  existingBlockLink,
  MAX_TEAM_PAGES,
  TEAM_PAGE_SIZE,
} = require("./issues");
const plan = require("./plan");

const json = (statusCode, obj) => ({
  statusCode,
  headers: { "Content-Type": ["application/json"] },
  body: JSON.stringify(obj),
});

async function authorized(body) {
  const config = await storage.get("coderhelm-config");
  return Boolean(config && config.forgeSecret && body.forge_secret === config.forgeSecret);
}

// ── Issue lookups (release notes and CoderHelm's Chat) ───────────────────────

/** One issue with its remote links; null when it can't be read. */
async function readIssue(key) {
  const res = await api
    .asApp()
    .requestJira(route`/rest/api/3/issue/${key}?fields=summary,issuetype,status,assignee,reporter,priority,duedate,updated,created,comment,description,issuelinks`);
  if (!res.ok) return null; // unknown key / no access → dropped
  const raw = await res.json();
  let links = [];
  try {
    const l = await api.asApp().requestJira(route`/rest/api/3/issue/${key}/remotelink`);
    if (l.ok) links = await l.json();
  } catch (_) {
    // the issue without its links
  }
  return issueOf(raw, links);
}

/** The issue keys a JQL search finds (up to `max`), or [] when it can't run. */
async function keysFor(jql, max) {
  const res = await api.asApp().requestJira(route`/rest/api/3/search/jql`, {
    method: "POST",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    body: JSON.stringify({ jql, maxResults: max, fields: ["summary"] }),
  });
  if (!res.ok) return { keys: [], ok: false };
  const found = await res.json();
  return { keys: ((found && found.issues) || []).map((i) => i.key).filter(Boolean).slice(0, max), ok: true };
}

/** Reads issues by key, a few at a time, skipping any that can't be read. */
async function readIssues(keys) {
  const issues = [];
  for (let i = 0; i < keys.length; i += 5) {
    const batch = await Promise.all(keys.slice(i, i + 5).map((k) => readIssue(k).catch(() => null)));
    issues.push(...batch.filter(Boolean));
  }
  return issues;
}

/**
 * The "what is waiting on me" read: the open issues assigned to the person,
 * and the open ones they watch or reported that changed in the last two
 * weeks (CoderHelm reads those for questions to them they haven't answered).
 */
async function mineHandler(mine) {
  // CoderHelm sends the person's account id (from the Jira events it has
  // seen); the app reads no user directory, so it needs no user scope.
  const accountId = String((mine && mine.account_id) || "");
  const jql = mineJql(accountId);
  if (!jql) {
    return json(200, { issues: [], mine: { found: false, why: "no Jira account id was sent" } });
  }
  const assigned = await keysFor(jql.assigned, MAX_MINE);
  // Watchers can be hidden from the app; then only assigned issues are read.
  const involved = await keysFor(jql.involved, MAX_MINE).catch(() => ({ keys: [], ok: false }));
  const keys = [...new Set([...assigned.keys, ...involved.keys])];
  return json(200, {
    issues: await readIssues(keys),
    mine: {
      found: true,
      account_id: accountId,
      assigned: assigned.keys,
      assigned_read: assigned.ok,
      involved_read: involved.ok,
    },
  });
}

/** Where the site's story point and sprint field ids are kept, and for how long. */
const FIELDS_KEY = "coderhelm-fields";
const FIELDS_FOR_MS = 24 * 3600 * 1000;

/** The site's story point and sprint field ids, read once a day. */
async function siteFields() {
  const kept = await storage.get(FIELDS_KEY).catch(() => null);
  if (kept && kept.at && Date.now() - kept.at < FIELDS_FOR_MS) return kept.ids;
  const res = await api.asApp().requestJira(route`/rest/api/3/field`);
  if (!res.ok) return { points: null, sprint: null };
  const ids = fieldIds(await res.json());
  await storage.set(FIELDS_KEY, { at: Date.now(), ids }).catch(() => {});
  return ids;
}

/**
 * The "my open sprint" read (CoderHelm's For you page): the person's
 * unfinished issues in open sprints, with status, points, labels,
 * components and the description, one search.
 */
async function sprintHandler(sprint) {
  const accountId = String((sprint && sprint.account_id) || "");
  const jql = sprintJql(accountId);
  if (!jql) {
    return json(200, { issues: [], sprint: { found: false, why: "no Jira account id was sent" } });
  }
  const ids = await siteFields();
  const res = await api.asApp().requestJira(route`/rest/api/3/search/jql`, {
    method: "POST",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    body: JSON.stringify({ jql, maxResults: MAX_SPRINT, fields: sprintFields(ids) }),
  });
  if (!res.ok) {
    return json(200, { issues: [], sprint: { found: false, why: `Jira answered ${res.status} to the sprint search` } });
  }
  const found = await res.json();
  const issues = ((found && found.issues) || []).map((raw) => sprintIssueOf(raw, ids));
  return json(200, {
    issues,
    sprint: { found: true, account_id: accountId, points_field: Boolean(ids.points), sprint_field: Boolean(ids.sprint) },
  });
}

/**
 * "Give to CoderHelm" from the For you page: the issue gets the team's
 * trigger label, exactly as a person adding it in Jira would, so the run
 * starts through the same path (the label's event). Only an issue assigned
 * to the giver: the app checks the assignee itself before it writes.
 */
async function giveHandler(give) {
  const req = giveRequest(give);
  if (!req) return json(200, { given: { ok: false, why: "the request was not a valid issue, label and account" } });
  const res = await api.asApp().requestJira(route`/rest/api/3/issue/${req.key}?fields=assignee,labels`);
  if (!res.ok) return json(200, { given: { ok: false, why: `Jira answered ${res.status} for ${req.key}` } });
  const fields = ((await res.json()) || {}).fields || {};
  const assignee = (fields.assignee && fields.assignee.accountId) || "";
  if (assignee !== req.accountId) {
    return json(200, { given: { ok: false, why: `${req.key} isn't assigned to you` } });
  }
  for (const step of labelSteps(fields.labels, req.label)) {
    const put = await api.asApp().requestJira(route`/rest/api/3/issue/${req.key}`, {
      method: "PUT",
      headers: { Accept: "application/json", "Content-Type": "application/json" },
      body: JSON.stringify({ update: { labels: [step] } }),
    });
    if (!put.ok) return json(200, { given: { ok: false, why: `Jira answered ${put.status} when adding the label` } });
  }
  return json(200, { given: { ok: true, key: req.key } });
}

// ── The team's sprint or board (CoderHelm's Navigator page) ────────────────────

/** Pages one pace read goes through (100 issues each). */
const MAX_PACE_PAGES = 6;

/** One page of a JQL search, with each issue's changelog (when it entered its status). */
async function searchPage(jql, ids, pageToken) {
  const body = { jql, maxResults: TEAM_PAGE_SIZE, fields: teamFields(ids), expand: "changelog" };
  if (pageToken) body.nextPageToken = pageToken;
  const res = await api.asApp().requestJira(route`/rest/api/3/search/jql`, {
    method: "POST",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) return { ok: false, status: res.status, issues: [], next: "" };
  const found = await res.json();
  return { ok: true, issues: (found && found.issues) || [], next: (found && !found.isLast && found.nextPageToken) || "" };
}

/** Every issue a JQL finds, in bounded pages; `truncated` when more were left. */
async function searchBounded(jql, ids) {
  const issues = [];
  let token = "";
  for (let page = 0; page < MAX_TEAM_PAGES; page++) {
    const r = await searchPage(jql, ids, token);
    if (!r.ok) return { ok: false, status: r.status, issues, truncated: false };
    issues.push(...r.issues);
    token = r.next;
    if (!token) return { ok: true, issues, truncated: false };
  }
  return { ok: true, issues, truncated: true };
}

/** Whether any of the projects has an open sprint, whatever its issues' status. */
async function hasOpenSprint(projects, ids) {
  const res = await api.asApp().requestJira(route`/rest/api/3/search/jql`, {
    method: "POST",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    body: JSON.stringify({ jql: openSprintProbeJql(projects), maxResults: 1, fields: ["summary", ...(ids.sprint ? [ids.sprint] : [])] }),
  });
  return res.ok && (((await res.json()) || {}).issues || []).length > 0;
}

/**
 * The team's board for Navigator: the unfinished issues of the team's projects in
 * the open sprint (or one sprint by id), or, for a project with no sprints,
 * the unfinished issues on its board. One JQL, read-only, the scopes the app
 * already has. { kind: "auto" } tries the sprint first and falls back to the
 * board when the projects have no sprint.
 */
async function teamSprintHandler(req) {
  const projects = projectKeys(req && req.projects);
  if (!projects.length) {
    return json(200, { issues: [], team_sprint: { found: false, why: "no Jira projects were sent" } });
  }
  const ids = await siteFields();
  const wanted = req.kind === "kanban" ? "kanban" : "scrum";
  const auto = req.kind !== "kanban" && req.kind !== "scrum";
  let kind = wanted;
  let jql = teamSprintJql(projects, kind, req.sprint_id);
  if (!jql) return json(200, { issues: [], team_sprint: { found: false, why: "the sprint id was not a number" } });
  const bySprint = req.sprint_id !== undefined && req.sprint_id !== null && req.sprint_id !== "" && req.sprint_id !== "active";
  let read = await searchBounded(jql, ids);
  if (!read.ok) {
    return json(200, { issues: [], team_sprint: { found: false, why: `Jira answered ${read.status} to the sprint search` } });
  }
  // The board is read only when the projects have no open sprint. An open
  // sprint with nothing left to do (all Done, or not filled yet), or a sprint
  // asked for by id, is an empty sprint, never the whole backlog.
  if (auto && !bySprint && read.issues.length === 0 && !(await hasOpenSprint(projects, ids))) {
    kind = "kanban";
    jql = teamSprintJql(projects, kind, null);
    read = await searchBounded(jql, ids);
    if (!read.ok) {
      return json(200, { issues: [], team_sprint: { found: false, why: `Jira answered ${read.status} to the board search` } });
    }
  }
  const issues = read.issues.map((raw) => teamIssueOf(raw, ids));
  const sprint = issues.map((i) => i.sprint).find(Boolean) || null;
  return json(200, {
    issues,
    team_sprint: {
      found: true,
      kind,
      sprint,
      projects,
      truncated: read.truncated,
      points_field: Boolean(ids.points),
      sprint_field: Boolean(ids.sprint),
    },
  });
}

/**
 * The team's pace for Navigator's forecast: how many issues it finished in
 * each of its last closed sprints. Read-only, the scopes the app already has.
 */
async function paceHandler(req) {
  const projects = projectKeys(req && req.projects);
  const jql = paceJql(projects);
  if (!jql) return json(200, { issues: [], team_sprint: { found: false, why: "no Jira projects were sent" } });
  const ids = await siteFields();
  if (!ids.sprint) return json(200, { issues: [], team_sprint: { found: true, pace: { sprints: [], truncated: false } } });
  const raws = [];
  let token = "";
  let truncated = true;
  for (let page = 0; page < MAX_PACE_PAGES; page++) {
    const body = { jql, maxResults: 100, fields: ["resolutiondate", ids.sprint] };
    if (token) body.nextPageToken = token;
    const res = await api.asApp().requestJira(route`/rest/api/3/search/jql`, {
      method: "POST",
      headers: { Accept: "application/json", "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    if (!res.ok) return json(200, { issues: [], team_sprint: { found: false, why: `Jira answered ${res.status} to the pace search` } });
    const found = await res.json();
    raws.push(...((found && found.issues) || []));
    token = (found && !found.isLast && found.nextPageToken) || "";
    if (!token) {
      truncated = false;
      break;
    }
  }
  // How far back the read went: the look-back, or less when pages ran out
  // (newest first, so the last issue is the oldest).
  const last = raws.length ? Date.parse((raws[raws.length - 1].fields || {}).resolutiondate || "") || 0 : 0;
  const from = Math.max(Date.now() - PACE_LOOKBACK_DAYS * 86400000, truncated ? last : 0);
  return json(200, { issues: [], team_sprint: { found: true, pace: { sprints: paceOf(raws, ids.sprint, from), truncated } } });
}

/** Pages of 50 one finished-tickets answer goes through; CoderHelm asks for the next ones. */
const FINISHED_PAGES = 2;

/**
 * Each ticket the team finished in its last closed sprints: when, who had it
 * then, and when it joined the sprint. Two pages per answer, and `next` to ask
 * for more with. Read-only, the scopes the app already has.
 */
async function finishesHandler(req) {
  const projects = projectKeys(req && req.projects);
  const jql = finishedJql(projects);
  if (!jql) return json(200, { issues: [], team_sprint: { found: false, why: "no Jira projects were sent" } });
  const ids = await siteFields();
  if (!ids.sprint) return json(200, { issues: [], team_sprint: { found: true, pace: { sprints: [], finishes: [], from: 0, next: "" } } });
  // A page asked for by its token is of the search that gave the token.
  const [, plain, given] = /^(r:)?(.*)$/s.exec(String((req && req.next) || ""));
  let token = given;
  let query = plain ? resolvedJql(projects) : jql;
  const raws = [];
  for (let page = 0; page < FINISHED_PAGES; page++) {
    const body = { jql: query, maxResults: TEAM_PAGE_SIZE, fields: finishedFields(ids), expand: "changelog" };
    if (token) body.nextPageToken = token;
    const res = await api.asApp().requestJira(route`/rest/api/3/search/jql`, {
      method: "POST",
      headers: { Accept: "application/json", "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    if (res.status === 400 && query === jql && !token) {
      query = resolvedJql(projects);
      page -= 1;
      continue;
    }
    if (!res.ok) return json(200, { issues: [], team_sprint: { found: false, why: `Jira answered ${res.status} to the finished tickets search` } });
    const found = await res.json();
    raws.push(...((found && found.issues) || []));
    token = (found && !found.isLast && found.nextPageToken) || "";
    if (!token) break;
  }
  const next = token && `${query === jql ? "" : "r:"}${token}`;
  return json(200, { issues: [], team_sprint: { found: true, pace: { ...finishesOf(raws, ids.sprint), next } } });
}

/**
 * The boards a team's projects make: one per project, scrum when the project
 * has an open sprint, else kanban. Without Jira Software's scope the app can't
 * list boards, so a board here is a project.
 */
async function boardsHandler(req) {
  const projects = projectKeys(req && req.projects);
  const boards = [];
  for (const key of projects) {
    let name = key;
    const proj = await api.asApp().requestJira(route`/rest/api/3/project/${key}`).catch(() => null);
    if (proj && proj.ok) name = ((await proj.json()) || {}).name || key;
    const jql = openSprintProbeJql([key]);
    const ids = await siteFields();
    const res = await api.asApp().requestJira(route`/rest/api/3/search/jql`, {
      method: "POST",
      headers: { Accept: "application/json", "Content-Type": "application/json" },
      body: JSON.stringify({ jql, maxResults: 1, fields: ["summary", ...(ids.sprint ? [ids.sprint] : [])] }),
    });
    const found = res.ok ? (await res.json()).issues || [] : [];
    // The open sprint, when the project has one.
    const sprint = found.length && ids.sprint ? sprintDetail(found[0].fields && found[0].fields[ids.sprint]) : null;
    boards.push({
      id: key,
      name,
      kind: found.length ? "scrum" : "kanban",
      read: res.ok,
      sprints: sprint ? [{ id: String(sprint.id), name: sprint.name, state: sprint.state }] : [],
    });
  }
  return json(200, { issues: [], team_sprint: { found: true, boards } });
}

/** One issue with its links, or null. */
async function readLinks(key) {
  const res = await api.asApp().requestJira(route`/rest/api/3/issue/${key}?fields=issuelinks`);
  return res.ok ? await res.json() : null;
}

/**
 * "Blocks" link write (an order rule a person added in Navigator): `blocker`
 * blocks `blocked`. Written once: a link already there is left as it is.
 * Uses the write scope the app already has, like "relates to".
 */
async function linkHandler(link) {
  const req = linkRequest(link);
  if (!req) return json(200, { link: { ok: false, why: "the request was not two different issue keys" } });
  const have = await readLinks(req.blocked);
  if (!have) return json(200, { link: { ok: false, why: `${req.blocked} couldn't be read` } });
  if (existingBlockLink(have, req.blocker)) return json(200, { link: { ok: true, existed: true } });
  const res = await api.asApp().requestJira(route`/rest/api/3/issueLink`, {
    method: "POST",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    // The inward side "is blocked by" the outward side's issue.
    body: JSON.stringify({ type: { name: "Blocks" }, inwardIssue: { key: req.blocked }, outwardIssue: { key: req.blocker } }),
  });
  if (!res.ok) return json(200, { link: { ok: false, why: `Jira answered ${res.status} when linking` } });
  return json(200, { link: { ok: true, existed: false } });
}

/** Takes the "Blocks" link `blocker` has to `blocked` away (a rule a person removed). */
async function unlinkHandler(unlink) {
  const req = linkRequest(unlink);
  if (!req) return json(200, { unlink: { ok: false, why: "the request was not two different issue keys" } });
  const have = await readLinks(req.blocked);
  if (!have) return json(200, { unlink: { ok: false, why: `${req.blocked} couldn't be read` } });
  const found = existingBlockLink(have, req.blocker);
  if (!found) return json(200, { unlink: { ok: true, existed: false } });
  if (!/^\d{1,12}$/.test(found.id)) return json(200, { unlink: { ok: false, why: "the link had no usable id" } });
  const res = await api.asApp().requestJira(route`/rest/api/3/issueLink/${found.id}`, { method: "DELETE" });
  if (!res.ok) return json(200, { unlink: { ok: false, why: `Jira answered ${res.status} when unlinking` } });
  return json(200, { unlink: { ok: true, existed: true } });
}

// ── Sprint planning (Navigator, and Claude through CoderHelm) ─────────────────

/** Jira's error words for a refused request, short. */
async function refusedWords(res) {
  try {
    const v = await res.json();
    const parts = [...((v && v.errorMessages) || []), ...Object.values((v && v.errors) || {})];
    if (parts.length) return parts.join("; ").slice(0, 300);
  } catch (_) {
    // no JSON body: the status says enough
  }
  return "";
}

/**
 * The fields a plan changes, for some issues by key and, with `projects` and
 * `backlog`, the projects' backlog too. Also whether the site has a story
 * points and a Sprint field, and its priorities by name. Read-only.
 */
async function planReadHandler(req) {
  const ids = await siteFields();
  const read = async (jql, max) => {
    const res = await api.asApp().requestJira(route`/rest/api/3/search/jql`, {
      method: "POST",
      headers: { Accept: "application/json", "Content-Type": "application/json" },
      body: JSON.stringify({ jql, maxResults: max, fields: plan.planFields(ids) }),
    });
    if (!res.ok) return { why: `Jira answered ${res.status} to the plan read` };
    const found = await res.json();
    return { issues: ((found && found.issues) || []).map((raw) => plan.planIssueOf(raw, ids)) };
  };
  const out = { issues: [], backlog: [], sprints: [], fields: { points: Boolean(ids.points), sprint: Boolean(ids.sprint) }, priorities: [] };
  const byKeys = plan.planKeysJql(req.keys);
  if (byKeys) {
    const r = await read(byKeys, plan.MAX_PLAN_KEYS);
    if (r.why) return json(200, { issues: [], plan_read: { ok: false, why: r.why } });
    out.issues = r.issues;
  }
  if (req.backlog) {
    const jql = plan.backlogJql(req.projects);
    if (jql) {
      const r = await read(jql, plan.MAX_BACKLOG);
      if (r.why) return json(200, { issues: [], plan_read: { ok: false, why: r.why } });
      out.backlog = r.issues;
    }
  }
  // The sprints a move can name: the projects' open ones (read from their
  // issues, as Navigator's boards are) and every one the issues read are in.
  const seen = new Map();
  const keep = (list) => list.forEach((s) => seen.has(s.id) || seen.set(s.id, s));
  const probe = openSprintProbeJql(req.projects);
  if (probe && ids.sprint) {
    const res = await api.asApp().requestJira(route`/rest/api/3/search/jql`, {
      method: "POST",
      headers: { Accept: "application/json", "Content-Type": "application/json" },
      body: JSON.stringify({ jql: probe, maxResults: 100, fields: [ids.sprint] }),
    });
    if (res.ok) {
      const found = await res.json();
      for (const raw of (found && found.issues) || []) keep(plan.openSprintsOf(((raw && raw.fields) || {})[ids.sprint]));
    }
  }
  for (const i of [...out.issues, ...out.backlog]) keep(i.sprints);
  out.sprints = [...seen.values()];
  const pr = await api.asApp().requestJira(route`/rest/api/3/priority`);
  if (pr.ok) {
    const list = await pr.json();
    out.priorities = (Array.isArray(list) ? list : []).map((p) => String((p && p.name) || "")).filter(Boolean);
  }
  return json(200, { issues: [], plan_read: { ok: true, ...out } });
}

/**
 * One issue edit for a plan: assignee, priority, story points or sprint,
 * through the platform issue edit (write:jira-work). With `expect`, a field
 * someone changed in Jira since is left alone and the answer says which.
 * Answers what the fields were before.
 */
async function editHandler(edit) {
  const ids = await siteFields();
  const req = plan.editRequest(edit, ids);
  if (req.why) return json(200, { edit: { ok: false, why: req.why } });
  const res = await api.asApp().requestJira(route`/rest/api/3/issue/${req.key}?fields=${plan.planFields(ids).join(",")}`);
  if (!res.ok) return json(200, { edit: { ok: false, why: `Jira answered ${res.status} for ${req.key}` } });
  const before = plan.currentOf(await res.json(), ids);
  const changed = plan.changedSince(before, req.expect);
  if (changed.length) {
    return json(200, { edit: { ok: false, changed, before, why: `${req.key} changed in Jira since (${changed.join(", ")})` } });
  }
  const put = await api.asApp().requestJira(route`/rest/api/3/issue/${req.key}`, {
    method: "PUT",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    body: JSON.stringify({ fields: req.fields }),
  });
  if (!put.ok) {
    const words = await refusedWords(put);
    return json(200, { edit: { ok: false, status: put.status, before, why: `Jira answered ${put.status}${words ? `: ${words}` : ""}` } });
  }
  return json(200, { edit: { ok: true, key: req.key, before } });
}

/**
 * POST { forge_secret, keys: ["ABC-1", ...] } or { forge_secret, query: "words" }
 * or { forge_secret, mine: { account_id?, email? } }
 * or { forge_secret, sprint: { account_id } }
 * or { forge_secret, give: { key, label, account_id } }
 * or { forge_secret, team_sprint: { projects, kind?, sprint_id? } } (Navigator's board)
 * or { forge_secret, team_sprint: { projects, boards: true } }
 * or { forge_secret, team_sprint: { projects, pace: true } } (the last closed sprints' finished counts)
 * or { forge_secret, team_sprint: { projects, pace: true, finishes: true, next? } } (each finished ticket, dated)
 * or { forge_secret, link: { blocker, blocked } } or { forge_secret, unlink: { blocker, blocked } }
 * or { forge_secret, plan_read: { keys?, projects?, backlog? } } (sprint planning: the fields a plan changes)
 * or { forge_secret, edit: { key, set, expect? } } (sprint planning: assignee, priority, points, sprint)
 * → { issues: [{key, summary, type, status, assignee, priority, updated, created, comments, description, linked, links}] }
 *
 * By keys: each issue the app can read (release notes, Chat). By query: the
 * issues whose text matches, newest change first (Chat's ticket lookup). By
 * mine: what is waiting on one person (Chat's "what needs me"), with a `mine`
 * object that says whose it is; an older app version leaves `mine` out.
 */
exports.getIssuesHandler = async (request) => {
  try {
    const body = JSON.parse(request.body || "{}");
    if (!(await authorized(body))) return json(403, { error: "forbidden" });
    if (body.mine && typeof body.mine === "object") return await mineHandler(body.mine);
    if (body.sprint && typeof body.sprint === "object") return await sprintHandler(body.sprint);
    if (body.give && typeof body.give === "object") return await giveHandler(body.give);
    if (body.team_sprint && typeof body.team_sprint === "object") {
      if (body.team_sprint.pace && body.team_sprint.finishes) return await finishesHandler(body.team_sprint);
      if (body.team_sprint.pace) return await paceHandler(body.team_sprint);
      return body.team_sprint.boards ? await boardsHandler(body.team_sprint) : await teamSprintHandler(body.team_sprint);
    }
    if (body.link && typeof body.link === "object") return await linkHandler(body.link);
    if (body.unlink && typeof body.unlink === "object") return await unlinkHandler(body.unlink);
    if (body.plan_read && typeof body.plan_read === "object") return await planReadHandler(body.plan_read);
    if (body.edit && typeof body.edit === "object") return await editHandler(body.edit);
    let keys = (Array.isArray(body.keys) ? body.keys : [])
      .filter((k) => /^[A-Z][A-Z0-9]+-\d+$/.test(k))
      .slice(0, 50);
    const jql = jqlFor(body.query);
    if (!keys.length && jql) {
      const res = await api.asApp().requestJira(route`/rest/api/3/search/jql`, {
        method: "POST",
        headers: { Accept: "application/json", "Content-Type": "application/json" },
        body: JSON.stringify({ jql, maxResults: MAX_SEARCH, fields: ["summary"] }),
      });
      if (res.ok) {
        const found = await res.json();
        keys = ((found && found.issues) || []).map((i) => i.key).filter(Boolean).slice(0, MAX_SEARCH);
      }
    }
    const issues = [];
    for (const key of keys) {
      try {
        const issue = await readIssue(key);
        if (issue) issues.push(issue);
      } catch (_) {
        // skip this key
      }
    }
    return json(200, { issues });
  } catch (e) {
    console.error("getIssues error:", e);
    return json(500, { error: String(e.message || e) });
  }
};

exports.authorized = authorized;

exports.json = json;
