/**
 * CoderHelm's plan tickets: the operations the create-ticket trigger answers
 * when its body carries a `voyage` object (with the shared secret).
 *
 * CoderHelm plans work too big for one run as a list of items, each one a
 * story here. Before it makes anything it asks `check`; then `create` for
 * the epic and each story (with `parent`, never the old Epic Link field),
 * `link` for each "Blocks" link once both stories exist (`unlink` takes one
 * away when a person removes the rule in CoderHelm), and later
 * `transitions` and `transition` as each item's run starts, opens its pull
 * request and merges. `search` finds a story it already made (by its marker
 * label) or stories with the same titles; `get` reads stories a person
 * linked instead.
 *
 * Every answer carries `voyage: 1`, so CoderHelm tells this version from an
 * older app (which reads the body as a plain ticket and refuses it for
 * lacking a project and summary). A refusal is `{ ok: false, status, reason }`
 * with Jira's own words, and `retry_after` on a rate limit.
 *
 * Only the write scope the app already has (`write:jira-work`) is used: no
 * sprint or rank is ever set, so no Jira Software scope is needed. Epic sync
 * adds `epic`, `children`, `issues`, `edit` and `comment` (below).
 *
 * `deps` is `{ requestJira, route }` (the app's `api.asApp().requestJira`
 * and Forge's `route` tag), so this file is tested without Forge.
 */

const followups = require("./followups");
const { linkRequest, existingBlockLink } = require("./issues");

const PROJECT = /^[A-Z][A-Z0-9_]{0,19}$/;
const KEY = /^[A-Z][A-Z0-9_]{0,19}-[1-9][0-9]{0,9}$/;
const MARKER = /^ch-item-[0-9a-f]{12}$/;
const ID = /^[0-9]{1,12}$/;
/** Fields CoderHelm sets itself; `fields` can't set them again. */
const OWN = new Set(["project", "issuetype", "summary", "description", "parent", "labels", "reporter"]);
/** The most stories one title search reads. */
const MAX_SEARCH = 100;

const done = (obj) => ({ voyage: 1, ok: true, ...obj });
const refused = (status, reason, extra) => ({ voyage: 1, ok: false, status, reason: String(reason || "").slice(0, 300), ...(extra || {}) });

/** Jira's error text from a failed call, one line, at most 300 characters. */
async function jiraError(res) {
  const text = await res.text().catch(() => "");
  try {
    const v = JSON.parse(text);
    const parts = [...(v.errorMessages || []), ...Object.values(v.errors || {})];
    if (parts.length > 0) return parts.join("; ").slice(0, 300);
  } catch (_) {
    // not JSON: the text itself
  }
  return text.replace(/\s+/g, " ").trim().slice(0, 300) || `Jira answered ${res.status}`;
}

/** A refusal from a failed Jira answer, with Retry-After on a rate limit. */
async function fromJira(res) {
  const extra = {};
  if (res.status === 429 && res.headers && typeof res.headers.get === "function") {
    const s = parseInt(res.headers.get("retry-after") || "", 10);
    if (Number.isFinite(s)) extra.retry_after = s;
  }
  return refused(res.status, await jiraError(res), extra);
}

/** The story type to use: the one asked for, else Story, else Task. */
function pickStoryType(types, requested) {
  const list = (Array.isArray(types) ? types : []).filter((t) => t && !t.subtask && t.id);
  const name = (t) => String(t.name || "").toLowerCase();
  const want = String(requested || "").trim().toLowerCase();
  return (
    (want && list.find((t) => name(t) === want)) ||
    list.find((t) => name(t) === "story") ||
    list.find((t) => name(t) === "task") ||
    list.find((t) => name(t) !== "epic" && (t.hierarchyLevel === undefined || t.hierarchyLevel === 0)) ||
    null
  );
}

/** The epic type: named Epic, else the type one level above stories. */
function pickEpicType(types) {
  const list = (Array.isArray(types) ? types : []).filter((t) => t && t.id);
  return list.find((t) => String(t.name || "").toLowerCase() === "epic") || list.find((t) => t.hierarchyLevel === 1) || null;
}

/** The fields a create may carry from CoderHelm: custom and plain system ids only. */
function extraFields(fields) {
  const out = {};
  for (const [k, v] of Object.entries(fields || {})) {
    if (OWN.has(k)) continue;
    if (!/^(customfield_[0-9]{1,8}|[a-z][a-zA-Z]{1,30})$/.test(k)) continue;
    out[k] = v;
  }
  return out;
}

/** The labels a story carries: plain labels without spaces, never the trigger. */
function storyLabels(labels) {
  return (Array.isArray(labels) ? labels : [])
    .map((l) => String(l || "").trim())
    .filter((l) => l && !/\s/.test(l) && l.length <= 100)
    .filter((l) => l.toLowerCase() !== "coderhelm" && !l.toLowerCase().startsWith("coderhelm:"));
}

/** A search answer's issues as CoderHelm reads them. */
function foundIssues(issues) {
  return (Array.isArray(issues) ? issues : []).map((i) => {
    const f = i.fields || {};
    return {
      key: i.key,
      id: String(i.id || ""),
      summary: f.summary || "",
      status: (f.status && f.status.name) || "",
      category: (f.status && f.status.statusCategory && f.status.statusCategory.key) || "",
      description: followups.adfText(f.description, 4000),
    };
  });
}

/** The JQL of one search, or null when the request isn't safe to put in one. */
function searchJql(v) {
  const project = String(v.project || "");
  if (!PROJECT.test(project)) return null;
  if (v.label !== undefined) {
    return MARKER.test(String(v.label)) ? `project = "${project}" AND labels = "${v.label}" ORDER BY created DESC` : null;
  }
  return `project = "${project}" AND statusCategory != Done ORDER BY created DESC`;
}

async function search(v, { requestJira, route }) {
  const jql = searchJql(v);
  if (!jql) return refused(400, "the search needs a project key and a CoderHelm marker");
  const res = await requestJira(route`/rest/api/3/search/jql`, {
    method: "POST",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    body: JSON.stringify({ jql, maxResults: v.label ? 5 : MAX_SEARCH, fields: ["summary", "status", "description", "labels"] }),
  });
  if (!res.ok) return fromJira(res);
  return done({ issues: foundIssues((await res.json()).issues) });
}

async function get(v, { requestJira, route }) {
  const keys = (Array.isArray(v.keys) ? v.keys : []).filter((k) => KEY.test(String(k))).slice(0, 100);
  if (keys.length === 0) return done({ issues: [] });
  const res = await requestJira(route`/rest/api/3/search/jql`, {
    method: "POST",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    body: JSON.stringify({ jql: `key in (${keys.join(",")})`, maxResults: keys.length, fields: ["summary", "status", "description"] }),
  });
  if (!res.ok) return fromJira(res);
  return done({ issues: foundIssues((await res.json()).issues) });
}

/** The create screen's fields for one type (paged createmeta, every page). */
async function screenFields(project, typeId, { requestJira, route }) {
  const out = [];
  for (let start = 0; start < 1000; start += 50) {
    const res = await requestJira(route`/rest/api/3/issue/createmeta/${project}/issuetypes/${typeId}?startAt=${start}&maxResults=50`);
    if (!res.ok) return { error: await fromJira(res) };
    const page = await res.json();
    const list = page.fields || page.values || [];
    out.push(...list);
    if (list.length < 50 || out.length >= (page.total || 0)) break;
  }
  return { fields: out };
}

/** The permissions in `needed` that `answer` (mypermissions) doesn't grant. */
function missingOf(answer, needed) {
  return followups.missingPermissions(answer, needed);
}

/**
 * What the app can say about the person's own permissions: nothing. Reading
 * another user's permissions needs Jira's read:jira-user scope, which the
 * app doesn't ask for (a new scope would make every site's admin approve the
 * update). Jira's own refusal at create time names what the person lacks.
 */
const PERSON_UNCHECKED = "Jira doesn't let the app read other people's permissions.";

async function check(v, deps) {
  const { requestJira, route } = deps;
  const project = String(v.project || "");
  if (!PROJECT.test(project)) return refused(400, "the project key isn't a Jira project key");
  const pr = await requestJira(route`/rest/api/3/project/${project}`);
  if (!pr.ok) return fromJira(pr);
  const p = await pr.json();
  const types = await requestJira(route`/rest/api/3/issue/createmeta/${project}/issuetypes`);
  if (!types.ok) return fromJira(types);
  const typesBody = await types.json();
  const list = typesBody.issueTypes || typesBody.values || [];
  const story = pickStoryType(list, v.issue_type);
  const epic = pickEpicType(list);
  if (!story) return refused(400, `${project} has no issue type CoderHelm can make stories as`);
  const sf = await screenFields(project, story.id, deps);
  if (sf.error) return sf.error;
  const ef = epic ? await screenFields(project, epic.id, deps) : { fields: [] };
  const appNeeds = Array.isArray(v.app_permissions) ? v.app_permissions.filter((x) => /^[A-Z_]{3,40}$/.test(x)) : [];
  const perms = await requestJira(route`/rest/api/3/mypermissions?projectKey=${project}&permissions=${appNeeds.join(",")}`);
  if (!perms.ok) return fromJira(perms);
  const appMissing = missingOf(await perms.json(), appNeeds);
  const person = { checked: false, why: v.account_id ? PERSON_UNCHECKED : "No Jira account is linked to you in CoderHelm." };
  return done({
    project: { key: p.key, id: String(p.id || ""), name: p.name || "" },
    issue_type: { id: String(story.id), name: story.name || "" },
    epic_type: epic ? { id: String(epic.id), name: epic.name || "" } : null,
    fields: sf.fields,
    epic_fields: ef.fields || [],
    app_missing: appMissing,
    person,
  });
}

async function create(v, { requestJira, route }) {
  const project = String(v.project || "");
  if (!PROJECT.test(project)) return refused(400, "the project key isn't a Jira project key");
  if (!ID.test(String(v.issue_type_id || ""))) return refused(400, "no issue type was given");
  const summary = String(v.summary || "").trim().slice(0, 254);
  if (!summary) return refused(400, "a story needs a summary");
  if (v.parent !== undefined && v.parent !== null && !KEY.test(String(v.parent))) return refused(400, "the parent isn't an issue key");
  const fields = {
    ...extraFields(v.fields),
    project: { key: project },
    issuetype: { id: String(v.issue_type_id) },
    summary,
    labels: storyLabels(v.labels),
  };
  if (v.description) fields.description = followups.descriptionAdf(v.description);
  if (v.parent) fields.parent = { key: String(v.parent) };
  const res = await requestJira(route`/rest/api/3/issue`, {
    method: "POST",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    body: JSON.stringify({ fields }),
  });
  if (!res.ok) return fromJira(res);
  const made = await res.json();
  return done({ key: made.key, id: String(made.id || "") });
}

async function link(v, { requestJira, route }) {
  const req = linkRequest(v);
  if (!req) return refused(400, "the link needs two different issue keys");
  const have = await requestJira(route`/rest/api/3/issue/${req.blocked}?fields=issuelinks`);
  if (!have.ok) return fromJira(have);
  if (existingBlockLink(await have.json(), req.blocker)) return done({ existed: true });
  const res = await requestJira(route`/rest/api/3/issueLink`, {
    method: "POST",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    // The inward side "is blocked by" the outward side's issue.
    body: JSON.stringify({ type: { name: "Blocks" }, inwardIssue: { key: req.blocked }, outwardIssue: { key: req.blocker } }),
  });
  if (!res.ok) return fromJira(res);
  return done({ existed: false });
}

// Takes away the "Blocks" link `blocker` -> `blocked`, when a person removes
// the "starts after" rule in CoderHelm. The link's id is read from the
// blocked issue's links; no link there means nothing to do.
async function unlink(v, { requestJira, route }) {
  const req = linkRequest(v);
  if (!req) return refused(400, "the link needs two different issue keys");
  const have = await requestJira(route`/rest/api/3/issue/${req.blocked}?fields=issuelinks`);
  if (!have.ok) return fromJira(have);
  const found = existingBlockLink(await have.json(), req.blocker);
  if (!found || !ID.test(found.id)) return done({ existed: false });
  const res = await requestJira(route`/rest/api/3/issueLink/${found.id}`, { method: "DELETE" });
  if (!res.ok) return fromJira(res);
  return done({ existed: true });
}

async function transitions(v, { requestJira, route }) {
  const key = String(v.key || "");
  if (!KEY.test(key)) return refused(400, "not an issue key");
  const st = await requestJira(route`/rest/api/3/issue/${key}?fields=status`);
  if (!st.ok) return fromJira(st);
  const status = ((await st.json()).fields || {}).status || {};
  const res = await requestJira(route`/rest/api/3/issue/${key}/transitions?expand=transitions.fields`);
  if (!res.ok) return fromJira(res);
  const body = await res.json();
  return done({
    status: status.name || "",
    category: (status.statusCategory && status.statusCategory.key) || "",
    transitions: (body.transitions || []).map((t) => ({
      id: String(t.id),
      name: t.name || "",
      to: { name: (t.to && t.to.name) || "", statusCategory: { key: (t.to && t.to.statusCategory && t.to.statusCategory.key) || "" } },
      // The transition screen's fields: CoderHelm fills only a resolution.
      fields: screenOf(t.fields),
    })),
  });
}

/** A transition screen's fields: required or not, a default, the allowed names. */
function screenOf(fields) {
  const out = {};
  for (const [id, f] of Object.entries(fields || {})) {
    out[id] = {
      required: f && f.required === true,
      hasDefaultValue: f && f.hasDefaultValue === true,
      allowedValues: (Array.isArray(f && f.allowedValues) ? f.allowedValues : []).map((a) => ({ name: (a && (a.name || a.value)) || "" })),
    };
  }
  return out;
}

async function transition(v, { requestJira, route }) {
  const key = String(v.key || "");
  if (!KEY.test(key) || !ID.test(String(v.id || ""))) return refused(400, "not an issue key and a transition");
  const body = { transition: { id: String(v.id) } };
  if (typeof v.resolution === "string" && v.resolution.trim()) body.fields = { resolution: { name: v.resolution.trim().slice(0, 60) } };
  const res = await requestJira(route`/rest/api/3/issue/${key}/transitions`, {
    method: "POST",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) return fromJira(res);
  return done({});
}

/**
 * Sets the issue's assignee to a person's Jira account (`account_id`), or
 * clears it (`account_id` null). Jira notifies the person itself. The app
 * needs "Assign work items" in the project and the person must be assignable;
 * Jira's own refusal is passed back as it is.
 */
async function assign(v, { requestJira, route }) {
  const key = String(v.key || "");
  if (!KEY.test(key)) return refused(400, "not an issue key");
  const id = v.account_id == null ? null : String(v.account_id);
  if (id !== null && !/^[A-Za-z0-9:_-]{6,128}$/.test(id)) return refused(400, "not a Jira account id");
  const res = await requestJira(route`/rest/api/3/issue/${key}/assignee`, {
    method: "PUT",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    body: JSON.stringify({ accountId: id }),
  });
  if (!res.ok) return fromJira(res);
  return done({});
}

// ── Epic sync ────────────────────────────────────────────────────────────────
//
// CoderHelm keeps a plan in step with an epic: it reads the epic and its
// children (by rank, a page at a time), where an issue went when it left,
// and writes back only a summary or description of a story it made, a
// comment, or a status move. Reads and writes use the scopes the app
// already has (read:jira-work, write:jira-work): the rank is read, never
// set (setting it needs Jira Software's write:issue:jira-software).

/** Children per page. */
const PAGE = 100;

/** The site's Rank and story points field ids, by their names. */
async function sprintFields({ requestJira, route }) {
  const res = await requestJira(route`/rest/api/3/field`);
  if (!res.ok) return { rank: null, points: [] };
  const list = await res.json();
  const name = (f) => String((f && f.name) || "").toLowerCase();
  const rank = (Array.isArray(list) ? list : []).find((f) => name(f) === "rank");
  const points = (Array.isArray(list) ? list : [])
    .filter((f) => ["story points", "story point estimate"].includes(name(f)) || String((f.schema && f.schema.custom) || "").endsWith("jsw-story-points"))
    .map((f) => f.id);
  return { rank: rank ? rank.id : null, points };
}

/** One child as CoderHelm reads it; the description stays in Jira's own format. */
function childOf(i, ids) {
  const f = i.fields || {};
  const it = f.issuetype || {};
  const points = (ids.points || []).map((id) => f[id]).find((x) => typeof x === "number");
  return {
    key: i.key,
    summary: f.summary || "",
    description: f.description || null,
    status: (f.status && f.status.name) || "",
    category: (f.status && f.status.statusCategory && f.status.statusCategory.key) || "",
    resolution: (f.resolution && f.resolution.name) || "",
    assignee: f.assignee ? { displayName: f.assignee.displayName || "", accountId: f.assignee.accountId || "" } : null,
    issue_type: it.name || "",
    hierarchy: typeof it.hierarchyLevel === "number" ? it.hierarchyLevel : it.subtask ? -1 : 0,
    parent: (f.parent && f.parent.key) || "",
    rank: (ids.rank && typeof f[ids.rank] === "string" && f[ids.rank]) || "",
    points: typeof points === "number" ? points : null,
    blocked_by: (Array.isArray(f.issuelinks) ? f.issuelinks : [])
      .filter((l) => l && l.type && String(l.type.name || "").toLowerCase() === "blocks" && l.inwardIssue && l.inwardIssue.key)
      .map((l) => l.inwardIssue.key),
  };
}

async function epic(v, { requestJira, route }) {
  const key = String(v.key || "");
  if (!KEY.test(key)) return refused(400, "not an issue key");
  const res = await requestJira(route`/rest/api/3/issue/${key}?fields=summary,status,issuetype,project`);
  if (!res.ok) return fromJira(res);
  const f = (await res.json()).fields || {};
  const it = f.issuetype || {};
  const level = typeof it.hierarchyLevel === "number" ? it.hierarchyLevel : String(it.name || "").toLowerCase() === "epic" ? 1 : 0;
  if (level < 1) return refused(400, `${key} is a ${it.name || "issue"}, not an epic`);
  const projectKey = (f.project && f.project.key) || key.split("-")[0];
  const pr = await requestJira(route`/rest/api/3/project/${projectKey}`);
  const p = pr.ok ? await pr.json() : {};
  return done({
    epic: {
      key,
      summary: f.summary || "",
      status: (f.status && f.status.name) || "",
      category: (f.status && f.status.statusCategory && f.status.statusCategory.key) || "",
      project: { key: projectKey, style: p.style || "", archived: p.archived === true },
    },
  });
}

/** The fields a child read asks for. */
function childFields(ids) {
  return ["summary", "description", "status", "resolution", "assignee", "issuetype", "parent", "issuelinks", ...(ids.rank ? [ids.rank] : []), ...(ids.points || [])];
}

async function children(v, deps) {
  const { requestJira, route } = deps;
  const key = String(v.key || "");
  if (!KEY.test(key)) return refused(400, "not an issue key");
  const ids = await sprintFields(deps);
  const page = typeof v.page === "string" && /^[A-Za-z0-9+/=_-]{1,2000}$/.test(v.page) ? v.page : undefined;
  // `parent` covers both team-managed and company-managed projects (the
  // old Epic Link field was folded into it); a site that still refuses it
  // is asked by Epic Link.
  const order = ids.rank ? " ORDER BY Rank ASC" : " ORDER BY created ASC";
  const ask = async (jql) =>
    requestJira(route`/rest/api/3/search/jql`, {
      method: "POST",
      headers: { Accept: "application/json", "Content-Type": "application/json" },
      body: JSON.stringify({ jql, maxResults: PAGE, fields: childFields(ids), ...(page ? { nextPageToken: page } : {}) }),
    });
  let res = await ask(`parent = ${key}${order}`);
  if (res.status === 400) res = await ask(`"Epic Link" = ${key}${order}`);
  if (!res.ok) return fromJira(res);
  const body = await res.json();
  const issues = (body.issues || []).map((i) => childOf(i, ids)).filter((c) => c.hierarchy >= 0);
  return done({ issues, next: body.isLast === false || body.nextPageToken ? body.nextPageToken || null : null });
}

/** Where issues are: their parent and type, or Jira's 404 or 403. */
async function issues(v, { requestJira, route }) {
  const keys = (Array.isArray(v.keys) ? v.keys : []).filter((k) => KEY.test(String(k))).slice(0, 50);
  const out = [];
  for (const key of keys) {
    const res = await requestJira(route`/rest/api/3/issue/${key}?fields=parent,issuetype`);
    if (!res.ok) {
      out.push({ key, found: false, status: res.status === 404 ? 404 : 403 });
      continue;
    }
    const f = (await res.json()).fields || {};
    const it = f.issuetype || {};
    out.push({
      key,
      found: true,
      status: 200,
      parent: (f.parent && f.parent.key) || "",
      issue_type: it.name || "",
      hierarchy: typeof it.hierarchyLevel === "number" ? it.hierarchyLevel : it.subtask ? -1 : 0,
    });
  }
  return done({ issues: out });
}

/** A story's summary and description, from CoderHelm (stories it made). */
async function edit(v, { requestJira, route }) {
  const key = String(v.key || "");
  if (!KEY.test(key)) return refused(400, "not an issue key");
  const fields = {};
  if (typeof v.summary === "string" && v.summary.trim()) fields.summary = v.summary.trim().slice(0, 254);
  if (typeof v.description === "string") fields.description = followups.descriptionAdf(v.description);
  if (Object.keys(fields).length === 0) return done({});
  const res = await requestJira(route`/rest/api/3/issue/${key}?notifyUsers=false`, {
    method: "PUT",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    body: JSON.stringify({ fields }),
  });
  if (!res.ok) return fromJira(res);
  return done({});
}

async function comment(v, { requestJira, route }) {
  const key = String(v.key || "");
  const text = String(v.text || "").trim().slice(0, 4000);
  if (!KEY.test(key) || !text) return refused(400, "a comment needs an issue key and text");
  const res = await requestJira(route`/rest/api/3/issue/${key}/comment`, {
    method: "POST",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    body: JSON.stringify({ body: followups.descriptionAdf(text) }),
  });
  if (!res.ok) return fromJira(res);
  return done({});
}

// ── The team's open epics ────────────────────────────────────────────────────
//
// CoderHelm brings a team's open epics into Voyages: one voyage per epic,
// synced with it, that runs nothing until a person starts it. `epics` lists
// the open epics of the projects the team uses with CoderHelm, a page at a
// time (oldest first, so a new epic lands on the last page and paging never
// skips one). It only reads (read:jira-work).

/** Epics per page. */
const EPIC_PAGE = 100;
/** The most projects one read names. */
const MAX_PROJECTS = 50;

/** The JQL of one epics read, or null when no project key is safe to put in it. */
function epicsJql(projects) {
  const keys = [...new Set((Array.isArray(projects) ? projects : []).map((p) => String(p || "").trim().toUpperCase()))]
    .filter((p) => PROJECT.test(p))
    .slice(0, MAX_PROJECTS);
  if (keys.length === 0) return null;
  const list = keys.map((k) => `"${k}"`).join(",");
  return `project in (${list}) AND issuetype = Epic AND statusCategory != Done ORDER BY created ASC`;
}

/** One epic as CoderHelm reads it. */
function epicOf(i) {
  const f = i.fields || {};
  const it = f.issuetype || {};
  return {
    key: i.key,
    summary: f.summary || "",
    status: (f.status && f.status.name) || "",
    category: (f.status && f.status.statusCategory && f.status.statusCategory.key) || "",
    project: (f.project && f.project.key) || String(i.key || "").split("-")[0],
    hierarchy: typeof it.hierarchyLevel === "number" ? it.hierarchyLevel : String(it.name || "").toLowerCase() === "epic" ? 1 : 0,
  };
}

async function epics(v, { requestJira, route }) {
  const jql = epicsJql(v.projects);
  if (!jql) return refused(400, "the read needs at least one Jira project key");
  const page = typeof v.page === "string" && /^[A-Za-z0-9+/=_-]{1,2000}$/.test(v.page) ? v.page : undefined;
  const res = await requestJira(route`/rest/api/3/search/jql`, {
    method: "POST",
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    body: JSON.stringify({ jql, maxResults: EPIC_PAGE, fields: ["summary", "status", "issuetype", "project"], ...(page ? { nextPageToken: page } : {}) }),
  });
  if (!res.ok) return fromJira(res);
  const body = await res.json();
  const list = (body.issues || []).map(epicOf).filter((e) => e.key && e.hierarchy >= 1);
  return done({ epics: list, next: body.isLast === false || body.nextPageToken ? body.nextPageToken || null : null });
}

const OPS = { check, search, get, create, link, unlink, transitions, transition, assign, epic, children, issues, edit, comment, epics };

/** Answers one `voyage` operation. */
async function voyageOp(v, deps) {
  const op = OPS[(v && v.op) || ""];
  if (!op) return refused(400, "unknown operation");
  try {
    return await op(v, deps);
  } catch (e) {
    return refused(500, (e && e.message) || "the app failed");
  }
}

module.exports = {
  voyageOp,
  pickStoryType,
  pickEpicType,
  extraFields,
  storyLabels,
  searchJql,
  foundIssues,
  childOf,
  epicsJql,
  epicOf,
};
