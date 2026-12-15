// Sprint planning from CoderHelm (Navigator, or Claude through CoderHelm's MCP
// tools): read the fields a plan changes, and write assignee, priority, story
// points and, when a person sends it, the sprint.
//
// Everything here uses the scopes the app already has (read:jira-work and
// write:jira-work): the issue search and the issue edit of Jira's platform
// REST API. Nothing calls Jira Software's agile API, which would need a
// new scope and so a major version every site admin must accept.
//
// Story points are a custom field whose id differs per site; it is found by
// `fieldIds` (issues.js) and a site without one is told so, never guessed.

const { projectKeys, openSprintOf } = require("./issues");

/** The most issues one plan read returns. */
const MAX_PLAN_KEYS = 50;
const MAX_BACKLOG = 50;

const KEY = /^[A-Z][A-Z0-9_]{0,19}-\d{1,9}$/;

/** Issue keys only, once each, at most 50. */
function planKeys(list) {
  const out = [];
  for (const k of Array.isArray(list) ? list : []) {
    const s = String(k || "");
    if (KEY.test(s) && !out.includes(s)) out.push(s);
  }
  return out.slice(0, MAX_PLAN_KEYS);
}

/** The JQL for some issues by key. */
function planKeysJql(keys) {
  const ok = planKeys(keys);
  if (!ok.length) return null;
  return `key in (${ok.join(", ")}) ORDER BY rank ASC`;
}

/**
 * The JQL for the projects' backlog: unfinished issues in no open sprint
 * (the backlog, and issues in sprints not started yet), in board order.
 */
function backlogJql(projects) {
  const keys = projectKeys(projects);
  if (!keys.length) return null;
  return `project in (${keys.map((k) => `"${k}"`).join(", ")}) AND (sprint is EMPTY OR sprint not in openSprints()) AND statusCategory != Done ORDER BY rank ASC`;
}

/** The fields a plan read asks Jira for. */
function planFields(ids) {
  return ["summary", "status", "assignee", "priority", ids && ids.points, ids && ids.sprint].filter(Boolean);
}

/** Every sprint an issue is in that isn't closed: { id, name, state }. */
function openSprintsOf(value) {
  return (Array.isArray(value) ? value : [])
    .filter((s) => s && typeof s === "object" && (s.state === "active" || s.state === "future"))
    .map((s) => ({ id: String(s.id), name: String(s.name || ""), state: String(s.state || "") }));
}

/** What a plan changes, as Jira has it now: the values an edit compares. */
function currentOf(raw, ids) {
  const f = (raw && raw.fields) || {};
  const sprint = ids && ids.sprint ? openSprintOf(f[ids.sprint]) : null;
  const pts = ids && ids.points ? f[ids.points] : null;
  return {
    assignee: (f.assignee && f.assignee.accountId) || null,
    priority: (f.priority && f.priority.name) || null,
    points: typeof pts === "number" ? pts : null,
    sprint: sprint && sprint.id !== null && sprint.id !== undefined ? String(sprint.id) : null,
  };
}

/** One issue as a plan reads it. Its text is data: only the title is sent. */
function planIssueOf(raw, ids) {
  const f = (raw && raw.fields) || {};
  const now = currentOf(raw, ids);
  const sprint = ids && ids.sprint ? openSprintOf(f[ids.sprint]) : null;
  return {
    key: raw.key,
    summary: f.summary || "",
    status: (f.status && f.status.name) || "",
    status_category: (f.status && f.status.statusCategory && f.status.statusCategory.key) || "",
    assignee_id: now.assignee || "",
    assignee: (f.assignee && f.assignee.displayName) || "",
    priority: now.priority || "",
    points: now.points,
    sprint: sprint ? { id: String(sprint.id), name: sprint.name, state: sprint.state } : null,
    sprints: ids && ids.sprint ? openSprintsOf(f[ids.sprint]) : [],
  };
}

/**
 * What an edit may write, checked before any call. `set` holds only the
 * fields to change: assignee (an account id, or null to unassign), priority
 * (a name), points (a number from 0 to 1000, or null) and sprint (a sprint
 * id, or null for the backlog). `expect` (same shape, optional) is what the
 * fields must still be: a field someone changed since is not overwritten.
 *
 * Returns { key, fields, expect } for the issue edit, or { why } in words.
 */
function editRequest(edit, ids) {
  const key = String((edit && edit.key) || "");
  if (!KEY.test(key)) return { why: "the request was not an issue key" };
  const set = (edit && edit.set) || {};
  if (typeof set !== "object" || Array.isArray(set)) return { why: "nothing to change was sent" };
  const fields = {};
  const names = Object.keys(set);
  if (!names.length) return { why: "nothing to change was sent" };
  for (const name of names) {
    const v = set[name];
    if (name === "assignee") {
      if (v === null) fields.assignee = null;
      else if (typeof v === "string" && /^[A-Za-z0-9:_-]{1,128}$/.test(v)) fields.assignee = { accountId: v };
      else return { why: "the assignee was not a Jira account id" };
    } else if (name === "priority") {
      if (typeof v !== "string" || !v.trim() || v.length > 60) return { why: "the priority was not a name" };
      fields.priority = { name: v.trim() };
    } else if (name === "points") {
      if (!ids || !ids.points) return { why: "this Jira site has no story points field" };
      if (v !== null && (typeof v !== "number" || !Number.isFinite(v) || v < 0 || v > 1000)) return { why: "the points were not a number from 0 to 1000" };
      fields[ids.points] = v;
    } else if (name === "sprint") {
      if (!ids || !ids.sprint) return { why: "this Jira site has no Sprint field CoderHelm can read" };
      if (v === null) fields[ids.sprint] = null;
      else if (typeof v === "string" && /^\d{1,9}$/.test(v)) fields[ids.sprint] = Number(v);
      else return { why: "the sprint was not a sprint id" };
    } else {
      return { why: `CoderHelm doesn't change ${name}` };
    }
  }
  const expect = edit && edit.expect && typeof edit.expect === "object" ? edit.expect : null;
  return { key, fields, expect };
}

/** The fields whose value in Jira is no longer what the edit expected. */
function changedSince(current, expect) {
  if (!expect) return [];
  return Object.keys(expect).filter((k) => k in current && (current[k] ?? null) !== (expect[k] ?? null));
}

module.exports = {
  MAX_PLAN_KEYS,
  MAX_BACKLOG,
  planKeys,
  planKeysJql,
  backlogJql,
  planFields,
  openSprintsOf,
  currentOf,
  planIssueOf,
  editRequest,
  changedSince,
};
