/**
 * Issues as CoderHelm reads them through the app's get-issues trigger: by key
 * (release notes, Chat) or by a text search (Chat's ticket lookup). Pure
 * helpers, so they are tested without Forge.
 */

/** The most issues one text search returns. */
const MAX_SEARCH = 8;
/** The newest comments sent back per issue, and the characters kept of each. */
const MAX_ISSUE_COMMENTS = 3;
const MAX_COMMENT_CHARS = 600;
/** The characters of a description sent back (the fit checklist reads it). */
const MAX_DESCRIPTION_CHARS = 4000;

/** The words of an Atlassian document (a comment body), in reading order. */
function adfText(node) {
  if (!node) return "";
  if (typeof node === "string") return node;
  if (node.type === "text") return node.text || "";
  const parts = (Array.isArray(node.content) ? node.content : []).map(adfText);
  const block = ["paragraph", "heading", "listItem", "codeBlock", "blockquote"].includes(node.type);
  return parts.join("") + (block ? "\n" : "");
}

/**
 * The JQL for a text search: the words as one phrase-free text match, newest
 * change first. Quotes and backslashes are taken out so the words can't end
 * the string and add their own clauses.
 */
function jqlFor(query) {
  const words = String(query || "")
    .replace(/["\\]/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 200);
  if (!words) return "";
  return `text ~ "${words}" ORDER BY updated DESC`;
}

/**
 * The account ids an Atlassian document mentions (`@Name` nodes), each once,
 * in reading order. A mention is a node of type "mention" whose `attrs.id`
 * is the person's account id.
 */
function adfMentions(node, out = []) {
  if (!node || typeof node !== "object") return out;
  if (node.type === "mention" && node.attrs && typeof node.attrs.id === "string" && node.attrs.id) {
    if (!out.includes(node.attrs.id)) out.push(node.attrs.id);
  }
  for (const child of Array.isArray(node.content) ? node.content : []) adfMentions(child, out);
  return out;
}

/**
 * The account id in a Jira user object, or "" when there is none. Jira user
 * objects carry `accountId`; anything else (an old payload) has no id.
 */
function accountIdOf(user) {
  return (user && typeof user.accountId === "string" && user.accountId) || "";
}

/**
 * The JQL for "what is waiting on this person": the open issues assigned to
 * them, most important and newest change first; and the open issues they
 * watch or reported that changed lately (where they may be asked something).
 * The account id is checked to be an account id, so it can't end the string.
 */
function mineJql(accountId) {
  const id = String(accountId || "");
  if (!/^[A-Za-z0-9:-]{8,128}$/.test(id)) return null;
  return {
    assigned: `assignee = "${id}" AND statusCategory != Done ORDER BY priority DESC, updated DESC`,
    involved: `(watcher = "${id}" OR reporter = "${id}") AND statusCategory != Done AND updated >= -14d ORDER BY updated DESC`,
  };
}

/** The most linked tickets sent back per issue. */
const MAX_LINKED = 12;

/**
 * Every issue link of an issue (blocks, relates to, duplicates...): the other
 * ticket's key, summary and status, and the link's words from this ticket's
 * side ("blocks", "is blocked by", "relates to").
 */
function linkedOf(raw) {
  const links = (raw && raw.fields && raw.fields.issuelinks) || [];
  const out = [];
  for (const l of Array.isArray(links) ? links : []) {
    if (!l || !l.type) continue;
    const other = l.outwardIssue || l.inwardIssue;
    if (!other || !other.key) continue;
    const words = l.outwardIssue ? l.type.outward : l.type.inward;
    const f = other.fields || {};
    out.push({
      key: String(other.key),
      relation: String(words || l.type.name || "").toLowerCase(),
      summary: String(f.summary || ""),
      status: (f.status && f.status.name) || "",
    });
    if (out.length >= MAX_LINKED) break;
  }
  return out;
}

/** One issue as CoderHelm reads it, from the issue REST API's shape. */
function issueOf(raw, links) {
  const f = (raw && raw.fields) || {};
  const comments = ((f.comment && f.comment.comments) || [])
    .slice(-MAX_ISSUE_COMMENTS)
    .map((c) => ({
      author: (c.author && c.author.displayName) || "",
      // Who wrote it and who it mentions, as account ids, so CoderHelm can
      // tell a question to a person they haven't answered yet.
      author_id: accountIdOf(c.author),
      mentions: adfMentions(c.body),
      created: c.created || "",
      text: adfText(c.body).trim().slice(0, MAX_COMMENT_CHARS),
    }));
  return {
    key: raw.key,
    summary: f.summary || "",
    type: (f.issuetype && f.issuetype.name) || "",
    status: (f.status && f.status.name) || "",
    // "new", "indeterminate" or "done": where the status sits in the workflow.
    status_category: (f.status && f.status.statusCategory && f.status.statusCategory.key) || "",
    assignee: (f.assignee && f.assignee.displayName) || "",
    assignee_id: accountIdOf(f.assignee),
    reporter_id: accountIdOf(f.reporter),
    priority: (f.priority && f.priority.name) || "",
    due: f.duedate || "",
    updated: f.updated || "",
    created: f.created || "",
    comments,
    // The description's words, as long as the sprint read keeps them.
    description: adfText(f.description).trim().slice(0, MAX_DESCRIPTION_CHARS),
    // Other tickets linked to this one, each with how.
    linked: linkedOf(raw),
    // Links on the issue to pull requests and branches (remote links).
    links: (links || [])
      .map((l) => ({ title: (l.object && l.object.title) || "", url: (l.object && l.object.url) || "" }))
      .filter((l) => /^https:\/\//.test(l.url))
      .slice(0, 10),
  };
}

/** The most issues one "what is waiting on me" read returns, of each kind. */
const MAX_MINE = 15;

// ── The person's open sprint (CoderHelm's For you page) ─────────────────────

/** The most sprint issues one read returns. */
const MAX_SPRINT = 50;

/**
 * The JQL for "my open sprint": the person's unfinished issues in every open
 * sprint, in board order. The app runs as itself (asApp), where
 * currentUser() would be the app, so the account id is written in; it is
 * checked to be an account id first, so it can't end the string.
 */
function sprintJql(accountId) {
  const id = String(accountId || "");
  if (!/^[A-Za-z0-9:-]{8,128}$/.test(id)) return null;
  return `assignee = "${id}" AND sprint in openSprints() AND statusCategory != Done ORDER BY rank ASC`;
}

/**
 * The site's story point and sprint fields, from GET /rest/api/3/field.
 * Their ids differ per site (customfield_10016 on one, 10026 on another), so
 * they are found by their type: Jira Software's story points (or a number
 * field named "Story points" / "Story point estimate") and its sprint field.
 */
function fieldIds(fields) {
  const list = Array.isArray(fields) ? fields : [];
  const custom = (f) => (f && f.schema && f.schema.custom) || "";
  const points =
    list.find((f) => custom(f).endsWith(":jsw-story-points")) ||
    list.find((f) => /^story points?( estimate)?$/i.test(String((f && f.name) || "").trim()) && f.schema && f.schema.type === "number") ||
    null;
  const sprint = list.find((f) => custom(f) === "com.pyxis.greenhopper.jira:gh-sprint") || null;
  return { points: points ? points.id : null, sprint: sprint ? sprint.id : null };
}

/** The open sprint an issue is in (the active one when it is in several). */
function openSprintOf(value) {
  const all = (Array.isArray(value) ? value : []).filter((s) => s && typeof s === "object");
  const open = all.filter((s) => s.state === "active");
  const s = open[0] || all.find((x) => x.state === "future") || null;
  if (!s) return null;
  return { id: s.id || null, name: String(s.name || ""), state: String(s.state || ""), end_date: String(s.endDate || "") };
}

/** One sprint issue as the fit checklist reads it. */
function sprintIssueOf(raw, ids) {
  const f = (raw && raw.fields) || {};
  const pts = ids && ids.points ? f[ids.points] : null;
  return {
    key: raw.key,
    summary: f.summary || "",
    type: (f.issuetype && f.issuetype.name) || "",
    status: (f.status && f.status.name) || "",
    status_category: (f.status && f.status.statusCategory && f.status.statusCategory.key) || "",
    priority: (f.priority && f.priority.name) || "",
    assignee_id: accountIdOf(f.assignee),
    labels: Array.isArray(f.labels) ? f.labels.filter((l) => typeof l === "string").slice(0, 30) : [],
    components: (Array.isArray(f.components) ? f.components : []).map((c) => (c && c.name) || "").filter(Boolean).slice(0, 10),
    points: typeof pts === "number" && Number.isFinite(pts) ? pts : null,
    description: adfText(f.description).trim().slice(0, MAX_DESCRIPTION_CHARS),
    sprint: ids && ids.sprint ? openSprintOf(f[ids.sprint]) : null,
    updated: f.updated || "",
  };
}

/**
 * What "Give to CoderHelm" may do to an issue, checked before any call: a
 * real key, the team's trigger label (letters, digits and : / . _ -), and
 * the giver's account id. `null` when any is wrong.
 */
function giveRequest(give) {
  const key = String((give && give.key) || "");
  const label = String((give && give.label) || "");
  const accountId = String((give && give.account_id) || "");
  if (!/^[A-Z][A-Z0-9_]{0,19}-\d{1,7}$/.test(key)) return null;
  if (!/^[A-Za-z0-9_:\/.-]{1,100}$/.test(label)) return null;
  if (!/^[A-Za-z0-9:-]{8,128}$/.test(accountId)) return null;
  return { key, label, accountId };
}

/**
 * The label updates that make Jira send the change CoderHelm starts on: an
 * add, or (when the label is already there, from an earlier run) a remove
 * then an add, since an unchanged label sends no event.
 */
function labelSteps(labels, label) {
  const has = (Array.isArray(labels) ? labels : []).includes(label);
  return has ? [{ remove: label }, { add: label }] : [{ add: label }];
}

/** The fields a sprint read asks Jira for. */
function sprintFields(ids) {
  const base = ["summary", "issuetype", "status", "priority", "assignee", "labels", "components", "description", "updated"];
  return [...base, ...[ids && ids.points, ids && ids.sprint].filter(Boolean)];
}

// ── The team's sprint or board (CoderHelm's Navigator page) ────────────────────

/** Pages one team read goes through, and issues per page: at most 200 issues. */
const MAX_TEAM_PAGES = 4;
const TEAM_PAGE_SIZE = 50;
/** The most projects one read asks about. */
const MAX_TEAM_PROJECTS = 20;

/** Jira project keys that are keys, each once, so they can't end the JQL string. */
function projectKeys(list) {
  const out = [];
  for (const p of Array.isArray(list) ? list : []) {
    const k = String(p || "");
    if (/^[A-Z][A-Z0-9_]{0,19}$/.test(k) && !out.includes(k)) out.push(k);
  }
  return out.slice(0, MAX_TEAM_PROJECTS);
}

/**
 * The JQL for a team's board. A scrum board: every unfinished issue of the
 * projects in the sprint (the open sprints, or one sprint by its numeric id),
 * in board order. A kanban board (no sprints): every unfinished issue, in board
 * order. No Jira Software scope is used: it is all JQL over the scope the app
 * already has.
 */
function teamSprintJql(projects, kind, sprintId) {
  const keys = projectKeys(projects);
  if (!keys.length) return null;
  const inProjects = `project in (${keys.map((k) => `"${k}"`).join(", ")})`;
  if (kind === "kanban") return `${inProjects} AND statusCategory != Done ORDER BY rank ASC`;
  if (sprintId !== undefined && sprintId !== null && sprintId !== "" && sprintId !== "active") {
    const id = String(sprintId);
    if (!/^\d{1,9}$/.test(id)) return null;
    return `${inProjects} AND sprint = ${id} ORDER BY rank ASC`;
  }
  return `${inProjects} AND sprint in openSprints() AND statusCategory != Done ORDER BY rank ASC`;
}

/**
 * The JQL that says whether the projects have an open sprint at all: the
 * open sprints' issues of every status, Done included. A sprint whose issues
 * are all Done (the end of a sprint) or that nobody filled yet is still a
 * sprint, not a board without one.
 */
function openSprintProbeJql(projects) {
  const keys = projectKeys(projects);
  if (!keys.length) return null;
  return `project in (${keys.map((k) => `"${k}"`).join(", ")}) AND sprint in openSprints() ORDER BY rank ASC`;
}

// ── The team's pace (what Navigator's forecast is worked out from) ───────────

/**
 * The most past sprints one pace read returns, and how far back (days). More
 * than CoderHelm uses: a project often runs several teams' sprints side by
 * side, and it picks the ones of the team whose sprint is on the page.
 */
const PACE_SPRINTS = 12;
const PACE_LOOKBACK_DAYS = 120;

/**
 * The JQL for the issues the team finished in its past sprints: closed
 * sprints only, resolved inside the look-back, so the read stays small.
 */
function paceJql(projects) {
  const keys = projectKeys(projects);
  if (!keys.length) return null;
  return `project in (${keys.map((k) => `"${k}"`).join(", ")}) AND sprint in closedSprints() AND resolutiondate >= -${PACE_LOOKBACK_DAYS}d ORDER BY resolutiondate DESC`;
}

/** An ISO time as milliseconds, 0 when it is not one. */
function msOf(value) {
  const t = Date.parse(String(value || ""));
  return Number.isFinite(t) ? t : 0;
}

/**
 * Per past sprint, how many issues were finished while it ran: an issue counts
 * for a closed sprint it was in when it was resolved between that sprint's
 * start and its close. Returns the newest `PACE_SPRINTS` sprints with start,
 * end (unix seconds) and the count. A sprint that began before `from` (ms, how
 * far back the read went) is left out: only part of its issues were read, and
 * its count would be too low.
 */
function paceOf(rawIssues, sprintFieldId, from = 0) {
  const bySprint = new Map();
  for (const raw of Array.isArray(rawIssues) ? rawIssues : []) {
    const f = (raw && raw.fields) || {};
    const resolved = msOf(f.resolutiondate);
    const sprints = sprintFieldId && Array.isArray(f[sprintFieldId]) ? f[sprintFieldId] : [];
    for (const s of sprints) {
      if (!s || typeof s !== "object" || s.state !== "closed" || s.id === undefined || s.id === null) continue;
      const start = msOf(s.startDate);
      const end = msOf(s.completeDate) || msOf(s.endDate);
      if (!start || !end || end <= start || start < from) continue;
      const row = bySprint.get(s.id) || { id: s.id, name: String(s.name || ""), start: Math.floor(start / 1000), end: Math.floor(end / 1000), done: 0 };
      // A day of slack: a ticket closed as the sprint is closed still counts.
      if (resolved && resolved >= start && resolved <= end + 86400000) row.done += 1;
      bySprint.set(s.id, row);
    }
  }
  return [...bySprint.values()].sort((a, b) => b.end - a.end).slice(0, PACE_SPRINTS);
}

/**
 * The JQL for each ticket the team finished lately, newest first. Finished is
 * the done part of the workflow, not a resolution: some workflows never set
 * one. The date it moved there is Jira's own, so no changelog is searched.
 */
function finishedJql(projects) {
  const keys = projectKeys(projects);
  if (!keys.length) return null;
  return `project in (${keys.map((k) => `"${k}"`).join(", ")}) AND sprint in closedSprints() AND statusCategory = Done AND statusCategoryChangedDate >= -${PACE_LOOKBACK_DAYS}d ORDER BY statusCategoryChangedDate DESC`;
}

/** The same for a site whose Jira refuses that date: resolved tickets only. */
function resolvedJql(projects) {
  const jql = paceJql(projects);
  return jql && jql.replace(" AND resolutiondate", " AND statusCategory = Done AND resolutiondate");
}

/** The fields a finished ticket is read from. */
const finishedFields = (ids) => ["resolutiondate", "statuscategorychangedate", "assignee", "created", ids.sprint];

/**
 * Who had the issue at `at` (ms), as an account id: a ticket handed on after
 * it was finished stays with who finished it. "" for nobody and for an app
 * (CoderHelm itself), so CoderHelm can credit who gave it the ticket.
 */
function holderAt(raw, at) {
  const now = (raw && raw.fields && raw.fields.assignee) || null;
  const histories = (raw && raw.changelog && raw.changelog.histories) || [];
  let first = Infinity;
  let was = null;
  for (const h of Array.isArray(histories) ? histories : []) {
    const t = msOf(h && h.created);
    if (!t || t <= at || t >= first) continue;
    const i = (Array.isArray(h.items) ? h.items : []).find((x) => x && x.field === "assignee");
    if (!i) continue;
    first = t;
    was = String(i.from || "");
  }
  if (was !== null) return was;
  return now && now.accountType === "app" ? "" : accountIdOf(now);
}

/** A time in ms as whole seconds. */
const secs = (ms) => Math.floor(ms / 1000);

/**
 * Finished tickets for Navigator's forecast: per ticket its key, when it was
 * finished, who had it then, and the closed sprints it was in with when it
 * joined each (0 when Jira can't say). `sprints` are those sprints' names and
 * dates. `from` is how far back (seconds) this page reaches.
 */
function finishesOf(rawIssues, sprintFieldId) {
  const sprints = new Map();
  const finishes = [];
  let from = 0;
  for (const raw of Array.isArray(rawIssues) ? rawIssues : []) {
    const f = (raw && raw.fields) || {};
    const at = msOf(f.resolutiondate) || msOf(f.statuscategorychangedate);
    if (!raw || !raw.key || !at) continue;
    from = secs(msOf(f.statuscategorychangedate) || at);
    const joined = [];
    for (const s of sprintFieldId && Array.isArray(f[sprintFieldId]) ? f[sprintFieldId] : []) {
      if (!s || typeof s !== "object" || s.state !== "closed" || s.id === undefined || s.id === null) continue;
      const start = msOf(s.startDate);
      const end = msOf(s.completeDate) || msOf(s.endDate);
      if (!start || !end || end <= start) continue;
      sprints.set(s.id, { id: s.id, name: String(s.name || ""), start: secs(start), end: secs(end) });
      joined.push([s.id, secs(msOf(sprintSinceOf(raw, s.id)))]);
    }
    if (joined.length) finishes.push({ key: String(raw.key), by: holderAt(raw, at), at: secs(at), in: joined });
  }
  return { sprints: [...sprints.values()], finishes, from };
}

/** The "Blocks" links of an issue: the keys it blocks and the keys that block it. */
function blockLinksOf(raw) {
  const links = (raw && raw.fields && raw.fields.issuelinks) || [];
  const blocks = [];
  const blockedBy = [];
  for (const l of Array.isArray(links) ? links : []) {
    if (!l || !l.type || String(l.type.name || "").toLowerCase() !== "blocks") continue;
    if (l.outwardIssue && l.outwardIssue.key && !blocks.includes(l.outwardIssue.key)) blocks.push(l.outwardIssue.key);
    if (l.inwardIssue && l.inwardIssue.key && !blockedBy.includes(l.inwardIssue.key)) blockedBy.push(l.inwardIssue.key);
  }
  return { blocks, blocked_by: blockedBy };
}

/** When the issue entered its current status, from its changelog; "" when it can't be told. */
function statusSinceOf(raw) {
  const histories = (raw && raw.changelog && raw.changelog.histories) || [];
  let at = "";
  for (const h of Array.isArray(histories) ? histories : []) {
    const moved = (Array.isArray(h.items) ? h.items : []).some((i) => i && i.field === "status");
    if (moved && h.created && (!at || String(h.created) > at)) at = String(h.created);
  }
  return at;
}

/**
 * When the issue was put in the sprint `sprintId`, from its changelog; its
 * creation when it was created in the sprint (no change was written for it);
 * "" when it can't be told.
 */
function sprintSinceOf(raw, sprintId) {
  if (sprintId === undefined || sprintId === null || sprintId === "") return "";
  const id = String(sprintId);
  const has = (v) => String(v || "").split(",").map((x) => x.trim()).includes(id);
  const log = raw && raw.changelog;
  if (!log || !Array.isArray(log.histories)) return "";
  let at = "";
  let moved = false;
  // The first move there was, and whether the ticket was in the sprint before it.
  let first = Infinity;
  let before = false;
  for (const h of log.histories) {
    for (const i of Array.isArray(h.items) ? h.items : []) {
      if (!i || i.field !== "Sprint") continue;
      moved = true;
      const t = Date.parse(h.created) || Infinity;
      if (t < first) {
        first = t;
        before = has(i.from);
      }
      if (has(i.to) && !has(i.from) && h.created && Date.parse(h.created) > (Date.parse(at) || 0)) at = String(h.created);
    }
  }
  if (at) return at;
  // A long changelog is cut short: then nobody can say.
  const whole = typeof log.total !== "number" || log.histories.length >= log.total;
  return !whole || (moved && !before) ? "" : String((raw.fields && raw.fields.created) || "");
}

/** The whole sprint object of an issue (the active one, else a future one). */
function sprintDetail(value) {
  const base = openSprintOf(value);
  if (!base) return null;
  const all = (Array.isArray(value) ? value : []).filter((s) => s && typeof s === "object");
  const raw = all.find((s) => s.id === base.id) || {};
  return { ...base, start_date: String(raw.startDate || "") };
}

/** One issue of a team's board as Navigator reads it. */
function teamIssueOf(raw, ids) {
  const base = sprintIssueOf(raw, ids);
  const f = (raw && raw.fields) || {};
  const sprint = ids && ids.sprint ? sprintDetail(f[ids.sprint]) : null;
  return {
    ...base,
    sprint,
    sprint_since: sprintSinceOf(raw, sprint && sprint.id),
    ...blockLinksOf(raw),
    created: f.created || "",
    reporter_id: accountIdOf(f.reporter),
    assignee: (f.assignee && f.assignee.displayName) || "",
    status_since: statusSinceOf(raw),
  };
}

/** The fields a team board read asks Jira for. */
function teamFields(ids) {
  return [...sprintFields(ids), "issuelinks", "created", "reporter"];
}

/**
 * What a "Blocks" link write may do, checked before any call: both keys are
 * issue keys and differ. `blocker` blocks `blocked`.
 */
function linkRequest(link) {
  const blocker = String((link && link.blocker) || "");
  const blocked = String((link && link.blocked) || "");
  const key = /^[A-Z][A-Z0-9_]{0,19}-\d{1,9}$/;
  if (!key.test(blocker) || !key.test(blocked) || blocker === blocked) return null;
  return { blocker, blocked };
}

/** Whether `raw` (an issue with its links) already has `blocker` blocking it; the link's id. */
function existingBlockLink(raw, blocker) {
  const links = (raw && raw.fields && raw.fields.issuelinks) || [];
  const found = (Array.isArray(links) ? links : []).find(
    (l) =>
      l &&
      l.type &&
      String(l.type.name || "").toLowerCase() === "blocks" &&
      l.inwardIssue &&
      l.inwardIssue.key === blocker
  );
  return found ? { id: String(found.id || "") } : null;
}

module.exports = {
  projectKeys,
  teamSprintJql,
  PACE_LOOKBACK_DAYS,
  sprintSinceOf,
  paceJql,
  paceOf,
  finishedJql,
  resolvedJql,
  finishedFields,
  finishesOf,
  holderAt,
  PACE_SPRINTS,
  openSprintProbeJql,
  blockLinksOf,
  statusSinceOf,
  sprintDetail,
  teamIssueOf,
  teamFields,
  linkRequest,
  existingBlockLink,
  MAX_TEAM_PAGES,
  TEAM_PAGE_SIZE,
  MAX_TEAM_PROJECTS,
  adfText,
  adfMentions,
  jqlFor,
  mineJql,
  issueOf,
  sprintJql,
  giveRequest,
  labelSteps,
  fieldIds,
  openSprintOf,
  sprintIssueOf,
  sprintFields,
  MAX_SPRINT,
  MAX_DESCRIPTION_CHARS,
  MAX_SEARCH,
  MAX_MINE,
  MAX_ISSUE_COMMENTS,
  MAX_COMMENT_CHARS,
};
