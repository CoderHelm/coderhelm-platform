const { test } = require("node:test");
const assert = require("node:assert/strict");
const { adfText, adfMentions, jqlFor, mineJql, issueOf } = require("../src/issues");

const doc = (text) => ({ type: "doc", version: 1, content: [{ type: "paragraph", content: [{ type: "text", text }] }] });

test("a text search can't close its string and add clauses", () => {
  assert.equal(jqlFor('Add gift cards" OR project = X'), 'text ~ "Add gift cards OR project = X" ORDER BY updated DESC');
  assert.equal(jqlFor("a\\b"), 'text ~ "a b" ORDER BY updated DESC');
  assert.equal(jqlFor("   "), "");
  assert.ok(jqlFor("x".repeat(500)).length < 260);
});

test("an issue carries its status, people, dates, newest comments and https links", () => {
  const raw = {
    key: "ABC-7",
    fields: {
      summary: "Add gift cards",
      issuetype: { name: "Story" },
      status: { name: "In Review" },
      assignee: { displayName: "Dana" },
      priority: { name: "High" },
      updated: "2026-11-12T10:00:00.000+0000",
      created: "2026-11-01T10:00:00.000+0000",
      comment: { comments: [1, 2, 3, 4].map((n) => ({ author: { displayName: `P${n}` }, created: `c${n}`, body: doc(`note ${n}`) })) },
    },
  };
  const links = [
    { object: { title: "PR #5", url: "https://github.com/acme/web/pull/5" } },
    { object: { title: "bad", url: "javascript:alert(1)" } },
  ];
  const i = issueOf(raw, links);
  assert.equal(i.status, "In Review");
  assert.equal(i.assignee, "Dana");
  assert.deepEqual(i.comments.map((c) => c.text), ["note 2", "note 3", "note 4"]);
  assert.deepEqual(i.links, [{ title: "PR #5", url: "https://github.com/acme/web/pull/5" }]);
  assert.equal(adfText(doc("hi")).trim(), "hi");
});

test("an issue carries its description's words and every linked ticket with how it is linked", () => {
  const i = issueOf({
    key: "ABC-9",
    fields: {
      summary: "Show the gift card balance",
      description: doc("Acceptance criteria: the balance shows on the account page"),
      issuelinks: [
        { type: { name: "Blocks", inward: "is blocked by", outward: "blocks" }, inwardIssue: { key: "ABC-3", fields: { summary: "Gift card API", status: { name: "Done" } } } },
        { type: { name: "Relates", inward: "relates to", outward: "relates to" }, outwardIssue: { key: "ABC-12", fields: { summary: "Account page", status: { name: "To Do" } } } },
        { type: { name: "Blocks" } },
      ],
    },
  });
  assert.match(i.description, /balance shows on the account page/);
  assert.deepEqual(i.linked, [
    { key: "ABC-3", relation: "is blocked by", summary: "Gift card API", status: "Done" },
    { key: "ABC-12", relation: "relates to", summary: "Account page", status: "To Do" },
  ]);
  // No description and no links: empty, never missing.
  const bare = issueOf({ key: "ABC-10", fields: { summary: "Bare" } });
  assert.equal(bare.description, "");
  assert.deepEqual(bare.linked, []);
});

test("mentions and account ids come with each comment, for questions a person hasn't answered", () => {
  const mention = (id, text) => ({ type: "mention", attrs: { id, text } });
  const body = {
    type: "doc",
    content: [{ type: "paragraph", content: [mention("acc-dana-0001", "@Dana"), { type: "text", text: " can you confirm?" }, mention("acc-dana-0001", "@Dana")] }],
  };
  const i = issueOf({
    key: "ABC-8",
    fields: {
      summary: "Pick the retry limit",
      status: { name: "To Do", statusCategory: { key: "new" } },
      assignee: { accountId: "acc-dana-0001", displayName: "Dana" },
      reporter: { accountId: "acc-sam-0002", displayName: "Sam" },
      duedate: "2026-11-20",
      comment: { comments: [{ author: { accountId: "acc-sam-0002", displayName: "Sam" }, created: "c1", body }] },
    },
  });
  assert.equal(i.status_category, "new");
  assert.equal(i.assignee_id, "acc-dana-0001");
  assert.equal(i.reporter_id, "acc-sam-0002");
  assert.equal(i.due, "2026-11-20");
  assert.equal(i.comments[0].author_id, "acc-sam-0002");
  assert.deepEqual(i.comments[0].mentions, ["acc-dana-0001"]);
  assert.deepEqual(adfMentions(null), []);
});

test("the waiting-on-me JQL takes only an account id, never more clauses", () => {
  const q = mineJql("557058:0a1b2c3d-1111-2222-3333-444455556666");
  assert.match(q.assigned, /^assignee = "557058:0a1b2c3d-1111-2222-3333-444455556666" AND statusCategory != Done/);
  assert.match(q.involved, /watcher = .* OR reporter = /);
  assert.equal(mineJql('x" OR project = SECRET'), null);
  assert.equal(mineJql(""), null);
});

// ── The person's open sprint (For you) ───────────────────────────────────────
const { sprintJql, fieldIds, sprintIssueOf, sprintFields, openSprintOf } = require("../src/issues");

test("the sprint search names the person's account id, since the app runs as itself", () => {
  assert.equal(
    sprintJql("557058:aaaa1111-0000-0000-0000-000000000001"),
    'assignee = "557058:aaaa1111-0000-0000-0000-000000000001" AND sprint in openSprints() AND statusCategory != Done ORDER BY rank ASC',
  );
  assert.doesNotMatch(sprintJql("557058:aaaa1111-0000-0000-0000-000000000001"), /currentUser/);
  assert.equal(sprintJql('x" OR assignee is not EMPTY'), null);
  assert.equal(sprintJql(""), null);
});

test("story points and the sprint field are found by type, whatever their ids", () => {
  const fields = [
    { id: "summary", name: "Summary", schema: { type: "string" } },
    { id: "customfield_10020", name: "Sprint", schema: { type: "array", custom: "com.pyxis.greenhopper.jira:gh-sprint" } },
    { id: "customfield_10016", name: "Story point estimate", schema: { type: "number", custom: "com.pyxis.greenhopper.jira:jsw-story-points" } },
  ];
  assert.deepEqual(fieldIds(fields), { points: "customfield_10016", sprint: "customfield_10020" });
  assert.deepEqual(fieldIds([{ id: "customfield_10026", name: "Story Points", schema: { type: "number" } }]), { points: "customfield_10026", sprint: null });
  assert.deepEqual(fieldIds([{ id: "customfield_1", name: "Story Points", schema: { type: "string" } }]), { points: null, sprint: null });
  assert.deepEqual(fieldIds(null), { points: null, sprint: null });
  assert.deepEqual(sprintFields({ points: "customfield_10016", sprint: null }).slice(-1), ["customfield_10016"]);
});

test("a sprint issue carries what the fit checklist reads", () => {
  const ids = { points: "customfield_10016", sprint: "customfield_10020" };
  const raw = {
    key: "BOOK-118",
    fields: {
      summary: "Fix the broken help link in the refund email",
      issuetype: { name: "Story" },
      status: { name: "To Do", statusCategory: { key: "new" } },
      priority: { name: "Medium" },
      assignee: { accountId: "557058:a1", displayName: "Dana Ortiz" },
      labels: ["coderhelm:acme/web", 7],
      components: [{ name: "Emails" }],
      description: doc("Change web/src/emails/refund.tsx"),
      customfield_10016: 1,
      customfield_10020: [
        { id: 23, name: "Sprint 23", state: "closed", endDate: "2027-01-01T00:00:00.000Z" },
        { id: 24, name: "Sprint 24", state: "active", endDate: "2027-01-21T00:00:00.000Z" },
      ],
      updated: "2027-01-15T10:00:00.000+0000",
    },
  };
  const i = sprintIssueOf(raw, ids);
  assert.equal(i.key, "BOOK-118");
  assert.equal(i.status_category, "new");
  assert.deepEqual(i.labels, ["coderhelm:acme/web"]);
  assert.deepEqual(i.components, ["Emails"]);
  assert.equal(i.points, 1);
  assert.equal(i.description, "Change web/src/emails/refund.tsx");
  assert.deepEqual(i.sprint, { id: 24, name: "Sprint 24", state: "active", end_date: "2027-01-21T00:00:00.000Z" });
  assert.equal(i.assignee_id, "557058:a1");
  assert.equal(sprintIssueOf({ key: "BOOK-1", fields: { customfield_10016: "3" } }, ids).points, null);
  assert.equal(openSprintOf([]), null);
});

const { giveRequest, labelSteps } = require("../src/issues");

test("Give to CoderHelm checks the key, label and account before any call", () => {
  const ok = giveRequest({ key: "BOOK-112", label: "coderhelm", account_id: "557058:a1b2c3d4" });
  assert.deepEqual(ok, { key: "BOOK-112", label: "coderhelm", accountId: "557058:a1b2c3d4" });
  assert.equal(giveRequest({ key: "book-112", label: "coderhelm", account_id: "557058:a1b2c3d4" }), null);
  assert.equal(giveRequest({ key: "BOOK-112", label: "a b", account_id: "557058:a1b2c3d4" }), null);
  assert.equal(giveRequest({ key: "BOOK-112", label: "coderhelm", account_id: 'x" OR 1=1' }), null);
  assert.deepEqual(giveRequest({ key: "BOOK-112", label: "coderhelm:acme/web", account_id: "557058:a1b2c3d4" }).label, "coderhelm:acme/web");
});

test("a label already on the issue is taken off and put back, so Jira sends the change", () => {
  assert.deepEqual(labelSteps(["ui"], "coderhelm"), [{ add: "coderhelm" }]);
  assert.deepEqual(labelSteps(["coderhelm"], "coderhelm"), [{ remove: "coderhelm" }, { add: "coderhelm" }]);
  assert.deepEqual(labelSteps(undefined, "coderhelm"), [{ add: "coderhelm" }]);
});
