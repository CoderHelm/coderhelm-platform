// "Link my CoderHelm account": the person who opened the action is the
// account sent (Forge's context, never typed), with only the one-time code
// and the site's proof; nothing else about the person leaves Jira.

const { test } = require("node:test");
const assert = require("node:assert/strict");
const { cleanCode, linkBody, linkResult, linkAccount } = require("../src/link");

const ME = "557058:aaaa1111-0000-0000-0000-000000000001";
const CONFIG = { teamId: "team-acme", forgeSecret: "s3cret" };

function deps(status, body, seen = []) {
  return {
    storage: { get: async () => CONFIG },
    fetch: async (url, init) => {
      seen.push({ url, body: JSON.parse(init.body) });
      return { status, json: async () => body };
    },
    getAppContext: () => ({ appVersion: "7.1.0", appAri: "ari:cloud:ecosystem::app/00000000-0000-0000-0000-000000000001" }),
  };
}

test("a code is read the way people paste it", () => {
  assert.equal(cleanCode("abcd-efgh-jkmn-pqrs"), "ABCDEFGHJKMNPQRS");
  assert.equal(cleanCode(" ABCD EFGH JKMN PQRS "), "ABCDEFGHJKMNPQRS");
  assert.equal(cleanCode("ABCD-EFGH"), null);
  assert.equal(cleanCode(""), null);
});

test("the account sent is the one Forge says opened the action, with the code and the site's proof only", async () => {
  const seen = [];
  const r = await linkAccount({ code: "abcd-efgh-jkmn-pqrs", accountId: "557058:someone-else" }, { accountId: ME }, deps(200, { message: "Linked to Dana Ortiz in CoderHelm." }, seen));
  assert.deepEqual(r, { ok: true, message: "Linked to Dana Ortiz in CoderHelm." });
  assert.equal(seen.length, 1);
  assert.match(seen[0].url, /\/webhooks\/jira-link$/);
  assert.equal(seen[0].body.account_id, ME, "never an id from the payload");
  assert.equal(seen[0].body.code, "ABCDEFGHJKMNPQRS");
  assert.equal(seen[0].body.coderhelm.team_id, "team-acme");
  assert.equal(seen[0].body.coderhelm.forge_secret, "s3cret");
  assert.equal(seen[0].body.coderhelm.app_version, "7.1.0");
  assert.deepEqual(Object.keys(seen[0].body).sort(), ["account_id", "code", "coderhelm"]);
  assert.doesNotMatch(JSON.stringify(seen[0].body), /email|displayName|name/);
});

test("nothing is sent without a signed-in person, a code or the site's setup", async () => {
  const seen = [];
  assert.equal((await linkAccount({ code: "abcd-efgh-jkmn-pqrs" }, {}, deps(200, {}, seen))).ok, false);
  assert.equal((await linkAccount({ code: "nope" }, { accountId: ME }, deps(200, {}, seen))).ok, false);
  const unset = { ...deps(200, {}, seen), storage: { get: async () => null } };
  const r = await linkAccount({ code: "abcd-efgh-jkmn-pqrs" }, { accountId: ME }, unset);
  assert.equal(r.ok, false);
  assert.match(r.message, /isn't connected to CoderHelm/);
  assert.equal(seen.length, 0);
});

test("each answer from CoderHelm says what to do next", () => {
  assert.equal(linkResult(200, {}).ok, true);
  assert.match(linkResult(410, {}).message, /expired or was already used/);
  assert.match(linkResult(409, {}).message, /already linked to another/);
  assert.match(linkResult(400, {}).message, /isn't a CoderHelm code/);
  assert.match(linkResult(403, {}).message, /didn't recognize this Jira site/);
  assert.match(linkResult(500, {}).message, /\(500\)/);
  assert.equal(linkResult(409, { message: "Unlink it on For you first." }).message, "Unlink it on For you first.");
});

test("a network failure is said, never thrown", async () => {
  const broken = { ...deps(200, {}), fetch: async () => { throw new Error("offline"); } };
  const r = await linkAccount({ code: "abcd-efgh-jkmn-pqrs" }, { accountId: ME }, broken);
  assert.deepEqual(r, { ok: false, message: "CoderHelm couldn't be reached. Try again in a minute." });
});

test("the body is built from the stored setup", () => {
  const b = JSON.parse(JSON.stringify(linkBody(CONFIG, ME, "ABCDEFGHJKMNPQRS", () => ({}))));
  assert.deepEqual(b, { coderhelm: { team_id: "team-acme", forge_secret: "s3cret" }, account_id: ME, code: "ABCDEFGHJKMNPQRS" });
});
