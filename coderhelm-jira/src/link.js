// "Link my CoderHelm account": a person proves which Jira account is theirs.
//
// CoderHelm's For you page shows a person their own sprint, and starts work
// on a ticket with them as its owner. For that it must know which Jira
// account belongs to which CoderHelm user, and an email match can't tell:
// Atlassian lets people hide their email, and work and sign-in emails often
// differ. So the link is made by the person, from both sides at once:
//
//   1. On CoderHelm's For you page they ask for a one-time code (it is
//      signed for their team and works for fifteen minutes).
//   2. Here, from any issue's "..." menu, they open "Link my CoderHelm
//      account" and paste it.
//   3. This resolver sends the code with the account id Forge gives for the
//      person who opened the action (`context.accountId`: Forge sets it, the
//      person can't type another one) to CoderHelm, proven by the site's
//      Forge secret like every event the app sends.
//
// CoderHelm then stores which CoderHelm user that Jira account is. Nothing
// about the person (no name, no email) is sent: only the account id and the
// code. Unlinking is on the For you page.

/** The Forge SDK, loaded when first used, so this file (and its tests) load without it. */
function forge() {
  return require("@forge/api");
}

const { GATEWAY_URL } = require("./gateway");
const { versionFields } = require("./version");

/** A code as CoderHelm shows it (ABCD-EFGH-JKMN-PQRS), typed loosely. */
function cleanCode(raw) {
  const code = String(raw || "")
    .toUpperCase()
    .replace(/[^0-9A-Z]/g, "");
  return code.length === 16 ? code : null;
}

/** The body sent to CoderHelm: the team's proof, the account and the code. */
function linkBody(config, accountId, code, getAppContext) {
  return {
    coderhelm: {
      team_id: config.teamId,
      forge_secret: config.forgeSecret,
      ...versionFields(getAppContext),
    },
    account_id: accountId,
    code,
  };
}

/** What the person reads after CoderHelm answered `status` with `body`. */
function linkResult(status, body) {
  const said = body && typeof body.message === "string" ? body.message : "";
  if (status === 200) {
    return { ok: true, message: said || "Linked. Your sprint shows on CoderHelm's For you page." };
  }
  if (status === 410 || status === 404) {
    return { ok: false, message: said || "That code has expired or was already used. Make a new one on the For you page." };
  }
  if (status === 409) {
    return { ok: false, message: said || "This Jira account is already linked to another CoderHelm user." };
  }
  if (status === 400) {
    return { ok: false, message: said || "That isn't a CoderHelm code. Copy it again from the For you page." };
  }
  if (status === 403 || status === 401) {
    return { ok: false, message: "CoderHelm didn't recognize this Jira site. Ask your Jira admin to check the app's settings." };
  }
  return { ok: false, message: `CoderHelm couldn't link the account right now (${status}). Try again in a minute.` };
}

/**
 * Links the account of the person who opened the action. `deps` are the
 * Forge pieces, passed in by tests.
 */
async function linkAccount(payload, context, deps = {}) {
  const storage = deps.storage || forge().storage;
  const fetch = deps.fetch || forge().fetch;
  const accountId = String((context && context.accountId) || "");
  if (!/^[A-Za-z0-9:-]{8,128}$/.test(accountId)) {
    return { ok: false, message: "Jira didn't say who you are. Open the action from an issue while signed in." };
  }
  const code = cleanCode(payload && payload.code);
  if (!code) {
    return { ok: false, message: "That isn't a CoderHelm code. It has 16 letters and numbers, like ABCD-EFGH-JKMN-PQRS." };
  }
  const config = await storage.get("coderhelm-config");
  if (!config || !config.teamId || !config.forgeSecret) {
    return { ok: false, message: "This Jira site isn't connected to CoderHelm yet. Ask your Jira admin to set it up." };
  }
  try {
    const res = await fetch(`${GATEWAY_URL}/webhooks/jira-link`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(linkBody(config, accountId, code, deps.getAppContext)),
    });
    let body = null;
    try {
      body = await res.json();
    } catch (_) {
      body = null;
    }
    return linkResult(res.status, body);
  } catch (e) {
    console.error("Link my CoderHelm account failed:", e);
    return { ok: false, message: "CoderHelm couldn't be reached. Try again in a minute." };
  }
}

module.exports = { cleanCode, linkBody, linkResult, linkAccount };
