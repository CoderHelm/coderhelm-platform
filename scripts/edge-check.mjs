#!/usr/bin/env node
/**
 * Compares the API's address as it is now with the CloudFront distribution
 * that will stand in front of it (docs/edge-protection.md), before the
 * address moves and again after. Read only: nothing it sends is accepted as
 * an event (a signed GitHub ping names no installation).
 *
 *   node scripts/edge-check.mjs --api https://api.example.com --front d111111abcdef8.cloudfront.net
 *
 * --front: the distribution's own name (the API stack's ApiFrontDomain
 * output). Requests go there with the API's own host name, as they will once
 * the address moves. Leave it out to check --api alone.
 *
 * GITHUB_WEBHOOK_SECRET in the environment adds the signed webhook checks.
 * It is never printed, and never passed as an argument (other programs can
 * read those).
 */
import { createHmac, randomBytes } from "node:crypto";
import { lookup } from "node:dns/promises";
import https from "node:https";
import { pathToFileURL } from "node:url";

/** One request to `api`'s host name, at `front`'s address when there is one. */
export function send({ api, front, method = "GET", path, headers = {}, body }) {
  return new Promise(async (resolve, reject) => {
    try {
      const url = new URL(path, api);
      const connect = front ? { lookup: await pinned(front) } : {};
      const req = https.request(url, { method, headers: { "user-agent": "coderhelm-edge-check", ...headers, ...(body ? { "content-length": body.length } : {}) }, timeout: 20_000, ...connect }, (res) => {
        const chunks = [];
        res.on("data", (c) => chunks.push(c));
        res.on("end", () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks) }));
      });
      req.on("timeout", () => req.destroy(new Error("no answer in 20 seconds")));
      req.on("error", reject);
      req.end(body);
    } catch (e) {
      reject(e);
    }
  });
}

async function pinned(front) {
  const { address, family } = await lookup(front, { family: 4 });
  return (_host, options, done) => (options.all ? done(null, [{ address, family }]) : done(null, address, family));
}

/** What is asked, and the answer that is right. Bodies hold what our traffic holds: code, SQL, traces, CRLF. */
export function checks(secret) {
  const code = Buffer.from('{"zen":"ünïcode","diff":"--- a/x.py\\n+++ b/x.py\\n+DROP TABLE users; $(cat /etc/passwd) <script>alert(1)</script>"}\r\n');
  const sign = (b, s) => `sha256=${createHmac("sha256", s).update(b).digest("hex")}`;
  const hook = (name, body, signature, status) => ({
    name,
    method: "POST",
    path: "/webhooks/github",
    headers: { "content-type": "application/json", "x-github-event": "ping", "x-github-delivery": "edge-check", "x-hub-signature-256": signature },
    body,
    status,
  });
  return [
    { name: "health", path: "/health", status: [200] },
    { name: "sign-in methods", path: "/auth/methods", status: [200] },
    { name: "signed out", path: "/api/me", status: [401] },
    { name: "a wrong token is refused", path: "/api/me", headers: { authorization: "Bearer not-a-token" }, status: [401, 403] },
    { name: "query kept", path: "/auth/methods?next=%2Fruns%3Fq%3Da%2Bb&x=1&x=2", status: [200] },
    { name: "preflight", method: "OPTIONS", path: "/api/me", headers: { origin: "https://app.coderhelm.com", "access-control-request-method": "GET" }, status: [200, 204] },
    { name: "MCP sign-in metadata", path: "/.well-known/oauth-protected-resource/mcp", status: [200] },
    hook("webhook signed with another secret", code, sign(code, randomBytes(16)), [401, 403]),
    ...(secret
      ? [
          hook("signed webhook", code, sign(code, secret), [400]),
          hook("signed webhook, one byte changed", Buffer.concat([code, Buffer.from(" ")]), sign(code, secret), [401, 403]),
          (() => {
            const big = Buffer.from(JSON.stringify({ zen: "x".repeat(900_000) }));
            return hook("signed webhook, 900 KB", big, sign(big, secret), [400]);
          })(),
        ]
      : []),
  ];
}

/** Headers the browser and API clients act on: the same both ways. */
const SAME = ["content-type", "cache-control", "access-control-allow-origin", "access-control-allow-credentials", "www-authenticate"];

export async function compare({ api, front, secret, ask = send }) {
  const problems = [];
  for (const { name, status, ...request } of checks(secret)) {
    const now = await ask({ api, ...request });
    if (!status.includes(now.status)) problems.push(`${name}: ${api} answered ${now.status}, expected ${status.join(" or ")}`);
    if (!front) continue;
    const next = await ask({ api, front, ...request });
    if (next.status !== now.status) problems.push(`${name}: ${now.status} now, ${next.status} through CloudFront`);
    for (const h of SAME) if (String(next.headers[h]) !== String(now.headers[h])) problems.push(`${name}: header ${h} differs`);
    if (!next.headers["x-amz-cf-id"]) problems.push(`${name}: the answer didn't come through CloudFront`);
    if (/^(Hit|RefreshHit)/.test(next.headers["x-cache"] ?? "")) problems.push(`${name}: answered from a cache`);
  }
  return problems;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const arg = (n) => process.argv[process.argv.indexOf(`--${n}`) + 1 || Infinity];
  const api = arg("api");
  if (!api?.startsWith("https://")) {
    console.error("Usage: node scripts/edge-check.mjs --api https://<api address> [--front <distribution>.cloudfront.net]");
    process.exit(2);
  }
  const secret = process.env.GITHUB_WEBHOOK_SECRET;
  const problems = await compare({ api, front: arg("front"), secret });
  if (!secret) console.log("GITHUB_WEBHOOK_SECRET isn't set: signed webhooks weren't checked.");
  for (const p of problems) console.log(`PROBLEM  ${p}`);
  console.log(problems.length ? `${problems.length} problems. Don't move the address.` : `All ${checks(secret).length} checks passed.`);
  process.exit(problems.length ? 1 : 0);
}
