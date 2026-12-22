import { test } from "node:test";
import assert from "node:assert/strict";
import { createHmac } from "node:crypto";
import { compare, checks } from "./edge-check.mjs";

const SECRET = "ws";
/** An API that checks the signature over the bytes it got, and a CloudFront in front that may misbehave. */
function fake({ rewrite = (b) => b, blocks = () => false, cached = false } = {}) {
  return async ({ front, path, method = "GET", headers = {}, body }) => {
    const answer = (status) => ({ status, headers: { "content-type": "application/json", ...(front ? { "x-amz-cf-id": "a", "x-cache": cached ? "Hit from cloudfront" : "Miss from cloudfront" } : {}) }, body: Buffer.alloc(0) });
    if (front && blocks(path, body)) return answer(403);
    if (path === "/webhooks/github") {
      const got = front ? rewrite(body) : body;
      const want = `sha256=${createHmac("sha256", SECRET).update(got).digest("hex")}`;
      return answer(headers["x-hub-signature-256"] === want ? 400 : 401);
    }
    if (path === "/api/me" && method === "GET") return answer(401);
    return answer(200);
  };
}
const run = (o, secret = SECRET) => compare({ api: "https://api.example.com", front: "d1.cloudfront.net", secret, ask: fake(o) });

test("the same answers both ways pass", async () => {
  assert.deepEqual(await run(), []);
  assert.deepEqual(await run({}, undefined), []);
});

test("a body changed on the way, a rule that misfires on code, and a cached answer are each found", async () => {
  assert.match((await run({ rewrite: (b) => Buffer.from(b.toString().trim()) })).join(), /signed webhook: 400 now, 401 through CloudFront/);
  assert.match((await run({ blocks: (_p, b) => b?.includes("DROP TABLE") })).join(), /403 through CloudFront/);
  assert.match((await run({ cached: true })).join(), /answered from a cache/);
});

test("the secret is in no problem and no request", async () => {
  const asked = [];
  await compare({ api: "https://api.example.com", secret: "very-secret", ask: async (r) => (asked.push(JSON.stringify(r)), { status: 500, headers: {} }) }).then((p) => assert.ok(!p.join().includes("very-secret")));
  assert.ok(!asked.join().includes("very-secret"));
  assert.ok(checks("x").length > checks().length);
});
