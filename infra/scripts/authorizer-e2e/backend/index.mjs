// Stands in for the gateway behind the probe API: answers what reached it,
// and checks a GitHub webhook's signature the way the gateway does.
import { createHmac, timingSafeEqual } from "node:crypto";
export const handler = async (event) => {
  const route = event.routeKey;
  if (route === "POST /webhooks/github") {
    const body = event.isBase64Encoded ? Buffer.from(event.body ?? "", "base64") : Buffer.from(event.body ?? "");
    const want = "sha256=" + createHmac("sha256", process.env.WEBHOOK_SECRET).update(body).digest("hex");
    const got = event.headers["x-hub-signature-256"] ?? "";
    const ok = got.length === want.length && timingSafeEqual(Buffer.from(got), Buffer.from(want));
    return { statusCode: ok ? 202 : 401, body: JSON.stringify({ reached: "backend", route, signature: ok ? "verified" : "mismatch" }) };
  }
  return { statusCode: 200, body: JSON.stringify({ reached: "backend", route }) };
};
