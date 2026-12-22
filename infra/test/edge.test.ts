// What stands in front of the API (lib/edge): off until each step is asked
// for, one step at a time, with a way back; rules that never block on what
// people write; logs without secrets; and an install's own web ACL that no
// template of ours ever names.
//
//   npm test   (compiles with tsc, then runs node --test)

import { test } from "node:test";
import * as assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import * as cdk from "aws-cdk-lib";
import { Template } from "aws-cdk-lib/assertions";
import { buildApp } from "../lib/app";
import { EdgeConfig, loadConfigFile, resolveConfig } from "../lib/config";
import { addonTemplate } from "../lib/edge/addon";
import { ORIGIN_KEY_HEADER } from "../lib/edge/front-door";
import { ANY_BODY, BLOCKING_LABELS, firewallRules, LABELS, SECRET_HEADERS, SECRET_PATHS, SIGN_IN_BODY } from "../lib/edge/rules";

const INFRA = path.join(__dirname, "..", "..");
const STUBS = fs.mkdtempSync(path.join(os.tmpdir(), "chedge-"));
for (const d of ["gateway", "worker", "mcp"]) {
  fs.mkdirSync(path.join(STUBS, d), { recursive: true });
  fs.writeFileSync(path.join(STUBS, d, d === "mcp" ? "handler.js" : "bootstrap"), "stub");
}
process.env.GATEWAY_ZIP = path.join(STUBS, "gateway");
process.env.WORKER_ZIP = path.join(STUBS, "worker");
process.env.MCP_PROXY_DIR = path.join(STUBS, "mcp");

const ACCOUNT = "111122223333";
const base = loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: ACCOUNT }).raw;
const P = "coderhelm-prod";

type Stacks = Record<string, any>;
function synth(raw: any): Stacks {
  const cfg = resolveConfig(raw);
  const zone = raw.split?.zone;
  const app = new cdk.App({
    outdir: fs.mkdtempSync(path.join(os.tmpdir(), "chedge-out-")),
    context: zone ? { [`hosted-zone:account=${ACCOUNT}:domainName=${zone}:region=us-east-1`]: { Id: "/hostedzone/ZTEST000001", Name: `${zone}.` } } : {},
  });
  buildApp(app, cfg);
  return Object.fromEntries(app.node.children.filter((s): s is cdk.Stack => s instanceof cdk.Stack).map((s) => [s.stackName, Template.fromStack(s).toJSON()]));
}
const hosted = (edge?: EdgeConfig) => synth({ ...base, edge });
const of = (t: any, type: string) => Object.values<any>(t.Resources).filter((r) => r.Type === type).map((r) => r.Properties);
const distributions = (s: Stacks) => Object.values(s).flatMap((t) => of(t, "AWS::CloudFront::Distribution").map((d) => d.DistributionConfig));
const s = (v: unknown) => JSON.stringify(v);

const off = hosted();
const live = hosted({ firewall: "block", apiFront: "live", originLock: "enforce" });

test("hosted, nothing asked for: no firewall, no front, no key anywhere", () => {
  assert.equal(base.edge, undefined, "the shipped config asks for nothing");
  const all = s(off);
  for (const no of ["AWS::WAFv2", "WebACLId", ORIGIN_KEY_HEADER, "ORIGIN_PARAMETERS", "front-door", "ApiFront"]) assert.ok(!all.includes(no), no);
  assert.deepEqual(hosted({ firewall: "off", apiFront: "none", originLock: "off" }), off);
});

test("the firewall is attached to the streams and the fallback site, and idle takes it off without removing it", () => {
  const count = hosted({ firewall: "count" });
  assert.deepEqual(Object.keys(count).filter((k) => !(k in off)), [`${P}-firewall`]);
  const ds = distributions(count);
  assert.equal(ds.length, 2);
  for (const d of ds) assert.ok(d.WebACLId, s(d.Aliases));
  const idle = hosted({ firewall: "idle" });
  assert.ok(idle[`${P}-firewall`]);
  for (const k of Object.keys(off)) assert.deepEqual(idle[k], off[k], `${k} is as it was before the firewall`);
});

test("standby adds CloudFront in front of the API and moves nothing; live moves one record; the way back is there", () => {
  const record = (t: any) => of(t, "AWS::Route53::RecordSet").filter((r) => s(r.Name).includes("api.coderhelm.com"));
  const api = `${P}-api`;
  const standby = hosted({ apiFront: "standby" });
  assert.deepEqual(record(standby[api]), record(off[api]), "the address stays where it is");
  assert.equal(record(live[api]).length, record(off[api]).length, "one record, changed in place");
  assert.notDeepEqual(record(live[api]), record(off[api]));
  assert.deepEqual(of(live[api], "AWS::ApiGatewayV2::DomainName"), of(off[api], "AWS::ApiGatewayV2::DomainName"), "API Gateway keeps its domain for the way back");

  const front = distributions(standby).find((d) => s(d.Aliases) === '["api.coderhelm.com"]');
  const b = front.DefaultCacheBehavior;
  assert.equal(b.CachePolicyId, "4135ea2d-6df8-44a3-9df3-4b5a84be39ad", "nothing is cached");
  assert.equal(b.OriginRequestPolicyId, "b689b0a8-53d0-40ab-baf2-68738e2966ac", "everything but Host is forwarded");
  assert.deepEqual([...b.AllowedMethods].sort(), ["DELETE", "GET", "HEAD", "OPTIONS", "PATCH", "POST", "PUT"]);
  assert.equal(b.Compress, false);
  assert.equal(b.FunctionAssociations ?? b.LambdaFunctionAssociations, undefined, "nothing touches a request on the way");
  assert.equal(b.ViewerProtocolPolicy, "https-only");
});

test("a step that would refuse or miscount people is refused before it deploys", () => {
  const no = (edge: any, why: RegExp) => assert.throws(() => resolveConfig({ ...base, edge }), why);
  no({ originLock: "enforce" }, /needs edge.apiFront "live"/);
  no({ originLock: "enforce", apiFront: "standby" }, /needs edge.apiFront "live"/);
  no({ apiFront: "live" }, /needs edge.originLock "observe" first/);
  no({ firewall: "on" }, /edge.firewall: one of/);
  no({ waf: "count" }, /edge.waf: not a setting/);
  assert.throws(() => resolveConfig({ account: ACCOUNT, region: "us-east-1", email: { from: "a@example.org" }, admins: ["a@example.org"], edge: { firewall: "count" } } as any), /only for layout "split"/);
});

test("with the lock on, every origin the gateway answers gets the key, by reference, and nothing else does", () => {
  let n = 0;
  for (const d of distributions(live)) {
    for (const o of d.Origins) {
      const gateway = /execute-api|FunctionUrl/.test(s(o.DomainName));
      const key = (o.OriginCustomHeaders ?? []).find((h: any) => h.HeaderName === ORIGIN_KEY_HEADER);
      assert.equal(!!key, gateway, s(o.DomainName));
      if (key) {
        n++;
        assert.ok(key.HeaderValue["Fn::GetAtt"], "never a value in a template");
      }
    }
  }
  assert.equal(n, 3, "the API, the fallback site and the streams");
  const names = Object.values(live).flatMap((t) => of(t, "AWS::SSM::Parameter")).filter((p) => String(p.Name).includes("/origin/"));
  assert.deepEqual(names.map((p) => [p.Name, typeof p.Value === "string" ? p.Value : "ids"]).sort(), [
    [`/${P}/origin/api-distributions`, "ids"],
    [`/${P}/origin/mode`, "enforce"],
    [`/${P}/origin/stream-distributions`, "ids"],
  ]);
  for (const t of Object.values(live)) assert.ok(!s(t.Outputs ?? {}).includes("OriginKey"), "the key is no stack's output");
  // Before the address moves, no distribution is named for the API, so nothing can be refused.
  const before = hosted({ apiFront: "standby", originLock: "observe" });
  assert.ok(!s(before).includes("/origin/api-distributions"));
});

/** Every field a statement reads. */
function reads(v: any, out: string[] = []): string[] {
  if (v && typeof v === "object") {
    if (v.fieldToMatch) out.push(...Object.entries<any>(v.fieldToMatch).map(([k, x]) => (k === "singleHeader" ? `header ${x.Name}` : k)));
    Object.values(v).forEach((x) => reads(x, out));
  }
  return out;
}

test("no rule blocks on a body, a query or a cookie: code, SQL, traces and shell text are normal here", () => {
  const rules = firewallRules("m", "block") as any[];
  const blocking = rules.filter((r) => r.action?.block);
  assert.deepEqual(blocking.map((r) => r.name), ["KnownBad", "TooLarge", "SignInLimit", "WebhookLimit", "AddressLimit"]);
  for (const r of blocking) {
    for (const f of reads(r.statement)) assert.ok(["uriPath", "header content-length"].includes(f), `${r.name} reads ${f}`);
  }
  for (const l of BLOCKING_LABELS) assert.doesNotMatch(l, /Body|Query|Cookie|NoUserAgent|RestrictedExtensions|SizeRestrictions/i);
  for (const r of rules.filter((r) => r.statement.managedRuleGroupStatement)) {
    assert.deepEqual(r.overrideAction, { count: {} }, `${r.name}: a rule AWS adds later only counts`);
    for (const o of r.statement.managedRuleGroupStatement.ruleActionOverrides) assert.deepEqual(o.actionToUse, { count: {} });
  }
});

test("count and block are the same rules: only what happens on a match differs", () => {
  const strip = (rules: any[]) => rules.map(({ action, ...r }) => r);
  const count = firewallRules("m", "count") as any[];
  assert.deepEqual(strip(count), strip(firewallRules("m", "block") as any[]));
  assert.ok(count.every((r) => !r.action || r.action.count));
  // The rules after the labels they read.
  assert.deepEqual(count.map((r) => r.priority), count.map((_, i) => i));
  const at = (n: string) => count.findIndex((r) => r.name === n);
  assert.ok(at("KnownBad") > at("AWSManagedRulesCommonRuleSet") && at("Credential") === 0 && at("Loggable") === 1);
});

test("the size limits read the declared length as numbers", () => {
  const signIn = new RegExp(SIGN_IN_BODY), any = new RegExp(ANY_BODY);
  for (const n of [0, 99_999]) assert.ok(!signIn.test(String(n)), String(n));
  for (const n of [100_000, 5_000_000, 123_456_789]) assert.ok(signIn.test(String(n)), String(n));
  for (const n of [0, 6_000_000, 10_485_760, 10_999_999]) assert.ok(!any.test(String(n)), String(n));
  for (const n of [11_000_000, 20_000_000, 99_999_999, 100_000_000, 5_000_000_000]) assert.ok(any.test(String(n)), String(n));
});

const acl = of(live[`${P}-firewall`], "AWS::WAFv2::WebACL")[0];
const logging = of(live[`${P}-firewall`], "AWS::WAFv2::LoggingConfiguration")[0];

test("the log has what was refused, for 30 days, with every credential masked and no address that holds a secret", () => {
  const masked = logging.RedactedFields.map((f: any) => f.SingleHeader?.Name ?? Object.keys(f)[0]);
  for (const h of ["authorization", "cookie", "x-api-key", "x-coderhelm-stream-token", ORIGIN_KEY_HEADER, "x-hub-signature-256", "stripe-signature", "x-coderhelm-relay-signature", "QueryString"]) {
    assert.ok(masked.includes(h), h);
  }
  assert.equal(new Set(masked).size, masked.length);
  assert.equal(logging.LoggingFilter.DefaultBehavior, "DROP");
  const [filter] = logging.LoggingFilter.Filters;
  assert.equal(filter.Requirement, "MEETS_ALL");
  const labels = s(filter.Conditions);
  assert.ok(labels.includes(LABELS.loggable) && labels.includes(LABELS.flagged));
  const group = of(live[`${P}-firewall`], "AWS::Logs::LogGroup")[0];
  assert.deepEqual([group.LogGroupName, group.RetentionInDays], [`aws-waf-logs-${P}-api-waf`, 30]);
  // Samples can't be masked, so there are none.
  assert.ok(!s(acl).includes('"SampledRequestsEnabled":true'));
});

test("every route of the gateway with a token in its path stays out of the log", () => {
  const main = fs.readFileSync(path.join(INFRA, "..", "services", "gateway", "src", "main.rs"), "utf8");
  const withToken = [...main.matchAll(/"(\/[^"]*?):[^"]*:token[^"]*"|"(\/[^":]*):token[^"]*"/g)].map((m) => m[1] ?? m[2]);
  assert.ok(withToken.length >= 5, withToken.join());
  for (const start of withToken) assert.ok(SECRET_PATHS.some((p) => p.endsWith(start)), `${start}:token holds a secret: add its full path to SECRET_PATHS`);
});

test("one alarm: requests with a credential being refused, read from the label's own metric", () => {
  const alarms = of(live[`${P}-firewall`], "AWS::CloudWatch::Alarm");
  assert.equal(alarms.length, 1);
  const d = Object.fromEntries(alarms[0].Dimensions.map((x: any) => [x.Name, x.Value]));
  assert.deepEqual(Object.keys(d).sort(), ["LabelName", "LabelNamespace", "WebACL"]);
  assert.equal(d.LabelName, "credential");
  assert.match(s(d.LabelNamespace), /webacl:coderhelm-prod-api-waf:coderhelm:request/);
  assert.equal(alarms[0].MetricName, "BlockedRequests");
  assert.match(s(alarms[0].AlarmActions), /coderhelm-prod-alerts/);
});

const self = synth({ account: ACCOUNT, region: "us-west-2", stage: "prod", email: { from: "coderhelm@example.org" }, admins: ["owner@example.org"] });

test("a self-hosted install's templates name no web ACL and put no key on its distribution", () => {
  // Naming one, even as "none", would let an update take off or replace the company's own.
  assert.ok(!s(self).includes("WebACLId") && !s(self).includes("AWS::WAFv2"));
  assert.ok(!s(distributions(self)).includes(ORIGIN_KEY_HEADER));
  const names = Object.values(self).flatMap((t) => of(t, "AWS::SSM::Parameter")).map((p) => s(p.Name));
  assert.ok(!names.some((n) => n.includes("/origin/")), "nothing turns the check on until the add-on does");
});

test("a self-hosted install's gateway may read the check's settings and ask the front door, nothing more", () => {
  const api = self[`${P}-api`];
  const fn = Object.values<any>(api.Resources).find((r) => r.Properties?.FunctionName === `${P}-front-door`);
  assert.ok(fn);
  assert.ok(!s(of(api, "AWS::IAM::Policy")).includes("cloudfront:Update"));
  const mine = Object.entries<any>(api.Resources).find(([k, r]) => k.startsWith("FrontDoor") && r.Type === "AWS::IAM::Policy")![1];
  const actions = mine.Properties.PolicyDocument.Statement.flatMap((x: any) => x.Action);
  assert.ok(!actions.includes("ssm:PutParameter"), "a self-hosted install's function changes nothing");
});

const addon = JSON.parse(addonTemplate());

test("the add-on: the hosted rules, counting unless asked to block, created only in us-east-1", () => {
  const web = Object.values<any>(addon.Resources).find((r) => r.Type === "AWS::WAFv2::WebACL").Properties;
  assert.deepEqual(web.Rules.map((r: any) => r.Name), acl.Rules.map((r: any) => r.Name));
  for (const [i, r] of web.Rules.entries()) {
    const iff = r.Action?.["Fn::If"];
    if (!iff) continue;
    assert.deepEqual(iff, ["Blocking", acl.Rules[i].Action, { Count: {} }], `${r.Name}: exactly the hosted action when blocking`);
  }
  assert.equal(web.Rules.filter((r: any) => r.Action?.["Fn::If"]).length, 5);
  assert.equal(addon.Parameters.FirewallMode.Default, "count");
  assert.equal(addon.Parameters.OriginLock.Default, "observe");
  assert.match(s(addon.Rules.Region), /us-east-1/);
  assert.ok(!s(addon).includes("coderhelm.com"));
  assert.ok(!/cdk-bootstrap|cdk-hnb659fds/i.test(s(addon)), "needs nothing in the account");
  assert.ok(s(addon).length < 400_000);
});

test("the add-on may change one distribution and only the install's own origin settings", () => {
  const role = Object.values<any>(addon.Resources).find((r) => r.Type === "AWS::IAM::Role").Properties;
  const st = role.Policies[0].PolicyDocument.Statement;
  const update = st.find((x: any) => x.Action.includes("cloudfront:UpdateDistribution"));
  assert.match(s(update.Resource), /distribution\/.*DistributionId/);
  assert.match(s(st.find((x: any) => x.Action.includes("ssm:PutParameter")).Resource), /Install.*\/origin\/\*/);
  assert.ok(!s(st).match(/wafv2:(?!GetWebACL)|iam:|"\*"/));
});

test("the key's value is in no template: only a reference, resolved while CloudFormation deploys", () => {
  for (const [name, t] of [...Object.entries(live), ["add-on", addon] as [string, any]]) {
    for (const r of Object.values<any>(t.Resources)) {
      if (r.Type !== "AWS::SSM::Parameter") continue;
      assert.doesNotMatch(s(r.Properties.Name), /\/origin\/key/, `${name} declares the key`);
    }
    const envs = Object.values<any>(t.Resources).map((r) => s(r.Properties?.Environment ?? {}));
    assert.ok(!envs.some((e) => e.includes("OriginKey")), `${name}: not in a function's settings`);
    assert.ok(!s(t.Outputs ?? {}).includes("OriginKey"), name);
  }
});

test("the header has one name in the gateway, the functions and the templates", () => {
  for (const f of ["services/gateway/src/middleware/origin.rs", "lambda/front-door/handler.py", "lambda/firewall-addon/handler.py"]) {
    assert.ok(fs.readFileSync(path.join(INFRA, "..", f), "utf8").includes(`HEADER${f.endsWith(".rs") ? ": &str" : ""} = "${ORIGIN_KEY_HEADER}"`), f);
  }
  assert.ok(SECRET_HEADERS.includes(ORIGIN_KEY_HEADER));
});
