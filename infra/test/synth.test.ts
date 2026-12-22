// Synthesizes whole deployments from configs and checks what each one gets:
// the hosted layout keeps its domains; a fresh self-host config with no
// domain has nothing of the hosted deployment in it and serves everything
// from one CloudFront URL; Bedrock, regions and optional parts follow the
// config.
//
//   npm test   (compiles with tsc, then runs node --test)

import { plainStatements } from "../lib/own-account-read";
import { test } from "node:test";
import * as assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import * as cdk from "aws-cdk-lib";
import { Match, Template } from "aws-cdk-lib/assertions";
import { buildApp } from "../lib/app";
import { CoderhelmConfig, loadConfigFile, resolveConfig, ResolvedConfig, validateConfig } from "../lib/config";
import { API_PATHS, APP_MAP_FRAME_CSP, APP_MAP_FRAME_PATH, BRAIN_STREAM_PATH, WELL_KNOWN_PATH, DASHBOARD_URL_PLACEHOLDER, STREAM_PATH, TERMINAL_STREAM_PATH, runtimeConfigScript } from "../lib/web-stack";
import { releaseCheckBuildSpec, updateBuildSpec } from "../lib/updates-stack";
import { CHECK_VERSION, checkTagCommands, COSIGN_LINUX_AMD64_SHA256, CURL, FETCH_TRIES, fetchTagCommands, VERIFY_SUMS, verifyTagCommands } from "../lib/release-verify";
import { accessNames, deployPolicy } from "../lib/access";

const INFRA = path.join(__dirname, "..", "..");

// Stub Lambda code: synth only hashes the directories.
const STUBS = fs.mkdtempSync(path.join(os.tmpdir(), "chsynth-"));
for (const d of ["gateway", "worker", "mcp"]) {
  fs.mkdirSync(path.join(STUBS, d), { recursive: true });
  fs.writeFileSync(path.join(STUBS, d, d === "mcp" ? "handler.js" : "bootstrap"), "stub");
}
process.env.GATEWAY_ZIP = path.join(STUBS, "gateway");
process.env.WORKER_ZIP = path.join(STUBS, "worker");
process.env.MCP_PROXY_DIR = path.join(STUBS, "mcp");
delete process.env.MODEL_ID;
delete process.env.LIGHT_MODEL_ID;

function zoneContext(account: string, region: string, zone: string) {
  return { [`hosted-zone:account=${account}:domainName=${zone}:region=${region}`]: { Id: "/hostedzone/ZTEST000001", Name: `${zone}.` } };
}

/** Every stack's template, by stack name. */
function synth(cfg: ResolvedConfig, context: Record<string, unknown> = {}): Record<string, Template> {
  const app = new cdk.App({ outdir: fs.mkdtempSync(path.join(os.tmpdir(), "chout-")), context });
  buildApp(app, cfg);
  const out: Record<string, Template> = {};
  for (const s of app.node.children) {
    if (s instanceof cdk.Stack) out[s.stackName] = Template.fromStack(s);
  }
  return out;
}

function json(t: Template): string {
  return JSON.stringify(t.toJSON());
}

function envOf(t: Template, functionName: string): Record<string, unknown> {
  const fns = t.findResources("AWS::Lambda::Function");
  for (const r of Object.values(fns)) {
    const name = (r as any).Properties.FunctionName;
    if (name === functionName) return (r as any).Properties.Environment.Variables;
  }
  throw new Error(`no function ${functionName}`);
}

function selfHost(over: Partial<CoderhelmConfig> = {}): ResolvedConfig {
  return resolveConfig({
    account: "111122223333",
    region: "us-west-2",
    stage: "prod",
    email: { from: "coderhelm@example.org" },
    admins: ["owner@example.org"],
    ...over,
  });
}

test("hosted prod: the same stacks as before, with its domains, and no web stack", () => {
  const cfg = loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "654654210434" });
  const t = synth(cfg, zoneContext("654654210434", "us-east-1", "coderhelm.com"));
  assert.deepEqual(Object.keys(t).sort(), [
    "coderhelm-prod-api",
    "coderhelm-prod-database",
    "coderhelm-prod-email",
    "coderhelm-prod-log-analyzer",
    "coderhelm-prod-monitoring",
    "coderhelm-prod-storage",
    "coderhelm-prod-streaming",
    "coderhelm-prod-worker",
  ]);
  const gw = envOf(t["coderhelm-prod-api"], "coderhelm-prod-gateway");
  assert.equal(gw.APP_URL, "https://app.coderhelm.com");
  assert.equal(gw.API_URL, "https://api.coderhelm.com");
  assert.equal(gw.SES_FROM_ADDRESS, "noreply@coderhelm.com");
  assert.equal(gw.PUBLIC_URL_PARAMETER, undefined);
  t["coderhelm-prod-api"].hasResourceProperties("AWS::ApiGatewayV2::DomainName", { DomainName: "api.coderhelm.com" });
  t["coderhelm-prod-api"].resourceCountIs("AWS::Cognito::UserPoolIdentityProvider", 1);
  t["coderhelm-prod-worker"].hasResourceProperties("AWS::IAM::Role", { RoleName: "coderhelm-prod-reviewer-evals" });
  // The evals call the models the way the worker does (streaming), on the
  // eval, reviewer and candidate models only.
  {
    const evalPolicy = JSON.stringify(
      Object.values(t["coderhelm-prod-worker"].findResources("AWS::IAM::Policy")).filter((p: any) =>
        JSON.stringify(p.Properties.Roles).includes("ReviewerEvalsRole"),
      ),
    );
    assert.ok(evalPolicy.includes("bedrock:InvokeModelWithResponseStream"));
    for (const m of ["claude-haiku-4-5-20251001-v1:0", "claude-opus-5-6", "claude-sonnet-5-6", "claude-opus-5-5", "claude-sonnet-5-5"]) {
      assert.ok(evalPolicy.includes(`inference-profile/us.anthropic.${m}`), m);
      assert.ok(evalPolicy.includes(`foundation-model/anthropic.${m}`), m);
    }
    assert.ok(!evalPolicy.includes("anthropic.*"), "named models only");
  }
  t["coderhelm-prod-storage"].hasResourceProperties("AWS::S3::Bucket", { BucketName: "coderhelm-prod-data" });
  t["coderhelm-prod-log-analyzer"].hasResourceProperties("AWS::S3::Bucket", { BucketName: "coderhelm-public" });
  // No allowlist entries come from the hosted config.
  assert.ok(!json(t["coderhelm-prod-database"]).includes("batchWriteItem"));
});

test("fresh self-host config without a domain: nothing hosted-specific, one CloudFront URL", () => {
  const cfg = selfHost();
  const t = synth(cfg);
  assert.ok(t["coderhelm-prod-web"], "web stack");
  for (const [name, tpl] of Object.entries(t)) {
    const s = json(tpl);
    assert.ok(!s.includes("coderhelm.com"), `${name} mentions the hosted domain`);
    assert.ok(!s.includes("654654210434"), `${name} mentions the hosted account`);
    assert.ok(!s.includes("repo:CoderHelm/coderhelm-platform"), `${name} trusts the hosted repository's CI`);
    assert.ok(!s.includes("AWS::Route53::RecordSet"), `${name} creates DNS records`);
    assert.ok(!s.includes("AWS::CertificateManager::Certificate"), `${name} creates certificates`);
  }

  // Globally unique names carry the account.
  t["coderhelm-prod-storage"].hasResourceProperties("AWS::S3::Bucket", { BucketName: "coderhelm-prod-data-111122223333" });
  t["coderhelm-prod-worker"].hasResourceProperties("AWS::S3::Bucket", { BucketName: "coderhelm-prod-sandbox-111122223333" });
  t["coderhelm-prod-api"].hasResourceProperties("AWS::Cognito::UserPoolDomain", { Domain: "coderhelm-prod-111122223333" });

  // The services find their URL in SSM, and may read it.
  for (const [stack, fn] of [
    ["coderhelm-prod-api", "coderhelm-prod-gateway"],
    ["coderhelm-prod-worker", "coderhelm-prod-worker"],
    ["coderhelm-prod-streaming", "coderhelm-prod-streaming"],
  ]) {
    const env = envOf(t[stack], fn);
    assert.equal(env.APP_URL, undefined, fn);
    assert.equal(env.PUBLIC_URL_PARAMETER, "/coderhelm-prod/public-url", fn);
    assert.equal(env.PLATFORM_ADMIN_EMAILS, "owner@example.org", fn);
    assert.equal(env.SITE_URL, "", fn);
    assert.equal(env.MODEL_PROVIDER, undefined, fn);
    assert.ok(json(t[stack]).includes("parameter/coderhelm-prod/public-url"), `${fn} may read the parameter`);
  }
  t["coderhelm-prod-web"].hasResourceProperties("AWS::SSM::Parameter", { Name: "/coderhelm-prod/public-url" });

  // One distribution: the streams first (Chat's answers outlast the HTTP API's
  // 30 seconds), then the API paths, the App map's frame, then the dashboard.
  const dist = Object.values(t["coderhelm-prod-web"].findResources("AWS::CloudFront::Distribution"))[0] as any;
  const paths = dist.Properties.DistributionConfig.CacheBehaviors.map((b: any) => b.PathPattern);
  assert.deepEqual(paths, [STREAM_PATH, BRAIN_STREAM_PATH, TERMINAL_STREAM_PATH, ...API_PATHS, WELL_KNOWN_PATH, APP_MAP_FRAME_PATH]);
  // The Apple Pay domain file is served as uploaded: the dashboard's bucket,
  // no pages function (which would add /index.html), the usual headers. The
  // API's /.well-known/oauth-* paths match first.
  const wellKnown = dist.Properties.DistributionConfig.CacheBehaviors.find((b: any) => b.PathPattern === WELL_KNOWN_PATH);
  assert.equal(wellKnown.FunctionAssociations, undefined);
  assert.equal(wellKnown.TargetOriginId, dist.Properties.DistributionConfig.DefaultCacheBehavior.TargetOriginId);
  assert.deepEqual(wellKnown.ResponseHeadersPolicyId, dist.Properties.DistributionConfig.DefaultCacheBehavior.ResponseHeadersPolicyId);
  assert.ok(paths.indexOf("/.well-known/oauth-*") < paths.indexOf(WELL_KNOWN_PATH));
  // The App map's frame (Floorplan's viewer in a sandboxed iframe) may be
  // framed by the install only, and reaches no network; every other page
  // keeps the headers that deny framing.
  const policies = t["coderhelm-prod-web"].findResources("AWS::CloudFront::ResponseHeadersPolicy") as Record<string, any>;
  const frameBehavior = dist.Properties.DistributionConfig.CacheBehaviors.find((b: any) => b.PathPattern === APP_MAP_FRAME_PATH);
  const framePolicy = policies[frameBehavior.ResponseHeadersPolicyId.Ref].Properties.ResponseHeadersPolicyConfig.SecurityHeadersConfig;
  assert.equal(framePolicy.FrameOptions.FrameOption, "SAMEORIGIN");
  assert.equal(framePolicy.ContentSecurityPolicy.ContentSecurityPolicy, APP_MAP_FRAME_CSP);
  assert.match(APP_MAP_FRAME_CSP, /connect-src 'none'/);
  const defaultPolicy = policies[dist.Properties.DistributionConfig.DefaultCacheBehavior.ResponseHeadersPolicyId.Ref].Properties.ResponseHeadersPolicyConfig.SecurityHeadersConfig;
  assert.equal(defaultPolicy.FrameOptions.FrameOption, "DENY");
  assert.equal(dist.Properties.DistributionConfig.Aliases, undefined);

  // No Google sign-in, no OAuth client, Cognito's own email.
  t["coderhelm-prod-api"].resourceCountIs("AWS::Cognito::UserPoolIdentityProvider", 0);
  const pool = Object.values(t["coderhelm-prod-api"].findResources("AWS::Cognito::UserPool"))[0] as any;
  assert.equal(pool.Properties.EmailConfiguration.EmailSendingAccount, "COGNITO_DEFAULT");
  // Same origin: no CORS on the API.
  const api = Object.values(t["coderhelm-prod-api"].findResources("AWS::ApiGatewayV2::Api"))[0] as any;
  assert.equal(api.Properties.CorsConfiguration, undefined);

  // Hosted-only pieces are absent.
  assert.equal(t["coderhelm-prod-worker"].findResources("AWS::IAM::Role", { Properties: { RoleName: "coderhelm-prod-reviewer-evals" } }) && Object.keys(t["coderhelm-prod-worker"].findResources("AWS::IAM::Role", { Properties: { RoleName: "coderhelm-prod-reviewer-evals" } })).length, 0);
  assert.equal(Object.keys(t["coderhelm-prod-log-analyzer"].findResources("AWS::S3::Bucket")).length, 0);

  // The admin can sign up.
  assert.ok(json(t["coderhelm-prod-database"]).includes("EMAIL#owner@example.org"));

  // The email identity is the sender's domain, and emails link to the CloudFront URL.
  t["coderhelm-prod-email"].hasResourceProperties("AWS::SES::EmailIdentity", { EmailIdentity: "example.org" });
  assert.ok(json(t["coderhelm-prod-email"]).includes("Fn::ImportValue"), "email templates link to the web stack's URL");
});

test("self-host: the gateway and worker read the install's own account with this release's read-only permissions", () => {
  const t = synth(selfHost());
  // Every permission the services check a role against (services/common/src/log_reader.rs ABILITIES).
  const rs = fs.readFileSync(path.join(INFRA, "..", "services", "common", "src", "log_reader.rs"), "utf8");
  const all = rs.slice(rs.indexOf("pub const ABILITIES"), rs.indexOf("];", rs.indexOf("pub const ABILITIES")));
  // Knowledge imports from S3 read a bucket only with the team's CoderHelmLogReader role, whose stack
  // names each bucket (services/common/src/knowledge/sources/s3.rs): the install's own role never gains
  // read on the account's buckets.
  // Copying into Bedrock likewise writes a knowledge base only with that role (hosted, or another
  // account); a self-hosted install copies into an S3 folder its own export stack opens to it
  // (services/common/src/knowledge/bedrock_sync.rs), so its own role gains no knowledge base writes.
  const without = (src: string, key: string) => {
    const at = src.indexOf(`key: "${key}"`);
    assert.ok(at > 0, `the ${key} ability`);
    const start = src.lastIndexOf("Ability {", at);
    const next = src.indexOf("Ability {", at);
    return src.slice(0, start) + (next > 0 ? src.slice(next) : "");
  };
  // Inspector and Health are switches (off by default) like infrastructure
  // vulnerabilities (on by default): their statements are there, each behind its condition.
  // Applying approved database maintenance is a write a team grants its own
  // CoderHelmLogReader role; the install's own role only reads.
  // WAF logs, databases and warehouses are read through the connected account's
  // CoderHelmLogReader role in every account, the install's own too (own-account-read.ts,
  // OWN_CONDITIONS): the install's own role gains no Athena, Glue, bucket or database reads.
  const abilities = ["imports", "sync", "maintenance", "waf_logs", "databases", "warehouses"].reduce(without, all);
  const needed = [...new Set([...abilities.matchAll(/"([a-z0-9-]+:[A-Za-z]+)"/g)].map((m) => m[1]))];
  assert.ok(needed.length > 20, `${needed.length} actions`);
  for (const [stack, fn] of [
    ["coderhelm-prod-api", "coderhelm-prod-gateway"],
    ["coderhelm-prod-worker", "coderhelm-prod-worker"],
  ]) {
    const policies = Object.values(t[stack].findResources("AWS::IAM::ManagedPolicy")).filter((p: any) =>
      String(p.Properties.Description ?? "").includes("this install's own AWS account"),
    ) as any[];
    assert.equal(policies.length, 1, `${fn}: one read policy`);
    const doc = JSON.stringify(policies[0].Properties.PolicyDocument);
    for (const a of needed) assert.ok(doc.includes(`"${a}"`), `${fn} lacks ${a}`);
    for (const a of ["s3:GetObject", "s3:ListBucket", "kms:Decrypt"]) assert.ok(!doc.includes(`"${a}"`), `${fn} must not read buckets with ${a}`);
    // Only reads: list, describe, get, query, never a write.
    const actions: string[] = plainStatements(policies[0].Properties.PolicyDocument.Statement).flatMap((s: any) => ([] as string[]).concat(s.Action));
    for (const a of actions) assert.match(a, /^[a-z0-9-]+:(List|Describe|Get|Filter|Start(Query)?$|Stop(Query)?$|BatchGet|Simulate|InvokeRestApi|Retrieve$)/, a);
    // It checks its own permissions on its own role only.
    const sim = plainStatements(policies[0].Properties.PolicyDocument.Statement).find((s: any) => ([] as string[]).concat(s.Action).includes("iam:SimulatePrincipalPolicy"));
    assert.ok(JSON.stringify(sim.Resource).includes("Fn::GetAtt"), "its own role's ARN");
    // Each optional read is one statement behind the stack's own switch, whose parameter has the default.
    const raw = policies[0].Properties.PolicyDocument.Statement as any[];
    const switched = raw.filter((x) => x["Fn::If"]).map((x) => [x["Fn::If"][0], x["Fn::If"][1].Sid]);
    assert.deepEqual(switched, [
      ["OwnReadsInfrastructure", "ReadInfrastructureVersions"],
      ["OwnReadsInfrastructure", "ReadPublicAmiParameters"],
      ["OwnReadsInspector", "ReadInspectorFindings"],
      ["OwnReadsHealth", "ReadHealthEvents"],
    ]);
    const params = t[stack].toJSON().Parameters;
    assert.equal(params.InfrastructureVulnerabilities.Default, "on");
    assert.equal(params.InspectorFindings.Default, "off");
    assert.equal(params.HealthEvents.Default, "off");
    assert.deepEqual(t[stack].toJSON().Conditions.OwnReadsInspector, { "Fn::Equals": [{ Ref: "InspectorFindings" }, "on"] });
    // The function knows its role, so it reads its own account with it.
    const env = envOf(t[stack], fn);
    assert.ok(env.INSTALL_OWN_ROLE_ARN, `${fn} names its own role`);
  }
});

test("hosted: no read policy for an own account and no own role", () => {
  const cfg = loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "654654210434" });
  const t = synth(cfg, zoneContext("654654210434", "us-east-1", "coderhelm.com"));
  for (const [stack, fn] of [
    ["coderhelm-prod-api", "coderhelm-prod-gateway"],
    ["coderhelm-prod-worker", "coderhelm-prod-worker"],
  ]) {
    assert.ok(!json(t[stack]).includes("this install's own AWS account"), stack);
    assert.equal(envOf(t[stack], fn).INSTALL_OWN_ROLE_ARN, undefined, fn);
  }
});

test("self-host with a domain in another region and Bedrock", () => {
  const cfg = selfHost({
    region: "eu-west-1",
    domain: { hostname: "helm.example.org", certificateArn: CERT },
    models: { provider: "bedrock", bedrockInferencePrefix: "eu." },
    email: { from: "helm@example.org" },
    integrations: { googleSignIn: true },
  });
  const t = synth(cfg);
  // The certificate is the admin's (us-east-1); CoderHelm never changes DNS.
  assert.equal(t["coderhelm-prod-web-certificate"], undefined, "no certificate stack");
  t["coderhelm-prod-web"].resourceCountIs("AWS::Route53::RecordSet", 0);

  // Google sign-in on in an old config: a self-hosted install never gets it,
  // and the update removes the provider it had.
  t["coderhelm-prod-api"].resourceCountIs("AWS::Cognito::UserPoolIdentityProvider", 0);
  const gw = envOf(t["coderhelm-prod-api"], "coderhelm-prod-gateway");
  assert.equal(gw.GOOGLE_SIGN_IN, "false");
  assert.equal(gw.APP_URL, "https://helm.example.org");
  assert.equal(gw.MODEL_PROVIDER, "bedrock");
  assert.equal(gw.BEDROCK_INFERENCE_PREFIX, "eu.");
  const worker = json(t["coderhelm-prod-worker"]);
  assert.ok(worker.includes("bedrock:InvokeModelWithResponseStream"));
  assert.ok(worker.includes("foundation-model/anthropic.*"));

  // No DNS records for the sender either: SES shows its DKIM records to add.
  t["coderhelm-prod-email"].resourceCountIs("AWS::Route53::RecordSet", 0);
});

test("optional parts can be turned off", () => {
  const t = synth(selfHost({ integrations: { sandbox: false, logAnalyzer: false, weeklySummary: false } }));
  t["coderhelm-prod-worker"].resourceCountIs("AWS::CodeBuild::Project", 0);
  assert.equal(t["coderhelm-prod-log-analyzer"], undefined);
  const env = envOf(t["coderhelm-prod-worker"], "coderhelm-prod-worker");
  assert.equal(env.SANDBOX_PROJECT_NAME, undefined);
  // The weekly summary is the install admin's choice at runtime (Settings,
  // Emails): the schedule stays, and the config starts it off.
  assert.equal(env.WEEKLY_SUMMARY_ENABLED, "true");
  assert.equal(env.OPTIONAL_EMAIL_DEFAULTS, "");
  t["coderhelm-prod-api"].hasResourceProperties("AWS::Events::Rule", { Name: "coderhelm-prod-weekly-summary", State: "ENABLED" });
});

test("the sandbox build role has no S3 access: builds use the URLs the worker signs", () => {
  const t = synth(selfHost())["coderhelm-prod-worker"];
  const projects = t.findResources("AWS::CodeBuild::Project");
  assert.equal(Object.keys(projects).length, 1);
  const role = JSON.stringify(Object.values(projects)[0].Properties.ServiceRole);
  const roleId = role.match(/"Fn::GetAtt":\["([^"]+)"/)?.[1];
  assert.ok(roleId, role);
  for (const [id, pol] of Object.entries(t.findResources("AWS::IAM::Policy"))) {
    if (!JSON.stringify(pol.Properties.Roles ?? []).includes(roleId!)) continue;
    const actions = JSON.stringify(plainStatements(pol.Properties.PolicyDocument.Statement).map((st: { Action: unknown }) => st.Action));
    assert.ok(!/s3:/i.test(actions), `${id} gives the sandbox build role S3 actions: ${actions}`);
  }
  // The buildspec fetches and uploads through presigned URLs, never the CLI.
  const spec = JSON.stringify(Object.values(projects)[0].Properties.Source);
  assert.ok(spec.includes("SANDBOX_GET_URL") && spec.includes("SANDBOX_PUT_URL"), spec);
  assert.ok(!spec.includes("aws s3 cp"), spec);
});

test("the sandbox's own role reaches no bucket, and environments are private and expire", () => {
  const worker = synth(selfHost())["coderhelm-prod-worker"];
  const [env] = (Object.values(worker.findResources("AWS::S3::Bucket")) as any[]).filter((b) => JSON.stringify(b.Properties.BucketName).includes("coderhelm-prod-envs"));
  assert.ok(env);
  assert.equal(env.Properties.PublicAccessBlockConfiguration.RestrictPublicBuckets, true);
  assert.equal(env.Properties.LifecycleConfiguration.Rules[0].ExpirationInDays, 30);
  const [project] = Object.values(worker.findResources("AWS::CodeBuild::Project")) as any[];
  const role = project.Properties.ServiceRole["Fn::GetAtt"][0];
  const policies = (Object.values(worker.findResources("AWS::IAM::Policy")) as any[]).filter((p) => JSON.stringify(p.Properties.Roles).includes(role));
  assert.ok(policies.length > 0);
  for (const p of policies) assert.doesNotMatch(JSON.stringify(p.Properties.PolicyDocument), /"s3:|"dynamodb:|"secretsmanager:|"kms:/);
});

test("cloud machines are off everywhere: no image, role, permission or variable", () => {
  const configs = [selfHost(), loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "111122223333" })];
  for (const cfg of configs) assert.equal(cfg.integrations.machines, false);
  const all = Object.values(synth(selfHost())).map(json).join("");
  assert.doesNotMatch(all, /[Mm]icrovm|MACHINE_IMAGES|-machine-/);
  assert.match(validateConfig({ account: "111122223333", region: "us-west-2", access: { owner: "launch", id: "abcdef" }, integrations: { machines: true } } as unknown as CoderhelmConfig).join(), /integrations\.machines/);
});

test("cloud machines, when on: our own images, no role for a machine, and each service does only its part", () => {
  const live = path.join(STUBS, "coderhelm-live");
  const program = Buffer.alloc(64);
  program.write("\x7fELF", "latin1");
  program[18] = 0x3e;
  fs.writeFileSync(live, program);
  process.env.MACHINE_LIVE_BIN = live;
  try {
    const all = synth(selfHost({ integrations: { machines: true } }));
    const worker = all["coderhelm-prod-worker"];
    const images = Object.values(worker.findResources("AWS::Lambda::MicrovmImage")) as any[];
    assert.deepEqual(images.map((i) => [i.Properties.Name, i.Properties.Resources[0].MinimumMemoryInMiB]), [["coderhelm-prod-machine-small", 2048], ["coderhelm-prod-machine-medium", 4096], ["coderhelm-prod-machine-large", 8192]]);
    for (const i of images) {
      // A value put in an image would be in every team's machine.
      assert.deepEqual(i.Properties.EnvironmentVariables, []);
      assert.deepEqual(i.Properties.AdditionalOsCapabilities, []);
      assert.equal(i.Properties.Hooks.Port, 7680);
    }
    // The build's role reads its one file and writes its log, for this account's builds only.
    const [id, role] = (Object.entries(worker.findResources("AWS::IAM::Role")) as [string, any][]).find(([, r]) => r.Properties.RoleName === "coderhelm-prod-machine-images")!;
    assert.equal(role.Properties.AssumeRolePolicyDocument.Statement[0].Condition.StringEquals["aws:SourceAccount"], "111122223333");
    const [policy] = (Object.values(worker.findResources("AWS::IAM::Policy")) as any[]).filter((p) => JSON.stringify(p.Properties.Roles).includes(id));
    assert.deepEqual(policy.Properties.PolicyDocument.Statement.map((s: any) => s.Action), ["s3:GetObject", ["logs:CreateLogStream", "logs:PutLogEvents"]]);
    assert.match(JSON.stringify(policy.Properties.PolicyDocument.Statement[0].Resource), /\.zip"$/);
    // Who may do what with a machine, and that nobody may give one a role or open a shell in it.
    const on = (t: Template) => {
      const found = ["AWS::IAM::Policy", "AWS::IAM::ManagedPolicy"].flatMap((k) => Object.values(t.findResources(k)) as any[]).flatMap((p) => plainStatements(p.Properties.PolicyDocument.Statement) as any[]);
      return found.filter((s) => /icrovm|NetworkConnector/.test(JSON.stringify(s.Action)));
    };
    const gateway = on(all["coderhelm-prod-api"]);
    assert.deepEqual(gateway.map((s) => [s.Action].flat()), [["lambda:GetMicrovm", "lambda:CreateMicrovmAuthToken"]]);
    // The held machine's terminal goes through the streaming function: a look and a token, no more.
    assert.deepEqual(on(all["coderhelm-prod-streaming"]).map((s) => [s.Action].flat()), [["lambda:GetMicrovm", "lambda:CreateMicrovmAuthToken"]]);
    const names = on(worker).flatMap((s) => [s.Action].flat());
    assert.deepEqual([...names].sort(), ["lambda:CreateMicrovmAuthToken", "lambda:GetMicrovm", "lambda:PassNetworkConnector", "lambda:ResumeMicrovm", "lambda:RunMicrovm", "lambda:SuspendMicrovm", "lambda:TerminateMicrovm"]);
    for (const s of [...gateway, ...on(worker)].filter((s) => s.Action !== "lambda:PassNetworkConnector")) {
      for (const r of [s.Resource].flat()) assert.match(r, /^arn:aws:lambda:us-west-2:111122223333:microvm-image:coderhelm-prod-machine-(small|medium|large)$/);
    }
    for (const [name, t] of Object.entries(all)) assert.ok(!json(t).includes(`"iam:PassRole","Effect":"Allow","Resource":{"Fn::GetAtt":["${id}"`), name);
    assert.equal(envOf(worker, "coderhelm-prod-worker").MACHINE_IMAGES, "arn:aws:lambda:us-west-2:111122223333:microvm-image:coderhelm-prod-machine-");
  } finally {
    delete process.env.MACHINE_LIVE_BIN;
  }
  // The live view's program is what makes a machine useful: none is built without it, or with one that can't run in it.
  assert.throws(() => synth(selfHost({ integrations: { machines: true } })), /MACHINE_LIVE_BIN/);
});

test("the machine image is built from CoderHelm's files and never runs a team's", () => {
  const file = fs.readFileSync(path.join(INFRA, "machine", "Dockerfile"), "utf8");
  const copies = file.split("\n").filter((l) => /^(COPY|ADD) /.test(l));
  assert.deepEqual(copies, ["COPY boot.py egress_proxy.py /opt/coderhelm/", "COPY coderhelm-live /usr/local/bin/coderhelm-live"]);
  assert.doesNotMatch(file, /^ARG |SECRET|TOKEN/m);
});

test("a dashboard build is uploaded with the runtime config", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "chdash-"));
  fs.writeFileSync(path.join(dir, "index.html"), "<html></html>");
  fs.mkdirSync(path.join(dir, "_next"));
  fs.writeFileSync(path.join(dir, "_next", "a.js"), "x");
  const t = synth(selfHost({ dashboard: { assetDir: dir } }));
  const deployments = t["coderhelm-prod-web"].findResources("Custom::CDKBucketDeployment");
  assert.equal(Object.keys(deployments).length, 2);
  // The pages' link previews get the install's own address (the dashboard
  // writes DASHBOARD_URL_PLACEHOLDER); the hashed scripts are left alone.
  const pages = Object.entries<any>(deployments).find(([id]) => id.startsWith("DashboardPages"))![1];
  const assets = Object.entries<any>(deployments).find(([id]) => id.startsWith("DashboardAssets"))![1];
  const markers = JSON.stringify(pages.Properties.SourceMarkers);
  assert.ok(markers.includes(`"${DASHBOARD_URL_PLACEHOLDER}":`), markers);
  assert.match(markers, /DistributionDomainName|https:\/\//, "replaced by the public URL");
  assert.equal(pages.Properties.SourceMarkers[0][DASHBOARD_URL_PLACEHOLDER].toString().includes("invalid"), false);
  assert.ok(!JSON.stringify(assets.Properties.SourceMarkers ?? []).includes(DASHBOARD_URL_PLACEHOLDER));
  assert.throws(() => synth(selfHost({ dashboard: { assetDir: STUBS } })), /has no index.html/);
});

test("updates: on by default for self-host, with a least-privilege build role; off removes them", () => {
  const cfg = selfHost({ updates: { auto: true, window: "Sat 22:00", timezone: "Europe/Berlin", majors: "ask", webhookUrl: "https://hooks.example.org/x" } });
  const t = synth(cfg);
  const u = t["coderhelm-prod-updates"];
  assert.ok(u, "updates stack");
  u.hasResourceProperties("AWS::CodeBuild::Project", { Name: "coderhelm-prod-update", ConcurrentBuildLimit: 1 });
  u.hasResourceProperties("AWS::Events::Rule", { Name: "coderhelm-prod-update-check", ScheduleExpression: "rate(1 hour)" });
  const updater = envOf(u, "coderhelm-prod-updater");
  assert.deepEqual(JSON.parse(updater.UPDATE_DEFAULTS as string), { auto: true, channel: "stable", day: "sat", hour: 22, timezone: "Europe/Berlin", majors: "ask" });
  assert.equal(updater.ADMIN_EMAILS, "owner@example.org");
  assert.equal(updater.UPDATE_WEBHOOK_URL, "https://hooks.example.org/x");
  assert.ok(updater.CODERHELM_CONFIG_FINGERPRINT);
  // The build deploys only through the CDK bootstrap roles: no admin policy.
  const role = Object.values(u.findResources("AWS::IAM::Role", { Properties: { RoleName: "coderhelm-prod-update-build" } }))[0] as any;
  assert.equal(role.Properties.ManagedPolicyArns, undefined);
  const policies = JSON.stringify(u.findResources("AWS::IAM::Policy"));
  assert.ok(policies.includes(":role/cdk-*"));
  assert.ok(!policies.includes('"Action":"*"'));
  // The build checks the release signature before installing it.
  const spec = JSON.stringify(u.findResources("AWS::CodeBuild::Project"));
  assert.ok(spec.includes("cosign verify-blob"));
  assert.ok(spec.includes("--require-signature --auto-rollback"));
  const commands: string[] = [...Object.values((updateBuildSpec(cfg) as any).spec.phases)].flatMap((p: any) => p.commands);
  const verifyAt = commands.indexOf(VERIFY_SUMS);
  assert.ok(verifyAt >= 0, "exact identity: release.yml on refs/tags/$VERSION");
  assert.ok(commands.indexOf(CHECK_VERSION) >= 0 && commands.indexOf(CHECK_VERSION) < verifyAt, "VERSION must be a release tag first");
  assert.ok(verifyAt < commands.findIndex((c) => c.startsWith("npm install")), "verified before the installer is installed");
  const tagAt = commands.indexOf(verifyTagCommands()[0]);
  assert.ok(tagAt > 0 && tagAt < verifyAt, "the tag (maintainer key, on main) is checked before the signature");
  for (const line of verifyTagCommands()) assert.ok(commands.includes(line), line);
  assert.doesNotMatch(commands.join("\n"), /identity-regexp|insecure-ignore|ignore-tlog/);
  assert.ok(commands.some((c) => c.includes(COSIGN_LINUX_AMD64_SHA256)), "cosign pinned by its hash");
  assert.ok(commands.includes("npm install -g --ignore-scripts ./coderhelm-selfhost.tgz"));
  // The gateway knows the updater and may call it.
  assert.equal(envOf(t["coderhelm-prod-api"], "coderhelm-prod-gateway").UPDATER_FUNCTION_NAME, "coderhelm-prod-updater");
  assert.ok(json(t["coderhelm-prod-api"]).includes("function:coderhelm-prod-updater"));
  // An install from the CLI has no access stack's reader update: its own account's
  // CoderHelmLogReader is updated like any other account's (native-access.test.ts has the one-stack install).
  assert.equal(envOf(t["coderhelm-prod-api"], "coderhelm-prod-gateway").INSTALL_READER_KEPT, undefined);

  const off = synth(selfHost({ updates: { enabled: false } }));
  assert.equal(off["coderhelm-prod-updates"], undefined);
  assert.equal(envOf(off["coderhelm-prod-api"], "coderhelm-prod-gateway").UPDATER_FUNCTION_NAME, undefined);
});

test("the release stamp reaches the services and the dashboard", () => {
  process.env.CODERHELM_VERSION = "v1.2.3";
  process.env.CODERHELM_COMMIT = "abc1234";
  try {
    const t = synth(selfHost());
    const gw = envOf(t["coderhelm-prod-api"], "coderhelm-prod-gateway");
    assert.equal(gw.CODERHELM_VERSION, "v1.2.3");
    assert.equal(gw.CODERHELM_COMMIT, "abc1234");
    assert.match(String(gw.CODERHELM_CONFIG_FINGERPRINT), /^[0-9a-f]{12}$/);
    assert.match(runtimeConfigScript(selfHost()), /"version":"v1\.2\.3"/, "runtime-config.js carries the version");
  } finally {
    delete process.env.CODERHELM_VERSION;
    delete process.env.CODERHELM_COMMIT;
  }
  // The hosted deployment is not stamped (its templates stay as they are).
  const hosted = loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "654654210434" });
  assert.equal(hosted.updates.enabled, false);
});

test("AWS connections: a self-hosted install's roles trust its own account, from its own release's template", () => {
  process.env.CODERHELM_VERSION = "v1.2.3";
  try {
    const t = synth(selfHost());
    for (const [stack, fn] of [
      ["coderhelm-prod-api", "coderhelm-prod-gateway"],
      ["coderhelm-prod-worker", "coderhelm-prod-worker"],
      ["coderhelm-prod-streaming", "coderhelm-prod-streaming"],
    ]) {
      const env = envOf(t[stack], fn);
      // This install's own account (the stack's), never CoderHelm's.
      assert.equal(env.CODERHELM_ACCOUNT_ID, "111122223333", fn);
      assert.equal(env.LOG_READER_TEMPLATE_URL, "https://coderhelm-public.s3.amazonaws.com/launch/v1.2.3/coderhelm-log-reader.yaml", fn);
      assert.equal(env.RESOURCE_PREFIX, "coderhelm-prod", fn);
    }
    const analyzer = envOf(t["coderhelm-prod-log-analyzer"], "coderhelm-prod-log-analyzer");
    assert.equal(analyzer.CODERHELM_ACCOUNT_ID, "111122223333");
  } finally {
    delete process.env.CODERHELM_VERSION;
  }
  // A development build (no release) and an operator's own template.
  const dev = envOf(synth(selfHost())["coderhelm-prod-api"], "coderhelm-prod-gateway");
  assert.equal(dev.LOG_READER_TEMPLATE_URL, "https://coderhelm-public.s3.amazonaws.com/cfn/coderhelm-log-reader.yaml");
  const own = envOf(synth(selfHost({ logReaderTemplateUrl: "https://my-bucket.s3.amazonaws.com/coderhelm-log-reader.yaml" }))["coderhelm-prod-api"], "coderhelm-prod-gateway");
  assert.equal(own.LOG_READER_TEMPLATE_URL, "https://my-bucket.s3.amazonaws.com/coderhelm-log-reader.yaml");

  // The gateway, the worker and the analyzer may take on a team's role
  // (in any account, the install's own included), and nothing else of it.
  const t = synth(selfHost());
  for (const stack of ["coderhelm-prod-api", "coderhelm-prod-worker", "coderhelm-prod-log-analyzer"]) {
    const s = json(t[stack]);
    assert.ok(s.includes("arn:aws:iam::*:role/CoderHelmLogReader"), `${stack} may assume the log reader role`);
  }
  // The role's name prefix the trust policy is narrowed to matches the
  // stacks whose generated role names start with it.
  for (const name of Object.keys(t)) assert.ok(name.startsWith("coderhelm-prod-"), name);
});

test("AWS connections: the role and update templates are released with each version", () => {
  const wf = fs.readFileSync(path.join(INFRA, "..", ".github", "workflows", "release.yml"), "utf8");
  for (const f of ["coderhelm-log-reader.yaml", "coderhelm-log-reader-update.yaml", "coderhelm-aws-access.yaml", "coderhelm-bedrock-export.yaml"]) {
    assert.ok(wf.includes(`cp infra/cfn/${f} dist/${f}`), `${f} is built into the release`);
    assert.ok(wf.includes(`dist/${f}`) && wf.includes(f + " "), `${f} is in SHA256SUMS`);
  }
  // Published write-once under launch/<tag>/, which the publisher role may write.
  assert.ok(wf.includes(`for f in coderhelm-log-reader.yaml coderhelm-log-reader-update.yaml coderhelm-aws-access.yaml coderhelm-bedrock-export.yaml; do printf '%s\\t%s\\t%s\\n' "dist/$f" "launch/$TAG/$f" text/yaml >> "$L"; done`));
  // The auto release publishes the same files.
  const auto = fs.readFileSync(path.join(INFRA, "..", ".github", "workflows", "auto-release.yml"), "utf8");
  assert.ok(auto.includes(`for f in coderhelm-log-reader.yaml coderhelm-log-reader-update.yaml coderhelm-aws-access.yaml coderhelm-bedrock-export.yaml; do printf '%s\\t%s\\t%s\\n' "$d/$f" "launch/$TAG/$f" text/yaml >> "$L"; done`));
  assert.ok(wf.includes(`printf '%s\\t%s\\t%s\\n' dist/coderhelm.json "launch/$TAG/coderhelm.json" application/json >> "$L"\n          bash .github/scripts/publish-once.sh "$L"`), "the native parent template is published, last");
  const publish = fs.readFileSync(path.join(INFRA, "..", ".github", "scripts", "publish-once.sh"), "utf8");
  assert.ok(publish.includes("--if-none-match '*'"), "never replaced");
  const role = fs.readFileSync(path.join(INFRA, "cfn", "coderhelm-log-reader.yaml"), "utf8");
  assert.ok(role.includes('"sts:ExternalId": !Ref ExternalId'));
  assert.ok(role.includes('"aws:PrincipalArn": !Sub "arn:aws:iam::${CoderHelmAccountId}:role/${TrustedRolePrefix}*"'));
});

/** Does an HTTP API route key (`GET /api/{proxy+}`) take this request? */
function routeTakes(routeKey: string, method: string, requestPath: string): boolean {
  const [m, pattern] = routeKey.split(" ");
  if (m !== method && m !== "ANY") return false;
  const want = pattern.split("/");
  const got = requestPath.split("/");
  for (let i = 0; i < want.length; i++) {
    if (want[i] === "{proxy+}") return got.length > i;
    if (got[i] === undefined) return false;
    if (/^\{[^}]+\}$/.test(want[i])) continue;
    if (want[i] !== got[i]) return false;
  }
  return want.length === got.length;
}

test("every public API path, and the OpenAPI document itself, has an HTTP API route to the gateway", () => {
  const cfg = loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "654654210434" });
  const api = synth(cfg, zoneContext("654654210434", "us-east-1", "coderhelm.com"))["coderhelm-prod-api"];
  const keys = Object.values(api.findResources("AWS::ApiGatewayV2::Route")).map((r: any) => String(r.Properties.RouteKey));
  const spec = JSON.parse(fs.readFileSync(path.join(INFRA, "..", "docs", "api", "openapi.json"), "utf8"));
  const wanted: [string, string][] = [["GET", "/openapi.json"]];
  for (const [p, item] of Object.entries<Record<string, unknown>>(spec.paths)) {
    for (const m of Object.keys(item)) {
      // A path parameter stands for one segment: fill it with a sample value.
      wanted.push([m.toUpperCase(), p.replace(/\{[^}]+\}/g, "x")]);
    }
  }
  const missing = wanted.filter(([m, p]) => !keys.some((k) => routeTakes(k, m, p)));
  assert.deepEqual(missing, [], `no HTTP API route for: ${missing.map((w) => w.join(" ")).join(", ")}`);
  // The matcher itself.
  assert.ok(routeTakes("GET /api/{proxy+}", "GET", "/api/runs/x"));
  assert.ok(!routeTakes("GET /api/{proxy+}", "GET", "/api"));
  assert.ok(!routeTakes("POST /webhooks/github", "POST", "/webhooks/ci/tests/results"));
});

test("single origin: every public route the gateway serves outside /api reaches it through CloudFront", () => {
  const main = fs.readFileSync(path.join(INFRA, "..", "services", "gateway", "src", "main.rs"), "utf8");
  // Top-level routers, and the paths of the routers nested there.
  const nested = [...main.matchAll(/\.nest\("(\/[a-z-]+)",\s*([a-z_]+)\)/g)].map((m) => ({ prefix: m[1], router: m[2] }));
  assert.ok(nested.length >= 6, "found the top-level routers");
  const covered = (p: string) =>
    API_PATHS.some((a) => (a.endsWith("/*") ? p.startsWith(a.slice(0, -1)) : a.endsWith("*") ? p.startsWith(a.slice(0, -1)) : p === a));
  // Hosted-only: the hosted API's hybrid relay (a self-hosted install never serves it).
  const hostedOnly = ["/hybrid"];
  for (const { prefix, router } of nested) {
    if (hostedOnly.includes(prefix)) continue;
    const body = main.slice(main.indexOf(`let ${router} = Router::new()`));
    const end = body.indexOf(";");
    const paths = [...body.slice(0, end).matchAll(/\.route\(\s*"([^"]+)"/g)].map((m) => prefix + m[1]);
    for (const p of paths.length ? paths : [prefix + "/x"]) {
      assert.ok(covered(p.replace(/:[a-z_]+/g, "x")), `${p} isn't in API_PATHS: on a single-origin install it would reach the dashboard's bucket`);
    }
  }
  // The dashboard's own plugin pages still go to the dashboard.
  assert.ok(!covered("/plugins/installed"));
  assert.ok(covered("/plugins/approve"));
  assert.ok(covered("/agent-approvals/link"));
});

/** The paths main() registers on the top-level router itself (not in a nested router), with the first method of each. */
function topLevelRoutes(): [string, string][] {
  const main = fs.readFileSync(path.join(INFRA, "..", "services", "gateway", "src", "main.rs"), "utf8");
  const start = main.indexOf("    Router::new()\n        // Root health/info");
  assert.ok(start > 0, "found the top-level router");
  const body = main.slice(start, main.indexOf("\n}\n", start));
  return [...body.matchAll(/\.route\(\s*"([^"]+)",\s*(get|post|put|delete)\(/g)].map((m) => [m[2].toUpperCase(), m[1]]);
}

/** The behaviour CloudFront picks for a request path: the first whose pattern matches, else the default. */
function behaviourFor(dist: any, requestPath: string): any {
  const cfgD = dist.Properties.DistributionConfig;
  const matches = (pattern: string) =>
    new RegExp("^" + pattern.split("*").map((s) => s.replace(/[.+?^${}()|[\]\\]/g, "\\$&")).join(".*") + "$").test(requestPath);
  return cfgD.CacheBehaviors.find((b: any) => matches(b.PathPattern)) ?? cfgD.DefaultCacheBehavior;
}

test("every route on the gateway's top-level router reaches it, hosted and self-hosted", () => {
  const routes = topLevelRoutes();
  assert.ok(routes.some(([, p]) => p === "/api/setup/status"), "found the top-level routes");
  const hostedCfg = loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "654654210434" });
  const hosted = synth(hostedCfg, zoneContext("654654210434", "us-east-1", "coderhelm.com"))["coderhelm-prod-api"];
  const hostedKeys = Object.values(hosted.findResources("AWS::ApiGatewayV2::Route")).map((r: any) => String(r.Properties.RouteKey));
  const t = synth(selfHost());
  const selfKeys = Object.values(t["coderhelm-prod-api"].findResources("AWS::ApiGatewayV2::Route")).map((r: any) => String(r.Properties.RouteKey));
  const dist = Object.values(t["coderhelm-prod-web"].findResources("AWS::CloudFront::Distribution"))[0] as any;
  const dashboard = dist.Properties.DistributionConfig.DefaultCacheBehavior.TargetOriginId;
  // "/" is the gateway's own health line on its HTTP API address; the site's
  // root is the dashboard.
  for (const [m, p] of routes.filter(([, p]) => p !== "/")) {
    const sample = p.replace(/:[a-z_]+/g, "x");
    assert.ok(hostedKeys.some((k) => routeTakes(k, m, sample)), `hosted: no HTTP API route for ${m} ${p}`);
    assert.ok(selfKeys.some((k) => routeTakes(k, m, sample)), `self-hosted: no HTTP API route for ${m} ${p}`);
    assert.notEqual(behaviourFor(dist, sample).TargetOriginId, dashboard, `self-hosted: ${p} reaches the dashboard's bucket`);
  }
});

test("the runner's install script, as the Your machine page's command fetches it, reaches the gateway everywhere", () => {
  const runner = fs.readFileSync(path.join(INFRA, "..", "services", "gateway", "src", "routes", "local_runs", "runner.rs"), "utf8");
  const installPath = runner.match(/pub const INSTALL_PATH: &str = "([^"]+)";/)?.[1];
  assert.equal(installPath, "/api/runner/install.sh");
  const dash = fs.readFileSync(path.join(INFRA, "..", "services", "gateway", "src", "routes", "local_runs", "dash.rs"), "utf8");
  assert.match(dash, /"curl -fsSL \{api\}\{\} \| sh -s -- --server \{api\}",\s*super::runner::INSTALL_PATH/, "the self-hosted command uses INSTALL_PATH");

  const hostedCfg = loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "654654210434" });
  const hosted = synth(hostedCfg, zoneContext("654654210434", "us-east-1", "coderhelm.com"))["coderhelm-prod-api"];
  const hostedKeys = Object.values(hosted.findResources("AWS::ApiGatewayV2::Route")).map((r: any) => String(r.Properties.RouteKey));
  assert.ok(hostedKeys.some((k) => routeTakes(k, "GET", installPath!)), "hosted HTTP API route");

  const t = synth(selfHost());
  const selfKeys = Object.values(t["coderhelm-prod-api"].findResources("AWS::ApiGatewayV2::Route")).map((r: any) => String(r.Properties.RouteKey));
  assert.ok(selfKeys.some((k) => routeTakes(k, "GET", installPath!)), "self-hosted HTTP API route");
  const dist = Object.values(t["coderhelm-prod-web"].findResources("AWS::CloudFront::Distribution"))[0] as any;
  const b = behaviourFor(dist, installPath!);
  assert.equal(b.PathPattern, "/api/*");
  assert.notEqual(b.TargetOriginId, dist.Properties.DistributionConfig.DefaultCacheBehavior.TargetOriginId);
  assert.ok(b.AllowedMethods.includes("GET"));
  // The path #1133 first used fell through to the dashboard's bucket.
  assert.equal(behaviourFor(dist, "/runner/install.sh").TargetOriginId, dist.Properties.DistributionConfig.DefaultCacheBehavior.TargetOriginId);
});

test("the MCP server and its sign-in reach the gateway, hosted and self-hosted", () => {
  const cfg = loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "654654210434" });
  const api = synth(cfg, zoneContext("654654210434", "us-east-1", "coderhelm.com"))["coderhelm-prod-api"];
  const keys = Object.values(api.findResources("AWS::ApiGatewayV2::Route")).map((r: any) => String(r.Properties.RouteKey));
  for (const [m, p] of [
    ["POST", "/mcp"],
    ["GET", "/mcp"],
    ["OPTIONS", "/mcp"],
    ["GET", "/.well-known/oauth-protected-resource/mcp"],
    ["GET", "/.well-known/oauth-authorization-server"],
    ["POST", "/oauth/register"],
    ["GET", "/oauth/authorize"],
    ["POST", "/oauth/token"],
    ["POST", "/oauth/revoke"],
  ]) {
    assert.ok(keys.some((k) => routeTakes(k, m, p)), `no HTTP API route for ${m} ${p}`);
  }
  // Single origin: CloudFront sends them to the API, and the dashboard's
  // consent page (/authorize) to the dashboard.
  const covered = (p: string) =>
    API_PATHS.some((a) => (a.endsWith("*") ? p.startsWith(a.slice(0, -1)) : p === a));
  for (const p of ["/mcp", "/.well-known/oauth-protected-resource", "/.well-known/oauth-protected-resource/mcp", "/.well-known/oauth-authorization-server", "/oauth/token"]) {
    assert.ok(covered(p), `${p} isn't in API_PATHS`);
  }
  assert.ok(!covered("/authorize"));
  assert.ok(!covered("/settings/connected-apps"));
});

test("self-host serves the OpenAPI document through CloudFront", () => {
  assert.ok(API_PATHS.includes("/openapi.json"));
});

test("the manifest landing: self-host only, may write only this install's secret", () => {
  const t = synth(selfHost({ models: { provider: "bedrock" } }));
  const api = t["coderhelm-prod-api"];
  const gw = envOf(api, "coderhelm-prod-gateway");
  assert.equal(gw.SETUP_ENDPOINTS, "1");
  // Every service knows it is self-hosted, so no link falls back to the hosted addresses.
  for (const [stack, fn] of [["coderhelm-prod-api", "coderhelm-prod-gateway"], ["coderhelm-prod-worker", "coderhelm-prod-worker"]] as const) {
    assert.equal(envOf(t[stack], fn).SELF_HOSTED, "1", fn);
  }
  const policies = JSON.stringify(api.findResources("AWS::IAM::Policy"));
  assert.ok(policies.includes("SetupStoresGithubAppKeys"));
  assert.ok(policies.includes("secret:coderhelm/prod/secrets-??????"), "only this install's secret");

  // The updater may restart exactly the functions that read the secret.
  const u = t["coderhelm-prod-updates"];
  assert.equal(envOf(u, "coderhelm-prod-updater").REFRESH_FUNCTIONS, "coderhelm-prod-gateway,coderhelm-prod-streaming,coderhelm-prod-worker");
  const up = JSON.stringify(u.findResources("AWS::IAM::Policy"));
  assert.ok(up.includes("RestartSecretReaders"));
  assert.ok(up.includes("function:coderhelm-prod-worker"));

  const hostedCfg = loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "654654210434" });
  const hosted = synth(hostedCfg, zoneContext("654654210434", "us-east-1", "coderhelm.com"));
  assert.equal(envOf(hosted["coderhelm-prod-api"], "coderhelm-prod-gateway").SETUP_ENDPOINTS, undefined);
  assert.equal(envOf(hosted["coderhelm-prod-api"], "coderhelm-prod-gateway").SELF_HOSTED, undefined);
  assert.ok(!JSON.stringify(hosted["coderhelm-prod-api"].findResources("AWS::IAM::Policy")).includes("SetupStoresGithubAppKeys"));
  // The install guide reads launch/latest.json from the public bucket in the browser.
  hosted["coderhelm-prod-log-analyzer"].hasResourceProperties("AWS::S3::Bucket", {
    BucketName: "coderhelm-public",
    CorsConfiguration: { CorsRules: [{ AllowedMethods: ["GET", "HEAD"], AllowedOrigins: ["*"] }] },
  });
});

test("the release roles: only release.yml on a v* tag in the approved release environment, or auto-release.yml on main in release-auto; templates never replaced; latest.json and beta.json alone", () => {
  const cfg = loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "654654210434" });
  const t = synth(cfg, zoneContext("654654210434", "us-east-1", "coderhelm.com"));
  const w = t["coderhelm-prod-worker"];
  const policies = Object.values(w.findResources("AWS::IAM::Policy")) as any[];
  const trust = {
    StringEquals: {
      "token.actions.githubusercontent.com:aud": "sts.amazonaws.com",
      // A job in the release environment, which needs a reviewer's approval...
      "token.actions.githubusercontent.com:sub": "repo:CoderHelm/coderhelm-platform:environment:release",
    },
    StringLike: {
      // ...that is release.yml itself, run on a v* tag: another workflow naming the environment gets nothing.
      "token.actions.githubusercontent.com:job_workflow_ref": "CoderHelm/coderhelm-platform/.github/workflows/release.yml@refs/tags/v*",
      "token.actions.githubusercontent.com:ref": "refs/tags/v*",
    },
  };
  // An automatic release: auto-release.yml itself, on main, in the environment that admits main alone.
  const autoTrust = {
    StringEquals: {
      "token.actions.githubusercontent.com:aud": "sts.amazonaws.com",
      "token.actions.githubusercontent.com:sub": "repo:CoderHelm/coderhelm-platform:environment:release-auto",
      "token.actions.githubusercontent.com:job_workflow_ref": "CoderHelm/coderhelm-platform/.github/workflows/auto-release.yml@refs/heads/main",
      "token.actions.githubusercontent.com:ref": "refs/heads/main",
    },
  };
  const statementsOf = (roleName: string, logicalPrefix: string) => {
    const role = Object.values(w.findResources("AWS::IAM::Role", { Properties: { RoleName: roleName } }))[0] as any;
    assert.ok(role, `${roleName} exists on hosted`);
    assert.equal(role.Properties.MaxSessionDuration, 3600);
    const sts = role.Properties.AssumeRolePolicyDocument.Statement;
    assert.equal(sts.length, 2, "exactly two ways in");
    for (const st of sts) {
      assert.equal(st.Action, "sts:AssumeRoleWithWebIdentity");
      assert.equal(st.Effect, "Allow");
      assert.ok(JSON.stringify(st.Principal.Federated).includes("token.actions.githubusercontent.com"), JSON.stringify(st.Principal));
    }
    assert.deepEqual(sts[0].Condition, trust);
    assert.deepEqual(sts[1].Condition, autoTrust);
    assert.ok(!JSON.stringify(sts).includes("StringLike\":{\"token.actions.githubusercontent.com:sub"), "no wildcard sub");
    const mine = policies.filter((p) => JSON.stringify(p.Properties.Roles).includes(logicalPrefix));
    assert.equal(mine.length, 1);
    return plainStatements(mine[0].Properties.PolicyDocument.Statement);
  };
  assert.deepEqual(statementsOf("coderhelm-prod-release-publisher", "ReleasePublisherRole"), [
    {
      Action: "s3:PutObject", Effect: "Allow", Resource: "arn:aws:s3:::coderhelm-public/launch/v*/*",
      Condition: { Null: { "s3:if-none-match": "false" } },
    },
  ]);
  const pointers = ["arn:aws:s3:::coderhelm-public/launch/latest.json", "arn:aws:s3:::coderhelm-public/launch/beta.json"];
  assert.deepEqual(statementsOf("coderhelm-prod-release-latest", "ReleaseLatestRole"), [
    { Action: "s3:PutObject", Effect: "Allow", Resource: pointers, Condition: { Null: { "s3:if-none-match": "false" } } },
    { Action: "s3:PutObject", Effect: "Allow", Resource: pointers, Condition: { Null: { "s3:if-match": "false" } } },
  ]);
  w.hasOutput("ReleasePublisherRoleArn", {});
  w.hasOutput("ReleaseLatestRoleArn", {});
  // Release evidence: auto-release.yml on main in release-auto, one Query on one partition.
  const evidenceRole = Object.values(w.findResources("AWS::IAM::Role")).find((r: any) => r.Properties.RoleName === "coderhelm-prod-release-evidence") as any;
  assert.equal(evidenceRole.Properties.AssumeRolePolicyDocument.Statement.length, 1, "one way in");
  assert.deepEqual(evidenceRole.Properties.AssumeRolePolicyDocument.Statement[0].Condition, {
    StringEquals: {
      "token.actions.githubusercontent.com:aud": "sts.amazonaws.com",
      "token.actions.githubusercontent.com:sub": "repo:CoderHelm/coderhelm-platform:environment:release-auto",
      "token.actions.githubusercontent.com:job_workflow_ref": "CoderHelm/coderhelm-platform/.github/workflows/auto-release.yml@refs/heads/main",
      "token.actions.githubusercontent.com:ref": "refs/heads/main",
    },
  });
  const evidencePolicies = policies.filter((p) => JSON.stringify(p.Properties.Roles).includes("ReleaseEvidenceRole"));
  assert.equal(evidencePolicies.length, 1);
  const evidenceStatements = plainStatements(evidencePolicies[0].Properties.PolicyDocument.Statement);
  assert.deepEqual(evidenceStatements.map((st: any) => st.Action), ["dynamodb:Query", "kms:Decrypt"]);
  assert.deepEqual(evidenceStatements[0].Condition, { "ForAllValues:StringEquals": { "dynamodb:LeadingKeys": ["RELEASE_EVIDENCE"] } });
  assert.ok(evidenceStatements[1].Condition.StringEquals["kms:ViaService"]);
  w.hasOutput("ReleaseEvidenceRoleArn", {});
  // The workflow writes templates only with If-None-Match, and latest.json only with the second role.
  const wf = fs.readFileSync(path.join(INFRA, "..", ".github", "workflows", "release.yml"), "utf8");
  // Templates go up through .github/scripts/publish-once.sh; latest.json in the workflow.
  const script = fs.readFileSync(path.join(INFRA, "..", ".github", "scripts", "publish-once.sh"), "utf8");
  const scriptPuts = script.split("\n").filter((l) => /s3api put-object|aws s3 cp/.test(l));
  assert.equal(scriptPuts.length, 1, "one write in the publish script");
  for (const l of scriptPuts) assert.match(l, /--if-none-match '\*'/, l);
  assert.ok(!/aws s3 cp/.test(script), "no unconditional writes in the publish script");
  assert.ok(wf.includes("bash .github/scripts/publish-once.sh"), "release.yml publishes through it");
  const puts = wf.split("\n").filter((l) => /s3api put-object|aws s3 cp/.test(l));
  assert.ok(puts.length >= 1);
  for (const l of puts) assert.match(l, /--if-none-match '\*'|--if-match "\$etag"/, l);
  assert.ok(!/aws s3 cp/.test(wf), "no unconditional writes");
  assert.ok(wf.indexOf("role/coderhelm-prod-release-latest") > wf.indexOf("role/coderhelm-prod-release-publisher"));
  // auto-release.yml: the same conditional writes, in release-auto, after it checked the published release.
  const auto = fs.readFileSync(path.join(INFRA, "..", ".github", "workflows", "auto-release.yml"), "utf8");
  const autoPuts = auto.split("\n").filter((l) => /s3api put-object|aws s3 cp/.test(l));
  assert.ok(autoPuts.length >= 1);
  assert.ok(auto.includes("bash .github/scripts/publish-once.sh"), "auto-release.yml publishes through it");
  for (const l of autoPuts) assert.match(l, /--if-none-match '\*'|--if-match "\$etag"/, l);
  assert.ok(!/aws s3 cp/.test(auto));
  assert.ok(auto.includes("environment: release-auto"));
  assert.ok(auto.indexOf("Check the published release") < auto.indexOf("role/coderhelm-prod-release-publisher"));
  assert.ok(auto.indexOf("role/coderhelm-prod-release-latest") > auto.indexOf("role/coderhelm-prod-release-publisher"));
  // The Jira app's release writes launch/jira-app.json alone, from main's copy of its workflow on main.
  const jiraPolicies = policies.filter((p) => JSON.stringify(p.Properties.Roles).includes("JiraAppLatestRole"));
  assert.equal(jiraPolicies.length, 1);
  assert.deepEqual(plainStatements(jiraPolicies[0].Properties.PolicyDocument.Statement), [
    { Action: "s3:PutObject", Effect: "Allow", Resource: "arn:aws:s3:::coderhelm-public/launch/jira-app.json" },
  ]);
  const jiraRole = Object.values(w.findResources("AWS::IAM::Role")).find((r: any) => r.Properties.RoleName === "coderhelm-prod-jira-app-latest") as any;
  assert.equal(jiraRole.Properties.AssumeRolePolicyDocument.Statement.length, 1, "one way in");
  assert.deepEqual(jiraRole.Properties.AssumeRolePolicyDocument.Statement[0].Condition, {
    StringEquals: {
      "token.actions.githubusercontent.com:aud": "sts.amazonaws.com",
      "token.actions.githubusercontent.com:sub": "repo:CoderHelm/coderhelm-platform:ref:refs/heads/main",
      "token.actions.githubusercontent.com:job_workflow_ref": "CoderHelm/coderhelm-platform/.github/workflows/jira-app-release.yml@refs/heads/main",
    },
  });
  const jiraWf = fs.readFileSync(path.join(INFRA, "..", ".github", "workflows", "jira-app-release.yml"), "utf8");
  assert.ok(jiraWf.includes("role/coderhelm-prod-jira-app-latest"));
  for (const l of jiraWf.split("\n").filter((l) => /s3api put-object|aws s3 cp/.test(l))) assert.match(l, /--key launch\/jira-app\.json/, l);
  // Self-host installs have no publisher.
  const sh = synth(selfHost());
  assert.ok(!json(sh["coderhelm-prod-worker"]).includes("release-publisher"));
  assert.ok(!json(sh["coderhelm-prod-worker"]).includes("release-latest"));
  assert.ok(!json(sh["coderhelm-prod-worker"]).includes("release-evidence"));
  assert.ok(!json(sh["coderhelm-prod-worker"]).includes("jira-app-latest"));
});

// ── Your own domain (docs/self-host/domains.md) ────────────────────────────

const CERT = "arn:aws:acm:us-east-1:111122223333:certificate/0f0e0d0c-1111-2222-3333-444455556666";

function outputs(t: Template): Record<string, any> {
  return (t.toJSON() as any).Outputs ?? {};
}

test("domain: none, the CloudFront address, and its hostname kept for a domain added later", () => {
  const t = synth(selfHost());
  const web = t["coderhelm-prod-web"];
  web.hasResourceProperties("AWS::SSM::Parameter", { Name: "/coderhelm-prod/distribution-domain" });
  web.resourceCountIs("AWS::Route53::RecordSet", 0);
  web.resourceCountIs("AWS::CertificateManager::Certificate", 0);
  assert.equal(outputs(web).DnsRecord, undefined);
  assert.equal(t["coderhelm-prod-web-certificate"], undefined);
  assert.equal(envOf(t["coderhelm-prod-api"], "coderhelm-prod-gateway").GOOGLE_SIGN_IN, "false");
});

test("domain: your own certificate, and CoderHelm writes no DNS records (it never changes DNS)", () => {
  const cfg = selfHost({ region: "us-east-1", domain: { hostname: "helm.example.org", certificateArn: CERT } });
  const t = synth(cfg);
  const web = t["coderhelm-prod-web"];
  web.resourceCountIs("AWS::CertificateManager::Certificate", 0);
  web.resourceCountIs("AWS::Route53::RecordSet", 0);
  web.hasResourceProperties("AWS::CloudFront::Distribution", { DistributionConfig: { Aliases: ["helm.example.org"] } });
  assert.equal(t["coderhelm-prod-web-certificate"], undefined, "no separate certificate stack in us-east-1");
  assert.ok(outputs(web).DnsRecord, "the record to add is printed");
});

test("domain: another DNS provider, the certificate given, no records, the record to add as an output", () => {
  const cfg = selfHost({ domain: { hostname: "helm.example.org", certificateArn: CERT } });
  const t = synth(cfg);
  const web = t["coderhelm-prod-web"];
  web.resourceCountIs("AWS::CertificateManager::Certificate", 0);
  web.resourceCountIs("AWS::Route53::RecordSet", 0);
  web.hasResourceProperties("AWS::CloudFront::Distribution", {
    DistributionConfig: { Aliases: ["helm.example.org"], ViewerCertificate: { AcmCertificateArn: CERT } },
  });
  assert.ok(outputs(web).DnsRecord, "DnsRecord output");
  assert.ok(JSON.stringify(outputs(web).DnsRecord).includes("helm.example.org CNAME "));
  assert.equal(t["coderhelm-prod-web-certificate"], undefined);
  assert.equal(envOf(t["coderhelm-prod-api"], "coderhelm-prod-gateway").APP_URL, "https://helm.example.org");
});

test("domain: the updater may request the certificate, never touches DNS, and checks every 5 minutes", () => {
  const t = synth(selfHost({ integrations: { googleSignIn: false } }));
  const u = t["coderhelm-prod-updates"];
  u.hasResourceProperties("AWS::Events::Rule", { Name: "coderhelm-prod-domain-check", ScheduleExpression: "rate(5 minutes)" });
  // `scheduled`: the post-update watch runs from it (an install with an update build has no update poll).
  assert.ok(JSON.stringify(u.findResources("AWS::Events::Rule")).includes('\\"action\\":\\"domain_status\\",\\"scheduled\\":true'));
  const updater = envOf(u, "coderhelm-prod-updater");
  assert.equal(updater.DISTRIBUTION_DOMAIN_PARAMETER, "/coderhelm-prod/distribution-domain");
  const policies = JSON.stringify(u.findResources("AWS::IAM::Policy"));
  assert.ok(policies.includes("acm:RequestCertificate"));
  assert.ok(policies.includes('"aws:RequestedRegion":"us-east-1"'));
  assert.ok(!policies.includes("route53:"), "no Route 53 at all");
  assert.ok(policies.includes("parameter/coderhelm-prod/distribution-domain"));
  // The build applies a domain change with the release that runs.
  const spec = JSON.stringify(u.findResources("AWS::CodeBuild::Project"));
  assert.ok(spec.includes("coderhelm-selfhost domain apply --yes --require-signature"));
});

test("CORS: the gateway answers browsers, not API Gateway; the docs origin never gets credentials", () => {
  // Hosted (split): no API Gateway CORS setting (it would drop the gateway's
  // own headers), the dashboard's origins reach the gateway, and every
  // preflight is routed to it.
  const hostedCfg = loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "654654210434" });
  const hosted = synth(hostedCfg, zoneContext("654654210434", "us-east-1", "coderhelm.com"))["coderhelm-prod-api"];
  const api = Object.values(hosted.findResources("AWS::ApiGatewayV2::Api"))[0] as any;
  assert.equal(api.Properties.CorsConfiguration, undefined);
  const keys = Object.values(hosted.findResources("AWS::ApiGatewayV2::Route")).map((r: any) => String(r.Properties.RouteKey));
  assert.ok(keys.includes("OPTIONS /{proxy+}"), "preflights reach the gateway");
  assert.ok(keys.some((k) => routeTakes(k, "GET", "/hybrid/names/acme")), "the name check has a route");
  const env = envOf(hosted, "coderhelm-prod-gateway");
  assert.equal(env.CORS_ORIGINS, hostedCfg.split!.corsOrigins.join(","));
  assert.ok(!String(env.CORS_ORIGINS).includes("docs.coderhelm.com"), "the docs origin is never a credentialed origin");

  // Self-host (single-origin): nothing at API Gateway or CloudFront touches
  // CORS, so the setup routes' own `*` reaches the docs install guide.
  const t = synth(selfHost());
  const selfApi = Object.values(t["coderhelm-prod-api"].findResources("AWS::ApiGatewayV2::Api"))[0] as any;
  assert.equal(selfApi.Properties.CorsConfiguration, undefined);
  assert.equal(envOf(t["coderhelm-prod-api"], "coderhelm-prod-gateway").CORS_ORIGINS, undefined);
  const dist = Object.values(t["coderhelm-prod-web"].findResources("AWS::CloudFront::Distribution"))[0] as any;
  for (const b of dist.Properties.DistributionConfig.CacheBehaviors) {
    if (b.PathPattern === STREAM_PATH || b.PathPattern === BRAIN_STREAM_PATH || b.PathPattern === TERMINAL_STREAM_PATH || b.PathPattern === APP_MAP_FRAME_PATH || b.PathPattern === WELL_KNOWN_PATH) continue;
    assert.equal(b.ResponseHeadersPolicyId, undefined, `${b.PathPattern} rewrites the API's headers`);
  }
  assert.ok(API_PATHS.includes("/api/*"), "the setup routes go through the API behavior");
});

// ── Switching the model provider (Settings, System, Models) ──────────────

/** Every action any IAM policy or role in these templates allows. */
function allowedActions(t: Record<string, Template>): string[] {
  const out: string[] = [];
  const walk = (v: unknown) => {
    if (Array.isArray(v)) v.forEach(walk);
    else if (v && typeof v === "object") {
      for (const [k, x] of Object.entries(v)) {
        if (k === "Action") out.push(...(Array.isArray(x) ? x : [x]).map(String));
        else walk(x);
      }
    }
  };
  for (const tpl of Object.values(t)) walk(tpl.toJSON().Resources);
  return out;
}

test("a self-host that starts on Anthropic keys may still call Bedrock, and nothing may accept terms", () => {
  const t = synth(selfHost({ models: { provider: "anthropic" } }));
  // No MODEL_PROVIDER: the first-boot default is the Anthropic API.
  assert.equal(envOf(t["coderhelm-prod-api"], "coderhelm-prod-gateway").MODEL_PROVIDER, undefined);
  // Every function that calls Claude may call it on Bedrock, on Anthropic models and inference profiles only.
  for (const stack of ["coderhelm-prod-api", "coderhelm-prod-worker", "coderhelm-prod-streaming", "coderhelm-prod-log-analyzer"]) {
    const policies = Object.values(t[stack].findResources("AWS::IAM::Policy"));
    const st = policies
      .flatMap((p: any) => plainStatements(p.Properties.PolicyDocument.Statement))
      .find((s: any) => s.Sid === "CallClaudeOnBedrock");
    assert.ok(st, `${stack} may call Claude on Bedrock`);
    assert.deepEqual(st.Action, ["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"]);
    const res = JSON.stringify(st.Resource);
    assert.ok(res.includes("foundation-model/anthropic.*"), stack);
    assert.ok(res.includes("inference-profile/*"), stack);
    assert.ok(!res.includes('"*"'), `${stack}: never every resource`);
  }
  // The install never subscribes in AWS Marketplace or accepts a model agreement or use case form.
  const actions = allowedActions(t);
  for (const a of actions) {
    assert.ok(!/^aws-marketplace:/i.test(a), a);
    assert.ok(!/bedrock:(CreateFoundationModelAgreement|PutUseCaseForModelAccess|\*)/i.test(a), a);
  }
  // The updater asks the worker for the model check, and knows the config's models.
  const u = t["coderhelm-prod-updates"];
  const env = envOf(u, "coderhelm-prod-updater");
  assert.equal(env.WORKER_FUNCTION_NAME, "coderhelm-prod-worker");
  assert.equal(env.CONFIGURED_MODELS, "claude-opus-5-6,claude-sonnet-5-6");
  const up = JSON.stringify(u.findResources("AWS::IAM::Policy"));
  assert.ok(up.includes("ModelCheckThroughWorker"));
  assert.ok(!up.includes("bedrock:"), "the updater itself never calls a model");
  // After an update it watches the new release: the worker's probe (above) and the error metrics, read-only.
  const watch = Object.values<any>(u.findResources("AWS::IAM::Policy")).flatMap((p) => p.Properties.PolicyDocument.Statement).find((s: any) => s.Sid === "WatchNewRelease");
  assert.deepEqual({ Action: watch.Action, Resource: watch.Resource }, { Action: "cloudwatch:GetMetricData", Resource: "*" });
});

test("the hosted deployment on Anthropic keys gets no Bedrock model access", () => {
  const hostedCfg = loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "654654210434" });
  if (hostedCfg.models.provider === "bedrock") return;
  const hosted = synth(hostedCfg, zoneContext("654654210434", "us-east-1", "coderhelm.com"));
  const api = JSON.stringify(hosted["coderhelm-prod-api"].findResources("AWS::IAM::Policy"));
  assert.ok(!api.includes("CallClaudeOnBedrock"));
});

test("the release check reads models.json only after the signature check, and can only report back", () => {
  const cfg = selfHost();
  const commands: string[] = [...Object.values((releaseCheckBuildSpec(cfg) as any).spec.phases)].flatMap((p: any) => p.commands);
  const verifyAt = commands.indexOf(VERIFY_SUMS);
  assert.ok(verifyAt > 0, "the same exact signature check as the update build");
  assert.ok(commands.indexOf(CHECK_VERSION) < verifyAt);
  for (const line of verifyTagCommands()) assert.ok(commands.indexOf(line) > 0 && commands.indexOf(line) < verifyAt, line);
  const readAt = commands.findIndex((c) => c.includes("-o models.json"));
  assert.ok(readAt > verifyAt, "models.json only after the signature check");
  assert.ok(commands[readAt].includes("grep ' models.json$' SHA256SUMS | sha256sum -c -"), "and only when its checksum matches");
  assert.ok(!commands.some((c) => /npm install|coderhelm-selfhost|cdk /.test(c)), "nothing installed or deployed");
  assert.ok(commands.some((c) => c.includes('action:"models_verified"')));
  // The updater believes the report only from the build's own exported checksums (lambda/updater, confirm_check).
  assert.deepEqual((releaseCheckBuildSpec(cfg) as any).spec.env["exported-variables"], ["TEMPLATE_SHA256", "MODELS_SHA256"]);
  assert.ok(commands.some((c) => c.includes("build:process.env.CODEBUILD_BUILD_ID")));
  const t = synth(cfg);
  const u = t["coderhelm-prod-updates"];
  const roles = u.findResources("AWS::IAM::Role");
  const check = Object.entries(roles).find(([, r]: any) => r.Properties.RoleName === "coderhelm-prod-release-check");
  assert.ok(check, "its own role");
  const policies = Object.values(u.findResources("AWS::IAM::Policy")).filter((p: any) => JSON.stringify(p.Properties.Roles).includes(check![0]));
  const actions = policies.flatMap((p: any) => plainStatements(p.Properties.PolicyDocument.Statement).flatMap((s: any) => ([] as string[]).concat(s.Action)));
  // Only reporting back (plus CodeBuild's own logs and reports): no deploy, no secret, no assumed role.
  assert.ok(actions.every((a) => a === "lambda:InvokeFunction" || a.startsWith("logs:") || /^codebuild:(Create|Update|BatchPut)/.test(a)), JSON.stringify(actions));
  assert.ok(!actions.some((a) => /sts:|secretsmanager:|ssm:|cloudformation:|bedrock:/.test(a)));
  assert.equal(envOf(u, "coderhelm-prod-updater").RELEASE_CHECK_PROJECT_NAME, "coderhelm-prod-release-check");
});

test("every release download rides out a brief GitHub error, HTTPS only", () => {
  // curl tries again (bounded) and never leaves HTTPS, redirects included.
  assert.match(CURL, /--proto =https --proto-redir =https --tlsv1\.2 -fsSL/);
  assert.match(CURL, /--retry 5 --retry-all-errors --retry-delay 2 --retry-max-time 120/);
  const cfg = selfHost();
  for (const spec of [updateBuildSpec(cfg), releaseCheckBuildSpec(cfg)]) {
    const commands: string[] = [...Object.values((spec as any).spec.phases)].flatMap((p: any) => p.commands);
    const curls = commands.filter((c) => /\bcurl /.test(c));
    assert.ok(curls.length >= 3);
    for (const c of curls) assert.ok(c.includes(CURL), c);
    // The git fetch of the tag is tried again too, a bounded number of times.
    const fetch = commands.find((c) => c.includes(" fetch -q --no-tags"));
    assert.ok(fetch?.startsWith(`for i in $(seq 1 ${FETCH_TRIES}); do `), fetch);
    assert.match(fetch!, /&& break; .* exit 1; \}; sleep \$\(\(i \* 2\)\); done$/);
  }
});

test("the release check downloads before it verifies, so the updater can tell a GitHub error from a bad release", () => {
  const phases = (releaseCheckBuildSpec(selfHost()) as any).spec.phases;
  assert.deepEqual(Object.keys(phases), ["install", "pre_build", "build", "post_build"]);
  // install and pre_build only download: nothing there checks the release.
  for (const p of ["install", "pre_build"]) {
    assert.ok(!phases[p].commands.some((c: string) => /verify-blob|verify-tag|sha256sum -c -.*SHA256SUMS|merge-base/.test(c) && !c.includes("/tmp/cosign")), p);
  }
  for (const line of fetchTagCommands()) assert.ok(phases.pre_build.commands.includes(line), line);
  assert.ok(phases.pre_build.commands.some((c: string) => c.includes('-o SHA256SUMS "$B/SHA256SUMS"')));
  assert.ok(phases.pre_build.commands.some((c: string) => c.includes('-o SHA256SUMS.sigstore.json')));
  assert.ok(phases.pre_build.commands.indexOf(CHECK_VERSION) < phases.pre_build.commands.findIndex((c: string) => c.includes("curl")));
  // build does every check, in the update build's order.
  for (const line of checkTagCommands()) assert.ok(phases.build.commands.includes(line), line);
  assert.ok(phases.build.commands.includes(VERIFY_SUMS));
  assert.deepEqual([...fetchTagCommands(), ...checkTagCommands()], verifyTagCommands());
  // Its one download (models.json, after the signature check) says so when it fails, and post_build reports
  // it as "unavailable" (checked again), never as a release that didn't verify.
  const models = phases.build.commands.find((c: string) => c.includes("-o models.json"));
  assert.ok(models.includes('"$B/models.json" || { touch /tmp/download-failed; exit 1; }'));
  const report = phases.post_build.commands[0];
  assert.ok(report.startsWith('if [ -f /tmp/download-failed ]; then echo \'{"status":"unavailable"'), report);
  assert.ok(report.includes('elif [ "${CODEBUILD_BUILD_SUCCEEDING:-0}" != "1" ]'), "any other failure still reports failed");
});

test("sign-in: self-host checks every new account in Cognito (pre-sign-up trigger); MFA stays optional with authenticator apps", () => {
  const t = synth(selfHost({ signup: { domains: ["Example.org"], emails: ["b@example.org"], requireTwoFactor: true } }));
  const api = t["coderhelm-prod-api"];
  // Optional in Cognito: the "required" switch is CoderHelm's (an admin turns
  // it on at runtime), and Google sign-ins never pass Cognito MFA anyway.
  api.hasResourceProperties("AWS::Cognito::UserPool", {
    MfaConfiguration: "OPTIONAL",
    EnabledMfas: ["SOFTWARE_TOKEN_MFA"],
  });
  const pool = Object.values(api.findResources("AWS::Cognito::UserPool"))[0] as any;
  const pre = pool.Properties.LambdaConfig.PreSignUp;
  assert.ok(pre, "a pre-sign-up trigger");
  const fns = api.findResources("AWS::Lambda::Function");
  const [fnId, fn] = Object.entries(fns).find(([, r]) => (r as any).Properties.FunctionName === "coderhelm-prod-pre-signup") as [string, any];
  assert.deepEqual(pre, { "Fn::GetAtt": [fnId, "Arn"] });
  const env = fn.Properties.Environment.Variables;
  assert.ok(env.SETTINGS_TABLE_NAME && env.USERS_TABLE_NAME);
  // Cognito may call it; it only reads.
  api.hasResourceProperties("AWS::Lambda::Permission", { Principal: "cognito-idp.amazonaws.com", FunctionName: { "Fn::GetAtt": [fnId, "Arn"] } });
  const policies = JSON.stringify(api.findResources("AWS::IAM::Policy"));
  const preRolePolicy = Object.values(api.findResources("AWS::IAM::Policy")).find((p: any) =>
    JSON.stringify(p.Properties.Roles).includes(fn.Properties.Role["Fn::GetAtt"][0]),
  ) as any;
  const actions = JSON.stringify(plainStatements(preRolePolicy.Properties.PolicyDocument.Statement).map((s: any) => s.Action));
  assert.ok(actions.includes("dynamodb:GetItem") && actions.includes("dynamodb:Query"), actions);
  assert.ok(!/PutItem|UpdateItem|DeleteItem|BatchWrite/.test(actions), `pre-sign-up may only read: ${actions}`);
  assert.ok(policies.length > 0);

  // The first boot's list: the admin, an invite, a domain and the rule.
  const db = json(t["coderhelm-prod-database"]);
  for (const want of ['"EMAIL#owner@example.org"},"kind":{"S":"admin"}', '"EMAIL#b@example.org"},"kind":{"S":"invite"}', '"EMAIL#*@example.org"},"kind":{"S":"domain"}', '"TWO_FACTOR"},"kind":{"S":"rule"}', '"require":{"BOOL":true}']) {
    assert.ok(db.replace(/\\/g, "").includes(want), want);
  }
});

test("sign-in: hosted keeps its open pool (no pre-sign-up trigger) and optional MFA", () => {
  const cfg = loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "654654210434" });
  const api = synth(cfg, zoneContext("654654210434", "us-east-1", "coderhelm.com"))["coderhelm-prod-api"];
  const pool = Object.values(api.findResources("AWS::Cognito::UserPool"))[0] as any;
  assert.equal(pool.Properties.MfaConfiguration, "OPTIONAL");
  assert.equal(pool.Properties.LambdaConfig.PreSignUp, undefined);
  assert.ok(pool.Properties.LambdaConfig.CustomMessage);
});

test("worker queues: visibility 6x the worker timeout, redrive count 5", () => {
  const api = synth(selfHost())["coderhelm-prod-api"];
  for (const name of ["tickets", "ci-fix", "feedback", "webhooks"]) {
    const queues = api.findResources("AWS::SQS::Queue", {
      Properties: { QueueName: `coderhelm-prod-${name}` },
    });
    const q = (Object.values(queues)[0] as any).Properties;
    assert.equal(q.VisibilityTimeout, 5400, name);
    assert.equal(q.RedrivePolicy.maxReceiveCount, 5, name);
  }
});

test("outbound webhooks: one queue, wired to the worker, sendable by every emitter", () => {
  const t = synth(selfHost());
  const api = t["coderhelm-prod-api"];
  const queues = api.findResources("AWS::SQS::Queue", {
    Properties: { QueueName: "coderhelm-prod-webhooks" },
  });
  const ids = Object.keys(queues);
  assert.equal(ids.length, 1, "one webhooks queue");
  const q = (queues[ids[0]] as any).Properties;
  // AWS: visibility at least 6x the worker's 900 s, redrive count at least 5.
  assert.equal(q.VisibilityTimeout, 5400);
  assert.equal(q.RedrivePolicy.maxReceiveCount, 5);
  // Every function that emits or sends knows the queue.
  const gw = envOf(api, "coderhelm-prod-gateway");
  assert.ok(gw.WEBHOOK_QUEUE_URL, "gateway");
  const worker = t["coderhelm-prod-worker"];
  assert.ok(envOf(worker, "coderhelm-prod-worker").WEBHOOK_QUEUE_URL, "worker");
  // The worker reads it one message at a time, with a concurrency cap.
  const sources = Object.values(worker.findResources("AWS::Lambda::EventSourceMapping")) as any[];
  const fromWebhooks = sources.filter((s) =>
    JSON.stringify(s.Properties.EventSourceArn).includes("WebhookQueue")
  );
  assert.equal(fromWebhooks.length, 1, "the worker consumes the webhooks queue");
  assert.equal(fromWebhooks[0].Properties.BatchSize, 1);
  assert.equal(fromWebhooks[0].Properties.ScalingConfig.MaximumConcurrency, 5);
  // Gateway, worker, streaming and the log analyzer may send to it.
  for (const [stack, fn] of [
    ["coderhelm-prod-api", "Gateway"],
    ["coderhelm-prod-worker", "Worker"],
    ["coderhelm-prod-streaming", "Streaming"],
    ["coderhelm-prod-log-analyzer", "Analyzer"],
  ]) {
    // A large role's statements spill into a managed "overflow" policy.
    const policies = JSON.stringify([
      t[stack].findResources("AWS::IAM::Policy"),
      t[stack].findResources("AWS::IAM::ManagedPolicy"),
    ]);
    assert.ok(
      policies.includes("WebhookQueue") && policies.includes("sqs:SendMessage"),
      `${fn} can send webhook events`
    );
  }
  // The template for the admins' email when an endpoint is turned off.
  assert.ok(json(t["coderhelm-prod-email"]).includes("coderhelm-prod-webhook-disabled"));
});

test("the update build may run the installer's model check: ask the worker, read the SYSTEM setting only", () => {
  const u = synth(selfHost())["coderhelm-prod-updates"];
  const statements = Object.values(u.findResources("AWS::IAM::Policy")).flatMap((p: any) => plainStatements(p.Properties.PolicyDocument.Statement));
  const invoke = statements.find((s: any) => s.Sid === "InstallerModelCheck" && JSON.stringify(s.Resource).includes("coderhelm-prod-worker"));
  assert.ok(invoke);
  const read = statements.find((s: any) => s.Sid === "ModelCheckSetting");
  assert.deepEqual(read.Action, "dynamodb:GetItem");
  assert.deepEqual(read.Condition, { "ForAllValues:StringEquals": { "dynamodb:LeadingKeys": ["SYSTEM"] } });
});

// ── Optional email and CoderHelm's mail relay ──────────────────────────────

test("self-host: optional email starts off, own SES, and nothing that mails CoderHelm", () => {
  const cfg = loadConfigFile(path.join(INFRA, "config", "selfhost.example.json"), {});
  assert.equal(cfg.integrations.weeklySummary, false, "the example config starts it off");
  assert.equal(selfHost().integrations.weeklySummary, false, "and so does a config that says nothing");
  assert.equal(cfg.email.transport, "ses");
  assert.equal(cfg.mailRelay, null);
  const t = synth(cfg);
  for (const fn of ["coderhelm-prod-worker", "coderhelm-prod-gateway"]) {
    const stack = fn.endsWith("worker") ? "coderhelm-prod-worker" : "coderhelm-prod-api";
    const env = envOf(t[stack], fn);
    assert.equal(env.DEPLOYMENT_KIND, "self-hosted", fn);
    assert.equal(env.OPTIONAL_EMAIL_DEFAULTS, "", fn);
    assert.equal(env.EMAIL_TRANSPORT_DEFAULT, "ses", fn);
    assert.equal(env.INSTALL_FORM, "config", fn);
    assert.equal(env.HYBRID_EMAIL_FROM, undefined, fn);
    // No CoderHelm address anywhere a service could send to.
    for (const [k, v] of Object.entries(env)) {
      assert.ok(!/@(?:[a-z0-9-]+\.)*coderhelm\.com/i.test(String(v)), `${fn} ${k}=${v} names a CoderHelm address`);
    }
  }
  // The email templates and every stack: no CoderHelm mailbox in a self-hosted install.
  for (const [name, tpl] of Object.entries(t)) {
    assert.ok(!/@(?:[a-z0-9-]+\.)*coderhelm\.com/i.test(json(tpl)), `${name} names a CoderHelm address`);
    assert.equal(Object.keys(tpl.findResources("AWS::SNS::Topic")).filter((k) => k.includes("MailRelay")).length, 0, name);
  }
  t["coderhelm-prod-api"].hasResourceProperties("AWS::Events::Rule", { Name: "coderhelm-prod-weekly-summary", State: "ENABLED" });
  // The install's own SES events reach its worker (counted by kind for
  // Deliveries), through the default bus, matched by the set's name.
  t["coderhelm-prod-email"].hasResourceProperties("AWS::SES::ConfigurationSetEventDestination", {
    EventDestination: Match.objectLike({
      Enabled: true,
      MatchingEventTypes: Match.arrayWith(["send", "delivery", "bounce", "complaint", "reject"]),
      EventBridgeDestination: Match.anyValue(),
    }),
  });
  t["coderhelm-prod-api"].hasResourceProperties("AWS::Events::Rule", {
    Name: "coderhelm-prod-email-events",
    EventPattern: { source: ["aws.ses"], detail: { mail: { tags: { "ses:configuration-set": ["coderhelm-prod-emails"] } } } },
  });
  assert.equal(envOf(t["coderhelm-prod-api"], "coderhelm-prod-gateway").COGNITO_EMAIL_SENDER, "cognito_default");
});

test("self-host: a config that turns the weekly summary on, or chooses CoderHelm's mail, starts the install that way", () => {
  const t = synth(selfHost({ integrations: { weeklySummary: true }, email: { from: "coderhelm@example.org", transport: "coderhelm" } }));
  const env = envOf(t["coderhelm-prod-worker"], "coderhelm-prod-worker");
  assert.equal(env.OPTIONAL_EMAIL_DEFAULTS, "weekly_summary");
  assert.equal(env.EMAIL_TRANSPORT_DEFAULT, "coderhelm");
  assert.throws(() => selfHost({ email: { from: "a@example.org", transport: "smtp" as never } }), /email.transport/);
});

test("self-host: the organization names every email, by either route", () => {
  const t = synth(selfHost({ email: { from: "coderhelm@example.org", organization: " Acme " } }));
  for (const [stack, fn] of [["coderhelm-prod-worker", "coderhelm-prod-worker"], ["coderhelm-prod-api", "coderhelm-prod-gateway"], ["coderhelm-prod-updates", "coderhelm-prod-updater"]]) {
    const env = envOf(t[stack], fn);
    assert.equal(env.ORGANIZATION_NAME, "Acme", fn);
    assert.equal(env.EMAIL_FROM_NAME, "CoderHelm", fn);
  }
  const plain = envOf(synth(selfHost())["coderhelm-prod-worker"], "coderhelm-prod-worker");
  assert.equal(plain.ORGANIZATION_NAME, undefined, "no organization: the install's own address names it");
  assert.throws(() => selfHost({ email: { from: "a@example.org", organization: "Acme\r\nBcc: x@example.org" } }), /email.organization/);
  assert.throws(() => selfHost({ email: { from: "a@example.org", organization: "x".repeat(61) } }), /email.organization/);
  assert.throws(() => selfHost({ email: { from: "a@example.org", fromName: "\"Acme\" <x@example.org>" } }), /email.fromName/);
});

test("hosted: the weekly summary stays on for everyone, and the mail relay sends only as notify.coderhelm.com", () => {
  const cfg = loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "654654210434" });
  assert.equal(cfg.integrations.weeklySummary, true);
  assert.deepEqual(cfg.mailRelay, { domain: "notify.coderhelm.com", from: "notifications@notify.coderhelm.com" });
  const t = synth(cfg, zoneContext("654654210434", "us-east-1", "coderhelm.com"));
  const api = t["coderhelm-prod-api"];
  const worker = envOf(t["coderhelm-prod-worker"], "coderhelm-prod-worker");
  assert.equal(worker.DEPLOYMENT_KIND, "hosted");
  assert.equal(worker.WEEKLY_SUMMARY_ENABLED, "true");
  assert.equal(worker.OPTIONAL_EMAIL_DEFAULTS, undefined);
  api.hasResourceProperties("AWS::Events::Rule", { Name: "coderhelm-prod-weekly-summary", State: "ENABLED" });
  const gw = envOf(api, "coderhelm-prod-gateway");
  assert.equal(gw.HYBRID_EMAIL_FROM, "notifications@notify.coderhelm.com");
  assert.equal(gw.HYBRID_EMAIL_CONFIG_SET, "coderhelm-prod-relay");
  // The brake: an alarm on the relay's own bounce and on its complaint rate,
  // below SES's review levels, turns sending off for its configuration set only.
  for (const [metric, threshold] of [["Reputation.BounceRate", 0.04], ["Reputation.ComplaintRate", 0.0008]] as const) {
    api.hasResourceProperties("AWS::CloudWatch::Alarm", {
      MetricName: metric,
      Namespace: "AWS/SES",
      Threshold: threshold,
      Dimensions: [{ Name: "ses:configuration-set", Value: "coderhelm-prod-relay" }],
      AlarmActions: Match.anyValue(),
    });
  }
  const brake = Object.values(api.findResources("AWS::IAM::Policy"))
    .flatMap((p: any) => plainStatements(p.Properties.PolicyDocument.Statement))
    .filter((st: any) => [st.Action].flat().includes("ses:PutConfigurationSetSendingOptions"));
  assert.equal(brake.length, 1, "only the brake may turn relay sending off");
  assert.ok(JSON.stringify(brake[0].Resource).includes("configuration-set/coderhelm-prod-relay"), "and only the relay's set");
  // Its own identity with Easy DKIM and a custom MAIL FROM.
  api.hasResourceProperties("AWS::SES::EmailIdentity", {
    EmailIdentity: "notify.coderhelm.com",
    DkimSigningAttributes: Match.absent(),
    MailFromAttributes: { MailFromDomain: "bounce.notify.coderhelm.com", BehaviorOnMxFailure: "REJECT_MESSAGE" },
  });
  // SPF, DMARC reject, MAIL FROM MX, three DKIM CNAMEs.
  const recs = Object.values(api.findResources("AWS::Route53::RecordSet")).map((r: any) => r.Properties);
  const txt = (name: string) => recs.filter((p) => p.Type === "TXT" && p.Name === name).flatMap((p) => p.ResourceRecords);
  assert.ok(txt("_dmarc.notify.coderhelm.com.").some((v: string) => v.includes("p=reject")), "DMARC rejects");
  assert.ok(txt("notify.coderhelm.com.").some((v: string) => v.includes("include:amazonses.com -all")), "SPF");
  assert.ok(txt("bounce.notify.coderhelm.com.").some((v: string) => v.includes("include:amazonses.com -all")), "MAIL FROM SPF");
  assert.ok(recs.some((p) => p.Type === "MX" && p.Name === "bounce.notify.coderhelm.com."), "MAIL FROM MX");
  const dkim = recs.filter((p) => p.Type === "CNAME" && JSON.stringify(p.Name).includes("DkimDNSTokenName"));
  assert.equal(dkim.length, 3, "Easy DKIM");
  // Full names as SES gives them: the zone is never appended a second time.
  for (const p of dkim) assert.ok(!JSON.stringify(p.Name).includes("coderhelm.com."), `DKIM name has the zone appended: ${JSON.stringify(p.Name)}`);
  // Every event reaches the worker through SNS, raw (bounces and complaints suppress; all are counted).
  api.hasResourceProperties("AWS::SES::ConfigurationSetEventDestination", {
    ConfigurationSetName: Match.anyValue(),
    EventDestination: Match.objectLike({ MatchingEventTypes: Match.arrayWith(["send", "delivery", "bounce", "complaint", "reject"]) }),
  });
  api.hasResourceProperties("AWS::SNS::Subscription", { Protocol: "sqs", RawMessageDelivery: true });
  // Sending as the relay: only its identity and configuration set, only from its address.
  for (const [stack, role] of [["coderhelm-prod-api", api], ["coderhelm-prod-worker", t["coderhelm-prod-worker"]]] as const) {
    const sts = Object.values(role.findResources("AWS::IAM::Policy")).flatMap((p: any) => plainStatements(p.Properties.PolicyDocument.Statement));
    const relay = sts.filter((st: any) => st.Sid === "MailRelaySendsOnlyAsTheRelay");
    assert.equal(relay.length, 1, stack);
    assert.deepEqual(relay[0].Condition, { StringEquals: { "ses:FromAddress": "notifications@notify.coderhelm.com" } });
    assert.ok(JSON.stringify(relay[0].Resource).includes("identity/notify.coderhelm.com"), stack);
    assert.ok(!JSON.stringify(relay[0].Resource).includes("identity/coderhelm.com"), stack);
  }
});

// The hardened deploy role (infra/lib/access.ts) is all CloudFormation has.
// Every resource a self-host install creates must be one it may create, and
// tag where the resource carries tags: a missing tag action fails the
// install mid-way (an HTTP API stage did, on a real install).
const SERVICE_OF: Record<string, string> = {
  "AWS::ApiGatewayV2": "apigateway", "AWS::CertificateManager": "acm", "AWS::CloudFront": "cloudfront", "AWS::CloudWatch": "cloudwatch",
  "AWS::CodeBuild": "codebuild", "AWS::Cognito": "cognito-idp", "AWS::DynamoDB": "dynamodb", "AWS::Events": "events", "AWS::IAM": "iam",
  "AWS::KMS": "kms", "AWS::Lambda": "lambda", "AWS::Logs": "logs", "AWS::Route53": "route53", "AWS::S3": "s3", "AWS::SES": "ses",
  "AWS::SNS": "sns", "AWS::SQS": "sqs", "AWS::SSM": "ssm", "AWS::Scheduler": "scheduler",
};
// Resource types that take tags (stack tags reach them), with the piece of
// their ARN a grant must cover: a tag allowed on functions doesn't reach an
// event source mapping (a real install was refused there).
const TAGGABLE: Record<string, string> = {
  "AWS::ApiGatewayV2::Api": "::/apis", "AWS::ApiGatewayV2::Stage": "::/apis", "AWS::ApiGatewayV2::DomainName": "::/domainnames",
  "AWS::CertificateManager::Certificate": ":certificate/", "AWS::CloudFront::Distribution": ":distribution/", "AWS::CodeBuild::Project": ":project/",
  "AWS::Cognito::UserPool": ":userpool/", "AWS::DynamoDB::Table": ":table/", "AWS::DynamoDB::GlobalTable": ":table/", "AWS::IAM::Role": ":role/",
  "AWS::IAM::ManagedPolicy": ":policy/", "AWS::KMS::Key": ":key/", "AWS::Lambda::Function": ":function:",
  "AWS::Lambda::EventSourceMapping": ":event-source-mapping:", "AWS::Logs::LogGroup": ":log-group:", "AWS::S3::Bucket": ":::",
  "AWS::SNS::Topic": ":sns:", "AWS::SQS::Queue": ":sqs:", "AWS::SSM::Parameter": ":parameter/", "AWS::Events::Rule": ":rule/",
  "AWS::SES::ConfigurationSet": ":configuration-set/", "AWS::SES::EmailIdentity": ":identity/",
};
test("the deploy role may create and tag every resource a self-host install creates", () => {
  const n = accessNames({ account: "111122223333", region: "eu-west-1", prefix: "coderhelm-prod", suffix: "-111122223333", secretName: "coderhelm-prod" });
  const allowed = deployPolicy(n).Statement.filter((st) => st.Effect === "Allow").flatMap((st) => [st.Action ?? []].flat());
  const may = (svc: string, re: RegExp) => allowed.some((a) => a === `${svc}:*` || (a.startsWith(`${svc}:`) && re.test(a.slice(svc.length + 1))));
  // A tag grant that reaches this kind of resource: the action, and a
  // Resource of "*" or one naming that kind of ARN.
  const allows = deployPolicy(n).Statement.filter((st) => st.Effect === "Allow");
  const mayTag = (svc: string, kind: string) => allows.some((st) =>
    [st.Action ?? []].flat().some((a) => a === `${svc}:*` || (a.startsWith(`${svc}:`) && /Tag/.test(a))) &&
    [st.Resource ?? []].flat().some((r) => r === "*" || r.includes(kind)));
  const templates = [
    synth(selfHost()),
    synth(selfHost({ region: "eu-west-1", domain: { hostname: "helm.example.org", certificateArn: CERT }, email: { from: "helm@example.org" } })),
  ].flatMap((t) => Object.values(t));
  const gaps = new Set<string>();
  for (const t of templates) {
    for (const r of Object.values(t.toJSON().Resources ?? {}) as any[]) {
      const type: string = r.Type;
      if (type.startsWith("Custom::") || type.startsWith("AWS::CloudFormation::") || type === "AWS::CDK::Metadata") continue;
      const svc = SERVICE_OF[type.split("::").slice(0, 2).join("::")];
      if (!svc) { gaps.add(`${type}: no service mapped (add it to SERVICE_OF and the deploy role)`); continue; }
      if (!may(svc, /^(Create|Put|Post|POST|Request|Change|\*)/)) gaps.add(`${type}: ${svc} create`);
      // The installer tags each stack, and CloudFormation passes stack tags
      // to every resource that takes them, Tags property or not.
      if (TAGGABLE[type] && !mayTag(svc, TAGGABLE[type])) gaps.add(`${type}: ${svc} tagging on ${TAGGABLE[type]}`);
    }
  }
  assert.deepEqual([...gaps].sort(), []);
});

test("hosted SES templates escape every value (double braces, never triple)", () => {
  // Handlebars HTML-escapes {{x}}; {{{x}}} would put an org name or a title
  // into the email as raw HTML.
  // From source (test/) or compiled (dist/test/): the stack's source file.
  const file = [
    path.join(__dirname, "..", "lib", "email-stack.ts"),
    path.join(__dirname, "..", "..", "lib", "email-stack.ts"),
  ].find((f) => fs.existsSync(f));
  assert.ok(file, "email-stack.ts not found");
  const src = fs.readFileSync(file, "utf8");
  assert.ok(src.includes("{{org}}") && src.includes("{{title}}"));
  assert.equal(src.includes("{{{"), false);
  assert.equal(src.includes("{{&"), false);
});

// Sealed values over KMS's direct 4 KB (an Atlassian sign-in's tokens) are
// sealed in an envelope: a data key from GenerateDataKey under the same
// encryption context (services/common/src/envelope.rs). Whoever seals needs
// it; opening one needs only Decrypt.
test("sealing: the gateway and the worker may make data keys for envelopes, hosted and self-hosted", () => {
  const kmsStatements = (t: Template) =>
    ([...Object.values(t.findResources("AWS::IAM::Policy")), ...Object.values(t.findResources("AWS::IAM::ManagedPolicy"))] as any[]).flatMap((p) => plainStatements(p.Properties.PolicyDocument.Statement) as any[]).filter((s) => ([] as string[]).concat(s.Action).some((a) => a.startsWith("kms:")));
  for (const t of [synth(loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "654654210434" }), zoneContext("654654210434", "us-east-1", "coderhelm.com")), synth(selfHost())]) {
    const worker = kmsStatements(t["coderhelm-prod-worker"]);
    const seal = worker.find((s) => JSON.stringify(s.Condition ?? {}).includes("mcp-oauth-token"));
    assert.ok(seal, "the worker seals renewed sign-ins");
    assert.deepEqual([...seal.Action].sort(), ["kms:Encrypt", "kms:GenerateDataKey"]);
    // Still only for sign-in tokens.
    assert.deepEqual(seal.Condition, { StringEquals: { "kms:EncryptionContext:purpose": "mcp-oauth-token" } });
    assert.ok(worker.some((s) => ([] as string[]).concat(s.Action).includes("kms:Decrypt")), "the worker opens data keys");
    const gateway = kmsStatements(t["coderhelm-prod-api"]);
    const both = gateway.find((s) => ([] as string[]).concat(s.Action).includes("kms:Encrypt"));
    assert.ok(both, "the gateway seals");
    for (const a of ["kms:Decrypt", "kms:GenerateDataKey*"]) assert.ok(([] as string[]).concat(both.Action).includes(a), `gateway lacks ${a}`);
  }
});

// A hosted team's model key saved before sealing is sealed on its first read
// by the worker (services/common/src/model_key_seal.rs): Encrypt only, and
// only under that purpose.
test("sealing: the worker may seal a model key and nothing else under that grant", () => {
  const kmsStatements = (t: Template) =>
    ([...Object.values(t.findResources("AWS::IAM::Policy")), ...Object.values(t.findResources("AWS::IAM::ManagedPolicy"))] as any[]).flatMap((p) => plainStatements(p.Properties.PolicyDocument.Statement) as any[]).filter((s) => ([] as string[]).concat(s.Action).some((a) => a.startsWith("kms:")));
  const t = synth(loadConfigFile(path.join(INFRA, "config", "hosted.prod.json"), { CDK_DEFAULT_ACCOUNT: "654654210434" }), zoneContext("654654210434", "us-east-1", "coderhelm.com"));
  const worker = kmsStatements(t["coderhelm-prod-worker"]);
  const seal = worker.find((s) => JSON.stringify(s.Condition ?? {}).includes("model_key"));
  assert.ok(seal, "the worker seals model keys");
  assert.deepEqual([].concat(seal.Action), ["kms:Encrypt"]);
  assert.deepEqual(seal.Condition, { StringEquals: { "kms:EncryptionContext:purpose": "model_key" } });
});

test("Chat's lookups can read what they look up from the streaming function", () => {
  const s = synth(selfHost())["coderhelm-prod-streaming"];
  // A large role's statements spill into a managed "overflow" policy.
  const statements = [
    ...Object.values(s.findResources("AWS::IAM::Policy")),
    ...Object.values(s.findResources("AWS::IAM::ManagedPolicy")),
  ].flatMap((p: any) => p.Properties.PolicyDocument.Statement as any[]);
  const allows = (action: string, resource: string) =>
    statements.some((st) => {
      const actions = [st.Action].flat();
      return st.Effect === "Allow" && actions.includes(action) && JSON.stringify(st.Resource).includes(resource);
    });
  for (const table of ["coderhelm-prod-runs", "coderhelm-prod-aws-insights", "coderhelm-prod-jira-config"]) {
    assert.ok(allows("dynamodb:Query", `table/${table}`), `queries ${table}`);
    assert.ok(allows("dynamodb:GetItem", `table/${table}`), `reads ${table}`);
  }
  assert.ok(allows("dynamodb:Query", "table/coderhelm-prod-runs/index/*"), "queries the runs table's indexes");
  assert.ok(allows("dynamodb:Query", "table/coderhelm-prod-aws-insights/index/*"), "queries the findings indexes");
  assert.ok(allows("dynamodb:Query", "TestsTable"), "reads test results");
  assert.ok(allows("dynamodb:PutItem", "McpConfigsTable"), "writes an MCP tool call's audit entry");
  assert.ok(envOf(s, "coderhelm-prod-streaming").TESTS_TABLE_NAME, "knows the tests table");
  // Still read only where Chat only reads.
  assert.ok(!allows("dynamodb:PutItem", "table/coderhelm-prod-runs"), "never writes runs");
});

test("the worker records on the team's Jira record when Voyages last read its open epics", () => {
  const w = synth(selfHost())["coderhelm-prod-worker"];
  const statements = [
    ...Object.values(w.findResources("AWS::IAM::Policy")),
    ...Object.values(w.findResources("AWS::IAM::ManagedPolicy")),
  ].flatMap((p: any) => p.Properties.PolicyDocument.Statement as any[]);
  // The table is passed in from the database stack, so its ARN is an import naming the table's logical id.
  const allows = (action: string) =>
    statements.some((st) => st.Effect === "Allow" && [st.Action].flat().includes(action) && JSON.stringify(st.Resource).includes("JiraConfigTable"));
  assert.ok(allows("dynamodb:GetItem"), "reads the Jira record");
  assert.ok(allows("dynamodb:UpdateItem"), "writes epics_read_at on the Jira record");
});
