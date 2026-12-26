/**
 * The self-hosted firewall add-on: one CloudFormation template
 * (coderhelm-firewall.json, published with each release) an AWS admin creates
 * in us-east-1, beside the install. Optional, and off until then: AWS WAF has
 * a monthly price, many companies attach their own web ACL, and an install's
 * own roles may not write to AWS WAF (lib/access.ts), so an update can never
 * add it.
 *
 * The rules are the hosted deployment's (./rules.ts). They start in count.
 * lambda/firewall-addon/handler.py connects the distribution.
 */
import * as fs from "node:fs";
import * as path from "node:path";
import * as cdk from "aws-cdk-lib";
import * as events from "aws-cdk-lib/aws-events";
import * as iam from "aws-cdk-lib/aws-iam";
import * as lambda from "aws-cdk-lib/aws-lambda";
import * as logs from "aws-cdk-lib/aws-logs";
import * as sns from "aws-cdk-lib/aws-sns";
import { repoPath } from "../paths";
import { Firewall } from "./firewall";

export const ADDON_FILE = "coderhelm-firewall.json";

export class FirewallAddon extends cdk.Stack {
  constructor(scope: cdk.App, id: string) {
    super(scope, id, {
      description: "CoderHelm firewall (AWS WAF) for a self-hosted install. Create it in us-east-1.",
      synthesizer: new cdk.BootstraplessSynthesizer(),
      analyticsReporting: false,
    });
    const text = (name: string, props: cdk.CfnParameterProps) => new cdk.CfnParameter(this, name, { type: "String", ...props }).valueAsString;
    const install = text("Install", {
      default: "coderhelm-prod",
      allowedPattern: "^coderhelm-[a-z0-9]{1,20}$",
      description: "The install's name: its CloudFormation stacks start with it.",
    });
    const region = text("InstallRegion", { default: "us-east-1", allowedPattern: "^[a-z]{2}(-[a-z]+)+-[0-9]$", description: "The region the install runs in." });
    const distribution = text("DistributionId", { allowedPattern: "^E[A-Z0-9]{8,20}$", description: "The install's CloudFront distribution. A web ACL already attached to it stays." });
    const mode = text("FirewallMode", { default: "count", allowedValues: ["count", "block"], description: "count: measure what would be refused. block: refuse it. Read a week of counts first." });
    const lock = text("OriginLock", { default: "observe", allowedValues: ["observe", "enforce"], description: "Requests that didn't come through CloudFront. observe: log them. enforce: refuse them." });
    const attach = text("Attach", { default: "1", maxLength: 40, description: "Change it to any new value to attach the firewall again after someone took it off." });
    const email = text("AlertEmail", { default: "", description: "Optional: who is told when the firewall refuses signed-in requests or is taken off." });
    const blocking = new cdk.CfnCondition(this, "Blocking", { expression: cdk.Fn.conditionEquals(mode, "block") });
    const hasEmail = new cdk.CfnCondition(this, "HasEmail", { expression: cdk.Fn.conditionNot(cdk.Fn.conditionEquals(email, "")) });
    new cdk.CfnRule(this, "Region", {
      assertions: [{ assert: cdk.Fn.conditionEquals(this.region, "us-east-1"), assertDescription: "Create this stack in us-east-1: CloudFront's firewall lives there, whatever region the install runs in." }],
    });

    const topic = new sns.CfnTopic(this, "Alerts", { displayName: "CoderHelm firewall" });
    const subscription = new sns.CfnSubscription(this, "AlertEmailSubscription", { topicArn: topic.ref, protocol: "email", endpoint: email });
    subscription.cfnOptions.condition = hasEmail;

    const firewall = new Firewall(this, "Firewall", { name: `${install}-firewall`, action: blocking, alarmTopicArns: [topic.ref] });

    const name = `${install}-firewall-addon`;
    const logGroup = new logs.CfnLogGroup(this, "ConnectLog", { logGroupName: `/aws/lambda/${name}`, retentionInDays: logs.RetentionDays.ONE_MONTH });
    logGroup.applyRemovalPolicy(cdk.RemovalPolicy.DESTROY);
    const parameters = `arn:${this.partition}:ssm:${region}:${this.account}:parameter/${install}/origin/*`;
    const allow = (actions: string[], resource: string) => ({ Effect: "Allow", Action: actions, Resource: resource });
    const role = new iam.CfnRole(this, "ConnectRole", {
      assumeRolePolicyDocument: { Version: "2012-10-17", Statement: [{ Effect: "Allow", Principal: { Service: "lambda.amazonaws.com" }, Action: "sts:AssumeRole" }] },
      policies: [
        {
          policyName: "connect",
          policyDocument: {
            Version: "2012-10-17",
            Statement: [
              allow(["logs:CreateLogStream", "logs:PutLogEvents"], logGroup.attrArn),
              allow(
                ["cloudfront:GetDistribution", "cloudfront:GetDistributionConfig", "cloudfront:UpdateDistribution", "cloudfront:ListTagsForResource"],
                `arn:${this.partition}:cloudfront::${this.account}:distribution/${distribution}`,
              ),
              // Sending back the web ACL that is attached, the company's own included, needs a read of it.
              allow(["wafv2:GetWebACL"], `arn:${this.partition}:wafv2:us-east-1:${this.account}:global/webacl/*`),
              allow(["ssm:GetParameter", "ssm:PutParameter", "ssm:DeleteParameter"], parameters),
              allow(["sns:Publish"], topic.ref),
            ],
          },
        },
      ],
    });
    const fn = new lambda.CfnFunction(this, "Connect", {
      functionName: name,
      description: "Connects the CoderHelm install's distribution to its firewall",
      runtime: "python3.12",
      architectures: ["arm64"],
      handler: "index.handler",
      role: role.attrArn,
      timeout: 890,
      memorySize: 256,
      code: { zipFile: fs.readFileSync(repoPath("lambda/firewall-addon/handler.py"), "utf8") },
      environment: {
        variables: {
          INSTALL: install,
          INSTALL_REGION: region,
          DISTRIBUTION_ID: distribution,
          WEB_ACL_ARN: firewall.webAcl.attrArn,
          ORIGIN_LOCK: lock,
          TOPIC_ARN: topic.ref,
        },
      },
    });
    fn.addDependency(logGroup);

    const connection = new cdk.CfnResource(this, "Connection", { type: "AWS::CloudFormation::CustomResource", properties: { ServiceToken: fn.attrArn } });
    connection.addPropertyOverride("Attach", attach);
    // A change to either runs it again (the function reads them from its environment).
    connection.addPropertyOverride("OriginLock", lock);
    connection.addPropertyOverride("DistributionId", distribution);

    const rule = new events.CfnRule(this, "Hourly", {
      description: "Puts the key back if an update took it off, and says when the firewall is no longer attached",
      scheduleExpression: "rate(1 hour)",
      targets: [{ id: "connect", arn: fn.attrArn }],
    });
    // After the connection: an hourly run never overlaps the first one.
    rule.addDependency(connection);
    new lambda.CfnPermission(this, "HourlyMayRun", { action: "lambda:InvokeFunction", functionName: fn.ref, principal: "events.amazonaws.com", sourceArn: rule.attrArn });

    new cdk.CfnOutput(this, "Status", { value: cdk.Token.asString(connection.getAtt("Firewall")), description: "Whether the firewall is attached" });
    new cdk.CfnOutput(this, "FirewallLog", { value: `aws-waf-logs-${install}-firewall`, description: "The log group with what the firewall refused or counted" });
  }
}

/** The template, as published. */
export function addonTemplate(): string {
  const app = new cdk.App({ analyticsReporting: false, treeMetadata: false });
  const stack = new FirewallAddon(app, "coderhelm-firewall");
  const assembly = app.synth();
  return `${JSON.stringify(assembly.getStackByName(stack.stackName).template, null, 1)}\n`;
}

/** `node dist/lib/edge/addon.js <folder>` writes the release's file. */
if (require.main === module) {
  const out = process.argv[2];
  if (!out) throw new Error("Usage: node dist/lib/edge/addon.js <folder>");
  fs.writeFileSync(path.join(out, ADDON_FILE), addonTemplate());
}
