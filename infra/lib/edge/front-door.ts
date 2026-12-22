/**
 * The front door's key (lambda/front-door/handler.py): a header CloudFront
 * adds to every request it forwards to the API and the chat streams, so the
 * gateway (middleware/origin.rs) can tell a request that came through
 * CloudFront, and its firewall, from one sent straight to an AWS address.
 *
 * Everything about it lives in the install's own parameters, under
 * `/<prefix>/origin/`:
 *
 * - `key`: the header's value (SecureString);
 * - `mode`: `observe` (log a request without the key) or `enforce` (refuse
 *   it); absent means off;
 * - `api-distributions`, `stream-distributions`: the distributions that must
 *   be sending the key before the gateway refuses anything.
 *
 * The hosted deployment writes them here. On a self-hosted install nothing
 * does until an AWS admin adds the firewall (./addon.ts): a normal update
 * never touches the install's distribution for this, so a web ACL the
 * company attached to it stays exactly as it is.
 */
import * as cdk from "aws-cdk-lib";
import * as iam from "aws-cdk-lib/aws-iam";
import * as lambda from "aws-cdk-lib/aws-lambda";
import * as logs from "aws-cdk-lib/aws-logs";
import * as ssm from "aws-cdk-lib/aws-ssm";
import { Construct } from "constructs";
import { ResolvedConfig } from "../config";
import { repoPath } from "../paths";

/** The header (services/gateway/src/middleware/origin.rs HEADER, lambda/front-door HEADER). */
export const ORIGIN_KEY_HEADER = "x-coderhelm-origin-key";

export type OriginScope = "api" | "stream";

export function originParameters(prefix: string): string {
  return `/${prefix}/origin/`;
}

export function frontDoorName(prefix: string): string {
  return `${prefix}-front-door`;
}

/** The function. In the API stack: the gateway asks it, and nothing it needs comes from another stack. */
export class FrontDoor extends Construct {
  constructor(scope: Construct, id: string, cfg: ResolvedConfig) {
    super(scope, id);
    const stack = cdk.Stack.of(this);
    const name = frontDoorName(cfg.prefix);
    const logGroup = new logs.LogGroup(this, "Log", {
      logGroupName: `/aws/lambda/${name}`,
      retention: logs.RetentionDays.ONE_MONTH,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });
    const fn = new lambda.Function(this, "Function", {
      functionName: name,
      description: "CoderHelm: the key CloudFront adds for the API, and whether it is being sent",
      runtime: lambda.Runtime.PYTHON_3_12,
      architecture: lambda.Architecture.ARM_64,
      handler: "handler.handler",
      code: lambda.Code.fromAsset(repoPath("lambda/front-door"), { exclude: ["__pycache__", "*.pyc"] }),
      memorySize: 256,
      timeout: cdk.Duration.seconds(30),
      logGroup,
      environment: { ORIGIN_PARAMETERS: originParameters(cfg.prefix) },
    });
    const parameters = `arn:aws:ssm:${stack.region}:${stack.account}:parameter${originParameters(cfg.prefix)}`;
    fn.addToRolePolicy(new iam.PolicyStatement({ actions: ["ssm:GetParameter"], resources: [`${parameters}*`] }));
    // Only the hosted deployment makes its key here (the add-on makes a self-hosted install's).
    if (cfg.split) fn.addToRolePolicy(new iam.PolicyStatement({ actions: ["ssm:PutParameter"], resources: [`${parameters}key`] }));
    fn.addToRolePolicy(
      new iam.PolicyStatement({
        actions: ["cloudfront:GetDistribution"],
        resources: [`arn:aws:cloudfront::${stack.account}:distribution/*`],
      }),
    );
  }
}

/** The gateway's side: where the parameters are, reading them, and asking the function. */
export function useFrontDoor(fn: lambda.Function, cfg: ResolvedConfig, scope: OriginScope): void {
  const stack = cdk.Stack.of(fn);
  fn.addEnvironment("ORIGIN_PARAMETERS", originParameters(cfg.prefix));
  fn.addEnvironment("ORIGIN_SCOPE", scope);
  fn.addEnvironment("FRONT_DOOR_FUNCTION_NAME", frontDoorName(cfg.prefix));
  fn.addToRolePolicy(
    new iam.PolicyStatement({
      actions: ["ssm:GetParameters"],
      resources: ["key", "mode"].map((p) => `arn:aws:ssm:${stack.region}:${stack.account}:parameter${originParameters(cfg.prefix)}${p}`),
    }),
  );
  fn.addToRolePolicy(
    new iam.PolicyStatement({
      actions: ["lambda:InvokeFunction"],
      resources: [`arn:aws:lambda:${stack.region}:${stack.account}:function:${frontDoorName(cfg.prefix)}`],
    }),
  );
}

/** The header for an origin of a distribution in `scope`'s stack (hosted, with the origin lock on). */
export function originKeyHeader(scope: Construct, cfg: ResolvedConfig): Record<string, string> {
  if (cfg.edge.originLock === "off") return {};
  const stack = cdk.Stack.of(scope);
  const existing = stack.node.tryFindChild("OriginKey") as cdk.CustomResource | undefined;
  const key =
    existing ??
    new cdk.CustomResource(stack, "OriginKey", {
      resourceType: "Custom::OriginKey",
      // By name, not by reference: turning this off must not fail on an export still in use.
      serviceToken: `arn:aws:lambda:${stack.region}:${stack.account}:function:${frontDoorName(cfg.prefix)}`,
    });
  return { [ORIGIN_KEY_HEADER]: key.getAttString("Value") };
}

/** Tells the front door which distributions must send the key. */
export function originDistributions(scope: Construct, cfg: ResolvedConfig, kind: OriginScope, ids: string[]): void {
  new ssm.StringParameter(scope, `OriginDistributions-${kind}`, {
    parameterName: `${originParameters(cfg.prefix)}${kind}-distributions`,
    stringValue: ids.join(","),
    description: `CoderHelm: the distributions in front of the ${kind === "api" ? "API" : "chat streams"}`,
  });
}
