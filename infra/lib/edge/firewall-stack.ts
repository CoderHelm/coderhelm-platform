/** The hosted deployment's firewall for the API, the chat streams and the fallback site (us-east-1). */
import * as cdk from "aws-cdk-lib";
import * as ssm from "aws-cdk-lib/aws-ssm";
import { ResolvedConfig } from "../config";
import { Firewall } from "./firewall";
import { FirewallAction } from "./rules";

export class FirewallStack extends cdk.Stack {
  private readonly parameterName: string;

  constructor(scope: cdk.App, id: string, props: cdk.StackProps & { cfg: ResolvedConfig; action: FirewallAction }) {
    super(scope, id, props);
    const prefix = props.cfg.prefix;
    const firewall = new Firewall(this, "Firewall", {
      name: `${prefix}-api-waf`,
      action: props.action,
      // The monitoring stack's topic, by name: that stack deploys after the ones this one protects.
      alarmTopicArns: [`arn:aws:sns:${this.region}:${this.account}:${prefix}-alerts`],
    });
    this.parameterName = `/${prefix}/firewall/web-acl-arn`;
    new ssm.StringParameter(this, "WebAclArn", {
      parameterName: this.parameterName,
      stringValue: firewall.webAcl.attrArn,
      description: "The firewall's web ACL (the API and streaming stacks attach it)",
    });
  }

  /**
   * The web ACL's ARN, read when `scope` deploys. By parameter, not by export:
   * detaching the firewall must not fail on an export still in use.
   */
  arnFor(scope: cdk.Stack): string {
    scope.addDependency(this);
    return ssm.StringParameter.valueForStringParameter(scope, this.parameterName);
  }
}
