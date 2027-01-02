/**
 * One web ACL (AWS WAF) with its log and its one alarm. CloudFront's web ACLs
 * live in us-east-1, whatever region the rest runs in.
 *
 * The log keeps only requests a rule of ours refused (or, counting, would
 * have), for 30 days. Credentials, signatures and the query are masked, and a
 * request whose address holds a secret isn't logged at all. The caller's
 * address stays in it: that is what the log is for.
 *
 * The alarm is about people, not scanners: requests that carry a session, a
 * token or a webhook's signature are being refused. Scanners carry none, so
 * either a rule is wrong or someone is attacking with credentials.
 */
import * as cdk from "aws-cdk-lib";
import * as cloudwatch from "aws-cdk-lib/aws-cloudwatch";
import * as logs from "aws-cdk-lib/aws-logs";
import * as wafv2 from "aws-cdk-lib/aws-wafv2";
import { Construct } from "constructs";
import { FirewallAction, firewallRules, LABELS, RESPONSE_BODIES, SECRET_HEADERS } from "./rules";

export const LOG_DAYS = logs.RetentionDays.ONE_MONTH;
/** Refused requests with a credential in 15 minutes, twice in a row. */
export const ALARM = { requests: 20, minutes: 15, periods: 2 } as const;

export interface FirewallProps {
  /** The web ACL's name, its metrics' prefix and (after `aws-waf-logs-`) its log group's name. */
  name: string;
  action: FirewallAction;
  /** SNS topics told when the alarm fires. */
  alarmTopicArns?: string[];
}

export class Firewall extends Construct {
  readonly webAcl: wafv2.CfnWebACL;
  readonly alarm: cloudwatch.CfnAlarm;

  constructor(scope: Construct, id: string, props: FirewallProps) {
    super(scope, id);
    const stack = cdk.Stack.of(this);
    this.webAcl = new wafv2.CfnWebACL(this, "WebAcl", {
      name: props.name,
      description: "CoderHelm: the API, the chat streams and the pages the API answers",
      scope: "CLOUDFRONT",
      defaultAction: { allow: {} },
      customResponseBodies: RESPONSE_BODIES,
      rules: firewallRules(props.name, props.action),
      visibilityConfig: { cloudWatchMetricsEnabled: true, sampledRequestsEnabled: false, metricName: props.name },
    });

    const namespace = `awswaf:${stack.account}:webacl:${props.name}:`;
    const logGroup = new logs.CfnLogGroup(this, "Log", {
      // AWS WAF writes only to a group whose name starts so.
      logGroupName: `aws-waf-logs-${props.name}`,
      retentionInDays: LOG_DAYS,
    });
    logGroup.applyRemovalPolicy(cdk.RemovalPolicy.DESTROY);
    new wafv2.CfnLoggingConfiguration(this, "Logging", {
      resourceArn: this.webAcl.attrArn,
      logDestinationConfigs: [stack.formatArn({ service: "logs", resource: "log-group", resourceName: logGroup.ref, arnFormat: cdk.ArnFormat.COLON_RESOURCE_NAME })],
      redactedFields: [...SECRET_HEADERS.map((h) => ({ singleHeader: { Name: h } })), { queryString: {} }],
      loggingFilter: {
        DefaultBehavior: "DROP",
        Filters: [
          {
            Behavior: "KEEP",
            Requirement: "MEETS_ALL",
            Conditions: [LABELS.loggable, LABELS.flagged].map((l) => ({ LabelNameCondition: { LabelName: `${namespace}${l}` } })),
          },
        ],
      },
    });

    // A label's metric is under everything before its last colon.
    const cut = LABELS.credential.lastIndexOf(":");
    this.alarm = new cloudwatch.CfnAlarm(this, "RefusedWithCredential", {
      alarmName: `${props.name}-refused-with-credential`,
      alarmDescription:
        "The firewall is refusing requests that carry a session, a token or a webhook signature. Either a rule is wrong (set the firewall back to count) or someone is attacking with credentials. The log group aws-waf-logs-" +
        `${props.name} names the rule.`,
      namespace: "AWS/WAFV2",
      metricName: "BlockedRequests",
      dimensions: [
        { name: "WebACL", value: props.name },
        { name: "LabelNamespace", value: `${namespace}${LABELS.credential.slice(0, cut)}` },
        { name: "LabelName", value: LABELS.credential.slice(cut + 1) },
      ],
      statistic: "Sum",
      period: ALARM.minutes * 60,
      evaluationPeriods: ALARM.periods,
      threshold: ALARM.requests,
      comparisonOperator: "GreaterThanOrEqualToThreshold",
      treatMissingData: "notBreaching",
      alarmActions: props.alarmTopicArns,
    });
  }
}
