/**
 * The firewall's rules (AWS WAF) for the API, the chat streams and the pages
 * the API answers. One table, used by the hosted deployment's web ACL
 * (./firewall.ts) and by the self-hosted add-on (./addon.ts).
 *
 * Code, diffs, stack traces, SQL and shell text are normal content here: in
 * tickets, chat, webhooks and what a runner uploads. So nothing in this file
 * blocks on a request's body or its query:
 *
 * - AWS's managed groups only ever count. They put labels on a request, and
 *   one rule of ours (`KnownBad`) blocks on a fixed list of those labels,
 *   the ones that read a path, a header or the caller's address. A rule AWS
 *   adds to a group later can't start blocking anyone by itself.
 * - The limits count requests per address. Webhooks have their own.
 * - A size limit reads the Content-Length header, never the body.
 *
 * `count` measures what `block` would refuse: the same rules, the same
 * labels and the same log lines, with every request let through.
 */
import * as cdk from "aws-cdk-lib";
import * as wafv2 from "aws-cdk-lib/aws-wafv2";

/** A condition decides when the stack deploys: true blocks, false counts. */
export type FirewallAction = "count" | "block" | cdk.CfnCondition;

/** Signing in: a person or a client without a credential yet. */
export const SIGN_IN_PATHS = ["/auth/", "/oauth/", "/api/runner/enrol/", "/api/runner/token/"];
export const WEBHOOK_PATH = "/webhooks/";
/** Addresses that hold a secret themselves (a token in the path): never logged. */
export const SECRET_PATHS = [
  "/webhooks/jira/",
  "/webhooks/knowledge/",
  "/webhooks/teams/plugins/",
  "/hybrid/jira/trigger/",
  "/api/relay/link/",
  "/email/",
  "/agent-approvals/",
  "/plugins/approve",
];

/** Requests one address may make in five minutes. */
export const LIMITS = { signIn: 200, webhooks: 20_000, everything: 10_000 } as const;

/** Labels our own rules add. */
export const LABELS = {
  /** Carries a session, a token, a key or a webhook's signature (not checked here: the gateway does). */
  credential: "coderhelm:request:credential",
  /** The address holds no secret, so the request may be logged. */
  loggable: "coderhelm:request:loggable",
  /** A rule of ours refused it, or would have. */
  flagged: "coderhelm:request:flagged",
} as const;

const CRS = "awswaf:managed:aws:core-rule-set:";
const BAD = "awswaf:managed:aws:known-bad-inputs:";
const IPS = "awswaf:managed:aws:amazon-ip-list:";

/** What `KnownBad` blocks on: paths, headers, the method and the address. Never a body, a query or a cookie. */
export const BLOCKING_LABELS = [
  `${IPS}AWSManagedIPReputationList`,
  `${IPS}AWSManagedReconnaissanceList`,
  `${BAD}ExploitablePaths_URIPath`,
  `${BAD}Log4JRCE_URIPath`,
  `${BAD}Log4JRCE_Header`,
  `${BAD}JavaDeserializationRCE_URIPath`,
  `${BAD}JavaDeserializationRCE_Header`,
  `${BAD}Host_Localhost_Header`,
  `${BAD}Propfind_Method`,
  `${CRS}GenericLFI_URIPath`,
  `${CRS}GenericRFI_URIPath`,
  `${CRS}EC2MetaDataSSRF_URIPath`,
  `${CRS}CrossSiteScripting_URIPath`,
  `${CRS}BadBots_Header`,
];

/**
 * The managed groups and every rule in them, each set to count: a group stops
 * at its first blocking rule, and the later rules' labels would be missing.
 */
export const MANAGED_GROUPS: { name: string; metric: string; rules: string[]; notWebhooks?: boolean }[] = [
  {
    name: "AWSManagedRulesAmazonIpReputationList",
    metric: "addresses",
    // Providers send webhooks from shared cloud addresses; their signature is the proof.
    notWebhooks: true,
    rules: ["AWSManagedIPReputationList", "AWSManagedReconnaissanceList", "AWSManagedIPDDoSList"],
  },
  {
    name: "AWSManagedRulesKnownBadInputsRuleSet",
    metric: "bad-inputs",
    rules: [
      "JavaDeserializationRCE_BODY", "JavaDeserializationRCE_URIPATH", "JavaDeserializationRCE_QUERYSTRING", "JavaDeserializationRCE_HEADER",
      "Host_localhost_HEADER", "PROPFIND_METHOD", "ExploitablePaths_URIPATH",
      "Log4JRCE_QUERYSTRING", "Log4JRCE_BODY", "Log4JRCE_URIPATH", "Log4JRCE_HEADER", "ReactJSRCE_BODY",
    ],
  },
  {
    name: "AWSManagedRulesCommonRuleSet",
    metric: "common",
    rules: [
      "NoUserAgent_HEADER", "UserAgent_BadBots_HEADER",
      "SizeRestrictions_QUERYSTRING", "SizeRestrictions_Cookie_HEADER", "SizeRestrictions_BODY", "SizeRestrictions_URIPATH",
      "EC2MetaDataSSRF_BODY", "EC2MetaDataSSRF_COOKIE", "EC2MetaDataSSRF_URIPATH", "EC2MetaDataSSRF_QUERYARGUMENTS",
      "GenericLFI_QUERYARGUMENTS", "GenericLFI_URIPATH", "GenericLFI_BODY",
      "RestrictedExtensions_URIPATH", "RestrictedExtensions_QUERYARGUMENTS",
      "GenericRFI_QUERYARGUMENTS", "GenericRFI_BODY", "GenericRFI_URIPATH",
      "CrossSiteScripting_COOKIE", "CrossSiteScripting_QUERYARGUMENTS", "CrossSiteScripting_BODY", "CrossSiteScripting_URIPATH",
    ],
  },
];

/** Headers that carry a credential or a signature. Masked in every log line. */
export const SECRET_HEADERS = [
  "authorization",
  "cookie",
  "x-api-key",
  "x-coderhelm-stream-token",
  "x-coderhelm-origin-key",
  "x-hub-signature-256",
  "x-hub-signature",
  "stripe-signature",
  "x-coderhelm-relay-signature",
  "x-slack-signature",
];

/** A declared body of 100,000 bytes or more. */
export const SIGN_IN_BODY = "^[1-9][0-9]{5,}$";
/** A declared body of 11,000,000 bytes or more (API Gateway takes 10 MB). */
export const ANY_BODY = "^(1[1-9]|[2-9][0-9])[0-9]{6}$|^[1-9][0-9]{8,}$";

type Statement = wafv2.CfnWebACL.StatementProperty;
type Rule = wafv2.CfnWebACL.RuleProperty;

const NONE = [{ priority: 0, type: "NONE" }];

function pathStarts(prefix: string): Statement {
  return {
    byteMatchStatement: {
      searchString: prefix,
      positionalConstraint: "STARTS_WITH",
      fieldToMatch: { uriPath: {} },
      // API Gateway hands the gateway a decoded path: `/%61uth/` is `/auth/`.
      textTransformations: [{ priority: 0, type: "URL_DECODE" }],
    },
  };
}
const any = (statements: Statement[]): Statement => (statements.length === 1 ? statements[0] : { orStatement: { statements } });
const all = (statements: Statement[]): Statement => ({ andStatement: { statements } });
const not = (statement: Statement): Statement => ({ notStatement: { statement } });

function headerSet(name: string): Statement {
  return { sizeConstraintStatement: { fieldToMatch: { singleHeader: { Name: name } }, comparisonOperator: "GT", size: 0, textTransformations: NONE } };
}
function headerMatches(name: string, regexString: string): Statement {
  return { regexMatchStatement: { fieldToMatch: { singleHeader: { Name: name } }, regexString, textTransformations: NONE } };
}

/** The web ACL's rules, in order. `metric` prefixes each rule's CloudWatch metric. */
export function firewallRules(metric: string, action: FirewallAction): Rule[] {
  // Samples show whole requests, headers included: off everywhere. The log has the masked ones.
  const visibility = (name: string) => ({ cloudWatchMetricsEnabled: true, sampledRequestsEnabled: false, metricName: `${metric}-${name}` });
  const count = { count: {} };
  const refuse = (status: number, body: string, headers: { name: string; value: string }[] = []): wafv2.CfnWebACL.RuleActionProperty | cdk.IResolvable => {
    if (action === "count") return count;
    if (action === "block") {
      return { block: { customResponse: { responseCode: status, customResponseBodyKey: body, ...(headers.length ? { responseHeaders: headers } : {}) } } };
    }
    // Inside Fn::If the names are CloudFormation's own.
    const response = {
      ResponseCode: status,
      CustomResponseBodyKey: body,
      ...(headers.length ? { ResponseHeaders: headers.map((h) => ({ Name: h.name, Value: h.value })) } : {}),
    };
    return cdk.Fn.conditionIf(action.logicalId, { Block: { CustomResponse: response } }, { Count: {} });
  };
  const tooMany = refuse(429, "too-many", [{ name: "retry-after", value: "300" }]);
  const flagged = [{ name: LABELS.flagged }];
  const signIn = any(SIGN_IN_PATHS.map(pathStarts));
  const webhook = pathStarts(WEBHOOK_PATH);
  const limit = (name: string, label: string, max: number, scopeDownStatement: Statement) => ({
    name,
    ruleLabels: flagged,
    action: tooMany,
    statement: { rateBasedStatement: { limit: max, evaluationWindowSec: 300, aggregateKeyType: "IP", scopeDownStatement } },
    visibilityConfig: visibility(label),
  });

  const rules: Omit<Rule, "priority">[] = [
    {
      name: "Credential",
      ruleLabels: [{ name: LABELS.credential }],
      action: count,
      statement: any([
        {
          byteMatchStatement: {
            searchString: "__Host-coderhelm_session=",
            positionalConstraint: "CONTAINS",
            fieldToMatch: { singleHeader: { Name: "cookie" } },
            textTransformations: NONE,
          },
        },
        ...SECRET_HEADERS.filter((h) => h !== "cookie" && h !== "x-coderhelm-origin-key").map(headerSet),
      ]),
      visibilityConfig: visibility("credential"),
    },
    {
      name: "Loggable",
      ruleLabels: [{ name: LABELS.loggable }],
      action: count,
      statement: not(any(SECRET_PATHS.map(pathStarts))),
      visibilityConfig: visibility("loggable"),
    },
    ...MANAGED_GROUPS.map((g) => ({
      name: g.name,
      overrideAction: { count: {} },
      statement: {
        managedRuleGroupStatement: {
          vendorName: "AWS",
          name: g.name,
          ruleActionOverrides: g.rules.map((name) => ({ name, actionToUse: { count: {} } })),
          ...(g.notWebhooks ? { scopeDownStatement: not(webhook) } : {}),
        },
      },
      visibilityConfig: visibility(g.metric),
    })),
    {
      name: "KnownBad",
      ruleLabels: flagged,
      action: refuse(403, "refused"),
      statement: any(BLOCKING_LABELS.map((key) => ({ labelMatchStatement: { scope: "LABEL", key } }))),
      visibilityConfig: visibility("known-bad"),
    },
    {
      name: "TooLarge",
      ruleLabels: flagged,
      action: refuse(413, "too-large"),
      statement: any([all([signIn, headerMatches("content-length", SIGN_IN_BODY)]), headerMatches("content-length", ANY_BODY)]),
      visibilityConfig: visibility("too-large"),
    },
    limit("SignInLimit", "sign-in-limit", LIMITS.signIn, signIn),
    limit("WebhookLimit", "webhook-limit", LIMITS.webhooks, webhook),
    limit("AddressLimit", "address-limit", LIMITS.everything, not(webhook)),
  ];
  return rules.map((r, priority) => ({ ...r, priority }));
}

/** What a refused request is told: short, the same for every rule of its kind. */
export const RESPONSE_BODIES: Record<string, wafv2.CfnWebACL.CustomResponseBodyProperty> = {
  refused: { contentType: "APPLICATION_JSON", content: JSON.stringify({ error: "This request was refused by the firewall." }) },
  "too-many": { contentType: "APPLICATION_JSON", content: JSON.stringify({ error: "Too many requests from this address. Try again in a few minutes." }) },
  "too-large": { contentType: "APPLICATION_JSON", content: JSON.stringify({ error: "This request is too large." }) },
};
