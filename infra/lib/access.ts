/**
 * What a self-hosted install may do in its AWS account, written once and
 * used by every owner of it: a native release's parent stack
 * (infra/lib/native/parent.ts: the boundary and the optional auto-update
 * role, `-stack` names), the CDK app's `AccessStack` (an install an admin
 * hardened with `coderhelm-selfhost access harden`), and installs from an
 * earlier Launch Stack until they migrate.
 *
 * Three pieces (docs/self-host/security.md, "What an install can do in your
 * account"):
 *
 * - The permissions boundary: the most any role CoderHelm creates can ever
 *   do, whatever its own policy says. It allows the services CoderHelm uses,
 *   limits changes to the install's own functions, stacks, buckets, secrets
 *   and parameters, and denies IAM users and access keys, Organizations,
 *   account settings, CloudTrail and GuardDuty, IAM outside the install's
 *   prefix, a role without this boundary, instance commands, assuming other
 *   roles in this account (all but CoderHelm's two read roles, which only
 *   the gateway and worker may assume), and any change to the boundary.
 * - The deploy role: CloudFormation's role for the install's stacks (on a
 *   native install, only with auto-update on). Only CloudFormation may
 *   assume it; it may create roles only with the boundary, pass only the
 *   install's roles, and change only resources named for the install (or
 *   tagged for it where AWS names them by id).
 * - The deploy window (`deploy-window`): installs from before native
 *   releases only. What their update build may do while it runs, written
 *   by the updater onto the build role after checking the build, bound to
 *   its session and an end time, removed when the build reports back.
 *
 * Values may be CloudFormation substitutions (`${Stage}`): the template
 * passes them, and every string here is then used inside Fn::Sub.
 */

/** Tag on every taggable resource of a hardened install (KMS, Cognito and CloudFront are scoped by it). */
export const INSTALL_TAG = "coderhelm:install";
/** The inline policy the deploy window adds to a build role. */
export const WINDOW_POLICY_NAME = "deploy-window";
/** Placeholders the window opener fills in (lambda/updater/handler.py, the Launch Stack's starter). */
export const WINDOW_USER_ID = "__CODERHELM_USER_ID__";
export const WINDOW_EXPIRES = "__CODERHELM_EXPIRES__";
/** How long a window lasts at most: the build's timeout (90 minutes) and a margin. */
export const WINDOW_MINUTES = 100;

export interface AccessNames {
  partition: string;
  account: string;
  region: string;
  prefix: string;
  boundaryName: string;
  boundaryArn: string;
  deployRoleName: string;
  deployRoleArn: string;
  assetsBucket: string;
  secretName: string;
  /** The access stack (owned by an admin; updates never change it). */
  accessStackName: string;
  /** The SES identity the install sends from: the only identity the deploy role may change (any when unset). */
  emailIdentity?: string;
}

export function partitionOf(region: string): string {
  if (region.startsWith("us-gov-")) return "aws-us-gov";
  if (region.startsWith("cn-")) return "aws-cn";
  return "aws";
}

/**
 * The names of a hardened install's access pieces. `id` is the Launch
 * Stack's own short id (each launch makes its own set, kept when the stack
 * is deleted or rolled back, so a retry never collides); empty for an
 * install hardened from the CLI (`AccessStack`).
 */
export function accessNames(p: { partition?: string; account: string; region: string; prefix: string; suffix: string; secretName: string; id?: string }): AccessNames {
  const partition = p.partition ?? partitionOf(p.region);
  const tail = p.id ? `-${p.id}` : "";
  const boundaryName = `${p.prefix}-boundary${tail}`;
  const deployRoleName = `${p.prefix}-deploy${tail}`;
  return {
    partition,
    account: p.account,
    region: p.region,
    prefix: p.prefix,
    boundaryName,
    boundaryArn: `arn:${partition}:iam::${p.account}:policy/${boundaryName}`,
    deployRoleName,
    deployRoleArn: `arn:${partition}:iam::${p.account}:role/${deployRoleName}`,
    assetsBucket: `${p.prefix}-assets${tail}${p.suffix}`,
    secretName: p.secretName,
    accessStackName: `${p.prefix}-access`,
  };
}

export interface Statement {
  Sid: string;
  Effect: "Allow" | "Deny";
  Action?: string | string[];
  NotAction?: string | string[];
  Resource?: string | string[];
  NotResource?: string | string[];
  Condition?: Record<string, Record<string, string | string[]>>;
}

export interface PolicyDocument {
  Version: "2012-10-17";
  Statement: Statement[];
}

const doc = (Statement: Statement[]): PolicyDocument => ({ Version: "2012-10-17", Statement });

function arns(n: AccessNames) {
  const iam = `arn:${n.partition}:iam::${n.account}`;
  const at = (svc: string) => `arn:${n.partition}:${svc}:${n.region}:${n.account}`;
  return {
    role: `${iam}:role/${n.prefix}-*`,
    policy: `${iam}:policy/${n.prefix}-*`,
    anyRoleHere: `${iam}:role/*`,
    at,
    stacks: `${at("cloudformation")}:stack/${n.prefix}-*/*`,
    accessStack: `${at("cloudformation")}:stack/${n.accessStackName}/*`,
    ownReadRoles: OWN_READ_ROLES.map((r) => `${iam}:role/${r}`),
  };
}

/**
 * The two read-only roles CoderHelm itself has teams create, by their exact
 * names: the log reader (infra/cfn/coderhelm-log-reader.yaml, `RoleName:
 * CoderHelmLogReader`) and the data-source role (the setup script in
 * services/common/src/live/aws.rs, `ROLE=CoderhelmReadOnly`). An install in
 * the same account as the data it reads takes these on in its own account;
 * the boundary allows exactly that and nothing else there.
 */
export const OWN_READ_ROLES = ["CoderHelmLogReader", "CoderhelmReadOnly"];
/**
 * The roles that take on those roles: the gateway's and the worker's, which
 * carry this tag (infra/lib/api-stack.ts, infra/lib/worker-stack.ts). Only
 * the deploy role can set or remove it (`RuntimeTagOnlyByDeploy`).
 */
export const RUNTIME_ROLE_TAG = "coderhelm:role";
export const RUNTIME_ROLES = ["gateway", "worker"];
/**
 * The log analyzer's tag value (infra/lib/log-analyzer-stack.ts). It reads
 * logs through the log reader here: without it a same-account install never
 * analyzes its logs, and no finding ever resolves. The boundary lets it take
 * on CoderHelm's read roles like the gateway and worker (one statement keeps
 * the boundary under IAM's 6,144 characters); its own role policy allows
 * sts:AssumeRole on CoderHelmLogReader only, so it never takes on the
 * data-source role (selfhost/check-access.mjs checks both together).
 */
export const LOG_ANALYZER_ROLE = "log-analyzer";
/** Every tag value the boundary lets take on the read roles in this account. */
export const READ_ROLE_CALLERS = [...RUNTIME_ROLES, LOG_ANALYZER_ROLE];
/** STS actions on a role in this account: all denied, except sts:AssumeRole on the read roles above. */
const ROLE_SESSION_ACTIONS = ["sts:AssumeRole*", "sts:TagSession", "sts:SetSourceIdentity"];
/** The same, without sts:AssumeRole itself (AssumeRoleWithWebIdentity and AssumeRoleWithSAML). */
const OTHER_SESSION_ACTIONS = ["sts:AssumeRoleWith*", "sts:TagSession", "sts:SetSourceIdentity"];

/** Role and policy writes: only with the boundary on the role. */
export const ROLE_WRITES = [
  "iam:CreateRole",
  "iam:PutRolePolicy",
  "iam:AttachRolePolicy",
  "iam:DetachRolePolicy",
  "iam:DeleteRolePolicy",
  "iam:PutRolePermissionsBoundary",
];

const ROLE_MANAGE = [
  "iam:DeleteRole",
  "iam:GetRole",
  "iam:GetRolePolicy",
  "iam:ListRolePolicies",
  "iam:ListAttachedRolePolicies",
  "iam:ListRoleTags",
  "iam:UpdateRole",
  "iam:UpdateRoleDescription",
  "iam:UpdateAssumeRolePolicy",
  "iam:TagRole",
  "iam:UntagRole",
];

const POLICY_MANAGE = [
  "iam:CreatePolicy",
  "iam:DeletePolicy",
  "iam:CreatePolicyVersion",
  "iam:DeletePolicyVersion",
  "iam:GetPolicy",
  "iam:GetPolicyVersion",
  "iam:ListPolicyVersions",
  "iam:ListEntitiesForPolicy",
  "iam:TagPolicy",
  "iam:UntagPolicy",
];

/**
 * The boundary's reads that only one switch of the AWS card uses, by the
 * install stack's parameter (own-account-read.ts, OWN_OPTIONS). A release's
 * access.json carries them (Metadata.CoderHelm.reads), so the updater offers
 * an admin the access stack for them only when that switch is on
 * (lambda/updater, access_decide); infra/test/access.test.ts checks no
 * other role's action needs them.
 */
export const BOUNDARY_OPTION_READS = {
  // Which versions run and what AWS has pending: describe and list calls only.
  InfrastructureVulnerabilities: [
    "autoscaling:Describe*",
    // DescribeImages and DescribeInstances (one pattern: IAM's 6,144 characters).
    "ec2:DescribeI*",
    "ecr:Describe*",
    "eks:Describe*",
    "eks:List*",
    "elasticache:Describe*",
    "elasticloadbalancing:Describe*",
    "es:Describe*",
    "es:List*",
    "rds:Describe*",
  ],
  // ListFindings, ListCoverage and BatchGetAccountStatus (short: IAM's 6,144 characters).
  InspectorFindings: ["inspector2:List*", "inspector2:BatchGetA*"],
  HealthEvents: ["health:Describe*"],
  // A private network's lookup function (native/parent.ts, PrivateNetwork1..3): its security group
  // (made and removed by the deploy role) and the network interfaces Lambda places for it.
  // Short patterns (IAM's 6,144 characters); the roles themselves name each call (no inbound rule anywhere).
  PrivateNetworks: ["ec2:*NetworkInterface*", "ec2:*PrivateIp*", "ec2:*SecurityGroup*", "ec2:CreateTags"],
} as const;

/**
 * The services the boundary allows: what the install's functions, builds
 * and its deploy use (infra/test/access.test.ts checks every action in
 * every synthesized policy is in here).
 */
export const BOUNDARY_SERVICES = [
  "acm:*",
  // A self-hosted install reading its own account (own-account-read.ts):
  // Airflow as a Viewer, ECS services and image manifests, read-only.
  "airflow:Get*",
  "airflow:List*",
  "airflow:InvokeRestApi",
  "ecs:Describe*",
  "ecs:List*",
  "ecr:BatchGetImage",
  "ecr:List*",
  // The requests an AWS WAF alarm's rule matched and where its web ACL logs
  // (ListWebACLs, GetSampledRequests, GetLoggingConfiguration), read-only. It
  // reaches an install only through the access stack an AWS admin applies.
  "wafv2:Get*",
  "wafv2:List*",
  "apigateway:*",
  // Infrastructure vulnerabilities, Amazon Inspector findings and AWS Health
  // events in the install's own account: the reads only a switch of the AWS
  // card uses (BOUNDARY_OPTION_READS). Like bedrock:Retrieve, they reach an
  // install only through the access stack an AWS admin applies.
  ...BOUNDARY_OPTION_READS.InfrastructureVulnerabilities,
  ...BOUNDARY_OPTION_READS.InspectorFindings,
  ...BOUNDARY_OPTION_READS.HealthEvents,
  ...BOUNDARY_OPTION_READS.PrivateNetworks,
  // Describing EC2 and an OpenSearch domain (read-only), always: CloudFormation and Lambda describe a
  // private network's subnets, VPC and instances as they place its function, and the gateway finds a
  // domain's VPC and subnets from its address (or the domain that replaced a deleted one).
  "ec2:Describe*",
  "es:DescribeDomain",
  "es:ListDomainNames",
  "bedrock:InvokeModel",
  "bedrock:InvokeModelWithResponseStream",
  "bedrock:Get*",
  "bedrock:List*",
  // Searching a Bedrock knowledge base connected in place, in the install's own
  // account (own-account-read.ts; GetDocumentContent and ListKnowledgeBases are
  // under Get* and List*). It reaches an install only through the access stack
  // an AWS admin applies (native/access-stack.ts): the parent keeps its pinned
  // boundary (access-pinned.json), and until the admin step the knowledge base
  // page says so (services/common/src/knowledge/remote.rs, refusal).
  "bedrock:Retrieve",
  "cloudformation:*",
  "cloudfront:*",
  "cloudwatch:*",
  "codebuild:*",
  "cognito-idp:*",
  "dynamodb:*",
  "events:*",
  "kms:*",
  "lambda:*",
  "logs:*",
  "s3:*",
  "scheduler:*",
  "secretsmanager:*",
  "ses:*",
  "sns:*",
  "sqs:*",
  "ssm:*",
  "sts:AssumeRole",
  "sts:GetCallerIdentity",
];

/** The guardrails every CoderHelm policy repeats (boundary, deploy role, window). */
export function guardrails(n: AccessNames, otherBoundaries: string[] = []): Statement[] {
  const a = arns(n);
  // A native install's two boundaries (its own and the auto-update role's copy) as one pattern, to stay
  // within IAM's 6,144 characters: coderhelm-<name>-boundary-stack and coderhelm-<name>-deploy-boundary-stack.
  const boundaries = n.boundaryArn.replace(/-boundary(-[a-z0-9]+)$/, "-*boundary$1");
  for (const o of otherBoundaries) if (!new RegExp(`^${boundaries.replace(/[.$^{}()|[\]\\+?]/g, "\\$&").replace(/\*/g, ".*")}$`).test(o)) throw new Error(`${o} is not covered by ${boundaries}`);
  return [
    // CoderHelm never changes DNS in a customer's account: the records for a
    // domain are shown for the admin to add. Denied here so no future grant
    // can turn it back on.
    { Sid: "NoDnsChanges", Effect: "Deny", Action: ["route53:ChangeResourceRecordSets", "route53:CreateHostedZone", "route53:DeleteHostedZone"], Resource: "*" },
    {
      Sid: "NoIamUsersOrKeys",
      Effect: "Deny",
      Action: [
        "iam:*User*", "iam:*AccessKey*", "iam:*LoginProfile*", "iam:*Group*", "iam:*ServiceSpecificCredential*", "iam:*SSHPublicKey*",
        "iam:Create*Provider", "iam:UpdateAccountPasswordPolicy", "iam:CreateAccountAlias",
      ],
      Resource: "*",
    },
    {
      Sid: "NoAccountGuardrailChanges",
      Effect: "Deny",
      Action: ["organizations:*", "account:*", "cloudtrail:*", "guardduty:*"],
      Resource: "*",
    },
    {
      // Nothing about IAM outside the install's own roles and policies.
      Sid: "NoIamOutsideTheInstall",
      Effect: "Deny",
      Action: "iam:*",
      NotResource: [a.role, a.policy],
    },
    {
      Sid: "RolesOnlyWithTheBoundary",
      Effect: "Deny",
      Action: ROLE_WRITES,
      Resource: "*",
      Condition: { StringNotEquals: { "iam:PermissionsBoundary": n.boundaryArn } },
    },
    ...(otherBoundaries.length === 0
      ? [{
          // No role's boundary comes off, and the boundary itself can't be edited.
          Sid: "TheBoundaryStays",
          Effect: "Deny" as const,
          Action: ["iam:DeleteRolePermissionsBoundary", "iam:CreatePolicyVersion", "iam:DeletePolicy", "iam:DeletePolicyVersion", "iam:SetDefaultPolicyVersion", "iam:TagPolicy", "iam:UntagPolicy"],
          Resource: [n.boundaryArn, a.anyRoleHere],
        }]
      : [
          {
            // A native install: no role's boundary comes off, neither the boundary nor the auto-update
            // role's own copy can be edited or deleted, and no role can create a policy under either name.
            // The first launch, turning auto-update on and a delete run with an admin's own permissions.
            Sid: "TheBoundaryStays",
            Effect: "Deny" as const,
            // CreatePolicy*: CreatePolicy, CreatePolicyVersion; DeletePolicy*: DeletePolicy, DeletePolicyVersion;
            // SetDefault*: SetDefaultPolicyVersion; *agPolicy: TagPolicy, UntagPolicy.
            Action: ["iam:DeleteRolePermissionsBoundary", "iam:CreatePolicy*", "iam:DeletePolicy*", "iam:SetDefault*", "iam:*agPolicy"],
            Resource: [boundaries, a.anyRoleHere],
          },
        ]),
    {
      // Changes only to the install's own functions, stacks, buckets, secret
      // and parameters (another function's code or a stack with an admin
      // role would be a way out of this boundary). Reads and tags aside.
      // Short patterns (IAM's 6,144 characters): De* Delete, Up* Update, In*
      // Invoke, Pu* Publish and Put, Ex* Execute, Con* Continue; e* is an
      // event source mapping, m* a machine image (cloud environments).
      Sid: "OnlyTheInstallsOwn",
      Effect: "Deny",
      Action: [
        "lambda:CreateF*", "lambda:CreateAlias", "lambda:De*", "lambda:Up*", "lambda:In*", "lambda:Pu*", "lambda:*Permission",
        "cloudformation:Create*", "cloudformation:Update*", "cloudformation:Delete*", "cloudformation:Ex*", "cloudformation:Set*", "cloudformation:Con*",
        "s3:Put*", "s3:Delete*",
        "secretsmanager:GetSecretValue", "secretsmanager:Put*", "secretsmanager:Update*", "secretsmanager:Delete*",
        "ssm:Put*", "ssm:Delete*",
      ],
      NotResource: [
        `arn:*:lambda:*:*:function:${n.prefix}-*`, `arn:*:lambda:*:*:layer:${n.prefix}-*`, "arn:*:lambda:*:*:e*", `arn:*:lambda:*:*:m*:${n.prefix}-*`,
        `arn:*:cloudformation:*:*:stack/${n.prefix}*`, "arn:*:cloudformation:*:aws:transform/*",
        `arn:*:s3:::${n.prefix}-*`, "arn:*:s3:::coderhelm-setup-*",
        `arn:*:secretsmanager:*:*:secret:${n.secretName.replace(/\/secrets$/, "")}/*`,
        `arn:*:ssm:*:*:parameter/${n.prefix}/*`,
      ],
    },
    {
      Sid: "NoCommandsOnInstances",
      Effect: "Deny",
      Action: ["ssm:SendCommand", "ssm:Start*", "ssm:*Association*"],
      Resource: "*",
    },
    {
      // The deploy role is the admin's: no release changes it.
      Sid: "TheDeployRoleStays",
      Effect: "Deny",
      Action: [...ROLE_WRITES, "iam:DeleteRole", "iam:UpdateRole", "iam:UpdateAssumeRolePolicy", "iam:TagRole", "iam:UntagRole"],
      Resource: n.deployRoleArn,
    },
    {
      // The access stack (boundary and deploy role) changes only by an admin.
      Sid: "TheAccessStackStays",
      Effect: "Deny",
      Action: ["cloudformation:CreateChangeSet", "cloudformation:ExecuteChangeSet", "cloudformation:UpdateStack", "cloudformation:DeleteStack", "cloudformation:CreateStack", "cloudformation:SetStackPolicy"],
      Resource: a.accessStack,
    },
    {
      // Other roles in this account (the CDK bootstrap's, the deploy role,
      // the install's own, yours) can't be assumed. The one exception is
      // CoderHelm's two read roles, by exact name (the next two statements).
      Sid: "NoOtherRolesHere",
      Effect: "Deny",
      Action: ROLE_SESSION_ACTIONS,
      NotResource: a.ownReadRoles,
      Condition: { StringEquals: { "aws:ResourceAccount": n.account } },
    },
    {
      // On the read roles: sts:AssumeRole only, no other STS action.
      Sid: "ReadRolesHereAssumeOnly",
      Effect: "Deny",
      Action: OTHER_SESSION_ACTIONS,
      Resource: a.ownReadRoles,
    },
    {
      // And only by CoderHelm's own functions that read through them (their
      // tag; a role without it is refused): the gateway, the worker and the
      // log analyzer. Each read role's trust policy still requires the
      // team's external id.
      Sid: "ReadRolesHereOnlyCoderHelmRuntime",
      Effect: "Deny",
      Action: "sts:AssumeRole",
      Resource: a.ownReadRoles,
      Condition: { StringNotEquals: { [`aws:PrincipalTag/${RUNTIME_ROLE_TAG}`]: READ_ROLE_CALLERS } },
    },
    {
      // That tag is set and removed only by CloudFormation through the
      // deploy role, so no other role can give itself the exception.
      Sid: "RuntimeTagOnlyByDeploy",
      Effect: "Deny",
      Action: ["iam:CreateRole", "iam:TagRole", "iam:UntagRole"],
      Resource: "*",
      Condition: { "ForAnyValue:StringEqualsIgnoreCase": { "aws:TagKeys": [RUNTIME_ROLE_TAG] }, ArnNotEquals: { "aws:PrincipalArn": n.deployRoleArn } },
    },
  ];
}

/**
 * The permissions boundary: the most any CoderHelm role can do.
 * `otherBoundaries`: a native install's auto-update role carries its own
 * copy (kept on delete); neither copy can be edited by an install role.
 */
export function boundaryPolicy(n: AccessNames, otherBoundaries: string[] = []): PolicyDocument {
  const a = arns(n);
  return doc([
    { Sid: "CoderHelmServices", Effect: "Allow", Action: BOUNDARY_SERVICES, Resource: "*" },
    { Sid: "InstallRoleWrites", Effect: "Allow", Action: ROLE_WRITES, Resource: a.role, Condition: { StringEquals: { "iam:PermissionsBoundary": n.boundaryArn } } },
    // The same calls as ROLE_MANAGE and POLICY_MANAGE, shorter (the boundary must fit IAM's 6,144 characters).
    { Sid: "InstallRoles", Effect: "Allow", Action: ["iam:Get*", "iam:List*", "iam:Simulate*", "iam:DeleteRole", "iam:UpdateRole*", "iam:UpdateAssumeRolePolicy", "iam:TagRole", "iam:UntagRole", "iam:PassRole"], Resource: a.role },
    { Sid: "InstallPolicies", Effect: "Allow", Action: ["iam:CreatePolicy*", "iam:DeletePolicy*", "iam:Get*", "iam:List*", "iam:TagPolicy", "iam:UntagPolicy"], Resource: a.policy },
    ...guardrails(n, otherBoundaries),
  ]);
}

/**
 * What the deploy role gained for private networks (native/parent.ts): its
 * statements on the networks' security groups, and the reads Lambda and
 * CloudFormation's security group handler make while they place the function
 * (the handler's registry schema: DescribeSecurityGroups, and on delete
 * DescribeInstances). Named so the tests can tell them from what the
 * simulator last saw (test/native-sim.test.ts).
 */
export const PRIVATE_NETWORK_DEPLOY_SIDS = ["NetworkGroupsCreate", "NetworkGroupsTag", "NetworkGroupsDelete"];
export const PRIVATE_NETWORK_DEPLOY_READS = ["ec2:DescribeSecurityGroups", "ec2:DescribeSubnets", "ec2:DescribeVpcs", "ec2:DescribeNetworkInterfaces", "ec2:DescribeInstances"];

/** `doc` without what private networks added to it (the deploy policy as released before them). */
export function withoutPrivateNetworks(doc: PolicyDocument): PolicyDocument {
  return {
    ...doc,
    Statement: doc.Statement.filter((s) => !PRIVATE_NETWORK_DEPLOY_SIDS.includes(s.Sid ?? "")).map((s) =>
      s.Sid === "Reads" && Array.isArray(s.Action) ? { ...s, Action: s.Action.filter((a) => !PRIVATE_NETWORK_DEPLOY_READS.includes(a)) } : s),
  };
}

/** CloudFormation's role for the install's stacks (the deploy role's own policy). */
export function deployPolicy(n: AccessNames): PolicyDocument {
  const a = arns(n);
  const p = n.prefix;
  const tagged = { StringEquals: { [`aws:ResourceTag/${INSTALL_TAG}`]: p } };
  return doc([
    { Sid: "Roles", Effect: "Allow", Action: ROLE_WRITES, Resource: a.role, Condition: { StringEquals: { "iam:PermissionsBoundary": n.boundaryArn } } },
    { Sid: "RolesManage", Effect: "Allow", Action: ROLE_MANAGE, Resource: a.role },
    { Sid: "Policies", Effect: "Allow", Action: POLICY_MANAGE, Resource: a.policy },
    { Sid: "PassInstallRoles", Effect: "Allow", Action: "iam:PassRole", Resource: a.role },
    {
      Sid: "Functions",
      Effect: "Allow",
      Action: "lambda:*",
      Resource: [`${a.at("lambda")}:function:${p}-*`, `${a.at("lambda")}:layer:${p}-*`],
    },
    // Machine images (cloud runs a person takes over), under the install's own
    // names. AWS checks a new image and the network connector it names against
    // no resource; the boundary still holds changes to the install's own.
    {
      Sid: "MachineImages",
      Effect: "Allow",
      Action: ["lambda:GetMicrovmImage*", "lambda:ListMicrovmImage*", "lambda:UpdateMicrovmImage*", "lambda:DeleteMicrovmImage*", "lambda:TagResource*", "lambda:UntagResource*", "lambda:ListTags"],
      Resource: `${a.at("lambda")}:microvm-image:${p}-*`,
    },
    { Sid: "MachineImagesCreate", Effect: "Allow", Action: ["lambda:CreateMicrovmImage", "lambda:PassNetworkConnector"], Resource: "*" },
    {
      Sid: "FunctionEvents",
      Effect: "Allow",
      Action: ["lambda:CreateEventSourceMapping", "lambda:UpdateEventSourceMapping", "lambda:DeleteEventSourceMapping"],
      Resource: "*",
      Condition: { ArnLike: { "lambda:FunctionArn": `${a.at("lambda")}:function:${p}-*` } },
    },
    // An event source mapping's ARN is a random id, so it can't be scoped by
    // name; CloudFormation tags each one as it creates it.
    { Sid: "FunctionEventTags", Effect: "Allow", Action: ["lambda:TagResource", "lambda:UntagResource", "lambda:ListTags"], Resource: `${a.at("lambda")}:event-source-mapping:*` },
    { Sid: "Tables", Effect: "Allow", Action: "dynamodb:*", Resource: [`${a.at("dynamodb")}:table/${p}`, `${a.at("dynamodb")}:table/${p}/*`, `${a.at("dynamodb")}:table/${p}-*`] },
    { Sid: "Buckets", Effect: "Allow", Action: "s3:*", Resource: [`arn:${n.partition}:s3:::${p}-*`] },
    { Sid: "Queues", Effect: "Allow", Action: "sqs:*", Resource: `${a.at("sqs")}:${p}-*` },
    { Sid: "Topics", Effect: "Allow", Action: "sns:*", Resource: `${a.at("sns")}:${p}-*` },
    {
      Sid: "Logs",
      Effect: "Allow",
      Action: "logs:*",
      Resource: [`${a.at("logs")}:log-group:/aws/lambda/${p}-*`, `${a.at("logs")}:log-group:/aws/codebuild/${p}-*`],
    },
    {
      Sid: "Schedules",
      Effect: "Allow",
      Action: ["events:*", "scheduler:*"],
      Resource: [`${a.at("events")}:rule/${p}-*`, `${a.at("scheduler")}:schedule-group/${p}-*`, `${a.at("scheduler")}:schedule/${p}-*/*`],
    },
    {
      Sid: "Alarms",
      Effect: "Allow",
      Action: "cloudwatch:*",
      Resource: [`${a.at("cloudwatch")}:alarm:${p}-*`, `arn:${n.partition}:cloudwatch::${n.account}:dashboard/${p}`, `arn:${n.partition}:cloudwatch::${n.account}:dashboard/${p}-*`],
    },
    { Sid: "Builds", Effect: "Allow", Action: "codebuild:*", Resource: [`${a.at("codebuild")}:project/${p}-*`, `${a.at("codebuild")}:report-group/${p}-*`] },
    { Sid: "Parameters", Effect: "Allow", Action: "ssm:*", Resource: `${a.at("ssm")}:parameter/${p}/*` },
    {
      Sid: "Email",
      Effect: "Allow",
      Action: "ses:*",
      Resource: [`${a.at("ses")}:configuration-set/${p}-*`, `${a.at("ses")}:template/${p}-*`, `${a.at("ses")}:identity/${n.emailIdentity ?? "*"}`],
    },
    // CloudFormation's email template handler may use SES's first API, whose
    // template calls take no resource ARN (AWS checks them against "*").
    { Sid: "EmailTemplatesV1", Effect: "Allow", Action: ["ses:CreateTemplate", "ses:UpdateTemplate", "ses:DeleteTemplate"], Resource: "*" },
    // Named by id: created with the install's tag (AWS checks TagResource as
    // it creates them), changed only while they carry it. A key is never
    // deleted or disabled by a deploy (CoderHelm keeps its keys).
    { Sid: "KeysCreate", Effect: "Allow", Action: ["kms:CreateKey", "kms:TagResource"], Resource: "*", Condition: { StringEquals: { [`aws:RequestTag/${INSTALL_TAG}`]: p } } },
    { Sid: "Keys", Effect: "Allow", Action: "kms:*", Resource: `${a.at("kms")}:key/*`, Condition: tagged },
    { Sid: "KeyAliases", Effect: "Allow", Action: ["kms:CreateAlias", "kms:DeleteAlias", "kms:UpdateAlias"], Resource: `${a.at("kms")}:alias/${p}-*` },
    { Sid: "UserPoolsCreate", Effect: "Allow", Action: "cognito-idp:CreateUserPool", Resource: "*" },
    { Sid: "UserPoolsTag", Effect: "Allow", Action: "cognito-idp:TagResource", Resource: "*", Condition: { StringEquals: { [`aws:RequestTag/${INSTALL_TAG}`]: p } } },
    { Sid: "UserPools", Effect: "Allow", Action: "cognito-idp:*", Resource: `${a.at("cognito-idp")}:userpool/*`, Condition: tagged },
    // CreateDistributionWithTags is the API CloudFormation calls; AWS's service
    // reference authorizes it as CreateDistribution and TagResource, and it is
    // named too in case AWS checks it by its own name (as API Gateway does TagResource).
    { Sid: "DistributionsCreate", Effect: "Allow", Action: ["cloudfront:CreateDistribution", "cloudfront:CreateDistributionWithTags"], Resource: "*" },
    { Sid: "DistributionsTag", Effect: "Allow", Action: "cloudfront:TagResource", Resource: "*", Condition: { StringEquals: { [`aws:RequestTag/${INSTALL_TAG}`]: p } } },
    { Sid: "Distributions", Effect: "Allow", Action: "cloudfront:*", Resource: `arn:${n.partition}:cloudfront::${n.account}:distribution/*`, Condition: tagged },
    // CreateFunction takes no resource ARN (AWS checks it against "*"); every
    // later call on the function is scoped to its name.
    { Sid: "EdgeFunctionsCreate", Effect: "Allow", Action: "cloudfront:CreateFunction", Resource: "*" },
    { Sid: "EdgeFunctions", Effect: "Allow", Action: "cloudfront:*", Resource: `arn:${n.partition}:cloudfront::${n.account}:function/${p}-*` },
    {
      // Not taggable or named by id only (docs/self-host/security.md lists them).
      Sid: "EdgeSettings",
      Effect: "Allow",
      Action: [
        "cloudfront:CreateOriginAccessControl", "cloudfront:UpdateOriginAccessControl", "cloudfront:DeleteOriginAccessControl", "cloudfront:GetOriginAccessControl",
        "cloudfront:CreateResponseHeadersPolicy", "cloudfront:UpdateResponseHeadersPolicy", "cloudfront:DeleteResponseHeadersPolicy", "cloudfront:GetResponseHeadersPolicy",
      ],
      Resource: "*",
    },
    {
      Sid: "HttpApi",
      Effect: "Allow",
      // Tagging is its own action: CloudFormation tags the API, its stage and
      // a custom domain as it creates them.
      Action: ["apigateway:GET", "apigateway:POST", "apigateway:PUT", "apigateway:PATCH", "apigateway:DELETE", "apigateway:TagResource", "apigateway:UntagResource"],
      Resource: [
        `arn:${n.partition}:apigateway:${n.region}::/apis`, `arn:${n.partition}:apigateway:${n.region}::/apis/*`, `arn:${n.partition}:apigateway:${n.region}::/tags/*`,
        `arn:${n.partition}:apigateway:${n.region}::/domainnames`, `arn:${n.partition}:apigateway:${n.region}::/domainnames/*`,
      ],
    },
    { Sid: "CertificatesRequest", Effect: "Allow", Action: ["acm:RequestCertificate", "acm:AddTagsToCertificate"], Resource: "*", Condition: { StringEquals: { [`aws:RequestTag/${INSTALL_TAG}`]: p } } },
    { Sid: "Certificates", Effect: "Allow", Action: "acm:*", Resource: `arn:${n.partition}:acm:*:${n.account}:certificate/*`, Condition: tagged },
    // A private network's security group (native/parent.ts): made in the VPC an admin chose, its
    // outbound rules set, tagged for the install; deleted only while it carries the tag.
    { Sid: "NetworkGroupsCreate", Effect: "Allow", Action: ["ec2:CreateSecurityGroup", "ec2:AuthorizeSecurityGroupEgress", "ec2:RevokeSecurityGroupEgress"], Resource: [`${a.at("ec2")}:vpc/*`, `${a.at("ec2")}:security-group/*`] },
    { Sid: "NetworkGroupsTag", Effect: "Allow", Action: "ec2:CreateTags", Resource: `${a.at("ec2")}:security-group/*`, Condition: { StringEquals: { [`aws:RequestTag/${INSTALL_TAG}`]: p } } },
    { Sid: "NetworkGroupsDelete", Effect: "Allow", Action: "ec2:DeleteSecurityGroup", Resource: `${a.at("ec2")}:security-group/*`, Condition: tagged },
    // The deploy role carries the boundary too, whose guardrails deny the rest.
    { Sid: "NoIamUsersOrKeys", Effect: "Deny", Action: ["iam:CreateUser", "iam:CreateAccessKey", "iam:CreateLoginProfile"], Resource: "*" },
    { Sid: "NoKeyDestruction", Effect: "Deny", Action: ["kms:ScheduleKeyDeletion", "kms:DisableKey", "kms:DeleteImportedKeyMaterial"], Resource: "*" },
    {
      Sid: "Reads",
      Effect: "Allow",
      Action: [
        "cloudformation:Describe*", "cloudformation:Get*", "cloudformation:List*",
        "cloudfront:Get*", "cloudfront:List*", "cloudwatch:Describe*", "cloudwatch:Get*", "cloudwatch:List*",
        "cognito-idp:Describe*", "cognito-idp:List*", "dynamodb:Describe*", "dynamodb:List*", "events:Describe*", "events:List*",
        "kms:List*", "lambda:Get*", "lambda:List*", "logs:Describe*", "logs:List*",
        "ses:Get*", "ses:List*", "ses:DescribeConfigurationSet", "sqs:List*", "sns:List*", "ssm:Describe*", "acm:Describe*", "acm:List*", "codebuild:List*",
        "scheduler:List*", "sts:GetCallerIdentity",
        ...PRIVATE_NETWORK_DEPLOY_READS,
      ],
      Resource: "*",
    },
  ]);
}

/**
 * The deploy window: what one build may do while it runs, bound to its own
 * session (aws:userid) and an end time. The opener fills in both.
 */
export function windowPolicy(n: AccessNames): PolicyDocument {
  return doc(windowStatements(n));
}

/**
 * The window policy in parts that each fit a standard SSM parameter (4 KB):
 * the updater reads them in order and joins their statements.
 */
export function windowPolicyParts(n: AccessNames, max = 3800): string[] {
  const parts: Statement[][] = [[]];
  for (const st of windowPolicy(n).Statement) {
    const cur = parts[parts.length - 1];
    if (cur.length && JSON.stringify([...cur, st]).length > max) parts.push([st]);
    else cur.push(st);
  }
  return parts.map((p) => JSON.stringify(p));
}

function windowStatements(n: AccessNames): Statement[] {
  const a = arns(n);
  const p = n.prefix;
  const id = { "aws:userid": WINDOW_USER_ID };
  const until = { DateLessThan: { "aws:CurrentTime": WINDOW_EXPIRES } };
  const s = (x: Statement, extra: Record<string, string | string[]> = {}): Statement => ({
    ...x,
    Condition: { StringEquals: { ...id, ...extra }, ...until, ...(x.Condition ?? {}) },
  });
  return [
    s(
      {
        Sid: "WindowStacksThroughDeployRole",
        Effect: "Allow",
        Action: ["cloudformation:CreateChangeSet", "cloudformation:CreateStack", "cloudformation:UpdateStack", "cloudformation:DeleteStack"],
        Resource: a.stacks,
      },
      { "cloudformation:RoleArn": n.deployRoleArn },
    ),
    s({
      Sid: "WindowStacks",
      Effect: "Allow",
      Action: [
        "cloudformation:ExecuteChangeSet", "cloudformation:DeleteChangeSet", "cloudformation:DescribeChangeSet", "cloudformation:ListChangeSets",
        "cloudformation:DescribeStacks", "cloudformation:DescribeStackEvents", "cloudformation:DescribeStackResources", "cloudformation:ListStackResources",
        "cloudformation:GetTemplate", "cloudformation:CancelUpdateStack", "cloudformation:ContinueUpdateRollback", "cloudformation:RollbackStack",
        "cloudformation:TagResource", "cloudformation:UntagResource",
      ],
      Resource: a.stacks,
    }),
    s({ Sid: "WindowStackReads", Effect: "Allow", Action: ["cloudformation:ListStacks", "cloudformation:DescribeStacks", "cloudformation:GetTemplateSummary", "cloudformation:ValidateTemplate"], Resource: "*" }),
    s({ Sid: "WindowPassDeployRole", Effect: "Allow", Action: "iam:PassRole", Resource: n.deployRoleArn }, { "iam:PassedToService": "cloudformation.amazonaws.com" }),
    s({
      Sid: "WindowAssets",
      Effect: "Allow",
      Action: ["s3:GetObject*", "s3:PutObject*", "s3:ListBucket", "s3:GetBucket*", "s3:GetEncryptionConfiguration", "s3:AbortMultipartUpload"],
      Resource: [`arn:${n.partition}:s3:::${n.assetsBucket}`, `arn:${n.partition}:s3:::${n.assetsBucket}/*`],
    }),
    s({ Sid: "WindowInstallState", Effect: "Allow", Action: ["ssm:GetParameter", "ssm:PutParameter"], Resource: `${a.at("ssm")}:parameter/${p}/installer/*` }),
    s({
      Sid: "WindowSecret",
      Effect: "Allow",
      Action: ["secretsmanager:DescribeSecret", "secretsmanager:GetSecretValue", "secretsmanager:PutSecretValue", "secretsmanager:CreateSecret"],
      Resource: `${a.at("secretsmanager")}:secret:${n.secretName}-*`,
    }),
    s({
      Sid: "WindowHealthAndChecks",
      Effect: "Allow",
      Action: ["lambda:GetFunctionConfiguration", "lambda:InvokeFunction", "sqs:GetQueueUrl", "sqs:GetQueueAttributes"],
      Resource: [`${a.at("lambda")}:function:${p}-*`, `${a.at("sqs")}:${p}-*`],
    }),
    s({
      Sid: "WindowModelCheckSetting",
      Effect: "Allow",
      Action: "dynamodb:GetItem",
      Resource: `${a.at("dynamodb")}:table/${p}-settings`,
      Condition: { "ForAllValues:StringEquals": { "dynamodb:LeadingKeys": ["SYSTEM"] } },
    }),
    s({
      Sid: "WindowLookups",
      Effect: "Allow",
      Action: "ses:GetAccount",
      Resource: "*",
    }),
    // The build role carries the boundary, whose guardrails deny the rest.
    { Sid: "WindowNoIamUsersOrKeys", Effect: "Deny", Action: ["iam:CreateUser", "iam:CreateAccessKey", "iam:CreateLoginProfile"], Resource: "*" },
  ];
}
