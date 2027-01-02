import * as cdk from "aws-cdk-lib";
import { RUNTIME_ROLE_TAG } from "./access";
import * as lambda from "aws-cdk-lib/aws-lambda";
import * as apigatewayv2 from "aws-cdk-lib/aws-apigatewayv2";
import * as integrations from "aws-cdk-lib/aws-apigatewayv2-integrations";
import * as authorizers from "aws-cdk-lib/aws-apigatewayv2-authorizers";
import * as acm from "aws-cdk-lib/aws-certificatemanager";
import * as route53 from "aws-cdk-lib/aws-route53";
import * as route53Targets from "aws-cdk-lib/aws-route53-targets";
import * as sqs from "aws-cdk-lib/aws-sqs";
import * as dynamodb from "aws-cdk-lib/aws-dynamodb";
import * as s3 from "aws-cdk-lib/aws-s3";
import * as secretsmanager from "aws-cdk-lib/aws-secretsmanager";
import * as iam from "aws-cdk-lib/aws-iam";
import * as kms from "aws-cdk-lib/aws-kms";
import * as logs from "aws-cdk-lib/aws-logs";
import * as cognito from "aws-cdk-lib/aws-cognito";
import * as ses from "aws-cdk-lib/aws-ses";
import * as events from "aws-cdk-lib/aws-events";
import * as targets from "aws-cdk-lib/aws-events-targets";
import * as scheduler from "aws-cdk-lib/aws-scheduler";
import * as ssm from "aws-cdk-lib/aws-ssm";
import { Construct } from "constructs";
import { ResolvedConfig } from "./config";
import { repoPath } from "./paths";
import { grantOwnAccountRead } from "./own-account-read";
import { Hybrid } from "./hybrid";
import { FrontDoor, originDistributions, originKeyHeader, originParameters, useFrontDoor } from "./edge/front-door";
import { ApiFront } from "./edge/api-front";
import { FirewallStack } from "./edge/firewall-stack";
import { ApiRoute, apiRoutesFor, GITHUB_OIDC_AUDIENCE, GITHUB_OIDC_ISSUER } from "./api-routes";
import { serviceEnvironment, modelPolicyStatements, publicUrlReadStatement, recordNameIn, setupEnvironment, setupStatements, updaterInvokeStatement, weeklySummaryScheduled, reachStatements, REACH_PREFIX_ENV } from "./service-env";
import { MailRelay, relaySendStatement } from "./mail-relay";

interface ApiStackProps extends cdk.StackProps {
  stage: string;
  cfg: ResolvedConfig;
  table: dynamodb.TableV2;
  eventsTable: dynamodb.TableV2;
  usersTable: dynamodb.TableV2;
  jiraTokensTable: dynamodb.TableV2;
  plansTable: dynamodb.TableV2;
  jiraConfigTable: dynamodb.TableV2;
  reposTable: dynamodb.TableV2;
  settingsTable: dynamodb.TableV2;
  secretsKey: kms.Key;
  infraTable: dynamodb.TableV2;
  billingTable: dynamodb.TableV2;
  bannersTable: dynamodb.TableV2;
  mcpConfigsTable: dynamodb.TableV2;
  awsInsightsTable: dynamodb.TableV2;
  testsTable: dynamodb.TableV2;
  waitlistTable: dynamodb.TableV2;
  bucket: s3.Bucket;
  /** The firewall for the API's domain and the fallback site (lib/edge), when it is attached. */
  firewall?: FirewallStack;
}

export class ApiStack extends cdk.Stack {
  public readonly gatewayFunction: lambda.Function;
  public readonly mcpProxyFunction: lambda.Function;
  /** API Gateway's Lambda authorizer (the gateway's binary, AUTHORIZER_MODE). */
  public readonly authorizerFunction: lambda.Function;
  public readonly ticketQueue: sqs.Queue;
  /** The mail relay's bounces and complaints (hosted side of hybrid only). */
  public readonly ciFixQueue: sqs.Queue;
  public readonly feedbackQueue: sqs.Queue;
  /** Outbound webhook events and their retries (common::webhooks). */
  public readonly webhookQueue: sqs.Queue;
  /** The shared dead-letter queue (the worker's DLQ cleanup reads it). */
  public readonly dlq: sqs.Queue;
  /** The HTTP API (the single-origin web stack forwards to it). */
  public readonly httpApi: apigatewayv2.HttpApi;
  /** The hosted side of hybrid (CoderHelm's own deployment only). */
  public readonly hybrid?: Hybrid;

  constructor(scope: Construct, id: string, props: ApiStackProps) {
    super(scope, id, props);

    const cfg = props.cfg;
    const prefix = cfg.prefix;
    const gatewayAssetPath =
      process.env.GATEWAY_ZIP ?? repoPath("services/gateway/target/lambda/gateway");

    // --- Cognito User Pool ---

    const userPool = new cognito.UserPool(this, "UserPool", {
      userPoolName: `${prefix}-users`,
      selfSignUpEnabled: true,
      signInAliases: { email: true },
      autoVerify: { email: true },
      standardAttributes: {
        email: { required: true, mutable: true },
        fullname: { required: false, mutable: true },
      },
      passwordPolicy: {
        minLength: 8,
        requireUppercase: true,
        requireLowercase: true,
        requireDigits: true,
        // The gateway checks the same before it calls Cognito (routes/auth.rs password_fits).
        requireSymbols: true,
        tempPasswordValidity: cdk.Duration.days(7),
      },
      mfa: cognito.Mfa.OPTIONAL,
      mfaSecondFactor: { sms: false, otp: true },
      accountRecovery: cognito.AccountRecovery.EMAIL_ONLY,
      // Through SES once the sender's identity is verified (cognitoUsesSes);
      // until then Cognito sends from its own address (50 emails a day).
      email: cfg.email.cognitoUsesSes
        ? cognito.UserPoolEmail.withSES({
            fromEmail: cfg.email.from,
            fromName: cfg.email.fromName,
            sesRegion: cfg.email.sesRegion,
            ...(cfg.email.identity && !cfg.email.identity.includes("@")
              ? { sesVerifiedDomain: cfg.email.identity }
              : {}),
          })
        : cognito.UserPoolEmail.withCognito(),
      // Deleting the pool takes turning this off first: the uninstaller and a
      // native install's helper do (KeepDataOnDelete=false); a native install
      // follows KeepDataOnDelete (native/package.ts).
      deletionProtection: cfg.retainData,
      removalPolicy: cfg.retainData
        ? cdk.RemovalPolicy.RETAIN
        : cdk.RemovalPolicy.DESTROY,
    });

    // Custom message Lambda — sends branded SES emails for verification and password reset
    const customMessageFn = new lambda.Function(this, "CustomMessageFn", {
      functionName: `${prefix}-custom-message`,
      runtime: lambda.Runtime.NODEJS_22_X,
      handler: "handler.handler",
      code: lambda.Code.fromAsset(repoPath("lambda/custom-message")),
      timeout: cdk.Duration.seconds(10),
      memorySize: 128,
      environment: {
        SES_TEMPLATE_PREFIX: prefix,
        SES_FROM_ADDRESS: cfg.email.from,
      },
      logRetention: logs.RetentionDays.ONE_MONTH,
    });

    customMessageFn.addToRolePolicy(
      new iam.PolicyStatement({
        actions: ["ses:GetEmailTemplate"],
        resources: ["*"],
      })
    );

    userPool.addTrigger(
      cognito.UserPoolOperation.CUSTOM_MESSAGE,
      customMessageFn
    );

    // A self-hosted install is one organization: every account the user pool
    // makes (sign-up with the app client, Google, AdminCreateUser) is checked
    // against its rules first, so even a direct Cognito SignUp call is
    // refused unless the person is invited, at an allowed domain, or the
    // first admin. The gateway checks the same rules (routes/sign_in.rs).
    if (cfg.layout === "single-origin") {
      const preSignUpFn = new lambda.Function(this, "PreSignUpFn", {
        functionName: `${prefix}-pre-signup`,
        runtime: lambda.Runtime.NODEJS_22_X,
        handler: "handler.handler",
        code: lambda.Code.fromAsset(repoPath("lambda/pre-signup"), {
          exclude: ["*.test.js", "cases.json"],
        }),
        timeout: cdk.Duration.seconds(5),
        memorySize: 128,
        environment: {
          SETTINGS_TABLE_NAME: props.settingsTable.tableName,
          USERS_TABLE_NAME: props.usersTable.tableName,
        },
        logRetention: logs.RetentionDays.ONE_MONTH,
      });
      props.settingsTable.grantReadData(preSignUpFn);
      props.usersTable.grantReadData(preSignUpFn);
      userPool.addTrigger(cognito.UserPoolOperation.PRE_SIGN_UP, preSignUpFn);
    }

    // Google identity provider (optional: integrations.googleSignIn).
    // google_client_id and google_client_secret live in the deployment's
    // secret (cfg.secretName). Callback URL:
    //   https://<sign-in domain>/oauth2/idpresponse
    let googleProvider: cognito.UserPoolIdentityProviderGoogle | undefined;
    if (cfg.integrations.googleSignIn) {
      const googleSecrets = secretsmanager.Secret.fromSecretNameV2(
        this,
        "GoogleSecrets",
        `${cfg.secretName}`
      );

      googleProvider = new cognito.UserPoolIdentityProviderGoogle(
        this,
        "GoogleProvider",
        {
          userPool,
          clientId: googleSecrets
            .secretValueFromJson("google_client_id")
            .unsafeUnwrap(),
          clientSecretValue: googleSecrets.secretValueFromJson(
            "google_client_secret"
          ),
          scopes: ["openid", "email", "profile"],
          attributeMapping: {
            email: cognito.ProviderAttribute.GOOGLE_EMAIL,
            fullname: cognito.ProviderAttribute.GOOGLE_NAME,
            profilePicture: cognito.ProviderAttribute.GOOGLE_PICTURE,
          },
        }
      );
    }

    const userPoolClient = new cognito.UserPoolClient(this, "UserPoolClient", {
      userPool,
      userPoolClientName: `${prefix}-dashboard`,
      // Cognito answers an email it doesn't have the same as a wrong password
      // or a sent code, so its own errors can't tell who has an account.
      preventUserExistenceErrors: true,
      authFlows: {
        userPassword: true,
        userSrp: true,
      },
      // The hosted sign-in pages are only used for Google; without it
      // (validation requires a known URL when it is on) OAuth stays off.
      ...(googleProvider && cfg.apiUrl && cfg.appUrl
        ? {
            oAuth: {
              flows: { authorizationCodeGrant: true },
              scopes: [
                cognito.OAuthScope.OPENID,
                cognito.OAuthScope.EMAIL,
                cognito.OAuthScope.PROFILE,
                cognito.OAuthScope.COGNITO_ADMIN,
              ],
              callbackUrls: [`${cfg.apiUrl}/auth/google/callback`],
              logoutUrls: [cfg.appUrl],
            },
            supportedIdentityProviders: [
              cognito.UserPoolClientIdentityProvider.COGNITO,
              cognito.UserPoolClientIdentityProvider.GOOGLE,
            ],
          }
        : {
            disableOAuth: true,
            supportedIdentityProviders: [
              cognito.UserPoolClientIdentityProvider.COGNITO,
            ],
          }),
      generateSecret: true,
    });

    if (googleProvider) userPoolClient.node.addDependency(googleProvider);

    // Sign-in domain: a custom one when the split layout names it, else
    // Cognito's own prefix domain.
    let userPoolDomain: cognito.UserPoolDomain;
    const authDomain = cfg.split?.authDomain;
    if (authDomain && cfg.split?.zone) {
      const hostedZone = route53.HostedZone.fromLookup(this, "AuthZone", {
        domainName: cfg.split.zone,
      });

      const authCert = new acm.Certificate(this, "AuthCertificate", {
        domainName: authDomain,
        validation: acm.CertificateValidation.fromDns(hostedZone),
      });

      userPoolDomain = userPool.addDomain("UserPoolDomain", {
        customDomain: {
          domainName: authDomain,
          certificate: authCert,
        },
      });

      new route53.ARecord(this, "AuthAliasRecord", {
        zone: hostedZone,
        recordName: recordNameIn(authDomain, cfg.split.zone),
        target: route53.RecordTarget.fromAlias(
          new route53Targets.UserPoolDomainTarget(userPoolDomain)
        ),
      });
    } else {
      userPoolDomain = userPool.addDomain("UserPoolDomain", {
        cognitoDomain: {
          domainPrefix: cfg.cognitoDomainPrefix,
        },
      });
    }

    // --- SQS Queues ---

    // Queues the worker reads (tickets, CI fix, feedback, webhooks). AWS
    // asks for a visibility timeout of at least six times the function's
    // timeout (900 s) and a redrive count of at least 5. A ticket run hands
    // off to a NEW message before 900 s, so the visibility only matters
    // after a crash: the message comes back after 90 minutes, and the
    // stuck-run sweep (20 minutes without an update) has failed the run with
    // a reason by then.
    const WORKER_QUEUE_VISIBILITY = cdk.Duration.seconds(6 * 900);
    const WORKER_QUEUE_MAX_RECEIVES = 5;

    // Dead letter queue (shared)
    const dlq = new sqs.Queue(this, "DLQ", {
      queueName: `${prefix}-dlq`,
      retentionPeriod: cdk.Duration.days(14),
      encryption: sqs.QueueEncryption.SQS_MANAGED,
    });
    this.dlq = dlq;

    this.ticketQueue = new sqs.Queue(this, "TicketQueue", {
      queueName: `${prefix}-tickets`,
      visibilityTimeout: WORKER_QUEUE_VISIBILITY,
      encryption: sqs.QueueEncryption.SQS_MANAGED,
      deadLetterQueue: { queue: dlq, maxReceiveCount: WORKER_QUEUE_MAX_RECEIVES },
    });

    // CoderHelm's mail relay (hosted side of hybrid only): its sending
    // subdomain, DNS, configuration set, and bounces to the worker.
    if (cfg.mailRelay) {
      new MailRelay(this, "MailRelay", { cfg, ticketQueue: this.ticketQueue });
    }
    // A self-hosted install counts its own email by kind (Deliveries,
    // common::mail::stats): its configuration set publishes every send,
    // delivery, bounce, complaint and rejection to the default event bus
    // (the email stack), and this rule hands each one, as SES wrote it, to
    // the worker on the ticket queue. Matched by the set's name, so neither
    // stack references the other.
    if (cfg.layout !== "split") {
      new events.Rule(this, "EmailEventsRule", {
        ruleName: `${prefix}-email-events`,
        description: "This install's own SES events, counted by kind for Deliveries",
        eventPattern: {
          source: ["aws.ses"],
          detail: { mail: { tags: { "ses:configuration-set": [`${prefix}-emails`] } } },
        },
        targets: [
          new targets.SqsQueue(this.ticketQueue, {
            message: events.RuleTargetInput.fromEventPath("$.detail"),
          }),
        ],
      });
    }

    this.ciFixQueue = new sqs.Queue(this, "CiFixQueue", {
      queueName: `${prefix}-ci-fix`,
      visibilityTimeout: WORKER_QUEUE_VISIBILITY,
      encryption: sqs.QueueEncryption.SQS_MANAGED,
      deadLetterQueue: { queue: dlq, maxReceiveCount: WORKER_QUEUE_MAX_RECEIVES },
    });

    this.feedbackQueue = new sqs.Queue(this, "FeedbackQueue", {
      queueName: `${prefix}-feedback`,
      visibilityTimeout: WORKER_QUEUE_VISIBILITY,
      encryption: sqs.QueueEncryption.SQS_MANAGED,
      deadLetterQueue: { queue: dlq, maxReceiveCount: WORKER_QUEUE_MAX_RECEIVES },
    });

    // Outbound webhooks: events the work emits (`webhook_emit`) and the
    // delayed retries of their deliveries (`webhook_send`). Its own queue so
    // a delivery never waits behind long runs on the tickets queue.
    this.webhookQueue = new sqs.Queue(this, "WebhookQueue", {
      queueName: `${prefix}-webhooks`,
      visibilityTimeout: WORKER_QUEUE_VISIBILITY,
      encryption: sqs.QueueEncryption.SQS_MANAGED,
      deadLetterQueue: { queue: dlq, maxReceiveCount: WORKER_QUEUE_MAX_RECEIVES },
    });

    // Review-reminder sweep: every 20 min, drop a constant message on the ticket
    // queue; the worker's ReviewReminder handler scans repos with reminders
    // configured and nudges their Teams webhook about PRs still awaiting review.
    // Defined here (same stack as the queue) to avoid a worker↔api dependency
    // cycle; the SqsQueue target auto-grants send permission.
    new events.Rule(this, "ReviewReminderSchedule", {
      ruleName: `${prefix}-review-reminder`,
      schedule: events.Schedule.rate(cdk.Duration.minutes(20)),
      targets: [
        new targets.SqsQueue(this.ticketQueue, {
          message: events.RuleTargetInput.fromObject({
            type: "review_reminder",
          }),
        }),
      ],
    });

    // Plugins: one-off schedules (publish an approved draft at its time,
    // read results back) and recurring schedule triggers live in one
    // EventBridge Scheduler group and send to the ticket queue with a role
    // that may only do that. The gateway and worker create and delete them.
    new scheduler.CfnScheduleGroup(this, "PluginScheduleGroup", {
      name: `${prefix}-plugins`,
    });
    const pluginSchedulerRole = new iam.Role(this, "PluginSchedulerRole", {
      roleName: `${prefix}-plugin-scheduler`,
      assumedBy: new iam.ServicePrincipal("scheduler.amazonaws.com", {
        conditions: { StringEquals: { "aws:SourceAccount": this.account } },
      }),
      description: "Lets plugin schedules send their message to the ticket queue",
    });
    this.ticketQueue.grantSendMessages(pluginSchedulerRole);

    // Plugin sources: every 15 min, poll the sources no webhook covers
    // (public repositories, and installation ones as a backstop). Does
    // nothing for teams whose plugins flag is off.
    new events.Rule(this, "PluginSweepSchedule", {
      ruleName: `${prefix}-plugin-sweep`,
      description: "Poll plugin sources for new versions",
      schedule: events.Schedule.rate(cdk.Duration.minutes(15)),
      targets: [
        new targets.SqsQueue(this.ticketQueue, {
          message: events.RuleTargetInput.fromObject({
            type: "plugin_sweep",
          }),
        }),
      ],
    });

    // Stuck-review sweep (permanent): every 15 min, re-run the review of open
    // PRs whose standing CoderHelm review didn't finish (a service error),
    // once per head. Idempotent: a head is re-run at most once a day.
    new events.Rule(this, "ReviewSweepSchedule", {
      ruleName: `${prefix}-review-sweep`,
      description: "Re-run reviews stuck on a review that didn't finish",
      schedule: events.Schedule.rate(cdk.Duration.minutes(15)),
      targets: [
        new targets.SqsQueue(this.ticketQueue, {
          message: events.RuleTargetInput.fromObject({
            type: "review_sweep",
          }),
        }),
      ],
    });

    // Self-heal (permanent): every 15 min, runs left failed on an error
    // CoderHelm now gets past by itself (transient, or a state it repairs)
    // resume from their checkpoint, at most once per run per deploy. The
    // worker also runs it once on the first start of each new release.
    new events.Rule(this, "SelfHealSweepSchedule", {
      ruleName: `${prefix}-self-heal-sweep`,
      description: "Resume failed runs whose error CoderHelm now gets past by itself",
      schedule: events.Schedule.rate(cdk.Duration.minutes(15)),
      targets: [
        new targets.SqsQueue(this.ticketQueue, {
          message: events.RuleTargetInput.fromObject({
            type: "self_heal_sweep",
          }),
        }),
      ],
    });

    // The month's turn: the token limit's counters start again at 00:00 UTC
    // on the 1st, and runs paused on the limit (or waiting for room) go on
    // then, not at the next 15-minute tick. Sent at 00:00 and again at 00:01
    // in case the first lands before the new month's counters are read.
    new events.Rule(this, "TokenMonthTurnSchedule", {
      ruleName: `${prefix}-token-month-turn`,
      description: "Resume runs paused on the token limit when the month turns",
      schedule: events.Schedule.cron({ minute: "0,1", hour: "0", day: "1" }),
      targets: [
        new targets.SqsQueue(this.ticketQueue, {
          message: events.RuleTargetInput.fromObject({
            type: "self_heal_sweep",
          }),
        }),
      ],
    });

    // Paused agent work: every 5 min, send again the work kept while a
    // team's agents were paused once the pause has ended (an until-time
    // passing needs nobody to click anything). Does nothing when no team is
    // paused.
    new events.Rule(this, "AgentResumeSweepSchedule", {
      ruleName: `${prefix}-agent-resume-sweep`,
      description: "Resume agent work kept while a team's agents were paused",
      schedule: events.Schedule.rate(cdk.Duration.minutes(5)),
      targets: [
        new targets.SqsQueue(this.ticketQueue, {
          message: events.RuleTargetInput.fromObject({
            type: "agent_resume_sweep",
          }),
        }),
      ],
    });

    // Self-hosted support: tickets that didn't reach CoderHelm yet are sent
    // again, and support's answers come back (the worker does nothing on the
    // hosted deployment).
    new events.Rule(this, "SupportSyncSchedule", {
      ruleName: `${prefix}-support-sync`,
      description: "Send support tickets to CoderHelm and bring its answers back",
      schedule: events.Schedule.rate(cdk.Duration.minutes(5)),
      targets: [
        new targets.SqsQueue(this.ticketQueue, {
          message: events.RuleTargetInput.fromObject({
            type: "support_sync",
          }),
        }),
      ],
    });

    // Weekly summary email: Mondays 13:00 UTC, one constant message on the
    // ticket queue; the worker sends each team's summary to members who have
    // it on. Ships disabled (see flags.ts) until a test email is approved.
    new events.Rule(this, "WeeklySummarySchedule", {
      ruleName: `${prefix}-weekly-summary`,
      description: "Weekly summary email (Mondays 13:00 UTC)",
      // Always there on a self-hosted install: the worker sends nothing
      // until an install admin turns the summary on (Settings, Emails).
      enabled: weeklySummaryScheduled(cfg),
      schedule: events.Schedule.cron({ minute: "0", hour: "13", weekDay: "MON" }),
      targets: [
        new targets.SqsQueue(this.ticketQueue, {
          message: events.RuleTargetInput.fromObject({
            type: "weekly_summary",
          }),
        }),
      ],
    });

    // Automatic fix PRs for new log findings: hourly. The worker only acts
    // for teams that turned automatic fixes on (off by default), and applies
    // their severity floor, log groups, quiet hours and daily cap.
    new events.Rule(this, "LogAutofixSchedule", {
      ruleName: `${prefix}-log-autofix`,
      description: "Start fix PRs for new log findings where a team turned it on",
      schedule: events.Schedule.rate(cdk.Duration.hours(1)),
      targets: [
        new targets.SqsQueue(this.ticketQueue, {
          message: events.RuleTargetInput.fromObject({
            type: "log_autofix",
          }),
        }),
      ],
    });

    // AWS permissions: daily 14:00 UTC, check every connected account's
    // read-only role against the permissions this release uses, so the AWS
    // page is current and each team hears once when a release needs an
    // update. Read-only in the teams' accounts; does nothing without
    // connected accounts.
    new events.Rule(this, "AwsPermissionsSchedule", {
      ruleName: `${prefix}-aws-permissions`,
      description: "Check connected AWS accounts against this release's read-only permissions (daily)",
      schedule: events.Schedule.cron({ minute: "0", hour: "14" }),
      targets: [
        new targets.SqsQueue(this.ticketQueue, {
          message: events.RuleTargetInput.fromObject({
            type: "aws_permissions_sweep",
          }),
        }),
      ],
    });

    // Usage reconciliation: daily 06:00 UTC, compares the previous day's
    // recorded model usage with Anthropic's usage/cost report. The worker
    // does nothing unless the coderhelm/<stage>/anthropic-admin-keys secret
    // exists, so this is safe to run before that secret is added.
    new events.Rule(this, "UsageReconcileSchedule", {
      ruleName: `${prefix}-usage-reconcile`,
      description: "Compare recorded model usage with Anthropic's report (daily)",
      schedule: events.Schedule.cron({ minute: "0", hour: "6" }),
      targets: [
        new targets.SqsQueue(this.ticketQueue, {
          message: events.RuleTargetInput.fromObject({
            type: "usage_reconcile",
          }),
        }),
      ],
    });

    // Knowledge sources: every 15 min, queue a sync for each connected
    // source whose next scheduled sync is due (hourly without webhooks,
    // every 6 hours as a backstop with them). Does nothing without sources.
    new events.Rule(this, "KnowledgeSyncSchedule", {
      ruleName: `${prefix}-knowledge-sync`,
      description: "Queue scheduled syncs of knowledge sources that are due",
      schedule: events.Schedule.rate(cdk.Duration.minutes(15)),
      targets: [
        new targets.SqsQueue(this.ticketQueue, {
          message: events.RuleTargetInput.fromObject({
            type: "knowledge_sync_sweep",
          }),
        }),
      ],
    });

    // DLQ cleanup: daily 07:00 UTC. The worker archives to S3, then deletes,
    // DLQ messages it can't parse (an unknown type, not JSON) once they are
    // 7 days old (common::dlq::CLEANUP_AFTER_DAYS), before the DLQ's 14-day
    // retention drops them with no record. Messages it can read are never
    // touched.
    new events.Rule(this, "DlqCleanupSchedule", {
      ruleName: `${prefix}-dlq-cleanup`,
      description: "Archive and delete DLQ messages the worker can't parse (daily)",
      schedule: events.Schedule.cron({ minute: "0", hour: "7" }),
      targets: [
        new targets.SqsQueue(this.ticketQueue, {
          message: events.RuleTargetInput.fromObject({
            type: "dlq_cleanup",
          }),
        }),
      ],
    });

    // The daily billing sweep (common::billing::sweep): reconciles stale and
    // unpaid teams and runs the time-based steps Stripe sends no event for.
    // On a self-hosted install the worker finds no Stripe config and stops.
    new events.Rule(this, "BillingSweepSchedule", {
      ruleName: `${prefix}-billing-sweep`,
      description: "Billing: reconcile teams and run day-based steps (daily)",
      schedule: events.Schedule.cron({ minute: "0", hour: "6" }),
      targets: [
        new targets.SqsQueue(this.ticketQueue, {
          message: events.RuleTargetInput.fromObject({
            type: "billing_sweep",
          }),
        }),
      ],
    });

    // --- Secrets ---

    const secrets = secretsmanager.Secret.fromSecretNameV2(
      this,
      "Secrets",
      `${props.cfg.secretName}`
    );

    // --- Gateway Lambda (Rust) ---

    const gatewayLogGroup = new logs.LogGroup(this, "GatewayLogGroup", {
      logGroupName: `/aws/lambda/${prefix}-gateway`,
      retention: logs.RetentionDays.ONE_MONTH,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    this.gatewayFunction = new lambda.Function(this, "Gateway", {
      functionName: `${prefix}-gateway`,
      runtime: lambda.Runtime.PROVIDED_AL2023,
      architecture: lambda.Architecture.ARM_64,
      handler: "bootstrap",
      code: lambda.Code.fromAsset(gatewayAssetPath),
      // 512 MB: Lambda gives CPU in proportion to memory, so the gateway's
      // start-up and its request work both run on twice the share.
      memorySize: 512,
      timeout: cdk.Duration.seconds(30),
      logGroup: gatewayLogGroup,
      environment: {
        STAGE: props.stage,
        TABLE_NAME: props.table.tableName,
        TEAMS_TABLE_NAME: `${props.cfg.prefix}-teams`,
        RUNS_TABLE_NAME: `${props.cfg.prefix}-runs`,
        ANALYTICS_TABLE_NAME: `${props.cfg.prefix}-analytics`,
        EVENTS_TABLE_NAME: props.eventsTable.tableName,
        USERS_TABLE_NAME: props.usersTable.tableName,
        JIRA_TOKENS_TABLE_NAME: props.jiraTokensTable.tableName,
        JIRA_EVENTS_TABLE_NAME: `${props.cfg.prefix}-jira-events`,
        PLANS_TABLE_NAME: props.plansTable.tableName,
        JIRA_CONFIG_TABLE_NAME: props.jiraConfigTable.tableName,
        REPOS_TABLE_NAME: props.reposTable.tableName,
        SETTINGS_TABLE_NAME: props.settingsTable.tableName,
        SECRETS_KEY_ID: props.secretsKey.keyId,
        AWS_INSIGHTS_TABLE_NAME: props.awsInsightsTable.tableName,
        TESTS_TABLE_NAME: props.testsTable.tableName,
        MCP_CONFIGS_TABLE_NAME: props.mcpConfigsTable.tableName,
        INFRA_TABLE_NAME: props.infraTable.tableName,
        BILLING_TABLE_NAME: props.billingTable.tableName,
        BANNERS_TABLE_NAME: props.bannersTable.tableName,
        BUCKET_NAME: props.bucket.bucketName,
        WAITLIST_TABLE_NAME: props.waitlistTable.tableName,
        TICKET_QUEUE_URL: this.ticketQueue.queueUrl,
        TICKET_QUEUE_ARN: this.ticketQueue.queueArn,
        PLUGIN_SCHEDULE_GROUP: `${prefix}-plugins`,
        PLUGIN_SCHEDULER_ROLE_ARN: pluginSchedulerRole.roleArn,
        CI_FIX_QUEUE_URL: this.ciFixQueue.queueUrl,
        FEEDBACK_QUEUE_URL: this.feedbackQueue.queueUrl,
        WEBHOOK_QUEUE_URL: this.webhookQueue.queueUrl,
        DLQ_URL: dlq.queueUrl,
        SECRETS_NAME: `${props.cfg.secretName}`,
        SES_FROM_ADDRESS: cfg.email.from,
        // Where new support tickets and customer replies are emailed.
        SUPPORT_INBOX: cfg.email.supportInbox,
        SES_TEMPLATE_PREFIX: `${props.cfg.prefix}`,
        MODEL_ID: cfg.models.light,
        COGNITO_USER_POOL_ID: userPool.userPoolId,
        COGNITO_CLIENT_ID: userPoolClient.userPoolClientId,
        COGNITO_DOMAIN: userPoolDomain.domainName,
        // Who sends Cognito's sign-up codes and password resets (Setup's
        // email_cognito check): Cognito's own sender is capped at ~50 a day.
        COGNITO_EMAIL_SENDER: cfg.email.cognitoUsesSes ? "ses" : "cognito_default",
        RUST_LOG: "info",
        TRACES_TABLE_NAME: `${props.cfg.prefix}-traces`,
        ...serviceEnvironment(cfg, this.account),
      },
    });
    // A self-hosted install reads its own AWS account with this role, whose
    // read-only permissions arrive with each version update (own-account-read.ts).
    if (cfg.layout === "single-origin") grantOwnAccountRead(this, "GatewayOwnAccountRead", this.gatewayFunction);
    for (const st of [...modelPolicyStatements(cfg, this), publicUrlReadStatement(cfg, this), updaterInvokeStatement(cfg, this), relaySendStatement(cfg, this.account)]) {
      if (st) this.gatewayFunction.addToRolePolicy(st);
    }
    // A self-hosted install's GitHub App manifest landing (routes/setup.rs,
    // docs/self-host/setup-checks.md): stores the new app's keys in this
    // install's secret.
    for (const [k, v] of Object.entries(setupEnvironment(cfg))) this.gatewayFunction.addEnvironment(k, v);
    for (const st of setupStatements(cfg, this)) this.gatewayFunction.addToRolePolicy(st);

    // Permissions
    props.table.grantReadWriteData(this.gatewayFunction);

    // Decoupled tables — use fromTableName to avoid cross-stack exports
    const teamsTable = dynamodb.TableV2.fromTableName(this, "TeamsTableRef", `${props.cfg.prefix}-teams`);
    const runsTable = dynamodb.TableV2.fromTableName(this, "RunsTableRef", `${props.cfg.prefix}-runs`);
    const analyticsTable = dynamodb.TableV2.fromTableName(this, "AnalyticsTableRef", `${props.cfg.prefix}-analytics`);
    const jiraEventsTable = dynamodb.TableV2.fromTableName(this, "JiraEventsTableRef", `${props.cfg.prefix}-jira-events`);
    const tracesTable = dynamodb.TableV2.fromTableName(this, "TracesTableRef", `${props.cfg.prefix}-traces`);
    teamsTable.grantReadWriteData(this.gatewayFunction);
    // fromTableName doesn't know about GSIs, so grant index access explicitly
    this.gatewayFunction.addToRolePolicy(
      new iam.PolicyStatement({
        actions: ["dynamodb:Query"],
        resources: [`arn:aws:dynamodb:${this.region}:${this.account}:table/${props.cfg.prefix}-teams/index/*`],
      })
    );
    runsTable.grantReadWriteData(this.gatewayFunction);
    this.gatewayFunction.addToRolePolicy(
      new iam.PolicyStatement({
        actions: ["dynamodb:Query"],
        resources: [`arn:aws:dynamodb:${this.region}:${this.account}:table/${props.cfg.prefix}-runs/index/*`],
      })
    );
    // Write: plan chat counts its model calls in the team's usage counters
    // (read-only before, so those writes silently failed).
    analyticsTable.grantReadWriteData(this.gatewayFunction);
    jiraEventsTable.grantReadWriteData(this.gatewayFunction);
    tracesTable.grantReadData(this.gatewayFunction);

    props.eventsTable.grantReadWriteData(this.gatewayFunction);
    props.usersTable.grantReadWriteData(this.gatewayFunction);
    props.jiraTokensTable.grantReadWriteData(this.gatewayFunction);
    props.plansTable.grantReadWriteData(this.gatewayFunction);
    props.jiraConfigTable.grantReadWriteData(this.gatewayFunction);
    props.reposTable.grantReadWriteData(this.gatewayFunction);
    props.settingsTable.grantReadWriteData(this.gatewayFunction);
    props.secretsKey.grantEncryptDecrypt(this.gatewayFunction);
    props.awsInsightsTable.grantReadWriteData(this.gatewayFunction);
    props.testsTable.grantReadWriteData(this.gatewayFunction);
    props.infraTable.grantReadWriteData(this.gatewayFunction);
    props.billingTable.grantReadWriteData(this.gatewayFunction);
    props.bannersTable.grantReadData(this.gatewayFunction);
    props.mcpConfigsTable.grantReadWriteData(this.gatewayFunction);
    props.waitlistTable.grantReadWriteData(this.gatewayFunction);
    props.bucket.grantReadWrite(this.gatewayFunction);
    this.ticketQueue.grantSendMessages(this.gatewayFunction);
    // Plugin schedules: create and delete in the plugins group only, and
    // hand them the scheduler role.
    this.gatewayFunction.addToRolePolicy(
      new iam.PolicyStatement({
        actions: ["scheduler:CreateSchedule", "scheduler:DeleteSchedule", "scheduler:GetSchedule"],
        resources: [
          `arn:aws:scheduler:${this.region}:${this.account}:schedule/${prefix}-plugins/*`,
        ],
      })
    );
    this.gatewayFunction.addToRolePolicy(
      new iam.PolicyStatement({
        actions: ["iam:PassRole"],
        conditions: { StringEquals: { "iam:PassedToService": "scheduler.amazonaws.com" } },
        resources: [pluginSchedulerRole.roleArn],
      })
    );
    this.ciFixQueue.grantSendMessages(this.gatewayFunction);
    this.feedbackQueue.grantSendMessages(this.gatewayFunction);
    this.webhookQueue.grantSendMessages(this.gatewayFunction);
    dlq.grantConsumeMessages(this.gatewayFunction);
    this.gatewayFunction.addToRolePolicy(
      new iam.PolicyStatement({
        actions: ["sqs:PurgeQueue"],
        resources: [dlq.queueArn],
      }),
    );
    secrets.grantRead(this.gatewayFunction);

    // STS AssumeRole — gateway validates customer IAM roles on AWS connection
    // setup and runs data-source lookups a person tries. Only CoderHelm's own
    // read-only roles: the log reader and the data-source role.
    this.gatewayFunction.addToRolePolicy(
      new iam.PolicyStatement({
        actions: ["sts:AssumeRole"],
        resources: ["arn:aws:iam::*:role/CoderHelmLogReader", "arn:aws:iam::*:role/CoderhelmReadOnly*"],
        // Always with the team's private ID, so a role ARN someone else
        // types can't make CoderHelm read their account for them.
        conditions: { Null: { "sts:ExternalId": "false" } },
      })
    );
    // Except connecting's one check that a team's role refuses CoderHelm
    // without the private ID (common::live::aws::opens_without_private_id):
    // that try has none, under its own session name, and keeps nothing.
    this.gatewayFunction.addToRolePolicy(
      new iam.PolicyStatement({
        sid: "CheckRoleNeedsPrivateId",
        actions: ["sts:AssumeRole"],
        resources: ["arn:aws:iam::*:role/CoderhelmReadOnly*"],
        conditions: { Null: { "sts:ExternalId": "true" }, StringEquals: { "sts:RoleSessionName": "coderhelm-check" } },
      })
    );
    // On a hardened install the boundary lets only the gateway's and the
    // worker's roles take on these two roles in the install's own account
    // (infra/lib/access.ts, ReadRolesHereOnlyGatewayAndWorker): this tag
    // says which they are.
    cdk.Tags.of(this.gatewayFunction.role!).add(RUNTIME_ROLE_TAG, "gateway");

    // Bedrock: Titan embeddings only (memory pages, metered in
    // common::embed). Plan chat calls Anthropic directly with the team's key.
    this.gatewayFunction.addToRolePolicy(
      new iam.PolicyStatement({
        actions: ["bedrock:InvokeModel"],
        resources: [`arn:aws:bedrock:*::foundation-model/amazon.titan-embed-text-v2:0`],
      })
    );

    // The setup checklist (Settings, then Setup): the sender identity's
    // verification and DKIM, and whether the account left the SES sandbox.
    // Read only; these actions take no resource-level scoping.
    this.gatewayFunction.addToRolePolicy(
      new iam.PolicyStatement({
        actions: ["ses:GetAccount", "ses:GetEmailIdentity"],
        resources: ["*"],
      })
    );

    // Cognito access for auth flows
    this.gatewayFunction.addToRolePolicy(
      new iam.PolicyStatement({
        actions: [
          "cognito-idp:SignUp",
          "cognito-idp:ConfirmSignUp",
          "cognito-idp:InitiateAuth",
          "cognito-idp:RespondToAuthChallenge",
          "cognito-idp:ForgotPassword",
          "cognito-idp:ConfirmForgotPassword",
          "cognito-idp:ChangePassword",
          "cognito-idp:GetUser",
          "cognito-idp:AdminGetUser",
          "cognito-idp:AdminUpdateUserAttributes",
          "cognito-idp:AdminDisableUser",
          "cognito-idp:AdminDeleteUser",
          "cognito-idp:AdminCreateUser",
          "cognito-idp:AdminSetUserMFAPreference",
          "cognito-idp:AssociateSoftwareToken",
          "cognito-idp:VerifySoftwareToken",
          "cognito-idp:DescribeUserPoolClient",
          // Who sends reset codes (EmailConfiguration), shown on the sign-in page.
          "cognito-idp:DescribeUserPool",
        ],
        resources: [userPool.userPoolArn],
      })
    );

    // --- MCP Proxy Lambda (Node.js) ---
    // Spawns MCP server processes via stdio to execute tool calls.
    // Lives here (api-stack) so gateway can invoke it without a cross-stack cycle.

    const mcpProxyLogGroup = new logs.LogGroup(this, "McpProxyLogGroup", {
      logGroupName: `/aws/lambda/${prefix}-mcp-proxy`,
      retention: logs.RetentionDays.ONE_MONTH,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    this.mcpProxyFunction = new lambda.Function(this, "McpProxy", {
      functionName: `${prefix}-mcp-proxy`,
      runtime: lambda.Runtime.NODEJS_22_X,
      architecture: lambda.Architecture.ARM_64,
      handler: "handler.handler",
      // MCP_PROXY_DIR: a prebuilt proxy (release artifact) instead of a local build.
      code: lambda.Code.fromAsset(process.env.MCP_PROXY_DIR ?? repoPath("lambda/mcp-proxy/dist")),
      memorySize: 512,
      timeout: cdk.Duration.minutes(2),
      logGroup: mcpProxyLogGroup,
      environment: {
        BUCKET_NAME: props.bucket.bucketName,
        NODE_ENV: "production",
      },
    });

    props.bucket.grantReadWrite(this.mcpProxyFunction);
    this.mcpProxyFunction.grantInvoke(this.gatewayFunction);
    // The plan chat's skills, agents and data source tools run in the
    // worker, named rather than referenced: the worker stack depends on this
    // one.
    this.gatewayFunction.addEnvironment("WORKER_FUNCTION_NAME", `${prefix}-worker`);
    this.gatewayFunction.addEnvironment(REACH_PREFIX_ENV, `${prefix}-reach-`);
    for (const st of reachStatements(prefix, this, true)) this.gatewayFunction.addToRolePolicy(st);
    this.gatewayFunction.addToRolePolicy(
      new iam.PolicyStatement({
        actions: ["lambda:InvokeFunction"],
        resources: [`arn:aws:lambda:${this.region}:${this.account}:function:${prefix}-worker`],
      })
    );
    this.gatewayFunction.addEnvironment(
      "MCP_PROXY_FUNCTION_NAME",
      this.mcpProxyFunction.functionName
    );

    // --- HTTP API Gateway ---

    // No CORS setting here: with one on, API Gateway drops the gateway's own
    // CORS headers and answers every route with one origin list and one
    // credentials flag. The gateway owns CORS (middleware/cors.rs): the
    // dashboard's origins (CORS_ORIGINS) get credentials, and the public
    // routes the docs install guide calls get `*` without credentials.
    const httpApi = new apigatewayv2.HttpApi(this, "HttpApi", {
      apiName: `${prefix}-api`,
    });
    this.httpApi = httpApi;

    // Stage-level throttling: 1000 req/sec burst, 500 req/sec sustained
    const defaultStage = httpApi.defaultStage?.node.defaultChild as cdk.aws_apigatewayv2.CfnStage;
    if (defaultStage) {
      defaultStage.defaultRouteSettings = {
        throttlingBurstLimit: 1000,
        throttlingRateLimit: 500,
      };
    }

    // One invoke permission for the whole API (its id, any stage, route and
    // method), not one per route: the routes below are many, and a function's
    // resource policy has a size limit.
    const lambdaIntegration = new integrations.HttpLambdaIntegration("GatewayIntegration", this.gatewayFunction, {
      scopePermissionToRoute: false,
    });

    // Cross-origin only in the split layout (single-origin serves the
    // dashboard and the API from one hostname): the dashboard's origins, and
    // every preflight goes to the gateway, which answers it (OPTIONS
    // /{proxy+} in the route table).
    if (cfg.split) {
      this.gatewayFunction.addEnvironment("CORS_ORIGINS", cfg.split.corsOrigins.join(","));
    }

    // --- Who may call each route (Security Hub APIGateway.8) ---
    //
    // Every route comes from services/gateway/api-routes.json, which also
    // says how API Gateway authorizes it; the authorizer function reads the
    // same table. docs/self-host/security.md, "Security Hub", lists the
    // routes that stay public and why.
    //
    // The Lambda authorizer is the gateway's own binary (AUTHORIZER_MODE):
    // it checks a request carries a credential this install issued (a token
    // signed with the install's signing secret, or an API or knowledge key
    // whose hash is on record), or a webhook's signature header is well
    // formed. The gateway still checks everything else, as before.
    const authorizerLogGroup = new logs.LogGroup(this, "AuthorizerLogGroup", {
      logGroupName: `/aws/lambda/${prefix}-authorizer`,
      retention: logs.RetentionDays.ONE_MONTH,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });
    this.authorizerFunction = new lambda.Function(this, "Authorizer", {
      functionName: `${prefix}-authorizer`,
      runtime: lambda.Runtime.PROVIDED_AL2023,
      architecture: lambda.Architecture.ARM_64,
      handler: "bootstrap",
      code: lambda.Code.fromAsset(gatewayAssetPath),
      // As the gateway: CPU comes with memory, and a cold start is on a
      // person's request.
      memorySize: 512,
      timeout: cdk.Duration.seconds(10),
      logGroup: authorizerLogGroup,
      environment: {
        AUTHORIZER_MODE: "true",
        SECRETS_NAME: `${props.cfg.secretName}`,
        SETTINGS_TABLE_NAME: props.settingsTable.tableName,
        RUST_LOG: "info",
      },
    });
    secrets.grantRead(this.authorizerFunction);
    props.secretsKey.grantDecrypt(this.authorizerFunction);
    // API and knowledge keys: the one record each key is checked against.
    props.settingsTable.grant(this.authorizerFunction, "dynamodb:GetItem");

    // No identity source on the credential authorizers: a request may carry
    // a session cookie, a bearer token or a key header, and API Gateway's
    // identity sources must all be present. So API Gateway caches nothing,
    // and the function remembers keys it found for a minute itself.
    const lambdaAuthorizer = (id: string, name: string, identitySource: string[]) =>
      new authorizers.HttpLambdaAuthorizer(id, this.authorizerFunction, {
        authorizerName: `${prefix}-${name}`,
        identitySource,
        resultsCacheTtl: cdk.Duration.seconds(0),
        responseTypes: [authorizers.HttpLambdaResponseType.SIMPLE],
      });
    const credential = lambdaAuthorizer("CredentialAuthorizer", "credential", []);
    // A webhook's signature header is its identity source: API Gateway
    // answers 401 without it, before the function runs.
    const signatureAuthorizers = new Map<string, authorizers.HttpLambdaAuthorizer>();
    const signatureAuthorizer = (header: string) => {
      let a = signatureAuthorizers.get(header);
      if (!a) {
        const name = header.toLowerCase().replace(/[^a-z0-9]+/g, "-");
        a = lambdaAuthorizer(`SignatureAuthorizer-${name}`, `signature-${name}`, [`$request.header.${header}`]);
        signatureAuthorizers.set(header, a);
      }
      return a;
    };
    // CI's calls: GitHub Actions OIDC tokens, checked by API Gateway itself
    // (issuer, audience, expiry and GitHub's signing keys) before the gateway
    // checks the repository and the team.
    const githubOidc = new authorizers.HttpJwtAuthorizer("GithubOidcAuthorizer", GITHUB_OIDC_ISSUER, {
      authorizerName: `${prefix}-github-oidc`,
      jwtAudience: [GITHUB_OIDC_AUDIENCE],
    });
    const authorizerFor = (r: ApiRoute): apigatewayv2.IHttpRouteAuthorizer => {
      switch (r.auth) {
        case "credential":
        case "credential_or_none":
        case "mcp":
          return credential;
        case "signature":
          // The function finds the rule by route, so a route that names no
          // header needs no authorizer (and no permission) of its own.
          return r.header ? signatureAuthorizer(r.header) : credential;
        case "github_oidc":
          return githubOidc;
        case "public":
          return new apigatewayv2.HttpNoneAuthorizer();
      }
    };
    for (const r of apiRoutesFor(cfg)) {
      httpApi.addRoutes({
        path: r.path,
        methods: r.methods.map((m) => apigatewayv2.HttpMethod[m]),
        integration: lambdaIntegration,
        authorizer: authorizerFor(r),
      });
    }

    // The front door's key (lib/edge/front-door.ts). A self-hosted install has
    // the function and nothing else until an AWS admin adds the firewall; the
    // hosted deployment has it once its origin lock is on.
    const originLock = cfg.edge.originLock;
    let frontDoor: FrontDoor | undefined;
    if (!cfg.split || originLock !== "off") {
      frontDoor = new FrontDoor(this, "FrontDoor", cfg);
      useFrontDoor(this.gatewayFunction, cfg, "api");
    }
    if (originLock !== "off") {
      new ssm.StringParameter(this, "OriginMode", {
        parameterName: `${originParameters(cfg.prefix)}mode`,
        stringValue: originLock,
        description: "CoderHelm: what the gateway does with a request that didn't come through CloudFront",
      });
      originKeyHeader(this, cfg);
      this.node.findChild("OriginKey").node.addDependency(frontDoor!);
    }

    // The hosted side of hybrid: Route 53 rights for {name}.<zone> and the
    // fallback page for every unclaimed name (lib/hybrid.ts).
    if (cfg.hybrid) {
      this.hybrid = new Hybrid(this, "Hybrid", { cfg, httpApi, gatewayFunction: this.gatewayFunction, webAclArn: props.firewall?.arnFor(this) });
      // Every 15 min: each {name}.<zone> still points only where CoderHelm
      // put it and still reaches its own install; the worker parks any that
      // don't (common::hybrid::name_check).
      new events.Rule(this, "HybridNameCheckSchedule", {
        ruleName: `${prefix}-hybrid-name-check`,
        description: "Check every CoderHelm address still points only at its own install",
        schedule: events.Schedule.rate(cdk.Duration.minutes(15)),
        targets: [
          new targets.SqsQueue(this.ticketQueue, {
            message: events.RuleTargetInput.fromObject({ type: "hybrid_name_check" }),
          }),
        ],
      });
    }

    // Outputs
    new cdk.CfnOutput(this, "ApiUrl", {
      value: httpApi.apiEndpoint,
    });

    new cdk.CfnOutput(this, "UserPoolId", {
      value: userPool.userPoolId,
    });

    new cdk.CfnOutput(this, "UserPoolClientId", {
      value: userPoolClient.userPoolClientId,
    });

    // Self-hosted installs: the sign-in domain Google's OAuth client needs.
    if (cfg.layout === "single-origin") {
      new cdk.CfnOutput(this, "SignInDomain", { value: userPoolDomain.baseUrl() });
    }

    // --- Custom domain for the API (split layout) ---
    const apiDomainName = cfg.split?.apiDomain;
    if (apiDomainName && cfg.split?.zone) {
      const apiDomain = apiDomainName;

      const hostedZone = route53.HostedZone.fromLookup(this, "Zone", {
        domainName: cfg.split.zone,
      });

      const certificate = new acm.Certificate(this, "ApiCertificate", {
        domainName: apiDomain,
        validation: acm.CertificateValidation.fromDns(hostedZone),
      });

      const customDomain = new apigatewayv2.DomainName(this, "ApiCustomDomain", {
        domainName: apiDomain,
        certificate,
      });

      new apigatewayv2.ApiMapping(this, "ApiMapping", {
        api: httpApi,
        domainName: customDomain,
      });

      // CloudFront in front of the API (lib/edge/api-front.ts). The domain's
      // record is one record either way: moving it, and moving it back, is
      // one change, and API Gateway's own custom domain stays for the way back.
      const front =
        cfg.edge.apiFront === "none"
          ? undefined
          : new ApiFront(this, "ApiFront", { cfg, httpApi, certificate, domainName: apiDomain, webAclArn: props.firewall?.arnFor(this) });
      const live = front && cfg.edge.apiFront === "live";
      new route53.ARecord(this, "ApiAliasRecord", {
        zone: hostedZone,
        recordName: recordNameIn(apiDomain, cfg.split.zone),
        target: route53.RecordTarget.fromAlias(
          live
            ? new route53Targets.CloudFrontTarget(front.distribution)
            : new route53Targets.ApiGatewayv2DomainProperties(
                customDomain.regionalDomainName,
                customDomain.regionalHostedZoneId
              )
        ),
      });
      // Only once the domain points at it may a request be refused for not
      // having come through it.
      if (live && originLock !== "off") {
        originDistributions(this, cfg, "api", [
          front.distribution.distributionId,
          ...(this.hybrid ? [this.hybrid.fallback.distributionId] : []),
        ]);
      }

      new cdk.CfnOutput(this, "ApiCustomDomainUrl", {
        value: `https://${apiDomain}`,
      });
    }
  }
}
