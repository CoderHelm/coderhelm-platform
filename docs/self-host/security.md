---
title: Security model
description: What runs where, who can reach what, and how secrets and credentials are kept.
order: 11
---

## Trust boundaries

- **Everything runs in your AWS account.** CoderHelm the company has no access to it: no cross-account role, no support backdoor, no license check calling home.
- **Your GitHub App.** Created by you, installed by you, with the permissions listed in [The GitHub App](./github-app.md#what-the-app-may-do). Webhooks are verified with its secret before anything runs.
- **Model calls** go from your functions to the Anthropic API with a team's key, or to Bedrock in your account with no key at all.
- **Telemetry is off by default.** When you turn it on, only the `coderhelm-selfhost` command line sends a ping on install, upgrade, health check and uninstall: a random install id, the release, the event, the region, the layout and the provider. No account id, domain, email, repository or IP address is accepted by the receiver. See `installer/lib/commands.mjs` (`telemetryPayload`) and `services/gateway/src/routes/telemetry.rs`.

## Network paths

| From | To | How |
|---|---|---|
| People | CloudFront (your hostname) | HTTPS only, TLS 1.2+ (CloudFront's `TLSv1.2_2025` policy on your own domain), HSTS |
| CloudFront | HTTP API, streaming function URL, dashboard bucket | HTTPS; the bucket is private and only CloudFront can read it; the streaming function URL takes only calls CloudFront signs (origin access control) |
| GitHub, Jira, your own systems (automatic tasks) | `/webhooks/*` | Signed payloads, checked before use |
| Functions | GitHub, Anthropic, Bedrock, the services teams connect | HTTPS from Lambda (no VPC) |
| A private network's function | A search cluster inside a VPC | HTTPS from inside that VPC, only to private addresses on 443 or 9200 ([Private networks](./private-networks.md)) |

## Identity and sessions

- Accounts live in a Cognito user pool in your account, with optional TOTP and passkeys. Sign-up is limited to `admins`, `signup.emails` and `signup.domains`.
- Sessions are `__Host-` cookies (HttpOnly, Secure, SameSite=Strict) signed with the deployment's own key, on your one hostname.
- Install admins (`admins`) must have an email CoderHelm verified itself; a GitHub profile email never counts.

## Secrets and encryption

- GitHub App keys and the session signing key are in one Secrets Manager secret. Only the gateway, streaming and worker roles can read it (and the install helper, which stores the setup key and reads the hybrid registration on delete). CloudFormation creates it with a generated session signing key; the GitHub App keys are written when you create the app, and never printed.
- Team credentials (MCP servers, data sources, chat webhooks) are sealed with a KMS key and bound to their team.
- Tables, the data bucket and queues are encrypted (customer managed KMS keys for tables and the bucket).

## Least privilege

- Each function has its own role with only the tables, queues, keys and actions it uses.
- The build sandbox runs a repository's own build scripts, which are untrusted: its CodeBuild role can only read and write one bucket of short-lived source tarballs and write its logs. No GitHub token, no tables, no KMS.
- Roles in teams' AWS accounts are assumed only by name (`CoderHelmLogReader`, `CoderhelmReadOnly*`) and with an external id. Every read they have is declared in one template, `coderhelm-log-reader.yaml`, as named groups a stack parameter switches on (see [Integrations](./integrations.md#connected-aws-accounts)), and a release reaches a team's role only through the one-click update an AWS admin of that account creates: CoderHelm can't widen a team's role by itself. The one exception is `CoderHelmLogReader` in a one-stack install's own account, which the access stack an AWS admin applied brings up to each release's read-only groups ([The reader update](#the-reader-update)). The WAF log group's one write is `s3:PutObject` for Athena query results, only under the results location the stack names and denied everywhere else; its `kms:Decrypt` is on the named key, only through S3. Roles named `CoderhelmReadOnly` were made by an older setup script; CoderHelm moves data sources off them once the stack's role reads them, and never changes them. When the data is in the install's own account, see the exception in [The permissions boundary](#the-permissions-boundary).
- What else a team lets CoderHelm read in its account (its AWS access page) is one more template, `coderhelm-aws-access.yaml`, and again only an AWS admin of that account applies it: CoderHelm saves the choice and shows the exact policy diff, and never holds IAM write permission. Its managed policies (`CoderHelmAwsAccess-<role>`, `CoderHelmAwsAccessAdded-<role>`, `CoderHelmAwsAccessGuard-<role>`) are read-only by construction, twice: the page refuses any action AWS's service authorization reference doesn't mark as list or read, any action that doesn't start with a read verb, data-plane reads and secret values; and the template's parameters only accept `List`, `Get`, `Describe`, `BatchGet`, `BatchDescribe`, `Search`, `Lookup` and `View` actions, never an S3 one (object reads come only from buckets the team names). The guard policy always denies reading secret values whatever else allows it: Secrets Manager values (but the read-only database user's own `coderhelm-readonly-*`), Systems Manager parameter values (but AWS's public `/aws/service/*`), API Gateway API keys, Windows passwords and user data, registry and STS tokens, Cognito client secrets, AppSync keys, Glue connection passwords, DynamoDB items, Kinesis records and SQS messages. The stack only adds policies; it never changes the role, its trust policy or its other policies, including a hand-made `CoderhelmReadOnly` role a team adopts. What a run reads with it is redacted (fields named like environments, passwords, secrets, tokens, keys or user data) and listed on the run's Activity tab.
- An install made with Launch Stack holds no broad standing rights in your account: see [What an install can do in your account](#what-an-install-can-do-in-your-account).

## What an install can do in your account

This section is about an install made with Launch Stack: one CloudFormation stack, `coderhelm-<name>`, made of nested stacks. [Installs from before](#installs-from-before-native-releases) work differently.

Nothing CoderHelm creates holds AdministratorAccess. There is no build job that installs or updates CoderHelm. CloudFormation runs the stack with the permissions of the person who launches it; updates run through the install's deploy role, a CloudFormation service role (below).

### What Launch Stack creates

The stack you launch (the parent, from the release's `coderhelm.json`) creates:

- the permissions boundary, `coderhelm-<name>-boundary-stack`;
- a private bucket for this release's files, `coderhelm-<name>-release-<account>` (public access blocked, encrypted, tagged for the install). Its bucket policy lets only the install helper write or delete files in it;
- the install's secret, `coderhelm/<name>/secrets`, with a session signing key CloudFormation generates. The GitHub App keys are added later, when you create the app;
- the install helper: one function, `coderhelm-<name>-install-helper`, with its role and its log group. Its code is written inline in `coderhelm.json`, so the signature that covers the template covers it too;
- the parts of CoderHelm (database, storage, API, worker, web and the rest) as nested stacks, each read from the release bucket above;
- a few custom resources the install helper answers (below);
- the deploy role, `coderhelm-<name>-deploy-stack`, that updates apply through, and its own copy of the boundary, `coderhelm-<name>-deploy-boundary-stack`. Every install has it, whatever **AutoUpdate** says (up to v0.8.26 it came only with **AutoUpdate** `on`).

An install's name is lowercase letters and digits only, with no hyphen, so `coderhelm-<name>-*` never also names another install (`prod` and `prod-eu` would overlap).

Every function's log group is a resource of its stack, so deleting the stack removes it.

If the first launch fails, CloudFormation rolls the stack back and deletes what it created. The stack's events name what AWS refused, and so does the install guide when it follows the launch.

### The custom resources

| Resource | What it does |
|---|---|
| ReleaseAssets | Downloads every nested template and code file of this release from `https://coderhelm-public.s3.amazonaws.com/launch/<version>/`, checks each against the sha256 that `coderhelm.json` lists for it, and writes it to the release bucket with that SHA-256 as the upload's checksum. S3 checks it and keeps its own, so a file already there is reused only when S3's checksum says it is that file. A file that doesn't match is refused and the stack fails. On an update it keeps the files of the new and the previous release (a rollback needs them) and deletes the rest. When the stack is deleted it empties the release bucket. |
| SetupKey | Stores the install guide's one-time setup key in the secret, only while no GitHub App is stored there. |
| Allowlist | Puts the first admin, the sign-up domain and the two-factor rule on the sign-in allowlist. It adds entries and never removes them. |
| Domain | With **Hostname** set: asks the updater to request the certificate (see [Your own domain](./domains.md)). |
| Status | With the install guide's progress id and key: reports the phase (and your URL when done) to CoderHelm with the key; nothing in your account is public. Deletes an older release's public progress bucket. On a failed first launch it writes CloudFormation's own reason. |
| HybridLeave | When the stack is deleted: releases the CoderHelm address and links of a [hybrid](./hybrid.md) install. |
| Sweep | When the stack is deleted with **KeepDataOnDelete** `false`: empties the data buckets and deletes the tables. See [Uninstall](./uninstall.md). |
| Final | When the stack is deleted, after every part and after HybridLeave and SetupKey: deletes the certificates the updater requested for this install and their validation records, and every log group the parts declare, by its exact name (Lambda makes one again when a function's last logs arrive after CloudFormation deleted it). With **KeepDataOnDelete** `false`, it also deletes the install's other log groups that are still there, only those tagged `coderhelm:install = coderhelm-<name>`, and the install's secret, without a recovery window. |

Delete work happens only while the root stack itself is being deleted, or while its first launch rolls back. An update that removes or replaces one of these resources never empties or deletes anything. Every step and every AWS error goes to the helper's log group, and the reason goes back to CloudFormation, which shows it in the stack's events.

### The permissions boundary

`coderhelm-<name>-boundary-stack` is the most any CoderHelm role can ever do, whatever its own policy says. Every role CoderHelm creates carries it: the functions, the updater and the install helper. The deploy role carries an identical copy, `coderhelm-<name>-deploy-boundary-stack`: that role is kept when the stack is deleted, and IAM refuses to delete a policy a role still carries, so its copy is kept with it while the boundary every other role carries goes with the stack. Its text is written once, in `infra/lib/access.ts`. It allows only the services CoderHelm uses: Lambda, DynamoDB, S3, SQS, SNS, EventBridge, CloudWatch and its logs, Secrets Manager, KMS, SES, Cognito, CloudFront, API Gateway, CodeBuild, Systems Manager parameters, ACM, Route 53, CloudFormation, and calls to Bedrock models. Even within those, it refuses:

- creating IAM users, access keys, sign-in profiles, groups or identity providers;
- changing DNS: no Route 53 record change, and no hosted zone created or deleted. CoderHelm shows the records for your domain; you add them;
- anything in Organizations, account settings, CloudTrail or GuardDuty;
- any IAM action on a role or policy whose name doesn't start with `coderhelm-<name>-`;
- creating or changing a role without this boundary on it, and removing a boundary from any role;
- changing, invoking or creating a function, changing a stack, writing or deleting in a bucket, reading or changing a secret, or changing a parameter, unless it is the install's own: functions and layers named `coderhelm-<name>-*`, stacks named `coderhelm-<name>...`, buckets named `coderhelm-<name>-*` (and the progress bucket `coderhelm-setup-*`), secrets under `coderhelm/<name>/`, parameters under `/coderhelm-<name>/`. So a role CoderHelm creates can't rewrite another function in the account or update a stack that runs with another role;
- running commands or sessions on instances (Systems Manager Run Command, Session Manager, Automation, associations);
- changing, deleting or retagging the boundary itself or the deploy role's copy, creating any policy under either name, or changing the deploy role;
- changing a stack named `coderhelm-<name>-access` (where an install hardened from the command line keeps its boundary);
- assuming any other role in this account, such as the CDK bootstrap roles, the deploy role, CoderHelm's own roles or yours. Roles in other accounts can still be assumed by name and external id, which is how log reading works.

Within those services the boundary is a ceiling for the whole account, not only the install's resources: apart from the refusals above, a CoderHelm role whose own policy allowed it could act on other resources of those services in this account. Each CoderHelm role's own policy names only the install's resources, so in practice the reach is what the roles' policies grant. Scoping the boundary itself to the install's resources is planned, and ships only after it has been proven on a real install.

One exception covers an install in the same AWS account as the data it reads. There, the AWS connection uses the log reader role (`CoderHelmLogReader`, from CoderHelm's log reader template) and AWS data sources use the read-only role (`CoderhelmReadOnly`, from the data-source setup script). The boundary lets CoderHelm take on exactly these two roles in its own account, and only:

- by their exact names: a role named differently (`CoderhelmReadOnly-2`, another case, a path) stays refused;
- with `sts:AssumeRole`: no other STS action (session tags, source identity, web identity or SAML) on them;
- by the gateway's and the worker's roles, which carry the tag `coderhelm:role` (`gateway` or `worker`). Any other role, CoderHelm's included, is refused. No CoderHelm role but the deploy role can set or remove that tag; a stack update you run with your own permissions can too;
- with the team's external id, which each role's trust policy requires. In the install's own account, anyone who can read the role can also read that id, so what limits these roles is their own permissions: read-only, as CoderHelm's template and setup script create them. `check-access.mjs` fails if either role holds more.

Two limits remain. The log alerts sweep (the log analyzer) is not among these roles, so in a same-account install it can't read logs through `CoderHelmLogReader`. And the log reader can read every log group in the account, CoderHelm's own included.

### The install helper

The helper's role carries the boundary and can only do this (`helperPolicy()` in `infra/lib/native/parent.ts`):

- write its own log group, `/aws/lambda/coderhelm-<name>-install-helper`;
- read, write, list and delete objects in the release bucket;
- list and delete objects in buckets named `coderhelm-<name>-*` (to empty the data buckets on delete);
- delete an older release's progress bucket, `coderhelm-setup-<progress id>`: its policy, its files and the bucket (never write to it or make anything public);
- read and write the install's secret, `coderhelm/<name>/secrets`, and delete it (only on a stack delete with **KeepDataOnDelete** `false`);
- write items to, describe, update and delete the tables named `coderhelm-<name>` and `coderhelm-<name>-*` (the allowlist at launch; the tables on delete), and use the install's table key, named by its ARN, to encrypt and decrypt for them (a policy of its own, `table-key`, made once the Database part is: the helper is made before the key);
- invoke `coderhelm-<name>-updater` (the domain);
- describe the root stack and read its events;
- list log groups, and read the tags of and delete those named `/aws/lambda/coderhelm-<name>-*` or `/aws/codebuild/coderhelm-<name>-*`. The code deletes the exact names the parts declare, and otherwise only those tagged `coderhelm:install = coderhelm-<name>`;
- list and describe certificates in ACM in us-east-1, and delete only those tagged `coderhelm = coderhelm-<name>` (the ones the updater requested): IAM checks the tag;
- nothing in Route 53: CoderHelm never changes your DNS. The uninstall names the records you can remove.

Delete work runs only while the root stack itself is being deleted and follows **KeepDataOnDelete** as the root stack itself has it, both read from CloudFormation in one call, never from what the request says. (It also ignores a request without a CloudFormation-shaped response address; that only filters out mistakes, it proves nothing.)

Besides CloudFormation, only the updater calls it, for one thing: before a change set, copy a release's part templates into the release bucket (`stage`). It downloads that release's `coderhelm.json` itself, checks it against the sha256 from the signed `SHA256SUMS` that the updater passes, and copies only the part templates it lists, each checked like ReleaseAssets does. It trusts the sha256 its caller passes: a caller that may invoke it could stage the part templates of any release CoderHelm published (from the write-once release location, only under that release's own `releases/<version>/stacks/`), which changes nothing that runs.

It answers only CloudFormation's own response address for a custom resource, and it keeps account numbers, ARNs and email addresses out of the progress reports it sends to CoderHelm.

It downloads release files over HTTPS from `coderhelm-public.s3.amazonaws.com/launch/v...` only, and refuses any other address. It can't create or change roles, policies, functions or stacks.

### Updates and the deploy role

An update is a stack update of `coderhelm-<name>` to the next release's `coderhelm.json`, prepared as a change set that includes each part's own change set. Creating a change set changes nothing. The updater creates it only after its release check verified the release's signature and reported the sha256 of `coderhelm.json` from the signed `SHA256SUMS`, and only when the template it downloads matches that sha256. A domain move is made the same way, from a verified template. Once CloudFormation has made the change set, the updater reads back the template CloudFormation itself fetched and compares it with the verified one; if they differ, it deletes the change set and nothing runs. It never proposes an older release as an update, a domain move keeps the running release, and a rollback goes only to a release this install ran before. The release check's report is only a claim until the updater reads that build's own result from CodeBuild: the build it started, of its own release check project, for that version, succeeded and exported the same checksums. Anyone else who can invoke the updater can send a report, but can't make CodeBuild say so. The parent template has no transform (such as `AWS::LanguageExtensions`): CloudFormation keeps a template with a transform already resolved, so what it fetched could never be compared with what was verified, and an update with the current template would keep every old parameter value. The updater refuses a template with a transform. No part template uses one either: CloudFormation would need the deploy role to be allowed each transform, which it isn't, and the release's tests fail when a template uses a transform the deploy role can't create change sets for. See [Updates](./updates.md).

The updater's role may (`nativeUpdates()` in `infra/lib/updates-stack.ts`):

- create a change set on this stack only, only with a template URL like `https://coderhelm-public.s3.amazonaws.com/launch/v*.*.*/coderhelm.json` (release files there are written once and never replaced), and with a service role only if it is `coderhelm-<name>-deploy-stack`;
- describe, list, execute and delete change sets on this stack and its parts, read the template a change set was made from, and describe the stack and its events;
- pass `coderhelm-<name>-deploy-stack`, and only to CloudFormation;
- invoke the install helper, to stage a release's part templates before a change set, and read the staged files in the release bucket (CloudFormation reads the parts' templates with the caller's access while it prepares their change sets).

It can't choose the code: only a published release's template. It does choose the parameter values it passes, which it keeps as they are except for the domain parameters when it moves your domain.

**When it applies.** The stack creates `coderhelm-<name>-deploy-stack`, a CloudFormation service role, and the updater makes every change set with it and executes it through it: when an install admin presses **Update** (or **Roll back**, or moves the domain) in Settings, System, and in the maintenance window only while auto-update is on. **AutoUpdate** (the stack parameter, or the switch in Settings, System) decides only the schedule; the role is the same either way.

**What waits for a person.** The updater reads every change, with its before and after values, in the parent's change set and each part's. It never executes by itself a change set (or a part's) that would replace or remove a table, bucket, key, user pool or secret, or that changes who may do what: an IAM role or policy added or changed, a function permission or URL, a resource policy (a bucket's, queue's, topic's, secret's, key's or table's), or a principal other than an AWS service anywhere in a property. It waits, and Settings, System lists exactly those changes. It applies once an install admin confirms that list there: the confirmation names this prepared update and exactly those changes, so a confirmation of an older list, or of another update, is refused. The gateway passes it on only from an install admin (`PLATFORM_ADMIN_EMAILS`, who is also a team admin), and the history records who confirmed what.

**What CoderHelm never applies.** A change set that changes the deploy role or either boundary: the boundary forbids the role to change those (that is what keeps it from giving itself more), and nothing else in the install may. Executing such a change set in the CloudFormation console doesn't get around it either: the stack's service role is the deploy role, so AWS runs it as that role whoever presses Execute (and its rollback fails the same way). So no update changes them: the parent template carries them exactly as installs have them, every update keeps the install's own copies, and the updater checks every IAM call a prepared update needs, and the EC2 and log calls CloudFormation makes for a private network's security group, function and log group, against the deploy role before it runs. When the deploy role is behind (its access stack is at an older release than the one running), such an update never starts: it says to apply the access stack update first, and Settings, System, Permissions shows it as needed. Newer documents for them ship in each release's signed `access.json`, which someone with administrator rights applies with their own permissions as the stack `coderhelm-<name>-access`: created once, then updated in place with each newer release's `access.json`, never deleted and made again (Settings, System, Permissions; [Updates](./updates.md#permissions)). CoderHelm asks for it only when what is new matters to something the install uses: a read that only one switch of the AWS card uses counts only while that switch is on. Its writer function and role are named `CoderHelmAccess-<name>`, outside the install's names, so no CoderHelm role can invoke, pass or change them, and no CoderHelm role may create, change or delete that stack (`TheAccessStackStays`). Letting CoderHelm apply these would need a role that can rewrite the deploy role's boundary, which is a role that can give itself anything: so there is none.

### The reader update

Every read of a team's data in the install's own account is made as the team's `CoderHelmLogReader` role there, and the install's own roles may never change IAM. So the same access stack carries one more function, `CoderHelmReader-<name>` (lambda/native-reader), which brings each release's read-only permissions to that role with no step of anyone's:

- it runs when the install's stack finishes an update (CloudFormation's stack status event: a version update or a switch of the AWS card), once a day, and when an admin creates or updates the access stack;
- when the role `CoderHelmLogReader` exists in the account, it creates or updates one stack, `CoderHelmLogReaderUpdate-release`, from the running release's published update template (`https://coderhelm-public.s3.amazonaws.com/launch/<version>/coderhelm-log-reader-update.yaml`), the same template every **Update in AWS** link opens;
- with read-only groups only: the three switches of the AWS card as the install's stack has them, the databases an admin already chose, and every other parameter empty or off. It never names a knowledge base, a bucket, WAF logs or a warehouse, never copies into Bedrock and never turns on database maintenance; a team's choices there stay on its own update stacks;
- the databases: each one an AWS admin made CoderHelm's read-only database user for with the setup script, which keeps that user's password in a secret named `coderhelm-readonly-<cluster>`. It reads only those secrets' names (`secretsmanager:ListSecrets`), never a value, and names those clusters in `DatabaseClusters`, so a data source in this account can query its database through this role, whose permissions nobody is asked to update;
- its role may create and update only that stack, and only from a release's update template (`cloudformation:TemplateUrl`); it may write only that role's inline policies, and only through CloudFormation (`aws:CalledVia`); its other calls are reads (the install's stack, the role, a template's parameters) and its own log;
- like the writer it is named outside the install's names, so no CoderHelm role can invoke, pass or change it, and it never reads the event it is sent;
- deleting the access stack leaves `CoderHelmLogReaderUpdate-release` in place.

An access stack made before the reader update asks for it once (Settings, System, Permissions: "adds the reader update"), and one still running an older release's reader update (its code or its permissions) asks to be updated to this release's. No update of the install brings either by itself: the access stack holds the install's own permissions, which no CoderHelm role may change, so the card always names what is missing and the template an AWS admin updates it with. An install from the CLI has none, so its own account's role is updated like any other account's.

- Only CloudFormation can assume it, only for this account (`aws:SourceAccount`) and only for this stack and its parts (`aws:SourceArn`).
- It carries the boundary (its own copy, kept with it).
- Its policy is the deploy policy from `infra/lib/access.ts`, plus every CloudFormation action on the parent stack and its parts, reading the release bucket, reading and updating (never deleting) the install's secret, and the install guide's progress bucket. `infra/test/fixtures/native-sim.json` holds AWS's IAM policy simulator verdict on every call CloudFormation makes through it. The deploy policy lets it:
  - create and change roles named `coderhelm-<name>-*`, and only with the boundary on them. It can pass only those roles;
  - create and change functions, tables, buckets, queues, topics, log groups, rules, schedules, alarms, build projects, parameters, email settings and key aliases whose names start with `coderhelm-<name>`. Every one of CoderHelm's resources is named that way, and a test checks it;
  - create KMS keys, user pools, CloudFront distributions and certificates. AWS names these by id, not by name, so it can change them only while they carry the tag `coderhelm:install = coderhelm-<name>`. It can never delete or disable a KMS key;
  - create CloudFront functions and SES email templates by any name, because AWS checks those two calls against no resource at all. Every later change to a function is limited to names that start with `coderhelm-<name>`.
- It can't create IAM users or keys, give a role more than the boundary allows, use the CDK bootstrap, or touch CloudTrail, GuardDuty, Organizations or your other resources by name.

So whoever controls the updater can move the install only to a template CoderHelm published, and can use the role only through CloudFormation.

**A known limit.** CloudFormation keeps using a stack's service role for later operations once a stack was updated through it, and a role can't delete itself. So the deploy role is kept when you delete the stack. `coderhelm-selfhost leftovers` lists it after the stack is gone, and `--delete` removes it. Its own copy of the boundary, `coderhelm-<name>-deploy-boundary-stack`, stays with it (IAM refuses to delete a policy a role still carries), and the leftover check lists both, only once this region's stack is gone and only when the kept role trusts that stack. Because later operations run through the role, they are limited to what it may do: it may not schedule a KMS key for deletion, change or delete either boundary, or change its own policy or boundary. So once an update ran through it, deleting the stack stops at the boundary (`DELETE_FAILED` on `Boundary`): delete with a role of your own, `aws cloudformation delete-stack --role-arn <a role of yours>`, or delete again in the console keeping `Boundary`, and remove it afterwards with `leftovers --delete`. So a release that changes the boundary or that role's policy waits for an admin, and so does the first update of an install with auto-update on to a release that gives the role its own copy (v0.8.6), and a delete needs `--role-arn <a role of yours>` as above. Anyone who may update this stack in CloudFormation can use the role this way too, without needing to pass it: keep CloudFormation write access on `coderhelm-<name>` to the people who administer the account. On a stack from up to v0.8.26 whose **AutoUpdate** was turned on and then off again, the kept role and its copy of the boundary (`coderhelm-<name>-deploy-stack`, then `coderhelm-<name>-deploy-boundary-stack`) must be deleted in IAM before the next update, or it fails because they already exist.

Who can still act within the boundary:

- someone who can change CoderHelm's functions or its IAM roles. That already takes administrator rights in your account.
- a release that passed every check in [How updates are kept safe](./updates-security.md). A malicious release could change any CoderHelm resource. It could also change the few things the deploy policy can't scope by name or tag in this region: CloudFront origin access controls and response header policies, API Gateway HTTP APIs, and SES email identities. It could add CoderHelm's tag to one of your KMS keys, user pools, distributions or certificates and then change it. It could not create an admin role or an IAM user, touch IAM outside `coderhelm-<name>-*`, or switch off CloudTrail or GuardDuty. Such a release runs only when an install admin presses Update or auto-update is on, and one that changes any permission waits for an admin to confirm it.

### How a release is verified

You check one file, `coderhelm.json`, against the release's signed `SHA256SUMS` (the commands are in [Verify a release before launching](./updates-security.md#verify-a-release-before-launching)). That file pins the sha256 of every other file of the release: each nested template and each code bundle. The ReleaseAssets resource checks every file against those sha256s before it writes it to your release bucket, and the nested stacks and functions read only from that bucket. So the signature covers everything the install runs, and rollbacks read your own copies, not CoderHelm's.

### Uninstalling

Uninstalling is **Delete stack** in CloudFormation, with the permissions of the person who deletes it (or the deploy role, if the stack was ever updated through it). **KeepDataOnDelete** decides about the data. See [Uninstall](./uninstall.md).

### Check it yourself

From a machine with read access to the account (IAM, CloudFormation, CodeBuild, SSM):

```sh
AWS_PROFILE=<profile> node selfhost/check-access.mjs --stage <name> --region <region>
```

It only reads, and uses IAM's policy simulator, which starts nothing. For an install made with Launch Stack it prints a PASS/FAIL table covering these checks:

- the install is one CloudFormation stack, with the stack parameter **AutoUpdate** on or off;
- every CoderHelm role carries the boundary;
- no role has AdministratorAccess, and no policy allows `*:*`;
- the deploy role's trust names only CloudFormation (a stack from before every install had the role passes with a note), and the simulator refuses it IAM users, roles without the boundary, the boundary itself, other roles, Organizations, CloudTrail and key deletion;
- no CoderHelm stack runs with any role but the deploy role, and none uses the CDK bootstrap roles;
- there is no installer or update build;
- the boundary refuses every role in the account except CoderHelm's two read roles, and those only with `sts:AssumeRole` and only by the gateway's and the worker's roles;
- only the gateway's and the worker's roles carry `coderhelm:role`, and the policy simulator lets those two roles assume the two read roles and no other role in the account;
- when `CoderHelmLogReader` or `CoderhelmReadOnly` exists in the account, its trust needs an external id and names only this account or the install's roles. It also has no managed policy, and nothing that allows `*`, assumes or passes roles, or writes IAM.

To check the policies themselves, run `python3 scripts/deploy-role-sim.py --native` from `infra/` (after `npx tsc`, with credentials for any AWS account). It takes every call CloudFormation makes for the native parts, and a list of what the install helper may and may not do, and checks each with IAM's policy simulator against the deploy role's and the helper's policies under the boundary. It only reads, and writes the verdicts to `infra/test/fixtures/native-sim.json`.

### When a release changes the boundary

The boundary is a resource of the parent stack, so a release that changes it changes it in the stack update, and the change set shows it. Review it like any other change.

### Installs from before native releases

An install made before native releases (with the command line, or the earlier Launch Stack and its install build) is about eleven stacks named `coderhelm-<name>-<part>`. It still deploys the way it always has. Move it to one stack with [`coderhelm-selfhost migrate`](./migrate.md), which keeps every table, bucket, user pool, key and secret.

Until then, `access harden` still moves such an install onto its own boundary and deploy role (in the stack `coderhelm-<name>-access`), so its updates hold deploy rights only while they run. An admin runs it once, with administrator credentials, from a machine with the install's config (`coderhelm-selfhost pull`):

```sh
npx -y github:CoderHelm/coderhelm-platform access harden
```

Run it again if it stops part way. Afterwards `selfhost/check-access.mjs` should pass.

### Rolling back past hardening

A hardened install can roll back only to releases that know the boundary. A release from before hardening would remove the boundary from CoderHelm's roles, which the boundary forbids. **Roll back** refuses such a release, and an automatic rollback after an unhealthy update stops instead of trying. Going back that far needs an admin: deploy the older release with administrator credentials, knowing it puts back the old way of deploying.

### Rolling back and team memory

Each repository's team memory is one file in the data bucket, `<team>/teams/<owner>/<repo>/memory-v2.tar.gz`. Older releases read and write `memory.tar.gz` beside it. CoderHelm moves each one over by itself after the update, checks that every learning is the same, and leaves the older file as it was. If one can't be moved, runs and the Memory page still read it, but it can't be changed and what runs learn isn't kept. CoderHelm tries it again every day.

- **Rolling back within 30 days:** the older release has every learning from before the move, and what you deleted or edited since stays deleted or edited. What was learned since the move waits in the new file.
- **Updating again:** what the older release learned, edited or deleted is taken over into the new file.
- **After 30 days** the older file is deleted, and the bucket keeps that version for another 30 days. An older release then starts with an empty memory. The new file isn't touched, and both are joined when you update again.

To delete a team's memory by hand, delete both files.

## Supply chain

Releases are built by GitHub Actions from a tag on `main` and signed keylessly (Sigstore) with build provenance attestations. The updater's release check, and the command line, check two things. The release's tag must be on `main`, and signed with a CoderHelm maintainer key pinned in the code or attested by CoderHelm's automatic release workflow on `main` for that exact tag and commit. The signature must be made by exactly CoderHelm's release workflow, on that tag and from the commit the tag points to. Anything else is refused, including older releases you never ran. For Launch Stack you check `coderhelm.json` yourself, and the install checks every other file against it ([How a release is verified](#how-a-release-is-verified)). [How updates are kept safe](./updates-security.md) has the details and the commands. You can also deploy from source (`--source`) after reviewing the code.

## Hybrid threat model

This part covers a [hybrid](./hybrid.md) install: one that uses CoderHelm's address, GitHub App or integration apps. A fully private install talks to none of what follows.

### What is worth protecting

- **Your code and repositories.** CoderHelm's GitHub App can read and change code. Its installation tokens are the most valuable thing the hybrid side hands out.
- **Your install's identity**: its id, its registration secret and its relay key. Whoever holds them can act as your install toward CoderHelm.
- **Your provider sign-ins** (Notion, Confluence, Google Drive): what your agents read as knowledge.
- **Your events**: GitHub and Jira payloads, which can contain code, titles and comments.
- **Your address**, `yourname.coderhelm.com`, and CoderHelm's own hosts in the same zone (`app`, `api`, `auth`, `docs`).
- **Sessions on app.coderhelm.com and api.coderhelm.com** of people who also use the hosted service.

### Who might attack

1. Someone who runs their own hybrid install (and so controls its code, its CloudFront and its address).
2. Anyone on the internet, with no account.
3. Someone who controls one `{name}.coderhelm.com` address and the pages it serves.
4. Someone who can see one install's network traffic.

### Attacks and what stops them

| Attack | What stops it |
|---|---|
| Register an install, or act as another one | Anyone may register (10 an hour per address, counted across all of CoderHelm's servers), but a registration does nothing until CoderHelm's challenge is answered from the install's own CloudFront address with that install's secret. Every later call is signed with the install's secret (HMAC-SHA256 over the time, method, path and body, compared in constant time, at most 5 minutes old). Ids have one fixed shape, so no id can be built to collide with another install's keys. |
| Work out an install's keys | Each install's secret and relay key are HMAC-SHA256 of CoderHelm's master key with a fixed label (`install:` or `relay:`) and the install id. The labels differ, so no install's secret can equal another install's relay key, and a key is useless without the master key. |
| Keep working after CoderHelm turns an install off | Every signed call, token request, sign-in and relayed event checks that the install is active. Revoking also removes its name and its GitHub links, and its CloudFront address can't register again. |
| Send a forged GitHub event | The hosted side checks GitHub's own signature (`X-Hub-Signature-256`) before it looks at anything else, and forwards only to the install that installation is linked to. |
| Send a forged or replayed relayed event to an install | The install checks the relay signature (time, delivery id, body, and from `v2` the source and event headers), refuses anything older than 5 minutes, and takes each delivery id once in its own database. If it can't record the delivery id, it refuses the event and the relay tries again. |
| Forge a Jira event through the relay | The install checks the Forge app's own secret, which CoderHelm forwards but doesn't decide. |
| Get events or tokens for someone else's GitHub organization | A link needs a GitHub sign-in that sees that installation of CoderHelm's app (another app's installation never counts), and a press of **Link** on a CoderHelm page that names the install's address and can't be shown inside another page. One installation links to one install, never to one a hosted team already uses. Tokens reach only the repositories the person who linked it can push to, so read access to one repository can't become write access to all. |
| Mint a wider token | The broker asks GitHub for the token with an explicit list of repositories and permissions, never more than the link allows and never more than the app's own permissions. GitHub refuses anything outside that list. Tokens last at most an hour. |
| Take over someone's Notion, Confluence or Google Drive sign-in | The sign-in is finished in a holding place of its own and becomes the install's only when the install redeems the one-time code with its secret and the PKCE verifier (S256), at the return address it registered. Starting sign-ins is limited per address. |
| Send people somewhere else after linking or signing in | Return addresses are compared host by host against the install's own CloudFront address and name (and the docs install guide); anything else goes to the install's settings page. Sign-in returns must be the install's own callback page, over HTTPS, with no port or user name. |
| Make CoderHelm's servers call something inside AWS | CoderHelm calls an install only at the CloudFront address it proved at registration, which never changes afterwards, and, for email links, at the install's own domain: that name must resolve only to public addresses (no private, loopback, link-local, metadata or unique-local ones) and the connection goes to the address checked. Those calls never follow a redirect and read at most 16 KB of the answer. CloudFront's own names can't be pointed at other addresses. |
| Claim a reserved or misleading name | Names are lowercase letters, digits and single hyphens (so no punycode, other alphabets or trailing dots), 3 to 40 characters. CoderHelm's own hosts and a blocklist are refused, and so is any name that reads as CoderHelm's own: `coderhelm` anywhere, digits standing in for letters included, or a part such as `app`, `api`, `login`, `billing` or `support` (`app2`, `acme-login`). |
| Take over another install's name, or point a name elsewhere | A claim is a write that fails when the name exists. The address record must point at the install's own verified CloudFront, proved again just before it is written; the certificate record must have the exact shape ACM uses and point at `acm-validations.aws`. |
| Make CoderHelm write any other DNS record | The code writes only two CNAMEs per name (the name and `_<token>.<name>`) plus the setup page's alias while the name is new, and never overwrites a record it didn't write. Its AWS permissions are a second fence: CNAME, A and AAAA only, in that one zone, never the apex, the wildcard or a reserved name, never anything under CoderHelm's own hosts, never mail or certificate-authority records (`_domainkey`, `_dmarc`, `_mta-sts`, `_acme-challenge`) and never anything three labels deep. |
| Use a customer address against CoderHelm's own sites | Every address under coderhelm.com is the same site as app.coderhelm.com and api.coderhelm.com to a browser, so nothing relies on that. Cookies are `__Host-` (no Domain attribute), so a customer page can neither read nor set them. CORS answers only exact origins, never `*.coderhelm.com`. A change sent with cookies from any other page on the same site is refused. Sign-in messages between windows check the exact origin. |
| Show other content on the "no CoderHelm here yet" page | The wildcard site has one origin, CoderHelm's own fallback page, which shows one of two fixed pages and nothing from the request but whether the name is being set up. |
| Read through the public name check | It answers only whether a name is free (claimed names are public in DNS anyway), carries no cookies, and is limited to 30 checks a minute per address. The install guide's setup routes need the install's one-time setup key. |
| Read other teams' deliveries | Deliveries are read by team, by admins only. An install reads only its own relay and broker records, with its own signature. Stored headers have every secret-looking value removed, and the relay keeps no payload in its records. |
| Read traffic between an install and CoderHelm | Everything is HTTPS. The keys never travel after registration: requests carry only signatures, which are bound to the time, the path and the body. |

### What CoderHelm can and cannot see

CoderHelm **can** see: each relayed event's payload while it forwards it (and holds it for up to 24 hours only while retrying), the Forge app's secret as it passes, delivery metadata for 14 days, the installation tokens it mints as it hands them out, your provider sign-ins (sealed with a key only its services can use), your name, your CloudFront address and your two DNS records, and failed-delivery metadata you chose to share.

CoderHelm **cannot** see: your code at rest, your runs, plans, reviews, memory, knowledge or secrets, your model calls, your AWS account, or your people's sign-ins. It can't sign in to your install.

### Known limits

- A link made before the **Link** confirmation and the push-permission limit existed gets no tokens (`broker_relink_needed`). Link it again to bring it under both.
- Someone who controls CoderHelm's hosted side could mint tokens for linked installations, read relayed events and act as the relay. Choose your own GitHub App and apps (fully private) if that is outside what you accept.
- Messages from CoderHelm carry CoderHelm's own signature (Ed25519, key in AWS KMS), checked with public keys pinned in your signed release once a release pins them: a leaked relay key alone can't make an install accept a message. See hybrid.md, "How an install knows a message is from CoderHelm". The answers of the OAuth sign-in broker (Notion and the other OAuth integrations) are not signed yet; HTTPS and the install's client secret protect them.
- Install requests carry no one-time number, so someone who could break HTTPS could repeat one within its 5 minutes. They would already see the same traffic, tokens included.
- Whoever holds a team's own Slack or Microsoft Teams app can send requests in the name of its linked members, so give it only to people you trust with that.

## Security Hub

AWS Security Hub checks an install against AWS's best practices. This is what each check finds on an install, and why.

### What an install sets

| Control | What the stacks set |
|---|---|
| Lambda.1, CloudFront.16 | The chat stream's function URL takes only calls signed with AWS credentials (`AWS_IAM`), and only the install's CloudFront may call it: origin access control signs every request, and the function's policy allows `cloudfront.amazonaws.com` for that one distribution. The function still checks the person's short-lived stream token on every request. Because CloudFront's signature is the `Authorization` header, the dashboard sends the token in `x-coderhelm-stream-token`, and sends the body's SHA-256 in `x-amz-content-sha256`, which Lambda requires of a signed POST. Responses still stream. |
| S3.5 | Every bucket refuses requests without TLS, the release bucket included. |
| S3.9 | The data, dashboard and sandbox buckets write server access logs to the install's log bucket, `coderhelm-<name>-logs-<account>`, under `s3/<bucket>/`. |
| S3.13 | Every bucket has a lifecycle: access logs expire after 90 days, sandbox tarballs after a day, old versions of data after 30 days, and unfinished uploads after a day. |
| CloudFront.5 | The distribution writes standard logs to the log bucket, under `cloudfront/`, in every region AWS enables by default. CloudFront delivers no standard logs to a bucket in an opt-in region (Cape Town, Hong Kong, Milan, Spain, Zurich, Tel Aviv, the UAE, Bahrain, Hyderabad, Jakarta, Melbourne, Calgary, Mexico and newer), so an install there has the S3 access logs only. |
| CloudFront.15 | On your own domain, viewers need TLS 1.2 with modern ciphers, or TLS 1.3 (`TLSv1.2_2025`). |
| DynamoDB.2, DynamoDB.6 | Every table has point-in-time recovery and deletion protection. On a Launch Stack install, deletion protection follows **KeepDataOnDelete**, so an uninstall that deletes the data can delete the tables. |
| Cognito.3, Cognito.6 | Passwords need 8 characters with an upper-case and a lower-case letter, a digit and a symbol. Temporary passwords last 7 days. The user pool has deletion protection, which follows **KeepDataOnDelete** like the tables. |
| Lambda.2 | Every function runs on a supported runtime (the MCP proxy on Node.js 22). |
| SES.3 | The install's SES configuration set sends only over TLS: a receiving server that can't do TLS gets no mail. |
| APIGateway.8 | Every route that takes a credential has an authorizer. `/api/*` and `/mcp` call a Lambda authorizer, the gateway's own binary (`coderhelm-<name>-authorizer`). It lets a request through only when it carries a credential this install issued: a session, stream, runner, run or MCP token signed with the install's signing key, or an API or knowledge key whose hash is on record. Anything else gets API Gateway's 403 before the gateway runs. The gateway still checks the rest as before (expiry, a revoked key, an ended session, single sign-on, the role's access), so an expired session still gets the gateway's 401 and the dashboard signs in again. Two routes let a request with no credential at all go on to the gateway's 401: `GET /api/me`, which the dashboard and the health checks read, and `/mcp`, whose 401 tells MCP clients where to sign in. A credential there that isn't the install's is still refused. The GitHub, Stripe, relay and SNS webhooks, the signed calls that start automatic tasks, and messages and buttons from Slack and Microsoft Teams call the same function: API Gateway answers 401 when the sender's signature header is missing (for Slack and Teams the function refuses it), and the function refuses one that isn't well formed. The gateway checks the signature itself, as before. CI's calls (`/webhooks/ci/*`) go through API Gateway's JWT authorizer for GitHub Actions OIDC tokens (issuer and audience `coderhelm`). The routes and their authorization are one table, `services/gateway/api-routes.json`. |

The log bucket uses SSE-S3 and has ACLs enabled with the bucket owner preferred: S3 log delivery can't write to an SSE-KMS bucket, and CloudFront's standard logging writes with an ACL. The install still owns every object, and the bucket blocks all public access. It is deleted with the stack: writes are refused first, then it is emptied.

### Accepted, and why

Mark these as accepted in Security Hub (workflow status **Suppressed**, with the reason below).

| Control | Resource | Why it stays |
|---|---|---|
| APIGateway.9 | The HTTP API's `$default` stage | Every request to the API comes through the install's CloudFront, whose standard logs record each one (CloudFront.5). Access logs on the stage itself need `logs:CreateLogDelivery` and `logs:PutResourcePolicy` on all resources, which the install's deploy role deliberately doesn't have, so an update could never turn them on. |
| APIGateway.8 | The routes in [Routes that stay public](#routes-that-stay-public) | Each is public by design, for the reason given there. Security Hub passes a route only when it names an authorization type; an authorizer on these would have to let every request through, or would break the callers (a sign-in, a link in an email, an OAuth client, a runner that has no token yet, a webhook sender that signs only some requests). |
| CloudFront.4 | The distribution | Origin failover needs a second copy of each origin in another region. The API and the functions run in one region, and failover covers only GET, HEAD and OPTIONS. |
| CloudFront.6 | The distribution | AWS WAF is billed per web ACL, per rule and per request, and the boundary doesn't let an install create one. Every API route checks a session, a signed webhook or a stream token, and the HTTP API throttles each stage. Attach your own web ACL to the distribution if your account requires one, or add [CoderHelm's firewall](./firewall.md), an optional stack an AWS admin creates. CoderHelm's templates never name a web ACL. |
| CloudFront.17 | The distribution | Trusted key groups are for signed URLs and cookies. CoderHelm serves nothing private through CloudFront that way: the dashboard is public static files, and everything else checks its own session or signature. |
| CloudFront.15 | A distribution without your own domain | CloudFront's default certificate (`*.cloudfront.net`) allows only its own TLS policy. Add your own domain to get `TLSv1.2_2025`. |
| S3.15 | Every bucket | Object Lock would stop CoderHelm deleting what it must: data a team removes, a release's old files, the sandbox's tarballs, the dashboard's old build, and everything on uninstall with **KeepDataOnDelete** `false`. |
| S3.17 | The dashboard, release, sandbox and log buckets | They use SSE-S3 on purpose. The dashboard is public static files that CloudFront reads; the release bucket holds the signed release's public files, each checked against its sha256; the sandbox holds tarballs that live for a day; S3 log delivery can't write to an SSE-KMS bucket. The data bucket uses the install's KMS key. |
| S3.20 | Every bucket | Only the account's root user can turn on MFA delete, from the CLI with the root user's MFA device. A template can't. |
| S3.9 | The release bucket and the log bucket | The release bucket is made before every other part (it holds their templates), so before the log bucket exists. Only the install helper may write to it (its bucket policy), and CloudTrail records each write. A log bucket that logged to itself would log forever. |
| Cognito.1, Cognito.4 | The user pool | Threat protection needs Cognito's Plus tier, billed for every monthly active user. The gateway rate-limits sign-in attempts itself. Turn it on in the console if your account requires it. |
| Cognito.5 | The user pool | Two-factor is optional, with an authenticator app. An admin can require it for everyone (the **RequireTwoFactor** launch parameter, or **Settings, Sign-in**), and CoderHelm enforces that at sign-in. Requiring it in Cognito would force it on every install, including those that chose not to. |
| KMS.2 | The role `coderhelm-<name>-deploy-stack` | It allows `kms:Decrypt` only on keys tagged `coderhelm:install = coderhelm-<name>` (the install's own keys), but Security Hub reads only the resource, not the condition. The deploy role creates those keys, so their ids can't be known when its policy is written, and no update can change that role (see [Updates and the deploy role](#updates-and-the-deploy-role)). The install helper names its one key by ARN. |
| SecretsManager.1 | `coderhelm/<name>/secrets` | It holds the GitHub App's keys, which only GitHub can issue, and the session signing key: rotating that key signs everyone out. |
| SecretsManager.1 | `coderhelm-readonly-*` | You create these for a data source: a read-only database user of yours. Rotate them with your database's own rotation. |
| CloudFormation.3 | `coderhelm-<name>`, `coderhelm-<name>-access`, `CoderHelmLogReader*` | Uninstalling is deleting the stack. To protect it, turn termination protection on: `aws cloudformation update-termination-protection --enable-termination-protection --stack-name coderhelm-<name>`. Updates still apply. Turn it off with `--no-enable-termination-protection` before you uninstall. |
| CloudFormation.4 | `coderhelm-<name>-access`, `CoderHelmLogReader*` | An AWS admin creates these with their own permissions, because they write IAM roles and policies. A service role would need the same IAM permissions. The main stack `coderhelm-<name>` has its service role, the deploy role. |
| KMS.3 | Keys of an install already uninstalled | An uninstall with **KeepDataOnDelete** `false` schedules the install's keys for deletion after 7 days, on purpose. The finding goes away when they are deleted. |


#### Routes that stay public

API Gateway authorizes nothing on these routes (Security Hub APIGateway.8 still lists them; mark them accepted with this reason). Each checks its own credential in the gateway, as the reason says, and every one of them is rate limited by the stage's throttling.

| Route | Why it is public |
|---|---|
| `POST /api/runner/enrol/start` | The runner's device sign-in starts here, before it has any credential (OAuth device authorization). |
| `POST /api/runner/enrol/token` | The runner trades its device code, in the body, for its first token. |
| `POST /api/runner/token/refresh` | The runner trades its refresh token, in the body, for a new token once the old one has expired. |
| `GET /api/runner/install.sh` | The runner's install script, fetched by curl before anything is installed. |
| `POST /api/knowledge/bedrock-setup/report` | The Bedrock export stack reports back with the one-time token Set up in AWS made, in the body; the gateway checks it. |
| `GET /api/setup/status` | The install guide reads setup progress before anyone has an account (ids and statuses only, and only until the first person signs up). Self-hosted installs only. |
| `GET /api/setup/github/callback` | Where GitHub's app manifest flow returns during setup, before anyone has an account; the gateway checks the setup state. Self-hosted installs only. |
| `GET /api/setup/hybrid` | The install guide's hybrid step, only until the first person signs up. Self-hosted installs only. |
| `POST /api/setup/hybrid/{proxy+}` | The install guide's hybrid steps, with the install's one-time setup token, only until the first person signs up. Self-hosted installs only. |
| `POST /api/install-progress` | The hosted install guide starts a progress record before any install exists. Hosted deployment only. |
| `PUT /api/install-progress/{id}` | A new install's stack reports its progress with the record's key, in the body. Hosted deployment only. |
| `POST /api/install-progress/{id}/read` | The install guide reads its progress with the record's key, in the body. Hosted deployment only. |
| `POST /api/telemetry/ping` | Opt-in pings from self-hosted installers: no account and no credential by design, a fixed set of non-identifying fields. Hosted deployment only. |
| `OPTIONS /mcp` | CORS preflight for browser-based MCP clients: browsers send preflights without credentials. |
| `GET, OPTIONS /.well-known/{proxy+}` | OAuth discovery documents (RFC 8414, RFC 9728): MCP clients read them before they have a token. |
| `GET, POST, OPTIONS /oauth/{proxy+}` | OAuth's own endpoints (register, authorize, token, revoke): the client's credentials travel in the request as the protocol defines, and the gateway checks them. |
| `GET, POST /auth/{proxy+}` | Signing in: these routes are how a person gets a session. |
| `GET, POST /email/{proxy+}` | Links in emails, opened in a browser: the signed token in the link is the credential, and a bad or expired link must answer with a page, not an API refusal. |
| `GET /openapi.json` | The public API's OpenAPI document. |
| `GET /integrations/mcp-client.json` | This install's OAuth client metadata document, fetched by MCP servers' sign-in. |
| `POST /integrations/jira/forge-register` | The Jira app registers its links; its secret is in the body and the gateway checks it against the team's Jira setup. |
| `POST /webhooks/jira/{proxy+}` | Jira's webhooks: the secret token in the address is the credential, and a signature is sent only when the team set a webhook secret, so no header can be required. |
| `POST /webhooks/jira` | The Jira app's events: what identifies the team is in the body, checked against the team's Jira setup. |
| `POST /webhooks/jira-link` | A person linking their Jira account from the Jira app: the site's secret and the person's one-time code are in the body, and the gateway checks both. |
| `POST /webhooks/knowledge/{proxy+}` | Knowledge sources: the secret token in the address is the credential; Notion's first verification request carries no signature, so no header can be required. |
| `GET /webhooks/relay/proof` | CoderHelm's hosted side asks the install to prove it holds its relay key; the answer is the proof, so the question needs no credential. |
| `GET, POST, PUT, DELETE /hybrid/{proxy+}` | What self-hosted installs call, each request signed with the install's registration secret (checked over the full path and body by the gateway), and the fallback page for unclaimed names. Hosted deployment only. |
| `OPTIONS /{proxy+}` | CORS preflights for the separately served dashboard; browsers send preflights without credentials. Hosted deployment only. |

## Reporting a problem

Report security issues privately, never in a public issue: email [support@coderhelm.com](mailto:support@coderhelm.com?subject=Security%20report) with "Security report" in the subject. The [Security](https://docs.coderhelm.com/security/) page says what to include.
