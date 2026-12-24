---
title: Updates
description: See which version you run, choose the Stable or Beta (nightly) channel, update from the app with one click or automatically in a maintenance window, which emails you get, and roll back.
order: 9
---

## Which version you run

- **Dashboard:** your account menu shows the version. **Settings, then System** (install admins only) shows the version, its commit and release date, the latest release with its notes, and the update history.
- **Terminal:**
  ```sh
  npx -y github:CoderHelm/coderhelm-platform version
  ```
  prints the installer's version, the installed release and the latest one.
- **API:** `GET /api/system/version` (install admins) returns the same as JSON.

Each deploy stamps the release version, commit, release date and a short fingerprint of your config into the services and the dashboard, so two installs, or one before and after a config change, can be told apart.

## Versions

The first self-host release is **v0.7.0**. Older `v0.2.x` to `v0.6.0` tags in the repository are from before self-hosting and have no releases; every self-host release sorts above them, so the updater's version comparison always moves forward. Updates only ever go to a published GitHub release, never to a bare tag.

## Channels

Each install follows one channel, chosen in **Settings, then System, then Automatic updates**:

- **Stable** *(the default)*: betas that live installs showed working. Version numbers look like `v0.8.38`.
- **Beta (nightly)**: a new build of `main` soon after it is deployed, at most one every few hours, and each night as a fallback, whenever anything in a self-host release changed. Version numbers look like `v0.8.38-beta.20261105`. Beta installs get stable releases too.

How a release moves from one to the other:

1. **Every night** (at 06:17 UTC), when anything in a self-host release changed on `main` since the last release, CoderHelm cuts a beta from the commit the hosted service runs. It is signed and checked exactly like a stable release, and published on GitHub as a prerelease. Each beta gets its own version number, one above the last release of either kind.
2. **It becomes stable on evidence, never on age.** A beta is promoted only when a live install on the beta channel reported it installed, with its post-update watch ended healthy, and real work finished on it: at least one run, and at least one Chat answer when that install uses Chat. Those reports come from installs whose admin turned on [the release report](#the-release-report). The newest such beta becomes stable: the same commit, released again as the same number without the suffix (`v0.8.38-beta.20261105` becomes `v0.8.38`), with its own tag, signature and files. Its release notes say what the evidence was (counts only). The promotion runs after every beta is published and once a day at 10:17 UTC as a backstop, so it never waits on GitHub's schedule.
3. **A regression found in a beta holds it for good.** A beta is never promoted when an install rolled it back, or while an open issue with the `release-blocker` label in [the repository](https://github.com/CoderHelm/coderhelm-platform/issues) names it (or the stable version it would become). A newer beta that carries the fix is promoted on its own evidence instead. A beta that broke something the watch doesn't probe (Chat, say) never collects the evidence it needs, so it never becomes stable either.
4. **An urgent fix** can go out the same day: a maintainer releases the commit the hosted service runs straight to stable.

### The release report

**Settings, then System**, `report` in the API (`PUT /api/system/auto-update` with `"report": true`; off by default). When it is on, the hourly update check tells CoderHelm how the release that last finished its post-update watch did on this install: its version, whether the watch ended healthy or rolled it back, how many runs and how many Chat answers finished on it, and whether this install uses Chat at all. Nothing else is sent: no team, person, repository, ticket or text. It goes signed with the install's [hybrid registration](./hybrid.md), so an install without one sends nothing. Stable promotion waits for such a report, so a beta install that turns it on helps every stable install.

Switching from Beta to Stable never goes back to an older version: the install stays on its beta until a newer stable release is out. The stable release of the same number counts as newer (`v0.8.38` comes after `v0.8.38-beta.20261105`), so that is usually the next day.

The setting was called `preview` before; an install or a config that still says `preview` follows the beta channel.

## How updates are found

The updater (a Lambda in your account) checks GitHub for releases every hour. Opening **Settings, then System** reads the list again when it is more than two minutes old, and **Check for updates** under the Version status reads it right away (at most one read every few seconds per install for the button, every 30 seconds otherwise); each read is conditional, so an unchanged list costs no GitHub API quota. Pressing **Update** reads the list first too, so it always installs the newest release at that moment.

Each channel also has a small pointer file, written when a release is published: `launch/latest.json` for stable and `launch/beta.json` for beta. The updater reads your channel's file at least every five minutes while the page is open and on every hourly check, and reads GitHub's list again as soon as the file names a release the list doesn't have. So a new release shows within minutes of being published. When the file names a release that GitHub's list doesn't show yet, no older release is offered meanwhile.

## Emails about updates

A new release doesn't email anyone, and neither does an update that finished: **Settings, then System** shows both, with the release notes (a major release too). Every install admin gets an email only when a person must act or something went wrong, each at most once per version and reason:

| Email | When |
|---|---|
| **update to vX needs your OK** | A prepared update waits for an admin: to confirm the data or permission changes it lists, to press **Apply**, or for someone with administrator rights in the AWS account. Also when [the model check](#the-model-check) refuses a model the release calls. |
| **update to vX still needs your OK** | The same update still waits 7 days later. Sent once. |
| **update to vX failed** / **rolled back** | The update stopped, or CloudFormation put the previous release back. The email says where the install is now and what to do. Also when auto-update couldn't start vX at two hourly checks in a row (nothing changed): the email says what stopped it, and **Update history** has a row for each try. A wait (the release still publishing or being verified, another update still being prepared or applied) is never counted. |
| **the new address is live** / **the address change failed** / **back on the AWS address** | A [domain](./domains.md) change finished, failed, or was undone. |
| **What's new** (its subject names the changes) | The digest, below. |

**The digest.** A **What's new** email tells your admins what people can now do since the last one, in plain words. Its subject names the changes ("Planning on your Mac, Jira epics in Voyages and 6 more"). Inside, each change has a short title, one sentence and a link to its page, grouped by what it is about (Voyages, Your machine, Chat...), newest first. A change is told once, however many releases on your channel carried it. At the bottom, a small line says which release this install runs, whether an update is ready (with an **Update now** link) and when it checked, in the time zone of your update settings.

It is written from CoderHelm's release notes, which ship with each release (the `whats-new.json` file in its assets), never from the text of the GitHub release. A release without that file is skipped. With **Send email through CoderHelm**, CoderHelm's mail service reads the notes from the release itself and your install sends only which ones are new; with your own Amazon SES, the install writes the same email. It is sent weekly by default, and only when something is new: with nothing new, no email goes out. The first period only starts the clock. An install admin picks how often under **Settings, then System**, **What's new email**: **Weekly**, **Every two weeks** or **Off**, then **Save changes**. Turning it off stops only this email: the ones about updates that need you are always sent. (The same setting is `digest` in the API: `PUT /api/system/auto-update` takes `weekly`, `biweekly` or `off`, and `GET /api/system/version` returns it.)

Every email is also posted to your Slack or Teams webhook if you set `updates.webhookUrl`.

These are the emails from the release after v0.8.40. An install that runs v0.8.40 or older still emails once about each new release and each finished update, until it updates.

## Automatic updates

Automatic updates are off by default. With them off, nothing installs by itself: an admin presses **Update** in **Settings, then System** and the update applies (see [What an update does](#what-an-update-does)).

Turn them on in **Settings, then System, then Automatic updates**, with the maintenance window. On an install made with Launch Stack, the stack parameters **AutoUpdate**, **UpdateDay**, **UpdateHour** and **UpdateTimezone** are only the starting values of those settings: change them in **Settings, then System** afterwards, never in the stack. Every install made with Launch Stack has the deploy role, `coderhelm-<name>-deploy-stack`, that applies an update, whether you press **Update** or the maintenance window starts it ([what it may do](./security.md#updates-and-the-deploy-role)).

On an install from before native releases, turn them on in **Settings, then System** too, or:

```sh
npx -y github:CoderHelm/coderhelm-platform auto-update on --window "Sun 03:00" --timezone Europe/Berlin --channel stable --majors ask
```

- **Auto-update** *default off*\
  On, off.
- **Window** *default Sun 03:00*\
  A day (or `daily`) and an hour. On the beta channel it can also be **Any hour** (`day: "any"`): each new beta installs once the hourly check has found it and its release check has passed, at least **Hours between installs** after the last install.
- **Hours between installs** *default 2*\
  With **Any hour** only: 1 to 168.
- **Time zone** *default UTC*\
  Any IANA name.
- **Channel** *default stable*\
  `stable`, or `beta` for the nightly builds too ([Channels](#channels)).
- **Majors** *default ask*\
  `ask`: a new major version waits for an admin; `auto`: it installs too.

The settings in **Settings, then System** take effect at once (no deploy). The launch parameters, or the same values in `coderhelm.config.json` under `updates`, are the starting point of a new install.

An automatic update starts only when all of these hold: auto-update is on, the hour is the window's hour in your time zone (or, with **Any hour** on the beta channel, the last install was at least **Hours between installs** ago), the release is on your channel, it isn't a major release while majors are `ask`, no update is running, that version hasn't already failed (an admin can still start it by hand), and every model the release calls answers a test call through your provider.

## The model check

Each release lists the models it calls (`models.json`, made from the code and covered by the signed `SHA256SUMS`). The updater reads it only after a read-only build has checked the release's signature and the file's checksum; until then the update waits, which is never a refusal: the hourly check says it is waiting for the release check, tells no one, and the update starts within minutes of the check passing. A check that didn't finish is started again by the next hourly check. Before an update, automatic or from **Update**, the updater asks the worker to make one test call to each, through your current provider (Bedrock or Anthropic keys). If one is refused, the update waits: **Settings, System** and **Setup** say **Update to vX needs your action** with the model, the fix and the AWS console link, and admins get one email. The check runs again daily and the update applies by itself once it passes (with auto-update on). **Re-run the model check** runs it now. CoderHelm never accepts model terms or submits forms for you; see [Model providers](./model-providers.md#bedrock-model-access).

An install on Anthropic API keys (the launch parameter **ModelProvider** `anthropic`) never needs Bedrock: the worker makes the test calls with a team's key, never through Bedrock. Each team adds its own key, so until one exists there is nothing to check with: the check notes it, and nothing holds the update. Once a team adds its key, a model refused with that key holds the update like any other.

`update` from your machine runs the same check after the release's signature passes, through your install's worker, before anything is deployed. A refused model stops it with the fix and the console link. `--skip-model-check` goes on only when the refused model is one the release doesn't call; a model it calls can't be skipped. A rollback skips the check (you go back to models you already used).

## The page, state by state

The **Version** section of **Settings, then System** shows one state at a time, with the one thing to do. It reads the state from CloudFormation and the release check each time it answers, not from a stored copy, so an update applied in the AWS console shows here too. While something runs, the page follows it by itself: every 10 seconds while a release is checked or an update is prepared, every 15 seconds while it applies, and every 30 seconds while it waits for an OK.

| What it says | What it means | What to do |
|---|---|---|
| **You're up to date** | No newer release on your channel. With automatic updates on, it says when the next one would install. | Nothing. **Check for updates** reads GitHub now. |
| **Updated to vX** | An update finished in the last day. | Nothing. |
| **vX is available** | A newer release is out; its notes are below. **Major release** means its notes ask you to do something first; **Beta** means a nightly build on the Beta channel. | **Update to vX**. |
| **Checking vX before it can be applied** | The release check runs: the signature, the checksums, then a test call to each model the release calls. It usually takes about 5 minutes. If you pressed **Update**, the card says who pressed it and when: the update starts by itself once the check passes, exactly as if you pressed again. | Nothing. The page moves on by itself. |
| **Checking vX didn't finish** | The release check stopped without an answer, or has had none for 30 minutes. It says why. Nothing changed. | **Check again**. |
| **Update to vX needs your action** | A model the release calls doesn't answer here yet ([the model check](#the-model-check)). | Fix it in the AWS console, then **Re-run the model check**. |
| **Preparing the update to vX…** | AWS prepares the change to your stack, which takes a minute or two. | Nothing. If it would change data or permissions, it asks you first. |
| **vX would replace or remove data** | The prepared update would replace or remove data, and waits for you ([Update now](#update-now)). | **Replace the data and apply**, once you've read what it lists. |
| **vX is ready to apply** | Prepared and waiting: the maintenance window held it because it changes what CoderHelm's own roles may do, or auto-update was turned off before it ran. | **Apply update**. |
| **vX is ready to apply** | The prepared update waits for an admin, for example because automatic updates were turned off before it ran. | **Apply vX**. |
| **vX needs an AWS admin** | Only on a stack from before the deploy role existed (up to v0.8.26 with **AutoUpdate** off): its first update adds the role ([below](#the-first-update-onto-a-release-with-the-deploy-role-on-every-install)). | **Open it in the AWS console**: someone with administrator rights reviews it and chooses **Execute**. |
| **Couldn't start: it needs permissions CoderHelm's update role doesn't have** | The check before it runs found a call the deploy role would be refused ([Permissions](#permissions)). Nothing ran. | Apply the permission change under **Permissions**, then **Update** again. |
| **Applying vX…** / **Updating to vX…** | The update runs (10 to 20 minutes), with who started it and when. When someone executed it in the AWS console, it says so. CoderHelm keeps running your current version until it finishes. | Nothing. The page follows it. |
| **The update to vX couldn't start** / **didn't finish** / **stopped partway** | The last try didn't work ([When an update fails](#when-an-update-fails)). | **Try again**, after fixing what **Install health** lists. After **stopped partway**, **Roll back** is offered too. |
| **vX is available, but can't install yet** | An install check that stops updates fails. | **See what to fix** opens **Install health**. |
| **vX is available, but can't install from here** | The updater in your AWS account didn't answer. | Run the update command the page shows, from your machine. |
| **vX is out, but can't install yet** | A release was published but GitHub's list doesn't show it yet. | **Check for updates** again in a few minutes. |
| **Couldn't check for updates** | GitHub didn't answer, so it isn't known whether a newer release is out. | **Check for updates** later. |
| **Not checked for updates yet** | The updater hasn't read the release list yet. | **Check for updates**. |
| **Development build** | The install was deployed from source, not a release. | Nothing to compare. |

Under the status, **Check for updates** sits next to when GitHub last answered ("Checked 2 min ago"). The steps of a running update read **Check the release**, **Prepare the change** and **Apply it**, with the current one marked; there is no percentage, because AWS doesn't give a reliable one.

There is only ever one update waiting. A newer release's prepared update replaces an older one that hasn't run, and the history lists the older one as **Replaced**. A second start for the same version (the next hourly check, or another press of **Update**) continues the one prepared, and never replaces it. An update that AWS is still preparing or already applying is never replaced.

## Permissions

Some releases can do more once your install's permission limit (its boundary) or its deploy role allows a little more, for example reading Amazon Inspector findings in your own account. No update can change those: the deploy role that runs updates may never change itself or a boundary. So the update installs without them, and the features that need them say so where you use them.

CoderHelm compares what your boundary and deploy role allow now with what the release's signed `access.json` gives, and keeps only the new parts. It asks for them only when they matter to something your install uses:

- reads that only one switch of the AWS card uses (infrastructure vulnerabilities, Amazon Inspector findings, AWS Health events) count only while that switch is on. Turning a switch on shows what it needs at once; turning it off hides it again;
- anything else new counts always.

When nothing new matters, **Settings, then System, then Version** shows no card, only one quiet line, **Permissions: nothing needed**, that opens to what the release would add for switches that are off. When something does, it shows **More AWS access for what you use**: what you already allowed (for example "You allowed access for v0.8.59 on Nov 9"), then only the new permissions, in plain words, with the switch that needs each.

**If the stack `coderhelm-<name>-access` already exists** (a release's `access.json` made it), you update it; you never delete it. Someone with administrator rights in the AWS account:

1. clicks **Open coderhelm-<name>-access** (the stack in the CloudFormation console);
2. chooses **Update stack**, then **Make a direct update**, then **Replace existing template**;
3. under **Amazon S3 URL**, pastes the release's template URL (the card has a **Copy** button), then **Next**;
4. keeps every parameter as it is (**Use existing value**), chooses **Next** twice, ticks the box that says it creates IAM resources, and chooses **Submit**.

The CloudFormation console has no link that opens an update with a new template already filled in, so these are the steps. Every release keeps the stack's resources, names and parameters the same, so the update changes them in place, and the stack's custom resource carries the release's version, so every update runs its writer again. It runs with that person's own permissions (the stack has no service role), writes a new version of `coderhelm-<name>-boundary-stack` and `coderhelm-<name>-deploy-boundary-stack` and the deploy role's policy, only where they differ, and finishes in about a minute. The stack's **Version** output then names the newer release, and the card goes away by itself.

**If there is no such stack yet** (or it was deleted; deleting it changes nothing), **Open in the AWS console** creates it from one link with your install's values filled in: tick the box and choose **Create stack**.

A stack of that name that something else made, like the boundary stack of an install hardened from the CLI, is never updated or deleted from here; the card says to ask CoderHelm support. No CoderHelm role can create, change or delete a stack of that name.

The access stack also carries the reader update ([security.md](./security.md#the-reader-update)): after each update of the install's stack it brings that release's read-only permissions to `CoderHelmLogReader` in your install's own account, so that account never needs an **Update in AWS**. An access stack from before it shows **adds the reader update** once.

Updates never wait for this item, and it never waits for an update.

### An install launched from v0.8.54-beta.20261108

v0.8.54-beta.20261108 was the one release whose template carried a newer boundary. An install launched from it (not updated to it) has that boundary, and its updater is the one from before held updates. So the next release, which carries the earlier boundary, shows **vX needs an AWS admin** there once. Don't execute that change set: it runs as the deploy role and can't change the boundary. If someone already did and the stack reads `UPDATE_ROLLBACK_FAILED`, recover it once in the CloudFormation console:

1. Open the stack `coderhelm-<name>`, then **Stack actions**, then **Continue update rollback**.
2. Under **Resources to skip**, select **Boundary** and **DeployBoundary**. Neither was changed: the update was refused before it changed them. Choose **Continue update rollback**.

The install is then back on v0.8.54-beta.20261108, working as before, and it stays on it: its updater can't keep its own boundary in a newer release, and the deploy role can't change it. Moving such an install on takes one step by an AWS admin, which CoderHelm doesn't automate yet. No other install is affected: every install launched from any other release updates as usual.

## A rollback that stopped

If AWS stops while it puts the previous release back (the stack reads `UPDATE_ROLLBACK_FAILED`), no update can run until the rollback finishes. CoderHelm finishes it by itself: for each resource AWS couldn't put back, it checks that the resource is already exactly as the previous release has it (a policy's document, as IAM has it now), and continues the rollback skipping only those. **Settings, then System** shows it, and the update's history entry ends as rolled back. If a resource isn't as the previous release has it, CoderHelm skips nothing, emails admins once and shows what differs.

## Install health

**Install health**, its own section under **Version**, is the install's own checks: its address, GitHub, email, Claude and its queues. It says **All N checks pass**, or lists each check that fails or needs a look with its fix. A failing check marked **Stops updates** holds an update until it passes (the update's own health check would stop it otherwise); a failing integration such as Slack doesn't. **Re-run checks** runs them again; **See every check** opens **Settings, then Setup**. The same list is `GET /api/system/preflight`; see [Check your install](./check-your-install.md).

Install health is not an update state: "All checks pass" says nothing about whether a newer release is out.

From the terminal, `update` runs a preflight first and stops before anything changes when:

- the config has a problem (each one named, with the setting to fix);
- there is less than about 1.5 GB free where releases are kept (`~/.coderhelm/releases`, or `CODERHELM_HOME`);
- the install isn't healthy (each failed check says how to fix it; `doctor` shows every check);
- it crosses a release marked **NEEDS ACTION** in the notes (do what it says, then run again with `--yes`).

## Update now

**Settings, then System, then Update to vX** starts the same update as the automatic one, and records who started it. On an install made with Launch Stack it applies, whether auto-update is on or off: the page shows it being checked, prepared and applied, then the result in the update history (10 to 20 minutes). From v0.8.39 on, you never need the AWS console or a terminal for it, apart from the rare release that changes the deploy role itself (below).

Some releases need you to say yes first. When the prepared update would replace or remove data (a table, bucket, key, user pool or secret) or change permissions (an IAM role or policy, a function permission, a resource policy, or a new principal), the page lists exactly those changes and asks you to confirm them. It applies only once you confirm that list; if the list changes before you do, you confirm again.

### Installs on v0.8.28 to v0.8.38

On these releases, applying from the page (then called **Review and apply** and **Apply vX**) refused every prepared update with "this update was prepared without the deploy role", even though the change set was made with it: the check read a field AWS never returns. v0.8.39 fixed it. To get onto v0.8.39 or newer once, when the page refuses:

1. Open the link next to the update (**See the change in the AWS console**), or the stack `coderhelm-<name>` in the [CloudFormation console](https://console.aws.amazon.com/cloudformation/home), then **Change sets**, then the newest one.
2. Check what it changes, and choose **Execute change set**. It runs through the deploy role it was made with.

The page follows it like any other update. Every update after that applies from the page.

## What an update does

On an install made with Launch Stack, an update is a stack update of `coderhelm-<name>` to the new release's `coderhelm.json`, prepared as a CloudFormation change set. Creating a change set changes nothing.

1. **Checks the release.** A read-only build in your account checks the release's tag: it must be on a commit on `main`, and be signed with a maintainer key pinned in the release your install runs or attested by CoderHelm's automatic release workflow on `main` for that tag and commit. It then downloads the release's `SHA256SUMS` and checks its signature with cosign. It must be signed, keyless, by exactly `CoderHelm/coderhelm-platform`'s `release.yml`, on that release's own tag and from the tag's commit, and be in the Rekor transparency log. It reports the sha256 of `coderhelm.json` from the signed `SHA256SUMS`. A release that fails is refused. See [How updates are kept safe](./updates-security.md).
2. **Checks the models** the release calls ([the model check](#the-model-check)).
3. **Prepares the change set.** The updater downloads `coderhelm.json` from `https://coderhelm-public.s3.amazonaws.com/launch/<version>/`, where release files are written once and never replaced, and proposes it only if its sha256 matches the signed one. First the install helper copies the release's part templates into the install's own release bucket, each checked against the sha256 that verified `coderhelm.json` lists, so CloudFormation can read them while it prepares the parts' own change sets. Every parameter keeps its current value. After CloudFormation reads the template, the updater compares what it read with the verified one, and runs nothing if they differ.
4. **Applies it, through the deploy role.** **Settings, then System** shows the change set's summary while it runs: how many resources are added, changed and removed, which ones are replaced, which parts it touches, and a link to it in the CloudFormation console if you want to look.
   - **You pressed Update:** it applies as soon as it is prepared. The card says next to the button that one press includes any change to what CoderHelm's own roles may do; those always stay inside the install's permissions boundary, and the deploy role can't change itself or the boundary. When it would replace or remove data, it stops: the card lists what it replaces or removes, in words, and **Replace the data and apply** applies exactly those changes (if they changed since the page showed them, it asks again). The raw CloudFormation list is under **Technical details**.
   - **The maintenance window started it (auto-update on):** it applies by itself, except when it would replace or remove data or change permissions: then it waits, admins get an email, and you confirm it on the page the same way. If auto-update was turned off before it ran, it waits for you to press **Apply**.
   - **What counts as a permission change.** CloudFormation reports a policy that names another part's output as changed on every update, because that value is known only once the update runs. So the updater compares what the new release allows with what the running one allows, both resolved the way the template resolves them: every role, policy and resource policy of a part together, as grants of an action on a resource, to someone, under a condition. Only something newly allowed counts: a grant no running one covers, or a deny or a permissions boundary the new release drops. A statement moved to another policy of the same role (CDK splits a large role policy into overflow policies), a different order, a log group's ARN written with or without `:*`, a condition added, or an action or resource removed allows nothing new and applies by itself. A statement with `NotAction`, `NotResource` or `NotPrincipal`, and anything that can't be compared, counts whenever it differs. The hold names what becomes newly allowed, for example "newly allows sqs:SendMessage on TicketQueue for the AWS service events.amazonaws.com when aws:SourceArn is MonthTurnSchedule". Each release's notes list its permission changes against the release before it, compared the same way.
   - **The deploy role and the permissions boundaries never change in an update.** The deploy role can't change itself or a boundary (that is what keeps it from giving itself more), and executing the change set in the AWS console doesn't get around it: the stack's service role is the deploy role, so AWS runs it as that role whoever presses **Execute**. So every update keeps your install's own deploy role and boundaries exactly as they are, and the rest of the release installs. A release that needs newer ones lists them under [Permissions](#permissions), as a separate step.
   - **Before it runs**, the updater checks every IAM call the change set needs against the deploy role's own policy and boundary, as IAM has them now. If one would be refused, the update stops before anything changes and says which call and which rule refused it.
5. **Follows it.** The updater reads the change set and the stack every 5 minutes until the update ends, and again each time **Settings, then System** asks, so the page never shows an older state than CloudFormation's. An update executed outside the app (in the AWS console or the AWS CLI) is followed the same way, and the history records it as applied in the AWS console. Before it calls the update a success, it checks that the stack reports the new release. When the stack update starts, the install's own copy step checks every file of the release against the sha256 that `coderhelm.json` lists before any part changes. If a part fails, CloudFormation rolls the whole stack back to the previous release by itself.
6. **Reports.** The history in **Settings, then System** shows the version, when, who (or "auto") and the result: succeeded, failed, or rolled back. A try that didn't succeed says in plain words what happened, where your install is now and what to do next; CloudFormation's own text (for the first resource that failed) is under **Technical details**. Admins get an email when it failed or rolled back; a finished update is only in the history.

A change set that waits too long can go stale (the stack changed since it was made); the history then says so, and **Update** prepares a new one. Pressing **Update** while an older prepared update waits replaces it (nothing was changed by the older one), and the history lists the older one as **Replaced**. An update is never replaced by one to the same version: pressing **Update** for the version already prepared (or the hourly check finding it again) continues that one, and your press counts as your OK for its permission changes. Pressing it while AWS still prepares or already applies an update is refused, with the reason; pressing it again for the update already in progress just shows that update.

Pressing **Update** while the release check still runs is never an error: the press is recorded (who, which version, when), the card shows **Checking vX before it can be applied**, and the update starts by itself once the check passes. If the check fails, the card says why. Pressing again, or a newer release coming out meanwhile, replaces the waiting press: **Update** always means the newest release. While an update is checked, prepared or applied, a newer release is only mentioned on the card ("it's next after this one"); it is offered once the current one finishes.

### The first update onto a release with the deploy role on every install

Up to v0.8.26 the deploy role existed only with **AutoUpdate** `on`. An install launched with it off on one of those releases gets the role from its next update, and that one update can't apply through a role it doesn't have yet: the page says so and links to the change set, and someone with administrator rights in the AWS account executes it once in the CloudFormation console. Every update after that applies from the page. An install that had **AutoUpdate** `on` from the start already has the role and needs nothing. If you once turned the stack parameter **AutoUpdate** on and then off, the role it made was kept and that one update fails with "already exists": delete the kept role and its boundary first (`coderhelm-selfhost leftovers --delete` lists and removes them), then press **Update** again.

### Installs from before native releases

An install from before native releases updates with a CodeBuild job in your account, `coderhelm-<stage>-update`. It runs the same release checks, checks health first, reads the migration notes (a release that needs action stops an automatic update), deploys the release's CDK app, checks health again and deploys the previous release again if the new one is unhealthy. On an install an admin hardened, the job's role holds no deploy rights until the updater gives this one build a deploy window, and the build deploys only through the install's own deploy role ([what that means](./updates-security.md#what-an-update-may-do-in-your-account)). Otherwise the job's role assumes the CDK bootstrap roles, as it always has. To move such an install to one stack, see [Migrate to one stack](./migrate.md).

## When an update fails

The history entry says what happened and what to do next:

- **Rolled back:** the update didn't finish, so CloudFormation (or, on an install from before, the update job) put the previous release back. Your data is untouched. Fix what the reason and **Settings, then Setup** (or `doctor`) list, then update again. Automatic updates skip that release until an admin updates to it by hand.
- **Failed:** the update stopped before or during the deploy. Check **Setup** for what fails and how to fix it. If the install isn't working, roll back.
- **Couldn't start:** AWS refused to prepare the change, so nothing changed and your install stays on the release it runs.

A try that didn't succeed never holds up the next release: automatic updates skip only that one version, and **Update** works for a newer release (or the same one again) as soon as it is out.

### After an update: the new release is watched, and rolled back if it fails

An update that finishes can still be broken in a way the address check misses: a worker that crashes on every job while the site answers. So for 10 minutes after every update, CoderHelm watches the new release:

- **The worker's health check.** The updater asks the worker for `{"health": {}}`, which goes through the same start-up and entry path as every job but calls no model, GitHub or queue. It fails after 4 failed answers in a row, 30 seconds apart (about 2 minutes); one answer passes it. A call AWS refused or throttled says nothing about the release and never counts.
- **Chat's health check.** Chat runs in its own function with its own role, so the worker answering says nothing about it. The updater asks that function to make Chat's own calls: the sign-in check every question starts with, for a member that doesn't exist, and one call for each table access Chat's role is granted, on a key no record has (nothing is written). A refusal fails it the same way as a failed worker check; a release from before this check, or AWS being busy, never counts.
- **Errors.** CloudWatch's `Errors` against `Invocations` for the worker, the gateway and Chat's function since the update, against the hour before. It trips when at least 5 calls ran since the update, at least half of them failed, and the failure rate is at least 25 points above the hour before (an install that already failed often isn't rolled back for that).

If either one fails, CoderHelm rolls the install back by itself to the release it came from, with no review: a change to what CoderHelm's own roles may do is applied as for your **Update** press. Only a rollback that would replace or remove data waits for you (admins get an urgent email). Admins get an email naming the release, what was seen, and that it went back. The update's history entry reads **Rolled back**, and automatic updates skip that release. If the rollback can't start or AWS can't finish it, admins get an urgent email, the install stays on the new release, and CoderHelm doesn't try again: press **Roll back**.

On an install made with Launch Stack the watch runs from the 5-minute update poll; on an install from before native releases, from the 5-minute domain check. A stack update replaces the worker's code in place, so there is no earlier point at which the new code can be asked before it takes jobs: the first check runs as soon as the stack update completes.

### The update couldn't start: the update role isn't allowed to use an AWS template feature

Up to v0.8.31, three part templates used an AWS template feature (the `AWS::LanguageExtensions` transform) that the install's deploy role isn't allowed to use. Since every update from the page goes through that role, an **Update** to one of those releases failed before anything changed, for example: "The update couldn't start: CoderHelm's update role isn't allowed to use an AWS template feature this release needs. Nothing changed: your install stayed on v0.8.29." The releases after v0.8.31 use no transform, and CoderHelm's tests fail a release whenever a template uses one the deploy role can't. Press **Update** again once a newer release is out: it applies from the page as usual, with no step in the AWS console. Your data and the **KeepDataOnDelete** choice are unchanged.

On an install made with Launch Stack, the stack's **Events** tab in the CloudFormation console shows every step and the first error.

The terminal (installs from before native releases) prints the same guidance:

```text
The update to v0.8.0 deployed, but the install wasn't healthy afterwards, so it went back to v0.7.0. Your data is untouched.
What to do:
  1. See what fails and how to fix it: npx -y github:CoderHelm/coderhelm-platform doctor
  2. If a stack failed, its Events tab in the CloudFormation console shows the first error.
  3. Then try again: npx -y github:CoderHelm/coderhelm-platform update --to v0.8.0
  Auto-update skips this release until an admin updates to it by hand.
```

Rolling back from a hardened install to a release from before hardening needs an admin ([why](./security.md#rolling-back-past-hardening)).

## Roll back

**Settings, then System, then Roll back** (or `coderhelm-selfhost rollback`) deploys the release before the last successful update. To pick a version: `coderhelm-selfhost rollback --to v0.7.0`. Only a release this install ran before can be picked: an older release it never ran is refused, even though it is signed.

Away from a release that fails its health check (the watch found it, or the worker fails the check when you press **Roll back**), it is one press: no review and no confirmation of permission changes; it applies as soon as AWS has prepared it. If it would replace or remove data, the page lists that and asks once (`accept_data_changes` from the API).

Data written by a newer release stays. Releases only add fields to stored items, so an older release keeps reading them. CloudFormation also rolls a stack back by itself if a deploy fails partway.

## From the terminal

For installs from before native releases (an install made with Launch Stack updates as a stack update, above):

```sh
npx -y github:CoderHelm/coderhelm-platform update                # latest release
npx -y github:CoderHelm/coderhelm-platform update --to v0.8.0
npx -y github:CoderHelm/coderhelm-platform update --auto-rollback
```

The terminal update runs the same steps on your machine. It shows `cdk diff` and asks before deploying unless you pass `--yes`. It needs `cosign` or the GitHub CLI (`gh`) to check the signature, and refuses the release without one of them. (`--require-signature` is still accepted; it is always on.)

## Another machine

For installs from before native releases: the installer keeps your config and the installed version in SSM in your account (`/coderhelm-<stage>/installer/config` and `/state`, no secrets in either). To manage an install from a new machine:

```sh
npx -y github:CoderHelm/coderhelm-platform pull --stage prod --region us-east-1
```

## Release files

Each release (a `vX.Y.Z` tag) has, on its GitHub release page:

| File | What |
|---|---|
| `gateway.zip`, `worker.zip` | The Rust Lambdas, built for ARM64 |
| `mcp-proxy.zip` | The MCP proxy Lambda |
| `dashboard.tar.gz` | The dashboard (it reads its API location at runtime) |
| `source.tar.gz` | The repository at the tag, with `selfhost/release.json` (the version stamp) |
| `coderhelm-selfhost.tgz` | The installer |
| `install.sh` | The install script |
| `coderhelm.json` | The Launch Stack template: the parent stack, with the sha256 of every other file below |
| `coderhelm-native.tar.gz` | The nested stack templates (`stacks/<Part>.json`) and the code bundles (`assets/<hash>.zip`) that `coderhelm.json` pins |
| `models.json` | The models the release calls |
| `coderhelm-log-reader.yaml`, `coderhelm-log-reader-update.yaml` | The log reader role template, and its update |
| `SHA256SUMS`, `SHA256SUMS.sigstore.json` | Checksums, and their keyless signature |

The Launch Stack files are also in S3, written once by version: `https://coderhelm-public.s3.amazonaws.com/launch/<version>/coderhelm.json`, with `stacks/<Part>.json` and `assets/<hash>.zip` next to it. `https://coderhelm-public.s3.amazonaws.com/launch/latest.json` names the newest stable release, its `templateUrl` and the `templateSha256` of its `coderhelm.json`; `launch/beta.json` has the same shape and names the newest release of either channel.

Every artifact also has a GitHub build provenance attestation. To check a release yourself, see [Verify a release before launching](./updates-security.md#verify-a-release-before-launching) and [How updates are kept safe](./updates-security.md#check-a-release-yourself).
