---
title: Email
description: How CoderHelm sends email from your AWS account with Amazon SES, and how to leave the SES sandbox.
order: 7
---

A self-hosted install sends the emails it needs, and nothing else until you turn it on. It sends them through Amazon SES in your account, from `email.from`, or, if you choose, through CoderHelm's mail service (see [Send through CoderHelm](#send-through-coderhelm)). It never emails a CoderHelm address.

## Which emails it sends

**Settings, Emails** (install admins) lists them all.

| Email | Kind | Why |
|---|---|---|
| Sign-up codes and password resets | Essential | Nobody can verify their address or get back in without them. Amazon Cognito makes, sends and checks them inside your install. |
| Team invites | Essential | The only way an invited person learns how to join. |
| Plugin approval requests | Essential | A named approver must approve a plugin draft before it publishes. |
| Knowledge source sign-in alerts | Essential | Tells admins a knowledge source stopped syncing. |
| A CoderHelm change went wrong | Essential | Tells admins when a change CoderHelm made was reverted, caused an incident or was closed as wrong: which change, what happened and what CoderHelm did about it. At most once a week, and never in a week when every change it checked was fine. |
| CoderHelm back on its standard budget | Essential | Tells admins when too many of CoderHelm's changes went wrong, so every agent works on its standard budget until fewer go wrong or an admin lifts the hold. That week's check comes in the same email. |
| Token limit warnings | Essential | Tells the team at 80% and 95% of a monthly limit, once each a month, with the day it runs out at this pace, and when it is reached. Runs that reach it pause and go on by themselves. Each person can turn these off. |
| Support ticket updates | Essential | Replies and status changes on tickets someone filed. |
| Webhook endpoint turned off | Essential | Tells a team's admins when CoderHelm stopped sending to an endpoint that failed for days. |
| Two-factor lockout alerts | Essential | Tells admins and owners when someone's two-factor sign-in was paused after too many wrong codes. |
| Two-factor sign-in required | Essential | Tells people without a second factor that an admin now requires one, before their next sign-in is held. |
| Two-factor sign-in reset | Essential | Tells a person an admin reset their second factor, so a reset they didn't ask for doesn't go unnoticed. |
| Update notices | Essential | New releases, finished or failed updates, address changes, to install admins. |
| Test email | Essential | Only when an admin presses **Send test email** in Setup. |
| Weekly summary | Optional, **off** | The Monday email with each team's week. |
| Welcome email | Optional, **off** | A short hello after someone signs up. |

Optional emails stay off until an install admin turns them on in **Settings, Emails**; no redeploy is needed. `integrations.weeklySummary: true` in the config starts the summary on instead. Each person can still turn emails off for themselves in **Settings, Notifications** or with an email's unsubscribe link. The hosted CoderHelm service is unchanged: its weekly summary goes to everyone who hasn't unsubscribed.

## The identity

The deploy creates an SES identity for `email.identity` (by default the domain of `email.from`):

- **A domain:** SES shows three DKIM CNAME records in the console (**SES, Identities, your domain**). Add them where its DNS is hosted (Route 53 included): CoderHelm never changes your DNS.
- **One address** (`"identity": "coderhelm@example.com"`): SES emails it a confirmation link. Good for trying CoderHelm out.
- **null:** you manage the identity yourself.

The install guide's **Optional setup** list and **Settings, This install, Install checks** check it; see [Install checks](#install-checks).

## Leaving the SES sandbox

New AWS accounts are in the SES sandbox: email only reaches verified addresses, at most 200 a day. Request production access in the SES console (**Account dashboard, Request production access**), saying CoderHelm sends transactional email to your own team. The doctor (`coderhelm-selfhost doctor`) and **Settings, then Setup** tell you which mode you are in and print the DKIM records to add.

## Sign-up and password emails

Sign-up codes and password resets come from Amazon Cognito. Until `email.cognitoUsesSes` is true, Cognito sends them from its own address (`no-reply@verificationemail.com`), limited to 50 a day. Once your SES identity shows **Verified**, set:

```json
"email": { "from": "coderhelm@example.com", "cognitoUsesSes": true }
```

and deploy again. Turning it on before the identity is verified makes the deploy fail, because Cognito checks the identity.

## Install checks

**Settings, then Setup** has four email checks, each with its fix:

| Check | What it says |
|---|---|
| `email_sender` | Which sender is used (CoderHelm's mail service, or your SES from `email.from`) and the last successful send. Through CoderHelm: whether your install is registered and verified, whether CoderHelm paused its email, and today's count against the day's quota. |
| `email_identity` | Whether the sender is verified, with DKIM, SPF (SES's custom MAIL FROM domain, when you set one) and DMARC (the `_dmarc` record of the sender's domain, looked up through your install's own DNS resolver). The identity can be the domain or the one address `email.identity` names. Through CoderHelm, the same for CoderHelm's sending domain. |
| `email_sandbox` | Whether your AWS account is still in the SES sandbox, where email silently reaches only verified addresses. Not shown when sending through CoderHelm. |
| `email_cognito` | Who sends sign-up codes and password resets: Amazon Cognito's own address (about 50 a day; turn on `email.cognitoUsesSes`) or your SES. |

The install guide (`GET /api/setup/status`) shows one `email` check, never blocking, with a precise code: through CoderHelm `relay_ok`, `relay_not_registered`, `relay_unreachable`, `relay_unverified`, `relay_paused`; through your SES `ok`, `not_configured`, `identity_missing`, `identity_unreadable`, `identity_unverified`, `dkim_pending`, `sandbox`, `account_unreadable`.

It used to answer `unknown` whenever any read failed. Three things led there on a working install: it asked SES for the sender's domain even when the identity is one address, it judged an install that sends through CoderHelm (no SES sender at all) on SES, and an account it couldn't read looked like everything else. Each now has its own code and fix.

## Sender name

An install admin sets who email says it is from in **Settings, Emails, Sender name**, without an update:

- **Sender name** is the whole name on mail sent through your own Amazon SES, as typed (`Acme Robots`): one line, at most 64 characters, no quotes or angle brackets.
- **Organization name** names your install on mail sent through CoderHelm: the From name is `Acme CoderHelm` and subjects start with `Acme CoderHelm: `. It follows the rules in [Send through CoderHelm](#send-through-coderhelm), and CoderHelm checks it again on every email. Left empty, the sender name is used without a trailing "CoderHelm".

Both win over `email.fromName` and `email.organization` in the config; cleared, those apply again. The page previews the From line and a subject for the route in use. Sign-up codes and password resets come from Amazon Cognito, which keeps the config's sender.

## What was sent

**Deliveries** counts email by kind (sign-in and invites, password resets, run and review notices, the weekly summary, alerts): sent, delivered, bounced, complaints and rejected, from Amazon SES's own events, for either sender. See [Deliveries](./deliveries.md#email).

## Templates

The email templates are created by the email stack with your URLs filled in. `email.logoUrl` and `email.privacyUrl` change the header logo and the footer link.

## Links in emails and messages

Every link CoderHelm sends from your install points at your install: emails (run results, invites, approvals, the weekly summary and its unsubscribe link), Slack and Teams cards, Jira comments and GitHub comments all use your own address. The header logo loads from your install (`<your address>/favicon.svg`) unless you set `email.logoUrl`, so opening an email never calls CoderHelm's servers. Support and "reply to unsubscribe" go to `email.supportInbox` (by default `email.from`), never to CoderHelm support. The only coderhelm.com links left are the public docs on docs.coderhelm.com.

If the install doesn't know its own address (no `APP_URL` and `API_URL`, and the CloudFront address not yet readable from SSM), links stay relative rather than pointing anywhere else, the services log an error at start, and **Settings, then Setup** fails **Web address answers** until a deploy sets it.

## Send through CoderHelm

If you'd rather not set up SES (verifying a sender and leaving the sandbox), an install registered for [hybrid](./hybrid.md) can send its email through CoderHelm's mail service instead. Choose **Through CoderHelm** in **Settings, Emails**, or in the install guide's **Optional setup**, or set `"email": { "transport": "coderhelm" }`. It is off unless you pick it, and it applies to every email the install sends (invites, approvals, alerts, update notices, and the optional ones you turned on). Sign-up codes stay with Amazon Cognito inside your install: CoderHelm never sees them.

If CoderHelm's mail service can't be reached, the email fails and shows in **Settings, Webhooks, Deliveries** and **Settings, This install, Install checks**. Nothing is sent another way instead.

**What CoderHelm sees:** each recipient's address, the template id and its parameters (in the weekly summary: names, the week's and the week before's counts, and the titles, repositories and run links of what merged and what waits on someone). It keeps only delivery metadata after sending: the template id, a shortened address (`d***@example.com`) and whether it was delivered, for 3 days. It never keeps the email itself.

**How it works:**

- Your install sends a template id and its parameters, signed with its registration secret, never a subject or HTML. CoderHelm writes the email from its own templates.
- Mail comes from `notifications@notify.coderhelm.com` with your organization as the name (`Acme CoderHelm`, from `email.organization`), else your install's own domain or CoderHelm name (`acme CoderHelm`), else plain `CoderHelm`; never the `*.cloudfront.net` address. A name that reads as CoderHelm itself (support, billing, security and similar words) is skipped. Subjects start with the same name (`Acme CoderHelm: update to v0.8.0 needs your OK`). Reply-To is the install's first admin when they are a listed admin, so replies reach a person. The footer names your install and its admin.
- Every link in the email goes to your install's own verified address: its CloudFront address, its CoderHelm name, or its own domain once CoderHelm has reached your install over HTTPS on that name (DNS and certificate working) and the domain name doesn't read as CoderHelm's own. Your install asks for that by itself the first time it needs it, and the proof counts for a week at a time.
- Every email has the same layout: CoderHelm's name and your organization at the top, one button for the main action (other links are plain links under it), and a short footer that names your install. It reads well on phones, in dark mode and in Outlook, and comes with a plain-text part. The weekly summary puts what waits on someone first (each item linked to its run), then the week's numbers with the change since the week before, then what merged, grouped by repository. Its unsubscribe and email settings links are small links in the footer.
- An install from before this layout sends the weekly summary without the items and the week before's counts; it still reads in the new layout. An install sends the older form by itself when CoderHelm's mail service doesn't know the newer parameters yet.
- It only sends to your install's people and pending invites, listed by an install admin, at most 50 new addresses a day, 30 emails a minute and 500 a day (100 a day for the first 14 days after your install proves its address).
- An address that bounces or marks an email as spam gets nothing more. Too many bounces or complaints pause email for your install, and your install admins are told.

See [Threat model](./hybrid.md#email-threat-model) for what each of these protects against.
