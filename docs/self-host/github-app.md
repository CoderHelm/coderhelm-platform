---
title: The GitHub App
description: How the install guide or the command line creates your own GitHub App with one click, what it may do, and how to replace it.
order: 4
---

Your install uses its own GitHub App, owned by your account or organization. CoderHelm's hosted app is never involved.

## Creating it

With Launch Stack, the [install guide](https://docs.coderhelm.com/self-host/install/) creates it in its GitHub step, with the one-time setup key the stack stored for it ([how](./setup-checks.md#how-the-install-guide-works)). From the command line, `deploy` runs this for you the first time. To run it on its own:

```sh
npx -y github:CoderHelm/coderhelm-platform github-app             # under your account
npx -y github:CoderHelm/coderhelm-platform github-app --org acme   # under an organization
```

It uses GitHub's [manifest flow](https://docs.github.com/en/apps/sharing-github-apps/registering-a-github-app-from-a-manifest):

1. The command starts a page on `127.0.0.1` and opens it. The page sends GitHub a description of the app: its name, your URLs, the permissions and events below.
2. GitHub shows the app. Change the name if you like, then press **Create GitHub App**.
3. GitHub redirects back to the local page with a one-time code (valid for an hour, checked against a random state value).
4. The command trades the code for the app's id, private key, webhook secret and OAuth client, and writes them into your deployment's secret in Secrets Manager. They are never printed or saved anywhere else.
5. It redeploys the three Rust functions so they read the new keys, and prints the link to install the app on your repositories.

## What the app may do

| Permission | Access | Why |
|---|---|---|
| Contents | write | Read code; push the branch with its changes |
| Pull requests | write | Open and update pull requests; post reviews |
| Issues | write | Read assigned issues; post progress |
| Checks | write | Read CI results to fix failures; show the "CoderHelm review" check on a pull request's commit from the moment CoderHelm accepts anything on it (a push, a reply, a re-review, an edited description), saying what it is doing, until it ends, linking to the session page; a reply that is only answered leaves the commit showing the standing verdict |
| Actions | read (write optional) | Read workflow runs and logs. Read is required; write is optional and only lets CoderHelm start a workflow with `workflow_dispatch` (setup checks name it once for the install, under Starting workflows). Without it, CoderHelm adds the label that starts a workflow where the workflow has one, and end-to-end results are read from the checks, runs, comments and published report, never handed to a person on a pull request |
| Commit statuses | read | CI that reports statuses instead of checks |
| Workflows | write | Change workflow files when a task asks for it |
| Metadata | read | Repository list and details |
| Email addresses (account) | read | The email of a person who connects their GitHub account |
| Dependabot alerts | read | Security fixes read Dependabot's alerts for a repository. Optional: without it they use OSV and GitHub's advisories only |
| Deployments | read | What shipped where and when, from GitHub's deployments and their statuses. Optional: without it this is worked out from workflow names |
| Repository security advisories | read | A repository's own security advisories and private vulnerability reports, for security fixes. Optional: without it those aren't seen |
| Code quality | read | GitHub's code quality findings on the changed files, as context for reviews. Optional: without it reviews don't see them |

Every permission marked optional can be missing: setup checks warns about it and names the feature it limits, never fails, and CoderHelm keeps working without it.

Events: issues, issue comments, pull requests, reviews, review comments, review threads, pushes, check runs, check suites, workflow runs, repositories, deployment statuses, Dependabot alerts and security advisories. Dependabot alerts and security advisories are for security fixes, and deployment statuses are for Navigator (where each change is deployed); all three are optional.

An app created before Navigator lacks the **Deployment statuses** event. Setup checks warns about it, never fails: Navigator then sees deploys from deploy workflow runs alone (a workflow whose name says staging or production), and a deploy that only reports through GitHub deployments shows as unknown. To add it, open the app's Permissions and events page, subscribe to **Deployment status** (it needs the Deployments: read permission the app already asks for), save, and accept the change on each installation.

You can remove **Workflows: write** in the app's settings if CoderHelm should never touch workflow files; pushes that change them will then fail.

An app created before security fixes keeps working without **Dependabot alerts: read** and the `dependabot_alert` and `security_advisory` events. Setup checks warns about them, never fails: security fixes then read OSV and GitHub's advisories, and see Dependabot's alerts once you add the permission and the events on the app's Permissions and events page and accept them on each installation. Dismissing a finding in CoderHelm also dismisses its Dependabot alert only when the app has **Dependabot alerts: write**; with read it is recorded in CoderHelm only.

With CoderHelm's hosted app (hybrid installs), each token asks only for the permissions your installation has granted: one added to the app later is left out until an owner accepts it on the installation, and a token never fails for it. Accepting it takes effect within an hour, when the next token is issued.

An app created before CoderHelm asked for **Actions: write** keeps working with **Actions: read**. Setup checks warns about it once, on the install's setup page, never on a pull request: set Actions to write on the app's Permissions and events page and accept the new permission on each installation. Until then CoderHelm starts workflows through their labels where they have one (adding a label needs only pull request write).

An app created before CoderHelm asked for **Checks: write** keeps working with **Checks: read**: reviews are posted as before, but pull requests don't show the "CoderHelm review" check. Setup checks warns about it until you set Checks to write on the app's Permissions and events page and accept the new permission on each installation.

## URLs it uses

| GitHub setting | Value |
|---|---|
| Homepage | your URL |
| Webhook | `<your URL>/webhooks/github` |
| Callback (connect GitHub account) | `<your URL>/auth/github/callback` |
| Setup URL | `<your URL>/settings/github/` |

If your URL changes (you add a domain later), update these in the app's settings on GitHub.

## Replacing it

```sh
npx -y github:CoderHelm/coderhelm-platform github-app --force
```

creates a new app and replaces the keys. Uninstall the old app from your repositories and delete it on GitHub.

## GitHub Enterprise Server

GitHub Enterprise Server can't create apps from a manifest. Create the app by hand with the settings above, generate a private key, then store it:

```sh
export GITHUB_WEBHOOK_SECRET=...   # the webhook secret you chose
export GITHUB_CLIENT_SECRET=...    # from the app's page
npx -y github:CoderHelm/coderhelm-platform github-app \
  --app-id 123456 --client-id Iv1.abc --private-key-file ./app.pem
```

Secrets come from the environment, never the command line. CoderHelm currently calls `api.github.com`, so running against an Enterprise Server host is not supported yet.
