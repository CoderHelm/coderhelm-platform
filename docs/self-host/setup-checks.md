---
title: Setup checks and the install guide
description: How a self-hosted install reports its own setup, and how the browser install guide uses it. The contract for GET /api/setup/status and the GitHub App manifest landing.
order: 13
---

The [install guide](https://docs.coderhelm.com/self-host/install/) installs CoderHelm from your browser. It reads three things: the install's progress, which the stack reports to CoderHelm with a key only your browser holds (no emails, keys or account numbers; kept 14 days), your install's public `GET /api/setup/status`, and your install's GitHub App manifest landing. The last two go straight to your install, never through CoderHelm's servers. The hosted CoderHelm has neither route. If you accept analytics cookies in its banner, the page also counts page views with Google Analytics (origin and path only); nothing you type and nothing about your install is sent. If you reject them, Google's tag never loads.

## How the install guide works

1. **Launch.** The guide makes a CloudFormation quick-create link with your region, install name and email filled in, plus random values made in your browser:
   - a **progress ID** (16 characters) and, with hybrid, a **progress key** (40 characters, a hidden stack parameter). The guide registers the ID with CoderHelm along with the key's SHA-256, before AWS opens;
   - a **setup key** (40 characters), kept in your browser's storage and in the stack's parameters.

   Quick-create links ignore hidden (NoEcho) parameters, so both values appear in the stack's Parameters tab. The setup key works only once, only on your install, and only until a GitHub App exists.
2. **Progress.** The stack's Status resource (run by the install helper) reports each phase to CoderHelm (`PUT https://api.coderhelm.com/api/install-progress/<id>`, the key in the body): the phase (`deploying` when the stack starts, `done` at the end, `failed` if the first launch rolls back), a plain message with account numbers, ARNs and emails taken out, the release, the install name and region, and at the end your CoderHelm URL. The guide reads it back with the key; without it nobody can read or write it, and CoderHelm keeps it for 14 days. Nothing in your account is public. The private guide sends CoderHelm nothing, so it asks you to paste the URL from the stack's Outputs. Releases before this one wrote a public `status.json` to a bucket, `coderhelm-setup-<id>`: the install helper deletes that bucket on the stack's first update, and the guide reads the old file only while CoderHelm has no report for the ID.
3. **Checks.** Once the URL is known, the guide polls `GET <url>/api/setup/status` (below) and shows each check as waiting, passing or failing, with a fix.
4. **GitHub App.** The guide posts a GitHub App manifest to github.com with `redirect_url` set to `<url>/api/setup/github/callback` and `state` set to the setup key. GitHub sends the browser to your install with a one-time code. Your install exchanges the code for the app's keys, stores them in its own secret, restarts its services to read them and sends you back to the guide. The keys never leave your account.

## GET /api/setup/status

The guide's checks come from the install's public `GET /api/setup/status`, the same checks the CLI's `doctor` and the dashboard's setup checklist use. Its shape, codes, setup window and rate limit are documented in [Check your install](./check-your-install.md). The guide uses:

- `checks[]` (`id`, `label`, `status`, `code`, `required`) for `api`, `github_app`, `github_installed`, `models`, `email`, `domain`, `updates`, `admin` and, on a hybrid install, the `hybrid_*` checks (`hybrid_registered`, `hybrid_name`, `hybrid_github`, `hybrid_jira`, `hybrid_access`, `hybrid_relay`), each code mapped to one sentence and a fix; an unknown check shows by its label.
- `domain`: when you chose your own domain, the guide shows a Domain step between AWS and GitHub, checks until the code is `ok`, then follows the install to the domain (so the GitHub App gets the domain's URLs). The records to add are in Settings, then System. You can skip it and add the domain later there.
- `github_manifest_ready`: one click when true; the terminal command (`pull`, then `github-app`) when false.
- `setup_open: false` (someone has signed up): the install is shown as ready. A hybrid install with **Link through CoderHelm** on still reports `hybrid_jira` then, because linking a Jira site needs an install admin: the guide's Jira step follows it until `ok`.
- `POST /api/setup/hybrid/settings` (with the setup key, while nobody has signed up) takes `github_mode`, `sharing`, `jira_link` and `apps_mode` (`coderhelm` or `private`, the **Other apps** choice). The guide sends `jira_link: true` when **Use CoderHelm's Jira app** is on, so the install reports `hybrid_jira` from then on. For one release it also sends the older per-tool `apps` with the same meaning, so an install on an earlier release takes the choice too.

The answer carries no ids or URLs, so the guide makes its own links: the Bedrock console for the region it launched in, the models a new install calls (the release's defaults with the region's inference profile prefix), the SES console for that region, and `https://github.com/apps/<slug>/installations/new` from the slug the manifest landing hands back.

## GET /api/setup/github/callback

GitHub's manifest flow lands here with `code` and `state`. The install:

1. refuses when a GitHub App is already stored (`exists`), or when `state` is not its setup key (`bad_state`);
2. exchanges the code at `POST https://api.github.com/app-manifests/{code}/conversions` (`github_refused` when GitHub says no; codes last one hour and work once);
3. stores `github_app_id`, `github_private_key`, `github_webhook_secret`, `github_client_id`, `github_client_secret` and `github_app_slug` in its secret and deletes the setup key (`store_failed` when it cannot);
4. asks the updater to restart the gateway, streaming and worker functions (`refresh_secrets`) so they read the new keys;
5. redirects to `SETUP_RETURN_URL` (default `https://docs.coderhelm.com/self-host/install/`) with `?github=<outcome>&app=<slug>`, where the outcome is `created`, `created_restart_needed` or one of the errors above.

## Where it lives

- Manifest landing: `services/gateway/src/routes/setup.rs`
- Setup checks: `services/gateway/src/routes/setup_checks.rs`
- Launch Stack template: `coderhelm.json`, built for each release by `infra/lib/native/` (the parent in `parent.ts`) and published to `s3://coderhelm-public/launch/<tag>/coderhelm.json` by the release workflow
- The stack's custom resources (progress file, setup key, release copy): `lambda/native-helper/handler.py`
- Install guide: `docs/app/self-host/install/` in the CoderHelm/coderhelm repository
