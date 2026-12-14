# Self-host cost sections (held until billing goes live)

The docs site imports `docs/self-host/` only, so this file is not published. At go-live, move each section below into the page named in its heading, then delete this file. Until then, nothing about relay billing is shown to customers.

---

## For `docs/self-host/hybrid.md`: a "Cost" section after the parts table

## Cost

Self-hosted CoderHelm is free: no license key, no limits, nothing that can lock your install out of its own features.

The relay (CoderHelm's address, GitHub App event relay and token broker, Jira app relay, integration apps, and email through CoderHelm) is **$19 a month per install**, or $190 a year, plus tax where it applies. The first 30 days are free, with no card. It is included at no charge when the hosted team that pays for the install is on the Team plan. Installs that used the relay before billing started stay free.

**Setting it up.** In **Settings, System, Hybrid**, choose **Set up billing**. CoderHelm opens a page on app.coderhelm.com and the install shows a 6-digit code. Sign in, pick the hosted team that pays, and type the code. A team on Team links the install at no charge; a team on Free pays for it there. You can stop paying from that team's Billing page at any time; the relay keeps working until the end of the paid period, then for 30 more days.

**If it isn't paid**, only the relay stops. Everything else on your install keeps working, including GitHub sign-in through CoderHelm, support tickets and updates. Each part has a self-hosted alternative:

| Part | What stops | Use instead |
|---|---|---|
| GitHub event relay and tokens | Events aren't forwarded; runs that need GitHub wait on their step | Your own GitHub App (Settings, System, Hybrid, "Use my own GitHub App") |
| Jira relay | Jira events aren't forwarded | Your own Jira app or a plain Jira webhook |
| Integration apps | No new Notion, Confluence or Google Drive sign-ins (existing ones keep working until they expire) | Your own app for each provider |
| Email through CoderHelm | Sends are refused | Settings, System, Emails, "Send through my Amazon SES" |
| Your `name.coderhelm.com` address | Keeps working for 30 days, then shows a holding page; the name is released 60 days later | Your own domain, or the CloudFront address, which always works |

Runs never end because of this: a run that needs a token waits on its step and goes on by itself once billing is set up or the install switches to its own GitHub App. A run that waits a week goes to Needs you.

Installs on a release from before relay billing keep being served whatever their billing state; update to see the billing card.

---

## For `docs/self-host/index.md`: one paragraph under the overview

**Cost.** Self-hosted CoderHelm is free, with no limits and no license key. If your install uses CoderHelm's hosted address, GitHub App, Jira app or email (the relay), that's $19 a month per install, with the first month free and included for teams on Team. If the relay isn't paid, only the relay stops. See [Hybrid](./hybrid.md#cost).

---

## For `docs/self-host/faq.md`: a new question

**Is self-hosted free?**
Yes. Running CoderHelm in your own AWS account is free, with no limits and no license key. You pay AWS for what it uses and your model provider for model calls. Only the relay (CoderHelm's hosted address, GitHub App, Jira app and email for your install) costs $19 a month per install after a free month, and it's included when your hosted team is on Team. See [Hybrid](./hybrid.md#cost).
