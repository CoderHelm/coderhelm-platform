# Billing: the manual verification script

Run once by hand on the hosted deployment in **Stripe test mode**, after every
billing pull request is merged and before go-live. It proves the parts the
automated tests can't reach together: the real dashboard, the real Payment
Element, real email and the real webhook. Each step names the screenshot the
billing shot spec saves (`dashboard/e2e/billing-shots.spec.ts`, `V-xx`), to
compare with what you see.

Use invented names only, here and in anything you write down: the team
"Verify Co", people such as "Dana Lee". Write down no ids, keys or amounts
from the Stripe account.

Before you start:

- The deployment runs with test keys (`stripe_mode=test`); nothing here can
  charge a real card. Live mode needs the owner's explicit go-ahead and is not
  part of this script.
- `BILLING_FLAGS.enforced` stays `false`. Only platform admins see Billing, so
  sign in as a platform admin, on a team you create for this.
- Cards are Stripe's public test cards: 4242 4242 4242 4242 (pays),
  4000 0027 6000 3184 (asks the bank to confirm every time).

## Steps

| # | Do | Expect | Shot |
| --- | --- | --- | --- |
| 1 | Create a new hosted team "Verify Co" (not internal). Open Settings, Billing. | Free plan; meters 0 of 25 runs, 0 of 100 reviews, 0 of 2 repositories. | V-01 |
| 2 | Without a model key, start a run. Then add a test Anthropic key in Settings, AI models. | The run waits with "Connect your model provider" and the banner shows; once the key is saved the run starts by itself. | V-02, V-03 |
| 3 | Upgrade to Team, monthly, with 4242 and a full address in a state where the test account has a tax registration. | The summary shows a tax line before paying; the Pay button's total equals the summary's; success; the plan card says Team. The "You're on CoderHelm Team" email arrives, in the design of every CoderHelm email, from "CoderHelm Billing", replies going to support. | V-04, V-05 |
| 4 | Open Invoices. Open the invoice; download the PDF; choose Send to billing email. | The invoice is Paid and shows its tax; the PDF opens; the "Invoice ... from CoderHelm" email arrives. | V-06 |
| 5 | Replace the card with 4000 0027 6000 3184. | The bank's confirmation opens; after it, the new card is on the page and "Card for CoderHelm changed" arrives. | V-07 |
| 6 | Switch to annual. | The preview's amount equals what is charged; "Verify Co is now on Team, annual" arrives. | V-08 |
| 7 | Time-based flows: renewals, failed payments and retries, day 14 and day 44, the annual renewal notice, the relay's free month. | Not done by hand: the Stripe test clock suite proves them on the CI account. Read the latest green nightly `@stripe` run and link it here. | |
| 8 | Cancel at the end of the period, with a reason. Keep Team. Cancel again. | Chips change each time; "Team ends on ...", "Team will keep renewing" and "Team ends on ..." arrive, once each. | V-09, V-10 |
| 9 | As staff, on the admin page for Verify Co: refund the annual charge in full and cancel now. | The customer's invoice shows Refunded; "Refund of ... from CoderHelm" arrives. | V-11 |
| 10 | As staff, mark Verify Co internal. | Billing shows only the internal line; the gateway metric `billing.stripe_calls` for the team stays flat afterwards. | V-12 |
| 11 | On the beta self-hosted install, open Settings, System, then `/settings/billing`. | "Self-hosted: free"; the billing page says so; nothing is limited; no request goes to Stripe. | V-13 |
| 12 | On a test self-hosted install: turn on a relay part; link it to a Free test team and pay $19 with 4242; stop paying; as staff set the install to `stopped`; then restore it. | The free month card; the paid state; at stop, GitHub events stop with the banner and the alternatives; restore brings them back and "CoderHelm's relay is back" arrives. | V-14 to V-17 |
| 13 | Open a support ticket from Verify Co while it is on Team. | The staff queue shows the Team chip and sorts it with paid tickets. | V-18 |

## Every email, once

For each email that arrived above, check:

- it came once (a second webhook delivery or sweep never sends it again);
- it says "CoderHelm", never the company's legal name;
- light and dark both read well in your mail app, and on a phone;
- red appears only when something went wrong, amber only when something
  waits on you, and there is one button;
- its button opens the right page of the dashboard.

The goldens of every billing email, with invented data, are in
`services/common/src/mail/golden/billing_*.html` (open one in a browser) and
`.txt`.

## When something fails

Stop, write down the step and what you saw (no ids or amounts), and open an
issue with the label `billing`. Don't change Stripe settings, the deployment's
secret or `BILLING_FLAGS` to get past a step.
