# Firewall (optional)

CoderHelm can put a firewall (AWS WAF) on your install's CloudFront distribution. It is a separate CloudFormation stack that an AWS admin creates. It is off until then, for two reasons: AWS bills it monthly, and an install's own roles may not write to AWS WAF, so no update can add it for you.

If your company already attaches its own web ACL, keep it. You don't need this one, and nothing here replaces yours.

## What it does

- **Refuses known attacks**: paths that scanners try, attack strings in a header or a path, and addresses on Amazon's list of bad ones.
- **Limits each address** to 200 sign-in requests, 20,000 webhooks and 10,000 other requests in five minutes.
- **Refuses oversized requests**: 100 KB or more for sign-in, 11 MB or more anywhere.
- **Adds a key to what CloudFront forwards to the API**, so CoderHelm can tell a request that came through CloudFront from one sent straight to the API's AWS address.

It never refuses a request for what its body, query or cookies say. Code, diffs, SQL, stack traces and shell commands are normal in tickets, chat and webhooks, so rules that read those only count.

A firewall doesn't replace the rest: it can't see what a signed-in person is allowed to do, whether a token was stolen, or whether a ticket tries to mislead an agent. CoderHelm checks those itself ([security model](./security.md)).

## Add it

You need an AWS admin and the install's CloudFront distribution ID (CloudFront console, or the web stack's resources).

1. In the CloudFormation console, in **us-east-1**, create a stack from this template, with your release's version (as in Settings, then System) in the address:
   ```
   https://coderhelm-public.s3.amazonaws.com/launch/<version>/coderhelm-firewall.json
   ```
   The same file is on the GitHub release, listed in its signed `SHA256SUMS`. The stack goes in us-east-1 even when the install runs in another region: CloudFront's firewall lives there.
2. Fill in **DistributionId**, and **Install** and **InstallRegion** if they differ from the defaults. Put an address in **AlertEmail** to hear about problems, and confirm the email AWS sends.
3. Leave **FirewallMode** on `count` and **OriginLock** on `observe`. Nothing is refused yet.
4. After a week, read the log group named in the stack's outputs. When it holds only what should be refused, update the stack with **FirewallMode** `block`. Then, if the gateway's log has no "didn't come through the front door" lines you recognize as yours, set **OriginLock** to `enforce`.

To go back, set the two settings to `count` and `observe`, or delete the stack.

## Your own web ACL

- The stack attaches the firewall only when nothing is attached. If a web ACL is there, it stays, and the stack's **Status** output says so.
- If someone takes the firewall off, or attaches another one, that stays too. You get one email about it. To attach it again, update the stack and change **Attach** to any new value.
- Every change the stack makes to the distribution sends back the settings it just read, and AWS refuses it if anyone changed them in between.
- An update of CoderHelm never names a web ACL. If an update takes the key off the distribution, CoderHelm stops refusing requests that lack it within about 30 seconds, and the stack puts the key back within the hour.
- Deleting the stack takes off the firewall if it is this one, and the key.

## The log and the alarm

The log keeps only what the rules matched, for 30 days. Sign-in headers, cookies, API keys, webhook signatures and everything after the `?` are masked. Requests whose address holds a token (some webhooks, links in emails) aren't logged. Callers' IP addresses are in it.

One alarm: requests that carry a session, a token or a webhook signature are being refused, at least 20 in each of two 15 minute periods. Either a rule is wrong for your traffic (go back to `count`) or someone is attacking with credentials.

## Cost

About $15 a month plus $0.60 for each million requests, billed by AWS. Logs beyond the amount AWS includes are billed as CloudWatch Logs.
