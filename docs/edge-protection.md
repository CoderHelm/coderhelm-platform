# Edge protection

What stands in front of the hosted deployment's API, chat streams and fallback site. Everything is off until `edge` in `infra/config/hosted.prod.json` asks for it, and each step is its own deploy. Self-hosted installs have [an optional stack](./self-host/firewall.md) with the same rules.

## The parts

| Setting | Values | What it does |
|---|---|---|
| `edge.firewall` | `off`, `idle`, `count`, `block` | The web ACL (`infra/lib/edge/rules.ts`). `idle`: it exists, attached to nothing. `count`: everything goes through, what `block` would refuse is measured and logged. |
| `edge.apiFront` | `none`, `standby`, `live` | CloudFront in front of the API's domain. `standby`: the distribution exists, the domain still points at API Gateway. `live`: the domain points at the distribution. |
| `edge.originLock` | `off`, `observe`, `enforce` | The key CloudFront adds for the gateway (`services/gateway/src/middleware/origin.rs`). `observe`: a request without it is logged. `enforce`: it is refused. |

AWS WAF can't attach to an HTTP API, so the API needs CloudFront in front of it.

**Rules.** AWS's managed groups only count: they label requests, and one rule of ours refuses a fixed list of labels that read a path, a header or the caller's address. No rule that refuses reads a body, a query or a cookie, because code, SQL, traces and shell text are normal in all three. The limits per address: 200 sign-in requests, 20,000 webhooks, 10,000 of everything else, in five minutes. The gateway's own limits stay as they are.

**The key.** `lambda/front-door` makes it once (an SSM SecureString) and gives it to the distributions as they deploy. The gateway refuses a request without it only after that function confirms, seconds before, that every distribution in front is deployed and sending it. So a deploy, a rollback or a change by hand that takes the key off lets requests through instead of locking people out.

**The log.** `aws-waf-logs-<prefix>-api-waf`: only what our rules matched, 30 days, with credentials, cookies, signatures, the key and the query masked. Requests whose path holds a token are never logged. No request samples are kept, because they can't be masked the same way.

**The alarm.** `<prefix>-api-waf-refused-with-credential`: requests with a session, a token or a webhook signature are being refused, at least 20 in each of two 15 minute periods.

## Turning it on

One step per deploy. Before each, read what the step before it shows.

1. **Count on the streams and the fallback site.** `"edge": {"firewall": "count"}`. Way back: `idle`, then `off`.
2. **A distribution for the API, on standby.** Add `"apiFront": "standby"`. The domain doesn't move. Then compare both ways in:
   ```
   GITHUB_WEBHOOK_SECRET=... node scripts/edge-check.mjs --api https://api.coderhelm.com --front <ApiFrontDomain output of the API stack>
   ```
   It checks sign-in, tokens, preflights, caching, and that webhooks signed over their raw body still verify, with code and SQL in them and at 900 KB. Don't go on with any problem listed. Way back: `none`.
3. **The key, observed.** Add `"originLock": "observe"`. The gateway's limits per caller read the caller's address, and behind CloudFront only the key vouches for it, so `live` needs this first. Check that the distribution is deployed before the next step.
4. **Move the domain.** `"apiFront": "live"`. One Route 53 record changes, at a quiet hour. Then:
   - run the check again without `--front`;
   - watch the API's 4xx and 5xx, sign-ins, webhook deliveries, runners' polls and the streams for an hour.

   Way back: `standby`. API Gateway's own domain name stays in place, so the record alone decides; it takes effect within about a minute of the deploy.
5. **Read a week of counts**, then `"firewall": "block"`. In the log, every match on a request with a credential needs a reason. Way back: `count`.
6. **Refuse what didn't come through.** When the gateway's "didn't come through the front door" lines are only strangers, `"originLock": "enforce"`. Way back: `observe`.

Going back is one step at a time too, in the opposite order.

## What moving the domain changes

- CloudFront answers at most 60 seconds after a request reaches it by default quota, and here waits 35 seconds for API Gateway, whose own limit is 30. Nothing gets less time than before.
- The body, path, query, cookies and headers arrive as sent, except `Host`, which becomes the API's AWS name. The gateway doesn't read `Host`.
- Clients need TLS 1.2, as today.
- Nothing is cached or compressed on the way.

## Cost

AWS list prices, us-east-1: the web ACL with its eight rules and three groups about $16 a month, plus $0.60 for each million requests. CloudFront's requests and data transfer are within its monthly free amounts at today's traffic. Expect $40 to $50 a month in all at 20 million requests.

## What this doesn't cover

A firewall can't tell what a signed-in person may see, whether a token was stolen, or whether a ticket tries to mislead an agent. Those are checked where the data is: the gateway's sign-in, team and role checks, the signature on each webhook, and the limits on what a run may reach.
