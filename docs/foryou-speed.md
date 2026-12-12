# For you: what the first paint waits on

For you answers in two parts so the page never waits on a slow system.

**`GET /api/foryou`** is the page itself: pull requests, runs, the sprint,
suggestions. Everything in it that doesn't depend on another read is read at
once, and an outside read (Jira through the team's Jira app, GitHub for owners,
changes since a review and a repository's tests) is held to three seconds. A
read that doesn't answer is named in the page's `sources` ("Jira couldn't be
reached: it didn't answer in time") and the rest of the page is shown.
The gateway logs one `For you read` line per page with the milliseconds each
step took (`steps=link=.. reads=.. prs=.. signals=..`).

**`GET /api/foryou/stuck`** is what Navigator finds stuck for the person. It
reads the board, the history and the stored facts, which takes seconds, so it is
its own request that the page makes after it has painted. It answers from the
kept read at once (`as_of`, `stale`); `?fresh=1` asks Navigator again.

## Kept reads

`foryou_cache.rs` keeps two kinds of reads in the settings table (`FYCACHE#`
rows), so every gateway instance sees them, not only the one that made them:

- the Jira app's answers (the sprint, the tickets that mention the person),
  under the Jira transport;
- the person's stuck slice.

A kept read under 45 seconds old is used as it is. An older one, up to 30
minutes, is shown with its age and the page asks again right after
(`kept.stale`, `?fresh=1`). Past 30 minutes it isn't shown. A webhook marks the
reads it touches as old: a pull request, check or run event marks the stuck
slice, a Jira event marks the Jira answers and the stuck slice. What a person
does on the page (giving a ticket) drops them.

## The page

The dashboard paints from the first request and fills the rest in as each part
arrives: a loading line for Navigator, plans and findings, then their rows. A
page that hasn't changed is read less often (every 15 seconds, backing off to a
minute); the slow parts are read on every fourth look.

## The order

`GET /api/foryou` carries its own order beside the lists, made by
`routes/foryou_turns.rs`: `next` (the one thing to do first and why it is
first), `groups` (Yours now, Waiting on others, With CoderHelm, each thing
once, three or more security findings as one row), `counts` (with the sentence
under the page's title) and `folded` (the sections below, each with its line).
The stuck slice last kept is ranked with the rest, so Navigator is never asked
on this path; the answer's `version` includes it, so a poll sees a new slice.
The dashboard shows this order, the side menu counts it, and the MCP server's
`for_you` tool answers with it in short. The dashboard orders the page itself
only for an older server, or for the moment it knows more than the answer (a
row just put away, a card held under the pointer, rows read after it).
