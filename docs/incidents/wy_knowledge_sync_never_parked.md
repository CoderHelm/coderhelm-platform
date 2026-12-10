# wy. `wy_knowledge_sync_never_parked`

**What happened:** A knowledge base's CMS source showed "1 problem · pages already brought in stay searchable" and "Raise the monthly token limit in Settings, or wait for next month." There was no Retry button and nothing said it would go on by itself, so it read as stuck. The team's monthly token limit really was reached, almost all of it by model calls; the sync's embeddings were a small part of the count and cost cents, yet they were what got refused.

**What the code did:** The scheduled sweep never skipped a stopped source: it starts every registered source whose time has come, whatever its status, and a budget stop was due again a quarter interval later. But each of those looks listed the source and fetched items only to stop again, the page said none of it, saving a higher limit started nothing, and a passing stop waited the same fixed time after every failure.

**The guarantee:**

- Knowledge syncs have an embedding allowance of their own (`limits::EMBEDDING_TOKENS_PER_MONTH`, or the team's number in its Knowledge settings), counted from the month's embeddings alone. Model calls never use it up, and it never waits on the model token limit: a first fix kept a 10 percent share of that limit for embeddings, and a large base passed the share in a day and stayed stopped until the month turned.
- A budget stop says why and the day it resumes by itself ("Resumes by itself on April 1, or as soon as the allowance is raised in the Knowledge settings"). It looks for room every `BUDGET_RECHECK_SECS`, and never later than the start of the month, without asking the provider for anything while there is none, so it goes on as soon as there is room.
- Raising the embedding allowance in the Knowledge settings starts every budget-stopped source at once (`resume_budget_stopped`).
- A passing stop (a timeout, a 5xx, throttling) backs off: a minute, then twice as long each stop in a row, up to a quarter of the source's interval. The worker queues that retry itself; the sweep is the backstop for longer waits and for a sync whose hold ran out.
- Every stop leaves the source due again, and the page says when ("Retrying at 3:40 PM"), with a Retry button in the problem box and on the source that starts a sync now and shows how it went.
