# zy. `zy_a_gated_check_is_named_and_a_long_wait_flagged`

**What happened:** A run finished with its pull request open while two checks were still in progress, one of them a deployment held for an environment's approval. The page showed a pulsing dot and "waiting to start" for it, so a person could not tell a queued check from one that needs a person in GitHub, and nobody was told it had waited longer than the repository's checks usually take.

**The guarantee:** A check held for approval counts as pending and is named as waiting for approval in GitHub, with its environment. The check wait follows the webhooks and is cleared when the last check finishes. A wait past the repository's usual check time is flagged once, with what to do.
