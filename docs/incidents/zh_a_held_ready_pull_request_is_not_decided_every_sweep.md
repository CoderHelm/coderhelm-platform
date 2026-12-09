# zh. `zh_a_held_ready_pull_request_is_not_decided_every_sweep`

**What happened:** A finished test-fix run woke 100 to 200 times a day for days with nothing new on it. Its pull request had been marked ready so the checks that skip drafts would run, and was held because those checks were skipped on its head. The draft sweep only peeked at a held pull request to see whether it was still a draft, and a pull request CoderHelm marked ready is not a draft by design, so every peek ended in a full decision, every 15 minutes and again a minute later whenever GitHub's budget had made a pass wait.

**The guarantee:** A held pull request that is open, not a draft, on the head its hold was decided on, and held by CoderHelm's own marking it ready, is left alone by the sweep until its head moves, it closes, the code that decided it changes, or its hold is an hour old. A wait is still decided each sweep, since that is how it ends.
