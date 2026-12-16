# zz. `zz_a_given_sprint_runs_one_after_another`

**What happened:** People gave CoderHelm a sprint ticket by ticket, then waited for each to merge before giving the next. Giving several at once started them all together, and a ticket that failed left the rest waiting on it.

**The guarantee:** "Give the sprint to CoderHelm" gives the tickets once, in Navigator's order, and each one after the first waits for the one before it to merge: the order rule a person can write by hand, held by the same hold. A ticket whose run failed or was stopped doesn't hold the rest: the queue's rule on it goes and the ticket is flagged. A team token limit or a person's pause holds the queue's tickets and says so on the run page. The gives are For you's give, so a ticket never gets a second run.
