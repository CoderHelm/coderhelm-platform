# zj. `zj_a_reviewed_commit_is_never_paid_for_twice`

**What happened:** About two thirds of the review spend on one install over nine days was review of commits that had already been reviewed. A new reviewer build sent every standing request for changes back to the reviewer through the review sweep (a few per team per tick, once per build, weekends included) and let a push, a label or a handoff review the same commit again. A person who kept rewording one pull request's description started dozens of reviews of one commit.

**The guarantee:** A commit CoderHelm reviewed is reviewed again only because a person asked (the re-request button, a reply) or because the review didn't finish. A reviewer change never starts a paid review of a reviewed commit: an automatic trigger returns the standing verdict whichever reviewer build wrote it, and the review sweep leaves it alone. An edit of the description alone never starts a review; the next push or a re-review ask reads the description as it is then.

**Where it's enforced:** `worker::passes::review_policy::start` (a verdict of another build still stands), `worker::passes::review_sweep::again` (only a review that didn't finish is sent again), `worker::passes::review_gate::decide` (a description edit is not a review trigger) and the gateway's `pull_request` `edited` handling (nothing queued).
