# zz. `zz_a_person_approves_every_merge`

**What happened:** A ticket run finished with green checks and CoderHelm's own review approved the pull request. The base branch had no review rule on GitHub. For its own pull requests CoderHelm followed only the branch's rules and ignored the repo's setting that asks for a person's approval, so it merged the change before anyone had looked at it.

**The guarantee:** A pull request that CoderHelm or another app opened merges only after a person approved that change. No setting turns this off, and a branch without review rules changes nothing. Only a person's approval counts, never CoderHelm's own or another app's. If new code is pushed after the approval, a person approves again; bringing in the base branch alone doesn't need that. The merge call and the merge queue entry read the approvals again themselves just before GitHub is asked, and an approval list that can't be read means no merge.
