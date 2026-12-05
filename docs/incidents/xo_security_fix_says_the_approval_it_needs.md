# xo. `xo_security_fix_says_the_approval_it_needs`

**What happened:** CoderHelm opened a security fix pull request on a repository whose default branch requires one approving review, from someone other than the last pusher. CoderHelm opened the pull request and pushed every commit on it, so its own approving review could not count. GitHub held the merge as blocked, and nothing said so: the pull request, the run page and the security finding all read as waiting on CoderHelm. The same happened to an earlier fix for the same repository, which a person replaced with a pull request of their own.

**Why:** The security pass followed only the pull request's state and CI. It never read the base branch's rules, so a pull request that only a person's approval could merge looked the same as one about to merge.

**The guarantee:** While a security fix pull request CoderHelm opened is open, the security pass reads its base branch's rules (rulesets and classic protection) once. When they require approving reviews and no person has approved the head, it says exactly what is needed, once on the pull request ("Needs 1 approval from a person (repo rule).", marked so it is never posted twice) and once on each of its findings ("Needs 1 approval from a person (repo rule) on #N."). CoderHelm's own review never counts as a person's approval. A pull request it adopted is not read, and nothing is posted in a dry run.

**Where it's enforced:** `security_fixes::{approval_unread, approval_ask, APPROVAL_ASK_MARKER}` and `PrRef::person_approvals` in the common crate. The worker's `security_fixes::{track_prs, read_approval_rule}`. `merge_standing::approvals_required` and `review_actions::approval_state`.
