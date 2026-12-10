# zz. `zz_waits_past_their_deadline_move_on`

**What happened:** Runs rested for days on a wait nobody moved: a question nobody answered, a pull request in conflict, a review asking for changes, an approval that never came. Only draft holds and check waits had a deadline, so these waits had no end.

**The guarantee:** Every such wait has a deadline and a next step. A conflict is tried again by merging the base into the branch (never a reset), a review is asked for again, a person is reminded once, and what is still waiting after that is handed to the team with a note on the pull request. Following the steps always reaches the team, and a wait that has ended leaves no record. The team's open waits are listed oldest first for admins.
