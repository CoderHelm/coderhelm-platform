# zm. `zm_two_attempts_never_exceed_the_earned_budget_or_outrank_ci`

**What happened:** Nothing yet, by design. Trying a risky ticket twice is the same shape as the Dec 7 loop if nothing bounds it: more runs on one change, each with a fresh budget, picked by a judge that grades work CoderHelm made. Letting a strategy name its own model is the same kind of risk if it can name one the team never allowed.

**The guarantee:** A second attempt starts only when the allocator's own settled record shows two lighter attempts paying per dollar for that kind of work, never with no budget to split, never past the earned budget or any cap, and never when an admin turned it off. CI and a person's choice outrank the separate Claude judge, which only breaks a tie CI cannot, and a tie after that goes to the cheaper attempt. A strategy never runs a step on a model outside the team's allowed set, and a team with one allowed model has no model strategies.
