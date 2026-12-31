# zz. `zz_planning_leaves_the_build_its_budget`

**What happened:** A plan for two repositories was checked as if all its files were in the first one, and a file that comes with another open pull request counted as made up. So the ticket was planned again, the run's budget was spent by the time the plan was final, and it ended with nothing built.

**The guarantee:** A plan's files are looked up in the repository their tasks are for. A file that comes with a change its task waits for is no mistake. The budget a run earned is for building: it counts from the end of planning, and planning may use at most one budget more than that. The team's own limits hold as before.
