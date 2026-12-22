# zs. `zs_planned_work_waits_for_the_change_it_needs`

**What happened:** A run built everything it could and had one planned task left: use a hook from another ticket's pull request once that one merges. Its rounds were told to build the task now, had nothing to import, made no progress and ended the run failed.

**The guarantee:** A planned task that needs another change still open is never given to a round. The run finishes the rest, gets its checks green, waits for that change by name without spending, and goes on with exactly that task on the same pull request once it merged. A task that only says its own file is missing is work to build now, and work for after the pull request's own merge waits for nobody else.
