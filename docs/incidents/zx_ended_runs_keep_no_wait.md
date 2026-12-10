# zx. `zx_ended_runs_keep_no_wait`

**What happened:** Finished runs kept naming checks as running, and holds outlived the run or pull request they were for. A run that finished green still named two checks as running, and held drafts stayed on runs that had merged, closed or been retried, for weeks. Only a wait that ended in its own code path was ever cleared.

**The guarantee:** The wait on checks is cleared when CI is green. A sweep, in the periodic sweep that also runs on the first pass after a release, releases any check wait or hold a run no longer has (the run ended, or its green result is newer than the wait), through conditional writes: it is idempotent and never touches a live wait.
