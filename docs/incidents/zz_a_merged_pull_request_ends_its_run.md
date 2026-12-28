# zz. `zz_a_merged_pull_request_ends_its_run`

**What happened:** A person merged a pull request while its run's last step still worked. The merge was written on the run, and then the step wrote "waiting for CI" over it. A late check result of the branch resumed the run. The branch was gone, so its head and its checks couldn't be read; fix rounds started from the event alone, and the run ended failed on red checks though its pull request had merged.

**The guarantee:** A step writes no status over a merge, unless the run has another pull request or a repository of its plan to finish. Before a fix round starts, the pull request itself is asked: a merged one ends its run as merged, a closed one as closed, and a read that fails is never taken for a merge (the run looks again later). An open pull request's failure still gets its fix rounds. A run already marked failed that way becomes merged at the next pull request sweep.
