# zz. `zz_shared_branches_stay_put`

**What happened:** A pull request can come from a branch others work from, such as `main` into a feature branch, or `develop` into `main`. Keeping a pull request up to date means merging its base into its head, which here would be the shared branch.

**The guarantee:** CoderHelm never updates a shared branch: the default branch, the one the team releases from, one with a name teams keep (`develop`, `staging`, `release/1.4`), one protected by its name or closed to pushes, or the base of another open pull request. When it can't tell, it changes nothing. The pull request says that a person brings the base in, and it still merges as before once it is ready. The branches CoderHelm made are still kept up to date, whatever the team names them, and a rule that covers every branch makes no feature branch shared. Below that, no write CoderHelm sends to GitHub may go to a repository's default branch, and Start over never deletes it.
