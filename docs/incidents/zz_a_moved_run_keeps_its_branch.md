# zz. `zz_a_moved_run_keeps_its_branch`

**What happened:** A run whose planned files are in another repository moves there before it builds. It then started its branch in that repository by name alone. When a teammate's commits were on a branch of that name, the run stopped on an error it couldn't read, and a later step could start the run's own branch again from the base.

**The guarantee:** A run that moves picks its branch in the new repository the same way as in its first one. The branch this run already works on is kept with its commits. A teammate's branch is left as it is, and the run takes the next free name and says so. GitHub not answering is a wait.
