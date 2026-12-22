# zz. `zz_a_run_keeps_every_repository`

**What happened:** A run across two repositories planned both, and a person's machine built both. The next step read the saved plan back without its repositories and went on in one of them. Where it still knew both, it took the branches the machine wrote for a teammate's, because the commits name the person, and started a second branch in each.

**The guarantee:** A plan read back has every repository it was written for. A later step of a run works on the branch its own checkpoint names in each repository, whoever the commits are by. A branch the run never worked on is still left alone when it holds a teammate's commits.
