# zz. `zz_a_second_repository_without_files`

**What happened:** A plan across two repositories gave the second one tasks but named no file to change there. The repository was left out of the run, and only a line on the run page said so. In an earlier release its coder ran with nothing to build, the first repository's files were dropped between steps, and the run ended with no pull request.

**The guarantee:** The planner is asked once, for that repository only, with the plan and the repository's file list. It names the files, which are built like any other, or a plain reason why nothing changes there, which the pull request and the ticket carry. With neither, the pull request says at its top that the repository isn't finished and stays a draft. The other repository never waits for it. A replay takes an invented run through the same steps and shows that it ends with a pull request in each repository.
