# zz. `zz_one_repository_never_ends_the_others`

**What happened:** A plan had work in two repositories. In one of them a teammate already had a pull request open for the ticket, and the question about it stopped every step before the other repository was built. In another run the token limit refused both repositories. Each refusal was kept as that repository's failure, and the run ended with a line that named no cause.

**The guarantee:** A question about one repository holds that repository only. The rest of the plan is built, and then the question is asked. An error every repository would meet, such as GitHub not answering or the token limit, goes to the run's own error path with its cause, so the run waits for it and goes on, and it is not counted as a step without progress. When no repository has a pull request, the run says the real reason.
