# zz. `zz_every_repository_gets_another_approach`

**What happened:** A plan had work in two repositories, and one task in the second resisted. In a run with one repository a step that changes nothing makes the next one work another way, and in the end the stuck task is put off and the rest ships. A run with several repositories got none of that: each step asked for the same thing in the same way until the run guard ended the run.

**The guarantee:** Each repository of a plan is measured by its own branch. A try that changed nothing changes the approach there. A task that resists them all is put off with its reason, in its own repository's part of the plan only, and the rest is built. A repository where nothing could be built is left out with a note, and the others ship. A try an outage cut short doesn't count.
