# zz. `zz_a_suite_the_step_cut_off_gets_a_full_one`

**What happened:** A long test suite was started late in a step because an average build would have fit. The step's end stopped it, that counted as no result, and the fix was held for a check that never finished.

**The guarantee:** A check the step's end cut off is owed to the next step and gets the most time a step can give. A command that finished before is planned by its own time, not by what other builds take. A check cut off twice is named as the blocker, so a run never goes round for ever.
