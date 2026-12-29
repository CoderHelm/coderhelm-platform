# zz. `zz_c_finished_fix_is_pushed`

**What happened:** A CI fix was written, and its step's time ended while its own checks still ran. A fix had one step for its checks alone, counted for the whole run, and an earlier edit had used it. The finished fix stayed on its work branch and the run ended with the check still red. Retry kept the count, so each Retry ended the same way.

**The guarantee:** The step for the checks belongs to the code it checks. Newer edits get their own, after a Retry too, and also on a run recorded before the count had a head. When the checks don't finish in a step of their own, the fix is pushed with a line that says which checks didn't finish, and the repository's CI decides. A fix isn't pushed when one of its checks had already failed.
