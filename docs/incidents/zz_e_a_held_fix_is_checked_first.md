# zz. `zz_e_a_held_fix_is_checked_first`

**What happened:** A finished fix was held back because a check looked red, and the red was CoderHelm's own mistake. After CoderHelm learned to read that check, the held result was still on the run.

**The guarantee:** A fix held on a result that an earlier version read gets its checks again before anything else. When they pass, the fix is pushed and no model is asked to write code. When they fail, the fix stays held on its branch, and the model that goes on with it is shown what is red now. If it changes nothing and runs no check, that red still stands for the code, and the fix is not pushed. A check that only CI can run is named to that model as left to CI.
