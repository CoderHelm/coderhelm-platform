# zz. `zz_ticks_keep_the_whole_plan`

**What happened:** A plan had tasks in two repositories. When the coder ticked its first file, the ticked list of the plan's own repository was saved over the whole plan's list. The next step read a plan with one repository and built only that one. A Retry took up the same short list, without what the first run still owed.

**The guarantee:** A coding round ticks its own tasks in the saved list and changes nothing else in it. A merge or a dependency fix, which brings a list of its own, ticks nothing that isn't the plan's. A list that was cut down before is put back from the earlier versions the bucket keeps. When none is left, the run stops and names the repositories without a pull request. A Retry owes what the run before it owed, and no run is written as done while a repository of its plan has neither a pull request nor a stated reason.
