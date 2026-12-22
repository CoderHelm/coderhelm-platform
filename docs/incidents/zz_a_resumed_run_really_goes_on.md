# zz. `zz_a_resumed_run_really_goes_on`

**What happened:** A run stopped because its steps made no progress, and the run guard closed it to further steps. After each release the sweep that brings failed runs back wrote on the run page that it had resumed, but the guard still refused the step. The run never moved, and the page promised another try after every update.

**The guarantee:** The write that resumes a run also takes back a guard stop that only ended its steps, with the counts started over. The run's lifetime limits stay. A run stopped by one of those limits is never resumed and never said to be. A run whose steps stopped making progress is tried again after three releases at most, and then its page says what to do. A run whose ticket went on to a later run stays as it is.
