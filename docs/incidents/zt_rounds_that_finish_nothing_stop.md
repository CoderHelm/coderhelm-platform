# zt. `zt_rounds_that_finish_nothing_stop`

**What happened:** A large ticket's planned work rounds each pushed some files and finished no task, and went on. The proof of its tests ran only the first few changed test files. Its pull request's preview and device tests never ran, and nothing on the page said why.

**The guarantee:** A second planned work round in a row that finishes no task stops the work and says so. Every changed test file of an ordinary change is run. The run page says once which checks didn't run on the pull request and what starts them. CoderHelm starts no device test by itself here: those cost money and share accounts, so starting them is the team's choice.
