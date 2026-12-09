# zj. `zj_course_page_is_one_sprint_and_mine`

**What happened:** Navigator's page opened on about ninety tickets for a team whose sprint holds a couple of dozen. The Jira read was every open sprint of the shared projects, so other teams' sprints, the next sprint's planning and tickets carried over for years came with it. A "Not known yet" box listed every key, and finished work (a merged pull request, a ticket Done in Jira, a run that ended normally) was shown as stuck.

**The guarantee:** The page is about one active sprint, the one that holds the team's own work; a project with no sprints is its in-progress columns. When no ticket says which sprint it is in, that is said instead of showing everything. The viewer's own tickets are one narrowing away and the page always opens on them. Finished work is never stuck, and a stuck row states the fact that makes it stuck.
