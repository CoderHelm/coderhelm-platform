# jj. `jj_followups_on_the_teams_tracker`

**What happened:** A team runs on Jira. CoderHelm investigated logs and alerts for one of its repositories, and those runs wrote follow-up drafts. CoderHelm opened them as GitHub issues in the repository, labelled `coderhelm-followup` and `coderhelm:followup:LOG-...` or `coderhelm:followup:ALERT-...`. The team never looks at GitHub issues.

**The cause:** CoderHelm chose where to file from the source's id, not from the team. It filed in Jira only when the source parsed as a Jira key. A log finding's id (`LOG-` and eight hex digits) and an alert's (`ALERT-...`) never do, so filing fell through to GitHub issues. Other tickets CoderHelm opens by itself did the same: a security upgrade tracked as a ticket, a flaky test's owner ticket, and a scheduled skill's failure always opened GitHub issues, and a plan created without a destination defaulted to GitHub issues.

**The guarantee:**
- The team's tracker decides, never the kind of source. A team with Jira connected files in Jira:
  - in the source ticket's project, when the run came from a Jira ticket;
  - else in the project whose repository (Settings, Integrations, Jira, Projects) is the run's repository;
  - else in the team's default project for new tickets.
- With no project, or while the Jira app can't file yet, the drafts go in the run's comment. The comment says which setting picks the project. A team with Jira never gets GitHub issues.
- GitHub issues only for a team without Jira, and only when the GitHub App may write issues.
- The same rule covers follow-ups, security upgrades tracked as tickets, flaky-test tickets, scheduled skill failures, and plans created without a destination.
- A follow-up of a log finding or an alert is filed with the same labels and dedupe as any other. It isn't linked to the source, because the source isn't a Jira ticket.

**Where it's enforced:** `common::followup_tickets::{TeamTracker, tracker, jira_project, project_for_repo, PROJECT_SETTING}`; in the worker, `passes::followups::{file, team_tracker_of, ticket_tracker, open_in_jira}`, `passes::security_fixes::issue_only`, `passes::e2e::file_ticket`, `passes::skill_schedule` (the failure issue), and `common::skill_runs::engine` (one ticket per failure); in the gateway, `plans::default_destination`; in the Jira app, `followups.isSourceId` and `fileFollowup` (linked only to a Jira ticket).
