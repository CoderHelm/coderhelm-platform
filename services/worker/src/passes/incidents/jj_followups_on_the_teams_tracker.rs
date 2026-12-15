//! jj. A team runs on Jira. CoderHelm investigated logs and alerts for one
//! of its repositories, and those runs wrote follow-up drafts. They were
//! opened as GitHub issues in the repository, labelled `coderhelm-followup`
//! and `coderhelm:followup:LOG-...` or `ALERT-...`. The tracker was chosen
//! from the source's id: Jira only when the id parsed as a Jira key, and a
//! log finding's id (`LOG-` and eight hex digits) or an alert's never does,
//! so the filing fell through to GitHub issues. The same held for every
//! other ticket CoderHelm opens on its own: a security upgrade tracked as a
//! ticket, a flaky test's owner ticket, a scheduled skill's failure, and a
//! plan with no destination named.
//!
//! Guarantee: the team's tracker decides, never the source
//! (`followup_tickets::{TeamTracker, tracker}`). A team with Jira connected
//! files in Jira: the source ticket's project when the run came from a Jira
//! ticket, else the project set for the repository, else the team's
//! default project; with none, the drafts go in the run's comment, naming
//! the setting. GitHub issues only for a team without Jira. The Jira app
//! files a follow-up of a non-ticket source unlinked.

use common::followup_tickets::{self as ft, Draft, Filed, Linked, TeamTracker, Tracker};
use serde_json::json;

use crate::passes::followups;

const SITE: &str = "https://acme.atlassian.net";
const REPO: &str = "acme/infra";

fn jira_team() -> TeamTracker {
    TeamTracker {
        jira: true,
        jira_create: true,
        site: SITE.into(),
        repo_project: String::new(),
        default_project: String::new(),
    }
}

/// The sources the runs filed from: two log findings, an alert, and a
/// security finding. None is a Jira ticket.
const SOURCES: [&str; 4] = [
    "LOG-9A1C0B7E",
    "LOG-5F20D3A4",
    "ALERT-0C4B7E21",
    "LOG-12345678",
];

#[test]
fn a_log_or_alert_source_on_a_jira_team_never_opens_a_github_issue() {
    // The old cause: the source's id is no Jira key, so it fell through.
    assert_eq!(ft::project_of("LOG-9A1C0B7E"), None);
    assert_eq!(ft::project_of("ALERT-0C4B7E21"), None);
    let mut team = jira_team();
    team.default_project = "OPS".into();
    for src in SOURCES {
        // Issues write granted: still Jira, the team's default project.
        let t = ft::tracker(src, false, &team, REPO, Some(true));
        assert_eq!(
            t,
            Tracker::Jira {
                project: "OPS".into(),
                site: SITE.into()
            },
            "{src}"
        );
    }
    // The project set for the repository comes before the default.
    team.repo_project = ft::project_for_repo(
        &[
            ("INFRA".into(), REPO.into(), true),
            ("WEB".into(), "acme/storefront".into(), true),
        ],
        REPO,
    )
    .unwrap_or_default();
    assert_eq!(
        ft::tracker("ALERT-0C4B7E21", false, &team, REPO, Some(true)),
        Tracker::Jira {
            project: "INFRA".into(),
            site: SITE.into()
        }
    );
    // A Jira ticket's own project still comes first.
    assert!(matches!(
        ft::tracker("ABC-12", true, &team, REPO, Some(true)),
        Tracker::Jira { project, .. } if project == "ABC"
    ));
    // A log id that looks like a key is never read as one: the run didn't
    // come from Jira.
    assert!(matches!(
        ft::tracker("LOG-12345678", false, &team, REPO, Some(true)),
        Tracker::Jira { project, .. } if project == "INFRA"
    ));
}

#[test]
fn with_no_project_the_drafts_go_in_the_comment_naming_the_setting() {
    let team = jira_team();
    let drafts = vec![Draft {
        summary: "Raise the queue consumer's memory".into(),
        description: "The worker is killed at its memory limit at peak.".into(),
    }];
    for src in SOURCES {
        let t = ft::tracker(src, false, &team, REPO, Some(true));
        let Tracker::Comment(why) = &t else {
            panic!("{src}: {t:?}, never GitHub issues on a Jira team");
        };
        assert!(why.contains(ft::PROJECT_SETTING), "{why}");
        assert!(why.contains(REPO), "{why}");
        let c = ft::comment(&drafts, &[], &t);
        assert!(c.contains("Raise the queue consumer's memory"), "{c}");
        assert!(c.contains("default project"), "{c}");
        assert!(!c.to_lowercase().contains("github"), "{c}");
    }
    // The app can't file yet: the comment again, never issues.
    let mut team = jira_team();
    team.jira_create = false;
    team.default_project = "OPS".into();
    assert!(matches!(
        ft::tracker("LOG-9A1C0B7E", false, &team, REPO, Some(true)),
        Tracker::Comment(_)
    ));
}

#[test]
fn github_issues_only_for_a_team_without_jira() {
    assert_eq!(
        ft::tracker("LOG-9A1C0B7E", false, &TeamTracker::default(), REPO, None),
        Tracker::Github { repo: REPO.into() }
    );
}

#[test]
fn a_follow_up_of_a_non_ticket_source_is_filed_unlinked() {
    // The app answers a follow-up it didn't link (no ticket to link to) as
    // filed, never as a refusal.
    let v = json!({"key": "OPS-41", "existing": false, "linked": {"ok": true, "linkable": false}, "followup": 1});
    assert_eq!(
        followups::jira_filed(201, &v, SITE, "OPS"),
        Filed::Ticket {
            key: "OPS-41".into(),
            url: format!("{SITE}/browse/OPS-41"),
            existing: false,
            linked: Linked::Yes
        }
    );
    let app = include_str!("../../../../../coderhelm-jira/src/index.js");
    assert!(app.contains("followups.isSourceId(source)"));
    assert!(app.contains("followup.link !== false && followups.isIssueKey(source)"));
}

#[test]
fn every_place_that_opens_a_ticket_reads_the_teams_tracker() {
    let f = include_str!("../followups.rs");
    let file = &f[f.find("pub async fn file(").unwrap()..];
    let file = &file[..file.find("\n}\n").unwrap()];
    assert!(
        file.contains("team_tracker_of("),
        "follow-ups read the team"
    );
    assert!(
        !file.contains("ft::tracker(&source, jira_source"),
        "the source's kind decided"
    );
    assert!(f.contains("\"link\": matches!(msg.source, TicketSource::Jira)"));
    for (name, src) in [
        ("security_fixes", include_str!("../security_fixes.rs")),
        ("e2e", include_str!("../e2e.rs")),
        ("skill_schedule", include_str!("../skill_schedule.rs")),
    ] {
        let at = src
            .find("followups::ticket_tracker(")
            .unwrap_or_else(|| panic!("{name} opens tickets without the team's tracker"));
        let open = src.find(".create_issue(").unwrap();
        assert!(at < open, "{name} reads the tracker before any issue");
    }
    let plans = include_str!("../../../../gateway/src/routes/plans.rs");
    assert_eq!(plans.matches("default_destination(&state").count(), 2);
}
