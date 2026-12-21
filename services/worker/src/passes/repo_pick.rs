//! Choosing the repo a Jira ticket runs in, and stopping out loud when the
//! ticket belongs to a repo that is connected but not turned on for runs.
//!
//! The bug this exists for: a ticket pinned (or plainly written) for repo X,
//! where X was connected but `enabled: false`, was silently re-routed to an
//! enabled repo, planned "no changes needed" there and completed with no PR.
//! Nobody was told. The rule now: a named repo is honoured or the run stops
//! as needs_input with a plain message; it is never swapped for another.

/// One row of the team's repo list (connected repos, enabled or not).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TeamRepo {
    pub full_name: String,
    pub enabled: bool,
}

/// Where a repo named on the ticket message stands for this team.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PinState {
    /// Enabled for runs; carries the canonical `owner/name` spelling.
    Enabled(String),
    /// Connected (listed) but not turned on for runs.
    Disabled(String),
    /// Not in the team's repo list at all; visibility must be asked of GitHub.
    NotListed,
}

/// The outcome of an automatic (unpinned) pick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RepoPick {
    /// Run in this repo; `why` is a short reason shown when the plan finds
    /// nothing to change, so a wrong-repo pick is visible.
    Repo { repo: String, why: String },
    /// The ticket names this connected-but-disabled repo; stop, don't re-pick.
    NotEnabled(String),
}

pub fn pin_state(pin: &str, repos: &[TeamRepo]) -> PinState {
    match repos.iter().find(|r| r.full_name.eq_ignore_ascii_case(pin)) {
        Some(r) if r.enabled => PinState::Enabled(r.full_name.clone()),
        Some(r) => PinState::Disabled(r.full_name.clone()),
        None => PinState::NotListed,
    }
}

/// The ticket names a repository that is connected but not on for runs: the
/// run waits, and goes on by itself once the repository is turned on
/// (`run_wake`, from the Repositories switch).
pub fn not_enabled_message(repo: &str) -> String {
    format!(
        "This ticket is for {repo}, which isn't turned on for CoderHelm runs. \
         Turn it on in CoderHelm's Repositories page; the run continues by itself once it is on."
    )
}

/// The ticket names a repository CoderHelm's GitHub app can't reach: the run
/// waits, and goes on by itself once GitHub reports the access.
pub fn not_connected_message(repo: &str) -> String {
    format!(
        "This ticket is for {repo}, which isn't connected to CoderHelm. Give the CoderHelm \
         GitHub app access to it on GitHub (Settings, Installed GitHub Apps, CoderHelm, \
         Repository access); the run continues by itself once GitHub reports the access."
    )
}

/// The longest "why that repo" a note quotes.
pub const MAX_PICK_WHY_CHARS: usize = 300;

/// What a ticket writes to name its repository: a line the repo pick reads
/// first ([`ticket_named_repo`]).
pub fn repo_line(repo: &str) -> String {
    format!("`Repo: {repo}`")
}

/// Note appended when the plan finds nothing to change in a repo CoderHelm
/// picked itself, so the reader can tell a wrong-repo pick from a done ticket.
/// It names the one place a person sets the repository: a `Repo:` line in
/// the ticket's description, which the pick reads first. Editing the ticket
/// starts a new run by itself (the ticket's content changed).
pub fn no_changes_repo_note(repo: &str, why: &str) -> String {
    let why = common::rendered::clip(why.trim(), MAX_PICK_WHY_CHARS);
    let set = format!(
        "If the work belongs in a different repository, add a line {} to the ticket's \
         description; CoderHelm starts a new run there by itself when the ticket changes.",
        repo_line("owner/name")
    );
    if why.is_empty() {
        format!("CoderHelm picked {repo} for this ticket and looked there. {set}")
    } else {
        let why = if why.ends_with(['.', '!', '?', '…']) {
            why
        } else {
            format!("{why}.")
        };
        format!(
            "CoderHelm picked {repo} for this ticket and looked there. Why that repo: {why} {set}"
        )
    }
}

/// The pick after a run moved to `repo` because its plan belongs there:
/// `(repo, why)` for [`no_changes_repo_note`]. `reason` is the repo check's
/// own (e.g. "3 of 4 plan files exist there but not here").
pub fn switched_pick(repo: &str, reason: &str) -> (String, String) {
    let reason = reason.trim().trim_end_matches('.');
    let why = if reason.is_empty() {
        "the plan's files live there, so the run moved to it.".to_string()
    } else {
        format!("the plan's files live there ({reason}), so the run moved to it.")
    };
    (repo.to_string(), why)
}

/// Why the ticket's own pull request decided the repo, for
/// [`no_changes_repo_note`]. `state` is "merged" or "open"; `own` is false
/// for a pull request someone else opened that names the ticket.
pub fn ticket_pr_why(pr_number: u64, state: &str, own: bool) -> String {
    if own {
        format!("CoderHelm's pull request #{pr_number} for this ticket is in it ({state}).")
    } else {
        format!("pull request #{pr_number}, which names this ticket, is open in it.")
    }
}

/// The repo of the ticket's own pull request, among `enabled` repos:
/// CoderHelm's newest pull request for the ticket that merged or is still
/// open, as `(repo, pr_number, "merged" | "open")`. One closed without
/// merging doesn't count (people turned that work down), nor does one in a
/// repo that isn't turned on for runs. The repo is spelled as `enabled`
/// spells it.
pub fn repo_of_own_pr(
    runs: &[crate::passes::ticket_history::PriorRun],
    enabled: &[String],
) -> Option<(String, u64, &'static str)> {
    runs.iter().rev().find_map(|r| {
        if r.pr_number == 0 || r.pr_closed_unmerged() {
            return None;
        }
        let repo = enabled
            .iter()
            .find(|e| e.eq_ignore_ascii_case(r.repo.trim()))?;
        let state = if r.pr_outcome == "merged" || r.status == "merged" {
            "merged"
        } else {
            "open"
        };
        Some((repo.clone(), r.pr_number, state))
    })
}

fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '-' || c == '_'
}

/// True when `needle` occurs in `hay` as a whole token: not glued to other
/// name characters on either side (a trailing sentence period is fine).
fn contains_token(hay: &str, needle: &str) -> bool {
    if needle.is_empty() {
        return false;
    }
    let hay = hay.to_ascii_lowercase();
    let needle = needle.to_ascii_lowercase();
    let mut from = 0;
    while let Some(off) = hay[from..].find(&needle) {
        let start = from + off;
        let end = start + needle.len();
        let before_ok = hay[..start]
            .chars()
            .next_back()
            .map(|c| !(is_word_char(c) || c == '/' || c == '.'))
            .unwrap_or(true);
        let mut rest = hay[end..].chars();
        let after_ok = match rest.next() {
            None => true,
            Some('.') => rest.next().map(|c| !is_word_char(c)).unwrap_or(true),
            Some(c) => !(is_word_char(c) || c == '/'),
        };
        if before_ok && after_ok {
            return true;
        }
        from = start + needle.len().max(1);
    }
    false
}

fn slug(full_name: &str) -> &str {
    full_name
        .rsplit_once('/')
        .map(|(_, n)| n)
        .unwrap_or(full_name)
}

/// A bare repo name is only trusted as a deterministic mention when it can't
/// be an ordinary word: it carries a separator or a digit. Plain-word names
/// ("docs", "web") are left to the model to judge.
fn distinctive_slug(s: &str) -> bool {
    s.chars()
        .any(|c| c == '-' || c == '_' || c == '.' || c.is_ascii_digit())
}

/// Connected repos the ticket text names exactly: the `owner/name` full name,
/// or a distinctive bare name that no other connected repo shares.
fn named_repos<'a>(text: &str, repos: &'a [TeamRepo]) -> Vec<&'a TeamRepo> {
    repos
        .iter()
        .filter(|r| {
            if contains_token(text, &r.full_name) {
                return true;
            }
            let s = slug(&r.full_name);
            let shared = repos
                .iter()
                .filter(|o| slug(&o.full_name).eq_ignore_ascii_case(s))
                .count()
                > 1;
            !shared && distinctive_slug(s) && contains_token(text, s)
        })
        .collect()
}

/// Deterministic pre-check: the ticket names exactly one connected repo and
/// it is disabled. Mentioning several repos (e.g. "move X into Y") is left to
/// the model.
pub fn ticket_names_only_disabled(text: &str, repos: &[TeamRepo]) -> Option<String> {
    let named = named_repos(text, repos);
    match named.as_slice() {
        [only] if !only.enabled => Some(only.full_name.clone()),
        _ => None,
    }
}

/// The repos turned on for runs that the ticket names, when it names more
/// than one (`owner/name`, in the team's order): a ticket that will likely
/// change several repositories. Empty otherwise.
pub fn ticket_names_several(text: &str, repos: &[TeamRepo]) -> Vec<String> {
    let named: Vec<String> = named_repos(text, repos)
        .into_iter()
        .filter(|r| r.enabled)
        .map(|r| r.full_name.clone())
        .collect();
    if named.len() > 1 {
        named
    } else {
        Vec::new()
    }
}

/// The labels a ticket writes its repo under, at the start of a line.
const REPO_LABELS: &[&str] = &["repo:", "repository:", "repo -", "target repo:"];

/// The repo the ticket itself names as its own, when that is plain and the
/// repo is connected and turned on: a `Repo: owner/name` line (or
/// `Repository:`), else a title that names exactly one connected repo. The
/// ticket's own words win over the project's default repo and over what a
/// plan later mentions: a ticket that said "Repo: the infra repo" in its
/// first line was once planned in the web repo, because the plan named the
/// web repo more often, and built a stand-in test there. `None` when the
/// ticket names no repo, names several, or names one that is not on.
pub fn ticket_named_repo(title: &str, body: &str, repos: &[TeamRepo]) -> Option<String> {
    let only_enabled = |named: Vec<&TeamRepo>| -> Option<String> {
        match named.as_slice() {
            [one] if one.enabled => Some(one.full_name.clone()),
            _ => None,
        }
    };
    let declared: Vec<&str> = body
        .lines()
        .chain(title.lines())
        .filter_map(|l| {
            let t = l.trim().trim_start_matches(['*', '-', '#', '>', ' ']);
            let lower = t.to_ascii_lowercase();
            let p = REPO_LABELS.iter().find(|p| lower.starts_with(*p))?;
            // The repo is the first word after the label; the rest of the
            // line is the ticket's prose, which may name other repos.
            t[p.len()..]
                .trim_start_matches(['*', ' ', '`'])
                .split_whitespace()
                .next()
                .map(|w| w.trim_matches(['*', '`', '.', ',', ';', ':', '(', ')', '"', '\'']))
        })
        .collect();
    if !declared.is_empty() {
        let mut named: Vec<&TeamRepo> = Vec::new();
        for d in &declared {
            for r in named_repos(d, repos) {
                if !named.iter().any(|n| n.full_name == r.full_name) {
                    named.push(r);
                }
            }
        }
        return only_enabled(named);
    }
    only_enabled(named_repos(title, repos))
}

/// The repo the ticket names, when a switch to `to` would leave it: every
/// repo switch asks this first and stays when it answers. Work the plan puts
/// in another connected repo goes there as a linked pull request
/// (`infra_repo::link_named_change`), never by moving the run. `None` when
/// the ticket names no repo, or names `to` itself.
pub fn switch_blocked<'a>(named: Option<&'a str>, to: &str) -> Option<&'a str> {
    named.filter(|n| !n.eq_ignore_ascii_case(to.trim()))
}

/// How a person's Retry of an earlier run starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetryStart {
    /// The earlier run worked in this run's repo: its plan and branch are
    /// taken up.
    TakeUp,
    /// The earlier run worked in another repo: this run plans again here,
    /// and never takes up a plan made for that repo. `close_in` is that repo
    /// when the ticket names this one: CoderHelm's own pull request the
    /// earlier run left there is closed with a note.
    StartOver { close_in: Option<String> },
}

/// The retry decision, from the repo the earlier run's record holds, this
/// run's repo and the repo the ticket names. An earlier repo that isn't
/// known (no record, or a record from before its repo was set) takes up as
/// before.
pub fn retry_start(earlier_repo: &str, here: &str, named: Option<&str>) -> RetryStart {
    let earlier = earlier_repo.trim();
    let known = earlier
        .split_once('/')
        .is_some_and(|(o, n)| !o.is_empty() && !n.is_empty());
    if !known || earlier.eq_ignore_ascii_case(here.trim()) {
        return RetryStart::TakeUp;
    }
    let names_here = named.is_some_and(|n| n.eq_ignore_ascii_case(here.trim()));
    RetryStart::StartOver {
        close_in: names_here.then(|| earlier.to_string()),
    }
}

/// The note on CoderHelm's own pull request in a repo the ticket doesn't
/// name, as a retry closes it: short and neutral, naming where the work is.
pub fn left_repo_note(named: &str, repo: &str, branch: &str) -> String {
    format!(
        "Closed by CoderHelm: this ticket names `{named}` as its repo, so the work continues \
         there instead of in `{repo}`. The branch `{branch}` is kept."
    )
}

/// Weak signal: some disabled repo's name (full or bare, any shape) appears
/// in the ticket. When true, the code-evidence shortcut must not bypass the
/// model, which then judges whether the ticket really means that repo.
pub fn mentions_disabled_repo(text: &str, disabled: &[String]) -> bool {
    disabled
        .iter()
        .any(|d| contains_token(text, d) || contains_token(text, slug(d)))
}

/// The model's structured stop answer: a line `NOT_ENABLED: owner/name` that
/// names one of the disabled repos exactly. Scans from the last line up.
pub fn parse_not_enabled_answer(response: &str, disabled: &[String]) -> Option<String> {
    for line in response.trim().lines().rev() {
        let cleaned = line.trim().trim_matches(['`', '*', '_', '"', '\'']);
        let Some(rest) = cleaned
            .strip_prefix("NOT_ENABLED:")
            .or_else(|| cleaned.strip_prefix("not_enabled:"))
        else {
            continue;
        };
        let name = rest.trim().trim_matches(['`', '*', '"', '\'', '.']);
        return disabled
            .iter()
            .find(|d| d.eq_ignore_ascii_case(name))
            .cloned();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repos() -> Vec<TeamRepo> {
        vec![
            TeamRepo {
                full_name: "Acme/web-app".into(),
                enabled: true,
            },
            TeamRepo {
                full_name: "Acme/api".into(),
                enabled: true,
            },
            TeamRepo {
                full_name: "Acme/handbook-docs".into(),
                enabled: false,
            },
            TeamRepo {
                full_name: "Acme/docs".into(),
                enabled: false,
            },
        ]
    }

    #[test]
    fn a_ticket_naming_several_repos_that_are_on_names_them_all() {
        let r = repos();
        assert_eq!(
            ticket_names_several("Return the refund from Acme/api and show it in web-app", &r),
            vec!["Acme/web-app".to_string(), "Acme/api".to_string()]
        );
        // One repo, or one on and one off: not several.
        assert!(ticket_names_several("Fix the menu in web-app", &r).is_empty());
        assert!(ticket_names_several("Move web-app's guide into handbook-docs", &r).is_empty());
    }

    #[test]
    fn a_switch_never_leaves_the_repo_the_ticket_names() {
        let named = Some("Acme/api");
        assert_eq!(switch_blocked(named, "Acme/web-app"), Some("Acme/api"));
        // Into the named repo (from a pin elsewhere) is not leaving it.
        assert_eq!(switch_blocked(named, "acme/API"), None);
        // A ticket that names no repo: the repo check decides as before.
        assert_eq!(switch_blocked(None, "Acme/web-app"), None);
    }

    #[test]
    fn a_retry_starts_over_when_the_earlier_run_worked_elsewhere() {
        let named = Some("Acme/api");
        assert_eq!(
            retry_start("Acme/web-app", "Acme/api", named),
            RetryStart::StartOver {
                close_in: Some("Acme/web-app".into())
            }
        );
        // Same repo (any case): the plan and branch are taken up.
        assert_eq!(
            retry_start("acme/api", "Acme/api", named),
            RetryStart::TakeUp
        );
        // An earlier repo not known: as before.
        assert_eq!(retry_start("", "Acme/api", named), RetryStart::TakeUp);
        assert_eq!(retry_start("/", "Acme/api", named), RetryStart::TakeUp);
        // Moved, but the ticket names no repo (or not this one): planned
        // again, and nothing is closed on a guess.
        assert_eq!(
            retry_start("Acme/web-app", "Acme/api", None),
            RetryStart::StartOver { close_in: None }
        );
        assert_eq!(
            retry_start("Acme/web-app", "Acme/api", Some("Acme/docs")),
            RetryStart::StartOver { close_in: None }
        );
    }

    #[test]
    fn the_close_note_says_where_the_work_is() {
        let n = left_repo_note("Acme/api", "Acme/web-app", "coderhelm/x-1");
        assert!(n.contains("`Acme/api`") && n.contains("`Acme/web-app`"));
        assert!(n.contains("`coderhelm/x-1` is kept"));
        assert!(n.len() < 240, "{n}");
    }

    #[test]
    fn pinned_enabled_repo_is_used_with_canonical_spelling() {
        assert_eq!(
            pin_state("acme/WEB-APP", &repos()),
            PinState::Enabled("Acme/web-app".into())
        );
    }

    #[test]
    fn pinned_disabled_repo_is_reported_not_repicked() {
        assert_eq!(
            pin_state("Acme/handbook-docs", &repos()),
            PinState::Disabled("Acme/handbook-docs".into())
        );
        assert_eq!(
            not_enabled_message("Acme/handbook-docs"),
            "This ticket is for Acme/handbook-docs, which isn't turned on for CoderHelm runs. \
             Turn it on in CoderHelm's Repositories page; the run continues by itself once it is \
             on."
        );
    }

    #[test]
    fn pinned_unknown_repo_is_not_listed() {
        assert_eq!(pin_state("Other/thing", &repos()), PinState::NotListed);
        assert!(not_connected_message("Other/thing").contains("isn't connected"));
    }

    #[test]
    fn ticket_naming_a_disabled_repo_stops() {
        let text = "Self-contained documentation fix in the handbook-docs repo.";
        assert_eq!(
            ticket_names_only_disabled(text, &repos()),
            Some("Acme/handbook-docs".into())
        );
        let text = "Fix the typo in Acme/docs.";
        assert_eq!(
            ticket_names_only_disabled(text, &repos()),
            Some("Acme/docs".into())
        );
    }

    #[test]
    fn plain_word_names_are_left_to_the_model() {
        // "docs" is an ordinary word; the deterministic check must not fire.
        let text = "Update the docs for the login page.";
        assert_eq!(ticket_names_only_disabled(text, &repos()), None);
        // ...but the evidence shortcut must yield to the model.
        let disabled = vec!["Acme/docs".to_string()];
        assert!(mentions_disabled_repo(text, &disabled));
    }

    #[test]
    fn normal_ticket_names_no_disabled_repo() {
        let text = "Add a retry to the checkout button in web-app.";
        assert_eq!(ticket_names_only_disabled(text, &repos()), None);
        let disabled = vec!["Acme/handbook-docs".to_string(), "Acme/docs".to_string()];
        assert!(!mentions_disabled_repo(
            "Add a retry to the checkout button.",
            &disabled
        ));
    }

    fn fernway() -> Vec<TeamRepo> {
        vec![
            TeamRepo {
                full_name: "Fernway/fernway".into(),
                enabled: true,
            },
            TeamRepo {
                full_name: "Fernway/fernway-infra".into(),
                enabled: true,
            },
            TeamRepo {
                full_name: "Fernway/fernway-docs".into(),
                enabled: false,
            },
        ]
    }

    /// The ticket's `Repo:` line is the repo, even when its body talks
    /// about the web repo's page more than once.
    #[test]
    fn a_repo_line_on_the_ticket_names_its_repo() {
        let body = "Summary\nRepo: Fernway/fernway-infra. Add the `theme` key to the feature \
                    list. The page in Fernway/fernway reads it; Fernway/fernway needs nothing.";
        assert_eq!(
            ticket_named_repo("Feature flag for the theme parameter", body, &fernway()),
            Some("Fernway/fernway-infra".into())
        );
        // A bare distinctive name on the line works too.
        assert_eq!(
            ticket_named_repo("x", "**Repository:** fernway-infra", &fernway()),
            Some("Fernway/fernway-infra".into())
        );
    }

    #[test]
    fn a_title_naming_one_connected_repo_names_it() {
        assert_eq!(
            ticket_named_repo(
                "Add the theme key to the feature list (fernway-infra)",
                "",
                &fernway()
            ),
            Some("Fernway/fernway-infra".into())
        );
    }

    #[test]
    fn several_names_a_disabled_one_or_none_leave_the_pick_to_routing() {
        let r = fernway();
        assert_eq!(
            ticket_named_repo(
                "x",
                "Repo: Fernway/fernway-infra\nRepo: Fernway/fernway",
                &r
            ),
            None
        );
        assert_eq!(
            ticket_named_repo("x", "Repo: Fernway/fernway-docs", &r),
            None
        );
        assert_eq!(
            ticket_named_repo("Fix the header", "No repo said.", &r),
            None
        );
        // A name glued to other name characters is no mention.
        assert_eq!(
            ticket_named_repo("Rename fernway-infra_feature_list", "", &r),
            None
        );
    }

    #[test]
    fn ticket_naming_enabled_and_disabled_is_left_to_the_model() {
        let text = "Move the guide from handbook-docs into web-app.";
        assert_eq!(ticket_names_only_disabled(text, &repos()), None);
    }

    #[test]
    fn token_match_respects_name_boundaries() {
        assert!(!contains_token("see handbook-docs-v2 for", "handbook-docs"));
        assert!(!contains_token("other/handbook-docs", "handbook-docs"));
        assert!(contains_token("in handbook-docs.", "handbook-docs"));
        assert!(contains_token("(handbook-docs)", "handbook-docs"));
    }

    #[test]
    fn parses_model_stop_answer() {
        let disabled = vec!["Acme/handbook-docs".to_string()];
        let resp = "1. Docs fix.\n2. The ticket says the handbook-docs repo.\n\nNOT_ENABLED: Acme/handbook-docs";
        assert_eq!(
            parse_not_enabled_answer(resp, &disabled),
            Some("Acme/handbook-docs".into())
        );
        // A normal pick has no stop line.
        assert_eq!(
            parse_not_enabled_answer("reasoning\nAcme/web-app", &disabled),
            None
        );
        // A stop line naming a repo outside the disabled list is ignored.
        assert_eq!(
            parse_not_enabled_answer("NOT_ENABLED: Acme/web-app", &disabled),
            None
        );
    }

    #[test]
    fn no_changes_note_names_the_repo_and_reason() {
        let n = no_changes_repo_note("Acme/api", "the ticket is about the billing endpoint.");
        assert!(n.contains("Acme/api"));
        assert!(n.contains("billing endpoint"));
        assert!(
            n.contains("add a line `Repo: owner/name` to the ticket's description"),
            "{n}"
        );
        assert!(n.contains("starts a new run there by itself"), "{n}");
        assert_eq!(common::rendered::person_text(&n), None, "{n}");
        // The line the note names is the one the pick reads.
        let repos = vec![TeamRepo {
            full_name: "Acme/web".into(),
            enabled: true,
        }];
        assert_eq!(
            ticket_named_repo(
                "Fix the footer",
                "Repo: Acme/web\nThe footer is off.",
                &repos
            ),
            Some("Acme/web".to_string())
        );
    }

    /// A long "why" is cut at a word, never mid-word, and the note still
    /// ends with where to set the repository.
    #[test]
    fn a_long_pick_reason_is_cut_at_a_word() {
        let why = "The ticket asks for a change to the storefront's search results page, which \
                   lives in the web repository's search components and the shared product card \
                   that renders each result with its price, cover image and the stock badge for \
                   bookstore titles, so the web repository fits the Next.js components the ticket \
                   names better than the api repository does";
        let n = no_changes_repo_note("Acme/web", why);
        let quoted = n
            .split("Why that repo: ")
            .nth(1)
            .and_then(|r| r.split(" If the work").next())
            .unwrap();
        assert!(quoted.ends_with('…'), "{quoted}");
        let kept = quoted.trim_end_matches('…');
        assert!(
            why[kept.len()..].starts_with(' '),
            "cut inside a word: {quoted}"
        );
        assert!(quoted.chars().count() <= MAX_PICK_WHY_CHARS + 1, "{quoted}");
    }

    fn run(
        id: &str,
        repo: &str,
        pr: u64,
        outcome: &str,
    ) -> crate::passes::ticket_history::PriorRun {
        crate::passes::ticket_history::PriorRun {
            run_id: id.into(),
            status: "completed".into(),
            repo: repo.into(),
            pr_number: pr,
            pr_outcome: outcome.into(),
            ..Default::default()
        }
    }

    /// Three runs on one ticket each planned in the wrong repo first while
    /// its PR sat in another: the PR's repo is the pick.
    #[test]
    fn the_tickets_own_pr_decides_the_repo() {
        let enabled = vec!["Acme/api".to_string(), "Acme/web".to_string()];
        let runs = vec![
            run("01A", "acme/web", 0, ""),
            run("01B", "acme/api", 7, "merged"),
        ];
        assert_eq!(
            repo_of_own_pr(&runs, &enabled),
            Some(("Acme/api".to_string(), 7, "merged"))
        );
        // The newest live PR wins; an open one counts.
        let runs = vec![
            run("01A", "acme/api", 7, "merged"),
            run("01B", "acme/web", 9, ""),
        ];
        assert_eq!(
            repo_of_own_pr(&runs, &enabled),
            Some(("Acme/web".to_string(), 9, "open"))
        );
    }

    #[test]
    fn a_closed_pr_or_a_repo_not_turned_on_decides_nothing() {
        let enabled = vec!["Acme/api".to_string()];
        assert_eq!(
            repo_of_own_pr(&[run("01A", "acme/api", 7, "closed")], &enabled),
            None
        );
        assert_eq!(
            repo_of_own_pr(&[run("01A", "acme/old", 7, "merged")], &enabled),
            None
        );
        assert_eq!(
            repo_of_own_pr(&[run("01A", "acme/api", 0, "")], &enabled),
            None
        );
        // A closed one doesn't hide an earlier merged one.
        let runs = vec![
            run("01A", "acme/api", 7, "merged"),
            run("01B", "acme/api", 8, "closed"),
        ];
        assert_eq!(
            repo_of_own_pr(&runs, &enabled),
            Some(("Acme/api".to_string(), 7, "merged"))
        );
    }

    #[test]
    fn the_note_names_the_repo_the_run_moved_to() {
        let (repo, why) = switched_pick("Acme/api", "3 of 4 plan files exist there but not here");
        assert_eq!(repo, "Acme/api");
        let note = no_changes_repo_note(&repo, &why);
        assert!(note.contains("picked Acme/api"), "{note}");
        assert!(note.contains("3 of 4 plan files"), "{note}");
        assert!(switched_pick("Acme/api", "").1.contains("plan's files"));
    }
}
