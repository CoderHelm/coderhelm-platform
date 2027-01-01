//! A run's plan, repository by repository: what each part of the plan
//! built, and what the run still owes.
//!
//! A ticket's plan spanned two repositories: an infrastructure repository
//! (the module for a scheduled function) and an API repository (the
//! function's code, its tests, a migration and its deploy workflow). The
//! run opened a pull request in the first and stopped the second with most
//! of its tasks still to do: the second repository's plan check said the
//! plan was unfinished, the multi-repository loop read that as "this
//! repository failed" and went on to the next, and the run finished with
//! one pull request. Its own review then asked for changes on the first
//! pull request that only the second repository's tasks would make, a fix
//! round spent hours on a branch where the fix could not live, and the run
//! ended "Done" while it said it was waiting on a person.
//!
//! [`PlanRepos`] is kept on the run record ([`FIELD`]): one [`Part`] per
//! repository of the plan, with its tasks, its pull request once open, and
//! the one reason a person is needed for it when CoderHelm can't write
//! there. [`PlanRepos::next`] is the only decision: a run whose plan still
//! owes a repository CoderHelm can write to builds it ([`Next::Build`]),
//! before it finishes, before a fix round and before any finding is
//! deferred; a repository CoderHelm can't write to is one typed hand-off
//! ([`PersonOnly`]); otherwise the plan is done.

use serde::{Deserialize, Serialize};

use crate::person_only::{self, Grantor, PersonOnly, Want};

/// The run record's field holding the plan's repositories, as JSON.
pub const FIELD: &str = "plan_repos";

/// The run record's count of repositories the plan still owes
/// ([`PlanRepos::owed`]). Every done or waiting ending is written only
/// while it is absent or 0 (`run_ending::PLAN_GATE`).
pub const OWED_FIELD: &str = "plan_owed";

/// The same count while a Retry has taken up an earlier run's plan and not
/// yet coded it: it may still ask a person something, and is never written
/// as done (`run_ending::DONE_GATE`).
pub const TAKEN_UP_FIELD: &str = "plan_taken_up";

/// The tasks a task list holds, done and in all: `- [x]` and `- [ ]` lines.
pub fn count_tasks(md: &str) -> (u32, u32) {
    md.lines().fold((0, 0), |(d, t), l| {
        let l = l.trim_start();
        if l.starts_with("- [x]") || l.starts_with("- [X]") {
            (d + 1, t + 1)
        } else if l.starts_with("- [ ]") {
            (d, t + 1)
        } else {
            (d, t)
        }
    })
}

/// Whether a `## ` heading's words name a repository of `owner`'s.
fn names_repo(heading: &str, owner: Option<&str>) -> bool {
    heading.split_once('/').is_some_and(|(o, n)| {
        !o.is_empty()
            && !n.is_empty()
            && !n.contains(' ')
            && !o.contains(' ')
            && !n.contains('/')
            && owner.is_none_or(|w| w.eq_ignore_ascii_case(o))
    })
}

/// The part of a task list that is `repo`'s: its own section, and whatever
/// stands before the first repository's heading. A list with no such
/// headings is all `repo`'s. Another repository's files are never looked up
/// in this one.
pub fn tasks_in(tasks_md: &str, repo: &str) -> String {
    let owner = repo.split_once('/').map(|(o, _)| o);
    let mut ours = true;
    let mut out = String::new();
    for line in tasks_md.lines() {
        if let Some(h) = line.strip_prefix("## ").map(str::trim) {
            if names_repo(h, owner) {
                ours = h.eq_ignore_ascii_case(repo);
            }
        }
        if ours {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

/// One repository of the plan.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Part {
    /// `owner/name`.
    pub repo: String,
    /// The plan's tasks for this repository.
    #[serde(default)]
    pub tasks: u32,
    /// Those the branch did, as the plan check last counted.
    #[serde(default)]
    pub done: u32,
    /// The pull request, once open; 0 before.
    #[serde(default)]
    pub pr: u64,
    /// Why CoderHelm can't write here, named (the GitHub app's access, the
    /// team's agent permissions); empty when it can.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub no_access: String,
    /// Who grants that access.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub grantor: String,
    /// What holds this repository back while the rest of the plan is built:
    /// the question a person hasn't answered about it, by its key. Empty
    /// when nothing does. [`LEFT_OUT`] when nothing of it could be built
    /// with any approach.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub held: String,
}

impl Part {
    /// Whether the run still owes this repository's work: no pull request
    /// yet, and no person-only reason keeps CoderHelm from writing there.
    /// Words that name CoderHelm's own limit are no such reason: the
    /// repository is still owed. One held by an open question isn't the
    /// next step's to build: only the answer moves it.
    pub fn owed(&self) -> bool {
        self.pr == 0 && self.held.is_empty() && self.person_only().is_none()
    }

    /// The typed hand-off for a repository CoderHelm can't write to. `None`
    /// when it can, or when the words name something CoderHelm owns (then
    /// it is CoderHelm's to find a route for, never a person's).
    pub fn person_only(&self) -> Option<PersonOnly> {
        if self.no_access.trim().is_empty() || self.pr > 0 {
            return None;
        }
        let by = match self.grantor.as_str() {
            "org_owner" => Grantor::OrgOwner,
            "team_admin" => Grantor::TeamAdmin,
            _ => Grantor::RepoAdmin,
        };
        person_only::admit(Want::Grant(by), &self.no_access).ok()
    }
}

/// [`Part::held`] of a repository none of whose tasks could be built: every
/// approach was tried, each task carries its reason in the plan, and the
/// rest of the plan ships.
pub const LEFT_OUT: &str = "left_out";

/// What the run does next about its plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Next {
    /// Every repository of the plan has its pull request.
    Done,
    /// These repositories still owe their tasks: the run builds them now.
    Build(Vec<String>),
    /// The only thing left is a repository CoderHelm can't write to.
    Person(PersonOnly),
}

/// The plan's repositories, in the plan's order (the merge order).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanRepos {
    /// The repository the plan was made and kept under (the ticket's); a
    /// continuation of the run reads its plan there.
    pub plan_repo: String,
    pub parts: Vec<Part>,
}

impl PlanRepos {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    pub fn from_json(s: &str) -> Option<PlanRepos> {
        serde_json::from_str::<PlanRepos>(s)
            .ok()
            .filter(|p| !p.parts.is_empty())
    }

    /// The plan read from a task list with `## owner/name` sections, one
    /// part per section in order; `None` for a single-repository plan. A
    /// section is a repository only under the plan repository's owner (a
    /// run reaches the repositories of one installation): `## src/api` is a
    /// folder heading, never a part.
    pub fn of_tasks(plan_repo: &str, tasks_md: &str) -> Option<PlanRepos> {
        let owner = plan_repo.split_once('/').map(|(o, _)| o);
        let mut parts: Vec<Part> = Vec::new();
        for line in tasks_md.lines() {
            if let Some(h) = line.strip_prefix("## ") {
                let h = h.trim();
                if names_repo(h, owner) {
                    parts.push(Part {
                        repo: h.to_string(),
                        ..Default::default()
                    });
                }
                continue;
            }
            let Some(p) = parts.last_mut() else { continue };
            let (d, t) = count_tasks(line);
            p.done += d;
            p.tasks += t;
        }
        (parts.len() >= 2).then(|| PlanRepos {
            plan_repo: plan_repo.to_string(),
            parts,
        })
    }

    /// The part for `repo`.
    pub fn part_mut(&mut self, repo: &str) -> Option<&mut Part> {
        self.parts
            .iter_mut()
            .find(|p| p.repo.eq_ignore_ascii_case(repo))
    }

    /// Records the pull requests the run has (`owner/name`, number).
    pub fn with_prs<'a>(mut self, prs: impl IntoIterator<Item = (&'a str, u64)>) -> Self {
        for (repo, n) in prs {
            if let Some(p) = self.part_mut(repo) {
                if n > 0 {
                    p.pr = n;
                    p.no_access.clear();
                    p.held.clear();
                }
            }
        }
        self
    }

    /// The repositories the run still owes, in the plan's order.
    pub fn owed(&self) -> Vec<String> {
        self.parts
            .iter()
            .filter(|p| p.owed())
            .map(|p| p.repo.clone())
            .collect()
    }

    /// What the run does next about its plan: build what it owes first;
    /// a person only for a repository CoderHelm can't write to.
    pub fn next(&self) -> Next {
        let owed = self.owed();
        if !owed.is_empty() {
            return Next::Build(owed);
        }
        match self.parts.iter().find_map(Part::person_only) {
            Some(p) => Next::Person(p),
            None => Next::Done,
        }
    }

    /// "part 1 of 2" for `repo`, by the plan's order.
    pub fn part_label(&self, repo: &str) -> Option<String> {
        let i = self
            .parts
            .iter()
            .position(|p| p.repo.eq_ignore_ascii_case(repo))?;
        Some(format!("part {} of {}", i + 1, self.parts.len()))
    }

    /// Tasks done and planned, across every repository ("8 of 29").
    pub fn counts(&self) -> (u32, u32) {
        self.parts
            .iter()
            .fold((0, 0), |(d, t), p| (d + p.done.min(p.tasks), t + p.tasks))
    }

    /// One plain line for the run page while the run builds what it owes.
    pub fn building_line(&self) -> Option<String> {
        let owed = self.owed();
        if owed.is_empty() {
            return None;
        }
        let parts: Vec<String> = owed
            .iter()
            .filter_map(|r| self.part_label(r).map(|l| format!("{r} ({l})")))
            .collect();
        Some(format!(
            "CoderHelm is building the rest of the plan in {}; its pull request opens linked to the others.",
            parts.join(" and ")
        ))
    }
}

// ── A planned change in another repository with no pull request ─────────

/// The block at the very top of a description while a change the plan puts
/// in another connected repository has no pull request.
pub const ELSEWHERE_START: &str = "<!-- coderhelm:elsewhere -->";
pub const ELSEWHERE_END: &str = "<!-- /coderhelm:elsewhere -->";
/// How the block's line starts.
pub const NOT_FINISHED: &str = "**Not finished:**";
/// Words of the change, at most, in the line.
const CHANGE_WORDS: usize = 25;

/// A change the plan puts in another repository that has no pull request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Elsewhere {
    /// `owner/name`.
    pub repo: String,
    /// The change, in the plan's words.
    pub change: String,
}

impl Elsewhere {
    /// The one line a reader, the run page and For you show.
    pub fn line(&self) -> String {
        let words: Vec<&str> = self.change.split_whitespace().collect();
        let mut change = words
            .iter()
            .take(CHANGE_WORDS)
            .copied()
            .collect::<Vec<_>>()
            .join(" ");
        if words.len() > CHANGE_WORDS {
            change.push_str(" ...");
        }
        let change = change.trim_end_matches('.');
        let change = match change.chars().next() {
            Some(c) => format!("{}{}", c.to_lowercase(), &change[c.len_utf8()..]),
            None => String::new(),
        };
        format!("Not finished: {} still needs {change}.", self.repo)
    }
}

/// The deterministic check at the pull request and at the hand-off: every
/// change the plan puts in another repository the team connected
/// (`planned`: repository, change) against the repositories the run has a
/// pull request in (`with_prs`). A repository that isn't connected is not
/// CoderHelm's to open (it stays under "Not in this PR"); the run's own
/// repository is this pull request. One per repository, in the plan's order.
pub fn missing_prs(
    planned: &[(String, String)],
    connected: &[String],
    with_prs: &[String],
    primary: &str,
) -> Vec<Elsewhere> {
    let has = |list: &[String], r: &str| list.iter().any(|x| x.trim().eq_ignore_ascii_case(r));
    let mut out: Vec<Elsewhere> = Vec::new();
    for (repo, change) in planned {
        let repo = repo.trim();
        if repo.is_empty()
            || repo.eq_ignore_ascii_case(primary)
            || !has(connected, repo)
            || has(with_prs, repo)
            || out.iter().any(|e| e.repo.eq_ignore_ascii_case(repo))
        {
            continue;
        }
        out.push(Elsewhere {
            repo: repo.to_string(),
            change: change.split_whitespace().collect::<Vec<_>>().join(" "),
        });
    }
    out
}

/// The block for the top of the description: one line per repository.
/// Empty when nothing is missing.
pub fn elsewhere_section(missing: &[Elsewhere]) -> String {
    if missing.is_empty() {
        return String::new();
    }
    let lines: Vec<String> = missing
        .iter()
        .map(|e| {
            format!(
                "{NOT_FINISHED} {}",
                e.line().trim_start_matches("Not finished: ")
            )
        })
        .collect();
    format!("{ELSEWHERE_START}\n{}\n{ELSEWHERE_END}", lines.join("\n"))
}

/// The lines of the block a description carries, each as the run page and
/// For you show it ("Not finished: ..."). Empty when there is none.
pub fn elsewhere_lines(body: &str) -> Vec<String> {
    let Some(a) = body.find(ELSEWHERE_START) else {
        return Vec::new();
    };
    let rest = &body[a + ELSEWHERE_START.len()..];
    let inner = rest.find(ELSEWHERE_END).map_or(rest, |e| &rest[..e]);
    inner
        .lines()
        .filter_map(|l| l.trim().strip_prefix(NOT_FINISHED))
        .map(|l| format!("Not finished: {}", l.trim()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const TASKS: &str = "## acme/bookstore-infra\n\
        - [x] 1.1 Add the nightly stock sync module\n\
        - [x] 1.2 Schedule it at 02:00\n\
        ## acme/bookstore-api\n\
        - [x] 2.1 Write the sync handler\n\
        - [ ] 2.2 Test the handler\n\
        - [ ] 2.3 Add the migration\n\
        - [ ] 2.4 Deploy workflow for the function\n";

    #[test]
    fn a_two_repo_plan_owes_the_repo_without_a_pull_request() {
        let p = PlanRepos::of_tasks("acme/bookstore-api", TASKS)
            .unwrap()
            .with_prs([("acme/bookstore-infra", 41)]);
        assert_eq!(p.owed(), vec!["acme/bookstore-api".to_string()]);
        assert_eq!(p.next(), Next::Build(vec!["acme/bookstore-api".into()]));
        assert_eq!(p.counts(), (3, 6));
        assert_eq!(
            p.part_label("acme/bookstore-api").as_deref(),
            Some("part 2 of 2")
        );
        let line = p.building_line().unwrap();
        assert!(line.contains("acme/bookstore-api (part 2 of 2)"), "{line}");
        assert_eq!(crate::rendered::person_text(&line), None, "{line}");
        let done = p.with_prs([("acme/bookstore-api", 12)]);
        assert_eq!(done.next(), Next::Done);
        assert_eq!(PlanRepos::from_json(&done.to_json()), Some(done));
    }

    #[test]
    fn a_repo_coderhelm_cannot_write_to_is_the_one_person_only_reason() {
        let mut p = PlanRepos::of_tasks("acme/bookstore-api", TASKS)
            .unwrap()
            .with_prs([("acme/bookstore-infra", 41)]);
        let part = p.part_mut("acme/bookstore-api").unwrap();
        part.no_access = "Grant the CoderHelm GitHub app write access to acme/bookstore-api".into();
        part.grantor = "org_owner".into();
        match p.next() {
            Next::Person(who) => {
                assert_eq!(who.code(), "grant");
                // The hand-off's words stay out of the test's own output.
                assert!(who.line().contains("acme/bookstore-api"));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn words_about_coderhelms_own_limits_never_become_a_persons() {
        let mut p = PlanRepos::of_tasks("acme/bookstore-api", TASKS).unwrap();
        let part = p.part_mut("acme/bookstore-api").unwrap();
        part.no_access = "The step reached its time limit".into();
        // No person: never "waiting on a person" for CoderHelm's own time,
        // and the repository is still the run's to build.
        assert!(part.person_only().is_none());
        assert!(part.owed());
        assert_eq!(
            p.next(),
            Next::Build(vec![
                "acme/bookstore-infra".into(),
                "acme/bookstore-api".into()
            ])
        );
    }

    #[test]
    fn a_single_repo_plan_is_none() {
        assert!(PlanRepos::of_tasks("acme/web", "- [ ] 1.1 Fix the cart\n").is_none());
        // Folder headings in a one-repository task list are not parts.
        assert!(PlanRepos::of_tasks(
            "acme/web",
            "## src/api\n- [ ] 1.1 Cart route\n## docs/site\n- [ ] 2.1 Cart page\n"
        )
        .is_none());
        assert!(PlanRepos::from_json("{\"plan_repo\":\"a/b\",\"parts\":[]}").is_none());
    }

    #[test]
    fn a_planned_change_in_a_connected_repo_without_a_pr_is_missing() {
        let planned = vec![
            (
                "acme/vendor-sync".to_string(),
                "Exclude the gift card item by its ID in the vendor import.".to_string(),
            ),
            ("acme/not-connected".to_string(), "Anything".to_string()),
            ("acme/site".to_string(), "The page".to_string()),
        ];
        let connected = vec!["acme/site".to_string(), "acme/vendor-sync".to_string()];
        let missing = missing_prs(&planned, &connected, &["acme/site".into()], "acme/site");
        assert_eq!(missing.len(), 1);
        assert_eq!(
            missing[0].line(),
            "Not finished: acme/vendor-sync still needs exclude the gift card item by its ID in the vendor import."
        );
        let block = elsewhere_section(&missing);
        assert!(block.starts_with(ELSEWHERE_START));
        assert_eq!(elsewhere_lines(&block), vec![missing[0].line()]);
        // Once its pull request is open, nothing is missing.
        assert!(missing_prs(
            &planned,
            &connected,
            &["acme/site".into(), "acme/vendor-sync".into()],
            "acme/site"
        )
        .is_empty());
    }
}
