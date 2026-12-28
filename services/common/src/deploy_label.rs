//! The repository's deploy label as part of the preview check, not only a
//! wait before the merge.
//!
//! A repository can name labels its own CI reacts to (`deploy_label` in the
//! reviewer settings): a deploy to a preview environment, often followed by
//! end-to-end runs on real devices or browsers. CoderHelm put the label on
//! its pull request when it opened it, and the auto-merge gate waited for
//! that CI before merging. Nothing else looked at it: a pull request was
//! marked ready while the labelled workflow was still running, its
//! description never said whether that workflow passed, and a workflow that
//! takes its own label off when its run ends ("a label as a button") never
//! ran again after a fix round pushed a new commit.
//!
//! The deploy label's workflows are read the way the preview's are, into
//! the one record of the head's preview (`crate::preview::State`,
//! `preview_state` on the run):
//!
//! - [`covers`]: the jobs that ask for a configured deploy label (and the
//!   jobs that need them) cover the change like the preview plan's, each
//!   with the label that starts it. Their runs on the head are read, waited
//!   for and quoted like any covering check.
//! - [`removed_by`] / [`put_back`]: a label is added on a head only when it
//!   was never on the pull request, or a workflow or CoderHelm took it off
//!   (the button case). One a person or another app took off, or that
//!   CoderHelm can't tell who took off, stays off ([`KeptOff`]), and the
//!   description says so. This holds for every label CoderHelm adds, the
//!   preview plan's too, and in the auto-merge gate.
//! - [`skipped`]: a check the repository's own workflow skipped although its
//!   label is on (a first job that takes the label only from a person, say)
//!   is an answer: nothing runs, so nothing is waited for.

use serde::{Deserialize, Serialize};

use crate::e2e::workflow_gate::{self, WorkflowGate};
use crate::preview::{self as pv, CheckResult, Covering, Outcome};

/// After a deploy label is added, how long a "green" result is not trusted
/// unless a check has started since (label-triggered workflows take a
/// moment to register their checks). Used by the auto-merge gate.
pub const GRACE_SECS: i64 = 180;

/// The labels a repository's `deploy_label` setting names (comma separated).
pub fn configured(setting: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for l in setting.split(',').map(str::trim).filter(|l| !l.is_empty()) {
        if !out.iter().any(|o| o.eq_ignore_ascii_case(l)) {
            out.push(l.to_string());
        }
    }
    out
}

/// Whether a workflow's jobs ask for one of `labels`: the workflow the
/// deploy label starts.
pub fn starts(gate: &WorkflowGate, labels: &[String]) -> bool {
    gate.labels()
        .iter()
        .any(|p| labels.iter().any(|l| workflow_gate::matches(p, l)))
}

/// The name a job's check is shown under: its `name` (up to an expression,
/// for a matrix), else its key.
fn check_name(id: &str, name: &str) -> String {
    let n = match name.find("${{") {
        Some(i) => name[..i].trim_end().trim_end_matches('(').trim_end(),
        None => name.trim(),
    };
    if n.is_empty() {
        id.to_string()
    } else {
        n.to_string()
    }
}

/// The checks the deploy label's workflows run on a pull request: every job
/// that asks for one of `labels` (with the jobs that need such a job), from
/// each workflow file (`(path, text)`), with the label that starts it.
pub fn covers(workflows: &[(String, String)], labels: &[String]) -> Vec<Covering> {
    let mut out: Vec<Covering> = Vec::new();
    if labels.is_empty() {
        return out;
    }
    for (path, text) in workflows {
        let gate = workflow_gate::read(text);
        for job in &gate.jobs {
            let label = job.ways.iter().find_map(|w| {
                w.need.iter().find_map(|p| {
                    labels
                        .iter()
                        .find(|l| workflow_gate::matches(p, l))
                        .cloned()
                })
            });
            let Some(label) = label else { continue };
            let check = check_name(&job.id, &job.name);
            if out.iter().any(|c| c.check.eq_ignore_ascii_case(&check)) {
                continue;
            }
            out.push(Covering {
                role: Some(pv::role_of(&check)),
                check,
                workflow: path.clone(),
                label,
            });
        }
    }
    out
}

/// The deploy label's covering checks whose workflow skips drafts: they
/// run once the pull request is marked ready (`preview::Plan::draft_gated`).
pub fn draft_gated(workflows: &[(String, String)], covers: &[Covering]) -> Vec<String> {
    covers
        .iter()
        .filter(|c| {
            workflows
                .iter()
                .any(|(path, text)| path == &c.workflow && workflow_gate::read(text).draft)
        })
        .map(|c| c.check.clone())
        .collect()
}

/// The preview plan's covering checks with the deploy label's: one entry
/// per check. A check both name keeps the plan's role and gets the label.
pub fn with_covers(plan: &[Covering], deploy: &[Covering]) -> Vec<Covering> {
    let mut out: Vec<Covering> = plan.to_vec();
    for d in deploy {
        match out
            .iter_mut()
            .find(|c| c.check.eq_ignore_ascii_case(&d.check))
        {
            Some(c) => c.label = d.label.clone(),
            None => out.push(d.clone()),
        }
    }
    out
}

/// Whether the head's preview already ran `label` on `head`: CoderHelm
/// added it there, or a check a cover with that label names ran (not
/// skipped). The auto-merge gate then leaves it off, so one commit never
/// gets a second deploy.
pub fn ran_on(st: &pv::State, head: &str, label: &str) -> bool {
    if st.head != head || head.is_empty() {
        return false;
    }
    if st
        .labels_added
        .iter()
        .any(|a| a.eq_ignore_ascii_case(label))
    {
        return true;
    }
    let covers: Vec<Covering> = st
        .covers
        .iter()
        .filter(|c| c.label.eq_ignore_ascii_case(label))
        .cloned()
        .collect();
    st.checks
        .iter()
        .any(|r| r.outcome != pv::Outcome::Skipped && pv::is_covering(&covers, &r.name))
}

/// Who last took a label off the pull request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RemovedBy {
    /// A workflow (`github-actions[bot]`) or CoderHelm's own app.
    Workflow,
    Person,
    /// Another app or bot account (GitHub's `Bot` actors, `…[bot]` logins).
    OtherApp,
    /// The pull request's events couldn't be read, or the removal names no
    /// one.
    Unknown,
    /// The events show no removal: the label was never taken off.
    Never,
}

impl RemovedBy {
    /// Who took the label off, in words.
    pub fn who(self) -> &'static str {
        match self {
            RemovedBy::Workflow => "its workflow",
            RemovedBy::Person => "a person",
            RemovedBy::OtherApp => "another app",
            RemovedBy::Unknown | RemovedBy::Never => "someone CoderHelm couldn't identify",
        }
    }

    /// CoderHelm may put the label on: it was never taken off, or its
    /// workflow (or CoderHelm) took it off.
    pub fn may_put_back(self) -> bool {
        matches!(self, RemovedBy::Workflow | RemovedBy::Never)
    }
}

/// Who took `label` off last, from the pull request's events (oldest
/// first, `None` when they couldn't be read). `bots` are the logins that
/// count as a workflow.
pub fn removed_by(events: Option<&serde_json::Value>, label: &str, bots: &[&str]) -> RemovedBy {
    let Some(events) = events else {
        return RemovedBy::Unknown;
    };
    let last = events.as_array().into_iter().flatten().rfind(|e| {
        e["event"].as_str() == Some("unlabeled")
            && e["label"]["name"]
                .as_str()
                .is_some_and(|n| n.eq_ignore_ascii_case(label))
    });
    let Some(actor) = last.map(|e| &e["actor"]) else {
        return RemovedBy::Never;
    };
    match actor["login"].as_str() {
        None => RemovedBy::Unknown,
        Some(a) if bots.iter().any(|b| b.eq_ignore_ascii_case(a)) => RemovedBy::Workflow,
        Some(a) if actor["type"].as_str() == Some("Bot") || a.ends_with("[bot]") => {
            RemovedBy::OtherApp
        }
        Some(_) => RemovedBy::Person,
    }
}

/// A label CoderHelm left off this head.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeptOff {
    pub label: String,
    pub by: RemovedBy,
}

impl KeptOff {
    /// One sentence for the full test evidence and the preview's why.
    pub fn line(&self) -> String {
        format!(
            "`{}` was taken off by {}, so CoderHelm left it off this head",
            self.label.replace('`', "'"),
            self.by.who()
        )
    }
}

/// The labels among `want` CoderHelm may add, and the ones it leaves off,
/// from the pull request's events (`None` when they couldn't be read).
pub fn put_back(
    want: &[String],
    events: Option<&serde_json::Value>,
    bots: &[&str],
) -> (Vec<String>, Vec<KeptOff>) {
    let mut add = Vec::new();
    let mut off = Vec::new();
    for l in want {
        let by = removed_by(events, l, bots);
        if by.may_put_back() {
            add.push(l.clone());
        } else {
            off.push(KeptOff {
                label: l.clone(),
                by,
            });
        }
    }
    (add, off)
}

/// What the pull request and its head say of the checks a label starts, as
/// [`skipped`] reads it.
pub struct SkipFacts<'a> {
    /// The workflow files, `(path, text)`.
    pub workflows: &'a [(String, String)],
    /// Covering checks that skip drafts: they run once it is ready.
    pub draft_gated: &'a [String],
    /// The labels on the pull request, with those CoderHelm added on this
    /// head (a workflow may take its own label off again).
    pub labels: &'a [String],
    /// The pull request's events, oldest first; `None` when unread.
    pub events: Option<&'a serde_json::Value>,
    /// The head's workflow runs; `None` when unread.
    pub runs: Option<&'a [serde_json::Value]>,
    /// When this head was first waited on, and now (unix seconds).
    pub waiting_since: i64,
    pub now: i64,
}

/// What [`skipped`] finds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Skipped {
    /// Nothing skipped, or no label that is on explains it.
    No,
    /// These were skipped so far, and the label's own run is unfinished
    /// (`known_at` is `None`) or may still be to come: known at that time
    /// (unix seconds).
    Pending {
        names: Vec<String>,
        known_at: Option<i64>,
    },
    /// The repository's workflow skipped these checks on the head.
    Answer(Vec<String>),
}

fn unix(v: &serde_json::Value) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(v.as_str()?)
        .ok()
        .map(|t| t.timestamp())
}

/// The labels on the pull request that start a covering check: the one it
/// names, else those a label combination of its job is met by.
fn starting_labels(c: &Covering, f: &SkipFacts<'_>) -> Vec<String> {
    let on = |p: &str| f.labels.iter().find(|l| workflow_gate::matches(p, l));
    if !c.label.is_empty() {
        return f
            .labels
            .iter()
            .filter(|l| l.eq_ignore_ascii_case(&c.label))
            .cloned()
            .collect();
    }
    let gates = f.workflows.iter().filter(|(path, _)| *path == c.workflow);
    gates
        .filter_map(|(_, text)| {
            let gate = workflow_gate::read(text);
            let way = gate.job_for(&c.check)?.ways.iter().find(|w| {
                w.need.iter().all(|p| on(p).is_some()) && !w.forbid.iter().any(|p| on(p).is_some())
            })?;
            Some(way.need.iter().filter_map(|p| on(p).cloned()).collect())
        })
        .next()
        .unwrap_or_default()
}

/// When the last of `labels` was put on, from the pull request's events.
fn put_on_at(labels: &[String], events: Option<&serde_json::Value>) -> Option<i64> {
    events?
        .as_array()?
        .iter()
        .filter(|e| e["event"].as_str() == Some("labeled"))
        .filter(|e| {
            e["label"]["name"]
                .as_str()
                .is_some_and(|n| labels.iter().any(|l| l.eq_ignore_ascii_case(n)))
        })
        .filter_map(|e| unix(&e["created_at"]))
        .max()
}

/// Whether the repository's own workflow skipped the checks a label starts
/// (`covers`, with their `results` on the head) although the label is on.
///
/// The proof is the workflow's own run: one made for this head since the
/// label was put on has completed as success or skipped, and none of that
/// workflow is unfinished. A run that failed says why its later jobs were
/// skipped: that is a failure, not this.
/// GitHub doesn't say which event a run is for, so for [`GRACE_SECS`] after
/// the label a completed run may be another label's, with the label's own
/// still to be listed. With no such run (or the runs or events unread) the
/// skip stands after `preview_find::GRACE_MINS`.
///
/// A check that skips drafts is never one of these: it runs once the pull
/// request is marked ready.
pub fn skipped(covers: &[Covering], results: &[CheckResult], f: &SkipFacts<'_>) -> Skipped {
    if results
        .iter()
        .any(|r| !matches!(r.outcome, Outcome::Passed | Outcome::Skipped))
    {
        return Skipped::No;
    }
    let mut names: Vec<String> = Vec::new();
    let mut known_at = f.now;
    let mut unfinished = false;
    for c in covers {
        let mine: Vec<&CheckResult> = results
            .iter()
            .filter(|r| pv::is_covering(std::slice::from_ref(c), &r.name))
            .collect();
        if mine.iter().any(|r| r.outcome == Outcome::Passed) {
            continue;
        }
        let labels = starting_labels(c, f);
        if labels.is_empty() || f.draft_gated.contains(&c.check) {
            return Skipped::No;
        }
        let runs: Option<Vec<&serde_json::Value>> = f.runs.map(|all| {
            all.iter()
                .filter(|r| r["path"].as_str() == Some(c.workflow.as_str()))
                .collect()
        });
        unfinished |= runs
            .iter()
            .flatten()
            .any(|r| r["status"].as_str() != Some("completed"));
        let put_on = put_on_at(&labels, f.events);
        let since = |r: &serde_json::Value| {
            put_on
                .zip(unix(&r["created_at"]))
                .is_some_and(|(at, t)| t >= at)
        };
        let ended = |r: &serde_json::Value| r["conclusion"].as_str().unwrap_or("").to_string();
        let ran_since = runs
            .iter()
            .flatten()
            .any(|r| since(r) && matches!(ended(r).as_str(), "success" | "skipped"));
        // Cancelled for a newer run of the same head: that one tells.
        let failed = runs.iter().flatten().any(|r| {
            (since(r) || !ran_since)
                && !matches!(ended(r).as_str(), "" | "success" | "skipped" | "cancelled")
        });
        if failed {
            return Skipped::No;
        }
        if !ran_since && mine.is_empty() {
            // Nothing of it reported and no run explains that: its own
            // budget bounds the wait.
            unfinished = true;
        }
        let at = match put_on {
            Some(at) if ran_since => at + GRACE_SECS,
            at => at.unwrap_or(0).max(f.waiting_since) + crate::preview_find::GRACE_MINS * 60,
        };
        known_at = known_at.max(at);
        for r in mine {
            if !names.contains(&r.name) {
                names.push(r.name.clone());
            }
        }
    }
    if names.is_empty() {
        Skipped::No
    } else if unfinished || known_at > f.now {
        Skipped::Pending {
            names,
            known_at: (!unfinished).then_some(known_at),
        }
    } else {
        Skipped::Answer(names)
    }
}

/// Whether a deploy, preview or end-to-end check is among the skipped
/// `names`: the change can't be called checked on what else passed (the
/// first job that refused the label passed too).
pub fn unproven(names: &[String]) -> bool {
    names.iter().any(|n| {
        n.to_ascii_lowercase().contains("deploy")
            || matches!(pv::role_of(n), pv::Role::Preview | pv::Role::E2e)
    })
}

/// One plain reason for checks the repository's workflow skipped
/// ([`skipped`]). Says the change wasn't deployed only when a deploy is
/// among them and no deploy passed.
pub fn skipped_line(names: &[String], results: &[CheckResult]) -> String {
    let deploy = |n: &str| n.to_ascii_lowercase().contains("deploy");
    let undeployed = names.iter().any(|n| deploy(n))
        && !results
            .iter()
            .any(|r| r.outcome == Outcome::Passed && deploy(&r.name));
    let list: Vec<String> = names
        .iter()
        .map(|n| format!("`{}`", n.replace('`', "'")))
        .collect();
    let one = list.len() == 1;
    format!(
        "{} {} skipped by the repository's own workflow, so {}. If the workflow accepts the label \
         only from a person, remove the label and add it again",
        list.join(", "),
        if one { "was" } else { "were" },
        match (undeployed, one) {
            (true, _) => "this change was not deployed",
            (false, true) => "it did not run on this commit",
            (false, false) => "they did not run on this commit",
        }
    )
}

/// Pure: may a green result be trusted yet, given when deploy labels were
/// added? Until a check has started since (or [`GRACE_SECS`] passed) green
/// means "not yet".
pub fn settled(labels_added_at: Option<i64>, latest_start: Option<i64>, now: i64) -> bool {
    match labels_added_at {
        None => true,
        Some(added) => now - added >= GRACE_SECS || latest_start.is_some_and(|s| s >= added),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn labels() -> Vec<String> {
        vec!["CI:DEPLOY_PREVIEW".into()]
    }

    const DEPLOY: &str = r#"
on:
  pull_request:
    types: [labeled, synchronize]
jobs:
  deploy:
    name: Deploy app
    if: contains(github.event.pull_request.labels.*.name, 'CI:DEPLOY_PREVIEW')
    runs-on: x
  devices:
    name: Device tests (${{ matrix.platform }})
    needs: deploy
    runs-on: x
  unit:
    name: unit tests
    runs-on: x
"#;

    #[test]
    fn the_setting_is_a_list_of_labels() {
        assert_eq!(
            configured(" CI:DEPLOY_PREVIEW , e2e:devices,,ci:deploy_preview"),
            vec!["CI:DEPLOY_PREVIEW", "e2e:devices"]
        );
        assert!(configured("  ").is_empty());
    }

    #[test]
    fn a_workflow_whose_jobs_ask_for_the_label_is_the_deploy_workflow() {
        assert!(starts(&workflow_gate::read(DEPLOY), &labels()));
        let prefix = workflow_gate::read(
            "jobs:\n  e2e:\n    if: startsWith(github.event.label.name, 'E2E:')\n    runs-on: x\n",
        );
        assert!(starts(&prefix, &["E2E:devices".into()]));
        assert!(!starts(&prefix, &labels()));
    }

    #[test]
    fn the_deploy_labels_jobs_cover_the_change_with_the_label_that_starts_them() {
        let wfs = vec![(
            ".github/workflows/deploy.yml".to_string(),
            DEPLOY.to_string(),
        )];
        let c = covers(&wfs, &labels());
        let names: Vec<&str> = c.iter().map(|x| x.check.as_str()).collect();
        // The deploy job, and the device job that needs it; never the unit
        // tests, which ask for no label.
        assert_eq!(names, vec!["Deploy app", "Device tests"]);
        assert!(c.iter().all(|x| x.label == "CI:DEPLOY_PREVIEW"));
        assert!(c
            .iter()
            .all(|x| x.workflow == ".github/workflows/deploy.yml"));
        // A matrix variant's check is the covering job's.
        assert!(pv::is_covering(&c, "Device tests (ios)"));
        assert!(covers(&wfs, &[]).is_empty());
        assert!(covers(&wfs, &["other".into()]).is_empty()); // Its workflow runs on drafts: nothing waits for it to be ready.
        assert!(draft_gated(&wfs, &c).is_empty());
        let drafty = vec![(
            ".github/workflows/deploy.yml".to_string(),
            DEPLOY.replace(
                "if: contains(",
                "if: github.event.pull_request.draft == false && contains(",
            ),
        )];
        assert_eq!(
            draft_gated(&drafty, &covers(&drafty, &labels())),
            vec!["Deploy app".to_string(), "Device tests".to_string()]
        );
    }

    #[test]
    fn a_check_the_plan_and_the_label_both_name_is_one_covering_check() {
        let plan = vec![Covering {
            check: "Deploy app".into(),
            role: Some(pv::Role::Preview),
            workflow: "w.yml".into(),
            label: String::new(),
        }];
        let deploy = vec![
            Covering {
                check: "deploy app".into(),
                role: Some(pv::Role::Other),
                workflow: "w.yml".into(),
                label: "CI:DEPLOY_PREVIEW".into(),
            },
            Covering {
                check: "Device tests".into(),
                role: Some(pv::Role::Other),
                workflow: "w.yml".into(),
                label: "CI:DEPLOY_PREVIEW".into(),
            },
        ];
        let all = with_covers(&plan, &deploy);
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].role, Some(pv::Role::Preview));
        assert_eq!(all[0].label, "CI:DEPLOY_PREVIEW");
        assert_eq!(all[1].check, "Device tests");
    }

    #[test]
    fn a_label_is_put_back_only_after_its_workflow_took_it_off_or_when_never_removed() {
        let bots = ["github-actions[bot]", "coderhelm[bot]"];
        let ev = |login: &str, kind: Option<&str>| {
            let mut actor = json!({ "login": login });
            if let Some(k) = kind {
                actor["type"] = json!(k);
            }
            json!([
                {"event": "labeled", "label": {"name": "CI:DEPLOY_PREVIEW"}, "actor": {"login": "coderhelm[bot]"}},
                {"event": "unlabeled", "label": {"name": "ci:deploy_preview"}, "actor": actor}
            ])
        };
        let by = |e: Option<&serde_json::Value>| removed_by(e, "CI:DEPLOY_PREVIEW", &bots);
        assert_eq!(
            by(Some(&ev("github-actions[bot]", None))),
            RemovedBy::Workflow
        );
        assert_eq!(by(Some(&ev("coderhelm[bot]", None))), RemovedBy::Workflow);
        assert_eq!(by(Some(&ev("dana", Some("User")))), RemovedBy::Person);
        assert_eq!(
            by(Some(&ev("deploy-bot[bot]", Some("Bot")))),
            RemovedBy::OtherApp
        );
        // Never taken off, or the events unreadable: different answers.
        assert_eq!(by(Some(&json!([]))), RemovedBy::Never);
        assert_eq!(by(None), RemovedBy::Unknown);

        let want = labels();
        let (add, off) = put_back(&want, Some(&ev("github-actions[bot]", None)), &bots);
        assert_eq!((add, off.len()), (want.clone(), 0));
        let (add, off) = put_back(&want, Some(&json!([])), &bots);
        assert_eq!((add, off.len()), (want.clone(), 0));
        for events in [Some(ev("dana", Some("User"))), None] {
            let (add, off) = put_back(&want, events.as_ref(), &bots);
            assert!(add.is_empty());
            assert_eq!(off[0].label, "CI:DEPLOY_PREVIEW");
        }
        let (_, off) = put_back(&want, Some(&ev("dana", Some("User"))), &bots);
        assert_eq!(
            off[0].line(),
            "`CI:DEPLOY_PREVIEW` was taken off by a person, so CoderHelm left it off this head"
        );
        let (_, off) = put_back(&want, None, &bots);
        assert_eq!(
            off[0].line(),
            "`CI:DEPLOY_PREVIEW` was taken off by someone CoderHelm couldn't identify, so \
             CoderHelm left it off this head"
        );
    }

    #[test]
    fn a_label_the_preview_already_ran_on_this_head_is_known() {
        let run = |name: &str, outcome: pv::Outcome| pv::CheckResult {
            name: name.into(),
            outcome,
            url: String::new(),
            environment: String::new(),
            no_jobs: false,
        };
        let st = |labels_added: Vec<String>, checks: Vec<pv::CheckResult>| pv::State {
            head: "H".into(),
            covers: vec![Covering {
                check: "Deploy app".into(),
                label: "CI:DEPLOY_PREVIEW".into(),
                ..Default::default()
            }],
            labels_added,
            checks,
            ..Default::default()
        };
        // Its check ran on this head (the workflow then took the label off).
        let ran = st(vec![], vec![run("Deploy app", pv::Outcome::Passed)]);
        assert!(ran_on(&ran, "H", "ci:deploy_preview"));
        // CoderHelm added it on this head.
        assert!(ran_on(&st(labels(), vec![]), "H", "CI:DEPLOY_PREVIEW"));
        // Another head, only a skipped run, or another label: not run here.
        assert!(!ran_on(&ran, "H2", "CI:DEPLOY_PREVIEW"));
        let skipped = st(vec![], vec![run("Deploy app", pv::Outcome::Skipped)]);
        assert!(!ran_on(&skipped, "H", "CI:DEPLOY_PREVIEW"));
        assert!(!ran_on(&ran, "H", "other"));
    }

    #[test]
    fn green_is_not_trusted_until_label_ci_starts() {
        let added = 1_000;
        assert!(!settled(Some(added), Some(added - 50), added + 30));
        assert!(settled(Some(added), Some(added + 10), added + 30));
        assert!(settled(Some(added), None, added + GRACE_SECS));
        assert!(settled(None, None, added));
    }

    const GUARDED: &str = r#"
on:
  pull_request:
    types: [labeled, synchronize]
jobs:
  who:
    name: Who added the label
    if: contains(github.event.pull_request.labels.*.name, 'CI:DEPLOY_PREVIEW')
    runs-on: x
  deploy:
    name: Deploy app
    needs: who
    if: needs.who.outputs.allowed == 'true'
    runs-on: x
"#;
    const LABELED: &str = "2026-11-17T10:00:00Z";

    fn at(hms: &str) -> i64 {
        chrono::DateTime::parse_from_rfc3339(&format!("2026-11-17T{hms}Z"))
            .unwrap()
            .timestamp()
    }
    fn result(name: &str, outcome: Outcome) -> CheckResult {
        CheckResult {
            name: name.into(),
            outcome,
            url: String::new(),
            environment: String::new(),
            no_jobs: false,
        }
    }
    fn wf_run(status: &str, created: &str) -> serde_json::Value {
        let ended = (status == "completed").then_some("success");
        json!({"path": "deploy.yml", "event": "pull_request", "status": status, "conclusion": ended, "created_at": created})
    }

    fn pending(known_at: Option<&str>) -> Skipped {
        Skipped::Pending {
            names: vec!["Deploy app".into()],
            known_at: known_at.map(at),
        }
    }

    /// [`skipped`] on the guarded workflow, first waited on at 10:00:00.
    fn read_skip(
        deploy: Outcome,
        runs: Option<&[serde_json::Value]>,
        on: &[String],
        gated: &[String],
        now: &str,
    ) -> Skipped {
        let wfs = vec![("deploy.yml".to_string(), GUARDED.to_string())];
        let events = json!([{"event": "labeled", "label": {"name": "CI:DEPLOY_PREVIEW"}, "created_at": LABELED}]);
        let results = [
            result("Who added the label", Outcome::Passed),
            result("Deploy app", deploy),
        ];
        skipped(
            &covers(&wfs, &labels()),
            &results,
            &SkipFacts {
                workflows: &wfs,
                draft_gated: gated,
                labels: on,
                events: Some(&events),
                runs,
                waiting_since: at("10:00:00"),
                now: at(now),
            },
        )
    }

    #[test]
    fn a_deploy_its_workflow_skipped_with_the_label_on_is_an_answer() {
        let done = [wf_run("completed", "2026-11-17T10:00:02Z")];
        let answer = Skipped::Answer(vec!["Deploy app".into()]);
        let on = labels();
        let read = |o, r: &[serde_json::Value], now| read_skip(o, Some(r), &on, &[], now);
        assert_eq!(read(Outcome::Skipped, &done, "10:03:00"), answer);
        // Right after the label the completed run may be another label's.
        assert_eq!(
            read(Outcome::Skipped, &done, "10:01:00"),
            pending(Some("10:03:00"))
        );
        // Its own run is listed and not finished: a wait, however long.
        let queued = [done[0].clone(), wf_run("queued", "2026-11-17T10:00:03Z")];
        assert_eq!(read(Outcome::Skipped, &queued, "10:30:00"), pending(None));
        // Running, failed or held for an approval: never this.
        for o in [Outcome::Running, Outcome::Failed, Outcome::Waiting] {
            assert_eq!(read(o, &done, "10:30:00"), Skipped::No);
        }
        assert_eq!(read(Outcome::Passed, &done, "10:30:00"), Skipped::No);
    }

    #[test]
    fn a_deploy_left_out_by_a_failed_job_is_no_skipped_deploy() {
        let ended = |conclusion: &str| {
            let mut r = wf_run("completed", "2026-11-17T10:00:02Z");
            r["conclusion"] = json!(conclusion);
            r
        };
        let on = labels();
        let read =
            |r: &[serde_json::Value]| read_skip(Outcome::Skipped, Some(r), &on, &[], "10:30:00");
        for c in ["failure", "timed_out", "startup_failure"] {
            assert_eq!(read(&[ended(c)]), Skipped::No, "{c}");
            assert_eq!(read(&[ended("success"), ended(c)]), Skipped::No, "{c}");
        }
        let answer = Skipped::Answer(vec!["Deploy app".into()]);
        assert_eq!(read(&[ended("skipped")]), answer);
        // The run a newer one took the place of says nothing.
        assert_eq!(read(&[ended("cancelled"), ended("success")]), answer);
    }

    #[test]
    fn a_skip_from_before_the_label_waits_out_the_short_grace() {
        let before = [wf_run("completed", "2026-11-17T09:59:00Z")];
        let on = labels();
        let known = pending(Some("10:06:00"));
        let answer = Skipped::Answer(vec!["Deploy app".into()]);
        // No run since the label, or the runs unread: the same grace.
        for runs in [Some(&before[..]), None] {
            assert_eq!(
                read_skip(Outcome::Skipped, runs, &on, &[], "10:05:00"),
                known
            );
            assert_eq!(
                read_skip(Outcome::Skipped, runs, &on, &[], "10:06:00"),
                answer
            );
        }
    }

    #[test]
    fn a_check_that_skips_drafts_or_lacks_its_label_keeps_its_path() {
        let done = [wf_run("completed", "2026-11-17T10:00:02Z")];
        let gated = ["Deploy app".to_string()];
        assert_eq!(
            read_skip(Outcome::Skipped, Some(&done), &labels(), &gated, "10:30:00"),
            Skipped::No
        );
        assert_eq!(
            read_skip(Outcome::Skipped, Some(&done), &[], &[], "10:30:00"),
            Skipped::No
        );
    }

    #[test]
    fn a_label_the_preview_plan_chose_is_read_from_the_workflow() {
        let wfs = vec![("deploy.yml".to_string(), GUARDED.to_string())];
        let mut c = covers(&wfs, &labels());
        c.iter_mut().for_each(|c| c.label.clear());
        let on = labels();
        let f = |labels| SkipFacts {
            workflows: &wfs,
            draft_gated: &[],
            labels,
            events: None,
            runs: None,
            waiting_since: at("10:00:00"),
            now: at("10:30:00"),
        };
        let results = [result("Deploy app", Outcome::Skipped)];
        assert_eq!(
            skipped(&c[1..], &results, &f(&on)),
            Skipped::Answer(vec!["Deploy app".into()])
        );
        assert_eq!(skipped(&c[1..], &results, &f(&[])), Skipped::No);
    }

    #[test]
    fn the_reason_never_says_more_than_was_seen() {
        let guard = result("Who added the label", Outcome::Passed);
        let line = skipped_line(&["Deploy app".into()], &[guard]);
        assert_eq!(
            line,
            "`Deploy app` was skipped by the repository's own workflow, so this change was not \
             deployed. If the workflow accepts the label only from a person, remove the label and \
             add it again"
        );
        // Something deployed: only the skipped check is spoken of.
        let up = [result("Deploy app", Outcome::Passed)];
        let line = skipped_line(&["Device tests".into()], &up);
        assert!(line.contains("so it did not run on this commit"), "{line}");
    }
}
