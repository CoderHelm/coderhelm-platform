//! What a UI proof may cause, decided in one place.
//!
//! [`Decision::of`] takes the repository's setting, who asked, and what was
//! found (a "fails" only with its evidence, so never on a page that misses a
//! host: [`super::verdict`]), and answers for everything that follows: the
//! coder's round, the description, the ready decision, and whether the check
//! holds the merge. Every reader takes its answer from here. The results
//! themselves ([`super::Proofs`]) can't be read outside `common::ui_proof`:
//!
//! ```compile_fail,E0616
//! let st = common::ui_proof::State::default();
//! let _ = st.criteria.0.iter().count();
//! ```
//!
//! The run page shows them through [`super::State::rows_to_show`], and a
//! test holds who may call that and who may read the record at all.

use super::verdict::{Failure, Verdict};
use super::State;

/// The repository's setting, for the pull request the proof is of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Setting {
    Off,
    On,
    /// On, and the merge waits for it.
    Required,
}

/// Who wanted the proof.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Asked {
    BySetting,
    ByPerson,
}

/// What was found, all criteria together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found {
    /// Nothing yet, or nothing at all: waiting, a limit, off.
    Nothing,
    /// The change touches no screen.
    NoScreen,
    /// Every criterion passes on the head.
    Passes,
    /// These fail on the head, each with its evidence.
    Fails(Vec<Failure>),
    /// None fails, and not every one could be checked: what the sandbox
    /// couldn't reach is here too.
    Open,
}

/// What the check does to the merge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Merge {
    /// It has no say.
    Free,
    Passes,
    Holds,
}

/// What happens to the pull request's description.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Description {
    /// The proof's own block is put in, and nothing else in it changes.
    OwnBlock,
    /// It is built again from the run, and the ready decision is asked
    /// again.
    Rebuilt,
}

/// Everything a proof may cause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    merge: Merge,
    description: Description,
    coder: Vec<String>,
}

/// The rule itself: `(merge, description, whether the coder gets what
/// fails)`.
fn rule(setting: Setting, asked: Asked, found: &Found) -> (Merge, Description, bool) {
    let merge = match (setting, found) {
        (Setting::Required, Found::Passes | Found::NoScreen) => Merge::Passes,
        (Setting::Required, _) => Merge::Holds,
        _ => Merge::Free,
    };
    match (setting, asked) {
        // One person's look: it shows what it found.
        (Setting::Off, Asked::ByPerson) => (merge, Description::OwnBlock, false),
        // Turned off: what it showed is taken out.
        (Setting::Off, Asked::BySetting) => (merge, Description::Rebuilt, false),
        (Setting::On | Setting::Required, _) => (
            merge,
            Description::Rebuilt,
            matches!(found, Found::Fails(_)),
        ),
    }
}

impl Decision {
    pub fn of(st: &State) -> Decision {
        let (merge, description, coder) = rule(setting(st), asked(st), &found(st));
        Decision {
            merge,
            description,
            coder: if coder {
                super::present::coder_lines(st)
            } else {
                Vec::new()
            },
        }
    }

    pub fn merge(&self) -> Merge {
        self.merge
    }

    pub fn description(&self) -> Description {
        self.description
    }

    /// What the coder gets to fix, one item for each criterion that fails;
    /// empty: no round starts.
    pub fn coder(&self) -> &[String] {
        &self.coder
    }
}

pub(super) fn setting(st: &State) -> Setting {
    if st.off || st.alone {
        Setting::Off
    } else if st.required {
        Setting::Required
    } else {
        Setting::On
    }
}

fn asked(st: &State) -> Asked {
    if st.alone || (!st.off && !st.asked_by.is_empty()) {
        Asked::ByPerson
    } else {
        Asked::BySetting
    }
}

fn found(st: &State) -> Found {
    if st.off || st.recording || !st.limit.is_empty() {
        return Found::Nothing;
    }
    if st.no_screen() {
        return Found::NoScreen;
    }
    let fails: Vec<Failure> = st
        .verdicts()
        .into_iter()
        .filter_map(|(_, v)| match v {
            Verdict::Fails(f) => Some(f),
            _ => None,
        })
        .collect();
    if !fails.is_empty() {
        Found::Fails(fails)
    } else if st.passes() {
        Found::Passes
    } else {
        Found::Open
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ui_proof::{Assertion, Held, Leg};

    fn failure() -> Failure {
        let leg = Leg {
            ran: true,
            opened: true,
            assertions: vec![Assertion {
                says: "The total shows".into(),
                passed: Some(false),
                held: Held::Code,
                ..Default::default()
            }],
            ..Default::default()
        };
        Failure::of(&leg).unwrap().unwrap()
    }

    #[test]
    fn every_setting_ask_and_finding_has_one_answer() {
        use Description::*;
        use Merge::*;
        let founds = [
            Found::Nothing,
            Found::NoScreen,
            Found::Passes,
            Found::Fails(vec![failure()]),
            Found::Open,
        ];
        for f in &founds {
            let fails = matches!(f, Found::Fails(_));
            // Off: no merge held, no round, whoever asked and whatever was
            // found.
            assert_eq!(
                rule(Setting::Off, Asked::ByPerson, f),
                (Free, OwnBlock, false)
            );
            assert_eq!(
                rule(Setting::Off, Asked::BySetting, f),
                (Free, Rebuilt, false)
            );
            let held = match f {
                Found::Passes | Found::NoScreen => Passes,
                _ => Holds,
            };
            for who in [Asked::ByPerson, Asked::BySetting] {
                assert_eq!(rule(Setting::On, who, f), (Free, Rebuilt, fails));
                assert_eq!(rule(Setting::Required, who, f), (held, Rebuilt, fails));
            }
        }
    }

    /// A way around the decision in `src` (`rel`: its path under
    /// `services/`), tests left out.
    fn around(rel: &str, src: &str) -> Option<&'static str> {
        // The run page; and who reads the record: to make it, to keep it, to
        // show it.
        const SHOWS: &[&str] = &["gateway/src/routes/run_ui_proof.rs"];
        const READS: &[&str] = &[
            "gateway/src/routes/run_ui_proof.rs",
            "worker/src/passes/description.rs",
            "worker/src/passes/pr_watch.rs",
            "worker/src/passes/ui_proof.rs",
            "worker/src/passes/ui_proof_expo.rs",
        ];
        const JUDGES: &[&str] = &["decision.rs", "mod.rs", "present.rs", "verdict.rs"];
        if rel.contains("/incidents/") || rel.ends_with("/tests.rs") || rel.ends_with("/browser.rs")
        {
            return None;
        }
        let src = src.split("\n#[cfg(test)]").next().unwrap_or("");
        if let Some(name) = rel.strip_prefix("common/src/ui_proof/") {
            let judges = src.contains("Verdict::") || src.contains(".verdict()");
            return (judges && !JUDGES.contains(&name)).then_some("judges a result");
        }
        if src.contains("rows_to_show") && !SHOWS.contains(&rel) {
            return Some("reads the results shown on the run page");
        }
        let record = ["ui_proof::FIELD", "ui::FIELD", "RunUiProofCriterion"]
            .iter()
            .any(|f| src.contains(f));
        (record && !READS.contains(&rel)).then_some("reads the run's record of the proof")
    }

    #[test]
    fn no_reader_goes_around_the_decision() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap();
        let mut dirs: Vec<std::path::PathBuf> = std::fs::read_dir(root)
            .unwrap()
            .flatten()
            .map(|e| e.path().join("src"))
            .filter(|p| p.is_dir())
            .collect();
        let (mut seen, mut bad) = (0, Vec::new());
        while let Some(d) = dirs.pop() {
            for p in std::fs::read_dir(d).unwrap().flatten().map(|e| e.path()) {
                if p.is_dir() {
                    dirs.push(p);
                } else if p.extension().is_some_and(|x| x == "rs") {
                    seen += 1;
                    let rel = p.strip_prefix(root).unwrap().to_string_lossy().to_string();
                    if let Some(how) = around(&rel, &std::fs::read_to_string(&p).unwrap()) {
                        bad.push(format!("{rel} {how}"));
                    }
                }
            }
        }
        assert!(seen > 100, "the sources were read: {seen}");
        assert!(bad.is_empty(), "take it from Decision::of: {bad:#?}");
        // It does find one.
        for src in [
            "fn f(st: &State) { for r in st.rows_to_show() {} }",
            "fn f(i: &Item) { i.get(common::ui_proof::FIELD); }",
        ] {
            assert!(around("worker/src/passes/resume.rs", src).is_some());
        }
        let judge = "fn f(c: &CriterionProof) { matches!(c.verdict(), Verdict::Fails(_)); }";
        assert!(around("common/src/ui_proof/media.rs", judge).is_some());
    }

    /// The two places that act on a proof act on the decision.
    #[test]
    fn who_acts_on_a_proof_takes_it_from_the_decision() {
        for src in [
            include_str!("../../../worker/src/passes/pr_watch.rs"),
            include_str!("../../../worker/src/passes/ui_proof_expo.rs"),
        ] {
            assert!(src.contains("Decision::of(") && src.contains(".coder()"));
        }
    }
}
