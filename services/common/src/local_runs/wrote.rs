//! Whose machines wrote some of a run's work, for good.
//!
//! The mark is made before any of that work gets on a branch, whatever became
//! of its round: it landed, it settled a conflict, or it was only half done
//! and the cloud went on from it. It says nothing of how much is left of the
//! work.

use aws_sdk_dynamodb::types::AttributeValue;

use super::store::RunRecord;

/// The people (their user ids, a set: a write adds to it).
pub const FIELD: &str = "local_wrote";

/// In the set for work whose person nobody can tell any more.
pub const NOT_KNOWN: &str = "NOBODY_KNOWS";
/// Before a name in the set: all that a run from before the marks has.
const NAMED: &str = "NAME#";
/// The open pull requests of others that the run's branch was built on
/// (`owner/name#12`, a set as well).
pub const BUILT_ON: &str = "local_built_on";

/// The marks for the work of `people`, for a write on the run `rec`. The
/// first ones add the name a landing wrote down before there were marks: the
/// next landing puts another in its place. `None` when there is nobody.
pub fn marks(rec: &RunRecord, people: &[&str]) -> Option<(&'static str, AttributeValue)> {
    let mut all: Vec<String> = people.iter().map(|p| p.trim().to_string()).collect();
    all.retain(|p| !p.is_empty());
    if all.is_empty() {
        return None;
    }
    all.extend(rec.wrote.unmarked_name());
    set(FIELD, all)
}

/// Everything `rec` says of whose work it has, for a write on another run
/// that takes its work over. `None` when no machine wrote any.
pub fn all_of(rec: &RunRecord) -> Option<(&'static str, AttributeValue)> {
    let mut all = rec.writers();
    all.extend(rec.wrote.unmarked_name());
    if all.is_empty() && rec.has_a_persons_work() {
        all.push(NOT_KNOWN.to_string());
    }
    set(FIELD, all)
}

/// The run's branch was built on pull request `number` of `repo`.
pub fn built_on(repo: &str, number: u64) -> (&'static str, AttributeValue) {
    let on = crate::run_prs::pr_key(repo, number);
    (BUILT_ON, AttributeValue::Ss(vec![on]))
}

/// The same pull requests as `rec` was built on.
pub fn built_as(rec: &RunRecord) -> Option<(&'static str, AttributeValue)> {
    set(BUILT_ON, rec.wrote.built_on.clone())
}

fn set(field: &'static str, mut all: Vec<String>) -> Option<(&'static str, AttributeValue)> {
    all.sort();
    all.dedup();
    (!all.is_empty()).then_some((field, AttributeValue::Ss(all)))
}

/// The name in a mark that has no person.
pub fn only_a_name(mark: &str) -> Option<&str> {
    mark.strip_prefix(NAMED)
}

/// What a run says of its machines' work.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Wrote {
    pub people: Vec<String>,
    /// The name a landing wrote down (`local_written_by`).
    pub name: String,
    /// Other fields that only a machine's work fills, for a run from before
    /// the marks.
    signs: bool,
    /// [`BUILT_ON`].
    pub built_on: Vec<String>,
}

impl Wrote {
    /// The mark for a name from before there were any.
    fn unmarked_name(&self) -> Option<String> {
        let only = self.people.is_empty() && !self.name.trim().is_empty();
        only.then(|| format!("{NAMED}{}", self.name.trim()))
    }

    pub fn from_item(i: &std::collections::HashMap<String, AttributeValue>) -> Wrote {
        let text = |k: &str| i.get(k).and_then(|v| v.as_s().ok()).cloned();
        let filled = |k: &str| {
            i.get(k).is_some_and(|v| match v {
                AttributeValue::S(s) => !matches!(s.as_str(), "" | "[]"),
                AttributeValue::N(n) => n != "0",
                AttributeValue::Ss(all) => !all.is_empty(),
                _ => false,
            })
        };
        let signs = [
            "local_written_by",
            "local_landed_at",
            super::landing::OWN,
            "local_work_at",
            super::store::SENT_AT,
            super::store::WORK_WENT,
            super::sent::CHECKPOINT,
        ];
        let set = |k: &str| i.get(k).and_then(|v| v.as_ss().ok()).cloned();
        Wrote {
            people: set(FIELD).unwrap_or_default(),
            built_on: set(BUILT_ON).unwrap_or_default(),
            name: text("local_written_by").unwrap_or_default(),
            signs: signs.into_iter().any(filled),
        }
    }
}

impl RunRecord {
    /// Everybody whose work may be in what the run made: those marked, who
    /// took it over last, and the person of a machine that sent work.
    pub fn writers(&self) -> Vec<String> {
        let mut all = self.wrote.people.clone();
        all.push(self.taken_by.clone());
        if self.wrote.signs {
            all.push(self.person.clone());
        }
        all.retain(|p| !p.is_empty());
        all.sort();
        all.dedup();
        all
    }

    /// Whether some of the run's work was written on a person's machine.
    pub fn has_a_persons_work(&self) -> bool {
        self.wrote.signs || !self.writers().is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(fields: &[(&str, AttributeValue)]) -> RunRecord {
        let of = |(k, v): &(&str, AttributeValue)| (k.to_string(), v.clone());
        RunRecord::from_item(&fields.iter().map(of).collect())
    }

    fn by(person: &str) -> (&'static str, AttributeValue) {
        marks(&RunRecord::default(), &[person]).unwrap()
    }

    fn has(mark: Option<(&'static str, AttributeValue)>) -> Vec<String> {
        mark.map_or(vec![], |(_, v)| v.as_ss().unwrap().clone())
    }

    /// The next landing writes its own name in the place of the last one.
    #[test]
    fn the_first_mark_adds_the_name_that_was_there() {
        let s = |v: &str| AttributeValue::S(v.into());
        let ana = ("local_written_by", s("Ana Moreau"));
        let old = run(std::slice::from_ref(&ana));
        assert_eq!(
            has(marks(&old, &["USER#bo"])),
            ["NAME#Ana Moreau", "USER#bo"]
        );
        assert_eq!(only_a_name("NAME#Ana Moreau"), Some("Ana Moreau"));
        assert_eq!(only_a_name("USER#bo"), None);
        let marked = run(&[ana, by("USER#bo")]);
        assert_eq!(has(marks(&marked, &["USER#cy"])), ["USER#cy"]);
        assert_eq!(marks(&old, &["", " "]), None);
    }

    #[test]
    fn what_goes_on_elsewhere_says_whose_it_is() {
        let s = |v: &str| AttributeValue::S(v.into());
        assert_eq!(all_of(&run(&[])), None);
        assert_eq!(has(all_of(&run(&[by("USER#bo")]))), ["USER#bo"]);
        let old = run(&[("local_written_by", s("Ana Moreau"))]);
        assert_eq!(has(all_of(&old)), ["NAME#Ana Moreau"]);
        let sent = run(&[("local_checkpoint", s("k"))]);
        assert_eq!(has(all_of(&sent)), [NOT_KNOWN]);
        let on = run(&[built_on("Fernway/Shop", 9)]);
        assert_eq!(has(built_as(&on)), ["fernway/shop#9"]);
    }

    #[test]
    fn a_run_names_everybody_whose_machine_wrote_some_of_it() {
        let s = |v: &str| AttributeValue::S(v.into());
        let ana = ("runner_person", s("USER#ana"));
        assert!(!run(std::slice::from_ref(&ana)).has_a_persons_work());
        let marked = run(&[ana.clone(), by("USER#bo")]);
        assert_eq!(marked.writers(), ["USER#bo"]);
        let taken = ("local_taken_over_by", s("USER#cy"));
        assert_eq!(
            run(&[by("USER#bo"), taken]).writers(),
            ["USER#bo", "USER#cy"]
        );
    }

    /// A run from before the marks: what else it has of a machine's work says
    /// it, never a round that only planned or never sent anything.
    #[test]
    fn a_run_without_marks_says_it_by_its_work() {
        let s = |v: &str| AttributeValue::S(v.into());
        let n = |v: &str| AttributeValue::N(v.into());
        let ana = ("runner_person", s("USER#ana"));
        for sign in [
            ("local_written_by", s("Ana")),
            ("local_landed_at", n("1766600000")),
            ("local_own_commits", s("[{}]")),
            ("local_work_at", s("1766600000 k abc ")),
            ("local_sent_at", n("1766600000")),
            ("local_work_went", s("k")),
            ("local_checkpoint", s("k")),
        ] {
            let named = run(&[ana.clone(), sign.clone()]);
            assert_eq!(named.writers(), ["USER#ana"], "{}", sign.0);
            assert!(
                run(std::slice::from_ref(&sign)).has_a_persons_work(),
                "{}",
                sign.0
            );
        }
        for none in [
            ("local_landed_at", n("0")),
            ("local_own_commits", s("[]")),
            ("local_checkpoint", s("")),
            ("local_round_kind", s("plan")),
        ] {
            let plain = run(&[ana.clone(), none.clone()]);
            assert!(!plain.has_a_persons_work(), "{}", none.0);
        }
    }
}
