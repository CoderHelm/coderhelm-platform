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

/// The mark for the work of `person`, for a write on the run.
pub fn by(person: &str) -> (&'static str, AttributeValue) {
    (FIELD, AttributeValue::Ss(vec![person.to_string()]))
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
}

impl Wrote {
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
        Wrote {
            people: i
                .get(FIELD)
                .and_then(|v| v.as_ss().ok())
                .cloned()
                .unwrap_or_default(),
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
