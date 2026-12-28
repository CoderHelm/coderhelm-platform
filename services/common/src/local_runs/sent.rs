//! The work that a run's machines sent, until it is known where it is.
//!
//! Each piece is an upload that CoderHelm keeps, named by its key. The write
//! that accepts one puts its key in [`OPEN`]. Only [`Tables::work_ends`] takes
//! a key off it, called where the work is seen to be: in a round that landed,
//! in newer work, in a person's copy, or on a branch that the run then names
//! ([`NAMED`]). The other fields hold one piece each and say what a round does
//! with it. Writing over those loses nothing: what is still open gets a branch
//! of its own at the next step of the cloud.
//!
//! A machine's checkpoints of one claim have one key ([`checkpoint`]), so a
//! long round adds one, and each accepted piece takes off those it has.
//!
//! These fields are written here and nowhere else.

use aws_sdk_dynamodb::types::AttributeValue;
use runner_api::run::RoundKind;

use super::store::{RunRecord, Tables, SENT_AT, WORK_WENT};

/// The work a waiting round, or a person's copy, goes on from.
pub const CHECKPOINT: &str = "local_checkpoint";
/// The round whose work the cloud has on a round's branch, that branch and the
/// work's key.
const ON: &str = "local_work_on";
/// A round's branch that has its finished work to land, and its key.
const TO_LAND: &str = "local_work_on_wip";
/// The keys of the work that isn't known to be anywhere else (a set).
const OPEN: &str = "local_work_open";
/// Where work stays: its key and the branch (a set).
const NAMED: &str = "local_work_stays_on";
/// Empties [`CHECKPOINT`] in an update of its own; `:e` is empty.
pub const EMPTIED: &str = "local_checkpoint = :e";

pub type Sets = Vec<(&'static str, AttributeValue)>;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// The fields of a [`RunRecord`] that only this module knows.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Kept {
    on: String,
    to_land: String,
    open: Vec<String>,
    named: Vec<String>,
}

impl Kept {
    pub fn from_item(i: &std::collections::HashMap<String, AttributeValue>) -> Kept {
        let text = |k: &str| i.get(k).and_then(|v| v.as_s().ok()).cloned();
        let all = |k: &str| i.get(k).and_then(|v| v.as_ss().ok()).cloned();
        Kept {
            on: text(ON).unwrap_or_default(),
            to_land: text(TO_LAND).unwrap_or_default(),
            open: all(OPEN).unwrap_or_default(),
            named: all(NAMED).unwrap_or_default(),
        }
    }

    /// The branch the work of `round` was put on for the cloud.
    pub fn put_for(&self, round: u32) -> &str {
        let on = self.on.strip_prefix(&format!("{round}:"));
        on.and_then(|on| on.split(' ').next()).unwrap_or_default()
    }

    /// The key of the finished work on `wip`, which was put there to land.
    pub fn to_land(&self, wip: &str) -> Option<&str> {
        let (on, key) = self.to_land.split_once(' ')?;
        (on == wip).then_some(key)
    }

    /// The key of the work on the round's branch `wip`.
    pub fn on(&self, wip: &str) -> Option<&str> {
        self.to_land(wip).or_else(|| {
            let (on, key) = self.on.split_once(':')?.1.split_once(' ')?;
            (on == wip).then_some(key)
        })
    }

    /// Whether the run names a branch where the work at `key` stays.
    pub fn is_named(&self, key: &str) -> bool {
        let of = |n: &String| n.split_once(' ').is_some_and(|(k, _)| k == key);
        self.named.iter().any(of)
    }

    pub fn open(&self) -> &[String] {
        &self.open
    }

    /// Nothing is on `wip` any more.
    pub fn emptied(&self, wip: &str) -> Sets {
        let mut sets = Vec::new();
        if self
            .on
            .split_once(':')
            .is_some_and(|(_, on)| on.split(' ').next() == Some(wip))
        {
            sets.push((ON, s("")));
        }
        if self.to_land(wip).is_some() {
            sets.push((TO_LAND, s("")));
        }
        sets
    }
}

/// The name of the work so far of the claim with `epoch`. Each claim has its
/// own: what an earlier one still sends never replaces a later one's.
pub fn checkpoint(epoch: u64) -> String {
    format!("checkpoint-{epoch}")
}

/// The round a key is of: rounds keep their work apart by it.
pub fn round_of(key: &str) -> Option<u32> {
    key.rsplit('/').nth(1)?.parse().ok()
}

/// Whether the work at `key` is a round's finished work.
fn is_final(key: &str) -> bool {
    let name = key.rsplit('/').next().unwrap_or(key);
    name.starts_with("upload-")
}

/// Whether work of a round of this kind is anything another round may go on
/// from: a plan writes no code, and a conflict is settled by itself.
pub fn goes_on(kind: RoundKind) -> bool {
    !matches!(kind, RoundKind::Plan | RoundKind::Conflict)
}

/// The work at `keys` is kept until it is known where it is.
pub fn opened(keys: &[&str]) -> (&'static str, AttributeValue) {
    let keys = keys.iter().map(|k| k.to_string()).collect();
    (OPEN, AttributeValue::Ss(keys))
}

/// The run goes on from the work at `key` now, in place of what it had.
pub fn goes_on_from(rec: &RunRecord, key: &str) -> Sets {
    let mut keys = vec![key];
    // A run that began before work was kept open names it only here.
    if !rec.is_known(&rec.checkpoint, key) {
        keys.push(&rec.checkpoint);
    }
    vec![(CHECKPOINT, s(key)), opened(&keys)]
}

/// The run's person has a copy with the work in it, kept at `key`: theirs from
/// here on.
pub fn copied(rec: &RunRecord, key: &str) -> Sets {
    let mut sets = vec![(CHECKPOINT, s(key))];
    if !rec.is_known(&rec.checkpoint, key) {
        sets.push(opened(&[&rec.checkpoint]));
    }
    sets
}

/// What a landing of the work at `key` leaves: nothing to go on from, or the
/// earlier work that isn't in it, for the next round.
pub fn after_landing(rec: &RunRecord, key: &str) -> Sets {
    match rec.is_known(&rec.checkpoint, key) {
        true => vec![(CHECKPOINT, s(""))],
        false => vec![(WORK_WENT, s("")), opened(&[&rec.checkpoint])],
    }
}

/// The cloud has the work at `key`: on `wip`, for `round`, when it has a
/// branch.
pub fn went(round: u32, key: &str, wip: &str) -> Sets {
    let mut sets = vec![(WORK_WENT, s(key))];
    if !wip.is_empty() {
        sets.push((ON, s(&format!("{round}:{wip} {key}"))));
    }
    sets
}

/// The finished work at `key` is on `wip`, where its round lands from.
pub fn lands_from(wip: &str, key: &str) -> Sets {
    vec![(TO_LAND, s(&format!("{wip} {key}")))]
}

/// `wip` is gone, and it was never seen where the work at `key` is now: it is
/// kept, and the next round goes on from it when it is the run's.
pub fn left(rec: &RunRecord, wip: &str) -> Sets {
    let mut sets = rec.kept.emptied(wip);
    let key = rec.kept.on(wip).filter(|k| !rec.kept.is_named(k));
    if let Some(key) = key {
        sets.push(opened(&[key]));
        if key == rec.checkpoint {
            sets.push((WORK_WENT, s("")));
        }
    }
    sets
}

/// When the work a run goes on from was accepted.
pub fn sent_now(now: i64) -> (&'static str, AttributeValue) {
    (SENT_AT, AttributeValue::N(now.to_string()))
}

impl RunRecord {
    /// Whether the work at `newer` has the work at `key`, by the round and by
    /// what its claim said, never by the time: a round's finished work has all
    /// that round sent, and a round's work has what the claim went on from.
    /// What its person began the round without is theirs to leave.
    fn has(&self, newer: &str, key: &str) -> bool {
        let begun = round_of(newer) == Some(self.round);
        key == newer
            || is_final(newer) && round_of(key) == round_of(newer)
            || begun && (key == self.goes_on_from || key == self.began_without)
    }

    /// Whether it is known where the work at `key` is, once the work at
    /// `newer` takes its place: in that, or on a branch the run names.
    fn is_known(&self, key: &str, newer: &str) -> bool {
        key.is_empty() || self.has(newer, key) || self.kept.is_named(key)
    }

    /// The open work that is known to be in the work at `key`.
    pub fn work_in(&self, key: &str) -> Vec<&str> {
        let open = self.kept.open.iter().map(String::as_str);
        open.filter(|k| self.has(key, k)).collect()
    }

    /// The open work a person's copy of this round has.
    pub fn work_in_the_copy(&self) -> Vec<&str> {
        let here = |k: &&str| round_of(k) == Some(self.round) && *k != self.left_out;
        let open = self.kept.open.iter().map(String::as_str);
        open.filter(here).collect()
    }
}

impl Tables {
    /// It is known where the work at `keys` is: on `branch`, which the run
    /// names from now on, or (empty) in something that has it.
    pub async fn work_ends(
        &self,
        team: &str,
        run: &str,
        keys: &[&str],
        branch: &str,
    ) -> Result<(), String> {
        if keys.is_empty() {
            return Ok(());
        }
        let set = |v: Vec<String>| AttributeValue::Ss(v);
        let of = keys.iter().map(|k| k.to_string()).collect();
        let mut q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .condition_expression("attribute_exists(run_id)")
            .expression_attribute_names("#open", OPEN)
            .expression_attribute_values(":keys", set(of));
        q = if branch.is_empty() {
            q.update_expression("DELETE #open :keys")
        } else {
            let named = keys.iter().map(|k| format!("{k} {branch}")).collect();
            q.update_expression("ADD #named :named DELETE #open :keys")
                .expression_attribute_names("#named", NAMED)
                .expression_attribute_values(":named", set(named))
        };
        let done = q.send().await.map(|_| ());
        done.map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())
    }

    /// Nothing goes on from the work at `key` any more: `Refused` when the
    /// run has other work now.
    pub async fn work_over(
        &self,
        team: &str,
        run: &str,
        key: &str,
    ) -> Result<super::store::Write, String> {
        self.empties(team, run, key, "local_checkpoint = :key")
            .await
    }

    /// The kept work `key` of a run somebody took over is on the run's
    /// `branch` now: nothing is kept apart any more.
    pub async fn kept_is_on_branch(
        &self,
        team: &str,
        run: &str,
        key: &str,
        branch: &str,
    ) -> Result<super::store::Write, String> {
        self.work_ends(team, run, &[key], branch).await?;
        let taken = "local_state = :taken AND local_checkpoint = :key";
        self.empties(team, run, key, taken).await
    }

    async fn empties(
        &self,
        team: &str,
        run: &str,
        key: &str,
        only: &str,
    ) -> Result<super::store::Write, String> {
        use super::api::machines::LocalState;
        let mut q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression(format!("SET {EMPTIED}"))
            .condition_expression(only)
            .expression_attribute_values(":key", s(key))
            .expression_attribute_values(":e", s(""));
        if only.contains(":taken") {
            let taken = super::store::state_str(LocalState::TakenOver);
            q = q.expression_attribute_values(":taken", s(taken));
        }
        super::store::cond(q.send().await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "local-runs/1/R/2/checkpoint.json";
    const B: &str = "local-runs/1/R/3/checkpoint.json";
    const DONE: &str = "local-runs/1/R/3/upload-1.json";

    fn rec() -> RunRecord {
        RunRecord {
            round: 3,
            checkpoint: A.into(),
            kept: Kept {
                open: vec![A.into(), B.into()],
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn has(sets: &Sets, field: &str, value: &str) -> bool {
        sets.iter().any(|(f, v)| {
            let one = v.as_s().is_ok_and(|v| v == value);
            let many = v.as_ss().is_ok_and(|v| v.iter().any(|v| v == value));
            *f == field && (one || many)
        })
    }

    #[test]
    fn work_that_isnt_in_the_newer_work_stays_open() {
        let r = rec();
        assert!(has(&goes_on_from(&r, B), OPEN, A), "nobody went on from it");
        assert_eq!(r.work_in(B), [B]);
        assert_eq!(r.work_in(DONE), [B], "its round's own");
        assert!(!has(&after_landing(&r, DONE), CHECKPOINT, ""));
        for (from, without) in [(A, ""), ("", A)] {
            let r = RunRecord {
                goes_on_from: from.into(),
                began_without: without.into(),
                ..rec()
            };
            assert!(!has(&goes_on_from(&r, B), OPEN, A));
            assert_eq!(r.work_in(DONE), [A, B]);
            assert!(has(&after_landing(&r, DONE), CHECKPOINT, ""));
            // Work of an earlier round that lands late began from nothing.
            assert_eq!(r.work_in("local-runs/1/R/1/upload-1.json"), [""; 0]);
        }
        // Another claim of the same round, which went on from something else.
        let twice = "local-runs/1/R/3/checkpoint-9.json";
        let mut r = rec();
        r.checkpoint = B.into();
        assert!(has(&goes_on_from(&r, twice), OPEN, B));
        assert_eq!(r.work_in(twice), [""; 0]);
        r.goes_on_from = B.into();
        assert!(!has(&goes_on_from(&r, twice), OPEN, B));
        assert_eq!(r.work_in(twice), [B]);
        let mut named = rec();
        named.kept.named = vec![format!("{A} fix-machine-2")];
        assert!(!has(&goes_on_from(&named, B), OPEN, A));
        assert!(has(&after_landing(&named, DONE), CHECKPOINT, ""));
    }

    #[test]
    fn a_branch_that_goes_leaves_its_work_to_the_next_round() {
        let mut r = rec();
        r.kept.on = format!("2:wip {A}");
        assert_eq!((r.kept.on("wip"), r.kept.on("other")), (Some(A), None));
        assert_eq!((r.kept.put_for(2), r.kept.put_for(3)), ("wip", ""));
        let sets = left(&r, "wip");
        assert!(has(&sets, ON, "") && has(&sets, OPEN, A) && has(&sets, WORK_WENT, ""));
        r.checkpoint = B.into();
        let sets = left(&r, "wip");
        assert!(has(&sets, OPEN, A) && !has(&sets, WORK_WENT, ""));
        assert!(
            went(3, B, "").iter().all(|(f, _)| *f != ON),
            "it is on no branch"
        );
    }

    /// The fields that name a machine's work are written in this file alone.
    #[test]
    fn nothing_else_writes_where_work_is() {
        fn rust(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for e in std::fs::read_dir(dir).unwrap().flatten() {
                let p = e.path();
                let name = p.file_name().unwrap().to_string_lossy().to_string();
                if p.is_dir() && name != "incidents" {
                    rust(&p, out);
                } else if name.ends_with(".rs")
                    && !name.ends_with("tests.rs")
                    && !["sent.rs", "e2e.rs", "replay_local.rs"].contains(&name.as_str())
                {
                    out.push(p);
                }
            }
        }
        let fields = [CHECKPOINT, ON, TO_LAND, OPEN, NAMED];
        let writes = |code: &str| {
            let flat: String = code.split_whitespace().collect();
            let set = |f: &str| {
                let at = [format!("(\"{f}\","), format!("(sent::{f},")];
                let raw = flat
                    .match_indices(&format!("{f}=:"))
                    .any(|(i, _)| !flat[..i].ends_with("OR") && !flat[..i].ends_with("AND"));
                at.iter().any(|a| flat.contains(a)) || raw
            };
            fields.iter().any(|f| set(f)) || flat.contains("CHECKPOINT,s(")
        };
        assert!(writes("sets.push((\"local_checkpoint\", s(&key)))"));
        assert!(writes("\"SET x = :x, local_checkpoint = :e\""));
        assert!(!writes(
            "(attribute_not_exists(local_checkpoint) OR local_checkpoint = :seen)"
        ));
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let mut files = Vec::new();
        for service in ["common", "gateway", "worker"] {
            rust(&root.join(service).join("src"), &mut files);
        }
        assert!(files.len() > 100, "{}", files.len());
        for f in files {
            let code = std::fs::read_to_string(&f).unwrap();
            let code = code.split("#[cfg(test)]\nmod ").next().unwrap();
            assert!(!writes(code), "{} writes where work is", f.display());
        }
    }
}
