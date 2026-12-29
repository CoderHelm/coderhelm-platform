//! A plan across repositories stays whole while its tasks are ticked.
//!
//! The coder of one repository is given that repository's part of the plan.
//! It once saved its ticked part over the plan's own `tasks.md`: the next
//! step read a plan of one repository and built only that one. Now a round
//! ticks lines of the saved list and writes nothing else ([`tick_round`]),
//! and a list that was cut down before is put back from the bucket's
//! earlier versions of it ([`whole_again`]).

use std::collections::HashSet;

use aws_sdk_s3::types::ObjectVersion;
use common::plan_repos::PlanRepos;
use tracing::{info, warn};

use super::implement::tick_files;
use crate::WorkerState;

/// A task line's box and its text.
fn task(line: &str) -> Option<(bool, &str)> {
    let l = line.trim_start();
    if let Some(t) = l.strip_prefix("- [ ]") {
        return Some((false, t.trim()));
    }
    l.strip_prefix("- [x]")
        .or_else(|| l.strip_prefix("- [X]"))
        .map(|t| (true, t.trim()))
}

/// `list` with `f` given each line of `repo`'s part (`## owner/name`), or
/// every line of a list with no such part; a line it answers is replaced.
/// `None` when nothing changes.
fn in_part(list: &str, repo: &str, mut f: impl FnMut(&str) -> Option<String>) -> Option<String> {
    let head = |l: &str| {
        l.strip_prefix("## ")
            .map(|h| h.trim().eq_ignore_ascii_case(repo))
    };
    let parts = list.lines().any(|l| head(l) == Some(true));
    let mut here = !parts;
    let mut changed = false;
    let mut lines: Vec<String> = Vec::new();
    for line in list.lines() {
        if let Some(ours) = head(line).filter(|_| parts) {
            here = ours;
        }
        let new = if here { f(line) } else { None };
        changed |= new.as_deref().is_some_and(|n| n != line);
        lines.push(new.unwrap_or_else(|| line.to_string()));
    }
    changed.then(|| lines.join("\n"))
}

/// The saved list with a round's work ticked: each open task of `repo`'s
/// part that the round was given (`round`) and that names one of `paths`.
/// Every other line stays, so a round with a list of its own (a merge, a
/// dependency's call sites) ticks nothing that isn't the plan's.
pub(crate) fn tick_round(saved: &str, repo: &str, round: &str, paths: &[&str]) -> Option<String> {
    let given: HashSet<&str> = round.lines().filter_map(task).map(|(_, t)| t).collect();
    in_part(saved, repo, |line| {
        task(line).filter(|(done, t)| !done && given.contains(t))?;
        tick_files(line, paths)
    })
}

/// Whether the list has a part per repository.
fn several(repo: &str, tasks: &str) -> bool {
    PlanRepos::of_tasks(repo, tasks).is_some()
}

/// Whether the plan's words name another repository of `repo`'s owner.
fn names_another(text: &str, repo: &str) -> bool {
    let Some((owner, name)) = repo.split_once('/') else {
        return false;
    };
    let part = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.');
    let text = text.to_ascii_lowercase();
    let (owner, name) = (
        format!("{}/", owner.to_ascii_lowercase()),
        name.to_ascii_lowercase(),
    );
    text.match_indices(&owner).any(|(at, _)| {
        let rest = &text[at + owner.len()..];
        let other = &rest[..rest.find(|c| !part(c)).unwrap_or(rest.len())];
        let other = other.trim_end_matches('.').trim_end_matches(".git");
        !text[..at].ends_with(part) && !other.is_empty() && other != name
    })
}

/// The whole plan with what `repo`'s part says of its tasks since: their
/// ticks and the reasons written behind them.
fn with_since(whole: &str, repo: &str, part: &str) -> String {
    let mut since: Vec<(&str, &str)> = part
        .lines()
        .filter_map(|l| task(l).map(|(_, t)| (t, l)))
        .collect();
    in_part(whole, repo, |line| {
        let (_, text) = task(line)?;
        let at = since.iter().position(|(t, _)| t.starts_with(text))?;
        Some(since.remove(at).1.to_string())
    })
    .unwrap_or_else(|| whole.to_string())
}

/// The plan's list as it was with every repository, when `tasks` has lost
/// them: from the versions the bucket kept since this plan was written,
/// saved again. It looks only when something says the plan had more: the
/// repositories the run recorded (`had`), or the plan's own proposal.
pub(crate) async fn whole_again(
    state: &WorkerState,
    prefix: &str,
    proposal: &str,
    tasks: &str,
    had: Option<&PlanRepos>,
) -> Option<String> {
    let repo = prefix.rsplit('/').next()?.replacen("__", "/", 1);
    if several(&repo, tasks) || !(had.is_some() || names_another(proposal, &repo)) {
        return None;
    }
    let bucket = &state.config.bucket_name;
    let listed = state.s3.list_object_versions();
    let listed = listed.bucket(bucket).prefix(format!("{prefix}/"));
    let listed = match listed.send().await {
        Ok(l) => l,
        Err(e) => {
            warn!(prefix, error = %e, "The plan's earlier versions couldn't be listed");
            return None;
        }
    };
    let key = format!("{prefix}/tasks.md");
    let of = |k: &str| {
        let k = k.to_string();
        move |v: &&ObjectVersion| v.key() == Some(k.as_str())
    };
    let at = |v: &ObjectVersion| v.last_modified().map_or(0, |t| t.secs());
    // The proposal is written just before its tasks: older lists are of an
    // earlier plan.
    let written = listed
        .versions()
        .iter()
        .filter(of(&format!("{prefix}/proposal.md")))
        .find(|v| v.is_latest() == Some(true))
        .map(at)?;
    let mut earlier: Vec<&ObjectVersion> = listed
        .versions()
        .iter()
        .filter(of(&key))
        .filter(|v| v.is_latest() != Some(true) && at(v) >= written)
        .collect();
    // S3 lists the newest first. The oldest tells what the plan was made as.
    let first = earlier.pop()?;
    let first = version(state, &key, first).await?;
    if !several(&repo, &first) {
        return None;
    }
    let mut whole = first;
    for v in earlier {
        if let Some(t) = version(state, &key, v).await.filter(|t| several(&repo, t)) {
            whole = t;
            break;
        }
    }
    let whole = with_since(&whole, &repo, tasks);
    info!(
        prefix,
        "The saved plan had lost its other repositories: put back"
    );
    let put = state.s3.put_object().bucket(bucket).key(&key);
    let put = put.body(whole.as_bytes().to_vec().into());
    if let Err(e) = put.content_type("text/markdown").send().await {
        warn!(prefix, error = %e, "The whole plan couldn't be saved again");
    }
    Some(whole)
}

async fn version(state: &WorkerState, key: &str, v: &ObjectVersion) -> Option<String> {
    let read = state.s3.get_object().bucket(&state.config.bucket_name);
    let read = read.key(key).version_id(v.version_id()?).send().await;
    let bytes = read.ok()?.body.collect().await.ok()?;
    String::from_utf8(bytes.to_vec()).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const WHOLE: &str = "## fernway/shop\n\n- [ ] `a.ts`: [modify] A\n- [ ] `b.ts`: [modify] B\n\n## fernway/mail\n\n- [ ] `a.ts`: [modify] A";

    #[test]
    fn a_round_ticks_its_own_part_and_nothing_else() {
        let part = "- [ ] `a.ts`: [modify] A\n- [ ] `b.ts`: [modify] B";
        let shop = tick_round(WHOLE, "fernway/shop", part, &["a.ts"]).unwrap();
        assert_eq!(shop, WHOLE.replacen("- [ ] `a.ts`", "- [x] `a.ts`", 1));
        assert_eq!(tick_round(&shop, "fernway/shop", part, &["a.ts"]), None);
        let both = tick_round(&shop, "fernway/mail", "- [ ] `a.ts`: [modify] A", &["a.ts"]);
        assert_eq!(both.unwrap().matches("- [x]").count(), 2);
        // A list with one repository, and a round with a list of its own.
        let one = tick_round(part, "fernway/shop", part, &["b.ts"]).unwrap();
        assert_eq!(one, part.replace("- [ ] `b.ts`", "- [x] `b.ts`"));
        let merge = "- [ ] `a.ts`: [modify] Work the fix into the merged code";
        for saved in [WHOLE, part] {
            assert_eq!(tick_round(saved, "fernway/shop", merge, &["a.ts"]), None);
        }
    }

    #[test]
    fn the_whole_plan_keeps_what_was_said_of_a_task_since() {
        let part = "- [x] `a.ts`: [modify] A\n- [ ] `b.ts`: [modify] B (deferred: no key)\n- [ ] `c.ts`: [modify] Not the plan's";
        let whole = with_since(WHOLE, "fernway/shop", part);
        let expected = "## fernway/shop\n\n- [x] `a.ts`: [modify] A\n- [ ] `b.ts`: [modify] B (deferred: no key)\n\n## fernway/mail\n\n- [ ] `a.ts`: [modify] A";
        assert_eq!(whole, expected);
    }

    #[test]
    fn only_another_repository_of_the_owner_counts_as_named() {
        let here = "fernway/shop";
        for text in [
            "The change in `Fernway/mail`.",
            "https://github.com/fernway/mail/pull/3",
        ] {
            assert!(names_another(text, here), "{text}");
        }
        for text in [
            "The change in fernway/shop.",
            "`src/cart/summary.ts`",
            "notfernway/mail",
            "",
        ] {
            assert!(!names_another(text, here), "{text}");
        }
    }
}
