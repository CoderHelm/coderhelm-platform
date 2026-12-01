//! The reviewer build stamp: a hash of every source that decides a review's
//! verdict, computed by `worker/build.rs` and compiled in as
//! `CODERHELM_REVIEWER_BUILD` (`review_build::REVIEWER_BUILD`).
//!
//! Nobody has to remember to raise a number: any change to how the reviewer
//! concludes (its modules, its rules, its prompts, the gates and checks it
//! reads) is a new stamp, and every verdict an earlier stamp wrote is then
//! reviewed again instead of carried. A release that touches none of these
//! files keeps the stamp, so nothing is reviewed again for it.
//!
//! This file is compiled twice: by `build.rs` (as a module of the build
//! script) and in the crate, where its tests check that the compiled stamp
//! is the one the sources give now. It uses the standard library only.

/// Whether the file at `rel` (relative to the worker crate's root, `/`
/// separated) decides a review's verdict.
pub fn is_reviewer_source(rel: &str) -> bool {
    let Some(name) = rel.strip_suffix(".rs") else {
        return false;
    };
    // The worker's reviewer: every `review*` module (the review itself, its
    // agent and prompts, rules, severity, policy, scope, verification, the
    // probe step, the sweep), CoderHelm's review of its own pull requests,
    // and the checks the rules call. Not the fix rounds, not the eval data.
    if let Some(m) = name.strip_prefix("src/passes/") {
        if m.contains('/') {
            return false;
        }
        return m.starts_with("review")
            || matches!(m, "own_review" | "minimal_change" | "habits_check");
    }
    // What the reviewer reads from the common crate: its review modules,
    // the probe gate, the end-to-end and test package detection, the
    // blocking categories.
    if let Some(m) = name.strip_prefix("../common/src/") {
        return (!m.contains('/') && m.starts_with("review"))
            || matches!(
                m,
                "e2e/probe" | "e2e/test_package" | "preview" | "test_env" | "stop_judge"
            );
    }
    false
}

/// FNV-1a, 64 bits: stable across toolchains, unlike the standard hasher.
fn fnv(hash: &mut u64, bytes: &[u8]) {
    for b in bytes {
        *hash ^= u64::from(*b);
        *hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
}

/// The stamp of the reviewer sources among `files` (`(rel, bytes)`, in any
/// order): 16 hex digits. Each file's path and bytes count, so a renamed
/// file, an added one and an edited one each give a new stamp.
pub fn stamp(files: &[(String, Vec<u8>)]) -> String {
    let mut mine: Vec<&(String, Vec<u8>)> = files
        .iter()
        .filter(|(rel, _)| is_reviewer_source(rel))
        .collect();
    mine.sort_by(|a, b| a.0.cmp(&b.0));
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for (rel, bytes) in mine {
        fnv(&mut hash, rel.as_bytes());
        fnv(&mut hash, &[0]);
        fnv(&mut hash, bytes);
        fnv(&mut hash, &[0]);
    }
    format!("{hash:016x}")
}

/// Every file under `dir`, with its path relative to `root`.
pub fn read_tree(root: &std::path::Path, dir: &std::path::Path, out: &mut Vec<(String, Vec<u8>)>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        let p = e.path();
        if p.is_dir() {
            read_tree(root, &p, out);
            continue;
        }
        let rel = p
            .strip_prefix(root)
            .map(|r| r.to_string_lossy().replace('\\', "/"))
            .unwrap_or_else(|_| {
                // The common crate sits beside the worker.
                let s = p.to_string_lossy().replace('\\', "/");
                match s.find("/common/src/") {
                    Some(i) => format!("..{}", &s[i..]),
                    None => s,
                }
            });
        if is_reviewer_source(&rel) {
            if let Ok(bytes) = std::fs::read(&p) {
                out.push((rel, bytes));
            }
        }
    }
}

/// The stamp of the sources on disk now, for the worker crate at `root`.
pub fn stamp_of(root: &std::path::Path) -> String {
    let mut files = Vec::new();
    read_tree(root, &root.join("src/passes"), &mut files);
    read_tree(root, &root.join("../common/src"), &mut files);
    stamp(&files)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(rel: &str, text: &str) -> (String, Vec<u8>) {
        (rel.to_string(), text.as_bytes().to_vec())
    }

    #[test]
    fn the_reviewer_sources_are_the_ones_that_decide_a_verdict() {
        for yes in [
            "src/passes/review_pr.rs",
            "src/passes/review_rules.rs",
            "src/passes/review_agent.rs",
            "src/passes/review_verify.rs",
            "src/passes/reviewer_guide.rs",
            "src/passes/own_review.rs",
            "../common/src/review_supersede.rs",
            "../common/src/e2e/probe.rs",
            "../common/src/preview.rs",
        ] {
            assert!(is_reviewer_source(yes), "{yes}");
        }
        for no in [
            "src/passes/implement.rs",
            "src/passes/review_fix/mod.rs",
            "src/passes/review_cases/one.json",
            "src/passes/incidents/xa_reviewer_holds_only_its_own_change.rs",
            "../common/src/claim.rs",
            "../common/src/e2e/quarantine.rs",
        ] {
            assert!(!is_reviewer_source(no), "{no}");
        }
    }

    #[test]
    fn the_stamp_changes_when_a_reviewer_source_changes() {
        let base = vec![
            f("src/passes/review_rules.rs", "pub fn mandatory() {}"),
            f("src/passes/review_policy.rs", "pub fn anchor() {}"),
            f("src/passes/implement.rs", "pub fn code() {}"),
        ];
        let one = stamp(&base);
        assert_eq!(one.len(), 16);
        // The same sources in another order: the same stamp.
        let mut turned = base.clone();
        turned.reverse();
        assert_eq!(stamp(&turned), one);
        // One byte of a reviewer source: a new stamp.
        let mut edited = base.clone();
        edited[0].1.push(b' ');
        assert_ne!(stamp(&edited), one);
        // A reviewer source added or renamed: a new stamp.
        let mut added = base.clone();
        added.push(f("src/passes/review_new.rs", ""));
        assert_ne!(stamp(&added), one);
        let mut renamed = base.clone();
        renamed[1].0 = "src/passes/review_policy2.rs".into();
        assert_ne!(stamp(&renamed), one);
        // A file that decides no verdict: the stamp stays.
        let mut other = base.clone();
        other[2].1.extend_from_slice(b"// more");
        assert_eq!(stamp(&other), one);
    }

    #[test]
    fn the_compiled_stamp_is_the_one_the_sources_give_now() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        assert_eq!(
            stamp_of(root),
            env!("CODERHELM_REVIEWER_BUILD"),
            "the build stamped the reviewer from the sources on disk"
        );
    }
}
