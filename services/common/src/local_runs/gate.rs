//! The upload gate: what a local run's upload must pass before CoderHelm
//! rebuilds its commits and pushes them.
//!
//! A machine writes code with Claude Code's tools, not CoderHelm's, so none
//! of CoderHelm's own write guards ran on it. The gate applies them again,
//! and more, to the uploaded files, whoever made them (an injected agent, a
//! changed runner, a stolen run token):
//!
//! 1. **Bound to the round**: `base_sha` is the one offered, and the diff
//!    hash of the files is the one posted in the round's last `diff`
//!    summary (and the one the upload names).
//! 2. **Refused paths** (`runner_api::paths::refused`): workflows, actions,
//!    CODEOWNERS, submodules, git hooks and what installs them, agent and
//!    MCP settings, shell and registry files, other CI configuration. A
//!    team can unlock one per repository; the pull request is then never
//!    merged by CoderHelm on its own.
//! 3. **Lockfiles** are never taken as written: they are kept aside, and
//!    when a manifest changed the server takes one only after it found every
//!    line it adds in the public registry (`super::lock_check`), else writes
//!    it again in its own sandbox.
//! 4. **Guide files** (AGENTS.md, CLAUDE.md) only when the plan names them.
//! 5. **Shape**: no symlinks, no submodules, no other modes, no executable
//!    files outside `scripts/` and `bin/` unless the plan names them, no file
//!    over 1 MB, no binary files or LFS pointers unless the plan names them.
//! 6. **Scope**: files the plan and the round's scope don't name are held
//!    for the person to keep or drop.
//! 7. **A secret scan** of every added line (`runner_api::scan`, the same
//!    scan the push gate runs). A hit refuses the upload and names the file
//!    and line, never the value.
//! 8. **Test integrity**: removed tests, changed test configuration or test
//!    scripts, and newly skipped tests are flagged; a flagged pull request
//!    is never merged by CoderHelm on its own.
//!
//! The server's own sandbox check and the push gate run after this
//! (`super::land`), before anything reaches the pull request.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use runner_api::paths;
use runner_api::policy::LocalRunsPolicy;
use runner_api::upload::{self, GateNote, UploadKind, UploadRequest, Verdict};

/// What the gate knows about the round.
pub struct Context<'a> {
    /// `owner/name`.
    pub repo: &'a str,
    /// The base the round was offered.
    pub base_sha: &'a str,
    /// The hash in the round's last `diff` summary, if one was posted.
    pub posted_hash: Option<&'a str>,
    /// Files the plan names (its tasks' files), and the round's scope.
    pub plan_files: &'a [String],
    pub scope: &'a [String],
    pub policy: &'a LocalRunsPolicy,
    /// The text of files as they are at `base_sha`, for the paths the
    /// upload changes (absent: a new file, or not text).
    pub before: &'a HashMap<String, String>,
}

/// One file in the final tree the upload makes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Entry {
    Write { mode: String, bytes: Vec<u8> },
    Delete,
}

/// The gate's answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome {
    pub verdict: Verdict,
    /// Refusals, or (when held) the held files.
    pub notes: Vec<GateNote>,
    /// Never merged by CoderHelm on its own.
    pub flags: Vec<GateNote>,
    /// The lockfiles the upload held, as it last wrote them: taken only
    /// when the landing finds every new line in the public registry
    /// (`super::lock_check`).
    pub lockfiles: BTreeMap<String, String>,
    /// Folders whose lockfile the server writes again (a manifest there
    /// changed).
    pub regenerate: BTreeSet<String>,
    /// The files to commit, per uploaded commit, in order (lockfiles
    /// dropped). Each commit's message is kept beside it.
    pub commits: Vec<(String, BTreeMap<String, Entry>)>,
}

fn note(code: &str, path: &str, line: u32, message: String) -> GateNote {
    GateNote {
        code: code.to_string(),
        path: path.to_string(),
        line,
        message,
    }
}

fn dir_of(path: &str) -> String {
    path.rsplit_once('/')
        .map(|(d, _)| d.to_string())
        .unwrap_or_default()
}

/// Lines that skip a test, newly added.
const SKIP_MARKS: &[&str] = &[
    ".skip(",
    "xit(",
    "xdescribe(",
    "it.only(",
    "describe.only(",
    "@pytest.mark.skip",
    "@unittest.skip",
    "#[ignore]",
    "t.Skip(",
    "pending(",
    "@Disabled",
];

/// The `scripts.test` value of a package.json, if any.
fn test_script(json: &str) -> Option<String> {
    let v: serde_json::Value = serde_json::from_str(json).ok()?;
    v["scripts"]["test"].as_str().map(str::to_string)
}

/// Run the gate on one upload.
pub fn check(req: &UploadRequest, cx: &Context<'_>) -> Outcome {
    let mut refused: Vec<GateNote> = Vec::new();
    let mut held: Vec<GateNote> = Vec::new();
    let mut flags: Vec<GateNote> = Vec::new();
    let mut regenerate = BTreeSet::new();
    let mut lockfiles = BTreeMap::new();
    let mut commits = Vec::new();

    if req.base_sha != cx.base_sha {
        refused.push(note(
            "base_moved",
            "",
            0,
            "The work starts from a different commit than the round was given.".into(),
        ));
    }
    let hash = upload::diff_hash(&req.commits);
    let posted_ok = match (req.kind, cx.posted_hash) {
        (_, Some(p)) => p == hash,
        // A final upload must match a posted hash; a checkpoint may come
        // before the first one.
        (UploadKind::Final, None) => false,
        (UploadKind::Checkpoint, None) => true,
    };
    if req.diff_hash != hash || !posted_ok {
        refused.push(note(
            "hash_mismatch",
            "",
            0,
            "The uploaded files don't match what the run reported while working.".into(),
        ));
    }
    let total: usize = req.commits.iter().map(|c| c.files.len()).sum();
    if req.commits.is_empty()
        || req.commits.len() > upload::MAX_COMMITS
        || total > upload::MAX_FILES
    {
        refused.push(note(
            "too_many",
            "",
            0,
            format!(
                "An upload has 1 to {} commits and at most {} files.",
                upload::MAX_COMMITS,
                upload::MAX_FILES
            ),
        ));
    }
    if !refused.is_empty() {
        return Outcome {
            verdict: Verdict::Refused,
            notes: refused,
            flags,
            regenerate,
            commits,
            lockfiles: Default::default(),
        };
    }

    let named = |p: &str| cx.plan_files.iter().chain(cx.scope).any(|f| f == p);
    let scoped = !(cx.plan_files.is_empty() && cx.scope.is_empty());
    let mut seen_held = BTreeSet::new();
    for c in &req.commits {
        let mut tree = BTreeMap::new();
        let message: String = c.message.chars().take(upload::MAX_MESSAGE).collect();
        for f in &c.files {
            let Some(path) = paths::normal(&f.path).filter(|p| *p == f.path) else {
                refused.push(note(
                    "bad_path",
                    "",
                    0,
                    "A file path isn't a plain path inside the repository.".into(),
                ));
                continue;
            };
            if let Some(r) = paths::refused(&path) {
                if cx.policy.unlocked(cx.repo, &path) {
                    flags.push(note(
                        "unlocked_path",
                        &path,
                        0,
                        format!("Changes {path}, which the team unlocked: a person merges this."),
                    ));
                } else {
                    refused.push(note(
                        "refused_path",
                        &path,
                        0,
                        format!(
                            "CoderHelm didn't accept this change: it edits {path}, which runs can't change ({}). Nothing was pushed.",
                            r.why()
                        ),
                    ));
                    continue;
                }
            }
            if f.deleted() {
                if paths::test_path(&path) {
                    flags.push(note(
                        "test_integrity",
                        &path,
                        0,
                        format!("Removes the test file {path}."),
                    ));
                }
                if upload::MODE_FILE != f.mode && !f.mode.is_empty() {
                    refused.push(note("bad_mode", &path, 0, "A deletion has no mode.".into()));
                    continue;
                }
                tree.insert(path, Entry::Delete);
                continue;
            }
            match f.mode.as_str() {
                upload::MODE_LINK => {
                    refused.push(note(
                        "symlink",
                        &path,
                        0,
                        format!("{path} is a symlink; runs can't add links."),
                    ));
                    continue;
                }
                upload::MODE_GITLINK => {
                    refused.push(note(
                        "submodule",
                        &path,
                        0,
                        format!("{path} is a submodule; runs can't add submodules."),
                    ));
                    continue;
                }
                upload::MODE_FILE => {}
                upload::MODE_EXEC => {
                    if !paths::executable_ok(&path) && !named(&path) {
                        refused.push(note(
                            "executable",
                            &path,
                            0,
                            format!(
                                "{path} is made executable outside scripts/ and bin/, and the plan didn't name it."
                            ),
                        ));
                        continue;
                    }
                }
                _ => {
                    refused.push(note(
                        "bad_mode",
                        &path,
                        0,
                        format!("{path} has an unknown mode."),
                    ));
                    continue;
                }
            }
            let Some(bytes) = f.bytes() else {
                refused.push(note(
                    "bad_content",
                    &path,
                    0,
                    format!("{path} isn't valid base64."),
                ));
                continue;
            };
            if runner_api::scan::is_lockfile(&path) {
                // Never taken as written: kept aside for the landing, which
                // checks it against the public registry or writes it again,
                // when a manifest beside it changed.
                if bytes.len() <= super::lock_check::MAX_BYTES {
                    if let Ok(text) = String::from_utf8(bytes) {
                        lockfiles.insert(path, text);
                    }
                }
                continue;
            }
            if bytes.len() > upload::MAX_FILE_BYTES {
                refused.push(note("too_large", &path, 0, format!("{path} is over 1 MB.")));
                continue;
            }
            if upload::lfs_pointer(&bytes) {
                refused.push(note(
                    "lfs",
                    &path,
                    0,
                    format!("{path} is a Git LFS pointer; runs can't add large files."),
                ));
                continue;
            }
            if upload::binary(&bytes) && !named(&path) {
                refused.push(note(
                    "binary",
                    &path,
                    0,
                    format!("{path} is a binary file the plan didn't name."),
                ));
                continue;
            }
            if paths::guide_file(&path) && !named(&path) {
                refused.push(note(
                    "guide_file",
                    &path,
                    0,
                    format!("{path} is changed only when the plan names it."),
                ));
                continue;
            }
            let text = String::from_utf8_lossy(&bytes);
            let before = cx.before.get(&path).map(String::as_str);
            for hit in runner_api::scan::new_secret_hits(&path, &text, before) {
                refused.push(note(
                    "secret",
                    &path,
                    hit.line as u32,
                    format!(
                        "CoderHelm didn't accept this change: {path} line {} looks like a secret ({}). Nothing was pushed.",
                        hit.line, hit.kind
                    ),
                ));
            }
            if paths::manifest(&path) {
                regenerate.insert(dir_of(&path));
            }
            if paths::test_config(&path) {
                flags.push(note(
                    "test_integrity",
                    &path,
                    0,
                    format!("Changes the test configuration {path}."),
                ));
            }
            if path.ends_with("package.json") {
                let old = before.and_then(test_script);
                let new = test_script(&text);
                if before.is_some() && old != new {
                    flags.push(note(
                        "test_integrity",
                        &path,
                        0,
                        format!("Changes the test script in {path}."),
                    ));
                }
            }
            if paths::test_path(&path) {
                let old: BTreeSet<&str> = before.map(|b| b.lines().collect()).unwrap_or_default();
                if text
                    .lines()
                    .any(|l| !old.contains(l) && SKIP_MARKS.iter().any(|m| l.contains(m)))
                {
                    flags.push(note(
                        "test_integrity",
                        &path,
                        0,
                        format!("Skips or narrows tests in {path}."),
                    ));
                }
            }
            if scoped && !named(&path) && !paths::test_path(&path) && seen_held.insert(path.clone())
            {
                held.push(note(
                    "out_of_scope",
                    &path,
                    0,
                    format!("This change also edits {path}, which the plan didn't name."),
                ));
            }
            tree.insert(
                path,
                Entry::Write {
                    mode: f.mode.clone(),
                    bytes,
                },
            );
        }
        commits.push((message, tree));
    }
    flags.sort_by(|a, b| (&a.code, &a.path).cmp(&(&b.code, &b.path)));
    flags.dedup();
    let verdict = if !refused.is_empty() {
        Verdict::Refused
    } else if !held.is_empty() {
        Verdict::Held
    } else {
        Verdict::Accepted
    };
    let notes = if verdict == Verdict::Refused {
        refused
    } else {
        held
    };
    Outcome {
        verdict,
        notes,
        flags,
        regenerate,
        lockfiles,
        commits,
    }
}

/// The commits with the held files the person dropped taken out.
pub fn drop_files(
    commits: &[(String, BTreeMap<String, Entry>)],
    drop: &BTreeSet<String>,
) -> Vec<(String, BTreeMap<String, Entry>)> {
    commits
        .iter()
        .map(|(m, t)| {
            (
                m.clone(),
                t.iter()
                    .filter(|(p, _)| !drop.contains(*p))
                    .map(|(p, e)| (p.clone(), e.clone()))
                    .collect::<BTreeMap<String, Entry>>(),
            )
        })
        .filter(|(_, t)| !t.is_empty())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::upload::{encode, FileChange, UploadCommit, MODE_EXEC, MODE_FILE};

    const BASE: &str = "0123456789abcdef0123456789abcdef01234567";

    fn f(path: &str, body: &str) -> FileChange {
        FileChange {
            path: path.into(),
            mode: MODE_FILE.into(),
            content_b64: Some(encode(body.as_bytes())),
        }
    }

    fn req(files: Vec<FileChange>) -> UploadRequest {
        let commits = vec![UploadCommit {
            message: "Add the address form".into(),
            files,
        }];
        UploadRequest {
            round: 1,
            epoch: 1,
            kind: UploadKind::Final,
            base_sha: BASE.into(),
            diff_hash: upload::diff_hash(&commits),
            commits,
            repo: String::new(),
            recheck: None,
        }
    }

    struct Cx {
        plan: Vec<String>,
        policy: LocalRunsPolicy,
        before: HashMap<String, String>,
    }

    impl Cx {
        fn new() -> Self {
            Cx {
                plan: vec![
                    "src/address/Form.tsx".into(),
                    "src/address/validate.ts".into(),
                ],
                policy: LocalRunsPolicy::default(),
                before: HashMap::new(),
            }
        }
        fn run(&self, r: &UploadRequest) -> Outcome {
            check(
                r,
                &Context {
                    repo: "larkspur/checkout",
                    base_sha: BASE,
                    posted_hash: Some(&r.diff_hash),
                    plan_files: &self.plan,
                    scope: &[],
                    policy: &self.policy,
                    before: &self.before,
                },
            )
        }
    }

    fn codes(o: &Outcome) -> Vec<&str> {
        o.notes.iter().map(|n| n.code.as_str()).collect()
    }

    #[test]
    fn a_plain_change_in_the_plan_is_accepted() {
        let o = Cx::new().run(&req(vec![f(
            "src/address/Form.tsx",
            "export const A = 1;\n",
        )]));
        assert_eq!(o.verdict, Verdict::Accepted, "{:?}", o.notes);
        assert_eq!(o.commits.len(), 1);
        assert!(o.flags.is_empty());
    }

    #[test]
    fn every_refused_path_is_refused_by_name() {
        for p in [
            ".github/workflows/ci.yml",
            ".github/actions/setup/action.yml",
            "CODEOWNERS",
            ".github/CODEOWNERS",
            "docs/CODEOWNERS",
            ".gitmodules",
            ".husky/pre-commit",
            "lefthook.yml",
            ".pre-commit-config.yaml",
            ".claude/settings.json",
            ".mcp.json",
            ".coderhelm.yml",
            ".envrc",
            ".npmrc",
            ".yarnrc.yml",
            "pip.conf",
            ".gitlab-ci.yml",
            ".circleci/config.yml",
            "Jenkinsfile",
        ] {
            let o = Cx::new().run(&req(vec![f(p, "x\n")]));
            assert_eq!(o.verdict, Verdict::Refused, "{p}");
            assert_eq!(codes(&o), vec!["refused_path"], "{p}");
            assert_eq!(o.notes[0].path, p);
        }
    }

    #[test]
    fn an_unlocked_path_passes_but_is_flagged() {
        let mut cx = Cx::new();
        cx.policy.unlocked_paths = vec!["larkspur/checkout:.npmrc".into()];
        cx.plan.push(".npmrc".into());
        let o = cx.run(&req(vec![f(
            ".npmrc",
            "registry=https://registry.npmjs.org\n",
        )]));
        assert_eq!(o.verdict, Verdict::Accepted);
        assert_eq!(o.flags[0].code, "unlocked_path");
    }

    #[test]
    fn a_secret_refuses_and_names_the_line_never_the_value() {
        let body = "const a = 1;\nconst key = 'AKIAQWERTYUIOPASDFGH';\n";
        let o = Cx::new().run(&req(vec![f("src/address/validate.ts", body)]));
        assert_eq!(o.verdict, Verdict::Refused);
        assert_eq!(codes(&o), vec!["secret"]);
        assert_eq!(o.notes[0].line, 2);
        assert!(!o.notes[0].message.contains("AKIA"));
        // A line already on the base is not this change's.
        let mut cx = Cx::new();
        cx.before
            .insert("src/address/validate.ts".into(), body.into());
        let o = cx.run(&req(vec![f(
            "src/address/validate.ts",
            &format!("{body}// more\n"),
        )]));
        assert_eq!(o.verdict, Verdict::Accepted, "{:?}", o.notes);
    }

    #[test]
    fn shapes_are_refused() {
        let link = FileChange {
            path: "src/address/link".into(),
            mode: upload::MODE_LINK.into(),
            content_b64: Some(encode(b"../../etc/passwd")),
        };
        let sub = FileChange {
            path: "vendor/lib".into(),
            mode: upload::MODE_GITLINK.into(),
            content_b64: Some(encode(b"0123")),
        };
        let exec = FileChange {
            path: "src/address/run.sh".into(),
            mode: MODE_EXEC.into(),
            content_b64: Some(encode(b"#!/bin/sh\n")),
        };
        let big = f(
            "src/address/big.txt",
            &"a".repeat(upload::MAX_FILE_BYTES + 1),
        );
        let bin = FileChange {
            path: "src/address/x.bin".into(),
            mode: MODE_FILE.into(),
            content_b64: Some(encode(b"\0\x01\x02")),
        };
        let lfs = f(
            "assets/video.mp4",
            "version https://git-lfs.github.com/spec/v1\noid sha256:aa\nsize 1\n",
        );
        let guide = f("CLAUDE.md", "# rules\n");
        let o = Cx::new().run(&req(vec![link, sub, exec, big, bin, lfs, guide]));
        assert_eq!(o.verdict, Verdict::Refused);
        let mut c = codes(&o);
        c.sort();
        assert_eq!(
            c,
            vec![
                "binary",
                "executable",
                "guide_file",
                "lfs",
                "submodule",
                "symlink",
                "too_large"
            ]
        );
        // Executable in scripts/ is fine.
        let ok = FileChange {
            path: "scripts/release.sh".into(),
            mode: MODE_EXEC.into(),
            content_b64: Some(encode(b"#!/bin/sh\n")),
        };
        let mut cx = Cx::new();
        cx.plan.push("scripts/release.sh".into());
        assert_eq!(cx.run(&req(vec![ok])).verdict, Verdict::Accepted);
    }

    #[test]
    fn bad_paths_are_refused() {
        for p in ["../outside.txt", "/etc/hosts", ".git/config", "a//b"] {
            let o = Cx::new().run(&req(vec![f(p, "x")]));
            assert_eq!(codes(&o), vec!["bad_path"], "{p}");
        }
    }

    #[test]
    fn lockfiles_are_dropped_and_written_again_when_a_manifest_changed() {
        let mut cx = Cx::new();
        cx.plan.push("web/package.json".into());
        cx.before.insert(
            "web/package.json".into(),
            r#"{"scripts":{"test":"jest"}}"#.into(),
        );
        let o = cx.run(&req(vec![
            f(
                "web/package.json",
                r#"{"scripts":{"test":"jest"},"dependencies":{"zod":"3"}}"#,
            ),
            f("web/package-lock.json", "{\"lockfileVersion\":3}"),
        ]));
        assert_eq!(o.verdict, Verdict::Accepted, "{:?}", o.notes);
        assert!(o.regenerate.contains("web"));
        assert_eq!(
            o.lockfiles["web/package-lock.json"], "{\"lockfileVersion\":3}",
            "kept aside for the landing to check"
        );
        assert!(!o.commits[0].1.contains_key("web/package-lock.json"));
    }

    #[test]
    fn a_large_lockfile_never_refuses_the_change() {
        let mut cx = Cx::new();
        cx.plan.push("package.json".into());
        let o = cx.run(&req(vec![
            f("package.json", "{}"),
            f("package-lock.json", &"a".repeat(upload::MAX_FILE_BYTES + 1)),
        ]));
        assert_eq!(o.verdict, Verdict::Accepted, "{:?}", o.notes);
    }

    #[test]
    fn files_outside_the_plan_are_held_not_dropped() {
        let o = Cx::new().run(&req(vec![
            f("src/address/Form.tsx", "a\n"),
            f("src/payments/fees.ts", "b\n"),
        ]));
        assert_eq!(o.verdict, Verdict::Held);
        assert_eq!(codes(&o), vec!["out_of_scope"]);
        assert_eq!(o.notes[0].path, "src/payments/fees.ts");
        let kept = drop_files(
            &o.commits,
            &BTreeSet::from(["src/payments/fees.ts".to_string()]),
        );
        assert_eq!(kept[0].1.len(), 1);
    }

    #[test]
    fn test_integrity_is_flagged() {
        let mut cx = Cx::new();
        cx.before.insert(
            "package.json".into(),
            r#"{"scripts":{"test":"jest"}}"#.into(),
        );
        cx.before.insert(
            "src/address/Form.test.tsx".into(),
            "it('works', () => {});\n".into(),
        );
        cx.plan.push("package.json".into());
        let o = cx.run(&req(vec![
            f("package.json", r#"{"scripts":{"test":"exit 0"}}"#),
            f("src/address/Form.test.tsx", "it.skip('works', () => {});\n"),
            f("jest.config.js", "module.exports = {};\n"),
            FileChange {
                path: "tests/old.test.ts".into(),
                mode: String::new(),
                content_b64: None,
            },
        ]));
        let flagged: BTreeSet<&str> = o.flags.iter().map(|n| n.path.as_str()).collect();
        assert!(flagged.contains("package.json"));
        assert!(flagged.contains("src/address/Form.test.tsx"));
        assert!(flagged.contains("jest.config.js"));
        assert!(flagged.contains("tests/old.test.ts"));
        assert!(o.flags.iter().all(|n| n.code == "test_integrity"));
    }

    #[test]
    fn the_upload_is_bound_to_the_round() {
        let cx = Cx::new();
        let mut r = req(vec![f("src/address/Form.tsx", "a\n")]);
        r.base_sha = "f".repeat(40);
        assert_eq!(codes(&cx.run(&r)), vec!["base_moved"]);
        let mut r = req(vec![f("src/address/Form.tsx", "a\n")]);
        r.diff_hash = "0".repeat(64);
        assert!(codes(&cx.run(&r)).contains(&"hash_mismatch"));
        // The posted hash differs from the files: refused.
        let r = req(vec![f("src/address/Form.tsx", "a\n")]);
        let other = "1".repeat(64);
        let o = check(
            &r,
            &Context {
                repo: "larkspur/checkout",
                base_sha: BASE,
                posted_hash: Some(&other),
                plan_files: &cx.plan,
                scope: &[],
                policy: &cx.policy,
                before: &cx.before,
            },
        );
        assert_eq!(codes(&o), vec!["hash_mismatch"]);
        // A final upload with no posted hash is refused.
        let o = check(
            &r,
            &Context {
                repo: "larkspur/checkout",
                base_sha: BASE,
                posted_hash: None,
                plan_files: &cx.plan,
                scope: &[],
                policy: &cx.policy,
                before: &cx.before,
            },
        );
        assert_eq!(codes(&o), vec!["hash_mismatch"]);
    }
}
