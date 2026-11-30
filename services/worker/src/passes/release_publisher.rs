//! Who publishes a tag's GitHub Release, and what the release notes do about
//! it.
//!
//! Many repositories publish their own releases from a workflow the tag
//! starts: they build, sign and attach files, check them, then publish. A
//! release CoderHelm made first, with no files, wins that race; the
//! workflow then refuses a release that is already published, and with
//! GitHub's immutable releases that release can never take its files, so
//! the version is lost. So before the notes touch GitHub they read the
//! repository: its workflows at the tag's commit, the runs the tag started,
//! the release as it stands, and whether its releases are immutable.
//!
//!   - The repository publishes its own: CoderHelm never creates a release.
//!     It reads again later (a delayed queue message) until the repository's
//!     release exists, then adds its notes when that release can still be
//!     edited and does not have them yet. A release that can't be edited is
//!     left alone; the notes go only to the feature's other outputs.
//!   - It doesn't: CoderHelm creates the release, as a draft while a
//!     workflow the tag started is still running, and publishes the draft
//!     once those runs have finished.
//!
//! Everything here is a pure read of what GitHub returned, so the choice is
//! tested without GitHub.

use common::filter_pattern;
use serde_json::Value;

/// Opens the notes section CoderHelm adds to a release it didn't create, so
/// a second run sees the notes are already there.
pub const NOTES_MARKER: &str = "<!-- coderhelm:release-notes -->";

/// How long a workflow the tag should start may take to show a run.
pub const START_GRACE_SECS: i64 = 600;
/// Waiting for the tag's workflows ends after this, however they stand,
/// unless their own recent runs say they take longer.
pub const MIN_WAIT_CEILING_SECS: i64 = 3_600;
/// And never past this.
pub const MAX_WAIT_CEILING_SECS: i64 = 6 * 3_600;

/// One workflow file, as it reads for one tag.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TagWorkflow {
    pub path: String,
    /// A push of this tag starts it.
    pub on_tag: bool,
    /// A release event starts it.
    pub on_release: bool,
    /// Its steps create a release.
    pub creates: bool,
    /// Its steps upload files to a release or edit one.
    pub uploads: bool,
}

fn yaml_strings(v: Option<&serde_yaml::Value>) -> Vec<String> {
    match v {
        Some(serde_yaml::Value::String(s)) => vec![s.clone()],
        Some(serde_yaml::Value::Sequence(s)) => s
            .iter()
            .filter_map(|x| x.as_str().map(str::to_string))
            .collect(),
        _ => Vec::new(),
    }
}

/// Whether a workflow's `push` trigger (its body, `None` for a bare `push`)
/// starts on a push of `tag`.
fn push_takes_tag(push: Option<&serde_yaml::Value>, tag: &str) -> bool {
    let Some(push) = push.filter(|p| p.is_mapping()) else {
        // `on: push` with no filters runs for every branch and every tag.
        return true;
    };
    let tags = yaml_strings(push.get("tags"));
    let tags_ignore = yaml_strings(push.get("tags-ignore"));
    if !tags.is_empty() {
        return filter_pattern::list_takes(&tags, tag);
    }
    if !tags_ignore.is_empty() {
        return !tags_ignore.iter().any(|p| filter_pattern::matches(p, tag));
    }
    // Branch filters alone mean branch pushes only; path filters alone
    // still let every tag through (GitHub doesn't read paths for tags).
    push.get("branches").is_none() && push.get("branches-ignore").is_none()
}

/// Every step's `uses`, `run` and `with` values, lowercased, and whether any
/// job (or the workflow) may write contents.
fn steps_text(doc: &serde_yaml::Value) -> (Vec<(String, String)>, bool) {
    fn writes(perm: Option<&serde_yaml::Value>) -> bool {
        match perm {
            Some(serde_yaml::Value::String(s)) => s == "write-all",
            Some(m @ serde_yaml::Value::Mapping(_)) => {
                m.get("contents").and_then(|c| c.as_str()) == Some("write")
            }
            _ => false,
        }
    }
    let mut contents_write = writes(doc.get("permissions"));
    let mut steps = Vec::new();
    if let Some(serde_yaml::Value::Mapping(jobs)) = doc.get("jobs") {
        for job in jobs.values() {
            contents_write |= writes(job.get("permissions"));
            // A job that calls a reusable workflow: its name is all there is.
            if let Some(u) = job.get("uses").and_then(|u| u.as_str()) {
                steps.push((u.to_ascii_lowercase(), String::new()));
            }
            for step in job
                .get("steps")
                .and_then(|s| s.as_sequence())
                .into_iter()
                .flatten()
            {
                let uses = step
                    .get("uses")
                    .and_then(|u| u.as_str())
                    .unwrap_or("")
                    .to_ascii_lowercase();
                let mut body = step
                    .get("run")
                    .and_then(|r| r.as_str())
                    .unwrap_or("")
                    .to_string();
                if let Some(serde_yaml::Value::Mapping(with)) = step.get("with") {
                    for v in with.values() {
                        if let Some(s) = v.as_str() {
                            body.push('\n');
                            body.push_str(s);
                        }
                    }
                }
                steps.push((uses, body.to_ascii_lowercase()));
            }
        }
    }
    (steps, contents_write)
}

/// Actions that create a release.
const CREATING_ACTIONS: &[&str] = &[
    "softprops/action-gh-release",
    "actions/create-release",
    "ncipollo/release-action",
    "goreleaser/goreleaser-action",
    "cycjimmy/semantic-release-action",
    "googleapis/release-please-action",
    "google-github-actions/release-please-action",
];
/// Actions that upload files to a release that exists.
const UPLOADING_ACTIONS: &[&str] = &[
    "actions/upload-release-asset",
    "svenstaro/upload-release-action",
];

/// Whether a step's text (shell or script) creates a release, and whether
/// it uploads to or edits one.
fn step_writes(body: &str) -> (bool, bool) {
    let one_line = body.split_whitespace().collect::<Vec<_>>().join(" ");
    let api_post = one_line.contains("/releases")
        && [
            "-x post",
            "--request post",
            "method: 'post'",
            "method: \"post\"",
        ]
        .iter()
        .any(|m| one_line.contains(m));
    let api_patch = one_line.contains("/releases")
        && ["-x patch", "--request patch", "uploads.github.com"]
            .iter()
            .any(|m| one_line.contains(m));
    let creates = one_line.contains("gh release create")
        || one_line.contains("createrelease")
        || one_line.contains("goreleaser release")
        || one_line.contains("semantic-release")
        || api_post;
    let uploads = one_line.contains("gh release upload")
        || one_line.contains("gh release edit")
        || one_line.contains("uploadreleaseasset")
        || one_line.contains("updaterelease")
        || api_patch;
    (creates, uploads)
}

impl TagWorkflow {
    /// A workflow file read for `tag`. Never fails: a file that doesn't
    /// parse starts on nothing and writes nothing.
    pub fn read(path: &str, yaml: &str, tag: &str) -> Self {
        let mut w = TagWorkflow {
            path: path.to_string(),
            ..Default::default()
        };
        let Ok(doc) = serde_yaml::from_str::<serde_yaml::Value>(yaml) else {
            return w;
        };
        // `on:` is read by YAML 1.1 parsers as the boolean `true`.
        if let Some(on) = doc
            .get("on")
            .or_else(|| doc.get(serde_yaml::Value::Bool(true)))
        {
            let names: Vec<String> = match on {
                serde_yaml::Value::String(s) => vec![s.clone()],
                serde_yaml::Value::Sequence(_) => yaml_strings(Some(on)),
                serde_yaml::Value::Mapping(m) => m
                    .keys()
                    .filter_map(|k| k.as_str().map(str::to_string))
                    .collect(),
                _ => Vec::new(),
            };
            w.on_tag = names.iter().any(|n| n == "push") && push_takes_tag(on.get("push"), tag);
            w.on_release = names.iter().any(|n| n == "release");
        }
        let (steps, contents_write) = steps_text(&doc);
        for (uses, body) in &steps {
            let action = uses.split('@').next().unwrap_or("");
            let (c, u) = step_writes(body);
            w.creates |= c || CREATING_ACTIONS.contains(&action);
            w.uploads |= u || UPLOADING_ACTIONS.contains(&action);
            // A release action of any other name, with the right to write.
            w.creates |= contents_write && action.contains("release");
        }
        w
    }

    /// The repository publishes the tag's release itself through this
    /// workflow: the tag starts it and it creates or fills the release, or
    /// a release event starts it and it creates one.
    pub fn publishes(&self) -> bool {
        (self.on_tag && (self.creates || self.uploads)) || (self.on_release && self.creates)
    }

    /// It writes releases at all, whatever starts it (another workflow
    /// may start it by hand on the tag).
    pub fn writes(&self) -> bool {
        self.creates || self.uploads
    }
}

/// A workflow run on the tag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TagRun {
    pub path: String,
    pub done: bool,
}

impl TagRun {
    pub fn from_api(v: &Value) -> Option<Self> {
        let path = v["path"].as_str()?;
        Some(TagRun {
            path: path.split('@').next().unwrap_or(path).to_string(),
            done: v["status"].as_str() == Some("completed"),
        })
    }
}

/// A GitHub Release as it stands.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SeenRelease {
    pub id: u64,
    pub url: String,
    pub body: String,
    pub draft: bool,
    /// GitHub's own word on this release; `None` when it doesn't say.
    pub immutable: Option<bool>,
}

impl SeenRelease {
    pub fn from_api(v: &Value) -> Option<Self> {
        Some(SeenRelease {
            id: v["id"].as_u64()?,
            url: v["html_url"].as_str().unwrap_or("").to_string(),
            body: v["body"].as_str().unwrap_or("").to_string(),
            draft: v["draft"].as_bool().unwrap_or(false),
            immutable: v["immutable"].as_bool(),
        })
    }
}

/// Everything read about the tag before deciding.
#[derive(Debug, Clone, Default)]
pub struct TagRead {
    pub workflows: Vec<TagWorkflow>,
    pub runs: Vec<TagRun>,
    /// The published release for the tag, whoever made it.
    pub release: Option<SeenRelease>,
    /// The draft CoderHelm made for the tag, as it stands now.
    pub own_draft: Option<SeenRelease>,
    /// The repository's immutable releases setting, when GitHub says.
    pub repo_immutable: Option<bool>,
    /// Seconds since the first read that waited for this tag.
    pub waited: i64,
    /// The longest a tag workflow took in its recent runs (0: unknown).
    pub typical: i64,
}

/// What the notes do on GitHub this time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GhStep {
    /// Read again after `delay` seconds.
    Wait { delay: i32, why: String },
    /// The repository's release can take the notes.
    AddNotes { id: u64, url: String, body: String },
    /// A release is there and stays as it is (it has the notes, or someone
    /// else made it before CoderHelm needed to).
    Keep { url: String },
    /// The repository's release can't be edited: GitHub is left alone.
    LeaveAlone { url: String, why: String },
    /// The repository's release never appeared: no GitHub step.
    NoRelease { why: String },
    /// CoderHelm creates the release.
    Create { draft: bool },
    /// CoderHelm's draft, its tag's runs finished: publish it.
    Publish { id: u64 },
}

impl TagRead {
    /// The workflows that publish this tag's release: by their triggers, or
    /// seen running on the tag (started by hand or by another workflow).
    pub fn publishers(&self) -> Vec<&str> {
        let mut out: Vec<&str> = self
            .workflows
            .iter()
            .filter(|w| w.publishes() || (w.writes() && self.runs.iter().any(|r| r.path == w.path)))
            .map(|w| w.path.as_str())
            .collect();
        out.sort();
        out.dedup();
        out
    }

    /// A run on the tag is still going, or a workflow the tag should start
    /// has shown none yet and still may.
    fn busy(&self) -> bool {
        let running = self.runs.iter().any(|r| !r.done);
        let not_started = self
            .workflows
            .iter()
            .filter(|w| w.on_tag || w.publishes())
            .any(|w| !self.runs.iter().any(|r| r.path == w.path));
        running || (not_started && self.waited < START_GRACE_SECS)
    }

    /// Waiting ends here: three times the workflows' usual run, within
    /// bounds.
    pub fn ceiling(&self) -> i64 {
        (self.typical * 3).clamp(MIN_WAIT_CEILING_SECS, MAX_WAIT_CEILING_SECS)
    }

    /// The next read: soon at first, then further apart, at most the queue's
    /// longest delay.
    fn delay(&self) -> i32 {
        (self.waited / 2).clamp(60, 900) as i32
    }

    fn immutable(&self, r: &SeenRelease) -> bool {
        // The release's own field is GitHub's answer for it; the setting
        // only stands in when the release doesn't say.
        r.immutable.or(self.repo_immutable).unwrap_or(false)
    }

    pub fn decide(&self, notes_md: &str) -> GhStep {
        let publishers = self.publishers();
        if !publishers.is_empty() {
            return self.decide_repo_publishes(&publishers, notes_md);
        }
        if let Some(d) = &self.own_draft {
            if !d.draft {
                return GhStep::Keep { url: d.url.clone() };
            }
            if self.busy() && self.waited < self.ceiling() {
                return GhStep::Wait {
                    delay: self.delay(),
                    why: "a workflow on the tag is still running; the draft is published after it"
                        .into(),
                };
            }
            return GhStep::Publish { id: d.id };
        }
        if let Some(r) = &self.release {
            return GhStep::Keep { url: r.url.clone() };
        }
        GhStep::Create { draft: self.busy() }
    }

    fn decide_repo_publishes(&self, publishers: &[&str], notes_md: &str) -> GhStep {
        let by = publishers.join(", ");
        if let Some(r) = &self.release {
            if self.immutable(r) {
                return GhStep::LeaveAlone {
                    url: r.url.clone(),
                    why: format!(
                        "the repository publishes its own release ({by}) and it is immutable, so it is left as published"
                    ),
                };
            }
            if r.body.contains(NOTES_MARKER) {
                return GhStep::Keep { url: r.url.clone() };
            }
            return GhStep::AddNotes {
                id: r.id,
                url: r.url.clone(),
                body: with_notes(&r.body, notes_md),
            };
        }
        if self.waited < self.ceiling() && (self.busy() || self.waited == 0) {
            return GhStep::Wait {
                delay: self.delay(),
                why: format!(
                    "the repository publishes its own release ({by}); CoderHelm adds its notes once that release exists"
                ),
            };
        }
        GhStep::NoRelease {
            why: format!(
                "the repository publishes its own release ({by}) and none appeared for the tag, so CoderHelm made none"
            ),
        }
    }
}

/// A release body with CoderHelm's notes after what it already says.
pub fn with_notes(body: &str, notes_md: &str) -> String {
    let body = body.trim_end();
    if body.is_empty() {
        format!("{NOTES_MARKER}\n{}\n", notes_md.trim())
    } else {
        format!("{body}\n\n{NOTES_MARKER}\n{}\n", notes_md.trim())
    }
}

/// The longest successful run among a workflow's recent finished runs, in
/// seconds (0 when none says).
pub fn longest_run_secs(runs: &[Value]) -> i64 {
    runs.iter()
        .filter(|r| r["conclusion"].as_str() == Some("success"))
        .filter_map(|r| {
            let start = r["run_started_at"].as_str()?;
            let end = r["updated_at"].as_str()?;
            let s = chrono::DateTime::parse_from_rfc3339(start).ok()?;
            let e = chrono::DateTime::parse_from_rfc3339(end).ok()?;
            Some((e - s).num_seconds())
        })
        .max()
        .unwrap_or(0)
        .max(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const TAG_RELEASE: &str = r#"
on:
  push:
    tags: ["v*.*.*"]
permissions: {}
jobs:
  publish:
    permissions:
      contents: write
    runs-on: ubuntu-latest
    steps:
      - run: gh release create "$TAG" dist/* --verify-tag
"#;

    #[test]
    fn tag_filters_follow_github() {
        let w = TagWorkflow::read("a.yml", TAG_RELEASE, "v1.2.3-beta.1");
        assert!(w.on_tag && w.creates && w.publishes());
        let w = TagWorkflow::read("a.yml", TAG_RELEASE, "nightly");
        assert!(!w.on_tag && !w.publishes());
        let neg = "on:\n  push:\n    tags: ['v*', '!v*-rc*']\njobs: {}\n";
        assert!(TagWorkflow::read("b", neg, "v2").on_tag);
        assert!(!TagWorkflow::read("b", neg, "v2-rc1").on_tag);
        let ignore = "on:\n  push:\n    tags-ignore: ['tmp-*']\njobs: {}\n";
        assert!(TagWorkflow::read("c", ignore, "v2").on_tag);
        assert!(!TagWorkflow::read("c", ignore, "tmp-1").on_tag);
        let branches = "on:\n  push:\n    branches: [main]\njobs: {}\n";
        assert!(!TagWorkflow::read("d", branches, "v2").on_tag);
        assert!(TagWorkflow::read("e", "on: push\njobs: {}\n", "v2").on_tag);
        assert!(TagWorkflow::read("f", "on: [push, pull_request]\njobs: {}\n", "v2").on_tag);
    }

    /// A release workflow on a semver filter written with GitHub's `[...]`,
    /// `+` and `?` starts on the tag, so CoderHelm leaves the release to it.
    #[test]
    fn semver_tag_filters_take_the_tag() {
        let semver = r#"
on:
  push:
    tags: ["v[0-9]+.[0-9]+.[0-9]+"]
jobs:
  r:
    steps:
      - uses: softprops/action-gh-release@v2
"#;
        let w = TagWorkflow::read("s.yml", semver, "v1.4.0");
        assert!(w.on_tag && w.publishes());
        assert!(!TagWorkflow::read("s.yml", semver, "v1.4").on_tag);
        assert!(!TagWorkflow::read("s.yml", semver, "v1.4.0-rc1").on_tag);
        let optional_v = "on:\n  push:\n    tags: ['v?[0-9]*']\njobs: {}\n";
        assert!(TagWorkflow::read("o", optional_v, "v1.4.0").on_tag);
        assert!(TagWorkflow::read("o", optional_v, "1.4.0").on_tag);
        assert!(!TagWorkflow::read("o", optional_v, "nightly").on_tag);
        let ignore = "on:\n  push:\n    tags-ignore: ['v[0-9]+.[0-9]+.[0-9]+-*']\njobs: {}\n";
        assert!(TagWorkflow::read("i", ignore, "v1.4.0").on_tag);
        assert!(!TagWorkflow::read("i", ignore, "v1.4.0-rc1").on_tag);
    }

    #[test]
    fn release_writers_are_found_in_steps_not_comments() {
        let action = "on:\n  push:\n    tags: ['v*']\njobs:\n  r:\n    steps:\n      - uses: softprops/action-gh-release@abc123\n";
        assert!(TagWorkflow::read("a", action, "v1").publishes());
        let comment = "# gh release create is done by hand\non:\n  push:\n    tags: ['v*']\njobs:\n  b:\n    steps:\n      - run: make\n";
        assert!(!TagWorkflow::read("a", comment, "v1").writes());
        let upload = "on:\n  push:\n    tags: ['v*']\njobs:\n  b:\n    steps:\n      - run: |\n          gh release upload \"$TAG\"\n            dist/*\n";
        let w = TagWorkflow::read("a", upload, "v1");
        assert!(w.uploads && w.publishes());
        let api = "on:\n  push:\n    tags: ['v*']\njobs:\n  b:\n    steps:\n      - run: curl -X POST https://api.github.com/repos/o/r/releases -d @body.json\n";
        assert!(TagWorkflow::read("a", api, "v1").creates);
        let script = "on:\n  release:\n    types: [published]\njobs:\n  b:\n    steps:\n      - uses: actions/github-script@v7\n        with:\n          script: await github.rest.repos.createRelease({})\n";
        let w = TagWorkflow::read("a", script, "v1");
        assert!(w.on_release && w.creates && w.publishes());
        let named = "on:\n  push:\n    tags: ['v*']\njobs:\n  b:\n    permissions:\n      contents: write\n    steps:\n      - uses: acme/release-step@v1\n";
        assert!(TagWorkflow::read("a", named, "v1").publishes());
        let build = "on:\n  push:\n    tags: ['v*']\njobs:\n  b:\n    permissions:\n      contents: write\n    steps:\n      - run: cargo build --release\n";
        assert!(!TagWorkflow::read("a", build, "v1").writes());
    }

    #[test]
    fn a_release_triggered_uploader_is_not_the_publisher() {
        let up = "on:\n  release:\n    types: [published]\njobs:\n  b:\n    steps:\n      - run: gh release upload \"$TAG\" a.zip\n";
        let w = TagWorkflow::read("a", up, "v1");
        assert!(w.on_release && w.uploads && !w.publishes());
    }

    #[test]
    fn runs_and_releases_read_from_the_api() {
        let r = TagRun::from_api(
            &json!({"path": ".github/workflows/r.yml@refs/tags/v1", "status": "in_progress"}),
        )
        .unwrap();
        assert_eq!(r.path, ".github/workflows/r.yml");
        assert!(!r.done);
        let s = SeenRelease::from_api(
            &json!({"id": 7, "html_url": "u", "body": null, "immutable": true}),
        )
        .unwrap();
        assert_eq!((s.id, s.immutable, s.draft), (7, Some(true), false));
        let runs = vec![
            json!({"conclusion": "success", "run_started_at": "2030-01-01T00:00:00Z", "updated_at": "2030-01-01T00:20:00Z"}),
            json!({"conclusion": "failure", "run_started_at": "2030-01-01T00:00:00Z", "updated_at": "2030-01-01T02:00:00Z"}),
        ];
        assert_eq!(longest_run_secs(&runs), 1_200);
    }

    #[test]
    fn notes_go_after_the_body_once() {
        let b = with_notes("Signed assets.\n", "## What's changed\n- #1");
        assert!(b.starts_with("Signed assets.\n\n<!-- coderhelm:release-notes -->\n## What's"));
        assert_eq!(with_notes("", "x"), format!("{NOTES_MARKER}\nx\n"));
    }

    #[test]
    fn the_ceiling_follows_the_workflows_usual_run() {
        let mut r = TagRead::default();
        assert_eq!(r.ceiling(), MIN_WAIT_CEILING_SECS);
        r.typical = 1_800;
        assert_eq!(r.ceiling(), 5_400);
        r.typical = 100_000;
        assert_eq!(r.ceiling(), MAX_WAIT_CEILING_SECS);
    }
}
