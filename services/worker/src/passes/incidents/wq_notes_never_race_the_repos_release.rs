//! wq. A repository publishes its own releases: a workflow the tag starts
//! builds, signs and attaches the files, checks them, and only then
//! publishes. Its release notes were on, and the notes job made a GitHub
//! Release the moment the tag was pushed, empty of files. That release won
//! the race; the workflow then refused it (a published release with no
//! checksums can't take new files), and with immutable releases on the
//! release could not be edited, made a draft again or given its files, so
//! the version was lost. It happened on two tags in a row.
//!
//! Guarantees: before touching GitHub the notes read the repository at the
//! tag: its workflows at the tag's commit, the runs on the tag, the release
//! as it stands and whether releases are immutable. A repository whose
//! workflow publishes the tag's release never gets one from CoderHelm; the
//! notes read again on a delayed queue message, for about as long as those
//! workflows take, and are added to the repository's release once it exists
//! and can be edited and hasn't got them. An immutable release is never
//! edited: the notes go only to the feature's other outputs. A repository
//! with no such workflow still gets its release, made as a draft while a
//! workflow on the tag is running and published once the runs finish.

use crate::passes::release_publisher::{
    GhStep, SeenRelease, TagRead, TagRun, TagWorkflow, NOTES_MARKER, START_GRACE_SECS,
};

/// This repository's own release workflow: the one that lost the race.
const RELEASE_YML: &str = include_str!("../../../../../.github/workflows/release.yml");
const NOTES: &str = include_str!("../release_notes.rs");
const GATEWAY: &str = include_str!("../../../../gateway/src/routes/github_webhook.rs");

const TAG: &str = "v1.4.0-beta.1";
const PATH: &str = ".github/workflows/release.yml";

fn release_workflow() -> TagWorkflow {
    TagWorkflow::read(PATH, RELEASE_YML, TAG)
}

fn ci_only() -> TagWorkflow {
    TagWorkflow::read(
        ".github/workflows/ci.yml",
        "on:\n  pull_request:\n  push:\n    branches: [main]\njobs:\n  t:\n    steps:\n      - run: make test\n",
        TAG,
    )
}

fn tag_deploy() -> TagWorkflow {
    TagWorkflow::read(
        ".github/workflows/deploy.yml",
        "on:\n  push:\n    tags: ['v*']\njobs:\n  d:\n    steps:\n      - run: ./deploy.sh\n",
        TAG,
    )
}

fn run(path: &str, done: bool) -> TagRun {
    TagRun {
        path: path.into(),
        done,
    }
}

fn repo_release(body: &str, immutable: Option<bool>) -> SeenRelease {
    SeenRelease {
        id: 41,
        url: "https://github.example/acme/app/releases/tag/v1.4.0-beta.1".into(),
        body: body.into(),
        draft: false,
        immutable,
    }
}

fn no_create(step: &GhStep) {
    assert!(
        !matches!(step, GhStep::Create { .. } | GhStep::Publish { .. }),
        "CoderHelm made a release on a repository that publishes its own: {step:?}"
    );
}

#[test]
fn the_repos_release_workflow_is_read_as_the_publisher() {
    let w = release_workflow();
    assert!(w.on_tag && w.creates && w.publishes(), "{w:?}");
    // Started by hand on the tag (how the automatic release starts it), it
    // is still the publisher, from the run seen on the tag.
    let by_hand = TagWorkflow::read(
        PATH,
        "on:\n  workflow_dispatch:\njobs:\n  p:\n    steps:\n      - run: gh release create \"$TAG\" dist/*\n",
        TAG,
    );
    assert!(!by_hand.publishes());
    let read = TagRead {
        workflows: vec![by_hand],
        runs: vec![run(PATH, false)],
        ..Default::default()
    };
    assert_eq!(read.publishers(), vec![PATH]);
}

#[test]
fn a_repo_that_publishes_its_own_gets_no_coderhelm_release_and_notes_after_it_appears() {
    let mut read = TagRead {
        workflows: vec![release_workflow(), ci_only()],
        ..Default::default()
    };
    // Right after the push: no run yet, no release. Wait, make nothing.
    let s = read.decide("## What's changed\n- #12");
    assert!(matches!(s, GhStep::Wait { .. }), "{s:?}");
    // Building and signing, well past the start grace: still waiting.
    read.runs = vec![run(PATH, false)];
    read.waited = START_GRACE_SECS * 2;
    let s = read.decide("## What's changed\n- #12");
    assert!(matches!(s, GhStep::Wait { .. }), "{s:?}");
    // The repository published, with its own text: the notes go after it.
    read.runs = vec![run(PATH, true)];
    read.release = Some(repo_release("Signed, with SHA256SUMS.", Some(false)));
    match read.decide("## What's changed\n- #12") {
        GhStep::AddNotes { id, body, .. } => {
            assert_eq!(id, 41);
            assert!(body.starts_with("Signed, with SHA256SUMS.\n\n"));
            assert!(body.contains(NOTES_MARKER) && body.contains("- #12"));
        }
        s => panic!("{s:?}"),
    }
    // A second run finds them there and leaves the release as it is.
    read.release = Some(repo_release(
        &format!("Signed.\n\n{NOTES_MARKER}\n- #12"),
        None,
    ));
    read.repo_immutable = Some(false);
    assert!(matches!(read.decide("x"), GhStep::Keep { .. }));
}

#[test]
fn a_repo_release_that_never_appears_gets_none_from_coderhelm() {
    let mut read = TagRead {
        workflows: vec![release_workflow()],
        runs: vec![run(PATH, true)],
        waited: 120,
        ..Default::default()
    };
    // The run finished and published nothing (it failed): no release.
    let s = read.decide("x");
    assert!(matches!(s, GhStep::NoRelease { .. }), "{s:?}");
    // A run that never ends: waiting stops at the ceiling, and still no
    // release of CoderHelm's.
    read.runs = vec![run(PATH, false)];
    for waited in [0, 600, 3_000, read.ceiling() + 1] {
        read.waited = waited;
        no_create(&read.decide("x"));
    }
    assert!(matches!(read.decide("x"), GhStep::NoRelease { .. }));
}

#[test]
fn an_immutable_repo_release_is_never_edited() {
    let mut read = TagRead {
        workflows: vec![release_workflow()],
        release: Some(repo_release("Signed.", Some(true))),
        ..Default::default()
    };
    assert!(matches!(read.decide("x"), GhStep::LeaveAlone { .. }));
    // The release doesn't say; the repository's setting does.
    read.release = Some(repo_release("Signed.", None));
    read.repo_immutable = Some(true);
    assert!(matches!(read.decide("x"), GhStep::LeaveAlone { .. }));

    // In the job: the left-alone arm writes nothing to GitHub, and only a
    // wait ends the run before the Confluence and email steps.
    let arm = &NOTES[NOTES.find("GhStep::LeaveAlone { url, why } =>").unwrap()..];
    let arm = &arm[..arm.find("GhStep::NoRelease").unwrap()];
    assert!(!arm.contains("update_release") && !arm.contains("create_release"));
    let step2 = &NOTES[NOTES.find("// 2) GitHub Release.").unwrap()
        ..NOTES.find("// 3) Confluence changelog entry.").unwrap()];
    assert_eq!(step2.matches("return ").count(), 1, "{step2}");
    assert!(step2.contains("enqueue_after(state, msg, delay)"));
}

#[test]
fn a_repo_with_no_release_workflow_still_gets_its_release() {
    let read = TagRead {
        workflows: vec![ci_only()],
        ..Default::default()
    };
    assert_eq!(read.decide("x"), GhStep::Create { draft: false });
    // Someone already made one: it stays, as before.
    let read = TagRead {
        workflows: vec![ci_only()],
        release: Some(repo_release("by hand", None)),
        ..Default::default()
    };
    assert!(matches!(read.decide("x"), GhStep::Keep { .. }));
}

#[test]
fn a_tag_workflow_still_running_gets_a_draft_published_after_it() {
    let deploy = ".github/workflows/deploy.yml";
    let mut read = TagRead {
        workflows: vec![tag_deploy(), ci_only()],
        ..Default::default()
    };
    // The deploy the tag starts hasn't shown a run yet: a draft.
    assert_eq!(read.decide("x"), GhStep::Create { draft: true });
    read.runs = vec![run(deploy, false)];
    assert_eq!(read.decide("x"), GhStep::Create { draft: true });
    // CoderHelm's draft, the run still going: wait.
    read.own_draft = Some(SeenRelease {
        id: 9,
        draft: true,
        ..Default::default()
    });
    read.waited = 300;
    assert!(matches!(read.decide("x"), GhStep::Wait { .. }));
    // The run finished: publish the draft.
    read.runs = vec![run(deploy, true)];
    assert_eq!(read.decide("x"), GhStep::Publish { id: 9 });
    // A run that never ends doesn't hold the release forever.
    read.runs = vec![run(deploy, false)];
    read.waited = read.ceiling();
    assert_eq!(read.decide("x"), GhStep::Publish { id: 9 });
}

#[test]
fn a_tag_pushed_outside_coderhelm_takes_the_same_path() {
    // The gateway only queues the job for the worker, which reads the
    // tag's workflows at the tag before anything reaches GitHub.
    let f = &GATEWAY[GATEWAY.find("fn tag_push_notes(").unwrap()..];
    let f = &f[..f.find("\n}\n").unwrap()];
    assert!(f.contains("check_branch: true") && f.contains("sha: tag.to_string()"));
    assert!(!f.contains("/releases"));
    let read_tag = &NOTES[NOTES.find("async fn read_tag(").unwrap()..];
    assert!(read_tag.contains("list_directory(owner, repo, \".github/workflows\", sha)"));
    assert!(NOTES.contains("let read = read_tag(github, owner, repo, tag, &msg.sha, rec).await?;"));
}
