//! Prepares a repository's cloud environment (`common::cloud_env`): one
//! build of the default branch with the team's list, kept for the commands
//! of every later run.
//!
//! A build that works becomes the one runs use. One that doesn't changes
//! nothing: runs go on with the last one that worked, or as they did before
//! there was any, and the team is told once for each failing list and set of
//! lock files. One build runs at a time per repository. A build outlives one
//! message: its worker looks at it for some minutes and hands the rest to the
//! next message.
//!
//! Only this pass opens the environment's secrets, and only with the default
//! branch's source, never a pull request's or a run's.

use std::time::{Duration, Instant};

use common::cloud_env::store::{Build, Good, Part, Stage, Store};
use common::cloud_env::{self, Event};
use common::messages::CloudEnvBuildMessage;
use common::notify::{self, Block, Button, Message, Text, Tone};
use tracing::{info, warn};

use crate::clients::github::GitHubClient;
use crate::clients::sandbox::{cloud::Prepared, SandboxClient};
use crate::WorkerState;

/// How long one message watches a build before the next one takes over.
const WATCH: Duration = Duration::from_secs(10 * 60);
const LOOK_EVERY: Duration = Duration::from_secs(5);
/// How long a build waits for the one before it.
const WAIT_SECS: i32 = 60;

fn store<'a>(state: &'a WorkerState, team: &'a str) -> Store<'a> {
    Store {
        db: &state.dynamo,
        table: &state.config.settings_table_name,
        team,
    }
}

async fn send(state: &WorkerState, msg: CloudEnvBuildMessage, delay: i32) -> Result<(), String> {
    let body = serde_json::to_string(&crate::models::WorkerMessage::CloudEnvBuild(msg))
        .map_err(|e| e.to_string())?;
    state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .delay_seconds(delay)
        .send()
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// Handles one message about a build.
pub async fn run(state: &WorkerState, msg: CloudEnvBuildMessage) {
    let st = store(state, &msg.team_id);
    let mut b = match st.build(&msg.repo, &msg.build).await {
        Ok(Some(b)) if !b.stage.is_over() => b,
        Ok(_) => return,
        Err(e) => {
            warn!(team_id = %msg.team_id, build = %msg.build, error = %e, "A cloud environment build couldn't be read");
            return;
        }
    };
    if b.stage == Stage::Waiting {
        match claim(&st, &b).await {
            Ok(true) => {}
            Ok(false) => {
                let _ = send(state, msg, WAIT_SECS).await;
                return;
            }
            Err(e) => {
                warn!(build = %b.id, error = %e, "A cloud environment build couldn't take its turn");
                let _ = send(state, msg, WAIT_SECS).await;
                return;
            }
        }
        if let Err(why) = start(state, &st, &mut b).await {
            b.stage = Stage::Failed;
            b.why = why;
            finish(state, &st, b).await;
            return;
        }
        if b.stage.is_over() {
            finish(state, &st, b).await;
            return;
        }
        if let Err(e) = st.put_build(&b).await {
            warn!(build = %b.id, error = %e, "A cloud environment build's start wasn't recorded");
        }
    }
    let sandbox = SandboxClient::bare(state, &msg.team_id).await;
    let until = Instant::now() + WATCH;
    let mut dropped = false;
    let mut seen = 0;
    loop {
        match sandbox.read_prepare(&b.sandbox).await {
            Ok(p) => {
                if !dropped && (p.over || p.events.contains(&Event::SecretsRead)) {
                    sandbox.drop_secrets(&b.id).await;
                    dropped = true;
                }
                if p.over {
                    digest(&mut b, &p);
                    finish(state, &st, b).await;
                    return;
                }
                if p.events.len() > seen {
                    seen = p.events.len();
                    b.parts = parts(&p.events);
                    let _ = st.put_build(&b).await;
                }
            }
            Err(e) => {
                warn!(build = %b.id, error = %e, "A cloud environment build couldn't be looked at")
            }
        }
        if Instant::now() >= until {
            if let Err(e) = send(state, msg.clone(), 0).await {
                warn!(build = %b.id, error = %e, "A cloud environment build lost its watcher");
                sandbox.stop(&b.sandbox).await;
                b.stage = Stage::Failed;
                b.why = "The build was stopped because nothing could watch it. Try again.".into();
                finish(state, &st, b).await;
            }
            return;
        }
        tokio::time::sleep(LOOK_EVERY).await;
    }
}

/// Takes the repository's one turn to build.
async fn claim(st: &Store<'_>, b: &Build) -> Result<bool, String> {
    let now = chrono::Utc::now().timestamp();
    let took = st
        .change_state(&b.repo, |s| {
            let mine = s.building.as_ref().is_some_and(|(id, _)| *id == b.id);
            if s.is_building(now) && !mine {
                return false;
            }
            s.building = Some((b.id.clone(), now));
            true
        })
        .await?;
    Ok(took.is_some())
}

/// Reads the default branch and starts the build, or ends it at once when
/// runs already use exactly this.
async fn start(state: &WorkerState, st: &Store<'_>, b: &mut Build) -> Result<(), String> {
    let bucket = &state.config.environments_bucket_name;
    let sandbox = SandboxClient::bare(state, st.team).await;
    if bucket.is_empty() || !sandbox.is_enabled() {
        return Err("This install has no sandbox to build it in.".into());
    }
    let (owner, name) = b.repo.split_once('/').ok_or("That isn't a repository.")?;
    let github = super::plan_chat::github_for(state, st.team)
        .await
        .ok_or("CoderHelm isn't connected to GitHub for this team.")?;
    let read = |what: &str, e: &dyn std::fmt::Display| {
        warn!(build = %b.id, error = %e, "A cloud environment build couldn't read {what}");
        format!("CoderHelm couldn't read {}'s {what} from GitHub.", b.repo)
    };
    let branch = github
        .get_default_branch(owner, name)
        .await
        .map_err(|e| read("default branch", &e))?;
    let commit = github
        .get_ref(owner, name, &branch)
        .await
        .map_err(|e| read("default branch", &e))?;
    let locks = locks_at(&github, owner, name, &commit)
        .await
        .map_err(|e| read("files", &e))?;
    let fingerprint = b.env.fingerprint(&locks);
    let good = st.state(&b.repo).await?.good;
    b.commit = commit.clone();
    b.fingerprint = fingerprint.clone();
    b.locks = locks;
    if let Some(g) = good.filter(|g| !b.trial && g.fingerprint == fingerprint && g.env == b.env) {
        if kept(state, st.team, &b.repo, &g).await {
            b.stage = Stage::Ready;
            b.why = "Runs already use exactly this.".into();
            return Ok(());
        }
    }
    let source = sandbox
        .ensure_source(&format!("env-{}", b.id), &commit, || {
            github.download_tarball(owner, name, &commit)
        })
        .await
        .map_err(|e| read("source", &e))?;
    let cipher = common::mcp_credentials::Kms {
        client: &state.kms,
        key_id: "",
    };
    let secrets = st
        .open_secrets(&cipher, &b.repo, b.env.secret_names())
        .await
        .map_err(|e| {
            warn!(build = %b.id, error = %e, "A cloud environment's secrets couldn't be opened");
            "The saved secrets couldn't be opened. Save them again.".to_string()
        })?;
    let key = cloud_env::archive_key(st.team, &b.repo, &b.id);
    b.sandbox = sandbox
        .start_prepare(
            &b.id,
            &b.env,
            &source,
            (bucket.as_str(), key.as_str()),
            &secrets,
        )
        .await
        .map_err(|e| {
            warn!(build = %b.id, error = %e, "A cloud environment build couldn't start");
            "The build couldn't start. Try again.".to_string()
        })?;
    b.stage = Stage::Running;
    info!(team_id = st.team, repo = %b.repo, build = %b.id, "Preparing a cloud environment");
    Ok(())
}

/// Whether the archive runs use is still there: the bucket drops old ones.
async fn kept(state: &WorkerState, team: &str, repo: &str, g: &Good) -> bool {
    state
        .s3
        .head_object()
        .bucket(&state.config.environments_bucket_name)
        .key(cloud_env::archive_key(team, repo, &g.build))
        .send()
        .await
        .is_ok()
}

async fn locks_at(
    github: &GitHubClient,
    owner: &str,
    name: &str,
    commit: &str,
) -> Result<Vec<(String, String)>, Box<dyn std::error::Error + Send + Sync>> {
    let tree: Vec<(String, String)> = github
        .get_tree(owner, name, commit)
        .await?
        .into_iter()
        .filter(|e| e.entry_type == "blob")
        .map(|e| (e.path, e.sha))
        .collect();
    Ok(cloud_env::locks_of(&tree))
}

/// The steps and checks a build reported.
fn parts(events: &[Event]) -> Vec<Part> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::Step { name, seconds } => Some(Part {
                name: name.clone(),
                ok: true,
                seconds: *seconds,
                ..Default::default()
            }),
            Event::Failed { step, last, .. } => Some(Part {
                name: step.clone(),
                last: last.clone(),
                ..Default::default()
            }),
            Event::Check {
                command,
                code,
                last,
            } => Some(Part {
                name: command.clone(),
                check: true,
                ok: *code == 0,
                last: last.clone(),
                ..Default::default()
            }),
            _ => None,
        })
        .collect()
}

/// What a finished build came to.
fn digest(b: &mut Build, p: &Prepared) {
    b.parts = parts(&p.events);
    if let Some(Event::Saved { bytes, sha }) =
        p.events.iter().find(|e| matches!(e, Event::Saved { .. }))
    {
        b.bytes = *bytes;
        b.sha = sha.clone();
    }
    let failed = p.events.iter().any(|e| matches!(e, Event::Failed { .. }));
    let ready = p.events.contains(&Event::Ready) && !failed;
    let checks = b.parts.iter().filter(|x| x.check).count();
    b.stage = if !ready {
        Stage::Failed
    } else if checks < b.env.checks.len() || b.parts.iter().any(|x| x.check && !x.ok) {
        Stage::ChecksFailed
    } else {
        Stage::Ready
    };
    let hosts = if p.refused.is_empty() {
        String::new()
    } else {
        format!(
            " The team's network limit refused {}.",
            p.refused.join(", ")
        )
    };
    b.why = match b.stage {
        Stage::Failed if p.timed_out => format!(
            "It wasn't done after {} minutes.{hosts}",
            crate::clients::sandbox::cloud::PREPARE_MINUTES
        ),
        Stage::Failed if !failed => format!("The build ended without a result.{hosts}"),
        Stage::ChecksFailed if checks < b.env.checks.len() => {
            format!("The build ended before every check ran.{hosts}")
        }
        Stage::Failed | Stage::ChecksFailed => hosts.trim().to_string(),
        _ => String::new(),
    };
}

/// What runs use from now on, when `b` made it: a build that works, wasn't a
/// try and kept an archive (one that found nothing to do kept none).
fn new_good(b: &Build) -> Option<Good> {
    (b.stage.works() && !b.trial && !b.sha.is_empty()).then(|| Good {
        fingerprint: b.fingerprint.clone(),
        env: b.env.clone(),
        locks: b.locks.clone(),
        commit: b.commit.clone(),
        build: b.id.clone(),
        at: b.ended_at.clone(),
        bytes: b.bytes,
        sha: b.sha.clone(),
    })
}

/// Records how a build ended: what works becomes what runs use, and a
/// failure is told once.
async fn finish(state: &WorkerState, st: &Store<'_>, mut b: Build) {
    b.ended_at = chrono::Utc::now().to_rfc3339();
    if let Err(e) = st.put_build(&b).await {
        warn!(build = %b.id, error = %e, "A cloud environment build's end wasn't recorded");
    }
    let mark = format!("{}:{}", b.fingerprint, b.why);
    let good = new_good(&b);
    let tell = b.stage == Stage::Failed && !b.trial;
    let changed = st
        .change_state(&b.repo, |s| {
            if s.building.as_ref().is_some_and(|(id, _)| *id == b.id) {
                s.building = None;
            }
            if let Some(g) = &good {
                s.good = Some(g.clone());
                s.failed.clear();
                s.told.clear();
            }
            if tell {
                s.failed = b.fingerprint.clone();
                s.telling = s.told != mark;
                s.told = mark.clone();
            } else {
                s.telling = false;
            }
            true
        })
        .await;
    match changed {
        Ok(Some(s)) if s.telling => tell_team(state, st.team, &b, s.good.is_some()).await,
        Ok(_) => {}
        Err(e) => {
            warn!(build = %b.id, error = %e, "A cloud environment's state wasn't updated")
        }
    }
    info!(team_id = st.team, repo = %b.repo, build = %b.id, stage = ?b.stage, "A cloud environment build ended");
}

/// The one message about a failure.
fn failure_message(app: &str, b: &Build, has_good: bool) -> Message {
    let bad = b.parts.iter().find(|p| !p.ok && !p.check);
    let title = format!("{}'s cloud environment didn't build", b.repo);
    let mut blocks = vec![
        Block::Banner {
            text: title.clone(),
            tone: Tone::Warning,
            size: notify::Size::Medium,
        },
        Block::Text(Text::new(match bad {
            Some(p) => format!("The step \"{}\" failed. {}", p.name, b.why)
                .trim()
                .to_string(),
            None => b.why.clone(),
        })),
    ];
    if let Some(p) = bad.filter(|p| !p.last.is_empty()) {
        let from = p.last.len().saturating_sub(8);
        blocks.push(Block::Text(Text::new(p.last[from..].join("\n"))));
    }
    blocks.push(Block::Text(
        Text::new(if has_good {
            "Runs go on with the last one that worked."
        } else {
            "Runs go on as they did before."
        })
        .subtle(),
    ));
    let link = format!(
        "{app}/settings/repos/environment?repo={}",
        b.repo.replace('/', "%2F")
    );
    Message {
        summary: title,
        blocks,
        buttons: vec![Button::new("Open the environment", link)],
        full_width: false,
    }
}

async fn tell_team(state: &WorkerState, team: &str, b: &Build, has_good: bool) {
    let cipher = common::mcp_credentials::Kms {
        client: &state.kms,
        key_id: "",
    };
    let channels = notify::route::team_channels(
        &state.dynamo,
        &cipher,
        &state.config.settings_table_name,
        team,
        notify::route::Kind::Action,
    )
    .await;
    if channels.is_empty() {
        return;
    }
    let app = common::public_urls::app_url(&state.config.stage);
    notify::deliver(
        &notify::Http(&state.http),
        &channels,
        &failure_message(app, b, has_good),
        "cloud environment",
    )
    .await;
}

/// Starts a build beside a run when the default branch's lock files or the
/// saved list moved on from what runs use. The run itself goes on with what
/// there is. A list that failed with these lock files isn't built again.
pub async fn freshen(
    state: &WorkerState,
    github: &GitHubClient,
    team: &str,
    owner: &str,
    name: &str,
) {
    if state.config.environments_bucket_name.is_empty() {
        return;
    }
    let repo = format!("{owner}/{name}");
    let st = store(state, team);
    let env = match st.effective(&repo).await {
        Ok(Some(env)) if env.prepares() => env,
        Ok(_) => return,
        Err(e) => {
            warn!(team_id = team, repo, error = %e, "The saved cloud environment couldn't be read");
            return;
        }
    };
    // The default branch, as a build reads it: a run may start from another.
    let Ok(base) = github.get_default_branch(owner, name).await else {
        return;
    };
    let (Ok(s), Ok(locks)) = (
        st.state(&repo).await,
        locks_at(github, owner, name, &base).await,
    ) else {
        return;
    };
    let want = env.fingerprint(&locks);
    let current = match s.good.as_ref().filter(|g| g.fingerprint == want) {
        Some(g) => kept(state, team, &repo, g).await,
        None => false,
    };
    if current || s.failed == want || s.is_building(chrono::Utc::now().timestamp()) {
        return;
    }
    let b = Build {
        id: ulid::Ulid::new().to_string(),
        repo: repo.clone(),
        team: team.to_string(),
        env,
        at: chrono::Utc::now().to_rfc3339(),
        ..Default::default()
    };
    if let Err(e) = st.put_build(&b).await {
        warn!(team_id = team, repo, error = %e, "A cloud environment build wasn't recorded");
        return;
    }
    let msg = CloudEnvBuildMessage {
        team_id: team.to_string(),
        repo,
        build: b.id,
    };
    if let Err(e) = send(state, msg, 0).await {
        warn!(team_id = team, error = %e, "A cloud environment build wasn't queued");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build(checks: &[&str]) -> Build {
        Build {
            repo: "fernway/shop".into(),
            env: cloud_env::CloudEnv {
                checks: checks.iter().map(|c| c.to_string()).collect(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn check(command: &str, code: i32) -> Event {
        Event::Check {
            command: command.into(),
            code,
            last: vec![],
        }
    }

    fn after(checks: &[&str], events: Vec<Event>, timed_out: bool) -> Build {
        let mut b = build(checks);
        digest(
            &mut b,
            &Prepared {
                over: true,
                events,
                refused: vec![],
                timed_out,
            },
        );
        b
    }

    #[test]
    fn an_environment_works_when_it_was_kept_whatever_the_branchs_own_tests_say() {
        let ok = vec![
            Event::Saved {
                bytes: 9,
                sha: "a1".into(),
            },
            Event::Ready,
            check("npm test", 0),
        ];
        assert_eq!(after(&["npm test"], ok, false).stage, Stage::Ready);
        let red = vec![Event::Ready, check("npm test", 1)];
        let b = after(&["npm test"], red, false);
        assert!(b.stage == Stage::ChecksFailed && b.stage.works());
        // Stopped in the middle of its checks: kept already, so it works.
        let cut = after(&["a", "b"], vec![Event::Ready, check("a", 0)], true);
        assert_eq!(cut.stage, Stage::ChecksFailed);
        assert!(!cut.why.is_empty());
    }

    #[test]
    fn a_try_and_a_build_that_kept_nothing_never_become_what_runs_use() {
        let works = Build {
            stage: Stage::ChecksFailed,
            sha: "a1".into(),
            id: "01B".into(),
            ..build(&[])
        };
        assert_eq!(new_good(&works).unwrap().build, "01B");
        for b in [
            Build {
                trial: true,
                ..works.clone()
            },
            Build {
                sha: String::new(),
                ..works.clone()
            },
            Build {
                stage: Stage::Failed,
                ..works
            },
        ] {
            assert_eq!(new_good(&b), None);
        }
    }

    #[test]
    fn a_build_that_never_said_ready_failed_and_says_why() {
        let step = Event::Failed {
            step: "Seed".into(),
            code: 1,
            last: vec!["no table".into()],
        };
        let b = after(&[], vec![step], false);
        assert_eq!(b.stage, Stage::Failed);
        assert_eq!(b.parts[0].last, ["no table"]);
        assert!(after(&[], vec![], false).why.contains("without a result"));
        assert!(after(&[], vec![], true).why.contains("40 minutes"));
    }

    #[test]
    fn the_message_names_the_step_shows_its_lines_and_says_runs_go_on() {
        let step = Event::Failed {
            step: "Seed".into(),
            code: 1,
            last: (0..20).map(|i| format!("line {i}")).collect(),
        };
        let b = after(&[], vec![step], false);
        let text = format!("{:?}", failure_message("https://app.example.com", &b, true));
        assert!(text.contains("Seed") && text.contains("line 19") && !text.contains("line 11"));
        assert!(text.contains("the last one that worked"));
        assert!(text.contains("environment?repo=fernway%2Fshop"));
        let first = format!(
            "{:?}",
            failure_message("https://app.example.com", &b, false)
        );
        assert!(first.contains("as they did before"));
    }
}
