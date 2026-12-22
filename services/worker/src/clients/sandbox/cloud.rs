//! The sandbox inside a team's cloud environment (`common::cloud_env`): the
//! client for one repository, a command run in what was prepared for it, and
//! the build that prepares it.
//!
//! The team and the repository come from the run, and the archive's name is
//! made from them here, so no caller can name another team's. Only
//! [`SandboxClient::start_prepare`] ever carries a secret, and it is only
//! given the default branch's source.

use aws_sdk_codebuild::types::ComputeType;
use common::cloud_env::{self, store::Store, CloudEnv, Event, Plan};
use common::machine::Size;
use sha2::{Digest, Sha256};

use super::*;

type Fault = Box<dyn std::error::Error + Send + Sync>;

/// How long preparing may take, in minutes.
pub const PREPARE_MINUTES: i32 = 40;
/// How long the links of a build that prepares an environment work: it saves
/// at its end.
const PREPARE_LINKS: Duration = Duration::from_secs(PREPARE_MINUTES as u64 * 60 + 600);
/// How long the link to its secrets works; the object is deleted once read.
const SECRETS_LINK: Duration = Duration::from_secs(20 * 60);

/// What a repository's commands run in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Cloud {
    env: CloudEnv,
    /// The bucket and key of what was prepared; `None` starts from nothing.
    archive: Option<(String, String)>,
    locks: Vec<(String, String)>,
    /// The archive's SHA-256.
    sha: String,
}

/// Which machine CodeBuild gives a size.
fn compute(size: Option<Size>) -> Option<ComputeType> {
    match size? {
        Size::Small => Some(ComputeType::BuildGeneral1Small),
        Size::Medium => None,
        Size::Large => Some(ComputeType::BuildGeneral1Large),
    }
}

/// A build that prepares an environment, as far as it got.
#[derive(Debug, Clone, Default)]
pub struct Prepared {
    pub over: bool,
    pub events: Vec<Event>,
    /// Hosts the team's network limit refused it.
    pub refused: Vec<String>,
    pub timed_out: bool,
}

impl<'a> SandboxClient<'a> {
    fn of_state(state: &'a crate::WorkerState) -> Self {
        Self::new(
            &state.codebuild,
            &state.s3,
            &state.logs,
            &state.config.sandbox_bucket_name,
            &state.config.sandbox_project_name,
        )
    }

    /// The sandbox for one of CoderHelm's own programs (a probe, a page
    /// capture): the team's network limit, and none of its environment.
    pub async fn bare(state: &'a crate::WorkerState, team: &str) -> Self {
        Self::of_state(state).with_egress(crate::agent::policy::sandbox_egress(state, team).await)
    }

    /// The sandbox for a repository's own commands: the team's network limit
    /// and the environment last prepared for the repository. Without one, or
    /// when it can't be read, commands run as they do with nothing set.
    pub async fn for_repo(state: &'a crate::WorkerState, team: &str, repo: &str) -> Self {
        Self::bare(state, team)
            .await
            .with_environment(state, team, repo)
            .await
    }

    /// The environment last prepared for `repo`, in every command.
    pub async fn with_environment(
        mut self,
        state: &crate::WorkerState,
        team: &str,
        repo: &str,
    ) -> Self {
        self.cloud = load(state, team, repo).await;
        self
    }

    /// The machine the team picked for the repository's commands.
    pub(super) fn cloud_compute(&self) -> Option<ComputeType> {
        compute(self.cloud.as_ref()?.env.size)
    }

    /// The command and variables that run `cmd` in the repository's
    /// environment, or `None` when it has none.
    pub(super) async fn in_cloud(
        &self,
        cmd: &str,
    ) -> Result<Option<(String, Vec<EnvironmentVariable>)>, Fault> {
        let Some(c) = &self.cloud else {
            // Nothing saved for the repository: its commands run exactly as
            // they do on an install without environments.
            return Ok(None);
        };
        self.launched(&c.env, cmd, &c.locks, c.archive.as_ref(), &c.sha)
            .await
            .map(Some)
    }

    /// Whether what was prepared holds the repository's own install, so the
    /// one CI does isn't needed around a check.
    pub(super) fn is_prepared(&self) -> bool {
        self.cloud.as_ref().is_some_and(|c| c.archive.is_some())
    }

    /// `env` without the values the team's environment sets itself.
    pub(super) fn under_the_teams(
        &self,
        mut env: common::test_env::TestEnv,
    ) -> common::test_env::TestEnv {
        if let Some(c) = &self.cloud {
            env.env.retain(|(name, _)| !c.env.env.contains_key(name));
        }
        env
    }

    async fn launched(
        &self,
        env: &CloudEnv,
        command: &str,
        locks: &[(String, String)],
        archive: Option<&(String, String)>,
        sha: &str,
    ) -> Result<(String, Vec<EnvironmentVariable>), Fault> {
        let program = cloud_env::program(
            env,
            &Plan::Run {
                command,
                locks,
                sha,
            },
        );
        let mut vars = vec![self.program_link(program, PRESIGNED_URL_TTL).await?];
        if let Some((bucket, key)) = archive {
            let there = self
                .s3
                .head_object()
                .bucket(bucket)
                .key(key)
                .send()
                .await
                .is_ok();
            if there {
                vars.push(env_var(
                    cloud_env::GET_URL,
                    &self.link_get(bucket, key, PRESIGNED_URL_TTL).await?,
                )?);
            }
        }
        Ok((cloud_env::launch(), vars))
    }

    /// Puts the program where the build fetches it. It names no secret's
    /// value; its key is its own content's hash.
    async fn program_link(
        &self,
        program: String,
        life: Duration,
    ) -> Result<EnvironmentVariable, Fault> {
        let key = format!(
            "cloud-env/program/{}.py",
            hex::encode(Sha256::digest(program.as_bytes()))
        );
        self.s3
            .put_object()
            .bucket(self.bucket)
            .key(&key)
            .body(aws_sdk_s3::primitives::ByteStream::from(
                program.into_bytes(),
            ))
            .send()
            .await
            .map_err(|e| format!("sandbox: the environment's program couldn't be uploaded: {e}"))?;
        env_var(
            cloud_env::PROGRAM_URL,
            &self.link_get(self.bucket, &key, life).await?,
        )
    }

    async fn link_get(&self, bucket: &str, key: &str, life: Duration) -> Result<String, Fault> {
        Ok(self
            .s3
            .get_object()
            .bucket(bucket)
            .key(key)
            .presigned(PresigningConfig::expires_in(life)?)
            .await?
            .uri()
            .to_string())
    }

    /// Starts the build that prepares `env` from the default branch's source
    /// at `source_key` and keeps it at `archive` (bucket, key). `secrets` go
    /// through one object only this build has a link to; the caller deletes
    /// it ([`Self::drop_secrets`]) once the build says it read them.
    pub async fn start_prepare(
        &self,
        build: &str,
        env: &CloudEnv,
        source_key: &str,
        archive: (&str, &str),
        secrets: &std::collections::BTreeMap<String, String>,
    ) -> Result<String, Fault> {
        let put = self
            .s3
            .put_object()
            .bucket(archive.0)
            .key(archive.1)
            .presigned(PresigningConfig::expires_in(PREPARE_LINKS)?)
            .await?;
        let mut vars = vec![
            env_var(
                "SANDBOX_GET_URL",
                &self
                    .link_get(self.bucket, source_key, PREPARE_LINKS)
                    .await?,
            )?,
            env_var("CHECKS_CMD", &cloud_env::launch())?,
            env_var(cloud_env::PUT_URL, put.uri())?,
            self.program_link(cloud_env::program(env, &Plan::Prepare), PREPARE_LINKS)
                .await?,
        ];
        vars.extend(self.egress_env(None)?);
        if !secrets.is_empty() {
            let key = secrets_key(build);
            self.s3
                .put_object()
                .bucket(self.bucket)
                .key(&key)
                .body(aws_sdk_s3::primitives::ByteStream::from(
                    serde_json::to_vec(secrets)?,
                ))
                .send()
                .await
                .map_err(|e| format!("sandbox: the secrets couldn't be handed over: {e}"))?;
            vars.push(env_var(
                cloud_env::SECRETS_URL,
                &self.link_get(self.bucket, &key, SECRETS_LINK).await?,
            )?);
        }
        let started = self
            .codebuild
            .start_build()
            .project_name(self.project)
            .timeout_in_minutes_override(PREPARE_MINUTES)
            .set_compute_type_override(compute(env.size))
            .set_environment_variables_override(Some(vars))
            .send()
            .await
            .map_err(|e| format!("codebuild start_build (environment) failed: {e}"));
        let started = match started {
            Ok(s) => s,
            Err(e) => {
                self.drop_secrets(build).await;
                return Err(e.into());
            }
        };
        Ok(started
            .build_value()
            .and_then(|b| b.id())
            .ok_or("codebuild returned no build id")?
            .to_string())
    }

    /// Removes the object the secrets were handed over in.
    pub async fn drop_secrets(&self, build: &str) {
        let r = self
            .s3
            .delete_object()
            .bucket(self.bucket)
            .key(secrets_key(build))
            .send()
            .await;
        if let Err(e) = r {
            // It expires with the bucket's own one-day limit.
            warn!(build, error = %e, "sandbox: an environment's handed-over secrets weren't removed");
        }
    }

    /// How far the build that prepares an environment got.
    pub async fn read_prepare(&self, sandbox_id: &str) -> Result<Prepared, Fault> {
        let got = self
            .codebuild
            .batch_get_builds()
            .ids(sandbox_id)
            .send()
            .await
            .map_err(|e| format!("codebuild batch_get_builds failed: {e}"))?;
        let build = got.builds().first().ok_or("codebuild has no such build")?;
        let status = build.build_status();
        let over = !matches!(status, Some(StatusType::InProgress));
        if over {
            meter_build(build).await;
        }
        let (group, stream) = build
            .logs()
            .and_then(|l| Some((l.group_name()?.to_string(), l.stream_name()?.to_string())))
            .unzip_or_default();
        let log = self.log_of(&group, &stream).await;
        Ok(Prepared {
            over,
            events: cloud_env::events(&log),
            refused: if over {
                refused_hosts(&log)
            } else {
                Vec::new()
            },
            timed_out: matches!(status, Some(StatusType::TimedOut)),
        })
    }

    pub async fn stop(&self, sandbox_id: &str) {
        let _ = self.codebuild.stop_build().id(sandbox_id).send().await;
    }
}

fn secrets_key(build: &str) -> String {
    let safe: String = build
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect();
    format!("cloud-env/handed/{safe}")
}

/// The hosts a log says the network limit refused.
fn refused_hosts(log: &str) -> Vec<String> {
    let mut out: Vec<String> = log
        .lines()
        .filter_map(|l| {
            l.trim()
                .strip_prefix("CODERHELM_EGRESS_BLOCKED")
                .map(|h| h.trim().to_string())
        })
        .filter(|h| !h.is_empty())
        .collect();
    out.sort();
    out.dedup();
    out
}

/// The environment last prepared for a repository.
async fn load(state: &crate::WorkerState, team: &str, repo: &str) -> Option<Cloud> {
    if state.config.environments_bucket_name.is_empty() || team.is_empty() {
        return None;
    }
    let st = Store {
        db: &state.dynamo,
        table: &state.config.settings_table_name,
        team,
    };
    let unread = |e: String| {
        warn!(team, repo, error = %e, "The repository's cloud environment couldn't be read; its commands run without it");
    };
    // Removed: commands run as they do with nothing saved, whatever was
    // prepared before.
    let env = st.effective(repo).await.map_err(unread).ok()??;
    if !env.prepares() {
        return (!env.is_empty()).then_some(Cloud {
            env,
            archive: None,
            locks: Vec::new(),
            sha: String::new(),
        });
    }
    let good = st.state(repo).await.map_err(unread).ok()?.good?;
    Some(Cloud {
        archive: Some((
            state.config.environments_bucket_name.clone(),
            cloud_env::archive_key(team, repo, &good.build),
        )),
        env: good.env,
        locks: good.locks,
        sha: good.sha,
    })
}

/// A check's output without the environment's own report lines, led by what
/// went wrong in it: a check that fails after that says little about the
/// change.
pub(super) fn said(mut o: CheckOutcome, log: &str) -> CheckOutcome {
    let trouble = cloud_env::events(log).into_iter().find_map(|e| match e {
        Event::Failed { step, last, .. } => Some(format!(
            "The environment's step \"{step}\" failed before this command ran, so its result may come from that and not from the code:\n{}\n\n",
            last.join("\n")
        )),
        _ => None,
    });
    if o.output.contains("===CODERHELM_ENV ") {
        o.output = cloud_env::without_events(&o.output);
    }
    if let Some(t) = trouble {
        o.output = format!("{t}{}", o.output);
    }
    o
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_teams_size_picks_the_machine_and_the_usual_one_stays() {
        assert_eq!(compute(None), None);
        assert_eq!(compute(Some(Size::Medium)), None);
        assert_eq!(
            compute(Some(Size::Large)),
            Some(ComputeType::BuildGeneral1Large)
        );
    }

    /// Clients that reach nothing.
    fn offline() -> (
        aws_sdk_codebuild::Client,
        aws_sdk_s3::Client,
        aws_sdk_cloudwatchlogs::Client,
    ) {
        use aws_sdk_s3::config::{retry::RetryConfig, BehaviorVersion, Credentials, Region};
        let s3 = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("a", "b", None, None, "test"))
            .endpoint_url("http://127.0.0.1:1")
            .force_path_style(true)
            .retry_config(RetryConfig::disabled())
            .build();
        (
            aws_sdk_codebuild::Client::from_conf(
                aws_sdk_codebuild::Config::builder()
                    .behavior_version(aws_sdk_codebuild::config::BehaviorVersion::latest())
                    .build(),
            ),
            aws_sdk_s3::Client::from_conf(s3),
            aws_sdk_cloudwatchlogs::Client::from_conf(
                aws_sdk_cloudwatchlogs::Config::builder()
                    .behavior_version(aws_sdk_cloudwatchlogs::config::BehaviorVersion::latest())
                    .build(),
            ),
        )
    }

    fn ci() -> common::test_env::TestEnv {
        common::test_env::TestEnv {
            kind: common::test_env::Kind::Node,
            env: vec![("DATABASE_URL".into(), "postgres://ci".into())],
            install: vec!["npm ci".into()],
            ..Default::default()
        }
    }

    /// The names and values here are what a check build got before cloud
    /// environments existed. A team that saved none sees no difference.
    #[tokio::test]
    async fn without_a_saved_environment_a_check_starts_as_it_always_did() {
        let (builds, s3, logs) = offline();
        let sb = SandboxClient::new(&builds, &s3, &logs, "b", "p")
            .with_test_env(Some((ci(), "env-cache/x.tgz".into())));
        let ask = sb
            .check_request("sandbox/r/src-a.tgz", "npm test", Some("22"), None)
            .await
            .unwrap();
        let ask = ask.as_input();
        assert_eq!(ask.get_compute_type_override(), &None);
        let vars = ask.get_environment_variables_override().clone().unwrap();
        let names: Vec<&str> = vars.iter().map(|v| v.name()).collect();
        assert_eq!(
            names,
            [
                "SANDBOX_GET_URL",
                "CHECKS_CMD",
                "ENV_CACHE_PUT_URL",
                "QUIET_WATCH_B64",
                "CHECK_QUIET_SECS",
                "NODE_VERSION"
            ]
        );
        assert_eq!(vars[1].value(), ci().wrap("npm test"));
        assert_eq!(sb.in_cloud("npm run generate").await.unwrap(), None);
    }

    #[test]
    fn the_teams_value_wins_over_the_ci_jobs() {
        let (builds, s3, logs) = offline();
        let mut sb = SandboxClient::new(&builds, &s3, &logs, "b", "p");
        assert_eq!(sb.under_the_teams(ci()), ci());
        sb.cloud = Some(Cloud {
            env: CloudEnv {
                env: [("DATABASE_URL".to_string(), "postgres://team".to_string())].into(),
                ..Default::default()
            },
            archive: None,
            locks: Vec::new(),
            sha: String::new(),
        });
        assert!(sb.under_the_teams(ci()).env.is_empty());
        assert!(!sb.is_prepared(), "CI's install still runs around a check");
    }

    #[test]
    fn a_failed_step_leads_the_output_and_its_marks_are_gone() {
        let log = "===CODERHELM_ENV {\"event\": \"restored\"}===\n===CODERHELM_ENV {\"event\": \"failed\", \"step\": \"Seed\", \"code\": 1, \"last\": [\"no table\"]}===\n1 test failed";
        let o = said(
            CheckOutcome {
                ran: true,
                output: log.into(),
                ..CheckOutcome::not_run("")
            },
            log,
        );
        assert!(o
            .output
            .starts_with("The environment's step \"Seed\" failed"));
        assert!(o.output.contains("no table") && o.output.ends_with("1 test failed"));
        assert!(!o.output.contains("CODERHELM_ENV"));
    }

    #[test]
    fn handed_over_secrets_have_a_name_of_their_own() {
        assert_ne!(secrets_key("01A"), secrets_key("01B"));
        assert!(!secrets_key("../x").contains(".."));
    }

    #[test]
    fn refused_hosts_are_named_once() {
        assert_eq!(
            refused_hosts("x\nCODERHELM_EGRESS_BLOCKED a.example.com\nCODERHELM_EGRESS_BLOCKED a.example.com\n"),
            ["a.example.com"]
        );
    }
}
