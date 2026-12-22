//! [`Machines`] on AWS Lambda MicroVMs.
//!
//! Three things are never different, and the tests hold each:
//! - a machine is started without a role, so no program in it finds AWS keys;
//! - it starts from CoderHelm's own image, the same for every team, and its
//!   one input is a link to its own job. The job names files under the
//!   caller's own team only;
//! - which team it belongs to is written down when it starts, and every later
//!   call reads that record under the caller's own team.
//!
//! A token AWS gave out goes on working for a while after its end. So a token
//! is never what ends someone's access: pausing or stopping the machine is,
//! together with CoderHelm's own signed session.

use std::time::Duration;

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_lambdamicrovms::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_lambdamicrovms::types::{Logging, LoggingDisabled, MicrovmState, PortSpecification};
use aws_sdk_s3::presigning::PresigningConfig;

use super::*;
use crate::cloud_env::{self, store::Store, CloudEnv, Plan};

/// How long the links in a job work: it reads them as it starts.
const LINKS: Duration = Duration::from_secs(20 * 60);
/// AWS takes at most this much with a start.
const PAYLOAD_MAX: usize = 4096;
/// Starts and calls AWS asked to slow down are tried this often.
const TRIES: u32 = 4;

#[derive(Clone)]
pub struct Aws {
    pub api: aws_sdk_lambdamicrovms::Client,
    pub db: aws_sdk_dynamodb::Client,
    pub s3: aws_sdk_s3::Client,
    /// The settings table: one record per machine under its team.
    pub table: String,
    /// The bucket sources and jobs are in.
    pub bucket: String,
    /// The bucket prepared environments are in.
    pub environments: String,
    /// The install's images, up to the size
    /// (`arn:aws:lambda:us-east-1:111122223333:microvm-image:coderhelm-prod-machine-`).
    pub images: String,
    pub region: String,
}

/// What a machine does once it is up (`infra/machine/boot.py`). The links in
/// it reach this team's own files only, and work for [`LINKS`].
#[derive(Debug, Serialize)]
struct Job {
    /// The repository's source, a tarball.
    source: String,
    /// The program that brings the environment back and then runs the live
    /// view (`cloud_env::program`).
    program: String,
    /// What was prepared for the repository, when there is something.
    archive: Option<String>,
    /// The hosts the network limit allows, as the proxy reads them.
    network: Option<String>,
}

/// The live view's program in a held machine, started inside the environment.
fn live() -> String {
    format!("exec coderhelm-live 0.0.0.0:{LIVE_PORT} {REPO_DIR}")
}

/// Where a machine's record is kept in its team's settings.
fn record_sk(id: &str) -> String {
    format!("MACHINE#{id}")
}

/// AWS's own connectors: open to the internet, open to a token, or closed.
fn connector(region: &str, name: &str) -> String {
    format!("arn:aws:lambda:{region}:aws:network-connector:aws-network-connector:{name}")
}

fn state_of(s: &MicrovmState) -> State {
    match s {
        MicrovmState::Pending => State::Starting,
        MicrovmState::Running => State::Running,
        MicrovmState::Suspending => State::Pausing,
        MicrovmState::Suspended => State::Paused,
        MicrovmState::Terminating => State::Stopping,
        MicrovmState::Terminated => State::Stopped,
        // A state newer than this code: nothing is offered on it.
        _ => State::Stopping,
    }
}

/// What a refusal by AWS means to the caller. AWS's own text goes to the log
/// only: it names the account.
fn fault(code: Option<&str>) -> Fault {
    match code.unwrap_or_default() {
        "ResourceNotFoundException" => Fault::NotFound,
        "ThrottlingException" | "InsufficientCapacityException" => {
            Fault::Busy("AWS has no room for another machine right now".into())
        }
        "ServiceQuotaExceededException" => {
            Fault::Unavailable("this AWS account's limit for machines is reached".into())
        }
        "AccessDeniedException" => {
            Fault::Unavailable("this AWS account doesn't allow machines".into())
        }
        _ => Fault::Other("AWS couldn't do that with the machine".into()),
    }
}

/// Calls `f` again after a wait while AWS is busy.
async fn patiently<T, E, F, Fut>(what: &str, f: F) -> Result<T, Fault>
where
    E: ProvideErrorMetadata + std::fmt::Debug,
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<T, SdkError<E>>>,
{
    let mut wait = Duration::from_millis(400);
    for n in 1.. {
        let e = match f().await {
            Ok(v) => return Ok(v),
            Err(e) => e,
        };
        let why = fault(e.code());
        if n >= TRIES || !matches!(why, Fault::Busy(_)) {
            tracing::warn!(what, code = e.code(), "A machine call failed");
            return Err(why);
        }
        tokio::time::sleep(wait).await;
        wait *= 2;
    }
    unreachable!("the loop returns")
}

fn unhanded() -> Fault {
    Fault::Other("the machine's files couldn't be handed over".into())
}

impl Aws {
    /// The machines of this install, or `None` when it has no images for
    /// them (`MACHINE_IMAGES`): commands run in the build sandbox, and a
    /// takeover isn't offered.
    pub fn from_env(
        aws: &aws_config::SdkConfig,
        db: &aws_sdk_dynamodb::Client,
        s3: &aws_sdk_s3::Client,
    ) -> Option<Aws> {
        let var = |n: &str| std::env::var(n).unwrap_or_default();
        let images = var("MACHINE_IMAGES");
        (!images.is_empty()).then(|| Aws {
            api: aws_sdk_lambdamicrovms::Client::new(aws),
            db: db.clone(),
            s3: s3.clone(),
            table: var("SETTINGS_TABLE_NAME"),
            bucket: var("SANDBOX_BUCKET_NAME"),
            environments: var("ENVIRONMENTS_BUCKET_NAME"),
            images,
            region: var("AWS_REGION"),
        })
    }

    async fn link(&self, bucket: &str, key: &str) -> Result<String, Fault> {
        let life = PresigningConfig::expires_in(LINKS).map_err(|_| unhanded())?;
        self.s3
            .get_object()
            .bucket(bucket)
            .key(key)
            .presigned(life)
            .await
            .map(|p| p.uri().to_string())
            .map_err(|_| unhanded())
    }

    /// Writes the machine's job down and returns the link to it. AWS hands a
    /// machine 4,096 characters, less than the job's own links.
    async fn job(&self, team: &str, ask: &Start) -> Result<String, Fault> {
        let store = Store {
            db: &self.db,
            table: &self.table,
            team,
        };
        // Without its environment a machine still has the source, so a list
        // that can't be read right now doesn't stop it.
        let used = store.used(&ask.repo).await.unwrap_or_else(|e| {
            tracing::warn!(team, repo = %ask.repo, error = %e, "The repository's cloud environment couldn't be read; its machine starts without it");
            None
        });
        let (env, archive, locks, sha) = match used {
            Some(u) => (u.env, u.archive, u.locks, u.sha),
            None => (CloudEnv::default(), None, Vec::new(), String::new()),
        };
        let archive = match archive {
            Some(key) => Some(self.link(&self.environments, &key).await?),
            None => None,
        };
        let job = Job {
            source: self.link(&self.bucket, &ask.source_key).await?,
            program: cloud_env::program(
                &env,
                &Plan::Run {
                    command: &live(),
                    locks: &locks,
                    sha: &sha,
                },
            ),
            archive,
            network: ask.network.as_ref().map(|hosts| hosts.join(",")),
        };
        let key = format!("machine/{}.json", ulid::Ulid::new());
        let body = serde_json::to_vec(&job).map_err(|_| unhanded())?;
        self.s3
            .put_object()
            .bucket(&self.bucket)
            .key(&key)
            .body(body.into())
            .send()
            .await
            .map_err(|_| unhanded())?;
        self.link(&self.bucket, &key).await
    }

    /// The record of a machine this team started.
    async fn record(&self, team: &str, id: &str) -> Result<Machine, Fault> {
        let r = self
            .db
            .get_item()
            .table_name(&self.table)
            .key("pk", AttributeValue::S(team.into()))
            .key("sk", AttributeValue::S(record_sk(id)))
            .consistent_read(true)
            .send()
            .await
            .map_err(|_| Fault::Other("the machine's record couldn't be read".into()))?;
        r.item
            .as_ref()
            .and_then(|i| i.get("data"))
            .and_then(|v| v.as_s().ok())
            .and_then(|s| serde_json::from_str(s).ok())
            .ok_or(Fault::NotFound)
    }

    async fn keep(&self, team: &str, m: &Machine) -> Result<(), Fault> {
        let broken = || Fault::Other("the machine's record couldn't be written".into());
        let data = serde_json::to_string(m).map_err(|_| broken())?;
        self.db
            .put_item()
            .table_name(&self.table)
            .item("pk", AttributeValue::S(team.into()))
            .item("sk", AttributeValue::S(record_sk(&m.id)))
            .item("data", AttributeValue::S(data))
            // A day after its end nobody asks for it any more.
            .item("ttl", AttributeValue::N((m.ends_at + 86_400).to_string()))
            .send()
            .await
            .map(|_| ())
            .map_err(|_| broken())
    }

    async fn end(&self, id: &str) -> Result<(), Fault> {
        match patiently("stop", || {
            self.api.terminate_microvm().microvm_identifier(id).send()
        })
        .await
        {
            Err(Fault::NotFound) | Ok(_) => Ok(()),
            Err(e) => Err(e),
        }
    }
}

#[async_trait::async_trait]
impl Machines for Aws {
    async fn start(&self, team: &str, ask: &Start) -> Result<Machine, Fault> {
        check_start(team, ask)?;
        if !ask.purpose.reachable() {
            // Commands and environments' builds run in the build sandbox:
            // the same program, for about the same cost.
            return Err(Fault::Unavailable(
                "only a held machine starts here; commands run in the build sandbox".into(),
            ));
        }
        let payload = serde_json::json!({ "job": self.job(team, ask).await? }).to_string();
        if payload.len() > PAYLOAD_MAX {
            return Err(unhanded());
        }
        // One token for every try, so a try AWS did carry out isn't a second machine.
        let once = ulid::Ulid::new().to_string();
        let r = patiently("start", || {
            // No execution role, on purpose: see the top of this file.
            self.api
                .run_microvm()
                .image_identifier(format!("{}{}", self.images, ask.size.as_str()))
                .maximum_duration_in_seconds(ask.life_secs as i32)
                .ingress_network_connectors(connector(&self.region, "HTTP_INGRESS"))
                .egress_network_connectors(connector(&self.region, "INTERNET_EGRESS"))
                .logging(Logging::Disabled(LoggingDisabled::builder().build()))
                .run_hook_payload(&payload)
                .client_token(&once)
                .send()
        })
        .await?;
        let m = Machine {
            id: r.microvm_id().to_string(),
            repo: ask.repo.clone(),
            commit: ask.commit.clone(),
            purpose: ask.purpose,
            state: state_of(r.state()),
            endpoint: r.endpoint().to_string(),
            ends_at: r.started_at().secs() + i64::from(ask.life_secs),
        };
        if let Err(e) = self.keep(team, &m).await {
            // Nobody could find it again, so it doesn't stay.
            let _ = self.end(&m.id).await;
            return Err(e);
        }
        Ok(m)
    }

    async fn state(&self, team: &str, id: &str) -> Result<Machine, Fault> {
        let mut m = self.record(team, id).await?;
        m.state = match patiently("state", || {
            self.api.get_microvm().microvm_identifier(id).send()
        })
        .await
        {
            Ok(r) => state_of(r.state()),
            // AWS forgets a machine some time after it ended.
            Err(Fault::NotFound) => State::Stopped,
            Err(e) => return Err(e),
        };
        Ok(m)
    }

    async fn token(
        &self,
        team: &str,
        id: &str,
        ports: &[u16],
        minutes: u32,
    ) -> Result<Token, Fault> {
        let m = self.record(team, id).await?;
        check_ports(m.purpose, ports, minutes)?;
        let allowed: Vec<_> = ports
            .iter()
            .map(|p| PortSpecification::Port(i32::from(*p)))
            .collect();
        let r = patiently("token", || {
            self.api
                .create_microvm_auth_token()
                .microvm_identifier(id)
                .expiration_in_minutes(minutes as i32)
                .set_allowed_ports(Some(allowed.clone()))
                .send()
        })
        .await?;
        let value = r
            .auth_token()
            .get("X-aws-proxy-auth")
            .cloned()
            .ok_or_else(|| Fault::Other("AWS gave no token for the machine".into()))?;
        Ok(Token {
            value,
            expires_at: chrono::Utc::now().timestamp() + i64::from(minutes) * 60,
        })
    }

    async fn pause(&self, team: &str, id: &str) -> Result<(), Fault> {
        if !self.record(team, id).await?.purpose.reachable() {
            return Err(Fault::Refused("only a held machine pauses".into()));
        }
        patiently("pause", || {
            self.api.suspend_microvm().microvm_identifier(id).send()
        })
        .await
        .map(|_| ())
    }

    async fn resume(&self, team: &str, id: &str) -> Result<(), Fault> {
        if !self.record(team, id).await?.purpose.reachable() {
            return Err(Fault::Refused("only a held machine pauses".into()));
        }
        patiently("resume", || {
            self.api.resume_microvm().microvm_identifier(id).send()
        })
        .await
        .map(|_| ())
    }

    async fn stop(&self, team: &str, id: &str) -> Result<(), Fault> {
        self.record(team, id).await?;
        self.end(id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_smithy_runtime_api::client::http::{
        HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpClient,
        SharedHttpConnector,
    };
    use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
    use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
    use serde_json::{json, Value};
    use std::sync::Arc;

    /// AWS as far as a machine needs it: a table, a bucket, and the machine
    /// calls, which are written down.
    #[derive(Debug, Clone, Default)]
    struct Cloud(Arc<Mutex<Inner>>);

    #[derive(Debug, Default)]
    struct Inner {
        table: HashMap<String, Value>,
        objects: HashMap<String, Value>,
        /// Method, path and body of each machine call.
        calls: Vec<(String, String, Value)>,
        /// Machine calls to refuse first, each with this code.
        refuse: Vec<&'static str>,
        no_writes: bool,
    }

    impl Cloud {
        fn answer(&self, r: &HttpRequest) -> (u16, Value) {
            let mut c = self.0.lock().unwrap();
            let path = r.uri().split("amazonaws.com").nth(1).unwrap_or(r.uri());
            let path = path.split('?').next().unwrap_or_default().to_string();
            let body: Value = r
                .body()
                .bytes()
                .and_then(|b| serde_json::from_slice(b).ok())
                .unwrap_or(Value::Null);
            let key = |v: &Value| format!("{} {}", v["pk"]["S"], v["sk"]["S"]);
            match r.headers().get("x-amz-target").unwrap_or_default() {
                t if t.ends_with("GetItem") => {
                    let item = c.table.get(&key(&body["Key"])).cloned();
                    return (200, item.map_or(json!({}), |i| json!({ "Item": i })));
                }
                t if t.ends_with("PutItem") => {
                    if c.no_writes {
                        return (400, json!({ "__type": "ValidationException" }));
                    }
                    let k = key(&body["Item"]);
                    c.table.insert(k, body["Item"].clone());
                    return (200, json!({}));
                }
                _ => {}
            }
            if !path.contains("/microvms") {
                c.objects.insert(path, body);
                return (200, json!({}));
            }
            c.calls.push((r.method().to_string(), path.clone(), body));
            if !c.refuse.is_empty() {
                let code = c.refuse.remove(0);
                return (400, json!({ "__type": code, "message": "no" }));
            }
            if path.ends_with("/auth-token") {
                return (
                    200,
                    json!({ "authToken": { "X-aws-proxy-auth": "fixture-token" } }),
                );
            }
            (
                200,
                json!({
                    "microvmId": "vm-1", "state": "RUNNING", "endpoint": "vm-1.example.com",
                    "imageArn": "a", "imageVersion": "1", "maximumDurationInSeconds": 600,
                    "startedAt": 1_800_000_000,
                }),
            )
        }

        fn calls(&self, method: &str) -> Vec<(String, Value)> {
            let c = self.0.lock().unwrap();
            let of = c.calls.iter().filter(|(m, ..)| m == method);
            of.map(|(_, p, b)| (p.clone(), b.clone())).collect()
        }
    }

    impl HttpConnector for Cloud {
        fn call(&self, r: HttpRequest) -> HttpConnectorFuture {
            let (code, body) = self.answer(&r);
            let mut a = aws_smithy_runtime_api::http::Response::new(
                code.try_into().unwrap(),
                aws_smithy_types::body::SdkBody::from(body.to_string()),
            );
            if let Some(t) = body["__type"].as_str() {
                a.headers_mut().insert("x-amzn-errortype", t.to_string());
            }
            HttpConnectorFuture::ready(Ok(a))
        }
    }

    impl HttpClient for Cloud {
        fn http_connector(
            &self,
            _s: &HttpConnectorSettings,
            _c: &RuntimeComponents,
        ) -> SharedHttpConnector {
            SharedHttpConnector::new(self.clone())
        }
    }

    fn aws(cloud: &Cloud) -> Aws {
        let config = aws_config::SdkConfig::builder()
            .behavior_version(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_s3::config::SharedCredentialsProvider::new(
                aws_sdk_s3::config::Credentials::new("a", "b", None, None, "test"),
            ))
            .retry_config(aws_config::retry::RetryConfig::disabled())
            .http_client(SharedHttpClient::new(cloud.clone()))
            .build();
        Aws {
            api: aws_sdk_lambdamicrovms::Client::new(&config),
            db: aws_sdk_dynamodb::Client::new(&config),
            s3: aws_sdk_s3::Client::new(&config),
            table: "settings".into(),
            bucket: "sandbox".into(),
            environments: "envs".into(),
            images: "arn:aws:lambda:us-east-1:111122223333:microvm-image:ch-machine-".into(),
            region: "us-east-1".into(),
        }
    }

    fn ask() -> Start {
        Start {
            repo: "fernway/shop".into(),
            commit: "abc123".into(),
            source_key: "sandbox/run/src-abc123.tgz".into(),
            purpose: Purpose::Held,
            size: Size::Medium,
            life_secs: 600,
            network: Some(vec!["registry.npmjs.org".into(), "github.com".into()]),
        }
    }

    #[tokio::test]
    async fn a_machine_starts_from_our_image_with_no_role_and_one_link() {
        let cloud = Cloud::default();
        let m = aws(&cloud).start("TEAM#a", &ask()).await.unwrap();
        assert_eq!(
            (m.id.as_str(), m.endpoint.as_str()),
            ("vm-1", "vm-1.example.com")
        );
        let calls = cloud.calls("POST");
        assert_eq!(calls.len(), 1);
        let sent = &calls[0].1;
        assert!(sent.get("executionRoleArn").is_none(), "{sent}");
        assert_eq!(
            sent["imageIdentifier"],
            "arn:aws:lambda:us-east-1:111122223333:microvm-image:ch-machine-medium"
        );
        assert_eq!(sent["maximumDurationInSeconds"], 600);
        let payload: Value =
            serde_json::from_str(sent["runHookPayload"].as_str().unwrap()).unwrap();
        let keys: Vec<_> = payload.as_object().unwrap().keys().collect();
        assert_eq!(keys, ["job"], "the machine is told nothing but its job");
        let c = cloud.0.lock().unwrap();
        let job = c.objects.values().next().unwrap();
        assert!(job["source"].as_str().unwrap().contains("src-abc123.tgz"));
        assert_eq!(job["network"], "registry.npmjs.org,github.com");
        assert!(job["archive"].is_null());
        assert!(job["program"].as_str().unwrap().contains("PLAN = "));
    }

    #[tokio::test]
    async fn a_machine_gets_its_own_teams_environment_and_never_anothers() {
        let cloud = Cloud::default();
        let a = aws(&cloud);
        for (team, build) in [("TEAM#a", "BUILDA"), ("TEAM#b", "BUILDB")] {
            let store = Store {
                db: &a.db,
                table: &a.table,
                team,
            };
            let env = CloudEnv {
                tools: [("node".to_string(), "22".to_string())].into(),
                ..Default::default()
            };
            let saved = cloud_env::store::Saved {
                env: env.clone(),
                ..Default::default()
            };
            store.save("fernway/shop", saved, 0).await.unwrap();
            store
                .change_state("fernway/shop", |s| {
                    s.good = Some(cloud_env::store::Good {
                        env: env.clone(),
                        build: build.into(),
                        sha: format!("sha-of-{build}"),
                        ..Default::default()
                    });
                    true
                })
                .await
                .unwrap();
        }
        a.start("TEAM#b", &ask()).await.unwrap();
        let c = cloud.0.lock().unwrap();
        let job = c.objects.values().next().unwrap();
        let archive = job["archive"].as_str().unwrap();
        let own = cloud_env::archive_key("TEAM#b", "fernway/shop", "BUILDB");
        assert!(archive.contains(&own), "{archive}");
        let other = cloud_env::archive_key("TEAM#a", "fernway/shop", "BUILDA");
        assert!(!job.to_string().contains(&other));
    }

    #[tokio::test]
    async fn another_team_never_reaches_a_machine_on_any_call() {
        let cloud = Cloud::default();
        let a = aws(&cloud);
        let m = a.start("TEAM#a", &ask()).await.unwrap();
        let before = cloud.0.lock().unwrap().calls.len();
        let other = "TEAM#b";
        assert_eq!(a.state(other, &m.id).await, Err(Fault::NotFound));
        assert_eq!(
            a.token(other, &m.id, &[LIVE_PORT], 5).await,
            Err(Fault::NotFound)
        );
        assert_eq!(a.pause(other, &m.id).await, Err(Fault::NotFound));
        assert_eq!(a.resume(other, &m.id).await, Err(Fault::NotFound));
        assert_eq!(a.stop(other, &m.id).await, Err(Fault::NotFound));
        assert_eq!(
            cloud.0.lock().unwrap().calls.len(),
            before,
            "AWS was never asked about it"
        );
        a.stop("TEAM#a", &m.id).await.unwrap();
        assert_eq!(cloud.calls("DELETE").len(), 1);
    }

    #[tokio::test]
    async fn a_token_names_its_ports_and_never_the_machines_own() {
        let cloud = Cloud::default();
        let a = aws(&cloud);
        let m = a.start("T", &ask()).await.unwrap();
        assert!(a.token("T", &m.id, &[HOOK_PORT], 5).await.is_err());
        assert!(a.token("T", &m.id, &[], 5).await.is_err());
        let t = a.token("T", &m.id, &[LIVE_PORT, 3000], 5).await.unwrap();
        assert_eq!(t.value, "fixture-token");
        let sent = cloud.calls("POST").pop().unwrap().1;
        assert_eq!(sent["expirationInMinutes"], 5);
        assert_eq!(
            sent["allowedPorts"],
            json!([{ "port": 7681 }, { "port": 3000 }])
        );
    }

    #[tokio::test]
    async fn a_machine_nobody_could_find_again_is_ended() {
        let cloud = Cloud::default();
        cloud.0.lock().unwrap().no_writes = true;
        assert!(aws(&cloud).start("T", &ask()).await.is_err());
        assert_eq!(cloud.calls("DELETE").len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_aws_is_tried_again_as_the_same_start_and_a_refusal_is_said() {
        let cloud = Cloud::default();
        cloud.0.lock().unwrap().refuse = vec!["ThrottlingException"; 2];
        aws(&cloud).start("T", &ask()).await.unwrap();
        let sent = cloud.calls("POST");
        assert_eq!(sent.len(), 3);
        assert!(sent
            .iter()
            .all(|s| s.1["clientToken"] == sent[0].1["clientToken"]));

        cloud.0.lock().unwrap().refuse = vec!["AccessDeniedException"];
        let r = aws(&cloud).start("T", &ask()).await;
        assert!(matches!(r, Err(Fault::Unavailable(_))), "{r:?}");
    }

    #[tokio::test]
    async fn stopping_one_aws_forgot_is_fine_and_commands_stay_in_the_sandbox() {
        let cloud = Cloud::default();
        let a = aws(&cloud);
        let m = a.start("T", &ask()).await.unwrap();
        cloud.0.lock().unwrap().refuse = vec!["ResourceNotFoundException"];
        a.stop("T", &m.id).await.unwrap();
        for purpose in [Purpose::Command, Purpose::Prepare] {
            let r = a.start("T", &Start { purpose, ..ask() }).await;
            assert!(matches!(r, Err(Fault::Unavailable(_))));
        }
    }
}
