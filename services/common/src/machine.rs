//! A cloud machine: an isolated virtual machine started from a repository's
//! prepared environment at one commit. One interface for its three users:
//!
//! - a command (a check, a generator, a script, a recording) gets a machine
//!   of its own that nothing can connect to and that ends with the command
//!   ([`Purpose::Command`]);
//! - trying or building an environment does the same ([`Purpose::Prepare`]);
//! - a person who takes over a run gets one that stays up, can be paused, and
//!   answers on chosen ports to a short-lived token ([`Purpose::Held`]).
//!
//! Every call names the team, and a machine another team started is
//! [`Fault::NotFound`]: the caller never learns that it exists. The team
//! always comes from the run or the signed-in person, never from a request's
//! body.
//!
//! Nothing inside a machine is trusted. The team's code runs as root there,
//! so whatever a machine says (its output, its state files, what a program
//! in it reports) is data. A machine holds no AWS role.

use std::collections::HashMap;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

pub mod aws;

/// Where the repository is unpacked in a machine: a git repository whose
/// one commit is the source as it was, so a change is `git diff HEAD`.
pub const REPO_DIR: &str = "/workspace/repo";
/// The port the machine's own start, pause and stop calls arrive on. No
/// token this module hands out ever opens it.
pub const HOOK_PORT: u16 = 7680;
/// The port the live view's program listens on in a held machine.
pub const LIVE_PORT: u16 = 7681;
/// The longest a machine may live, paused time included.
pub const MAX_LIFE_SECS: u32 = 8 * 60 * 60;
/// The longest a connection token lasts.
pub const MAX_TOKEN_MINUTES: u32 = 30;

/// What a machine is for; it decides whether anything can connect to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Purpose {
    /// Runs one command and ends. No inbound connection.
    Command,
    /// Builds or tries an environment. No inbound connection.
    Prepare,
    /// Held by a person. Inbound connections with a token, and can pause.
    Held,
}

impl Purpose {
    /// Whether a machine started for this can be connected to.
    pub fn reachable(self) -> bool {
        matches!(self, Purpose::Held)
    }
}

/// How big a machine is. The numbers are what it always has; it may use up
/// to four times as much while it is busy.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Size {
    /// 1 processor and 2 GB (4 and 8 GB busy), 32 GB of disk.
    Small,
    /// 2 processors and 4 GB (8 and 16 GB busy), 64 GB of disk.
    #[default]
    Medium,
    /// 4 processors and 8 GB (16 and 32 GB busy), 128 GB of disk.
    Large,
}

impl Size {
    pub const ALL: [Size; 3] = [Size::Small, Size::Medium, Size::Large];

    pub fn as_str(self) -> &'static str {
        match self {
            Size::Small => "small",
            Size::Medium => "medium",
            Size::Large => "large",
        }
    }

    pub fn parse(s: &str) -> Option<Size> {
        Size::ALL.into_iter().find(|x| x.as_str() == s.trim())
    }

    /// The memory it always has, in MB.
    pub fn memory_mb(self) -> i32 {
        match self {
            Size::Small => 2048,
            Size::Medium => 4096,
            Size::Large => 8192,
        }
    }
}

/// What to start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Start {
    /// `owner/name`.
    pub repo: String,
    /// The commit the source is at (the caller put its tarball in the
    /// sandbox bucket under [`Start::source_key`]).
    pub commit: String,
    pub source_key: String,
    pub purpose: Purpose,
    pub size: Size,
    /// Seconds until it is ended whatever it does, at most [`MAX_LIFE_SECS`].
    pub life_secs: u32,
    /// The hosts the team's network limit allows its tools, or `None` when
    /// the team has no limit.
    pub network: Option<Vec<String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Starting,
    Running,
    Pausing,
    Paused,
    Stopping,
    Stopped,
}

/// A started machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Machine {
    pub id: String,
    pub repo: String,
    pub commit: String,
    pub purpose: Purpose,
    pub state: State,
    /// Its host name, without a scheme. Empty when nothing can connect to it.
    pub endpoint: String,
    /// When it ends whatever it does (Unix seconds).
    pub ends_at: i64,
}

/// A token for one machine and the ports it names. Never logged: its Debug
/// says so instead of showing it.
#[derive(Clone, PartialEq, Eq)]
pub struct Token {
    pub value: String,
    pub expires_at: i64,
}

impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Token")
            .field("value", &"(hidden)")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Why a call gave nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fault {
    /// No such machine for this team.
    NotFound,
    /// The request can't be right (a port no token may open, no life).
    Refused(String),
    /// This install can't run machines: switched off, a region without them,
    /// or an account that doesn't allow them. The command runs in the build
    /// sandbox instead, and a takeover isn't offered.
    Unavailable(String),
    /// Too many at once or too many calls: worth another try.
    Busy(String),
    Other(String),
}

impl std::fmt::Display for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Fault::NotFound => write!(f, "there is no such machine"),
            Fault::Refused(m) | Fault::Unavailable(m) | Fault::Busy(m) | Fault::Other(m) => {
                write!(f, "{m}")
            }
        }
    }
}

impl std::error::Error for Fault {}

/// Starts and looks after machines. `team` is always the caller's own, read
/// from the run or the session.
#[async_trait::async_trait]
pub trait Machines: Send + Sync {
    async fn start(&self, team: &str, ask: &Start) -> Result<Machine, Fault>;
    async fn state(&self, team: &str, id: &str) -> Result<Machine, Fault>;
    /// A token for `ports` of a held machine, checked by [`check_ports`].
    async fn token(
        &self,
        team: &str,
        id: &str,
        ports: &[u16],
        minutes: u32,
    ) -> Result<Token, Fault>;
    async fn pause(&self, team: &str, id: &str) -> Result<(), Fault>;
    async fn resume(&self, team: &str, id: &str) -> Result<(), Fault>;
    /// Ends it. Ending one that already ended is fine.
    async fn stop(&self, team: &str, id: &str) -> Result<(), Fault>;
}

/// Checks a start before anything is made.
pub fn check_start(team: &str, ask: &Start) -> Result<(), Fault> {
    let refuse = |m: &str| Err(Fault::Refused(m.to_string()));
    if team.trim().is_empty() {
        return refuse("a machine needs a team");
    }
    if !ask.repo.contains('/') || ask.commit.trim().is_empty() || ask.source_key.is_empty() {
        return refuse("a machine needs a repository, a commit and its source");
    }
    if ask.life_secs == 0 || ask.life_secs > MAX_LIFE_SECS {
        return refuse("a machine lives between a second and 8 hours");
    }
    Ok(())
}

/// Checks the ports and life of a token: only a held machine is reachable,
/// and the port its own start and stop calls use is never opened.
pub fn check_ports(purpose: Purpose, ports: &[u16], minutes: u32) -> Result<(), Fault> {
    let refuse = |m: &str| Err(Fault::Refused(m.to_string()));
    if !purpose.reachable() {
        return refuse("nothing can connect to this machine");
    }
    if ports.is_empty() || ports.contains(&0) {
        return refuse("a token names its ports");
    }
    if ports.contains(&HOOK_PORT) {
        return refuse("that port is the machine's own");
    }
    if minutes == 0 || minutes > MAX_TOKEN_MINUTES {
        return refuse("a token lasts between 1 and 30 minutes");
    }
    Ok(())
}

/// Machines that exist only in memory, for tests and for a stack run on a
/// laptop: every rule above holds, and a held machine's endpoint is the
/// address given to [`InMemory::at`].
#[derive(Default)]
pub struct InMemory {
    endpoint: String,
    kept: Mutex<HashMap<String, (String, Machine)>>,
}

impl InMemory {
    /// Held machines answer at `endpoint` (`127.0.0.1:7681`).
    pub fn at(endpoint: &str) -> Self {
        InMemory {
            endpoint: endpoint.to_string(),
            kept: Mutex::default(),
        }
    }

    fn with<T>(
        &self,
        team: &str,
        id: &str,
        f: impl FnOnce(&mut Machine) -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let mut kept = self.kept.lock().unwrap_or_else(|e| e.into_inner());
        match kept.get_mut(id) {
            Some((owner, m)) if owner == team => {
                if m.ends_at <= chrono::Utc::now().timestamp() {
                    m.state = State::Stopped;
                }
                f(m)
            }
            _ => Err(Fault::NotFound),
        }
    }

    fn turn(&self, team: &str, id: &str, from: State, to: State) -> Result<(), Fault> {
        self.with(team, id, |m| {
            if !m.purpose.reachable() {
                return Err(Fault::Refused("only a held machine pauses".into()));
            }
            if m.state == to {
                return Ok(());
            }
            if m.state != from {
                return Err(Fault::Refused("the machine has ended".into()));
            }
            m.state = to;
            Ok(())
        })
    }
}

#[async_trait::async_trait]
impl Machines for InMemory {
    async fn start(&self, team: &str, ask: &Start) -> Result<Machine, Fault> {
        check_start(team, ask)?;
        let mut kept = self.kept.lock().unwrap_or_else(|e| e.into_inner());
        let m = Machine {
            id: format!("local-{}", kept.len() + 1),
            repo: ask.repo.clone(),
            commit: ask.commit.clone(),
            purpose: ask.purpose,
            state: State::Running,
            endpoint: if ask.purpose.reachable() {
                self.endpoint.clone()
            } else {
                String::new()
            },
            ends_at: chrono::Utc::now().timestamp() + i64::from(ask.life_secs),
        };
        kept.insert(m.id.clone(), (team.to_string(), m.clone()));
        Ok(m)
    }

    async fn state(&self, team: &str, id: &str) -> Result<Machine, Fault> {
        self.with(team, id, |m| Ok(m.clone()))
    }

    async fn token(
        &self,
        team: &str,
        id: &str,
        ports: &[u16],
        minutes: u32,
    ) -> Result<Token, Fault> {
        self.with(team, id, |m| {
            check_ports(m.purpose, ports, minutes)?;
            if m.state == State::Stopped {
                return Err(Fault::Refused("the machine has ended".into()));
            }
            Ok(Token {
                value: format!("local-token-{}", m.id),
                expires_at: chrono::Utc::now().timestamp() + i64::from(minutes) * 60,
            })
        })
    }

    async fn pause(&self, team: &str, id: &str) -> Result<(), Fault> {
        self.turn(team, id, State::Running, State::Paused)
    }

    async fn resume(&self, team: &str, id: &str) -> Result<(), Fault> {
        self.turn(team, id, State::Paused, State::Running)
    }

    async fn stop(&self, team: &str, id: &str) -> Result<(), Fault> {
        self.with(team, id, |m| {
            m.state = State::Stopped;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ask(purpose: Purpose) -> Start {
        Start {
            repo: "fernway/shop".into(),
            commit: "abc123".into(),
            source_key: "sandbox/run/src-abc123.tgz".into(),
            purpose,
            size: Size::Medium,
            life_secs: 600,
            network: None,
        }
    }

    #[tokio::test]
    async fn another_teams_machine_does_not_exist() {
        let all = InMemory::at("127.0.0.1:7681");
        let m = all.start("TEAM#a", &ask(Purpose::Held)).await.unwrap();
        let other = "TEAM#b";
        assert_eq!(all.state(other, &m.id).await, Err(Fault::NotFound));
        assert_eq!(
            all.token(other, &m.id, &[LIVE_PORT], 5).await,
            Err(Fault::NotFound)
        );
        assert_eq!(all.pause(other, &m.id).await, Err(Fault::NotFound));
        assert_eq!(all.resume(other, &m.id).await, Err(Fault::NotFound));
        assert_eq!(all.stop(other, &m.id).await, Err(Fault::NotFound));
        assert_eq!(
            all.state("TEAM#a", &m.id).await.unwrap().state,
            State::Running
        );
    }

    #[tokio::test]
    async fn only_a_held_machine_is_reachable_and_never_on_its_own_port() {
        let all = InMemory::at("127.0.0.1:7681");
        for p in [Purpose::Command, Purpose::Prepare] {
            let m = all.start("TEAM#a", &ask(p)).await.unwrap();
            assert!(m.endpoint.is_empty());
            assert!(all.token("TEAM#a", &m.id, &[LIVE_PORT], 5).await.is_err());
            assert!(all.pause("TEAM#a", &m.id).await.is_err());
        }
        let m = all.start("TEAM#a", &ask(Purpose::Held)).await.unwrap();
        assert_eq!(m.endpoint, "127.0.0.1:7681");
        let t = all.token("TEAM#a", &m.id, &[LIVE_PORT], 5).await.unwrap();
        assert!(!format!("{t:?}").contains(&t.value), "a token isn't logged");
        for ports in [&[HOOK_PORT][..], &[LIVE_PORT, HOOK_PORT], &[], &[0]] {
            assert!(all.token("TEAM#a", &m.id, ports, 5).await.is_err());
        }
        assert!(all.token("TEAM#a", &m.id, &[3000], 31).await.is_err());
    }

    #[tokio::test]
    async fn a_machine_pauses_comes_back_and_ends_once() {
        let all = InMemory::at("h");
        let m = all.start("T", &ask(Purpose::Held)).await.unwrap();
        all.pause("T", &m.id).await.unwrap();
        assert_eq!(all.state("T", &m.id).await.unwrap().state, State::Paused);
        all.resume("T", &m.id).await.unwrap();
        all.stop("T", &m.id).await.unwrap();
        all.stop("T", &m.id).await.unwrap();
        assert!(all.resume("T", &m.id).await.is_err());
        assert!(all.token("T", &m.id, &[LIVE_PORT], 5).await.is_err());
    }

    #[test]
    fn a_start_names_its_team_source_and_a_life_within_the_limit() {
        assert!(check_start("T", &ask(Purpose::Held)).is_ok());
        assert!(check_start("", &ask(Purpose::Held)).is_err());
        for life_secs in [0, MAX_LIFE_SECS + 1] {
            let a = Start {
                life_secs,
                ..ask(Purpose::Held)
            };
            assert!(check_start("T", &a).is_err());
        }
        let a = Start {
            source_key: String::new(),
            ..ask(Purpose::Command)
        };
        assert!(check_start("T", &a).is_err());
    }

    #[test]
    fn sizes_read_back_as_they_are_written() {
        for s in Size::ALL {
            assert_eq!(Size::parse(s.as_str()), Some(s));
        }
        assert_eq!(Size::parse("huge"), None);
    }
}
