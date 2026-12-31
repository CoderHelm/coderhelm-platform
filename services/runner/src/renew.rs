//! The access token every CoderHelm command on this machine shares, and its
//! renewal, which a command that is killed doesn't leave half done.
//!
//! A program that follows runs starts a command every few seconds. Each of
//! them takes the token the keystore has, beside the refresh token and kept
//! the same way, until shortly before it runs out.
//!
//! A refresh token works once. So the one renewal runs in a process of its
//! own ([`COMMAND`]), which nothing that ends the command reaches, and what
//! CoderHelm answered is saved whether somebody still waits for it or not.
//! It gets the refused token on its standard input and hands back the new
//! one through a pipe: neither is ever on a command line or in a log.

use std::io::{IsTerminal, Read, Write};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::time::Duration;

use runner_api::enrol::Tokens;
use runner_api::poll::WipeReason;
use runner_api::ErrorBody;
use serde::{Deserialize, Serialize};

use crate::api::{Api, ApiError};
use crate::{home, keystore};

/// The hidden command that renews.
pub const COMMAND: &str = "__renew";

/// The first line it says: this program knows the command.
const HERE: &str = "renewing";

/// The program that renews; none in a test that isn't about it.
static PROGRAM: OnceLock<PathBuf> = OnceLock::new();

/// Renews in a process of its own from here on.
pub fn apart() {
    if let Ok(p) = std::env::current_exe() {
        let _ = PROGRAM.set(p);
    }
}

/// An access token and when it is no good any more, a Unix time.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Access {
    pub token: String,
    pub until: i64,
}

/// Without the token, which belongs in no log.
impl std::fmt::Debug for Access {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Access until {}", self.until)
    }
}

impl Access {
    pub fn of(t: &Tokens) -> Access {
        let secs = t.expires_in.saturating_sub(30).max(30);
        Access {
            token: t.access_token.clone(),
            until: chrono::Utc::now().timestamp() + i64::try_from(secs).unwrap_or(30),
        }
    }

    /// Whether it can be used, after `stale` was refused.
    pub fn good(&self, stale: Option<&str>) -> bool {
        self.until > chrono::Utc::now().timestamp() && Some(self.token.as_str()) != stale
    }

    /// Saves it for this machine's other commands. Without it they renew
    /// for themselves, so a store that refuses it stops nothing.
    pub fn keep(&self, device: &str, server: &str) {
        let line = format!("{} {device} {server} {}", self.until, self.token);
        if keystore::set(keystore::ACCESS, &line).is_err() {
            keystore::delete(keystore::ACCESS);
        }
    }

    /// The saved one, if it is `device`'s at `server` and the store says so
    /// within `limit`.
    pub fn kept(device: &str, server: &str, limit: Duration) -> Option<Access> {
        let line = keystore::try_get_within(keystore::ACCESS, limit).ok()??;
        let parts: Vec<&str> = line.split(' ').collect();
        let [until, d, s, token] = parts[..] else {
            return None;
        };
        let until = until.parse().ok()?;
        (d == device && s == server).then(|| Access {
            token: token.into(),
            until,
        })
    }
}

/// How a renewal went, for who waits for it.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Went {
    Token(Access),
    Refused { status: u16, body: ErrorBody },
    Bad(u16),
    Net(String),
    Wipe(WipeReason),
    NotEnrolled,
}

impl Went {
    fn of(r: Result<Access, ApiError>) -> Went {
        match r {
            Ok(a) => Went::Token(a),
            Err(ApiError::Refused { status, body }) => Went::Refused { status, body },
            Err(ApiError::Bad(status)) => Went::Bad(status),
            Err(ApiError::Net(why)) => Went::Net(why),
            Err(ApiError::Wipe(why)) => Went::Wipe(why),
            Err(ApiError::NotEnrolled) => Went::NotEnrolled,
            Err(e) => Went::Net(e.code()),
        }
    }

    fn result(self) -> Result<Access, ApiError> {
        match self {
            Went::Token(a) => Ok(a),
            Went::Refused { status, body } => Err(ApiError::Refused { status, body }),
            Went::Bad(status) => Err(ApiError::Bad(status)),
            Went::Net(why) => Err(ApiError::Net(why)),
            Went::Wipe(why) => Err(ApiError::Wipe(why)),
            Went::NotEnrolled => Err(ApiError::NotEnrolled),
        }
    }
}

/// Renews in a process of its own and waits for it. `None` when it can't be
/// done there: nothing was sent.
pub(crate) fn ask(device: &str, stale: Option<&str>) -> Option<Result<Access, ApiError>> {
    let mut c = Command::new(PROGRAM.get()?);
    c.args([COMMAND, device])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    // A session of its own: Ctrl-C, a closed terminal and a caller that ends
    // its whole process group don't reach it.
    // SAFETY: setsid is async signal safe and touches no memory of ours.
    unsafe {
        c.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    let mut child = c.spawn().ok()?;
    if let Some(mut to) = child.stdin.take() {
        let _ = to.write_all(stale.unwrap_or_default().as_bytes());
    }
    let mut said = String::new();
    if let Some(mut from) = child.stdout.take() {
        let _ = from.read_to_string(&mut said);
    }
    let _ = child.wait();
    let mut lines = said.lines();
    // Replaced by a CoderHelm that doesn't know the command.
    if lines.next() != Some(HERE) {
        return None;
    }
    let went = lines.next().and_then(|l| serde_json::from_str(l).ok());
    let went = went.unwrap_or(Went::Net("the sign-in wasn't renewed".into()));
    Some(went.result())
}

/// `coderhelm __renew <device>`: what [`ask`] starts.
pub fn cmd(args: &[String]) -> i32 {
    let mut out = std::io::stdout();
    // Its answer is a secret for the command that started it.
    if out.is_terminal() {
        eprintln!("CoderHelm runs this by itself.");
        return 2;
    }
    let _ = writeln!(out, "{HERE}");
    let _ = out.flush();
    // SAFETY: getppid has no preconditions.
    let parent = || unsafe { libc::getppid() };
    let asked_by = parent();
    let mut stale = String::new();
    let _ = std::io::stdin().read_to_string(&mut stale);
    let stale = Some(stale.trim()).filter(|s| !s.is_empty());
    let device = args.first().map(String::as_str).unwrap_or_default();
    let went = match Api::new(&home::Config::load()) {
        // One nobody waits for any more ends before it sends anything.
        Ok(api) => api.renew(device, stale, &|| parent() == asked_by),
        Err(why) => Err(ApiError::Net(why)),
    };
    let code = i32::from(went.is_err());
    if let Ok(line) = serde_json::to_string(&Went::of(went)) {
        let _ = writeln!(out, "{line}");
    }
    code
}
