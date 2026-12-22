//! The two tokens of local runs, both HS256 JWTs signed with the
//! deployment's secret, each with its own audience so neither is ever
//! taken for the other or for a session or MCP token:
//!
//! - **The runner's access token** (`coderhelm-runner`, 15 minutes): the
//!   machine's grant for the runner routes only (poll, claim, report,
//!   upload, finish). Bound to the person, the team and the device; every
//!   call also reads the device record (removed machines stop at once) and
//!   the member record (removed people stop at once).
//! - **The run token** (`coderhelm-run`): one run, one round, one epoch, one
//!   repository, one device, a list of tools, for CoderHelm's MCP server
//!   only. It expires with the lease, and every call checks the lease's
//!   epoch is still the token's, so finishing, losing the lease, a removal
//!   or a revoke ends it at once.

use hmac::{Hmac, Mac};
use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const RUNNER_AUDIENCE: &str = "coderhelm-runner";
pub const RUN_AUDIENCE: &str = "coderhelm-run";
/// Refresh tokens start with this, so the secret scan knows them.
pub const REFRESH_PREFIX: &str = "chr_";
/// Device codes start with this.
pub const DEVICE_CODE_PREFIX: &str = "chc_";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerClaims {
    /// The person.
    pub sub: String,
    pub team_id: String,
    pub device: String,
    pub scope: String,
    /// The refresh token it was given out with (`signin::mark`); empty from
    /// a server that didn't say.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub refresh: String,
    pub aud: String,
    pub iat: u64,
    pub exp: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunClaims {
    pub sub: String,
    pub team_id: String,
    pub device: String,
    pub run: String,
    pub round: u32,
    pub epoch: u64,
    /// `owner/name`, lowercase.
    pub repo: String,
    pub ticket: String,
    pub tools: Vec<String>,
    /// Knowledge bases the team's policy lets runs search.
    #[serde(default)]
    pub bases: Vec<String>,
    /// Other repositories the run may read code and memories in: those the
    /// plan's change reaches (`runner_api::brain::Brain::repos`), each read
    /// only while the person can read it on GitHub at the call.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repos: Vec<String>,
    /// Team data sources (ids) this run may look up through the server,
    /// fixed at claim time from the team's data block, the repository and
    /// the person's role; every call checks them again.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub live_sources: Vec<String>,
    /// Infra tools this run may call (read only): the infra inventory and
    /// findings, and the reads of the team's connected AWS accounts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub infra: Vec<String>,
    /// The team's monitoring and docs connections' read tools this run may
    /// call (New Relic, Confluence), fixed at claim time from what the team
    /// connected for the repository.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connectors: Vec<String>,
    /// Team connections (MCP server ids) this run may call read tools of.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub team_tools: Vec<String>,
    pub aud: String,
    pub iat: u64,
    pub exp: u64,
}

fn sign<T: Serialize>(c: &T, secret: &str) -> String {
    encode(
        &Header::default(),
        c,
        &EncodingKey::from_secret(secret.as_bytes()),
    )
    .expect("HS256 signing does not fail")
}

fn read<T: for<'de> Deserialize<'de> + Expiring>(
    token: &str,
    aud: &str,
    secret: &str,
    now: u64,
) -> Option<T> {
    let mut v = Validation::default();
    v.set_audience(&[aud]);
    v.validate_exp = false;
    let c = decode::<T>(token, &DecodingKey::from_secret(secret.as_bytes()), &v)
        .ok()?
        .claims;
    (c.exp() > now).then_some(c)
}

trait Expiring {
    fn exp(&self) -> u64;
}
impl Expiring for RunnerClaims {
    fn exp(&self) -> u64 {
        self.exp
    }
}
impl Expiring for RunClaims {
    fn exp(&self) -> u64 {
        self.exp
    }
}

pub fn issue_runner(
    person: &str,
    team: &str,
    device: &str,
    refresh_hash: &str,
    secret: &str,
    now: u64,
) -> String {
    sign(
        &RunnerClaims {
            sub: person.to_string(),
            team_id: team.to_string(),
            device: device.to_string(),
            scope: runner_api::SCOPE.to_string(),
            refresh: super::signin::mark(refresh_hash),
            aud: RUNNER_AUDIENCE.to_string(),
            iat: now,
            exp: now + runner_api::enrol::ACCESS_SECS,
        },
        secret,
    )
}

pub fn read_runner(token: &str, secret: &str, now: u64) -> Option<RunnerClaims> {
    read::<RunnerClaims>(token, RUNNER_AUDIENCE, secret, now)
        .filter(|c| c.scope == runner_api::SCOPE)
}

/// What the team's data block gives one run, fixed at claim time.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DataClaims {
    pub live_sources: Vec<String>,
    pub infra: Vec<String>,
    pub connectors: Vec<String>,
    pub team_tools: Vec<String>,
}

impl DataClaims {
    /// The opt-in tools these claims add to the run's tools.
    pub fn tools(&self) -> Vec<&'static str> {
        let mut out: Vec<&'static str> = Vec::new();
        if !self.live_sources.is_empty() {
            out.extend_from_slice(runner_api::data::TEAM_DATA_TOOLS);
        }
        for t in runner_api::data::INFRA_TOOLS {
            if self.infra.iter().any(|x| x == t) {
                out.push(t);
            }
        }
        for t in runner_api::data::CONNECTOR_TOOLS {
            if self.connectors.iter().any(|x| x == t) {
                out.push(t);
            }
        }
        if !self.team_tools.is_empty() {
            out.push(runner_api::data::TEAM_TOOL);
        }
        out
    }
}

/// A run token that expires with the lease (`lease_until`), with no
/// `repos` claim (tests; the claim issues [`issue_run_with_repos`]).
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub fn issue_run(
    person: &str,
    team: &str,
    device: &str,
    run: &str,
    round: u32,
    epoch: u64,
    repo: &str,
    ticket: &str,
    bases: &[String],
    data: &DataClaims,
    lease_until: i64,
    secret: &str,
    now: u64,
) -> String {
    issue_run_with_repos(
        person,
        team,
        device,
        run,
        round,
        epoch,
        repo,
        ticket,
        bases,
        data,
        &[],
        lease_until,
        secret,
        now,
    )
}

/// [`issue_run`] with the `repos` claim: other repositories the run may
/// read (lowercase, without the run's own).
#[allow(clippy::too_many_arguments)]
pub fn issue_run_with_repos(
    person: &str,
    team: &str,
    device: &str,
    run: &str,
    round: u32,
    epoch: u64,
    repo: &str,
    ticket: &str,
    bases: &[String],
    data: &DataClaims,
    repos: &[String],
    lease_until: i64,
    secret: &str,
    now: u64,
) -> String {
    sign(
        &RunClaims {
            sub: person.to_string(),
            team_id: team.to_string(),
            device: device.to_string(),
            run: run.to_string(),
            round,
            epoch,
            repo: repo.to_ascii_lowercase(),
            ticket: ticket.to_string(),
            tools: runner_api::run::RUN_TOOLS
                .iter()
                .chain(data.tools().iter())
                .map(|t| t.to_string())
                .collect(),
            bases: bases.to_vec(),
            repos: repos
                .iter()
                .map(|r| r.to_ascii_lowercase())
                .filter(|r| !r.eq_ignore_ascii_case(repo))
                .take(runner_api::brain::REPOS_MAX)
                .collect(),
            live_sources: data.live_sources.clone(),
            infra: data.infra.clone(),
            connectors: data.connectors.clone(),
            team_tools: data.team_tools.clone(),
            aud: RUN_AUDIENCE.to_string(),
            iat: now,
            exp: lease_until.max(0) as u64,
        },
        secret,
    )
}

pub fn read_run(token: &str, secret: &str, now: u64) -> Option<RunClaims> {
    read::<RunClaims>(token, RUN_AUDIENCE, secret, now)
}

/// sha256 hex of a secret, as stored.
pub fn hash(secret: &str) -> String {
    hex::encode(Sha256::digest(secret.as_bytes()))
}

/// A new random secret with a prefix (32 bytes, base64url).
pub fn secret(prefix: &str) -> String {
    use base64::Engine;
    use rand::RngCore;
    let mut b = [0u8; 32];
    rand::rng().fill_bytes(&mut b);
    format!(
        "{prefix}{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b)
    )
}

fn refresh_signature(device: &str, body: &str, key: &str) -> Option<Hmac<Sha256>> {
    let mut m = Hmac::<Sha256>::new_from_slice(key.as_bytes()).ok()?;
    m.update(format!("coderhelm-runner-refresh\n{device}\n{body}").as_bytes());
    Some(m)
}

/// A new refresh token for one machine: random, with a signature that says
/// CoderHelm gave it to this machine. What makes it good is still only its
/// hash on the machine's record.
pub fn refresh_for(device: &str, key: &str) -> String {
    use base64::Engine;
    let body = secret(REFRESH_PREFIX);
    let sig = refresh_signature(device, &body, key)
        .map(|m| m.finalize().into_bytes())
        .unwrap_or_default();
    format!(
        "{body}.{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sig)
    )
}

/// Whether CoderHelm gave this refresh token to this machine, ever. False
/// for one from before tokens were signed.
pub fn given_to(token: &str, device: &str, key: &str) -> bool {
    use base64::Engine;
    let Some((body, sig)) = token.split_once('.') else {
        return false;
    };
    let Ok(sig) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(sig) else {
        return false;
    };
    refresh_signature(device, body, key).is_some_and(|m| m.verify_slice(&sig).is_ok())
}

/// Four digits for the consent page and the terminal to show.
pub fn match_code() -> String {
    use rand::Rng;
    format!("{:04}", rand::rng().random_range(0..10_000))
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: &str = "test-secret-at-least-thirty-two-bytes!";
    const NOW: u64 = 1_800_000_000;

    #[test]
    fn each_token_is_only_itself() {
        let r = issue_runner("USER#p", "TEAM#l", "dev1", "", S, NOW);
        assert_eq!(read_runner(&r, S, NOW + 10).unwrap().device, "dev1");
        assert!(read_run(&r, S, NOW).is_none());
        assert!(read_runner(&r, S, NOW + runner_api::enrol::ACCESS_SECS).is_none());
        assert!(read_runner(&r, "another-secret-at-least-thirty-two!", NOW).is_none());
        let t = issue_run(
            "USER#p",
            "TEAM#l",
            "dev1",
            "RUN1",
            2,
            7,
            "Larkspur/Checkout",
            "SHOP-412",
            &[],
            &DataClaims::default(),
            (NOW + 180) as i64,
            S,
            NOW,
        );
        let c = read_run(&t, S, NOW + 1).unwrap();
        assert_eq!(
            (c.round, c.epoch, c.repo.as_str()),
            (2, 7, "larkspur/checkout")
        );
        assert!(c.tools.iter().any(|t| t == "report_step"));
        assert!(!c.tools.iter().any(|t| t == "start_run"));
        assert!(read_runner(&t, S, NOW).is_none());
        // It dies with the lease.
        assert!(read_run(&t, S, NOW + 180).is_none());
        // A session or MCP token is neither.
        let grant = super::super::mcp::run_grant(&c, "priya@larkspur.example", &Default::default());
        let mcp = crate::mcp_oauth::issue_access(
            &grant,
            &Default::default(),
            "https://api.example.org",
            S,
            NOW,
        )
        .unwrap();
        assert!(read_run(&mcp, S, NOW).is_none());
        assert!(read_runner(&mcp, S, NOW).is_none());
    }

    #[test]
    fn a_refresh_token_is_provably_one_machines() {
        let t = refresh_for("dev1", S);
        assert!(t.starts_with(REFRESH_PREFIX));
        assert!(given_to(&t, "dev1", S));
        assert!(!given_to(&t, "dev2", S), "another machine's");
        assert!(!given_to(&t, "dev1", "another-secret-at-least-thirty-two!"));
        let (body, sig) = t.split_once('.').unwrap();
        // Numbered, so a failure names the case and never prints a token.
        for (case, bad) in [
            body.to_string(),
            format!("{body}."),
            format!("{body}x.{sig}"),
            format!("{body}.{}", &sig[1..]),
            secret(REFRESH_PREFIX),
            String::new(),
            ".".into(),
        ]
        .into_iter()
        .enumerate()
        {
            assert!(!given_to(&bad, "dev1", S), "case {case}");
        }
    }

    #[test]
    fn secrets_and_codes() {
        let a = secret(REFRESH_PREFIX);
        assert!(a.starts_with("chr_") && a.len() > 40);
        assert_ne!(a, secret(REFRESH_PREFIX));
        assert_eq!(match_code().len(), 4);
        assert_eq!(hash("x").len(), 64);
    }
}
