//! API Gateway's Lambda authorizer for the HTTP API (docs/self-host/security.md,
//! "Security Hub"): AWS Security Hub's APIGateway.8 asks every route to name
//! an authorization type, and this is the one the routes that need a
//! credential use.
//!
//! The gateway's own binary, started with [`MODE_ENV`] set: it reads only the
//! install's signing secret and its key records, never the rest of the
//! gateway's start-up. It answers API Gateway's REQUEST authorizer event
//! (payload 2.0, simple responses) with `{"isAuthorized": bool}`.
//!
//! What it checks is that a request carries a credential this install
//! issued: a session, stream, runner, run or MCP token whose signature
//! verifies with the install's signing secret, or an API key or knowledge
//! key whose hash is on record. Whether that credential is still good
//! (expiry, a revoked key, an ended session, single sign-on, the role's
//! access) stays with the gateway, which answers those with a 401 its
//! callers know how to act on (sign in again, refresh the token). So an
//! expired token with a good signature goes on to the gateway's 401, and a
//! forged, unsigned or unknown one is refused here.
//!
//! The routes and their rules are one table, `api-routes.json`, which
//! infra/lib/api-stack.ts builds the HTTP API's routes from.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use jsonwebtoken::{decode, Algorithm, DecodingKey, Validation};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::{api_keys, knowledge_keys};

/// Set on the authorizer function: this binary answers authorizer events.
pub const MODE_ENV: &str = "AUTHORIZER_MODE";

/// The session cookie the dashboard sends (middleware::auth).
const SESSION_COOKIE: &str = "__Host-coderhelm_session";

/// How long a key found on record is trusted without asking DynamoDB again
/// in one warm authorizer. The gateway checks the key in full on every
/// request, so this only spares the lookup, never a check.
const KEY_CACHE_TTL: Duration = Duration::from_secs(60);
const KEY_CACHE_MAX: usize = 4096;

const ROUTES_JSON: &str = include_str!("../api-routes.json");

/// How API Gateway authorizes a route (`auth` in api-routes.json).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Auth {
    /// A credential this install issued, or refused at API Gateway.
    Credential,
    /// As [`Auth::Credential`], but a request with no credential at all goes
    /// on to the gateway's own 401.
    CredentialOrNone,
    /// An MCP credential (an MCP or run token, a knowledge key or its token),
    /// or none at all: MCP clients learn how to sign in from the gateway's
    /// 401 and its `WWW-Authenticate` challenge.
    Mcp,
    /// The sender's signature header, present and well formed. The gateway
    /// checks the signature itself, over the body this authorizer never sees.
    Signature,
    /// A GitHub Actions OIDC token, checked by API Gateway's JWT authorizer
    /// (never this function).
    GithubOidc,
    /// No authorizer (the route's `why` says why).
    Public,
}

/// Whose signature header a webhook route checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Signature {
    /// `X-Hub-Signature-256: sha256=<64 hex>`.
    Github,
    /// `Stripe-Signature: t=<unix>,v1=<64 hex>[,v1=...]`.
    Stripe,
    /// `X-CoderHelm-Relay-Signature: t=<unix>,d=<delivery id>,v1=<64 hex>[,v2=<64 hex>]`.
    Relay,
    /// SNS signs the body, not a header: its `x-amz-sns-message-type` (one
    /// of SNS's three) and `x-amz-sns-topic-arn` (a topic's ARN) headers.
    Sns,
    /// A call that starts a person's automatic task (`common::webhooks::sign`):
    /// `webhook-id`, `webhook-timestamp` in seconds, and `webhook-signature`
    /// with a `v1,<base64 of 32 bytes>` entry.
    Task,
    /// `X-Slack-Signature: v0=<64 hex>` and its timestamp.
    Slack,
    /// `Authorization: Bearer <JWT>`, the Bot Framework's token for a team's
    /// bot in Microsoft Teams.
    BotFramework,
    /// `X-CoderHelm-Chat-Signature: t=<unix>,v1=<64 hex>`, from this
    /// install's own worker.
    Chat,
}

/// One route of the HTTP API.
#[derive(Debug, Clone, Deserialize)]
pub struct Route {
    pub path: String,
    pub methods: Vec<String>,
    pub auth: Auth,
    #[serde(default)]
    pub signature: Option<Signature>,
    /// The signature route's identity source: API Gateway itself answers 401
    /// when it is missing, without calling the authorizer. A route without one
    /// is refused here instead.
    // Read by infra/lib/api-routes.ts and the tests, not at run time.
    #[serde(default)]
    #[cfg_attr(not(test), allow(dead_code))]
    pub header: Option<String>,
    // Read by infra/lib/api-routes.ts and the tests, not at run time.
    #[serde(default)]
    #[cfg_attr(not(test), allow(dead_code))]
    pub only: Option<String>,
    // Read by infra/lib/api-routes.ts and the tests, not at run time.
    #[serde(default)]
    #[cfg_attr(not(test), allow(dead_code))]
    pub why: Option<String>,
}

#[derive(Deserialize)]
struct Table {
    routes: Vec<Route>,
}

/// Every route of the HTTP API (api-routes.json).
pub fn routes() -> &'static [Route] {
    static ROUTES: OnceLock<Vec<Route>> = OnceLock::new();
    ROUTES.get_or_init(|| {
        serde_json::from_str::<Table>(ROUTES_JSON)
            .expect("api-routes.json is valid (the tests parse it)")
            .routes
    })
}

/// The route an API Gateway route key (`"POST /mcp"`) names.
pub fn route_for(route_key: &str) -> Option<&'static Route> {
    let (method, path) = route_key.split_once(' ')?;
    routes()
        .iter()
        .find(|r| r.path == path && r.methods.iter().any(|m| m == method))
}

// ── The request ─────────────────────────────────────────────────────

/// What the authorizer reads of API Gateway's event.
#[derive(Debug, Default)]
pub struct Ask {
    pub route_key: String,
    /// Header names in lower case (API Gateway sends them so).
    pub headers: HashMap<String, String>,
    /// `name=value` pairs: payload 2.0 moves the Cookie header here.
    pub cookies: Vec<String>,
}

impl Ask {
    pub fn from_event(v: &Value) -> Ask {
        let headers = v
            .get("headers")
            .and_then(Value::as_object)
            .map(|h| {
                h.iter()
                    .filter_map(|(k, v)| Some((k.to_ascii_lowercase(), v.as_str()?.to_string())))
                    .collect()
            })
            .unwrap_or_default();
        let mut cookies: Vec<String> = v
            .get("cookies")
            .and_then(Value::as_array)
            .map(|c| {
                c.iter()
                    .filter_map(|c| c.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        // A Cookie header left in place (another payload shape) counts too.
        if let Some(h) = v
            .get("headers")
            .and_then(|h| h.get("cookie").or_else(|| h.get("Cookie")))
            .and_then(Value::as_str)
        {
            cookies.extend(h.split(';').map(|c| c.trim().to_string()));
        }
        Ask {
            route_key: v
                .get("routeKey")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            headers,
            cookies,
        }
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(name)
            .map(|v| v.trim())
            .filter(|v| !v.is_empty())
    }

    fn cookie(&self, name: &str) -> Option<&str> {
        self.cookies.iter().find_map(|c| {
            let (k, v) = c.split_once('=')?;
            (k.trim() == name)
                .then(|| v.trim())
                .filter(|v| !v.is_empty())
        })
    }

    fn bearer(&self) -> Option<&str> {
        let v = self.header("authorization")?;
        let (scheme, token) = v.split_once(' ')?;
        scheme
            .eq_ignore_ascii_case("bearer")
            .then(|| token.trim())
            .filter(|t| !t.is_empty())
    }
}

/// A credential a request carries, by kind.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Credential<'a> {
    /// A token this install signs (session, stream, runner, run, MCP, a
    /// knowledge key's token): HS256 with the install's signing secret.
    Signed(&'a str),
    ApiKey(&'a str),
    KnowledgeKey(&'a str),
}

fn kind(token: &str) -> Credential<'_> {
    if token.starts_with(knowledge_keys::TOKEN_PREFIX) {
        Credential::KnowledgeKey(token)
    } else if token.starts_with(api_keys::TOKEN_PREFIX) {
        Credential::ApiKey(token)
    } else {
        Credential::Signed(token)
    }
}

/// The credentials of a request to an API route: the session cookie, a
/// stream token, and the bearer token.
fn api_credentials(ask: &Ask) -> Vec<Credential<'_>> {
    let mut out = Vec::new();
    if let Some(t) = ask.cookie(SESSION_COOKIE) {
        out.push(Credential::Signed(t));
    }
    if let Some(t) = ask.header(crate::auth::jwt::STREAM_TOKEN_HEADER) {
        out.push(Credential::Signed(t));
    }
    if let Some(t) = ask.bearer() {
        out.push(kind(t));
    }
    out
}

/// The credentials of a request to `/mcp`: the bearer token, or a knowledge
/// key in `X-Api-Key` (mcp_server::credential).
fn mcp_credentials(ask: &Ask) -> Vec<Credential<'_>> {
    let mut out = Vec::new();
    if let Some(t) = ask.bearer() {
        out.push(kind(t));
    }
    if let Some(t) = ask
        .header("x-api-key")
        .filter(|t| t.starts_with(knowledge_keys::TOKEN_PREFIX))
    {
        out.push(Credential::KnowledgeKey(t));
    }
    out
}

// ── Signature headers ───────────────────────────────────────────────

fn hex64(v: &str) -> bool {
    v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit())
}

fn digits(v: &str) -> bool {
    !v.is_empty() && v.len() <= 12 && v.bytes().all(|b| b.is_ascii_digit())
}

/// 32 bytes in standard base64.
fn sha256_base64(v: &str) -> bool {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD
        .decode(v)
        .is_ok_and(|b| b.len() == 32)
}

/// `k=v` pairs of a signature header; `None` when one isn't a pair.
fn pairs(h: &str) -> Option<Vec<(&str, &str)>> {
    h.split(',')
        .map(|p| p.trim().split_once('=').map(|(k, v)| (k.trim(), v.trim())))
        .collect()
}

/// Is the signature header of `sig` present and well formed?
pub fn signature_well_formed(sig: Signature, ask: &Ask) -> bool {
    match sig {
        Signature::Github => ask
            .header("x-hub-signature-256")
            .and_then(|h| h.strip_prefix("sha256="))
            .is_some_and(hex64),
        Signature::Stripe => ask
            .header("stripe-signature")
            .and_then(pairs)
            .is_some_and(|p| {
                p.iter().any(|(k, v)| *k == "t" && digits(v))
                    && p.iter().any(|(k, v)| *k == "v1" && hex64(v))
            }),
        Signature::Relay => ask
            .header(common::hybrid::sign::RELAY_HEADER)
            .and_then(pairs)
            .is_some_and(|p| {
                p.iter().any(|(k, v)| *k == "t" && digits(v))
                    && p.iter().any(|(k, v)| *k == "d" && !v.is_empty())
                    && p.iter()
                        .any(|(k, v)| (*k == "v1" || *k == "v2") && hex64(v))
            }),
        Signature::Slack => {
            ask.header("x-slack-signature")
                .and_then(|h| h.strip_prefix("v0="))
                .is_some_and(hex64)
                && ask.header("x-slack-request-timestamp").is_some_and(digits)
        }
        Signature::BotFramework => ask.bearer().is_some_and(|t| {
            let parts: Vec<&str> = t.split('.').collect();
            parts.len() == 3
                && parts.iter().all(|p| {
                    !p.is_empty()
                        && p.bytes()
                            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                })
        }),
        Signature::Chat => ask
            .header(common::chat_apps::turn::SIGNATURE_HEADER)
            .and_then(pairs)
            .is_some_and(|p| {
                p.iter().any(|(k, v)| *k == "t" && digits(v))
                    && p.iter().any(|(k, v)| *k == "v1" && hex64(v))
            }),
        Signature::Sns => {
            let kind_ok = ask.header("x-amz-sns-message-type").is_some_and(|t| {
                matches!(
                    t,
                    "Notification" | "SubscriptionConfirmation" | "UnsubscribeConfirmation"
                )
            });
            let topic_ok = ask
                .header("x-amz-sns-topic-arn")
                .is_some_and(|a| a.starts_with("arn:") && a.split(':').count() == 6);
            kind_ok && topic_ok
        }
        Signature::Task => {
            use common::webhooks::sign;
            ask.header(sign::ID_HEADER).is_some_and(|v| !v.is_empty())
                && ask.header(sign::TIMESTAMP_HEADER).is_some_and(digits)
                && ask.header(sign::SIGNATURE_HEADER).is_some_and(|h| {
                    h.split_whitespace()
                        .filter_map(|e| e.strip_prefix("v1,"))
                        .any(sha256_base64)
                })
        }
    }
}

// ── Credentials ─────────────────────────────────────────────────────

/// Is `token` signed with the install's signing secret? Expiry and audience
/// are the gateway's to check: an expired token goes on to its 401.
pub fn signed_here(token: &str, secret: &str) -> bool {
    if secret.is_empty() {
        return false;
    }
    let mut v = Validation::new(Algorithm::HS256);
    v.validate_exp = false;
    v.validate_nbf = false;
    v.validate_aud = false;
    v.required_spec_claims = HashSet::new();
    decode::<Value>(token, &DecodingKey::from_secret(secret.as_bytes()), &v).is_ok()
}

/// Where the authorizer finds the hash kept for a key.
pub trait KeyRecords: Send + Sync {
    /// The kept hash of API key `id`, if there is one.
    fn api_key_hash(
        &self,
        id: &str,
    ) -> impl std::future::Future<Output = Result<Option<String>, String>> + Send;
    /// The kept hash of knowledge key `id`, if there is one.
    fn knowledge_key_hash(
        &self,
        id: &str,
    ) -> impl std::future::Future<Output = Result<Option<String>, String>> + Send;
}

/// The install's key records in DynamoDB (the settings table).
pub struct DynamoRecords {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub settings_table: String,
}

impl KeyRecords for DynamoRecords {
    async fn api_key_hash(&self, id: &str) -> Result<Option<String>, String> {
        use api_keys::KeyStore;
        let store = api_keys::DynamoKeys {
            dynamo: &self.dynamo,
            settings_table: &self.settings_table,
            users_table: "",
        };
        Ok(store.get(id).await?.map(|k| k.hash))
    }

    async fn knowledge_key_hash(&self, id: &str) -> Result<Option<String>, String> {
        use knowledge_keys::KeyStore;
        let store = knowledge_keys::DynamoKeys {
            dynamo: &self.dynamo,
            table: &self.settings_table,
        };
        Ok(store.get(id).await?.map(|k| k.hash))
    }
}

/// The authorizer: the install's signing secret, its key records, and the
/// keys it found on record lately.
pub struct Authorizer<K> {
    secret: String,
    keys: K,
    seen: Mutex<HashMap<[u8; 32], Instant>>,
}

/// Why a request was refused (logged, never answered: API Gateway's answer
/// is its own 403).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    UnknownRoute,
    NoCredential,
    NotIssuedHere,
    BadSignatureHeader,
    NotThisAuthorizer,
}

impl<K: KeyRecords> Authorizer<K> {
    pub fn new(secret: String, keys: K) -> Self {
        Self {
            secret,
            keys,
            seen: Mutex::new(HashMap::new()),
        }
    }

    /// Allowed, or why not.
    pub async fn decide(&self, ask: &Ask) -> Result<(), Refusal> {
        let route = route_for(&ask.route_key).ok_or(Refusal::UnknownRoute)?;
        match route.auth {
            Auth::Credential | Auth::CredentialOrNone => {
                let found = api_credentials(ask);
                if found.is_empty() {
                    return if route.auth == Auth::CredentialOrNone {
                        Ok(())
                    } else {
                        Err(Refusal::NoCredential)
                    };
                }
                self.any_issued_here(&found, false).await
            }
            Auth::Mcp => {
                let found = mcp_credentials(ask);
                if found.is_empty() {
                    return Ok(());
                }
                self.any_issued_here(&found, true).await
            }
            Auth::Signature => match route.signature {
                Some(sig) if signature_well_formed(sig, ask) => Ok(()),
                _ => Err(Refusal::BadSignatureHeader),
            },
            // Never routed here; refused if it ever is.
            Auth::GithubOidc | Auth::Public => Err(Refusal::NotThisAuthorizer),
        }
    }

    /// Is any of `found` a credential this install issued? On `/mcp`
    /// (`mcp`) an API key is not one: API keys never reach the MCP server.
    async fn any_issued_here(&self, found: &[Credential<'_>], mcp: bool) -> Result<(), Refusal> {
        for c in found {
            let ok = match c {
                Credential::Signed(t) => signed_here(t, &self.secret),
                Credential::ApiKey(t) if !mcp => self.on_record(t, false).await,
                Credential::KnowledgeKey(t) if mcp => self.on_record(t, true).await,
                _ => false,
            };
            if ok {
                return Ok(());
            }
        }
        Err(Refusal::NotIssuedHere)
    }

    /// Is the key's hash on record (seen within [`KEY_CACHE_TTL`], or read
    /// now)? A read that fails refuses: the gateway couldn't check it either.
    async fn on_record(&self, token: &str, knowledge: bool) -> bool {
        let id = if knowledge {
            knowledge_keys::token_id(token)
        } else {
            api_keys::token_id(token)
        };
        let Some(id) = id else { return false };
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let now = Instant::now();
        if let Ok(seen) = self.seen.lock() {
            if seen
                .get(&digest)
                .is_some_and(|at| now.duration_since(*at) < KEY_CACHE_TTL)
            {
                return true;
            }
        }
        let kept = if knowledge {
            self.keys.knowledge_key_hash(id).await
        } else {
            self.keys.api_key_hash(id).await
        };
        let ok = match kept {
            Ok(Some(hash)) => {
                if knowledge {
                    knowledge_keys::hash_matches(token, &hash)
                } else {
                    api_keys::hash_matches(token, &hash)
                }
            }
            Ok(None) => false,
            Err(e) => {
                tracing::error!(error = %e, "Authorizer: key record not read; refused");
                false
            }
        };
        if ok {
            if let Ok(mut seen) = self.seen.lock() {
                if seen.len() >= KEY_CACHE_MAX {
                    seen.retain(|_, at| now.duration_since(*at) < KEY_CACHE_TTL);
                    if seen.len() >= KEY_CACHE_MAX {
                        seen.clear();
                    }
                }
                seen.insert(digest, now);
            }
        }
        ok
    }

    /// API Gateway's answer for an authorizer event.
    pub async fn answer(&self, event: &Value) -> Value {
        let ask = Ask::from_event(event);
        match self.decide(&ask).await {
            Ok(()) => json!({ "isAuthorized": true }),
            Err(why) => {
                tracing::info!(route = %ask.route_key, refusal = ?why, "Authorizer refused a request");
                json!({ "isAuthorized": false })
            }
        }
    }
}

/// The authorizer function's main: the signing secret and a DynamoDB
/// client, then API Gateway's events.
pub async fn run() -> Result<(), lambda_runtime::Error> {
    use lambda_runtime::{service_fn, LambdaEvent};
    let aws = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
    let sm = aws_sdk_secretsmanager::Client::new(&aws);
    let secrets_name =
        std::env::var("SECRETS_NAME").unwrap_or_else(|_| "coderhelm/prod/secrets".to_string());
    let secrets = crate::models::Secrets::load(&sm, &secrets_name).await?;
    let settings_table = std::env::var("SETTINGS_TABLE_NAME")?;
    let authorizer = Arc::new(Authorizer::new(
        secrets.jwt_secret,
        DynamoRecords {
            dynamo: aws_sdk_dynamodb::Client::new(&aws),
            settings_table,
        },
    ));
    lambda_runtime::run(service_fn(move |e: LambdaEvent<Value>| {
        let a = authorizer.clone();
        async move { Ok::<Value, lambda_runtime::Error>(a.answer(&e.payload).await) }
    }))
    .await
}

#[cfg(test)]
mod tests;
