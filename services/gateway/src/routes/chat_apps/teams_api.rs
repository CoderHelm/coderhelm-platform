//! Microsoft Teams: checking that an activity came from the Bot Framework,
//! and the calls CoderHelm makes with the bot's own keys. A token, a secret
//! or a message's words are never logged.

use std::sync::Mutex;
use std::time::Duration;

use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use serde_json::{json, Value};

use super::slack_api::{Fail, InChannel};

const BOT_ISSUER: &str = "https://api.botframework.com";
const BOT_SCOPE: &str = "https://api.botframework.com/.default";
const GRAPH_SCOPE: &str = "https://graph.microsoft.com/.default";
/// Keys are read again at least this often.
const KEYS_FOR_SECS: i64 = 24 * 3600;
/// An unknown key reads them again, at most this often.
const KEYS_AGAIN_SECS: i64 = 300;

/// Where Microsoft is. A test gives one stand-in for all three.
#[derive(Debug, Clone)]
pub struct Hosts {
    pub login: String,
    pub graph: String,
    /// The Bot Framework's OpenID metadata.
    pub metadata: String,
    /// Plain http is fine for a service address (tests only).
    pub local: bool,
}

pub fn hosts(test: &str) -> Hosts {
    if test.is_empty() {
        return Hosts {
            login: "https://login.microsoftonline.com".into(),
            graph: "https://graph.microsoft.com".into(),
            metadata: "https://login.botframework.com/v1/.well-known/openidconfiguration".into(),
            local: false,
        };
    }
    Hosts {
        login: test.into(),
        graph: test.into(),
        metadata: format!("{test}/v1/.well-known/openidconfiguration"),
        local: true,
    }
}

// ── What Teams sends ────────────────────────────────────────────────────────

#[derive(Clone)]
struct Key {
    kid: String,
    n: String,
    e: String,
    endorsements: Vec<String>,
}

struct Keys {
    from: String,
    read_at: i64,
    keys: Vec<Key>,
}

static KEYS: Mutex<Option<Keys>> = Mutex::new(None);

fn kept(from: &str, kid: &str, now: i64) -> Result<Key, bool> {
    let k = KEYS.lock().unwrap_or_else(|e| e.into_inner());
    let Some(k) = k.as_ref().filter(|k| k.from == from) else {
        return Err(true);
    };
    let age = now - k.read_at;
    match k.keys.iter().find(|x| x.kid == kid) {
        Some(x) if age < KEYS_FOR_SECS => Ok(x.clone()),
        Some(_) => Err(true),
        None => Err(age >= KEYS_AGAIN_SECS),
    }
}

async fn read_keys(http: &reqwest::Client, metadata: &str) -> Result<Vec<Key>, String> {
    let get = |url: String| async move {
        let r = http
            .get(url)
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| e.without_url().to_string())?;
        r.json::<Value>()
            .await
            .map_err(|e| e.without_url().to_string())
    };
    let m = get(metadata.to_string()).await?;
    let uri = m["jwks_uri"].as_str().ok_or("no jwks_uri")?.to_string();
    let v = get(uri).await?;
    let st = |k: &Value, f: &str| k[f].as_str().unwrap_or("").to_string();
    Ok(v["keys"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|k| k["kty"].as_str() == Some("RSA"))
        .map(|k| Key {
            kid: st(k, "kid"),
            n: st(k, "n"),
            e: st(k, "e"),
            endorsements: k["endorsements"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|e| e.as_str().map(str::to_string))
                .collect(),
        })
        .collect())
}

async fn key(
    http: &reqwest::Client,
    metadata: &str,
    kid: &str,
    now: i64,
) -> Result<Option<Key>, String> {
    match kept(metadata, kid, now) {
        Ok(k) => return Ok(Some(k)),
        Err(false) => return Ok(None),
        Err(true) => {}
    }
    let keys = read_keys(http, metadata).await?;
    let found = keys.iter().find(|k| k.kid == kid).cloned();
    *KEYS.lock().unwrap_or_else(|e| e.into_inner()) = Some(Keys {
        from: metadata.to_string(),
        read_at: now,
        keys,
    });
    Ok(found)
}

/// A token the Bot Framework signed that hasn't ended. What it is for is
/// still to be compared ([`Proven::fits`]).
pub struct Proven {
    claims: Value,
    endorsements: Vec<String>,
}

/// Reads `bearer` when the Bot Framework signed it: signature, issuer and
/// times. `Err` when its keys couldn't be read, which may pass.
pub async fn proven(
    http: &reqwest::Client,
    h: &Hosts,
    bearer: &str,
) -> Result<Option<Proven>, String> {
    let Ok(head) = jsonwebtoken::decode_header(bearer) else {
        return Ok(None);
    };
    if head.alg != Algorithm::RS256 {
        return Ok(None);
    }
    let kid = head.kid.unwrap_or_default();
    let now = chrono::Utc::now().timestamp();
    let Some(k) = key(http, &h.metadata, &kid, now).await? else {
        return Ok(None);
    };
    let Ok(key) = DecodingKey::from_rsa_components(&k.n, &k.e) else {
        return Ok(None);
    };
    let mut v = Validation::new(Algorithm::RS256);
    v.set_issuer(&[BOT_ISSUER]);
    v.set_required_spec_claims(&["exp", "iss", "aud"]);
    // Which bot it is for is known once the activity is read.
    v.validate_aud = false;
    v.validate_nbf = true;
    v.leeway = 300;
    Ok(jsonwebtoken::decode::<Value>(bearer, &key, &v)
        .ok()
        .map(|t| Proven {
            claims: t.claims,
            endorsements: k.endorsements,
        }))
}

impl Proven {
    /// For `app`, from Teams, and for this activity's service address.
    pub fn fits(&self, app: &str, activity: &Value) -> bool {
        let ours = !app.is_empty()
            && self.claims["aud"]
                .as_str()
                .is_some_and(|a| a.eq_ignore_ascii_case(app));
        let channel = activity["channelId"].as_str().unwrap_or("");
        let teams = channel == "msteams" && self.endorsements.iter().any(|e| e == channel);
        let said = ["serviceurl", "serviceUrl"]
            .iter()
            .find_map(|k| self.claims[*k].as_str())
            .unwrap_or("");
        let here = activity["serviceUrl"].as_str().unwrap_or("");
        let same = said
            .trim_end_matches('/')
            .eq_ignore_ascii_case(here.trim_end_matches('/'));
        ours && teams && !here.is_empty() && same
    }
}

// ── The calls CoderHelm makes ───────────────────────────────────────────────

/// One team's bot.
pub struct Teams<'a> {
    pub http: &'a reqwest::Client,
    pub hosts: Hosts,
    pub app: String,
    pub tenant: String,
    pub secret: String,
    /// For the bot's own calls.
    pub token: String,
}

/// A person as the channel's roster has them now.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Member {
    pub name: String,
    /// Their Microsoft Entra object id.
    pub oid: String,
    /// A full member of this tenant: not a guest, not from another company.
    pub member: bool,
}

pub fn member_of(v: &Value, tenant: &str) -> Member {
    let st = |k: &str| v[k].as_str().unwrap_or("").trim().to_string();
    let oid = [st("aadObjectId"), st("objectId")]
        .into_iter()
        .find(|x| !x.is_empty())
        .unwrap_or_default()
        .to_lowercase();
    let name = [st("name"), st("givenName")]
        .into_iter()
        .find(|x| !x.is_empty())
        .unwrap_or_else(|| "Someone".into());
    Member {
        member: !oid.is_empty()
            && st("userRole").eq_ignore_ascii_case("user")
            && st("tenantId").eq_ignore_ascii_case(tenant),
        name,
        oid,
    }
}

/// `text` in a path.
fn enc(text: &str) -> String {
    urlencoding::encode(text).into_owned()
}

/// A token for the app itself in its own tenant.
pub async fn app_token(
    http: &reqwest::Client,
    h: &Hosts,
    tenant: &str,
    app: &str,
    secret: &str,
    scope: &str,
) -> Result<String, Fail> {
    let v = token_call(
        http,
        h,
        tenant,
        &[
            ("grant_type", "client_credentials"),
            ("client_id", app),
            ("client_secret", secret),
            ("scope", scope),
        ],
    )
    .await?;
    match v["access_token"].as_str() {
        Some(t) if !t.is_empty() => Ok(t.to_string()),
        _ => Err(Fail::Later("no_token".into())),
    }
}

/// The bot's token, which also proves the app, the tenant and the secret
/// belong together.
pub async fn bot_token(
    http: &reqwest::Client,
    h: &Hosts,
    tenant: &str,
    app: &str,
    secret: &str,
) -> Result<String, Fail> {
    app_token(http, h, tenant, app, secret, BOT_SCOPE).await
}

/// A person's sign-in: the code for the id token that says who they are.
pub async fn sign_in(
    http: &reqwest::Client,
    h: &Hosts,
    tenant: &str,
    app: (&str, &str),
    code: &str,
    redirect_uri: &str,
) -> Result<Value, Fail> {
    token_call(
        http,
        h,
        tenant,
        &[
            ("grant_type", "authorization_code"),
            ("client_id", app.0),
            ("client_secret", app.1),
            ("code", code),
            ("redirect_uri", redirect_uri),
            ("scope", "openid profile"),
        ],
    )
    .await
}

async fn token_call(
    http: &reqwest::Client,
    h: &Hosts,
    tenant: &str,
    form: &[(&str, &str)],
) -> Result<Value, Fail> {
    let r = http
        .post(format!("{}/{}/oauth2/v2.0/token", h.login, enc(tenant)))
        .timeout(Duration::from_secs(8))
        .form(form)
        .send()
        .await
        .map_err(|_| Fail::Later("no_answer".into()))?;
    let status = r.status();
    if status.is_server_error() || status.as_u16() == 429 {
        return Err(Fail::Later("server_error".into()));
    }
    let v: Value = r
        .json()
        .await
        .map_err(|_| Fail::Later("bad_answer".into()))?;
    if status.is_success() {
        return Ok(v);
    }
    // `invalid_client`: the secret ended or the app is gone.
    let word = v["error"].as_str().unwrap_or("invalid_client");
    Err(Fail::Refused(word.to_string()))
}

impl Teams<'_> {
    async fn call(
        &self,
        method: reqwest::Method,
        url: String,
        token: &str,
        body: Option<&Value>,
    ) -> Result<Value, Fail> {
        let mut waited = false;
        loop {
            let mut r = self
                .http
                .request(method.clone(), &url)
                .timeout(Duration::from_secs(8))
                .bearer_auth(token);
            if let Some(b) = body {
                r = r.json(b);
            }
            let r = r
                .send()
                .await
                .map_err(|_| Fail::Later("no_answer".into()))?;
            let status = r.status().as_u16();
            if status == 429 {
                let secs = r
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(2);
                if waited || secs > 3 {
                    return Err(Fail::Later("ratelimited".into()));
                }
                waited = true;
                tokio::time::sleep(Duration::from_secs(secs)).await;
                continue;
            }
            return match status {
                200..=299 => {
                    let b = r
                        .bytes()
                        .await
                        .map_err(|_| Fail::Later("bad_answer".into()))?;
                    Ok(serde_json::from_slice(&b).unwrap_or(Value::Null))
                }
                404 => Err(Fail::Refused("not_found".into())),
                // The bot isn't in that team, or may not do that.
                400..=499 => Err(Fail::Refused(format!("http_{status}"))),
                _ => Err(Fail::Later("server_error".into())),
            };
        }
    }

    /// The bot's address at `service`: where the activity said Teams is.
    fn at(&self, service: &str, path: &str) -> Result<String, Fail> {
        let ok = service.starts_with("https://")
            || (self.hosts.local && service.starts_with("http://127.0.0.1"));
        if !ok {
            return Err(Fail::Refused("no_service_url".into()));
        }
        Ok(format!("{}/v3/{path}", service.trim_end_matches('/')))
    }

    pub async fn member(
        &self,
        service: &str,
        conversation: &str,
        user: &str,
    ) -> Result<Member, Fail> {
        let url = self.at(
            service,
            &format!("conversations/{}/members/{}", enc(conversation), enc(user)),
        )?;
        match self
            .call(reqwest::Method::GET, url, &self.token, None)
            .await
        {
            Ok(v) => Ok(member_of(&v, &self.tenant)),
            // Not in the channel, so not one of its people.
            Err(Fail::Refused(w)) if w == "not_found" => Ok(Member {
                name: "Someone".into(),
                ..Default::default()
            }),
            Err(e) => Err(e),
        }
    }

    pub async fn post(&self, service: &str, thread: &str, message: &Value) -> Result<String, Fail> {
        let url = self.at(
            service,
            &format!("conversations/{}/activities", enc(thread)),
        )?;
        let v = self
            .call(reqwest::Method::POST, url, &self.token, Some(message))
            .await?;
        Ok(v["id"].as_str().unwrap_or("").to_string())
    }

    pub async fn update(
        &self,
        service: &str,
        thread: &str,
        id: &str,
        message: &Value,
    ) -> Result<(), Fail> {
        let url = self.at(
            service,
            &format!("conversations/{}/activities/{}", enc(thread), enc(id)),
        )?;
        let mut b = message.clone();
        b["id"] = json!(id);
        self.call(reqwest::Method::PUT, url, &self.token, Some(&b))
            .await
            .map(|_| ())
    }

    /// A message only `user` sees: in the thread, or in their own chat with
    /// CoderHelm where the thread can't show one.
    pub async fn whisper(
        &self,
        service: &str,
        thread: &str,
        user: &str,
        message: &Value,
    ) -> Result<(), Fail> {
        let mut b = message.clone();
        b["recipient"] = json!({ "id": user });
        let url = self.at(
            service,
            &format!(
                "conversations/{}/activities?isTargetedActivity=true",
                enc(thread)
            ),
        )?;
        match self
            .call(reqwest::Method::POST, url, &self.token, Some(&b))
            .await
        {
            Ok(_) => return Ok(()),
            Err(Fail::Refused(_)) => {}
            Err(e) => return Err(e),
        }
        let url = self.at(service, "conversations")?;
        let open = json!({
            "bot": { "id": format!("28:{}", self.app) },
            "members": [{ "id": user }],
            "channelData": { "tenant": { "id": self.tenant } },
            "isGroup": false,
        });
        let v = self
            .call(reqwest::Method::POST, url, &self.token, Some(&open))
            .await?;
        let chat = v["id"].as_str().unwrap_or("").to_string();
        self.post(service, &chat, message).await.map(|_| ())
    }

    /// The team's Microsoft Entra group id.
    pub async fn group_id(&self, service: &str, group: &str) -> Result<String, Fail> {
        let url = self.at(service, &format!("teams/{}", enc(group)))?;
        let v = self
            .call(reqwest::Method::GET, url, &self.token, None)
            .await?;
        Ok(v["aadGroupId"].as_str().unwrap_or("").to_string())
    }

    /// The channels of a team the app was added to.
    pub async fn channels(
        &self,
        service: &str,
        group: &str,
        name: &str,
    ) -> Result<Vec<InChannel>, Fail> {
        let url = self.at(service, &format!("teams/{}/conversations", enc(group)))?;
        let v = self
            .call(reqwest::Method::GET, url, &self.token, None)
            .await?;
        Ok(v["conversations"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|c| {
                let id = c["id"].as_str().filter(|x| !x.is_empty())?;
                // The first channel comes without its name.
                let own = c["name"].as_str().unwrap_or("General");
                Some(InChannel {
                    id: id.to_string(),
                    name: if name.is_empty() {
                        own.to_string()
                    } else {
                        format!("{name}, {own}")
                    },
                    private: c["type"].as_str() == Some("private"),
                    external: c["type"].as_str() == Some("shared"),
                })
            })
            .collect())
    }

    /// A thread's messages, oldest first, through Microsoft Graph: allowed
    /// by the team itself when it added the app, for its own channels only.
    pub async fn thread(
        &self,
        group_id: &str,
        channel: &str,
        root: &str,
    ) -> Result<Vec<Value>, Fail> {
        let token = app_token(
            self.http,
            &self.hosts,
            &self.tenant,
            &self.app,
            &self.secret,
            GRAPH_SCOPE,
        )
        .await?;
        let base = format!(
            "{}/v1.0/teams/{}/channels/{}/messages/{}",
            self.hosts.graph,
            enc(group_id),
            enc(channel),
            enc(root)
        );
        let get = |url: String| self.call(reqwest::Method::GET, url, &token, None);
        let first = get(base.clone()).await?;
        // Newest replies come first.
        let v = get(format!("{base}/replies?$top=50")).await?;
        let mut out = vec![first];
        let mut replies = v["value"].as_array().cloned().unwrap_or_default();
        replies.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
        out.extend(replies);
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_full_member_of_the_tenant_counts() {
        let good = json!({ "name": "Dana", "aadObjectId": "O-DANA", "userRole": "user", "tenantId": "TEN" });
        let m = member_of(&good, "ten");
        assert!(m.member);
        assert_eq!((m.name.as_str(), m.oid.as_str()), ("Dana", "o-dana"));
        for (k, v) in [
            ("userRole", json!("guest")),
            ("userRole", json!("anonymous")),
            ("userRole", Value::Null),
            ("tenantId", json!("other")),
            ("aadObjectId", json!("")),
        ] {
            let mut x = good.clone();
            x[k] = v;
            assert!(!member_of(&x, "ten").member, "{k}");
        }
    }
}
