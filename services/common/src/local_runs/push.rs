//! Web Push to a person's phone (or any browser that subscribed): the
//! dashboard's service worker subscribes with the team's VAPID public key,
//! the subscription is kept per person and device, and each push carries
//! only a title, a body and the signed-in link, encrypted for that browser
//! (RFC 8291, `aes128gcm`) and signed with the team's VAPID key (RFC 8292).
//!
//! - **The key pair.** One per team, made on first use and kept in the
//!   settings table (`LOCAL_VAPID`) with its private half sealed by the
//!   deployment's secrets key (KMS, encryption context `{team_id, purpose:
//!   "web_push"}`). No secrets key on the install: push isn't offered.
//! - **Subscriptions.** `LOCAL_PUSH#<person>#<id>`; a 404 or 410 from the
//!   push service removes one.
//! - **Where pushes may go.** Only `https://` endpoints of the browsers'
//!   push services ([`allowed_endpoint`]), never an address a person typed.
//! - **Tries.** Two, then the failure is recorded on the settings page.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use ring::rand::SystemRandom;
use ring::{aead, agreement, hkdf, signature};
use serde::{Deserialize, Serialize};

use crate::mcp_credentials::Cipher;

pub const VAPID_SK: &str = "LOCAL_VAPID";
pub const SUB_PREFIX: &str = "LOCAL_PUSH#";
/// Push tries per subscription.
pub const PUSH_TRIES: usize = 2;

/// The browsers' push services a push may be sent to.
pub const PUSH_HOSTS: &[&str] = &[
    "fcm.googleapis.com",
    "android.googleapis.com",
    "updates.push.services.mozilla.com",
    "web.push.apple.com",
    "notify.windows.com",
];

/// A push may go to `endpoint`: `https://` on a browser's push service.
/// A debug build also allows the origin a test names
/// (`CODERHELM_TEST_PUSH_ORIGIN`), for the test's own push service.
pub fn allowed_endpoint(endpoint: &str) -> bool {
    if cfg!(debug_assertions) {
        if let Ok(o) = std::env::var("CODERHELM_TEST_PUSH_ORIGIN") {
            if !o.is_empty() && endpoint.starts_with(&format!("{o}/")) {
                return true;
            }
        }
    }
    let Some(rest) = endpoint.strip_prefix("https://") else {
        return false;
    };
    let host = rest.split(['/', '?', '#']).next().unwrap_or("");
    if host.contains(':') || host.contains('@') {
        return false;
    }
    PUSH_HOSTS
        .iter()
        .any(|h| host == *h || host.ends_with(&format!(".{h}")))
}

pub use runner_api::notify::PushSubscription as Subscription;

/// Why a subscription can't be kept, or `None`.
pub fn invalid(sub: &Subscription) -> Option<&'static str> {
    if !allowed_endpoint(&sub.endpoint) || sub.endpoint.len() > 1024 {
        return Some("That isn't a browser's push address.");
    }
    let p = URL_SAFE_NO_PAD.decode(sub.p256dh.trim_end_matches('='));
    let a = URL_SAFE_NO_PAD.decode(sub.auth.trim_end_matches('='));
    match (p, a) {
        (Ok(p), Ok(a)) if p.len() == 65 && p[0] == 4 && a.len() == 16 => None,
        _ => Some("The browser's push keys aren't valid."),
    }
}

/// A short, stable id for the subscription.
pub fn id_of(sub: &Subscription) -> String {
    use sha2::Digest;
    hex::encode(&sha2::Sha256::digest(sub.endpoint.as_bytes())[..8])
}

/// A browser's keys, as a browser makes them when it subscribes (a P-256
/// public key and a 16-byte auth secret, base64url): for a stand-in browser.
pub fn browser_keys() -> (String, String) {
    let rng = SystemRandom::new();
    let k =
        agreement::EphemeralPrivateKey::generate(&agreement::ECDH_P256, &rng).expect("a P-256 key");
    let public = k.compute_public_key().expect("its public key");
    let auth: [u8; 16] = ring::rand::generate(&rng).expect("random bytes").expose();
    (
        URL_SAFE_NO_PAD.encode(public.as_ref()),
        URL_SAFE_NO_PAD.encode(auth),
    )
}

/// What a push carries: nothing about the run beyond these.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Payload {
    pub title: String,
    pub body: String,
    pub link: String,
}

struct Len(usize);
impl hkdf::KeyType for Len {
    fn len(&self) -> usize {
        self.0
    }
}

fn hkdf_expand(prk: &hkdf::Prk, info: &[u8], len: usize) -> Result<Vec<u8>, String> {
    let mut out = vec![0u8; len];
    prk.expand(&[info], Len(len))
        .and_then(|okm| okm.fill(&mut out))
        .map_err(|_| "hkdf".to_string())?;
    Ok(out)
}

/// The content encryption key and nonce of RFC 8291, from the ECDH secret.
fn keys(
    ecdh: &[u8],
    auth: &[u8],
    ua_public: &[u8],
    as_public: &[u8],
    salt: &[u8],
) -> Result<(Vec<u8>, Vec<u8>), String> {
    let prk_key = hkdf::Salt::new(hkdf::HKDF_SHA256, auth).extract(ecdh);
    let mut info = b"WebPush: info\0".to_vec();
    info.extend_from_slice(ua_public);
    info.extend_from_slice(as_public);
    let ikm = hkdf_expand(&prk_key, &info, 32)?;
    let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, salt).extract(&ikm);
    let cek = hkdf_expand(&prk, b"Content-Encoding: aes128gcm\0", 16)?;
    let nonce = hkdf_expand(&prk, b"Content-Encoding: nonce\0", 12)?;
    Ok((cek, nonce))
}

/// The body of one push: `payload` encrypted for the browser's keys
/// (`aes128gcm`, one record).
pub fn encrypt(payload: &[u8], p256dh: &str, auth: &str) -> Result<Vec<u8>, String> {
    let ua_public = URL_SAFE_NO_PAD
        .decode(p256dh.trim_end_matches('='))
        .map_err(|_| "p256dh")?;
    let auth = URL_SAFE_NO_PAD
        .decode(auth.trim_end_matches('='))
        .map_err(|_| "auth")?;
    let rng = SystemRandom::new();
    let mine =
        agreement::EphemeralPrivateKey::generate(&agreement::ECDH_P256, &rng).map_err(|_| "key")?;
    let as_public = mine
        .compute_public_key()
        .map_err(|_| "key")?
        .as_ref()
        .to_vec();
    let ecdh = agreement::agree_ephemeral(
        mine,
        &agreement::UnparsedPublicKey::new(&agreement::ECDH_P256, &ua_public),
        |s| s.to_vec(),
    )
    .map_err(|_| "the browser's key isn't valid".to_string())?;
    // A fresh random salt for every push (RFC 8291).
    let salt: [u8; 16] = ring::rand::generate(&rng).map_err(|_| "rng")?.expose();
    let (cek, nonce) = keys(&ecdh, &auth, &ua_public, &as_public, &salt)?;
    let key =
        aead::LessSafeKey::new(aead::UnboundKey::new(&aead::AES_128_GCM, &cek).map_err(|_| "cek")?);
    let mut record = payload.to_vec();
    record.push(2); // the last record's delimiter
    key.seal_in_place_append_tag(
        aead::Nonce::try_assume_unique_for_key(&nonce).map_err(|_| "nonce")?,
        aead::Aad::empty(),
        &mut record,
    )
    .map_err(|_| "seal")?;
    let mut out = salt.to_vec();
    out.extend_from_slice(&4096u32.to_be_bytes());
    out.push(as_public.len() as u8);
    out.extend_from_slice(&as_public);
    out.extend_from_slice(&record);
    Ok(out)
}

/// A team's VAPID key pair: the private half (PKCS#8) and the public half
/// (uncompressed point, base64url, what the browser subscribes with).
pub struct Vapid {
    pkcs8: Vec<u8>,
    pub public: String,
}

impl Vapid {
    pub fn generate() -> Result<Vapid, String> {
        let rng = SystemRandom::new();
        let doc = signature::EcdsaKeyPair::generate_pkcs8(
            &signature::ECDSA_P256_SHA256_FIXED_SIGNING,
            &rng,
        )
        .map_err(|_| "the key pair wasn't made".to_string())?;
        Vapid::from_pkcs8(doc.as_ref().to_vec())
    }

    pub fn from_pkcs8(pkcs8: Vec<u8>) -> Result<Vapid, String> {
        let rng = SystemRandom::new();
        let kp = signature::EcdsaKeyPair::from_pkcs8(
            &signature::ECDSA_P256_SHA256_FIXED_SIGNING,
            &pkcs8,
            &rng,
        )
        .map_err(|_| "the stored key isn't valid".to_string())?;
        use signature::KeyPair;
        let public = URL_SAFE_NO_PAD.encode(kp.public_key().as_ref());
        Ok(Vapid { pkcs8, public })
    }

    /// The `Authorization` header for a push to `endpoint`, valid 12 hours.
    pub fn authorization(&self, endpoint: &str, subject: &str, now: i64) -> Result<String, String> {
        let rng = SystemRandom::new();
        let kp = signature::EcdsaKeyPair::from_pkcs8(
            &signature::ECDSA_P256_SHA256_FIXED_SIGNING,
            &self.pkcs8,
            &rng,
        )
        .map_err(|_| "the stored key isn't valid".to_string())?;
        let aud = {
            let rest = endpoint.split_once("://").map(|(s, r)| (s, r));
            match rest {
                Some((scheme, r)) => format!("{scheme}://{}", r.split('/').next().unwrap_or("")),
                None => return Err("the endpoint has no origin".into()),
            }
        };
        let header = URL_SAFE_NO_PAD.encode(br#"{"typ":"JWT","alg":"ES256"}"#);
        let claims = URL_SAFE_NO_PAD.encode(
            serde_json::json!({ "aud": aud, "exp": now + 12 * 3600, "sub": subject })
                .to_string()
                .as_bytes(),
        );
        let signing = format!("{header}.{claims}");
        let sig = kp
            .sign(&rng, signing.as_bytes())
            .map_err(|_| "not signed".to_string())?;
        Ok(format!(
            "vapid t={signing}.{}, k={}",
            URL_SAFE_NO_PAD.encode(sig.as_ref()),
            self.public
        ))
    }
}

fn context(team: &str) -> HashMap<String, String> {
    HashMap::from([
        ("team_id".to_string(), team.to_string()),
        ("purpose".to_string(), "web_push".to_string()),
    ])
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// The team's key pair: read, or made and kept on first use (the first
/// writer wins; a second one reads the first's). `None` without a secrets
/// key: push isn't offered.
pub async fn vapid(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    cipher: Option<&dyn Cipher>,
    team: &str,
) -> Result<Option<Vapid>, String> {
    let Some(cipher) = cipher else {
        return Ok(None);
    };
    for _ in 0..2 {
        let got = dynamo
            .get_item()
            .table_name(table)
            .key("pk", s(team))
            .key("sk", s(VAPID_SK))
            .consistent_read(true)
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
        if let Some(i) = got.item {
            let sealed = i
                .get("sealed")
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default();
            let blob = STANDARD
                .decode(sealed)
                .map_err(|_| "the stored key isn't valid")?;
            let pkcs8 = cipher.decrypt(context(team), &blob).await?;
            return Vapid::from_pkcs8(pkcs8).map(Some);
        }
        let v = Vapid::generate()?;
        let sealed = STANDARD.encode(cipher.encrypt(context(team), &v.pkcs8).await?);
        let put = dynamo
            .put_item()
            .table_name(table)
            .item("pk", s(team))
            .item("sk", s(VAPID_SK))
            .item("sealed", s(&sealed))
            .item("public", s(&v.public))
            .condition_expression("attribute_not_exists(sk)")
            .send()
            .await;
        if put.is_ok() {
            return Ok(Some(v));
        }
    }
    Err("the push key wasn't kept".into())
}

/// A person's subscriptions, every page.
pub async fn subscriptions(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    person: &str,
) -> Vec<Subscription> {
    super::notify::query_all(dynamo, table, team, &format!("{SUB_PREFIX}{person}#"), None)
        .await
        .unwrap_or_default()
        .iter()
        .filter_map(|i| serde_json::from_str(i.get("data")?.as_s().ok()?).ok())
        .collect()
}

pub async fn keep(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    person: &str,
    sub: &Subscription,
) -> Result<(), String> {
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", s(team))
        .item("sk", s(&format!("{SUB_PREFIX}{person}#{}", id_of(sub))))
        .item(
            "data",
            s(&serde_json::to_string(sub).map_err(|e| e.to_string())?),
        )
        .send()
        .await
        .map(|_| ())
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())
}

pub async fn forget(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    person: &str,
    id: &str,
) {
    let _ = dynamo
        .delete_item()
        .table_name(table)
        .key("pk", s(team))
        .key("sk", s(&format!("{SUB_PREFIX}{person}#{id}")))
        .send()
        .await;
}

/// What one push did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pushed {
    Sent,
    /// The browser unsubscribed (404 or 410): the subscription is gone.
    Gone,
    Failed(String),
}

/// One push to one subscription, 2 tries.
pub async fn push_one(
    http: &reqwest::Client,
    vapid: &Vapid,
    subject: &str,
    sub: &Subscription,
    p: &Payload,
    urgent: bool,
) -> Pushed {
    if !allowed_endpoint(&sub.endpoint) {
        return Pushed::Failed("not a push service".into());
    }
    let body = match serde_json::to_vec(p)
        .map_err(|e| e.to_string())
        .and_then(|b| encrypt(&b, &sub.p256dh, &sub.auth))
    {
        Ok(b) => b,
        Err(e) => return Pushed::Failed(e),
    };
    let mut last = Pushed::Failed("not sent".into());
    for attempt in 0..PUSH_TRIES {
        if attempt > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
        let auth = match vapid.authorization(&sub.endpoint, subject, chrono::Utc::now().timestamp())
        {
            Ok(a) => a,
            Err(e) => return Pushed::Failed(e),
        };
        let r = http
            .post(&sub.endpoint)
            .header("Content-Encoding", "aes128gcm")
            .header("Content-Type", "application/octet-stream")
            .header("TTL", "86400")
            .header("Urgency", if urgent { "high" } else { "normal" })
            .header("Authorization", auth)
            .timeout(std::time::Duration::from_secs(10))
            .body(body.clone())
            .send()
            .await;
        last = match r {
            Ok(r) if r.status().is_success() => return Pushed::Sent,
            Ok(r) if r.status().as_u16() == 404 || r.status().as_u16() == 410 => {
                return Pushed::Gone
            }
            Ok(r) => Pushed::Failed(format!("the push service answered {}", r.status().as_u16())),
            Err(e) => Pushed::Failed(if e.is_timeout() {
                "the push service didn't answer".into()
            } else {
                "the push service couldn't be reached".into()
            }),
        };
    }
    last
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The browser's side of RFC 8291, to check what was sent opens.
    fn open(
        body: &[u8],
        ua: agreement::EphemeralPrivateKey,
        ua_public: &[u8],
        auth: &[u8],
    ) -> Vec<u8> {
        let salt = &body[..16];
        assert_eq!(&body[16..20], &4096u32.to_be_bytes());
        let idlen = body[20] as usize;
        let as_public = &body[21..21 + idlen];
        let ct = &body[21 + idlen..];
        let ecdh = agreement::agree_ephemeral(
            ua,
            &agreement::UnparsedPublicKey::new(&agreement::ECDH_P256, as_public),
            |s| s.to_vec(),
        )
        .unwrap();
        let (cek, nonce) = keys(&ecdh, auth, ua_public, as_public, salt).unwrap();
        let key = aead::LessSafeKey::new(aead::UnboundKey::new(&aead::AES_128_GCM, &cek).unwrap());
        let mut buf = ct.to_vec();
        let plain = key
            .open_in_place(
                aead::Nonce::try_assume_unique_for_key(&nonce).unwrap(),
                aead::Aad::empty(),
                &mut buf,
            )
            .unwrap();
        assert_eq!(plain.last(), Some(&2), "the last record's delimiter");
        plain[..plain.len() - 1].to_vec()
    }

    #[test]
    fn a_push_opens_with_the_browsers_keys_and_carries_only_title_body_link() {
        let rng = SystemRandom::new();
        let ua = agreement::EphemeralPrivateKey::generate(&agreement::ECDH_P256, &rng).unwrap();
        let ua_public = ua.compute_public_key().unwrap().as_ref().to_vec();
        let auth: [u8; 16] = ring::rand::generate(&rng).unwrap().expose();
        let p = Payload {
            title: "ACME-412 needs your answer".into(),
            body: "CoderHelm asked a question.".into(),
            link: "https://app.example.com/foryou/answer?run=r1".into(),
        };
        let body = encrypt(
            &serde_json::to_vec(&p).unwrap(),
            &URL_SAFE_NO_PAD.encode(&ua_public),
            &URL_SAFE_NO_PAD.encode(auth),
        )
        .unwrap();
        let plain = open(&body, ua, &ua_public, &auth);
        let back: serde_json::Value = serde_json::from_slice(&plain).unwrap();
        assert_eq!(back.as_object().unwrap().len(), 3);
        assert_eq!(back["title"], "ACME-412 needs your answer");
    }

    #[test]
    fn the_vapid_header_is_a_signed_es256_token_for_the_push_origin() {
        let v = Vapid::generate().unwrap();
        let h = v
            .authorization(
                "https://fcm.googleapis.com/fcm/send/abc",
                "https://app.example.com",
                1_000,
            )
            .unwrap();
        let t = h
            .strip_prefix("vapid t=")
            .unwrap()
            .split(", k=")
            .next()
            .unwrap();
        let parts: Vec<&str> = t.split('.').collect();
        assert_eq!(parts.len(), 3);
        let claims: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
        assert_eq!(claims["aud"], "https://fcm.googleapis.com");
        assert_eq!(claims["exp"], 1_000 + 12 * 3600);
        let public = URL_SAFE_NO_PAD.decode(&v.public).unwrap();
        signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, &public)
            .verify(
                format!("{}.{}", parts[0], parts[1]).as_bytes(),
                &URL_SAFE_NO_PAD.decode(parts[2]).unwrap(),
            )
            .expect("signed with the team's key");
        // The same key from its stored form.
        assert_eq!(Vapid::from_pkcs8(v.pkcs8.clone()).unwrap().public, v.public);
    }

    #[test]
    fn pushes_go_only_to_browsers_push_services() {
        for ok in [
            "https://fcm.googleapis.com/fcm/send/x",
            "https://web.push.apple.com/QGx",
            "https://updates.push.services.mozilla.com/wpush/v2/x",
            "https://wns2-par02p.notify.windows.com/w/?token=x",
        ] {
            assert!(allowed_endpoint(ok), "{ok}");
        }
        for no in [
            "http://fcm.googleapis.com/x",
            "https://169.254.169.254/latest",
            "https://fcm.googleapis.com.evil.example/x",
            "https://evil.example/fcm.googleapis.com",
            "https://user@fcm.googleapis.com/x",
            "https://fcm.googleapis.com:8443/x",
        ] {
            assert!(!allowed_endpoint(no), "{no}");
        }
    }
}
