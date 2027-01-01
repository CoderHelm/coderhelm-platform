//! What happened in a chat, as the receiving route queues it, and the
//! signature the worker hands it back to the gateway with.
//!
//! The platform wants an answer within three seconds, and the gateway stops
//! working once it has answered, so an event is checked, taken once and put
//! on the webhooks queue. The worker only passes it on
//! (`POST /webhooks/chat/turn`): the person's session checks, the routes and
//! the chat's tokens all stay in the gateway.

use std::collections::BTreeMap;

use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use super::Platform;

pub const PATH: &str = "/webhooks/chat/turn";
/// `t=<unix seconds>,v1=<hex HMAC>`.
pub const SIGNATURE_HEADER: &str = "x-coderhelm-chat-signature";
const MAX_AGE_SECS: i64 = 300;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Turn {
    pub team_id: String,
    pub what: What,
    /// Times the gateway couldn't take it yet.
    #[serde(default)]
    pub tries: u32,
}

/// Where something happened, and who did it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct From {
    pub app: String,
    pub workspace: String,
    pub conversation: String,
    /// The message the thread hangs from (the message itself when it isn't
    /// in a thread).
    pub root: String,
    pub user: String,
    /// The company the user is from, when the platform said.
    #[serde(default)]
    pub user_workspace: String,
    /// The conversation is shared with another company.
    #[serde(default)]
    pub external: bool,
    /// The platform's id for this event.
    pub event: String,
    /// Teams: where answers are sent.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub service_url: String,
    /// Teams: the team the channel is in.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub group: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum What {
    /// Someone wrote: a mention, or a reply in a thread of ours.
    Said {
        platform: Platform,
        from: From,
        /// The message's own id.
        message: String,
        text: String,
        mentioned: bool,
    },
    /// Someone pressed a button or picked from a list.
    Pressed {
        platform: Platform,
        from: From,
        /// The message the button is on.
        message: String,
        press: String,
        /// The run the button is about; empty before there is one.
        run: String,
        /// What was picked or written on the message, by field.
        #[serde(default)]
        fields: BTreeMap<String, String>,
    },
    /// The app was added to a Microsoft Teams team, taken out of it, or the
    /// team got another name.
    Team {
        app: String,
        workspace: String,
        group: String,
        group_id: String,
        name: String,
        service_url: String,
        here: bool,
    },
    /// The workspace removed the app or ended its access.
    Gone {
        platform: Platform,
        app: String,
        workspace: String,
        /// When, in seconds, when the platform said.
        #[serde(default)]
        at: Option<i64>,
    },
    /// A run moved: its thread's message may have something new to show.
    Run { ticket: String, run: String },
}

fn key(secret: &str) -> Vec<u8> {
    let mut m = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC takes any key");
    m.update(b"coderhelm-chat-turn-v1");
    m.finalize().into_bytes().to_vec()
}

fn mac(secret: &str, at: i64, body: &[u8]) -> Hmac<Sha256> {
    let mut m = Hmac::<Sha256>::new_from_slice(&key(secret)).expect("HMAC takes any key");
    m.update(format!("{at}.").as_bytes());
    m.update(body);
    m
}

/// The header for `body`, from the install's own secret.
pub fn sign(secret: &str, at: i64, body: &[u8]) -> String {
    format!(
        "t={at},v1={}",
        hex::encode(mac(secret, at, body).finalize().into_bytes())
    )
}

pub fn verify(secret: &str, header: &str, body: &[u8], now: i64) -> bool {
    if secret.is_empty() {
        return false;
    }
    let Some((t, v)) = header.strip_prefix("t=").and_then(|h| h.split_once(",v1=")) else {
        return false;
    };
    let (Ok(at), Ok(sig)) = (t.parse::<i64>(), hex::decode(v)) else {
        return false;
    };
    at.abs_diff(now) <= MAX_AGE_SECS as u64 && mac(secret, at, body).verify_slice(&sig).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_installs_own_worker_can_hand_a_turn_back() {
        let h = sign("secret", 1000, b"body");
        assert!(verify("secret", &h, b"body", 1010));
        assert!(!verify("other", &h, b"body", 1010));
        assert!(!verify("secret", &h, b"changed", 1010));
        assert!(!verify("secret", &h, b"body", 1000 + MAX_AGE_SECS + 1));
        assert!(!verify("", &sign("", 1000, b"body"), b"body", 1000));
        assert!(!verify("secret", "t=1000,v1=zz", b"body", 1000));
        // The install's secret used as is signs nothing here.
        let mut m = Hmac::<Sha256>::new_from_slice(b"secret").unwrap();
        m.update(b"1000.body");
        let raw = format!("t=1000,v1={}", hex::encode(m.finalize().into_bytes()));
        assert!(!verify("secret", &raw, b"body", 1000));
    }
}
