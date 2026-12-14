//! A hosted team's Anthropic API key, sealed with the deployment's secrets
//! key (KMS), on its `SETTINGS#MODEL_PROVIDER` item.
//!
//! The settings table is encrypted at rest, but the key field was readable
//! by anything that reads the item. Now, on the hosted deployment:
//!
//! * a save writes `api_key_sealed` (base64 KMS ciphertext under the
//!   encryption context `{team_id, purpose: "model_key"}`), `key_last4` and
//!   `key_added_at` beside the plain `api_key`;
//! * a read opens `api_key_sealed` when it is there, else uses `api_key`
//!   and seals it on the item (conditional on the item still holding that
//!   key and no sealed copy yet).
//!
//! **Dual write for one release.** The plain `api_key` stays on every item,
//! so a release without this code still finds the key and no team's runs
//! pause if it is rolled back. A later release removes the plain field,
//! after a sweep confirms every item is sealed ([`needs_seal`]).
//!
//! A self-hosted install changes nothing: its keys stay as they are.
//! The key is never logged; only `key_last4` is ever shown.

use std::collections::HashMap;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;

use crate::mcp_credentials::Cipher;

/// The item's sealed key.
pub const FIELD_SEALED: &str = "api_key_sealed";
/// The plain key (kept for one release; see the module docs).
pub const FIELD_PLAIN: &str = "api_key";
/// The key's last four characters, for display.
pub const FIELD_LAST4: &str = "key_last4";
/// When the key was saved (RFC 3339).
pub const FIELD_ADDED_AT: &str = "key_added_at";

/// Whether keys are sealed on this deployment (hosted only).
pub fn applies() -> bool {
    crate::mail::deployment() == crate::mail::Deployment::Hosted
}

/// The encryption context: the key opens only for its own team.
pub fn context(team_id: &str) -> HashMap<String, String> {
    HashMap::from([
        ("team_id".to_string(), team_id.to_string()),
        ("purpose".to_string(), "model_key".to_string()),
    ])
}

/// The last four characters of `key` (fewer for a shorter key).
pub fn last4(key: &str) -> String {
    let chars: Vec<char> = key.trim().chars().collect();
    chars[chars.len().saturating_sub(4)..].iter().collect()
}

/// Seals `key` for `team_id`: text safe to store.
pub async fn seal(cipher: &dyn Cipher, team_id: &str, key: &str) -> Result<String, String> {
    let blob = cipher.encrypt(context(team_id), key.as_bytes()).await?;
    Ok(STANDARD.encode(blob))
}

/// Opens a key sealed for `team_id`.
pub async fn open(cipher: &dyn Cipher, team_id: &str, sealed: &str) -> Result<String, String> {
    let blob = STANDARD
        .decode(sealed.trim())
        .map_err(|_| "the stored model key is not valid".to_string())?;
    let plain = cipher.decrypt(context(team_id), &blob).await?;
    String::from_utf8(plain).map_err(|_| "the stored model key is not valid".to_string())
}

fn s<'a>(item: &'a HashMap<String, aws_sdk_dynamodb::types::AttributeValue>, k: &str) -> &'a str {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .map(|x| x.trim())
        .unwrap_or("")
}

/// The key an item holds, and whether it still needs its sealed copy.
#[derive(Clone, PartialEq, Eq)]
pub struct Read {
    pub key: String,
    /// The item has the plain key and no sealed copy (hosted only).
    pub needs_seal: bool,
}

impl std::fmt::Debug for Read {
    // Never prints the key.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Read {{ key_last4: {:?}, needs_seal: {} }}",
            last4(&self.key),
            self.needs_seal
        )
    }
}

/// Whether `item` holds a plain key without a sealed copy.
pub fn needs_seal(item: &HashMap<String, aws_sdk_dynamodb::types::AttributeValue>) -> bool {
    !s(item, FIELD_PLAIN).is_empty() && s(item, FIELD_SEALED).is_empty()
}

/// The team's key from its settings item: the sealed copy when there is
/// one (on hosted), else the plain one. A sealed copy that won't open falls
/// back to the plain key, so a KMS fault never stops a run while the plain
/// field is still written. `None`: no key.
pub async fn read(
    cipher: &dyn Cipher,
    team_id: &str,
    item: &HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
    hosted: bool,
) -> Option<Read> {
    let plain = s(item, FIELD_PLAIN);
    let sealed = s(item, FIELD_SEALED);
    if hosted && !sealed.is_empty() {
        match open(cipher, team_id, sealed).await {
            Ok(k) if !k.trim().is_empty() => {
                return Some(Read {
                    key: k,
                    needs_seal: false,
                })
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(team_id, error = %e, "Sealed model key didn't open; the plain field is used");
            }
        }
    }
    if plain.is_empty() {
        return None;
    }
    Some(Read {
        key: plain.to_string(),
        needs_seal: hosted && sealed.is_empty(),
    })
}

/// The fields a save writes beside the plain key (hosted): the sealed copy,
/// its last four and when it was added.
pub async fn sealed_fields(
    cipher: &dyn Cipher,
    team_id: &str,
    key: &str,
    now: &str,
) -> Result<Vec<(&'static str, String)>, String> {
    Ok(vec![
        (FIELD_SEALED, seal(cipher, team_id, key).await?),
        (FIELD_LAST4, last4(key)),
        (FIELD_ADDED_AT, now.to_string()),
    ])
}

/// Seals the plain key on the stored item (the first read after this
/// release): only while the item still holds that key and no sealed copy.
/// The plain field stays. Never fails the caller.
pub async fn seal_in_place(
    dynamo: &aws_sdk_dynamodb::Client,
    cipher: &dyn Cipher,
    settings_table: &str,
    team_id: &str,
    key: &str,
) {
    use aws_sdk_dynamodb::types::AttributeValue;
    let sealed = match seal(cipher, team_id, key).await {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(team_id, error = %e, "Model key not sealed; tried again on the next read");
            return;
        }
    };
    let r = dynamo
        .update_item()
        .table_name(settings_table)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key(
            "sk",
            AttributeValue::S("SETTINGS#MODEL_PROVIDER".to_string()),
        )
        .update_expression("SET #s = :s, #l = :l")
        .condition_expression("#p = :p AND attribute_not_exists(#s)")
        .expression_attribute_names("#s", FIELD_SEALED)
        .expression_attribute_names("#l", FIELD_LAST4)
        .expression_attribute_names("#p", FIELD_PLAIN)
        .expression_attribute_values(":s", AttributeValue::S(sealed))
        .expression_attribute_values(":l", AttributeValue::S(last4(key)))
        .expression_attribute_values(":p", AttributeValue::S(key.to_string()))
        .send()
        .await;
    match r {
        Ok(_) => tracing::info!(team_id, "Model key sealed"),
        Err(e) if crate::run_fail::is_condition_failed(&e) => {}
        Err(e) => {
            tracing::warn!(team_id, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Model key not sealed; tried again on the next read")
        }
    }
}

static KMS: std::sync::OnceLock<(aws_sdk_kms::Client, String)> = std::sync::OnceLock::new();

/// The deployment's secrets key, set once at start (gateway and worker).
pub fn set_kms(client: aws_sdk_kms::Client, key_id: &str) {
    if !key_id.is_empty() {
        let _ = KMS.set((client, key_id.to_string()));
    }
}

/// [`read`] with the deployment's secrets key, sealing a plain key in
/// place on hosted (the first read after this release). Without a secrets
/// key the plain field is read as before.
pub async fn read_item(
    dynamo: &aws_sdk_dynamodb::Client,
    settings_table: &str,
    team_id: &str,
    item: &HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
) -> Option<String> {
    let Some((client, key_id)) = KMS.get() else {
        let k = s(item, FIELD_PLAIN);
        return (!k.is_empty()).then(|| k.to_string());
    };
    let kms = crate::mcp_credentials::Kms { client, key_id };
    let r = read(&kms, team_id, item, applies()).await?;
    if r.needs_seal {
        seal_in_place(dynamo, &kms, settings_table, team_id, &r.key).await;
    }
    Some(r.key)
}

/// The fields a save writes beside the plain key on hosted (none elsewhere,
/// or without a secrets key). A failed seal writes none: the plain key
/// still works and the next read seals it.
pub async fn fields_for_save(team_id: &str, key: &str, now: &str) -> Vec<(&'static str, String)> {
    if !applies() {
        return Vec::new();
    }
    let Some((client, key_id)) = KMS.get() else {
        return Vec::new();
    };
    let kms = crate::mcp_credentials::Kms { client, key_id };
    match sealed_fields(&kms, team_id, key, now).await {
        Ok(f) => f,
        Err(e) => {
            tracing::warn!(team_id, error = %e, "Model key not sealed on save; sealed on the next read");
            Vec::new()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_dynamodb::types::AttributeValue;

    /// Seals by prefixing the context, so a wrong team doesn't open.
    struct Fake;

    #[async_trait::async_trait]
    impl Cipher for Fake {
        async fn encrypt(
            &self,
            context: HashMap<String, String>,
            plaintext: &[u8],
        ) -> Result<Vec<u8>, String> {
            let mut out = format!("{}|{}|", context["team_id"], context["purpose"]).into_bytes();
            out.extend(plaintext.iter().map(|b| b ^ 0x5a));
            Ok(out)
        }
        async fn decrypt(
            &self,
            context: HashMap<String, String>,
            blob: &[u8],
        ) -> Result<Vec<u8>, String> {
            let head = format!("{}|{}|", context["team_id"], context["purpose"]);
            let rest = blob
                .strip_prefix(head.as_bytes())
                .ok_or("wrong encryption context")?;
            Ok(rest.iter().map(|b| b ^ 0x5a).collect())
        }
    }

    const KEY: &str = "sk-ant-api03-EXAMPLEEXAMPLE-wxyz";

    fn item(pairs: &[(&str, &str)]) -> HashMap<String, AttributeValue> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), AttributeValue::S(v.to_string())))
            .collect()
    }

    #[tokio::test]
    async fn a_key_opens_only_for_its_own_team() {
        let sealed = seal(&Fake, "TEAM#acme", KEY).await.unwrap();
        assert!(!sealed.contains("EXAMPLE"), "never stored in the clear");
        assert_eq!(open(&Fake, "TEAM#acme", &sealed).await.unwrap(), KEY);
        assert!(open(&Fake, "TEAM#globex", &sealed).await.is_err());
    }

    #[tokio::test]
    async fn hosted_reads_prefer_the_sealed_copy_and_mark_plain_items() {
        let sealed = seal(&Fake, "TEAM#acme", KEY).await.unwrap();
        // Both fields (this release's saves): the sealed copy is read.
        let both = item(&[(FIELD_PLAIN, "stale-plain"), (FIELD_SEALED, &sealed)]);
        let r = read(&Fake, "TEAM#acme", &both, true).await.unwrap();
        assert_eq!(r.key, KEY);
        assert!(!r.needs_seal);
        // Plain only (saved before): read, and marked for sealing.
        let plain = item(&[(FIELD_PLAIN, KEY)]);
        let r = read(&Fake, "TEAM#acme", &plain, true).await.unwrap();
        assert_eq!(r.key, KEY);
        assert!(r.needs_seal);
        assert!(needs_seal(&plain));
        assert!(!needs_seal(&both));
        // No key at all.
        assert!(read(&Fake, "TEAM#acme", &item(&[]), true).await.is_none());
    }

    #[tokio::test]
    async fn a_sealed_copy_that_wont_open_falls_back_to_the_plain_key() {
        let other = seal(&Fake, "TEAM#globex", KEY).await.unwrap();
        let i = item(&[(FIELD_PLAIN, KEY), (FIELD_SEALED, &other)]);
        let r = read(&Fake, "TEAM#acme", &i, true).await.unwrap();
        assert_eq!(r.key, KEY);
    }

    #[tokio::test]
    async fn self_hosted_reads_the_plain_key_and_seals_nothing() {
        let i = item(&[(FIELD_PLAIN, KEY)]);
        let r = read(&Fake, "TEAM#acme", &i, false).await.unwrap();
        assert_eq!(r.key, KEY);
        assert!(!r.needs_seal);
    }

    #[tokio::test]
    async fn a_save_writes_the_sealed_copy_its_last_four_and_time() {
        let f = sealed_fields(&Fake, "TEAM#acme", KEY, "2026-12-12T10:00:00Z")
            .await
            .unwrap();
        let names: Vec<&str> = f.iter().map(|(k, _)| *k).collect();
        assert_eq!(names, vec![FIELD_SEALED, FIELD_LAST4, FIELD_ADDED_AT]);
        assert_eq!(f[1].1, "wxyz");
        assert_eq!(open(&Fake, "TEAM#acme", &f[0].1).await.unwrap(), KEY);
    }

    #[test]
    fn the_debug_form_never_prints_the_key() {
        let r = Read {
            key: KEY.into(),
            needs_seal: true,
        };
        let shown = format!("{r:?}");
        assert!(!shown.contains("EXAMPLE"), "{shown}");
        assert!(shown.contains("wxyz"));
        assert_eq!(last4("ab"), "ab");
    }
}
