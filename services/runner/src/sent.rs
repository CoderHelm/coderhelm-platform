//! What the person sent to their runs from the live screen, so Up brings it
//! back in the message field. Kept on this machine only, for this person's
//! eyes only.

use std::path::PathBuf;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::home;

/// The most that are kept, over all repositories.
const MOST: usize = 100;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Sent {
    repo: String,
    text: String,
}

pub fn file() -> PathBuf {
    home::state_dir().join("sent.json")
}

fn all() -> Vec<Sent> {
    std::fs::read(file())
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

/// What was sent to the runs of `repo`, oldest first.
pub fn of(repo: &str) -> Vec<String> {
    all()
        .into_iter()
        .filter(|s| s.repo.eq_ignore_ascii_case(repo))
        .map(|s| s.text)
        .collect()
}

/// Keeps `text` as the newest. The same one again right after itself is
/// kept once.
pub fn keep(repo: &str, text: &str) {
    static ONE: Mutex<()> = Mutex::new(());
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let mut v = all();
    let last = v.iter().rfind(|s| s.repo.eq_ignore_ascii_case(repo));
    if last.is_some_and(|s| s.text == text) {
        return;
    }
    v.push(Sent {
        repo: repo.into(),
        text: text.into(),
    });
    v.drain(..v.len().saturating_sub(MOST));
    // A message that was sent stays sent when this can't be written.
    if let Ok(b) = serde_json::to_vec(&v) {
        let _ = home::write_private(&file(), &b);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_last_hundred_are_kept_apart_by_repository() {
        use std::os::unix::fs::PermissionsExt;
        let _h = home::testenv::home("sent");
        assert!(of("fernway/shop").is_empty());
        keep("fernway/shop", "Keep the icon");
        keep("fernway/shop", "Keep the icon");
        keep("fernway/site", "Use the label");
        keep("Fernway/Shop", "Keep the icon");
        assert_eq!(of("fernway/shop"), ["Keep the icon"]);
        assert_eq!(of("fernway/site"), ["Use the label"]);
        for i in 0..150 {
            keep("fernway/shop", &format!("word {i}"));
        }
        let v = of("fernway/shop");
        assert_eq!(
            (v.len(), v[0].as_str(), v[99].as_str()),
            (100, "word 50", "word 149")
        );
        let mode = std::fs::metadata(file()).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        // A file that can't be read is an empty one.
        std::fs::write(file(), "{").unwrap();
        assert!(of("fernway/shop").is_empty());
    }
}
