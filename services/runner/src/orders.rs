//! What the person at this machine tells a run that works on it, straight
//! to the runner: interrupt, go on, or a message the server already holds.
//! The daemon hears the server every half a minute; someone who presses a
//! key waits for none of that, nor for a connection. Each order is a small
//! private file under `~/.coderhelm/state/orders/<run>`, which the round's
//! loop takes in order, each once.

use std::path::PathBuf;

use runner_api::steer::Steer;
use serde::{Deserialize, Serialize};

use crate::home;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Order {
    /// End this turn, keep the work, wait for the person.
    Interrupt,
    /// Go on without a message.
    GoOn,
    /// A message. `now`: read at once, not after the tool that runs.
    Say {
        message: Box<Steer>,
        #[serde(default)]
        now: bool,
    },
    /// Its person took it over: stop now and keep the copy for them.
    HandOver,
}

fn dir(run: &str) -> PathBuf {
    let safe: String = run
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .collect();
    home::state_dir().join("orders").join(safe)
}

/// Hands `o` to the round of `run` on this machine.
pub fn give(run: &str, o: &Order) -> std::io::Result<()> {
    let d = dir(run);
    home::private_dir(&d)?;
    let name = format!(
        "{:020}-{:08x}",
        chrono::Utc::now().timestamp_micros(),
        rand::random::<u32>()
    );
    // Written whole before it has the name the round looks for.
    let part = d.join(format!("{name}.part"));
    home::write_private(&part, &serde_json::to_vec(o)?)?;
    std::fs::rename(part, d.join(format!("{name}.json")))
}

/// The orders given since the last look, oldest first.
pub fn take(run: &str) -> Vec<Order> {
    let Ok(entries) = std::fs::read_dir(dir(run)) else {
        return Vec::new();
    };
    let mut files: Vec<PathBuf> = entries
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .collect();
    files.sort();
    files
        .iter()
        .filter_map(|p| {
            let b = std::fs::read(p).ok();
            home::remove(p);
            serde_json::from_slice(&b?).ok()
        })
        .collect()
}

/// Whether its person took `run` over and wants it stopped at once. The
/// order stays: whoever stops the round reads it here.
pub fn hand_over(run: &str) -> bool {
    std::fs::read_dir(dir(run)).is_ok_and(|rd| {
        rd.flatten()
            .filter(|e| e.path().extension().is_some_and(|x| x == "json"))
            .filter_map(|e| serde_json::from_slice(&std::fs::read(e.path()).ok()?).ok())
            .any(|o: Order| o == Order::HandOver)
    })
}

/// Forgets what was given: the round starts or ended.
pub fn clear(run: &str) {
    home::remove(&dir(run));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orders_come_once_and_in_order() {
        let _h = home::testenv::home("orders");
        assert!(take("r1").is_empty());
        let m = Order::Say {
            message: Box::new(Steer {
                id: "m1".into(),
                at: String::new(),
                by_name: "Priya".into(),
                source: "cli".into(),
                text: "Keep the icon".into(),
            }),
            now: true,
        };
        give("r1", &Order::Interrupt).unwrap();
        give("r1", &m).unwrap();
        give("r2", &Order::GoOn).unwrap();
        assert_eq!(take("r1"), [Order::Interrupt, m]);
        assert!(take("r1").is_empty());
        assert!(!hand_over("r2"));
        give("r2", &Order::HandOver).unwrap();
        assert!(hand_over("r2") && hand_over("r2"));
        clear("r2");
        assert!(take("r2").is_empty());
    }
}
