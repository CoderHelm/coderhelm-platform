//! What a server on this engine takes over from the old copy of a store,
//! when a server on the old engine changed that copy after the move.
//!
//! Decided from three lists of learnings, each an id and a checksum: the old
//! copy as it was when it was last read (`noted`), the old copy now, and the
//! store. Ids are kept, so taking the same thing over twice changes nothing.

use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// Learnings by id, each with [`checksum`].
pub type List = BTreeMap<String, String>;

/// Ids to change in the store.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Plan {
    /// Learned on an old server: added.
    pub add: Vec<String>,
    /// Edited on an old server and not here: replaced by the old copy's.
    pub take: Vec<String>,
    /// Deleted on an old server: deleted.
    pub remove: Vec<String>,
}

impl Plan {
    pub fn len(&self) -> usize {
        self.add.len() + self.take.len() + self.remove.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// What a person or an agent put in a learning, read the same way from both
/// engines. Use counts and what the engine works out (salience, confidence)
/// are left out: reading a store changes them.
pub fn checksum(
    content: &str,
    tags: &[String],
    kind: &str,
    created_at: u64,
    valid_until: Option<u64>,
    embedding: &[f32],
) -> String {
    let mut h = Sha256::new();
    let mut text = |t: &str| {
        h.update((t.len() as u64).to_le_bytes());
        h.update(t.as_bytes());
    };
    text(content);
    text(kind);
    text(&format!("{created_at} {valid_until:?} {}", tags.len()));
    tags.iter().for_each(|t| text(t));
    for x in embedding {
        h.update(x.to_le_bytes());
    }
    hex::encode(&h.finalize()[..12])
}

pub fn plan(noted: &List, old: &List, store: &List) -> Plan {
    let mut p = Plan::default();
    for (id, now) in old {
        match (noted.get(id), store.get(id)) {
            (None, None) => p.add.push(id.clone()),
            // Changed there, and as it was here.
            (Some(was), Some(here)) if was != now && was == here => p.take.push(id.clone()),
            // The same, changed here too, or deleted here.
            _ => {}
        }
    }
    // An old server that started from nothing holds none of the noted ones:
    // that is not somebody deleting them all.
    if noted.keys().any(|id| old.contains_key(id)) {
        p.remove = noted
            .keys()
            .filter(|id| !old.contains_key(*id) && store.contains_key(*id))
            .cloned()
            .collect();
    }
    p
}

#[cfg(test)]
mod tests {
    use super::*;

    fn l(x: &[(&str, &str)]) -> List {
        x.iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect()
    }

    #[test]
    fn each_change_on_an_old_server_is_carried_as_the_table_says() {
        let noted = l(&[
            ("same", "1"),
            ("edited-there", "1"),
            ("edited-both", "1"),
            ("gone-there", "1"),
            ("gone-there-edited-here", "1"),
            ("gone-here", "1"),
            ("gone-here-edited-there", "1"),
        ]);
        let old = l(&[
            ("same", "1"),
            ("edited-there", "2"),
            ("edited-both", "2"),
            ("gone-here", "1"),
            ("gone-here-edited-there", "2"),
            ("new-there", "1"),
        ]);
        let store = l(&[
            ("same", "1"),
            ("edited-there", "1"),
            ("edited-both", "3"),
            ("gone-there", "1"),
            ("gone-there-edited-here", "3"),
            ("new-here", "1"),
        ]);
        let p = plan(&noted, &old, &store);
        assert_eq!(p.add, ["new-there"]);
        assert_eq!(p.take, ["edited-there"]);
        assert_eq!(p.remove, ["gone-there", "gone-there-edited-here"]);

        // Done, and looked at again before the new list was saved: nothing.
        let mut after = store.clone();
        after.insert("new-there".into(), "1".into());
        after.insert("edited-there".into(), "2".into());
        after.remove("gone-there");
        after.remove("gone-there-edited-here");
        assert!(plan(&noted, &old, &after).is_empty());
        assert!(plan(&old, &old, &after).is_empty());
    }

    #[test]
    fn an_old_copy_started_from_nothing_deletes_nothing() {
        let noted = l(&[("a", "1"), ("b", "1")]);
        let store = noted.clone();
        assert_eq!(plan(&noted, &l(&[]), &store), Plan::default());
        let p = plan(&noted, &l(&[("c", "1")]), &store);
        assert_eq!((p.add.len(), p.remove.len()), (1, 0));
        // The last noted one still there: the other was deleted.
        assert_eq!(plan(&noted, &l(&[("a", "1")]), &store).remove, ["b"]);
    }
}
