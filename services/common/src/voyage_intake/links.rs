//! Sources read through the team's connected services, and what already
//! exists that a breakdown must not repeat.
//!
//! - Jira tickets and epics through the CoderHelm Jira app (`get_issues`):
//!   each ticket a section anchored at its key, its "blocks" links read as
//!   order. Items made from them link the ticket; nothing is copied.
//! - Google Docs and Confluence through the team's knowledge data sources:
//!   the synced page whose address matches.
//! - Figma through the team's Figma MCP server (frames and names).
//! - Open Jira tickets, open pull requests and Navigator's sprint work, for
//!   duplicates and overlaps.

use std::collections::BTreeSet;

use serde_json::Value;

use super::breakdown::Existing;
use super::extract::Section;
use crate::course_model::Condition;
use crate::voyage::{Dep, Item, Requirement, TicketLink};

/// A Jira key in a source's name or link ("ACME-12", "Epic ACME-511",
/// ".../browse/ACME-12").
pub fn jira_key(s: &str) -> Option<String> {
    s.split(|c: char| !(c.is_ascii_alphanumeric() || c == '-'))
        .rev()
        .find(|w| {
            let Some((p, n)) = w.split_once('-') else {
                return false;
            };
            p.len() >= 2
                && p.chars().next().is_some_and(|c| c.is_ascii_uppercase())
                && p.chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
                && !n.is_empty()
                && n.chars().all(|c| c.is_ascii_digit())
        })
        .map(str::to_string)
}

/// What the Jira app returned for some keys: one section per ticket, and the
/// order its "blocks" links say (`(first, then)`).
pub fn jira_read(body: &Value) -> (Vec<Section>, Vec<(String, String)>) {
    let mut sections = Vec::new();
    let mut order: Vec<(String, String)> = Vec::new();
    for i in body["issues"].as_array().into_iter().flatten() {
        let Some(key) = i["key"].as_str() else {
            continue;
        };
        let mut text = i["summary"].as_str().unwrap_or("").trim().to_string();
        let d = i["description"].as_str().unwrap_or("").trim();
        if !d.is_empty() {
            text.push_str("\n\n");
            text.push_str(d);
        }
        sections.push(Section {
            anchor: key.to_string(),
            text,
        });
        for l in i["linked"].as_array().into_iter().flatten() {
            let (Some(other), Some(rel)) = (l["key"].as_str(), l["relation"].as_str()) else {
                continue;
            };
            let pair = match rel.trim() {
                "blocks" => (key.to_string(), other.to_string()),
                "is blocked by" => (other.to_string(), key.to_string()),
                _ => continue,
            };
            if !order.contains(&pair) {
                order.push(pair);
            }
        }
    }
    (sections, order)
}

/// Open tickets from a Jira read, as things an item may duplicate.
pub fn open_tickets(body: &Value, site: &str) -> Vec<Existing> {
    body["issues"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|i| i["status_category"].as_str().unwrap_or("") != "done")
        .filter_map(|i| {
            let key = i["key"].as_str()?.to_string();
            Some(Existing {
                kind: "ticket".into(),
                url: if site.is_empty() {
                    String::new()
                } else {
                    format!("{}/browse/{key}", site.trim_end_matches('/'))
                },
                key,
                title: i["summary"].as_str().unwrap_or("").to_string(),
                ..Default::default()
            })
        })
        .collect()
}

/// Open pull requests (GitHub's list), as things an item may duplicate.
pub fn open_pulls(repo: &str, list: &Value) -> Vec<Existing> {
    list.as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| {
            let n = p["number"].as_u64()?;
            Some(Existing {
                kind: "pr".into(),
                key: format!("{repo}#{n}"),
                title: p["title"].as_str().unwrap_or("").to_string(),
                url: p["html_url"].as_str().unwrap_or("").to_string(),
                repo: repo.to_string(),
                files: Vec::new(),
            })
        })
        .collect()
}

/// Navigator's sprint work with the files each ticket changes (its stored
/// facts), for overlaps.
pub fn sprint_work(facts: &[crate::course_facts::ChangeFacts]) -> Vec<Existing> {
    facts
        .iter()
        .filter(|f| !f.item.is_empty() && !f.files.is_empty())
        .map(|f| Existing {
            kind: "sprint".into(),
            key: f.item.clone(),
            title: String::new(),
            url: String::new(),
            repo: f.files[0].repo.clone(),
            files: f.files.iter().map(|x| x.path.clone()).collect(),
        })
        .collect()
}

/// Items made from Jira tickets link them (linked, not copied), and the
/// tickets' "blocks" links become order between those items.
pub fn link_tickets(
    items: &mut [Item],
    reqs: &[Requirement],
    jira_keys: &BTreeSet<String>,
    order: &[(String, String)],
    site: &str,
) -> usize {
    let key_of_req = |rid: &str| {
        reqs.iter()
            .find(|r| r.id == rid && jira_keys.contains(&r.anchor))
            .map(|r| r.anchor.clone())
    };
    let mut item_of_key: Vec<(String, String)> = Vec::new();
    for it in items.iter_mut() {
        if it.ticket.is_some() {
            continue;
        }
        let Some(key) = it.covers.iter().find_map(|c| key_of_req(c)) else {
            continue;
        };
        if item_of_key.iter().any(|(k, _)| *k == key) {
            continue;
        }
        it.ticket = Some(TicketLink {
            tracker: "jira".into(),
            key: key.clone(),
            url: if site.is_empty() {
                String::new()
            } else {
                format!("{}/browse/{key}", site.trim_end_matches('/'))
            },
            linked: true,
        });
        item_of_key.push((key, it.id.clone()));
    }
    let mut added = 0;
    for (first, then) in order {
        let (Some(a), Some(b)) = (
            item_of_key
                .iter()
                .find(|(k, _)| k == first)
                .map(|x| x.1.clone()),
            item_of_key
                .iter()
                .find(|(k, _)| k == then)
                .map(|x| x.1.clone()),
        ) else {
            continue;
        };
        if let Some(it) = items.iter_mut().find(|i| i.id == b) {
            if !it.depends_on.iter().any(|d| d.item == a) {
                it.depends_on.push(Dep {
                    item: a,
                    condition: Condition::Merged,
                    why: format!("In Jira, {first} blocks {then}."),
                });
                added += 1;
            }
        }
    }
    added
}

/// Whether a synced page is the one a link names: the same address, or the
/// page's id inside the link.
pub fn doc_matches(link: &str, page_url: &str, external_id: &str) -> bool {
    let norm = |s: &str| {
        s.trim()
            .trim_end_matches('/')
            .split(['?', '#'])
            .next()
            .unwrap_or("")
            .to_ascii_lowercase()
    };
    let l = norm(link);
    if l.is_empty() {
        return false;
    }
    (!page_url.is_empty() && norm(page_url) == l)
        || (external_id.len() >= 6 && l.contains(&external_id.to_ascii_lowercase()))
}

/// A Figma link's file key and node id (`node-id=1-2` as `1:2`).
pub fn figma_target(url: &str) -> Option<(String, Option<String>)> {
    let u = url::Url::parse(url.trim()).ok()?;
    let mut parts = u.path_segments()?;
    let kind = parts.next()?;
    if !matches!(kind, "file" | "design" | "proto" | "board") {
        return None;
    }
    let key = parts.next()?.to_string();
    if key.is_empty() {
        return None;
    }
    let node = u
        .query_pairs()
        .find(|(k, _)| k == "node-id")
        .map(|(_, v)| v.replace('-', ":"));
    Some((key, node))
}

/// What a Figma MCP answer says, as sections: one per frame line when it
/// names frames, else paragraphs.
pub fn figma_sections(text: &str) -> Vec<Section> {
    let mut out: Vec<Section> = Vec::new();
    for (i, p) in text
        .split("\n\n")
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .enumerate()
    {
        let first = p.lines().next().unwrap_or("").trim();
        let anchor = if first.len() <= 80 && !first.is_empty() {
            format!("Figma: {first}")
        } else {
            format!("Figma ¶{}", i + 1)
        };
        out.push(Section {
            anchor,
            text: p.to_string(),
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn jira_keys_and_reads() {
        assert_eq!(jira_key("ACME-12").as_deref(), Some("ACME-12"));
        assert_eq!(jira_key("Epic ACME-511").as_deref(), Some("ACME-511"));
        assert_eq!(
            jira_key("https://acme.atlassian.net/browse/ACME-517").as_deref(),
            Some("ACME-517")
        );
        assert_eq!(jira_key("saved addresses"), None);
        let body = json!({"issues": [
            {"key": "ACME-12", "summary": "Store saved addresses", "description": "Shoppers can save up to 5 addresses.",
             "status_category": "indeterminate",
             "linked": [{"key": "ACME-13", "relation": "blocks"}, {"key": "ACME-9", "relation": "relates to"}]},
            {"key": "ACME-13", "summary": "Pick an address at checkout", "description": "", "status_category": "done",
             "linked": [{"key": "ACME-12", "relation": "is blocked by"}]}
        ]});
        let (secs, order) = jira_read(&body);
        assert_eq!(secs.len(), 2);
        assert_eq!(secs[0].anchor, "ACME-12");
        assert!(secs[0].text.contains("up to 5"));
        assert_eq!(order, vec![("ACME-12".to_string(), "ACME-13".to_string())]);
        let open = open_tickets(&body, "https://acme.atlassian.net");
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].url, "https://acme.atlassian.net/browse/ACME-12");
    }

    #[test]
    fn items_from_tickets_link_them_and_keep_their_order() {
        let mk = |id: &str, covers: &[&str]| -> Item {
            let mut i: Item = serde_json::from_value(json!({
                "id": id, "n": "1.1", "key": "", "milestone_id": "m", "title": id, "repo": "acme/web"
            }))
            .unwrap();
            i.covers = covers.iter().map(|c| c.to_string()).collect();
            i
        };
        let mut items = vec![mk("a", &["R1"]), mk("b", &["R2"]), mk("c", &["R3"])];
        let req = |id: &str, anchor: &str| Requirement {
            id: id.into(),
            text: "x".into(),
            source_id: "s".into(),
            anchor: anchor.into(),
            covered_by: vec![],
        };
        let reqs = vec![req("R1", "ACME-12"), req("R2", "ACME-13"), req("R3", "§2")];
        let keys: BTreeSet<String> = ["ACME-12".into(), "ACME-13".into()].into();
        let n = link_tickets(
            &mut items,
            &reqs,
            &keys,
            &[("ACME-12".into(), "ACME-13".into())],
            "https://acme.atlassian.net",
        );
        assert_eq!(n, 1);
        let t = items[0].ticket.as_ref().unwrap();
        assert!(t.linked);
        assert_eq!(t.key, "ACME-12");
        assert_eq!(items[1].depends_on[0].item, "a");
        assert!(items[1].depends_on[0].why.contains("blocks"));
        assert!(items[2].ticket.is_none());
    }

    #[test]
    fn pulls_sprint_docs_and_figma() {
        let p = open_pulls(
            "acme/web",
            &json!([{"number": 846, "title": "Address picker", "html_url": "https://github.com/acme/web/pull/846"}]),
        );
        assert_eq!(p[0].key, "acme/web#846");
        let f = crate::course_facts::ChangeFacts {
            item: "ACME-40".into(),
            files: vec![crate::course_facts::FileRef {
                repo: "acme/web".into(),
                path: "src/checkout/ShippingStep.tsx".into(),
            }],
            ..Default::default()
        };
        let s = sprint_work(&[f, Default::default()]);
        assert_eq!(s.len(), 1);
        assert_eq!(s[0].kind, "sprint");
        assert_eq!(
            s[0].files,
            vec!["src/checkout/ShippingStep.tsx".to_string()]
        );

        assert!(doc_matches(
            "https://docs.google.com/document/d/1AbCdEfGh/edit?usp=sharing",
            "",
            "1AbCdEfGh"
        ));
        assert!(doc_matches(
            "https://acme.atlassian.net/wiki/spaces/X/pages/123456/Spec/",
            "https://acme.atlassian.net/wiki/spaces/X/pages/123456/Spec",
            ""
        ));
        assert!(!doc_matches(
            "https://docs.google.com/document/d/zzz",
            "",
            "1AbCdEfGh"
        ));

        assert_eq!(
            figma_target("https://www.figma.com/design/AbC123/Checkout?node-id=4-21"),
            Some(("AbC123".into(), Some("4:21".into())))
        );
        assert_eq!(figma_target("https://www.figma.com/"), None);
        let secs =
            figma_sections("Shipping, saved\nA list of saved addresses.\n\nShipping, new\nA form.");
        assert_eq!(secs[0].anchor, "Figma: Shipping, saved");
        assert_eq!(secs.len(), 2);
    }
}
