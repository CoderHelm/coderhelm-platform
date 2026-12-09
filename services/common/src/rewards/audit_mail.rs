//! The weekly check of credited results, as an email people can read.
//!
//! One pure builder from what was checked to the parameters of the
//! `reward_check` and `reward_frozen` templates (`mail::templates`), which
//! lay it out like every other CoderHelm email. Nothing is built when
//! nothing was checked: there is no zero-of-zero email. Each result is named
//! by its pull request (title and number), linked to its CoderHelm page and
//! to GitHub, and says in plain words what was credited and what the check
//! found. Storage keys, timestamps and lists of "not judged" never reach it.

use super::audit::Drift;
use super::earned::Freeze;
use serde_json::{json, Map, Value};

/// How a checked result turned out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Finding {
    /// Credited, and nothing since contradicts it.
    Held,
    /// A person reverted the change.
    Reverted,
    /// An incident was tied to the change.
    Incident,
    /// A person closed it as wrong.
    Closed,
    /// The separate judge disagreed and nothing settled it.
    Disagreed,
    /// The judge disagreed, but the change settled and stands: the outcome
    /// outranks the judge.
    Outranked,
}

impl Finding {
    pub fn code(self) -> &'static str {
        match self {
            Finding::Held => "held",
            Finding::Reverted => "reverted",
            Finding::Incident => "incident",
            Finding::Closed => "closed",
            Finding::Disagreed => "disagreed",
            Finding::Outranked => "outranked",
        }
    }

    /// Whether the credit held.
    pub fn held(self) -> bool {
        matches!(self, Finding::Held | Finding::Outranked)
    }

    fn plain(self) -> &'static str {
        match self {
            Finding::Held => "The check found nothing against the credit.",
            Finding::Reverted => "It was reverted after it merged, so the credit did not hold.",
            Finding::Incident => "An incident was tied to it, so the credit did not hold.",
            Finding::Closed => "A person closed it as wrong, so the credit did not hold.",
            Finding::Disagreed => {
                "A second reading did not agree with the credit, and nothing since has settled it."
            }
            Finding::Outranked => {
                "A second reading disagreed, but the change settled and stands, and that outranks it."
            }
        }
    }

    /// The short reason a headline gives for a result that did not hold.
    fn short(self) -> &'static str {
        match self {
            Finding::Reverted => "reverted after merge",
            Finding::Incident => "tied to an incident",
            Finding::Closed => "closed as wrong",
            Finding::Disagreed => "a second reading disagreed",
            Finding::Held | Finding::Outranked => "held up",
        }
    }
}

/// One checked result, as the email names it.
#[derive(Debug, Clone, PartialEq)]
pub struct Item {
    pub agent: String,
    pub repo: String,
    pub pr: u64,
    /// The pull request's title, when it could be read.
    pub title: String,
    /// Its page in CoderHelm.
    pub page: String,
    /// The pull request on GitHub, when there is one.
    pub pull: String,
    pub finding: Finding,
}

/// How a checked record turned out, from what was kept on it.
pub fn finding_of(r: &super::audit::Record) -> Finding {
    if r.outcome_contradicts {
        return match r.found.as_str() {
            "incident" => Finding::Incident,
            "closed" => Finding::Closed,
            _ => Finding::Reverted,
        };
    }
    match r.judge_agrees {
        Some(false) if r.outcome_stood => Finding::Outranked,
        Some(false) => Finding::Disagreed,
        _ => Finding::Held,
    }
}

/// What an agent was credited for, in plain words.
fn credited(agent: &str) -> &'static str {
    match agent {
        "reviewer" => "Credited for a review finding that a person acted on.",
        "planner" => "Credited for a plan whose tasks people approved.",
        "chat" => "Credited for a plan chat answer.",
        "feedback" => "Credited for follow-up work that merged.",
        "alert_fix" => "Credited for an alert fix that merged.",
        "security_fix" => "Credited for a security fix that merged.",
        _ => "Credited for a change that merged and stayed.",
    }
}

/// Whether text is a storage key or a timestamp and never a name.
fn looks_stored(t: &str) -> bool {
    let l = t.to_lowercase();
    l.contains("review#")
        || l.contains("run:")
        || l.contains("#00")
        || l.contains("+00:00")
        || l.chars().filter(|c| *c == '#').count() > 1
}

/// The name of a result: its title and number, never a key.
pub fn name(it: &Item) -> String {
    let title = it.title.trim();
    match (it.pr, title.is_empty() || looks_stored(title)) {
        (0, true) => "A credited result".to_string(),
        (n, true) => format!("Pull request #{n}"),
        (0, false) => title.to_string(),
        (n, false) => format!("#{n} {title}"),
    }
}

/// The headline: what was checked, what held, what did not, and whether
/// budgets keep moving. A hold on budgets comes first.
pub fn summary(checked: u64, held: u64, items: &[Item], freeze: &Freeze) -> String {
    let bad: Vec<&Item> = items.iter().filter(|i| !i.finding.held()).collect();
    let n_bad = checked.saturating_sub(held);
    let noun = if checked == 1 { "result" } else { "results" };
    let mut s = String::new();
    if freeze.frozen {
        s.push_str("Budgets are held at 1x. ");
    }
    s.push_str(&format!("Checked {checked} credited {noun} this week: "));
    if n_bad == 0 {
        s.push_str(&if checked == 1 {
            "it held up.".to_string()
        } else {
            format!("all {checked} held up.")
        });
    } else {
        let shown: Vec<String> = bad
            .iter()
            .take(3)
            .map(|i| format!("{}, {}", name(i), i.finding.short()))
            .collect();
        let more = if n_bad as usize > shown.len() {
            "; and more"
        } else {
            ""
        };
        s.push_str(&format!(
            "{held} held up, {n_bad} didn't ({}{more}).",
            shown.join("; ")
        ));
    }
    if !freeze.frozen {
        s.push_str(" Budgets keep moving.");
    }
    s
}

/// The email for the week: its template and parameters, or `None` when
/// nothing was checked (nothing is ever sent for zero of zero).
pub fn weekly(
    team: &str,
    d: &Drift,
    freeze: &Freeze,
    hold_starts: bool,
    items: &[Item],
    board_link: &str,
) -> Option<(&'static str, Map<String, Value>)> {
    if d.checked == 0 || items.is_empty() {
        return None;
    }
    // The counts are the check's own totals, never the sample's: a week with
    // more results that did not hold than the list can name still says so.
    let held = d.checked.saturating_sub(d.disagreed + d.contradicted);
    let mut m = Map::new();
    m.insert("team".into(), json!(clip(team, 80)));
    m.insert("checked".into(), json!(d.checked));
    m.insert("held".into(), json!(held));
    m.insert(
        "summary".into(),
        json!(clip(&summary(d.checked, held, items, freeze), 600)),
    );
    m.insert("link".into(), json!(board_link));
    for (i, it) in items
        .iter()
        .take(crate::mail::templates::CHECK_MAX)
        .enumerate()
    {
        let n = i + 1;
        m.insert(format!("chk{n}_title"), json!(clip(&name(it), 200)));
        if !it.repo.is_empty() {
            m.insert(format!("chk{n}_repo"), json!(clip(&it.repo, 100)));
        }
        if !it.page.is_empty() {
            m.insert(format!("chk{n}_link"), json!(it.page));
        }
        if crate::mail::templates::is_pull_link(&it.pull) {
            m.insert(format!("chk{n}_pull"), json!(it.pull));
        }
        m.insert(format!("chk{n}_why"), json!(it.finding.code()));
        m.insert(
            format!("chk{n}_note"),
            json!(clip(
                &format!("{} {}", credited(&it.agent), it.finding.plain()),
                300
            )),
        );
    }
    // The notice that budgets are held goes out once, when the hold starts;
    // the weekly check after it is the ordinary one, and still says first
    // that budgets are held.
    if freeze.frozen && hold_starts {
        m.insert("reason".into(), json!(clip(&freeze_reason(freeze, d), 600)));
        Some(("reward_frozen", m))
    } else {
        Some(("reward_check", m))
    }
}

/// Why budgets are held, in plain words.
pub fn freeze_reason(freeze: &Freeze, d: &Drift) -> String {
    let bad = d.disagreed + d.contradicted;
    let first = freeze
        .reason
        .split(" (")
        .next()
        .unwrap_or("")
        .trim()
        .to_string();
    if first.is_empty() {
        format!(
            "{bad} of {} checked results did not hold up, more than the tolerance allows.",
            d.checked
        )
    } else {
        format!("{first}.")
    }
}

fn clip(s: &str, max: usize) -> String {
    crate::mail::templates::fit(s.trim(), max)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mail::templates::{check, render};

    const APP: &str = "https://helm.example.org";

    fn item(pr: u64, title: &str, finding: Finding) -> Item {
        Item {
            agent: "coder".into(),
            repo: "acme/web".into(),
            pr,
            title: title.into(),
            page: format!("{APP}/runs/detail?id=r{pr}"),
            pull: format!("https://github.com/acme/web/pull/{pr}"),
            finding,
        }
    }

    fn drift(checked: u64) -> Drift {
        Drift {
            judged: checked,
            disagreed: 0,
            outranked: 0,
            contradicted: 0,
            checked,
            rate: 0.0,
            lower: 0.0,
        }
    }

    fn render_of(template: &str, params: &Map<String, Value>) -> crate::mail::templates::Rendered {
        let hosts = vec!["helm.example.org".to_string()];
        let (t, v) =
            check(template, params, &hosts, true).unwrap_or_else(|e| panic!("{template}: {e:?}"));
        render(t, &v, "helm.example.org", None, Some("Acme"))
    }

    #[test]
    fn nothing_checked_sends_nothing() {
        let none = weekly(
            "Acme",
            &drift(0),
            &Freeze::default(),
            false,
            &[],
            &format!("{APP}/learning/"),
        );
        assert!(none.is_none());
        // Items without a count, or a count without items, send nothing either.
        assert!(weekly(
            "Acme",
            &drift(0),
            &Freeze::default(),
            false,
            &[item(1, "x", Finding::Held)],
            APP
        )
        .is_none());
        assert!(weekly("Acme", &drift(4), &Freeze::default(), false, &[], APP).is_none());
    }

    #[test]
    fn all_held_up_reads_in_one_line_and_lists_each_result() {
        let items = vec![
            item(101, "Retry the webhook send on timeout", Finding::Held),
            item(102, "Show the gift wrap option at checkout", Finding::Held),
        ];
        let (template, p) = weekly(
            "Acme Books",
            &drift(12),
            &Freeze::default(),
            false,
            &items,
            &format!("{APP}/learning/"),
        )
        .unwrap();
        assert_eq!(template, "reward_check");
        let r = render_of(template, &p);
        assert_eq!(
            r.subject,
            "Acme CoderHelm: weekly check: 12 of 12 credited results held up"
        );
        assert!(
            r.text.contains(
                "Checked 12 credited results this week: all 12 held up. Budgets keep moving."
            ),
            "{}",
            r.text
        );
        assert!(r.text.contains("#101 Retry the webhook send on timeout"));
        assert!(r
            .text
            .contains("On GitHub: https://github.com/acme/web/pull/101"));
        assert!(r
            .text
            .contains("https://helm.example.org/runs/detail?id=r101"));
        assert!(r
            .text
            .contains("a separate Claude model in a clean context"));
        assert!(r.html.contains("The pull request on GitHub"));
        assert!(r.html.contains("Held up"));
    }

    #[test]
    fn a_result_that_did_not_hold_is_named_in_the_headline() {
        let items = vec![
            item(123, "Cache the price lookup", Finding::Reverted),
            item(124, "Fix the paperback price rounding", Finding::Held),
        ];
        let mut d = drift(12);
        d.contradicted = 1;
        let (template, p) = weekly(
            "Acme",
            &d,
            &Freeze::default(),
            false,
            &items,
            &format!("{APP}/learning/"),
        )
        .unwrap();
        let r = render_of(template, &p);
        assert!(
            r.text.contains("Checked 12 credited results this week: 11 held up, 1 didn't (#123 Cache the price lookup, reverted after merge). Budgets keep moving."),
            "{}",
            r.text
        );
        assert!(r
            .text
            .contains("It was reverted after it merged, so the credit did not hold."));
        assert!(r.html.contains("Did not hold up: reverted"));
    }

    #[test]
    fn the_headline_counts_the_whole_check_not_the_names_it_lists() {
        let items = vec![item(7, "Drop the old cache key", Finding::Incident)];
        let mut d = drift(24);
        d.contradicted = 9;
        let held = d.checked - d.contradicted;
        let text = summary(d.checked, held, &items, &Freeze::default());
        assert!(
            text.starts_with("Checked 24 credited results this week: 15 held up, 9 didn't (#7 Drop the old cache key, tied to an incident; and more)."),
            "{text}"
        );
        let (_, p) = weekly("Acme", &d, &Freeze::default(), false, &items, APP).unwrap();
        assert_eq!(p["held"], 15);
    }

    #[test]
    fn a_hold_on_budgets_comes_first_with_the_reason_and_the_link_to_lift_it() {
        let freeze = Freeze {
            frozen: true,
            reason: "9 of 24 independently checked results disagreed with the credit (at least 20% with 95% confidence; the tolerance is 25%)".into(),
            since: "2026-12-09T00:00:00Z".into(),
        };
        let mut d = drift(24);
        d.contradicted = 9;
        let items = vec![item(7, "Drop the old cache key", Finding::Incident)];
        let (template, p) = weekly(
            "Acme",
            &d,
            &freeze,
            true,
            &items,
            &format!("{APP}/learning/"),
        )
        .unwrap();
        assert_eq!(template, "reward_frozen");
        let r = render_of(template, &p);
        assert!(
            r.text.starts_with("Agent budgets are held at 1x\nAcme"),
            "{}",
            r.text
        );
        let body = &r.text;
        let reason = body
            .find("9 of 24 independently checked results disagreed")
            .unwrap();
        let list = body.find("WHAT WAS CHECKED").unwrap();
        assert!(reason < list);
        assert!(body
            .contains("Review the results and lift the hold: https://helm.example.org/learning/"));
        assert!(!body.contains("95% confidence"));
        assert!(body.contains("An incident was tied to it"));
    }

    #[test]
    fn no_storage_key_or_timestamp_can_reach_an_email() {
        let dirty = [
            "review:REVIEW#CoderHelm/coderhelm-platform#001005#2026-12-06T22:27:49.548268808+00:00",
            "run:01HZ0000000000",
            "REVIEW#a/b#001005",
        ];
        for t in dirty {
            let items = vec![item(1005, t, Finding::Held)];
            let (template, p) =
                weekly("Acme", &drift(3), &Freeze::default(), false, &items, APP).unwrap();
            let r = render_of(template, &p);
            for part in [&r.subject, &r.text, &r.html] {
                for bad in ["REVIEW#", "#00", "+00:00", "run:", ".548268808"] {
                    assert!(!part.contains(bad), "{bad} in {part}");
                }
            }
            assert!(r.text.contains("Pull request #1005"));
        }
        // And nothing says "not judged".
        let items = vec![item(1, "A change", Finding::Held)];
        let (template, p) =
            weekly("Acme", &drift(1), &Freeze::default(), false, &items, APP).unwrap();
        let r = render_of(template, &p);
        assert!(!r.text.to_lowercase().contains("not judged"));
        assert!(!r.text.contains("different family"));
    }

    #[test]
    fn only_a_real_pull_request_address_is_linked_to_github() {
        use crate::mail::templates::is_pull_link;
        assert!(is_pull_link("https://github.com/acme/web/pull/12"));
        for bad in [
            "https://github.com/acme/web/issues/12",
            "https://evil.example/acme/web/pull/12",
            "https://github.com/acme/web/pull/12/files",
            "http://github.com/acme/web/pull/12",
            "https://github.com/acme/web/pull/x",
            "https://github.com/acme/web/pull/12?x=https://evil.example",
        ] {
            assert!(!is_pull_link(bad), "{bad}");
        }
        let mut it = item(5, "A change", Finding::Held);
        it.pull = "https://evil.example/x".into();
        let (_, p) = weekly("Acme", &drift(1), &Freeze::default(), false, &[it], APP).unwrap();
        assert!(!p.contains_key("chk1_pull"));
    }
}
