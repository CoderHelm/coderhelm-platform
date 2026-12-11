//! The weekly check of CoderHelm's changes, as an email people can read.
//!
//! One pure builder from what was checked to the parameters of the
//! `reward_check` and `reward_frozen` templates (`mail::templates`). It is
//! about what went wrong: each change that went wrong, named by its pull
//! request, with what happened to it and what CoderHelm did about it. What
//! was fine is one count. Nothing is built when nothing went wrong, and no
//! storage key, timestamp or word about how the check works reaches it.

use super::audit::Drift;
use super::earned::Freeze;
use super::event::{RewardEvent, RewardKind};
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

    /// Whether something happened to the change: a revert, an incident or a
    /// close. Only these are emailed; a second reading that disagreed, with
    /// nothing since, stays on the Learning page.
    pub fn went_wrong(self) -> bool {
        matches!(
            self,
            Finding::Reverted | Finding::Incident | Finding::Closed
        )
    }

    /// The verb a headline uses ("was reverted").
    fn verb(self) -> &'static str {
        match self {
            Finding::Reverted => "was reverted",
            Finding::Incident => "caused an incident",
            Finding::Closed => "was closed as wrong",
            Finding::Held | Finding::Outranked | Finding::Disagreed => "was fine",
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
    /// When it happened, as people say it ("Dec 9"); empty when unknown.
    pub when: String,
    /// The pull request that reverted it (0 when unknown).
    pub by: u64,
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

/// When the change was reverted, tied to an incident or closed, and the
/// pull request that reverted it, from the unit's events: the date as
/// people say it ("Dec 9") and the number (0 when none says).
pub fn what_happened(events: &[RewardEvent], unit: &str) -> (String, u64) {
    let hit = events
        .iter()
        .filter(|e| {
            matches!(
                e.kind,
                Some(
                    RewardKind::PrReverted
                        | RewardKind::IncidentLinked
                        | RewardKind::PrClosedUnmerged
                )
            ) && super::ledger::unit_of(e) == unit
        })
        .max_by(|a, b| a.at.cmp(&b.at));
    let Some(e) = hit else {
        return (String::new(), 0);
    };
    let when = chrono::DateTime::parse_from_rfc3339(&e.at)
        .map(|t| t.format("%b %-d").to_string())
        .unwrap_or_default();
    // "PR #223 was reverted by #230".
    let by = e
        .detail
        .rsplit_once("by #")
        .and_then(|(_, n)| {
            n.chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
                .parse()
                .ok()
        })
        .unwrap_or(0);
    (when, by)
}

/// What happened to it, in one line.
pub fn note(it: &Item) -> String {
    let on = if it.when.is_empty() {
        String::new()
    } else {
        format!(" on {}", it.when)
    };
    match it.finding {
        Finding::Reverted if it.by > 0 => format!("Reverted{on} by #{}.", it.by),
        Finding::Reverted if on.is_empty() => "Reverted after it merged.".to_string(),
        Finding::Reverted => format!("Reverted{on}."),
        Finding::Incident => format!("An incident was tied to it{on}."),
        Finding::Closed => format!("Closed as wrong{on}."),
        Finding::Held | Finding::Outranked | Finding::Disagreed => String::new(),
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

/// The name of a result: its number and title, never a key.
pub fn name(it: &Item) -> String {
    let title = it.title.trim();
    match (it.pr, title.is_empty() || looks_stored(title)) {
        (0, true) => "A change".to_string(),
        (n, true) => format!("Pull request #{n}"),
        (0, false) => title.to_string(),
        (n, false) => format!("#{n} {title}"),
    }
}

/// "The other 11 checked were fine."
fn fine_line(fine: u64) -> String {
    match fine {
        0 => String::new(),
        1 => " The other one checked was fine.".to_string(),
        n => format!(" The other {n} checked were fine."),
    }
}

/// The line mail apps show next to the subject.
pub fn summary(bad: u64, fine: u64, problems: &[&Item]) -> String {
    let head = match (bad, problems.first()) {
        (0 | 1, Some(it)) => {
            let on = if it.when.is_empty() {
                String::new()
            } else {
                format!(" on {}", it.when)
            };
            format!("{} {}{on}.", name(it), it.finding.verb())
        }
        (n, _) => format!("{n} changes went wrong this week."),
    };
    format!("{head}{}", fine_line(fine))
}

/// The email: its template and parameters, or `None` when nothing went
/// wrong (nothing is sent for a week where every change was fine). When a
/// hold on budgets starts, it is that email, with the same list.
pub fn weekly(
    team: &str,
    d: &Drift,
    freeze: &Freeze,
    hold_starts: bool,
    items: &[Item],
    board_link: &str,
) -> Option<(&'static str, Map<String, Value>)> {
    let problems: Vec<&Item> = items.iter().filter(|i| i.finding.went_wrong()).collect();
    let frozen = freeze.frozen && hold_starts;
    if d.checked == 0 || (problems.is_empty() && !frozen) {
        return None;
    }
    // The counts are the check's own totals, never the sample's: a week with
    // more problems than the list names still says so.
    // Only what happened to a change counts as wrong here: a second reading
    // that disagreed is not something a person has to know about.
    let bad = d.contradicted.max(problems.len() as u64);
    let fine = d.checked.saturating_sub(bad);
    let mut m = Map::new();
    m.insert("team".into(), json!(clip(team, 80)));
    m.insert("checked".into(), json!(d.checked));
    m.insert("held".into(), json!(fine));
    m.insert("bad".into(), json!(bad));
    m.insert(
        "summary".into(),
        json!(clip(&summary(bad, fine, &problems), 600)),
    );
    let single = bad == 1 && problems.len() == 1;
    if let Some(first) = problems.first() {
        m.insert(
            "lead".into(),
            json!(if single {
                first.finding.code()
            } else {
                "several"
            }),
        );
        if single && first.pr > 0 {
            m.insert("lead_pr".into(), json!(first.pr));
        }
    }
    // The one button: the run when there is one change to look at, else
    // the page that lists them.
    let link = match problems.first() {
        Some(it) if single && !frozen && !it.page.is_empty() => it.page.clone(),
        _ => board_link.to_string(),
    };
    m.insert("link".into(), json!(link));
    for (i, it) in problems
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
        m.insert(format!("chk{n}_note"), json!(clip(&note(it), 300)));
    }
    if frozen {
        m.insert("reason".into(), json!(clip(&freeze_reason(d), 600)));
        Some(("reward_frozen", m))
    } else {
        Some(("reward_check", m))
    }
}

/// Why budgets are held, in plain words.
pub fn freeze_reason(d: &Drift) -> String {
    let bad = d.disagreed + d.contradicted;
    let noun = if d.checked == 1 { "change" } else { "changes" };
    format!(
        "{bad} of the {} {noun} CoderHelm checked lately fell short, more than it allows itself.",
        d.checked
    )
}

fn clip(s: &str, max: usize) -> String {
    crate::mail::templates::fit(s.trim(), max)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mail::templates::{check, get, render, render_own};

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
            when: if finding.held() {
                String::new()
            } else {
                "Dec 9".into()
            },
            by: if finding == Finding::Reverted {
                pr + 7
            } else {
                0
            },
        }
    }

    fn drift(checked: u64, contradicted: u64) -> Drift {
        Drift {
            judged: checked,
            disagreed: 0,
            outranked: 0,
            contradicted,
            checked,
            rate: 0.0,
            lower: 0.0,
        }
    }

    fn relayed(template: &str, params: &Map<String, Value>) -> crate::mail::templates::Rendered {
        let hosts = vec!["helm.example.org".to_string()];
        let (t, v) =
            check(template, params, &hosts, true).unwrap_or_else(|e| panic!("{template}: {e:?}"));
        render(t, &v, "helm.example.org", None, Some("Acme"))
    }

    fn own(template: &str, params: &Map<String, Value>) -> crate::mail::templates::Rendered {
        let hosts = vec!["helm.example.org".to_string()];
        let (t, v) = check(template, params, &hosts, false).unwrap();
        render_own(t, &v, "helm.example.org", true)
    }

    #[test]
    fn nothing_wrong_sends_nothing() {
        let link = format!("{APP}/learning/");
        assert!(weekly("Acme", &drift(0, 0), &Freeze::default(), false, &[], &link).is_none());
        // Every change fine: no email, however many were checked.
        let fine = vec![
            item(1, "A change", Finding::Held),
            item(2, "Another", Finding::Outranked),
        ];
        assert!(weekly(
            "Acme",
            &drift(12, 0),
            &Freeze::default(),
            false,
            &fine,
            &link
        )
        .is_none());
        assert!(weekly("Acme", &drift(4, 1), &Freeze::default(), false, &[], &link).is_none());
    }

    #[test]
    fn one_reverted_change_leads_and_the_fine_ones_are_one_line() {
        let items = vec![
            item(
                223,
                "Cache the price lookup for a minute",
                Finding::Reverted,
            ),
            item(214, "Show the gift wrap option at checkout", Finding::Held),
            item(219, "Retry the webhook send on a timeout", Finding::Held),
        ];
        let (template, p) = weekly(
            "Acme Books",
            &drift(12, 1),
            &Freeze::default(),
            false,
            &items,
            &format!("{APP}/learning/"),
        )
        .unwrap();
        assert_eq!(template, "reward_check");
        let r = relayed(template, &p);
        assert_eq!(r.subject, "Acme CoderHelm: a change was reverted (#223)");
        let o = own(template, &p);
        assert_eq!(
            o.subject,
            "A CoderHelm change was reverted: #223 Cache the price lookup for a minute"
        );
        for r in [&r, &o] {
            assert!(
                r.text.starts_with("A change was reverted\nAcme Books"),
                "{}",
                r.text
            );
            assert!(r.text.contains("Reverted on Dec 9 by #230."), "{}", r.text);
            assert!(r
                .text
                .contains("lowered its own budget for this kind of change"));
            assert!(
                r.text.contains("The other 11 checked were fine."),
                "{}",
                r.text
            );
            // Only the problem is listed.
            assert!(!r.text.contains("gift wrap"), "{}", r.text);
            assert!(!r.html.contains("Held up"));
            // One button, to the run.
            assert!(r
                .text
                .contains("Open the run: https://helm.example.org/runs/detail?id=r223"));
            assert_eq!(r.html.matches("Open the run").count(), 1, "{}", r.html);
            // The title links to the pull request.
            assert!(r
                .html
                .contains("href=\"https://github.com/acme/web/pull/223\""));
            // Red for what went wrong.
            assert!(r.html.contains("chip-bad"));
            for gone in [
                "credited",
                "held up",
                "Budgets keep moving",
                "strategy board",
                "Claude model",
                "clean context",
                "random",
                "different family",
                "not judged",
            ] {
                assert!(!r.text.contains(gone), "{gone} in {}", r.text);
            }
        }
    }

    #[test]
    fn several_problems_each_get_a_card_and_a_second_reading_is_left_out() {
        let mut d = drift(14, 2);
        d.disagreed = 1;
        let items = vec![
            item(
                223,
                "Cache the price lookup for a minute",
                Finding::Reverted,
            ),
            item(7, "Drop the old cache key", Finding::Incident),
            item(9, "Rename the cart total", Finding::Disagreed),
            item(214, "Show the gift wrap option", Finding::Held),
        ];
        let (template, p) = weekly(
            "Acme",
            &d,
            &Freeze::default(),
            false,
            &items,
            &format!("{APP}/learning/"),
        )
        .unwrap();
        let r = relayed(template, &p);
        assert_eq!(r.subject, "Acme CoderHelm: 2 changes went wrong this week");
        assert!(
            r.text.starts_with("2 changes went wrong\nAcme"),
            "{}",
            r.text
        );
        // A second reading that disagreed, with nothing since, is not
        // something that went wrong: no card, no words about it.
        assert!(!r.text.contains("Rename the cart total"), "{}", r.text);
        assert!(!r.text.to_lowercase().contains("second look"), "{}", r.text);
        assert!(r.text.contains("An incident was tied to it on Dec 9."));
        assert!(r
            .text
            .contains("Review these changes: https://helm.example.org/learning/"));
        // Each card has its own run link.
        assert_eq!(r.html.matches(">Open the run<").count(), 2, "{}", r.html);
        assert!(
            r.text.contains("The other 12 checked were fine."),
            "{}",
            r.text
        );
    }

    #[test]
    fn a_week_with_only_a_second_reading_against_sends_nothing() {
        let mut d = drift(12, 0);
        d.disagreed = 2;
        let items = vec![item(9, "Rename the cart total", Finding::Disagreed)];
        assert!(weekly("Acme", &d, &Freeze::default(), false, &items, APP).is_none());
    }

    #[test]
    fn the_counts_are_the_whole_check_not_the_names_listed() {
        let items = vec![item(7, "Drop the old cache key", Finding::Incident)];
        let d = drift(24, 9);
        let (_, p) = weekly("Acme", &d, &Freeze::default(), false, &items, APP).unwrap();
        assert_eq!(p["held"], 15);
        assert_eq!(p["bad"], 9);
        let r = relayed("reward_check", &p);
        assert!(
            r.text
                .contains("8 more went wrong. The other 15 checked were fine."),
            "{}",
            r.text
        );
    }

    #[test]
    fn a_hold_on_budgets_says_why_and_how_to_lift_it() {
        let freeze = Freeze {
            frozen: true,
            reason: "9 of 24 independently checked results disagreed with the credit (at least 20% with 95% confidence; the tolerance is 25%)".into(),
            since: "2026-12-09T00:00:00Z".into(),
        };
        let items = vec![item(7, "Drop the old cache key", Finding::Incident)];
        let (template, p) = weekly(
            "Acme",
            &drift(24, 9),
            &freeze,
            true,
            &items,
            &format!("{APP}/learning/"),
        )
        .unwrap();
        assert_eq!(template, "reward_frozen");
        let r = relayed(template, &p);
        assert_eq!(
            r.subject,
            "Acme CoderHelm: agents are back on their standard budget"
        );
        assert!(
            r.text
                .starts_with("CoderHelm is back on its standard budget\nAcme"),
            "{}",
            r.text
        );
        let why = r
            .text
            .find("9 of the 24 changes CoderHelm checked lately fell short")
            .unwrap();
        assert!(why < r.text.find("#7 Drop the old cache key").unwrap());
        assert!(r
            .text
            .contains("Review and lift the hold: https://helm.example.org/learning/"));
        assert!(!r.text.contains("95% confidence") && !r.text.contains("1x"));
        assert_eq!(
            own(template, &p).subject,
            "CoderHelm is back on its standard budget"
        );
        // The hold is told even when the list names nothing.
        assert!(weekly("Acme", &drift(24, 9), &freeze, true, &[], APP).is_some());
    }

    #[test]
    fn an_older_installs_list_still_shows_only_what_went_wrong() {
        // What installs sent before: every item, held ones included, and no
        // lead. The email lists the problem and counts the rest.
        let p = json!({
            "team": "Acme", "checked": 12, "held": 11,
            "summary": "Checked 12 credited results this week: 11 held up, 1 didn't.",
            "link": format!("{APP}/learning/"),
            "chk1_title": "#223 Cache the price lookup", "chk1_why": "reverted",
            "chk1_note": "It was reverted after it merged.",
            "chk1_link": format!("{APP}/runs/detail?id=r223"),
            "chk2_title": "#214 Show the gift wrap option", "chk2_why": "held",
        });
        let r = relayed("reward_check", p.as_object().unwrap());
        assert_eq!(
            r.subject,
            "Acme CoderHelm: weekly check: 11 of 12 changes were fine"
        );
        assert!(r.text.contains("#223 Cache the price lookup"));
        assert!(!r.text.contains("gift wrap"));
        assert!(r.text.contains("The other 11 checked were fine."));
        assert!(get("reward_check").is_some());
    }

    #[test]
    fn what_happened_reads_the_revert_from_its_event() {
        let mut ev = RewardEvent::new(
            "t1",
            RewardKind::PrReverted,
            crate::rewards::event::AGENT_CODER,
            "2026-12-09T15:04:05Z",
            "reverted#acme/web#223",
        )
        .with_repo("acme/web", 223)
        .with_detail("PR #223 was reverted by #230");
        ev.run_id = "r223".into();
        let unit = crate::rewards::ledger::unit_of(&ev);
        assert_eq!(
            what_happened(&[ev.clone()], &unit),
            ("Dec 9".to_string(), 230)
        );
        assert_eq!(what_happened(&[ev], "run:other"), (String::new(), 0));
    }

    #[test]
    fn no_storage_key_or_timestamp_can_reach_an_email() {
        for t in [
            "review:REVIEW#CoderHelm/coderhelm-platform#001005#2026-12-06T22:27:49.548268808+00:00",
            "run:01HZ0000000000",
            "REVIEW#a/b#001005",
        ] {
            let items = vec![item(1005, t, Finding::Reverted)];
            let (template, p) =
                weekly("Acme", &drift(3, 1), &Freeze::default(), false, &items, APP).unwrap();
            for r in [relayed(template, &p), own(template, &p)] {
                for part in [&r.subject, &r.text, &r.html] {
                    for bad in ["REVIEW#", "#00", "+00:00", "run:01", ".548268808"] {
                        assert!(!part.contains(bad), "{bad} in {part}");
                    }
                }
                assert!(r.text.contains("Pull request #1005"));
            }
        }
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
        let mut it = item(5, "A change", Finding::Reverted);
        it.pull = "https://evil.example/x".into();
        let (_, p) = weekly("Acme", &drift(1, 1), &Freeze::default(), false, &[it], APP).unwrap();
        assert!(!p.contains_key("chk1_pull"));
    }
}
