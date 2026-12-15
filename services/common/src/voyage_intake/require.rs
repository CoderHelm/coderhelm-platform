//! Requirements read from sources, each anchored to its quote; two sources
//! that disagree, made into a question with both quotes; and a spec too
//! large for one voyage, with a split by area proposed.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::extract::{Extracted, Section};
use crate::voyage::{
    Question, QuestionOption, Requirement, SourceProblem, SourceProblemKind, MAX_PAGES,
    MAX_READ_TOKENS,
};

/// A spec over this many pages is proposed as several voyages.
pub const HUGE_PAGES: u32 = 200;
/// The longest requirement kept as one quote.
const MAX_QUOTE: usize = 400;

/// Words that make a sentence a requirement.
const SHAPED: &[&str] = &[
    " must ",
    " should ",
    " shall ",
    " can ",
    " cannot ",
    " can't ",
    " will ",
    " won't ",
    " needs ",
    " need ",
    " may ",
    " never ",
    " always ",
    " only ",
    " up to ",
    " at most ",
    " at least ",
];

/// One sentence or list line, trimmed of list markers.
fn units(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    for line in text.lines() {
        let l = line.trim();
        if l.is_empty() || l.starts_with('#') || l.starts_with("```") || l.starts_with('|') {
            continue;
        }
        let bullet = l.starts_with("- ")
            || l.starts_with("* ")
            || l.starts_with("+ ")
            || l.split_once(". ").is_some_and(|(n, _)| {
                !n.is_empty() && n.len() <= 3 && n.chars().all(|c| c.is_ascii_digit())
            });
        let body = l
            .trim_start_matches(['-', '*', '+'])
            .trim_start()
            .to_string();
        let body = match body.split_once(". ") {
            Some((n, rest)) if n.chars().all(|c| c.is_ascii_digit()) && !n.is_empty() => {
                rest.to_string()
            }
            _ => body,
        };
        if bullet {
            out.push(body.trim().to_string());
            continue;
        }
        // Sentences: split after ". ", "! ", "? ".
        let mut cur = String::new();
        let chars: Vec<char> = body.chars().collect();
        for (i, c) in chars.iter().enumerate() {
            cur.push(*c);
            if matches!(c, '.' | '!' | '?') && chars.get(i + 1).is_none_or(|n| *n == ' ') {
                out.push(cur.trim().to_string());
                cur.clear();
            }
        }
        if !cur.trim().is_empty() {
            out.push(cur.trim().to_string());
        }
    }
    out.retain(|u| u.split_whitespace().count() >= 3);
    out
}

/// Whether a sentence reads as something the work must do.
pub fn is_requirement(s: &str, bullet_ok: bool) -> bool {
    let l = format!(" {} ", words(s).join(" "));
    bullet_ok || SHAPED.iter().any(|w| l.contains(w))
}

/// Requirements in one source, each a quote with its anchor. Ids continue
/// from `start` (`R1`, `R2`, ...). CSV rows are each one requirement.
pub fn requirements(source_id: &str, x: &Extracted, start: usize) -> Vec<Requirement> {
    let mut out = Vec::new();
    let every_row = x.columns.is_some();
    for Section { anchor, text } in &x.sections {
        let list = every_row;
        let found: Vec<String> = if every_row {
            vec![text.trim().to_string()]
        } else {
            units(text)
        };
        for u in found {
            let bullet = list
                || text.lines().any(|l| {
                    let l = l.trim();
                    (l.starts_with("- ") || l.starts_with("* ")) && l.contains(u.as_str())
                });
            if !is_requirement(&u, bullet) {
                continue;
            }
            let quote = crate::truncate_str(&u, MAX_QUOTE).to_string();
            if out.iter().any(|r: &Requirement| r.text == quote) {
                continue;
            }
            out.push(Requirement {
                id: format!("R{}", start + out.len() + 1),
                text: quote,
                source_id: source_id.to_string(),
                anchor: anchor.clone(),
                covered_by: Vec::new(),
            });
        }
    }
    out
}

// ── Contradictions ──────────────────────────────────────────────────────────

/// Two requirements that can't both be true, with the question it makes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Contradiction {
    pub a: String,
    pub b: String,
    pub question: Question,
    pub problem: SourceProblem,
}

const STOP: &[&str] = &[
    "the", "a", "an", "and", "or", "of", "to", "in", "on", "for", "with", "is", "are", "be", "can",
    "should", "must", "shall", "will", "may", "it", "its", "their", "they", "them", "that", "this",
    "as", "at", "by", "from", "up", "most", "least", "only", "all", "any", "not", "no", "never",
    "always", "each", "every", "per", "than", "who", "which",
];

/// Opposite words: one side in each requirement makes them disagree.
const OPPOSITES: &[(&str, &str)] = &[
    ("recent", "all"),
    ("required", "optional"),
    ("must", "must not"),
    ("can", "cannot"),
    ("can", "can't"),
    ("always", "never"),
    ("show", "hide"),
    ("enabled", "disabled"),
    ("on", "off"),
    ("signed-in", "guests"),
    ("allowed", "not allowed"),
    ("before", "after"),
];

fn words(s: &str) -> Vec<String> {
    s.to_lowercase()
        .split(|c: char| !c.is_alphanumeric() && c != '-' && c != '\'')
        .filter(|w| !w.is_empty())
        .map(str::to_string)
        .collect()
}

/// A word reduced to its stem: plural and simple endings dropped, so
/// "addresses" meets "address" and "saved" meets "save".
fn stem(w: &str) -> String {
    let w = w.trim_matches('\'');
    for suf in ["esses", "sses", "ies", "es", "ed", "s", "ing"] {
        if w.len() > suf.len() + 3 && w.ends_with(suf) {
            let base = &w[..w.len() - suf.len()];
            return match suf {
                "esses" => format!("{base}ess"),
                "sses" => format!("{base}ss"),
                "ies" => format!("{base}y"),
                _ => base.to_string(),
            };
        }
    }
    w.to_string()
}

fn subject(s: &str) -> BTreeSet<String> {
    words(s)
        .into_iter()
        .filter(|w| !STOP.contains(&w.as_str()) && w.parse::<f64>().is_err())
        .filter(|w| !OPPOSITES.iter().any(|(a, b)| w == a || w == b))
        .map(|w| stem(&w))
        .collect()
}

fn numbers(s: &str) -> Vec<u64> {
    words(s).iter().filter_map(|w| w.parse().ok()).collect()
}

/// How much two requirements talk about the same thing: shared subject
/// words over the smaller set.
pub fn overlap(a: &str, b: &str) -> f32 {
    let (x, y) = (subject(a), subject(b));
    let small = x.len().min(y.len());
    if small == 0 {
        return 0.0;
    }
    x.intersection(&y).count() as f32 / small as f32
}

fn has_phrase(s: &str, p: &str) -> bool {
    let l = format!(" {} ", words(s).join(" "));
    l.contains(&format!(" {p} "))
}

/// Why two requirements on the same subject disagree, or `None`.
pub fn disagree(a: &str, b: &str) -> Option<String> {
    let (na, nb) = (numbers(a), numbers(b));
    if !na.is_empty() && !nb.is_empty() && na.iter().all(|n| !nb.contains(n)) {
        return Some("different numbers".into());
    }
    for (x, y) in OPPOSITES {
        let (ax, ay) = (has_phrase(a, x), has_phrase(a, y));
        let (bx, by) = (has_phrase(b, x), has_phrase(b, y));
        if (ax && !ay && by && !bx) || (ay && !ax && bx && !by) {
            return Some(format!("\"{x}\" against \"{y}\""));
        }
    }
    None
}

/// Requirements from different sources (or different places of one) that
/// can't both be true. Each becomes a question with both quotes, never a
/// guess. `name_of` gives a source's name for the quote.
pub fn contradictions(
    reqs: &[Requirement],
    name_of: &dyn Fn(&str) -> String,
    now: &str,
) -> Vec<Contradiction> {
    let mut out = Vec::new();
    for (i, a) in reqs.iter().enumerate() {
        for b in reqs.iter().skip(i + 1) {
            if a.source_id == b.source_id && a.anchor == b.anchor {
                continue;
            }
            if overlap(&a.text, &b.text) < 0.5 {
                continue;
            }
            let Some(_) = disagree(&a.text, &b.text) else {
                continue;
            };
            let where_a = place(&name_of(&a.source_id), &a.anchor);
            let where_b = place(&name_of(&b.source_id), &b.anchor);
            let why = format!(
                "{where_a}: \u{201c}{}\u{201d} {where_b}: \u{201c}{}\u{201d}",
                a.text, b.text
            );
            let n = out.len() + 1;
            let question = Question {
                id: format!("qc{n}"),
                text: "The sources say two things that can't both be true. Which is right?".into(),
                why: why.clone(),
                options: vec![
                    QuestionOption {
                        id: "a".into(),
                        label: crate::truncate_str(&a.text, 120).to_string(),
                    },
                    QuestionOption {
                        id: "b".into(),
                        label: crate::truncate_str(&b.text, 120).to_string(),
                    },
                ],
                affects: Vec::new(),
                affects_text: String::new(),
                default_option: None,
                default_at: String::new(),
                answer: None,
                answer_text: String::new(),
                answered_by: String::new(),
                asked_at: now.to_string(),
            };
            out.push(Contradiction {
                a: a.id.clone(),
                b: b.id.clone(),
                question,
                problem: SourceProblem {
                    kind: SourceProblemKind::Contradiction,
                    text: "The spec says two things that can't both be true.".into(),
                    at: where_a,
                    quote: why,
                    repo: String::new(),
                },
            });
        }
    }
    out
}

fn place(name: &str, anchor: &str) -> String {
    match (name.is_empty(), anchor.is_empty()) {
        (true, _) => anchor.to_string(),
        (false, true) => name.to_string(),
        (false, false) => format!("{name}, {anchor}"),
    }
}

// ── Size ────────────────────────────────────────────────────────────────────

/// One area of a huge spec, proposed as its own voyage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Area {
    pub title: String,
    pub anchors: Vec<String>,
    pub pages: u32,
}

/// A huge spec's proposed split: one voyage per top-level area. `None`
/// under [`HUGE_PAGES`].
pub fn split_by_area(pages: u32, sections: &[Section]) -> Option<Vec<Area>> {
    if pages <= HUGE_PAGES {
        return None;
    }
    let total_chars: usize = sections.iter().map(|s| s.text.len()).sum::<usize>().max(1);
    let mut by: BTreeMap<String, (Vec<String>, usize, usize)> = BTreeMap::new();
    for (i, s) in sections.iter().enumerate() {
        let top = s
            .anchor
            .trim_start_matches('§')
            .split(" > ")
            .next()
            .unwrap_or("")
            .trim()
            .to_string();
        let top = if top.is_empty() || top.starts_with("page ") {
            String::new()
        } else {
            top
        };
        let e = by.entry(top).or_insert((Vec::new(), 0, i));
        e.0.push(s.anchor.clone());
        e.1 += s.text.len();
    }
    // A spec with no headings (pages only) is split in even runs of pages.
    if by.len() <= 1 {
        let parts = pages.div_ceil(HUGE_PAGES / 2).max(2);
        let per = pages.div_ceil(parts);
        return Some(
            (0..parts)
                .map(|p| {
                    let from = p * per + 1;
                    let to = ((p + 1) * per).min(pages);
                    Area {
                        title: format!("Pages {from} to {to}"),
                        anchors: vec![format!("page {from}"), format!("page {to}")],
                        pages: to + 1 - from,
                    }
                })
                .collect(),
        );
    }
    let mut areas: Vec<(usize, Area)> = by
        .into_iter()
        .filter(|(t, _)| !t.is_empty())
        .map(|(title, (anchors, chars, first))| {
            let p = ((chars as u64 * pages as u64) / total_chars as u64).max(1) as u32;
            (
                first,
                Area {
                    title,
                    anchors,
                    pages: p,
                },
            )
        })
        .collect();
    areas.sort_by_key(|(first, _)| *first);
    Some(areas.into_iter().map(|(_, a)| a).collect())
}

/// The `huge` problem for a spec over [`HUGE_PAGES`].
pub fn huge_problem(name: &str, pages: u32, areas: &[Area]) -> SourceProblem {
    SourceProblem {
        kind: SourceProblemKind::Huge,
        text: format!(
            "This spec is long: {pages} pages. CoderHelm read the contents and proposes {} voyages instead of one, by area. You can still keep it as one.",
            areas.len()
        ),
        at: name.to_string(),
        quote: areas
            .iter()
            .map(|a| a.title.as_str())
            .collect::<Vec<_>>()
            .join(" · "),
        repo: String::new(),
    }
}

/// Where reading stands against the hard caps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Limit {
    Fine,
    /// Past 80% of a cap: say so before reading.
    Warn(String),
    /// Past a cap: stop.
    Over(String),
}

/// Checks pages and tokens of reading against [`MAX_PAGES`] and
/// [`MAX_READ_TOKENS`].
pub fn reading_limit(pages: u32, tokens: u64) -> Limit {
    if pages > MAX_PAGES || tokens > MAX_READ_TOKENS {
        return Limit::Over(format!(
            "The sources hold {pages} pages, about {} tokens of reading. A voyage reads up to {MAX_PAGES} pages or {} tokens. Split the spec into several voyages, or remove files.",
            tokens_words(tokens),
            tokens_words(MAX_READ_TOKENS)
        ));
    }
    if pages * 10 > MAX_PAGES * 8 || tokens * 10 > MAX_READ_TOKENS * 8 {
        return Limit::Warn(format!(
            "The sources are close to the most a voyage reads: {pages} pages, about {} tokens.",
            tokens_words(tokens)
        ));
    }
    Limit::Fine
}

/// "2.1M", "214k", "800".
pub fn tokens_words(t: u64) -> String {
    if t >= 1_000_000 {
        format!("{:.1}M", t as f64 / 1_000_000.0)
    } else if t >= 1_000 {
        format!("{}k", t / 1_000)
    } else {
        t.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn x(sections: &[(&str, &str)]) -> Extracted {
        Extracted {
            sections: sections
                .iter()
                .map(|(a, t)| Section {
                    anchor: a.to_string(),
                    text: t.to_string(),
                })
                .collect(),
            pages: 1,
            ..Default::default()
        }
    }

    #[test]
    fn requirements_are_quote_anchored() {
        let e = x(&[
            ("§Overview", "This document is about checkout. Saved addresses help."),
            (
                "§Limits",
                "Shoppers can save up to 5 addresses.\n- Preselect the default address\n- Keep the guest form",
            ),
        ]);
        let r = requirements("s1", &e, 0);
        let texts: Vec<&str> = r.iter().map(|r| r.text.as_str()).collect();
        assert_eq!(
            texts,
            vec![
                "Shoppers can save up to 5 addresses.",
                "Preselect the default address",
                "Keep the guest form"
            ]
        );
        assert_eq!(r[0].id, "R1");
        assert_eq!(r[0].anchor, "§Limits");
        assert_eq!(r[0].source_id, "s1");
        let more = requirements("s2", &e, 3);
        assert_eq!(more[0].id, "R4");
    }

    #[test]
    fn contradictions_quote_both_sides() {
        let spec = x(&[("§2", "Shoppers can save up to 5 addresses.")]);
        let mut csv = x(&[(
            "row 14",
            "A shopper with 12 saved addresses picks the 9th address.",
        )]);
        csv.columns = Some(Default::default());
        let pdf = x(&[(
            "page 4",
            "The picker lists addresses from recent orders only.",
        )]);
        let pdf2 = x(&[(
            "page 7",
            "The picker should list addresses from all orders.",
        )]);
        let mut reqs = requirements("spec", &spec, 0);
        reqs.extend(requirements("cases", &csv, reqs.len()));
        reqs.extend(requirements("pdf", &pdf, reqs.len()));
        reqs.extend(requirements("pdf2", &pdf2, reqs.len()));
        let names = |id: &str| match id {
            "spec" => "saved-addresses-spec.md".to_string(),
            "cases" => "address-edge-cases.csv".to_string(),
            _ => "checkout-research-nov.pdf".to_string(),
        };
        let c = contradictions(&reqs, &names, "2026-12-14T09:00:00Z");
        assert_eq!(c.len(), 2, "{c:#?}");
        let q = &c[0].question;
        assert!(q.why.contains("saved-addresses-spec.md, §2"));
        assert!(q.why.contains("address-edge-cases.csv, row 14"));
        assert!(q.why.contains("up to 5"));
        assert!(q.why.contains("12 saved"));
        assert_eq!(q.options.len(), 2);
        assert_eq!(c[0].problem.kind, SourceProblemKind::Contradiction);
        assert!(c[1].question.why.contains("recent orders"));
        // Agreeing lines are not a question.
        assert!(disagree(
            "Shoppers can save up to 5 addresses.",
            "A shopper can save up to 5 addresses."
        )
        .is_none());
    }

    #[test]
    fn huge_specs_split_by_area() {
        let secs: Vec<Section> = ["Checkout > Shipping", "Checkout > Pay", "Account", "Orders"]
            .iter()
            .map(|a| Section {
                anchor: format!("§{a}"),
                text: "x".repeat(1000),
            })
            .collect();
        assert!(split_by_area(120, &secs).is_none());
        let areas = split_by_area(212, &secs).unwrap();
        let titles: Vec<&str> = areas.iter().map(|a| a.title.as_str()).collect();
        assert_eq!(titles, vec!["Checkout", "Account", "Orders"]);
        assert_eq!(areas[0].anchors.len(), 2);
        let p = huge_problem("spec.pdf", 212, &areas);
        assert!(p.text.contains("212 pages"));
        assert!(p.text.contains("3 voyages"));
        // Pages only: even runs.
        let pages: Vec<Section> = (1..=3)
            .map(|n| Section {
                anchor: format!("page {n}"),
                text: "x".into(),
            })
            .collect();
        let a = split_by_area(250, &pages).unwrap();
        assert_eq!(a.len(), 3);
        assert_eq!(a[0].title, "Pages 1 to 84");
    }

    #[test]
    fn reading_limits() {
        assert_eq!(reading_limit(24, 214_000), Limit::Fine);
        assert!(matches!(reading_limit(900, 10), Limit::Warn(_)));
        assert!(matches!(reading_limit(1_001, 10), Limit::Over(_)));
        assert!(matches!(reading_limit(10, 2_000_001), Limit::Over(_)));
        assert_eq!(tokens_words(214_000), "214k");
        assert_eq!(tokens_words(2_100_000), "2.1M");
    }
}
