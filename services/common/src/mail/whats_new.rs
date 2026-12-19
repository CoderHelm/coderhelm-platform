//! The "What's new" email's words: CoderHelm's own release notes.
//!
//! Each self-host release ships `whats-new.json` among its assets (written
//! by the release build from the notes in `docs/content/release-notes.d` of
//! the dashboard it ships, `.github/scripts/whats_new.py`): every note's id,
//! date, title, a short name, what area it is about, one sentence and a
//! link. A release without that file has no notes to tell and is skipped:
//! the email never falls back to a release's GitHub text.
//!
//! The install keeps which notes it already emailed and sends only their
//! ids and the release that lists them ([`super::templates`] `whats_new`).
//! The words come from here: the relay reads the release's file itself
//! ([`fetch`]), and an install sending through its own Amazon SES has its
//! worker write the email from the file the updater read. Either way
//! [`fill`] picks the notes, newest first, grouped by area, each once.

use super::templates::{fit_words, plain, Values};
use serde::Deserialize;
use std::collections::{BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The asset each release carries.
pub const ASSET: &str = "whats-new.json";
/// How many changes the email lists by name; the rest are counted.
pub const MAX_ITEMS: usize = 10;
/// How many ids one email may name.
pub const MAX_IDS: usize = 60;
/// Every note, on the docs site.
pub const CHANGELOG: &str = "https://docs.coderhelm.com/changelog/";
/// Where a change goes when its note doesn't say.
pub const DEFAULT_AREA: &str = "More changes";
/// The only other site a note may link to besides the install's own pages.
const DOCS: &str = "https://docs.coderhelm.com/";
/// The largest file read.
const MAX_BYTES: usize = 1 << 20;

/// One release note, as the release build wrote it.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Note {
    pub id: String,
    pub date: String,
    pub title: String,
    /// A few words for the subject ("Jira epics in Voyages").
    #[serde(default)]
    pub short: String,
    /// What it is about ("Voyages", "Your machine").
    #[serde(default)]
    pub area: String,
    /// One sentence: what a person can now do.
    #[serde(default)]
    pub summary: String,
    /// An app page (`/voyages/`) or a docs page.
    #[serde(default)]
    pub link: String,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Notes {
    pub schema: u32,
    pub notes: Vec<Note>,
}

fn id_ok(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 80
        && id
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// The file, read and checked: schema 1, and only notes with a good id,
/// a date and a title. `None` when it isn't such a file.
pub fn parse(bytes: &[u8]) -> Option<Notes> {
    if bytes.len() > MAX_BYTES {
        return None;
    }
    let mut n: Notes = serde_json::from_slice(bytes).ok()?;
    if n.schema != 1 {
        return None;
    }
    n.notes.retain(|x| {
        id_ok(&x.id)
            && x.date.len() == 10
            && !x.title.trim().is_empty()
            && x.title.chars().count() <= 300
    });
    Some(n)
}

/// Where a release's file is, on its GitHub release.
pub fn url(version: &str) -> String {
    format!("https://github.com/CoderHelm/coderhelm-platform/releases/download/{version}/{ASSET}")
}

/// A note's link as the email may carry it: an app page on the install,
/// or (`docs`) a docs page; anything else, none.
fn link_of(raw: &str, app: &str, docs: bool) -> String {
    let raw = raw.trim();
    let safe = |s: &str| {
        s.len() <= 300
            && s.chars().all(|c| {
                c.is_ascii_alphanumeric() || matches!(c, '/' | '-' | '_' | '.' | '#' | '?' | '=')
            })
    };
    if raw.starts_with('/') && !raw.starts_with("//") && safe(raw) {
        return format!("{}{raw}", app.trim_end_matches('/'));
    }
    if docs {
        if let Some(rest) = raw.strip_prefix(DOCS) {
            if safe(rest) {
                return raw.to_string();
            }
        }
    }
    String::new()
}

/// A short name for the subject: the note's own, else its title when that
/// is short enough to be one.
fn label(n: &Note) -> String {
    let short = plain(n.short.trim(), true);
    if !short.is_empty() {
        return fit_words(&short, 60);
    }
    let title = plain(n.title.trim(), true);
    if title.chars().count() <= 48 {
        title
    } else {
        String::new()
    }
}

/// "Planning on your Mac, Jira epics in Voyages and 6 more".
pub fn headline(labels: &[String], total: usize) -> String {
    let named: Vec<&String> = labels.iter().filter(|l| !l.is_empty()).take(2).collect();
    let rest = total.saturating_sub(named.len());
    match (named.as_slice(), rest) {
        ([], _) if total == 1 => "1 new change".to_string(),
        ([], _) => format!("{total} new changes"),
        ([a], 0) => a.to_string(),
        ([a], n) => format!("{a} and {n} more"),
        ([a, b], 0) => format!("{a} and {b}"),
        ([a, b], n) => format!("{a}, {b} and {n} more"),
        _ => unreachable!(),
    }
}

/// The notes `ids` names, each once, newest first, grouped by area (the
/// area with the newest change first).
pub fn pick<'a>(notes: &'a Notes, ids: &[&str]) -> Vec<&'a Note> {
    let want: BTreeSet<&str> = ids.iter().copied().collect();
    let mut seen_id = BTreeSet::new();
    let mut seen_title = BTreeSet::new();
    let mut chosen: Vec<&Note> = notes
        .notes
        .iter()
        .filter(|n| want.contains(n.id.as_str()))
        .filter(|n| seen_id.insert(n.id.as_str()))
        .collect();
    chosen.sort_by(|a, b| b.date.cmp(&a.date).then_with(|| b.id.cmp(&a.id)));
    chosen.retain(|n| seen_title.insert(n.title.trim().to_lowercase()));
    let area = |n: &Note| {
        let a = n.area.trim();
        if a.is_empty() {
            DEFAULT_AREA.to_string()
        } else {
            a.to_string()
        }
    };
    let mut order: Vec<String> = Vec::new();
    for n in &chosen {
        let a = area(n);
        if !order.contains(&a) {
            order.push(a);
        }
    }
    // The catch-all goes last, whatever its dates.
    if let Some(i) = order.iter().position(|a| a == DEFAULT_AREA) {
        let a = order.remove(i);
        order.push(a);
    }
    order
        .iter()
        .flat_map(|a| chosen.iter().copied().filter(move |n| &area(n) == a))
        .collect()
}

/// Adds the email's words to `v` from `notes`: the changes the install's
/// `ids` name, the headline, the preview line and the "and N more" link.
/// `app` is the install's address (`https://...`); `docs` allows links to
/// the docs site (the install's own email; the relay links only to the
/// install). Returns how many changes there are: 0 means nothing to send.
pub fn fill(v: &mut Values, notes: &Notes, app: &str, docs: bool) -> usize {
    let ids: Vec<String> = v
        .get("ids")
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    let settings = v.get("link").to_string();
    let chosen = pick(notes, &ids);
    let total = chosen.len();
    if total == 0 {
        return 0;
    }
    let mut set = |k: String, val: String| {
        if !val.is_empty() {
            v.0.insert(k, val);
        }
    };
    let mut labels = Vec::new();
    for (i, n) in chosen.iter().take(MAX_ITEMS).enumerate() {
        let i = i + 1;
        let area = if n.area.trim().is_empty() {
            DEFAULT_AREA.to_string()
        } else {
            fit_words(&plain(n.area.trim(), true), 60)
        };
        set(
            format!("wn{i}_title"),
            fit_words(&plain(n.title.trim(), true), 200),
        );
        set(format!("wn{i}_repo"), area);
        set(
            format!("wn{i}_note"),
            fit_words(&plain(n.summary.trim(), true), 300),
        );
        set(format!("wn{i}_link"), link_of(&n.link, app, docs));
    }
    for n in &chosen {
        labels.push(label(n));
    }
    set("headline".into(), headline(&labels, total));
    set(
        "lead".into(),
        fit_words(&plain(chosen[0].summary.trim(), true), 300),
    );
    set("total".into(), total.to_string());
    if total > MAX_ITEMS {
        let more = if docs {
            CHANGELOG.to_string()
        } else {
            settings
        };
        set("more".into(), more);
    }
    total
}

/// The email as the install writes it itself (its own Amazon SES): the
/// updater's parameters, the notes it read, every word from them, links to
/// the docs allowed. `None` when the parameters don't pass or nothing in
/// them is new.
pub fn own_email(
    params: &serde_json::Map<String, serde_json::Value>,
    notes: &Notes,
) -> Option<super::templates::Rendered> {
    use crate::public_urls::{app_url_from_env, host_of};
    let app = app_url_from_env().to_string();
    let host = host_of(&app).to_string();
    let (t, mut v) =
        super::templates::check("whats_new", params, std::slice::from_ref(&host), true).ok()?;
    if fill(&mut v, notes, &app, true) == 0 {
        return None;
    }
    Some(super::templates::render_own(t, &v, &host, false))
}

/// Release files already read, by version (a release's file never changes).
static CACHE: Mutex<Option<HashMap<String, (Instant, Notes)>>> = Mutex::new(None);
const CACHE_FOR: Duration = Duration::from_secs(6 * 3600);

/// The release's file from GitHub (the relay), kept for a few hours.
/// `None` when the release has none or it can't be read.
pub async fn fetch(http: &reqwest::Client, version: &str) -> Option<Notes> {
    if let Some((at, n)) = CACHE
        .lock()
        .ok()
        .and_then(|c| c.as_ref().and_then(|m| m.get(version).cloned()))
    {
        if at.elapsed() < CACHE_FOR {
            return Some(n);
        }
    }
    let r = http
        .get(url(version))
        .header("user-agent", "coderhelm-relay")
        .timeout(Duration::from_secs(8))
        .send()
        .await
        .ok()?;
    if !r.status().is_success() {
        return None;
    }
    let bytes = r.bytes().await.ok()?;
    let notes = parse(&bytes)?;
    if let Ok(mut c) = CACHE.lock() {
        let m = c.get_or_insert_with(HashMap::new);
        if m.len() > 50 {
            m.clear();
        }
        m.insert(version.to_string(), (Instant::now(), notes.clone()));
    }
    Some(notes)
}

#[cfg(test)]
pub(crate) mod fixtures {
    use super::*;

    pub(crate) fn note(
        id: &str,
        date: &str,
        title: &str,
        short: &str,
        area: &str,
        link: &str,
    ) -> Note {
        Note {
            id: id.into(),
            date: date.into(),
            title: title.into(),
            short: short.into(),
            area: area.into(),
            summary: format!("{title}, in one sentence."),
            link: link.into(),
        }
    }

    /// Invented notes for tests (golden emails too).
    pub(crate) fn sample() -> Notes {
        Notes {
            schema: 1,
            notes: vec![
                note(
                    "2030-03-08-plan-on-your-mac",
                    "2030-03-08",
                    "Plans can run on your own Mac",
                    "Planning on your Mac",
                    "Your machine",
                    "/machine/",
                ),
                note(
                    "2030-03-07-epics-in-voyages",
                    "2030-03-07",
                    "Your open Jira epics show up in Voyages, each kept in sync",
                    "Jira epics in Voyages",
                    "Voyages",
                    "/voyages/",
                ),
                note(
                    "2030-03-06-voyage-templates",
                    "2030-03-06",
                    "Start a voyage from a template",
                    "Voyage templates",
                    "Voyages",
                    "/voyages/",
                ),
                note(
                    "2030-03-05-faster-reviews",
                    "2030-03-05",
                    "Reviews finish in half the time",
                    "",
                    "Reviews",
                    "https://docs.coderhelm.com/reviews/",
                ),
                note(
                    "2030-03-04-test-email",
                    "2030-03-04",
                    "Send a test says what happened to the email it sent",
                    "",
                    "",
                    "https://evil.example/x",
                ),
            ],
        }
        .with_summaries(&[
            "A run that codes on your Mac can now write its plan there too.",
            "Each open epic becomes a voyage kept in sync with it, and nothing runs until you press Start.",
            "Pick a template and the voyage starts with its milestones laid out.",
            "Reviews of large pull requests now finish in half the time.",
            "Send a test now says whether the email arrived, bounced or is still on its way.",
        ])
    }

    impl Notes {
        fn with_summaries(mut self, s: &[&str]) -> Notes {
            for (n, s) in self.notes.iter_mut().zip(s) {
                n.summary = s.to_string();
            }
            self
        }
    }
}

#[cfg(test)]
mod tests {
    use super::fixtures::{note, sample};
    use super::*;

    fn values(ids: &str) -> Values {
        let mut v = Values(Default::default());
        v.0.insert("ids".into(), ids.into());
        v.0.insert(
            "link".into(),
            "https://helm.example.org/settings/system/".into(),
        );
        v
    }

    #[test]
    fn the_headline_names_two_changes_and_counts_the_rest() {
        let l = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(headline(&l(&["A"]), 1), "A");
        assert_eq!(headline(&l(&["A", "B"]), 2), "A and B");
        assert_eq!(headline(&l(&["A", "B", "C"]), 8), "A, B and 6 more");
        assert_eq!(headline(&l(&["", "B", ""]), 3), "B and 2 more");
        assert_eq!(headline(&l(&["", ""]), 2), "2 new changes");
        assert_eq!(headline(&l(&[""]), 1), "1 new change");
    }

    #[test]
    fn changes_are_grouped_newest_first_each_once() {
        let mut n = sample();
        // The same note in two betas' files, and a copy under another id.
        n.notes.push(n.notes[1].clone());
        let mut copy = n.notes[2].clone();
        copy.id = "2030-03-06-voyage-templates-again".into();
        copy.date = "2030-03-01".into();
        n.notes.push(copy);
        let ids = n.notes.iter().map(|x| x.id.as_str()).collect::<Vec<_>>();
        let got: Vec<&str> = pick(&n, &ids).iter().map(|x| x.id.as_str()).collect();
        assert_eq!(
            got,
            [
                "2030-03-08-plan-on-your-mac",
                "2030-03-07-epics-in-voyages",
                "2030-03-06-voyage-templates",
                "2030-03-05-faster-reviews",
                "2030-03-04-test-email",
            ]
        );
    }

    #[test]
    fn fill_writes_every_word_from_the_notes() {
        let mut v = values("2030-03-07-epics-in-voyages,2030-03-08-plan-on-your-mac,2030-03-04-test-email,unknown-id");
        assert_eq!(
            fill(&mut v, &sample(), "https://helm.example.org", false),
            3
        );
        assert_eq!(
            v.get("headline"),
            "Planning on your Mac, Jira epics in Voyages and 1 more"
        );
        assert_eq!(v.get("wn1_repo"), "Your machine");
        assert_eq!(v.get("wn1_link"), "https://helm.example.org/machine/");
        assert_eq!(v.get("wn2_repo"), "Voyages");
        assert_eq!(v.get("wn3_repo"), DEFAULT_AREA);
        // A link anywhere else is dropped.
        assert_eq!(v.get("wn3_link"), "");
        assert_eq!(v.get("total"), "3");
        assert_eq!(
            v.get("lead"),
            "A run that codes on your Mac can now write its plan there too."
        );
        assert_eq!(v.get("more"), "");
    }

    #[test]
    fn docs_links_only_in_the_installs_own_email() {
        let mut v = values("2030-03-05-faster-reviews");
        fill(&mut v, &sample(), "https://helm.example.org", false);
        assert_eq!(v.get("wn1_link"), "");
        let mut v = values("2030-03-05-faster-reviews");
        fill(&mut v, &sample(), "https://helm.example.org", true);
        assert_eq!(v.get("wn1_link"), "https://docs.coderhelm.com/reviews/");
    }

    #[test]
    fn nothing_new_fills_nothing() {
        let mut v = values("not-in-the-file");
        assert_eq!(fill(&mut v, &sample(), "https://helm.example.org", true), 0);
        assert_eq!(v.get("headline"), "");
    }

    #[test]
    fn past_ten_changes_the_rest_are_counted_and_linked() {
        let mut n = Notes {
            schema: 1,
            notes: vec![],
        };
        for d in 1..=14 {
            n.notes.push(note(
                &format!("2030-03-{d:02}-change"),
                &format!("2030-03-{d:02}"),
                &format!("Change number {d}"),
                "",
                "Chat",
                "/chat/",
            ));
        }
        let ids = n
            .notes
            .iter()
            .map(|x| x.id.clone())
            .collect::<Vec<_>>()
            .join(",");
        let mut v = values(&ids);
        assert_eq!(fill(&mut v, &n, "https://helm.example.org", true), 14);
        assert_eq!(v.get("wn10_title"), "Change number 5");
        assert_eq!(v.get("wn11_title"), "");
        assert_eq!(v.get("more"), CHANGELOG);
        assert_eq!(
            v.get("headline"),
            "Change number 14, Change number 13 and 12 more"
        );
    }

    #[test]
    fn a_bad_file_or_note_is_not_read() {
        assert!(parse(b"{}").is_none());
        assert!(parse(br#"{"schema":2,"notes":[]}"#).is_none());
        let n = parse(br#"{"schema":1,"notes":[{"id":"Bad Id","date":"2030-03-01","title":"x"},{"id":"ok-1","date":"2030-03-01","title":"Fine"},{"id":"ok-2","date":"","title":"No date"}]}"#).unwrap();
        assert_eq!(n.notes.len(), 1);
        assert_eq!(n.notes[0].id, "ok-1");
    }

    #[test]
    fn the_url_is_the_releases_own_asset() {
        assert_eq!(
            url("v1.2.0-beta.20300301"),
            "https://github.com/CoderHelm/coderhelm-platform/releases/download/v1.2.0-beta.20300301/whats-new.json"
        );
    }
}
