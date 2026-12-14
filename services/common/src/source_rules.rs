//! How CoderHelm fixes data, built in for every team: at the source, by ID,
//! never after a page of results came back.
//!
//! A ticket asked to stop a vendor's "gift card" item from showing in a
//! website's class list. The run hid it by guessing from its schedule's
//! shape (it had no sessions), in the website, after the API had already
//! paginated the list, so a page could show nine items of ten and the
//! count was wrong. Its plan named a change in the data sync that brings
//! the vendor's items in, and that change was never made. The rules:
//!
//! - **Fix data problems at the source.** A vendor record that should not
//!   show anywhere is excluded in the upstream sync, by its ID. The website
//!   filters only when the ticket is about how the website shows
//!   something.
//! - **Hide by ID**, never by schedule shape, a name pattern or another
//!   heuristic that also matches real items.
//! - **Never filter after the API paginates**: hide in the query or
//!   upstream, so counts and pages stay right.
//!
//! [`GUIDANCE`] is what the planner and every coder are told
//! (`ownership::coder_stance`, `ownership::planner_stance`), [`REVIEW_RULE`]
//! what the reviewer is told, and the checks below are what the review
//! raises with no model, only where the diff shows it plainly:
//! [`page_filters`] (a filter on a page of fetched results, in a file that
//! paginates) and [`pattern_hides`] (a record hidden by a pattern or its
//! shape, when [`names_a_record`] says the ticket names one).

/// The rules, in plain words with examples, for the planner and the coder.
pub const GUIDANCE: &str = "How CoderHelm fixes data (built in, for every repository):\n\
     - Fix a data problem where the data comes from. When a record from another system should \
     not show anywhere, exclude it in the sync or import that brings it in, by its ID, not with \
     a filter in the website. Filter in the website only when the ticket is about how the \
     website shows something. Example: a vendor's \"Gift card\" item shows in the class list: \
     exclude its ID in the vendor sync, not `items.filter(...)` in the page.\n\
     - Hide a record by its stable ID, never by a guess from its shape: not by its schedule, \
     its duration, a name pattern or a missing field, which also match real items. Example: \
     `EXCLUDED_ITEM_IDS = [\"itm_4821\"] // the vendor's gift card`, not \
     `items.filter(i => i.sessions.length > 0)`.\n\
     - Never filter results after the API paginated them: page one then shows nine of ten and \
     the counts and page numbers are wrong. Hide in the query (a WHERE clause, an API \
     parameter) or upstream, so counts and pages stay right.\n\
     - When the plan puts a change in another repository, that repository gets its own pull \
     request in this run: CoderHelm opens pull requests in every connected repository the plan \
     names. The work is not done while that change is missing.\n\
     - Run a formatter only on the lines you change, never on a whole file. Formatting on lines \
     the change doesn't otherwise touch is put back before the commit.\n\n";

/// What the reviewer is told about the same rules.
pub const REVIEW_RULE: &str = "DATA AT ITS SOURCE: (1) a diff that filters list results in \
     code after a paginated fetch (a page of results from an API or a query, then \
     `.filter(...)` on it) is a blocking finding, category \"data\", evidence \"verified-defect\", \
     with `failing_input` a page where a hidden item makes the page short and the count wrong: \
     the hiding belongs in the query or upstream. (2) When the ticket names a specific record \
     to hide or exclude and the diff hides it by a heuristic (its schedule, duration, a name \
     pattern, a missing field) instead of its stable ID, that is a blocking finding: the \
     heuristic also matches real records, and `failing_input` names one. (3) When the \
     planner's findings say the data problem is upstream (a sync, an import, a feed) and the \
     diff filters it in the website instead, raise one non-blocking note that the fix belongs \
     at the source. A filter the ticket asks for in how the website shows things is none of \
     these. ";

/// The title of a filter on one page of fetched results.
pub const PAGE_FILTER_TITLE: &str = "A filter on one page of results";
/// The title of a record hidden by a pattern or its shape.
pub const PATTERN_HIDE_TITLE: &str = "Hidden by a pattern, not by its ID";
/// The title of a website filter for a data problem the plan puts upstream.
pub const UPSTREAM_NOTE_TITLE: &str = "A website filter for a data problem at its source";

/// The rule a filter on one page breaks, as the review cites it.
pub const PAGE_FILTER_RULE: &str = "never filter results after the API paginates them: hide in the query or upstream so counts and pages stay right";
/// The rule a pattern hide breaks.
pub const BY_ID_RULE: &str = "a record the ticket names is hidden by its stable ID, never by its schedule, its shape or a name pattern";

fn ext(path: &str) -> String {
    path.rsplit('/')
        .next()
        .unwrap_or(path)
        .rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase())
        .unwrap_or_default()
}

/// Code the checks read: JavaScript and TypeScript (with Vue and Svelte)
/// and Python. A test file is never read.
fn is_code(path: &str) -> bool {
    let p = path.to_ascii_lowercase();
    let test = p.contains("/test/")
        || p.contains("/tests/")
        || p.contains("__tests__")
        || p.contains(".test.")
        || p.contains(".spec.")
        || p.starts_with("test/")
        || p.starts_with("tests/")
        || p.starts_with("e2e/")
        || p.contains("/e2e/")
        || p.rsplit('/').next().is_some_and(|n| n.starts_with("test_"));
    !test
        && matches!(
            ext(path).as_str(),
            "js" | "jsx" | "ts" | "tsx" | "mjs" | "cjs" | "vue" | "svelte" | "py"
        )
}

/// Whether a path is website code: a page or component a person sees.
pub fn is_frontend(path: &str) -> bool {
    let p = path.to_ascii_lowercase();
    if matches!(ext(path).as_str(), "tsx" | "jsx" | "vue" | "svelte") {
        return true;
    }
    matches!(ext(path).as_str(), "ts" | "js" | "mjs")
        && [
            "web/",
            "frontend/",
            "client/",
            "site/",
            "pages/",
            "components/",
            "src/app/",
            "app/routes/",
        ]
        .iter()
        .any(|d| p.starts_with(d) || p.contains(&format!("/{d}")))
}

/// The lines a patch adds, without their `+`.
fn added(patch: &str) -> impl Iterator<Item = &str> {
    patch
        .lines()
        .filter(|l| l.starts_with('+') && !l.starts_with("+++"))
        .map(|l| &l[1..])
}

/// What says a file fetches results one page at a time.
const PAGE_WORDS: &[&str] = &[
    "page=",
    "page:",
    "page_size",
    "pagesize",
    "per_page",
    "perpage",
    "page_token",
    "pagetoken",
    "nextpage",
    "next_page",
    "hasnextpage",
    "totalpages",
    "total_pages",
    "useinfinitequery",
    "paginate",
    "pagination",
    "cursor=",
    "cursor:",
    "offset=",
    "offset:",
    "limit=",
    "limit:",
    "&limit",
    "?limit",
];

/// Names a page of fetched results goes by.
const RESULT_NAMES: &[&str] = &[
    "data", "items", "results", "rows", "records", "nodes", "edges", "response", "res", "json",
    "page", "entries", "list", "hits",
];

/// Whether a patch says its file fetches one page at a time: a page
/// parameter in the lines it adds or the lines around them.
pub fn paginates(patch: &str) -> bool {
    let t = patch.to_ascii_lowercase().replace(' ', "");
    PAGE_WORDS.iter().any(|w| t.contains(w))
}

/// The receiver of a `.filter(` call on `line`: the name or path before it.
fn filter_receiver(line: &str) -> Option<String> {
    let at = line.find(".filter(")?;
    let before = &line[..at];
    let recv: String = before
        .chars()
        .rev()
        .take_while(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '?' | '$' | ']' | '['))
        .collect::<String>()
        .chars()
        .rev()
        .collect();
    (!recv.is_empty()).then_some(recv)
}

/// Whether a receiver reads as a page of fetched results (`data.items`,
/// `res.results`, `page.rows`).
fn is_results(recv: &str) -> bool {
    recv.to_ascii_lowercase()
        .split(['.', '?', '[', ']'])
        .filter(|s| !s.is_empty())
        .any(|seg| {
            RESULT_NAMES.iter().any(|n| {
                seg == *n
                    || seg.ends_with(&format!("_{n}"))
                    || seg.strip_suffix(n).is_some_and(|p| {
                        // `pagedItems`, `fetchedRows`: a word before it.
                        p.chars().last().is_some_and(|c| c.is_ascii_lowercase())
                    })
            })
        })
}

/// The lines a patch adds that filter a page of fetched results in code,
/// when the file fetches one page at a time ([`paginates`]). Empty for a
/// file the checks don't read.
pub fn page_filters(path: &str, patch: &str) -> Vec<String> {
    if !is_code(path) || !paginates(patch) {
        return Vec::new();
    }
    added(patch)
        .filter(|l| filter_receiver(l).is_some_and(|r| is_results(&r)))
        .map(|l| l.trim().to_string())
        .collect()
}

/// What hides or excludes a record on a line.
const HIDE_WORDS: &[&str] = &[
    ".filter(", "exclude", "hidden", "hide", "skip", "continue", "not in", " not ", "!=", "!==",
];

/// A match by a name's text: a pattern, never the record's identity.
const PATTERN_WORDS: &[&str] = &[
    ".includes(",
    ".startswith(",
    ".endswith(",
    ".match(",
    ".test(",
    "regexp(",
    " like ",
    " ilike ",
    "re.search(",
    "re.match(",
    ".lower()",
    ".tolowercase()",
];

/// A guess from a record's shape: its schedule, its duration, its
/// sessions.
const SHAPE_WORDS: &[&str] = &[
    "schedule",
    "duration",
    "starttime",
    "start_time",
    "endtime",
    "end_time",
    "gethours",
    "sessions",
    "slots",
    "occurrences",
    "recurr",
    "timeslot",
    "dayofweek",
    "day_of_week",
];

/// Whether `line` compares a record's identity (`id ===`, `item.id`,
/// `_id`, `Id in`).
fn compares_id(line: &str) -> bool {
    let l = line.to_ascii_lowercase();
    [
        ".id ", ".id)", ".id=", ".id!", ".id,", "_id", "_ids", " ids", "(ids", "[\"id\"]", "['id']",
    ]
    .iter()
    .any(|w| l.contains(w))
        || ["Id ", "Id)", "Id,", "Ids", "ID ", "ID)", "IDS"]
            .iter()
            .any(|w| line.contains(w))
}

/// The lines a patch adds that hide or exclude a record by a pattern on
/// its name or a guess from its shape (its schedule, its sessions) rather
/// than its stable ID. Empty for a file the checks don't read.
pub fn pattern_hides(path: &str, patch: &str) -> Vec<String> {
    if !is_code(path) {
        return Vec::new();
    }
    let lines: Vec<&str> = added(patch).collect();
    let hides = |l: &str| {
        let t = format!(" {} ", l.to_ascii_lowercase());
        HIDE_WORDS.iter().any(|w| t.contains(w))
    };
    lines
        .iter()
        .enumerate()
        .filter(|(i, l)| {
            let t = format!(" {} ", l.to_ascii_lowercase());
            let comment = {
                let s = l.trim_start();
                s.starts_with("//") || s.starts_with('#') || s.starts_with('*')
            };
            // The hide is on the line, or on the next one (`if ...:` then
            // `continue`).
            let hidden = hides(l) || lines.get(i + 1).is_some_and(|n| hides(n));
            !comment
                && hidden
                && (PATTERN_WORDS.iter().any(|w| t.contains(w))
                    || SHAPE_WORDS.iter().any(|w| t.contains(w))
                    || has_regex_literal(l))
                && !compares_id(l)
        })
        .map(|(_, l)| l.trim().to_string())
        .collect()
}

/// A JavaScript regex literal with a flag (`/gift/i`).
fn has_regex_literal(line: &str) -> bool {
    line.match_indices('/').any(|(i, _)| {
        line[i + 1..].find('/').is_some_and(|j| {
            let body = &line[i + 1..i + 1 + j];
            let after = line[i + 2 + j..].chars().next();
            !body.is_empty()
                && !body.contains(' ')
                && body.chars().any(|c| c.is_alphabetic())
                && matches!(after, Some('i' | 'g' | 'm'))
                && line[i + 2 + j..]
                    .chars()
                    .nth(1)
                    .is_none_or(|c| !c.is_alphanumeric())
        })
    })
}

/// Words a ticket uses to ask for a record to go away.
const HIDE_ASKS: &[&str] = &[
    "hide",
    "remove",
    "exclude",
    "filter out",
    "should not show",
    "shouldn't show",
    "should not appear",
    "shouldn't appear",
    "should not be shown",
    "shouldn't be shown",
    "don't show",
    "do not show",
    "not be listed",
    "showing up",
    "shows up",
];

/// Whether the ticket names one specific record to hide or exclude: it
/// asks for one to go away and names it (a quoted name, or an ID: a token
/// with digits, or a `#`).
pub fn names_a_record(ticket: &str) -> bool {
    let t = ticket.to_ascii_lowercase();
    if !HIDE_ASKS.iter().any(|w| t.contains(w)) {
        return false;
    }
    let quoted = [('"', '"'), ('\u{201c}', '\u{201d}')]
        .iter()
        .any(|(open, close)| {
            ticket.split_once(*open).is_some_and(|(_, rest)| {
                rest.find(*close)
                    .is_some_and(|end| (2..=60).contains(&rest[..end].chars().count()))
            })
        });
    let id = ticket.split_whitespace().any(|w| {
        let w = w.trim_matches(|c: char| !c.is_alphanumeric() && c != '#' && c != '_');
        (w.starts_with('#') && w.len() > 1)
            || (w.len() >= 4
                && w.chars().filter(|c| c.is_ascii_digit()).count() >= 3
                && w.chars().any(|c| c.is_ascii_alphanumeric()))
    });
    quoted || id
}

/// Words that put a data problem at its source.
const UPSTREAM_WORDS: &[&str] = &[
    "upstream",
    "at the source",
    "at its source",
    "source data",
    "the sync",
    "data sync",
    "sync job",
    "the import",
    "import job",
    "ingest",
    "data pipeline",
    "the feed",
];

/// Whether planning text (the planner's findings, the ticket) says the
/// data problem is upstream.
pub fn says_upstream(text: &str) -> bool {
    let t = text.to_ascii_lowercase();
    UPSTREAM_WORDS.iter().any(|w| t.contains(w))
}

/// One place the checks found, for the review.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hit {
    pub path: String,
    /// The added line.
    pub line: String,
}

/// What the checks find in a diff (`files`: path, status, patch), with
/// `ticket` the ticket's words and `plan` the planner's findings: page
/// filters, pattern hides (only when the ticket names a record), and
/// website exclusions the plan puts upstream (only when it does).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Found {
    pub page_filters: Vec<Hit>,
    pub pattern_hides: Vec<Hit>,
    pub upstream: Vec<Hit>,
}

/// Reads a diff for the three checks.
pub fn check(files: &[(String, String, String)], ticket: &str, plan: &str) -> Found {
    let mut f = Found::default();
    let named = names_a_record(ticket);
    let upstream = says_upstream(plan);
    for (path, status, patch) in files {
        if status == "removed" {
            continue;
        }
        let pages = page_filters(path, patch);
        for l in &pages {
            f.page_filters.push(Hit {
                path: path.clone(),
                line: l.clone(),
            });
        }
        let hides = pattern_hides(path, patch);
        if named {
            for l in &hides {
                f.pattern_hides.push(Hit {
                    path: path.clone(),
                    line: l.clone(),
                });
            }
        }
        if upstream && is_frontend(path) {
            // A website exclusion the other two checks didn't already
            // raise: one note per file.
            let line = added(patch)
                .find(|l| {
                    let t = l.to_ascii_lowercase();
                    t.contains(".filter(")
                        || t.contains("exclude")
                        || t.contains("hidden")
                        || t.contains("hide")
                })
                .map(|l| l.trim().to_string());
            if let Some(line) = line {
                if !pages.contains(&line) && !(named && hides.contains(&line)) {
                    f.upstream.push(Hit {
                        path: path.clone(),
                        line,
                    });
                }
            }
        }
    }
    f
}

#[cfg(test)]
mod tests {
    use super::*;

    const PAGE_PATCH: &str = "@@ -10,6 +10,7 @@ export async function loadClasses(page) {\n   const res = await fetch(`/api/classes?page=${page}&per_page=10`);\n   const data = await res.json();\n-  return data.items;\n+  return data.items.filter((c) => c.kind !== \"gift_card\");\n }\n";

    #[test]
    fn a_filter_on_a_fetched_page_is_found() {
        let hits = page_filters("web/src/pages/classes.tsx", PAGE_PATCH);
        assert_eq!(hits.len(), 1);
        assert!(hits[0].contains("data.items.filter("));
    }

    #[test]
    fn a_filter_in_a_file_that_fetches_everything_is_not_a_page_filter() {
        let patch = "@@ -1,3 +1,3 @@\n const all = await fetchAll();\n-return all;\n+return all.items.filter((c) => c.active);\n";
        assert!(page_filters("web/src/pages/classes.tsx", patch).is_empty());
    }

    #[test]
    fn a_filter_on_a_local_list_is_not_a_page_filter() {
        let patch = "@@ -1,3 +1,4 @@ const pageSize = 10;\n const tabs = ['a', 'b'];\n+const shown = tabs.filter((t) => t !== 'b');\n";
        assert!(page_filters("web/src/pages/tabs.tsx", patch).is_empty());
    }

    #[test]
    fn tests_are_never_read() {
        assert!(page_filters("web/src/pages/classes.test.tsx", PAGE_PATCH).is_empty());
    }

    const SHAPE_PATCH: &str = "@@ -4,3 +4,4 @@\n const items = await vendor.items();\n+const shown = items.filter((i) => i.schedule.sessions.length > 0);\n";

    #[test]
    fn a_hide_by_schedule_shape_is_found() {
        let hits = pattern_hides("web/src/components/ClassList.tsx", SHAPE_PATCH);
        assert_eq!(hits.len(), 1);
    }

    #[test]
    fn a_hide_by_name_pattern_is_found() {
        let patch = "@@ -1,2 +1,3 @@\n+const shown = items.filter((i) => !/gift/i.test(i.name));\n";
        assert_eq!(pattern_hides("web/src/list.tsx", patch).len(), 1);
        let py = "@@ -1,2 +1,3 @@\n+        if \"gift\" in item[\"name\"].lower():\n+            continue\n";
        assert_eq!(pattern_hides("sync/vendor_items.py", py).len(), 1);
    }

    #[test]
    fn a_hide_by_id_is_not_a_pattern_hide() {
        let patch = "@@ -1,2 +1,3 @@\n+const EXCLUDED_ITEM_IDS = new Set([\"itm_4821\"]); // the vendor's gift card\n+const shown = items.filter((i) => !EXCLUDED_ITEM_IDS.has(i.id));\n";
        assert!(pattern_hides("sync/items.ts", patch).is_empty());
        let py = "@@ -1,2 +1,3 @@\n+        if item[\"id\"] in EXCLUDED_ITEM_IDS:\n+            continue\n";
        assert!(pattern_hides("sync/vendor_items.py", py).is_empty());
    }

    #[test]
    fn a_ticket_that_names_a_record_to_hide_is_known() {
        assert!(names_a_record(
            "The \"Gift card\" item shows up in the class list. It should not show."
        ));
        assert!(names_a_record("Hide vendor item 48213 from the schedule"));
        assert!(!names_a_record("Show only classes that still have seats"));
        assert!(!names_a_record(
            "Add a \"Book now\" button to the class card"
        ));
    }

    #[test]
    fn a_website_filter_for_an_upstream_problem_is_a_note() {
        let f = check(
            &[(
                "web/src/components/ClassList.tsx".into(),
                "modified".into(),
                "@@ -1,2 +1,3 @@\n+const shown = classes.filter((c) => c.visible);\n".into(),
            )],
            "Classes from the vendor show twice",
            "The vendor sync imports each class twice; the fix belongs in the data sync.",
        );
        assert!(f.page_filters.is_empty());
        assert_eq!(f.upstream.len(), 1);
    }
}
