//! How CoderHelm fixes data, built in for every team: at the source, by ID,
//! never after a page of results came back.
//!
//! A ticket asked to stop a vendor's "gift card" item from showing in a
//! website's product list. The run hid it by guessing from its shape (it had
//! no delivery slots), in the website, after the API had already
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
//! [`page_filters`] (a filter on a page of fetched results, in a hunk that
//! fetches the page) and [`pattern_hides`] (a record hidden by a pattern or
//! its shape, when [`named_record`] finds the record a ticket asks to hide
//! and the hunk is about that record).
//!
//! Each rule has a scope, what a change must do for the rule to apply
//! ([`RULES`], `applies_when`). A change that does none of it (memoizing a
//! list, a search box, cleaning text while mapping data) gets nothing from
//! the rule, and a required rule never blocks a change out of its scope:
//! every finding the checks raise carries the fact that put the change in
//! scope as its premise.

/// The rules, in plain words with examples, for the planner and the coder.
pub const GUIDANCE: &str = "How CoderHelm fixes data (built in, for every repository):\n\
     - Fix a data problem where the data comes from. When a record from another system should \
     not show anywhere, exclude it in the sync or import that brings it in, by its ID, not with \
     a filter in the website. Filter in the website only when the ticket is about how the \
     website shows something. Example: a vendor's \"Gift card\" item shows in the product list: \
     exclude its ID in the vendor sync, not `items.filter(...)` in the page.\n\
     - Hide a record by its stable ID, never by a guess from its shape: not by its schedule, \
     its duration, a name pattern or a missing field, which also match real items. Example: \
     `EXCLUDED_ITEM_IDS = [\"itm_4821\"] // the vendor's gift card`, not \
     `items.filter(i => i.variants.length > 0)`.\n\
     - Never filter results after the API paginated them: page one then shows nine of ten and \
     the counts and page numbers are wrong. Hide in the query (a WHERE clause, an API \
     parameter) or upstream, so counts and pages stay right.\n\
     - When the plan puts a change in another repository, that repository gets its own pull \
     request in this run: CoderHelm opens pull requests in every connected repository the plan \
     names. The work is not done while that change is missing.\n\
     - Run a formatter only on the lines you change, never on a whole file. Formatting on lines \
     the change doesn't otherwise touch is put back before the commit.\n\n";

/// What the reviewer is told about the same rules: each one's scope first,
/// and nothing said when a change is outside all three.
pub const REVIEW_RULE: &str = "DATA AT ITS SOURCE: three rules, each with a scope. First decide \
     whether the diff does what a rule's scope names; when it does not, that rule says nothing \
     about this pull request (no finding, no note, no `team_rule`). Memoizing a list, a search \
     or sort box, cleaning or sanitizing text while mapping data, or any change that hides no \
     record is outside all three. (1) Applies when the diff filters the results of a paginated \
     fetch in code (a page of results from an API or a query, then `.filter(...)` on it): a \
     blocking finding, category \"data\", evidence \"verified-defect\", with `failing_input` a \
     page where a hidden item makes the page short and the count wrong: the hiding belongs in \
     the query or upstream. (2) Applies when the ticket names one specific record to hide or \
     exclude AND the diff hides that record: when it hides it by a heuristic (its schedule, \
     duration, a name pattern, a missing field) instead of its stable ID, that is a blocking \
     finding: the heuristic also matches real records, and `failing_input` names one. A diff \
     that hides no record the ticket names is out of scope, whatever patterns it uses. (3) \
     Applies when the planner's findings say the data problem is upstream (a sync, an import, \
     a feed) and the diff filters it in the website instead: one non-blocking note that the \
     fix belongs at the source. A filter the ticket asks for in how the website shows things \
     is none of these. ";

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
/// The rule a website filter for an upstream problem breaks (a note).
pub const UPSTREAM_RULE: &str =
    "a data problem the plan puts upstream is fixed in the sync or import, by the record's ID";

/// One of the rules with its scope: what a change must do for the rule to
/// apply. Outside it, the rule raises nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rule {
    pub title: &'static str,
    pub rule: &'static str,
    pub applies_when: &'static str,
}

/// The three rules and their scopes.
pub const RULES: [Rule; 3] = [
    Rule {
        title: PAGE_FILTER_TITLE,
        rule: PAGE_FILTER_RULE,
        applies_when: "a hunk fetches one page of results (a page, cursor, offset or limit parameter) and the change filters that page's results in code",
    },
    Rule {
        title: PATTERN_HIDE_TITLE,
        rule: BY_ID_RULE,
        applies_when: "the ticket asks to hide or exclude one specific record it names (a quoted name or an ID), and the change hides that record",
    },
    Rule {
        title: UPSTREAM_NOTE_TITLE,
        rule: UPSTREAM_RULE,
        applies_when: "the planner's findings put the data problem upstream, and the change filters it in the website",
    },
];

/// The scope of the rule a finding's title names.
pub fn applies_when(title: &str) -> Option<&'static str> {
    RULES
        .iter()
        .find(|r| r.title == title)
        .map(|r| r.applies_when)
}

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

/// Whether a patch (or one hunk of it) says it fetches one page at a
/// time: a page parameter in the lines it adds or the lines around them.
pub fn paginates(patch: &str) -> bool {
    let t = patch.to_ascii_lowercase().replace(' ', "");
    PAGE_WORDS.iter().any(|w| t.contains(w))
}

/// What says a hunk fetches results: a request, a query, a client call.
const FETCH_WORDS: &[&str] = &[
    "fetch(",
    "axios",
    "await ",
    ".get(",
    ".post(",
    "request(",
    "query(",
    "usequery",
    "useinfinitequery",
    "useswr",
    "api.",
    "client.",
    ".json()",
    "requests.",
    "httpx.",
    "cursor.execute",
    ".findmany(",
    ".find(",
];

/// Whether a hunk fetches results.
fn fetches(hunk: &str) -> bool {
    let t = hunk.to_ascii_lowercase();
    FETCH_WORDS.iter().any(|w| t.contains(w))
}

/// A patch's hunks, each its own text (the `@@` header with its lines). A
/// patch with no header is one hunk.
fn hunks(patch: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for l in patch.lines() {
        if l.starts_with("@@") || out.is_empty() {
            out.push(String::new());
        }
        let h = out.last_mut().expect("a hunk was pushed");
        h.push_str(l);
        h.push('\n');
    }
    out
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

/// The lines a patch adds that filter a page of fetched results in code:
/// only in a hunk that fetches results one page at a time ([`paginates`]
/// and a fetch in the same hunk), so a filter elsewhere in a file that
/// happens to mention a page size is out of scope. Empty for a file the
/// checks don't read.
pub fn page_filters(path: &str, patch: &str) -> Vec<String> {
    if !is_code(path) {
        return Vec::new();
    }
    hunks(patch)
        .iter()
        .filter(|h| paginates(h) && fetches(h))
        .flat_map(|h| {
            added(h)
                .filter(|l| filter_receiver(l).is_some_and(|r| is_results(&r)))
                .map(|l| l.trim().to_string())
                .collect::<Vec<_>>()
        })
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

/// What rewrites text rather than hiding a record: cleaning markup,
/// sanitizing, replacing.
const TRANSFORM_WORDS: &[&str] = &[
    ".replace(",
    ".replaceall(",
    "re.sub(",
    "sanitize",
    "striptags",
    "strip_tags",
    "dompurify",
];

/// Whether a line carries a literal to match against: a quoted string or a
/// regex literal. A pattern test on a variable (`name.includes(query)`) is
/// a search a person types, not a record hidden by a pattern.
fn has_literal(line: &str) -> bool {
    // A regex literal with spaces in it (`/gift card/i`) is still one.
    line.contains('"')
        || line.contains('\'')
        || line.contains('`')
        || has_regex_literal(line)
        || line.matches('/').count() >= 2
}

/// The lines a patch adds that hide or exclude a record by a pattern on
/// its name (a literal: a quoted word or a regex) or a guess from its shape
/// (its schedule, its sessions) rather than its stable ID. A search on what
/// a person typed and a rewrite of text (sanitizing, replacing) hide no
/// record. Empty for a file the checks don't read. Which record the line
/// hides is not read here: [`check`] keeps only the hunks about the record
/// the ticket names.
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
            let rewrite = TRANSFORM_WORDS.iter().any(|w| t.contains(w)) && !t.contains(".filter(");
            let by_pattern = (PATTERN_WORDS.iter().any(|w| t.contains(w)) && has_literal(l))
                || has_regex_literal(l);
            !comment
                && hidden
                && !rewrite
                && (by_pattern || SHAPE_WORDS.iter().any(|w| t.contains(w)))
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
    " hide ",
    " hides ",
    " hiding ",
    " hidden ",
    " remove ",
    " removed ",
    " exclude ",
    " excluded ",
    " excluding ",
    " filter out ",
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

/// The record a ticket asks to hide: its quoted name, its ID, or both.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NamedRecord {
    pub name: Option<String>,
    pub id: Option<String>,
}

/// Words too common to tie a hunk to a record's name.
const NAME_STOPWORDS: &[&str] = &[
    "the", "and", "for", "from", "with", "item", "items", "record", "records", "list", "page",
];

impl NamedRecord {
    /// How the record is named, for a finding's premise.
    pub fn label(&self) -> String {
        match (&self.name, &self.id) {
            (Some(n), Some(i)) => format!("\"{n}\" ({i})"),
            (Some(n), None) => format!("\"{n}\""),
            (None, Some(i)) => i.clone(),
            (None, None) => String::new(),
        }
    }

    /// Whether `text` (a hunk) is about this record: it carries its ID, or
    /// a word of its name.
    pub fn named_in(&self, text: &str) -> bool {
        let t = text.to_ascii_lowercase();
        if self
            .id
            .as_deref()
            .is_some_and(|i| t.contains(&i.to_ascii_lowercase()))
        {
            return true;
        }
        self.name.as_deref().is_some_and(|n| {
            n.to_ascii_lowercase()
                .split(|c: char| !c.is_alphanumeric())
                .filter(|w| w.chars().count() >= 3 && !NAME_STOPWORDS.contains(w))
                .any(|w| t.contains(w))
        })
    }
}

/// The ticket's prose: no code (fenced blocks, inline spans), no links, no
/// markdown heading or list marks. A PR description's `## Summary` or a
/// `#123` reference names no record.
fn prose(ticket: &str) -> String {
    let mut out = String::new();
    let mut fenced = false;
    for line in ticket.lines() {
        let t = line.trim_start();
        if t.starts_with("```") || t.starts_with("~~~") {
            fenced = !fenced;
            continue;
        }
        if fenced {
            continue;
        }
        let t = t.trim_start_matches(['#', '>', '-', '*', ' ']);
        // Inline code spans are code, not the record's name.
        let mut keep = String::new();
        for (i, part) in t.split('`').enumerate() {
            if i % 2 == 0 {
                keep.push_str(part);
            } else {
                keep.push(' ');
            }
        }
        let words: Vec<&str> = keep
            .split_whitespace()
            .filter(|w| !w.contains("://") && !w.starts_with("www."))
            .collect();
        out.push_str(&words.join(" "));
        out.push('\n');
    }
    out
}

/// A token that reads as a record's ID: four or more characters with three
/// digits or more. A ticket key (`ABC-123`), an issue or pull request
/// reference (`#123`), a version (`1.2.3`), a date or a commit hash is not
/// one.
fn record_id(word: &str) -> Option<String> {
    let w = word.trim_matches(|c: char| !c.is_alphanumeric() && c != '_' && c != '-');
    if word.trim_start_matches(['(', '[']).starts_with('#') {
        return None;
    }
    let digits = w.chars().filter(|c| c.is_ascii_digit()).count();
    if w.chars().count() < 4 || digits < 3 || w.contains('.') || w.contains('/') {
        return None;
    }
    // A ticket key: letters, a dash, digits.
    if let Some((k, n)) = w.split_once('-') {
        if !k.is_empty()
            && k.chars().all(|c| c.is_ascii_alphabetic())
            && !n.is_empty()
            && n.chars().all(|c| c.is_ascii_digit())
            && k.chars().any(|c| c.is_ascii_uppercase())
        {
            return None;
        }
    }
    // A date (2026-12-17) or a commit hash.
    if w.chars().all(|c| c.is_ascii_digit() || c == '-') && w.contains('-') {
        return None;
    }
    if w.len() >= 7
        && w.chars().all(|c| c.is_ascii_hexdigit())
        && w.chars().any(|c| c.is_ascii_alphabetic())
    {
        return None;
    }
    Some(w.to_string())
}

/// The first quoted name (2 to 60 characters) in a sentence.
fn quoted_name(sentence: &str) -> Option<String> {
    [('"', '"'), ('\u{201c}', '\u{201d}')]
        .iter()
        .find_map(|(open, close)| {
            let (_, rest) = sentence.split_once(*open)?;
            let end = rest.find(*close)?;
            let n = rest[..end].trim();
            (2..=60).contains(&n.chars().count()).then(|| n.to_string())
        })
}

/// The one record the ticket asks to hide or exclude: a sentence of its
/// prose that asks for something to go away and names it there (a quoted
/// name or an ID). `None` when no sentence does: a ticket about memoizing
/// a list or cleaning text names no record to hide, even when it says
/// "remove" somewhere and quotes something somewhere else.
pub fn named_record(ticket: &str) -> Option<NamedRecord> {
    let text = prose(ticket);
    for sentence in text.split(['.', '!', '?', '\n', ';']) {
        let words: String = sentence
            .to_ascii_lowercase()
            .chars()
            .map(|c| {
                if c.is_alphanumeric() || c == '\'' {
                    c
                } else {
                    ' '
                }
            })
            .collect();
        let lower = format!(
            " {} ",
            words.split_whitespace().collect::<Vec<_>>().join(" ")
        );
        if !HIDE_ASKS.iter().any(|w| lower.contains(w)) {
            continue;
        }
        let name = quoted_name(sentence);
        let id = sentence.split_whitespace().find_map(record_id);
        if name.is_some() || id.is_some() {
            return Some(NamedRecord { name, id });
        }
    }
    None
}

/// Whether the ticket names one specific record to hide or exclude
/// ([`named_record`]).
pub fn names_a_record(ticket: &str) -> bool {
    named_record(ticket).is_some()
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
    /// Why the change is in the rule's scope, in words: the fact a required
    /// rule rests on (`review_rules::require`).
    pub scope: String,
}

/// What the checks find in a diff (`files`: path, status, patch), with
/// `ticket` the ticket's words and `plan` the planner's findings: page
/// filters (only in a hunk that fetches a page), pattern hides (only when
/// the ticket names a record to hide and the hunk is about that record),
/// and website exclusions the plan puts upstream (only when it does). A
/// change outside every scope finds nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Found {
    pub page_filters: Vec<Hit>,
    pub pattern_hides: Vec<Hit>,
    pub upstream: Vec<Hit>,
}

/// Reads a diff for the three checks.
pub fn check(files: &[(String, String, String)], ticket: &str, plan: &str) -> Found {
    let mut f = Found::default();
    let named = named_record(ticket);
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
                scope: "this hunk fetches one page of results and filters that page in code"
                    .to_string(),
            });
        }
        // A pattern hide is in scope only in a hunk about the record the
        // ticket asks to hide: a regex or a schedule check anywhere else
        // hides nothing the ticket names.
        let mut hides: Vec<String> = Vec::new();
        if let Some(rec) = &named {
            for h in hunks(patch).iter().filter(|h| rec.named_in(h)) {
                for l in pattern_hides(path, h) {
                    if hides.contains(&l) {
                        continue;
                    }
                    f.pattern_hides.push(Hit {
                        path: path.clone(),
                        line: l.clone(),
                        scope: format!(
                            "the ticket asks to hide {}, and this hunk is about that record",
                            rec.label()
                        ),
                    });
                    hides.push(l);
                }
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
                if !pages.contains(&line) && !hides.contains(&line) {
                    f.upstream.push(Hit {
                        path: path.clone(),
                        line,
                        scope: "the planner's findings put this data problem upstream".to_string(),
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

    const PAGE_PATCH: &str = "@@ -10,6 +10,7 @@ export async function loadProducts(page) {\n   const res = await fetch(`/api/products?page=${page}&per_page=10`);\n   const data = await res.json();\n-  return data.items;\n+  return data.items.filter((c) => c.kind !== \"gift_card\");\n }\n";

    #[test]
    fn a_filter_on_a_fetched_page_is_found() {
        let hits = page_filters("web/src/pages/products.tsx", PAGE_PATCH);
        assert_eq!(hits.len(), 1);
        assert!(hits[0].contains("data.items.filter("));
    }

    #[test]
    fn a_filter_in_a_file_that_fetches_everything_is_not_a_page_filter() {
        let patch = "@@ -1,3 +1,3 @@\n const all = await fetchAll();\n-return all;\n+return all.items.filter((c) => c.active);\n";
        assert!(page_filters("web/src/pages/products.tsx", patch).is_empty());
    }

    #[test]
    fn a_filter_on_a_local_list_is_not_a_page_filter() {
        let patch = "@@ -1,3 +1,4 @@ const pageSize = 10;\n const tabs = ['a', 'b'];\n+const shown = tabs.filter((t) => t !== 'b');\n";
        assert!(page_filters("web/src/pages/tabs.tsx", patch).is_empty());
    }

    #[test]
    fn tests_are_never_read() {
        assert!(page_filters("web/src/pages/products.test.tsx", PAGE_PATCH).is_empty());
    }

    const SHAPE_PATCH: &str = "@@ -4,3 +4,4 @@\n const items = await vendor.items();\n+const shown = items.filter((i) => i.delivery.slots.length > 0);\n";

    #[test]
    fn a_hide_by_schedule_shape_is_found() {
        let hits = pattern_hides("web/src/components/ProductList.tsx", SHAPE_PATCH);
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
            "The \"Gift card\" item shows up in the product list. It should not show."
        ));
        assert!(names_a_record("Hide vendor item 48213 from the catalog"));
        assert!(!names_a_record(
            "Show only products that are still in stock"
        ));
        assert!(!names_a_record(
            "Add an \"Add to cart\" button to the product card"
        ));
    }

    #[test]
    fn a_website_filter_for_an_upstream_problem_is_a_note() {
        let f = check(
            &[(
                "web/src/components/ProductList.tsx".into(),
                "modified".into(),
                "@@ -1,2 +1,3 @@\n+const shown = products.filter((c) => c.visible);\n".into(),
            )],
            "Products from the vendor show twice",
            "The vendor sync imports each product twice; the fix belongs in the data sync.",
        );
        assert!(f.page_filters.is_empty());
        assert_eq!(f.upstream.len(), 1);
    }

    /// A pull request that memoizes a list to cut re-renders: its
    /// description says "remove" and carries a heading and a reference, and
    /// its diff filters by what a person types.
    const MEMO_BODY: &str = "## Summary\nWrap `OrderTable` in `React.memo` and memoize the visible rows to remove extra re-renders when the parent ticks.\n\n## Testing\n- Profiled before and after (#4821)\n- Closes ENG-2041\n";
    const MEMO_PATCH: &str = "@@ -12,9 +12,14 @@ export function OrderTable({ orders, query, page }) {\n-  const rows = orders.filter((m) => m.name.toLowerCase().includes(query.toLowerCase()));\n+  const rows = useMemo(\n+    () => orders.filter((m) => m.name.toLowerCase().includes(query.toLowerCase())),\n+    [orders, query],\n+  );\n+  const upcoming = useMemo(() => rows.filter((m) => m.shipments.length > 0), [rows]);\n   return <Table rows={upcoming} page={page} limit={25} />;\n }\n";

    /// A pull request that cleans word-processor markup out of
    /// descriptions while mapping records.
    const SANITIZE_BODY: &str = "Descriptions pasted from a word processor carry \"MsoNormal\" classes and empty paragraphs. Strip that markup while mapping products so the page renders clean text.";
    const SANITIZE_PATCH: &str = "@@ -30,6 +30,15 @@ def to_product(raw):\n+def clean_description(html):\n+    if not html:\n+        return \"\"\n+    html = re.sub(r'\\sclass=\"?Mso[^\" >]*\"?', \"\", html)\n+    html = re.sub(r\"<o:p>\\s*</o:p>\", \"\", html, flags=re.I)\n+    return html.strip()\n+\n+def keep_classes(node):\n+    return [c for c in node[\"class\"] if not c.lower().startswith(\"mso\")]\n+\n def to_product(raw):\n     return {\n-        \"description\": raw[\"description\"],\n+        \"description\": clean_description(raw[\"description\"]),\n     }\n";

    fn diff(path: &str, patch: &str) -> Vec<(String, String, String)> {
        vec![(path.to_string(), "modified".to_string(), patch.to_string())]
    }

    #[test]
    fn a_memoized_list_is_outside_every_rule() {
        assert_eq!(named_record(MEMO_BODY), None);
        assert_eq!(
            check(
                &diff("web/src/components/OrderTable.tsx", MEMO_PATCH),
                MEMO_BODY,
                ""
            ),
            Found::default()
        );
    }

    #[test]
    fn a_sanitizer_is_outside_every_rule() {
        // It quotes a class name, but no sentence asks to hide a record.
        assert_eq!(named_record(SANITIZE_BODY), None);
        assert_eq!(
            check(&diff("sync/products.py", SANITIZE_PATCH), SANITIZE_BODY, ""),
            Found::default()
        );
        // Rewriting text hides no record, under any ticket.
        let rewrite =
            "@@ -1,2 +1,3 @@\n+    html = re.sub(r\"<o:p>\\s*</o:p>\", \"\", html, flags=re.I)\n";
        assert!(pattern_hides("sync/products.py", rewrite).is_empty());
    }

    #[test]
    fn a_pattern_hide_in_a_hunk_about_another_thing_is_out_of_scope() {
        // The ticket names a record, and the diff has a pattern filter, but
        // not on that record.
        let ticket = "The \"Gift card\" item shows up in the product list. It should not show.";
        let patch =
            "@@ -1,2 +1,3 @@\n+const staff = people.filter((p) => !/contractor/i.test(p.role));\n";
        assert_eq!(
            check(&diff("web/src/staff.tsx", patch), ticket, ""),
            Found::default()
        );
    }

    #[test]
    fn a_named_record_hidden_by_a_name_regex_is_in_scope() {
        let ticket = "The \"Gift card\" item shows up in the product list. It should not show.";
        let patch =
            "@@ -1,2 +1,3 @@\n+const shown = items.filter((i) => !/gift card/i.test(i.name));\n";
        let f = check(&diff("web/src/list.tsx", patch), ticket, "");
        assert_eq!(f.pattern_hides.len(), 1);
        assert!(
            f.pattern_hides[0].scope.contains("\"Gift card\""),
            "{:?}",
            f
        );
        assert!(f.page_filters.is_empty() && f.upstream.is_empty());
    }

    #[test]
    fn what_names_a_record_and_what_does_not() {
        assert_eq!(
            named_record("Hide vendor item 48213 from the catalog"),
            Some(NamedRecord {
                name: None,
                id: Some("48213".into())
            })
        );
        // A heading, an issue reference, a ticket key, a date and a commit
        // hash name no record.
        assert_eq!(
            named_record("## Remove\nRemove the flicker (#1234, ENG-5521, 2026-12-01, 9f3c2a1b)"),
            None
        );
        // "remove" in one sentence and a quote in another: no record.
        assert_eq!(
            named_record("Remove extra re-renders. The header says \"Orders\"."),
            None
        );
        // A quote inside inline code is code.
        assert_eq!(named_record("Remove the `\"Orders\"` re-render"), None);
    }

    #[test]
    fn every_rule_states_when_it_applies() {
        for r in RULES {
            assert!(!r.applies_when.is_empty(), "{}", r.title);
            assert_eq!(applies_when(r.title), Some(r.applies_when));
        }
        assert!(REVIEW_RULE.contains("says nothing"));
    }

    #[test]
    fn a_filter_far_from_the_fetch_is_not_a_page_filter() {
        // The file paginates in one hunk and filters a local list in another.
        let patch = "@@ -1,3 +1,3 @@\n const res = await fetch(`/api/a?page=${p}`);\n@@ -40,2 +40,3 @@ function Legend() {\n+  const rows = list.filter((r) => r.visible);\n";
        assert!(page_filters("web/src/pages/a.tsx", patch).is_empty());
    }
}
