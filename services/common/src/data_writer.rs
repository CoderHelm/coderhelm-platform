//! Data fixes go where the data is written.
//!
//! A ticket about records showing where they should not ("inactive vendors
//! still show on the vendor page") is fixed in the repository that writes
//! those records, not with a filter in the screen that shows them, unless
//! the ticket is about how that screen shows them. The app map already
//! knows who writes what: its data links (`k: "data"`, labelled
//! `writes <table>` or `reads <table>`, with the `tables` they touch) tie a
//! file to a table. [`writers`] finds the tables a ticket names and the
//! repositories whose files write them; [`planner_block`] tells the planner
//! where to plan the fix, or, when the map shows no writer, to say so and
//! ask rather than guess a filter in the frontend.

use std::collections::BTreeSet;

use serde::Serialize;
use serde_json::Value;

/// Most writers named to the planner.
pub const MAX_WRITERS: usize = 6;

/// Words that make a ticket about data shown wrongly.
const SHOWN: &[&str] = &[
    "showing",
    "shows up",
    "show up",
    "showing up",
    "shown",
    "appear",
    "appears",
    "appearing",
    "displayed",
    "displaying",
    "visible",
    "listed",
    "should not show",
    "shouldn't show",
    "should not appear",
    "shouldn't appear",
    "should not be listed",
    "still show",
    "still shows",
];

/// Words that make it about records (data), not layout.
const RECORDS: &[&str] = &[
    "record",
    "records",
    "rows",
    "row",
    "entries",
    "entry",
    "data",
    "duplicate",
    "duplicates",
    "inactive",
    "deleted",
    "archived",
    "stale",
    "wrong",
    "excluded",
    "exclude",
    "test",
];

/// Words that make it about how a screen shows something (the screen's
/// repository is then the right place).
const PRESENTATION: &[&str] = &[
    "layout",
    "styling",
    "style",
    "css",
    "font",
    "color",
    "colour",
    "alignment",
    "aligned",
    "spacing",
    "mobile",
    "responsive",
    "sort order",
    "sorted",
    "format",
    "formatted",
    "truncated",
    "overflow",
    "tooltip",
    "dark mode",
];

fn padded(s: &str) -> String {
    let mut out = String::from(" ");
    for c in s.chars() {
        out.push(if c.is_alphanumeric() || c == '\'' {
            c.to_ascii_lowercase()
        } else {
            ' '
        });
    }
    out.push(' ');
    out.split_whitespace()
        .fold(String::from(" "), |mut acc, w| {
            acc.push_str(w);
            acc.push(' ');
            acc
        })
}

fn has_any(p: &str, words: &[&str]) -> bool {
    words.iter().any(|w| p.contains(&format!(" {w} ")))
}

/// The ticket is about records showing where they should not (or missing
/// where they should), and not about how a screen lays them out.
pub fn about_data_shown(title: &str, body: &str) -> bool {
    let p = padded(&format!("{title}\n{body}"));
    has_any(&p, SHOWN) && has_any(&p, RECORDS) && !has_any(&p, PRESENTATION)
}

/// One word without a plural ending.
fn stem(w: &str) -> String {
    let w = w.to_ascii_lowercase();
    if w.len() > 4 && w.ends_with("ies") {
        format!("{}y", &w[..w.len() - 3])
    } else if w.len() > 3 && (w.ends_with("ses") || w.ends_with("xes")) {
        w[..w.len() - 2].to_string()
    } else if w.len() > 3 && w.ends_with('s') && !w.ends_with("ss") {
        w[..w.len() - 1].to_string()
    } else {
        w
    }
}

/// Table name parts that say nothing about what it holds.
const GENERIC: &[&str] = &[
    "tbl", "table", "dim", "fact", "fct", "stg", "raw", "src", "public", "dbo", "v", "vw", "view",
];

/// The words of a table's name (`public.program_vendors` gives `program`,
/// `vendor`).
fn table_words(table: &str) -> Vec<String> {
    let last = table.rsplit('.').next().unwrap_or(table);
    let mut words: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut prev_lower = false;
    for c in last.chars() {
        if c == '_' || c == '-' || c == ' ' {
            if !cur.is_empty() {
                words.push(std::mem::take(&mut cur));
            }
            prev_lower = false;
            continue;
        }
        if c.is_uppercase() && prev_lower && !cur.is_empty() {
            words.push(std::mem::take(&mut cur));
        }
        prev_lower = c.is_lowercase();
        cur.push(c);
    }
    if !cur.is_empty() {
        words.push(cur);
    }
    words
        .into_iter()
        .map(|w| stem(&w))
        .filter(|w| w.len() > 1 && !GENERIC.contains(&w.as_str()))
        .collect()
}

/// The ticket names the table: every word of its name is in the ticket.
pub fn names_table(ticket: &str, table: &str) -> bool {
    let words: BTreeSet<String> = padded(ticket)
        .split_whitespace()
        .map(|w| stem(w.trim_end_matches("'s").trim_matches('\'')))
        .collect();
    let need = table_words(table);
    !need.is_empty() && need.iter().all(|w| words.contains(w))
}

/// A file that writes a table the ticket names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Writer {
    pub table: String,
    /// `owner/name`.
    pub repo: String,
    /// The file on the map (`folder/path`).
    pub file: String,
    /// `file:line` of the write.
    pub at: String,
}

/// What the map says about the records a ticket is about.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Found {
    /// The tables the ticket names that the map knows.
    pub tables: Vec<String>,
    /// The files that write them, by repository.
    pub writers: Vec<Writer>,
    /// The repositories whose files only read them.
    pub readers: Vec<String>,
}

fn arr<'a>(v: &'a Value, k: &str) -> impl Iterator<Item = &'a Value> {
    v[k].as_array().into_iter().flatten()
}

/// The repository (`owner/name`) a map file belongs to.
fn repo_of(graph: &Value, path: &str) -> String {
    let folder = arr(graph, "files")
        .find(|f| f["p"].as_str() == Some(path))
        .and_then(|f| f["r"].as_str())
        .map(str::to_string)
        .unwrap_or_else(|| path.split('/').next().unwrap_or("").to_string());
    graph["coderhelm"]["repos"][&folder]
        .as_str()
        .map(str::to_string)
        .unwrap_or(folder)
}

fn first_at(l: &Value, fallback: &str) -> String {
    arr(l, "evidence")
        .find_map(|e| {
            Some(format!(
                "{}:{}",
                e["file"].as_str().filter(|f| !f.is_empty())?,
                e["line"].as_u64().unwrap_or(1).max(1)
            ))
        })
        .unwrap_or_else(|| format!("{fallback}:1"))
}

/// The tables `ticket` names that the map's data links touch, the files
/// that write them, and the repositories that only read them.
pub fn writers(graph: &Value, ticket: &str) -> Found {
    let mut found = Found::default();
    let mut readers: BTreeSet<String> = BTreeSet::new();
    let mut writing: BTreeSet<String> = BTreeSet::new();
    for l in arr(graph, "links").filter(|l| l["k"] == "data") {
        let from = l["a"].as_str().unwrap_or("").trim_start_matches("f:");
        for t in arr(l, "tables").filter_map(Value::as_str) {
            if !names_table(ticket, t) {
                continue;
            }
            if !found.tables.iter().any(|x| x == t) {
                found.tables.push(t.to_string());
            }
            let repo = repo_of(graph, from);
            let writes = arr(l, "labels")
                .filter_map(Value::as_str)
                .any(|x| x.eq_ignore_ascii_case(&format!("writes {t}")));
            if writes {
                writing.insert(repo.clone());
                if found.writers.len() < MAX_WRITERS
                    && !found.writers.iter().any(|w| w.file == from && w.table == t)
                {
                    found.writers.push(Writer {
                        table: t.to_string(),
                        repo,
                        file: from.to_string(),
                        at: first_at(l, from),
                    });
                }
            } else {
                readers.insert(repo);
            }
        }
    }
    found.readers = readers.difference(&writing).cloned().collect();
    found
}

/// What the planner is told about a ticket on data shown wrongly: where
/// the records are written (plan the fix there, and change the screen's
/// repository only for how it shows them), or that the map shows no
/// writer (say so in the plan and ask, never guess a filter in the
/// frontend). Empty for any other ticket.
pub fn planner_block(title: &str, body: &str, graph: Option<&Value>, run_repo: &str) -> String {
    if !about_data_shown(title, body) {
        return String::new();
    }
    let found = graph
        .map(|g| writers(g, &format!("{title}\n{body}")))
        .unwrap_or_default();
    let mut out = String::from("\n\n## Where this data is written\n");
    if found.writers.is_empty() {
        let what = if found.tables.is_empty() {
            "the records this ticket is about".to_string()
        } else {
            found
                .tables
                .iter()
                .map(|t| format!("`{t}`"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        out.push_str(&format!(
            "This ticket is about records showing where they should not. The app map does not \
             show which repository writes {what}. A record that should not show anywhere is fixed \
             where it is written, not hidden with a filter in the screen that shows it. Say in \
             design.md that the writer is not known, and put the question \"Which repository \
             writes {what}?\" in your questions, unless the ticket or the team's rules already \
             name it. Do not plan a frontend filter in place of that answer.\n"
        ));
        return out;
    }
    let mut repos: Vec<&str> = Vec::new();
    for w in &found.writers {
        if !repos.contains(&w.repo.as_str()) {
            repos.push(&w.repo);
        }
    }
    out.push_str(
        "This ticket is about records showing where they should not. The app map shows where \
         they are written:\n",
    );
    for w in &found.writers {
        out.push_str(&format!(
            "- `{}` is written by {} at {}\n",
            w.table, w.repo, w.at
        ));
    }
    if !found.readers.is_empty() {
        out.push_str(&format!(
            "Only read (shown) in: {}.\n",
            found.readers.join(", ")
        ));
    }
    let elsewhere = !repos.iter().any(|r| r.eq_ignore_ascii_case(run_repo));
    out.push_str(&format!(
        "Plan the fix where the records are written ({}){}. Change the repository that shows \
         them only if the ticket is about how it shows them. Name the writer's file:line in \
         design.md.\n",
        repos.join(", "),
        if elsewhere {
            format!(
                ": that is not {run_repo}, so the plan's tasks for the fix are in {}",
                repos.join(" and ")
            )
        } else {
            String::new()
        }
    ));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A small invented map: a web app that shows vendors, a sync job that
    /// writes them.
    fn fixture() -> Value {
        json!({
            "coderhelm": { "repos": { "web": "acme/web", "sync": "acme/data-sync" } },
            "files": [
                { "p": "web/src/pages/vendors.tsx", "r": "web" },
                { "p": "web/src/api/vendors.ts", "r": "web" },
                { "p": "sync/jobs/load_vendors.py", "r": "sync" },
                { "p": "sync/models/vendor.py", "r": "sync" }
            ],
            "links": [
                { "a": "f:sync/jobs/load_vendors.py", "b": "f:sync/models/vendor.py", "k": "data",
                  "labels": ["writes program_vendors"], "tables": ["program_vendors"],
                  "evidence": [{ "file": "sync/jobs/load_vendors.py", "line": 42 }] },
                { "a": "f:web/src/api/vendors.ts", "b": "f:sync/models/vendor.py", "k": "data",
                  "labels": ["reads program_vendors"], "tables": ["program_vendors"],
                  "evidence": [{ "file": "web/src/api/vendors.ts", "line": 9 }] },
                { "a": "f:web/src/pages/vendors.tsx", "b": "f:web/src/api/vendors.ts", "k": "import" }
            ]
        })
    }

    #[test]
    fn the_planner_is_sent_to_the_repository_that_writes_the_records() {
        let title = "Inactive vendors still show on the program vendor page";
        let body =
            "Vendors removed from a program are still listed. They should not show anywhere.";
        let block = planner_block(title, body, Some(&fixture()), "acme/web");
        assert!(
            block.contains(
                "`program_vendors` is written by acme/data-sync at sync/jobs/load_vendors.py:42"
            ),
            "{block}"
        );
        assert!(block.contains("Only read (shown) in: acme/web."), "{block}");
        assert!(
            block.contains(
                "that is not acme/web, so the plan's tasks for the fix are in acme/data-sync"
            ),
            "{block}"
        );
        let f = writers(&fixture(), &format!("{title}\n{body}"));
        assert_eq!(f.writers.len(), 1);
        assert_eq!(f.writers[0].repo, "acme/data-sync");
    }

    #[test]
    fn an_unknown_writer_is_asked_about_not_guessed() {
        let title = "Archived invoices are showing in the dashboard list";
        let body = "These records should not appear.";
        let block = planner_block(title, body, Some(&fixture()), "acme/web");
        assert!(
            block.contains("does not show which repository writes"),
            "{block}"
        );
        assert!(block.contains("Which repository writes"), "{block}");
        assert!(block.contains("Do not plan a frontend filter"), "{block}");
        // No map at all says the same.
        assert!(planner_block(title, body, None, "acme/web").contains("Which repository writes"));
    }

    #[test]
    fn only_tickets_about_data_shown_get_the_block() {
        assert!(planner_block(
            "Add a vendor export button",
            "Export vendors to CSV.",
            Some(&fixture()),
            "acme/web"
        )
        .is_empty());
        // How the screen shows them is the screen's repository's work.
        assert!(!about_data_shown(
            "Vendor rows are showing with the wrong font on mobile",
            ""
        ));
        assert!(about_data_shown("Duplicate vendor entries showing", ""));
    }

    #[test]
    fn table_names_match_by_their_words() {
        assert!(names_table(
            "program vendors are listed",
            "public.program_vendors"
        ));
        assert!(names_table("a vendor's programs", "ProgramVendors"));
        assert!(!names_table("vendors are listed", "program_vendors"));
        assert!(names_table("the categories page", "dim_category"));
    }
}
