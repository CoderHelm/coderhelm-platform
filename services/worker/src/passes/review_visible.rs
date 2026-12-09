//! Whether a change is one a person sees, judged from what the diff does.
//!
//! The end-to-end spec check read "a change a person sees" from changed
//! paths alone, so a crawler's `robots.ts` under `app/` was held for a
//! browser spec that proves nothing about it, round after round, against the
//! author's reply. A path says where a file lives, not what the change does.
//!
//! The reviewer now reports, for each changed file that may render in a
//! browser, whether the change alters what a person sees (`visible`, a
//! [`VisibleRead`]), with the diff line that shows it. The paths stay a hint
//! the read starts from, and the answer when no read was made for a file
//! that is plainly a page or a component. Crawler output, metadata routes,
//! API handlers, configuration and server-only code are not visible
//! changes. A visible change is held for an end-to-end spec only when the
//! read quotes the diff line that shows it and no test already proves the
//! changed behaviour ([`judge`]).

use serde::Deserialize;

use super::minimal_change::Diff;
use super::review_acceptance::shown_line;

/// The reviewer's instructions for `visible`.
pub const VISIBLE_PROMPT_RULE: &str = "VISIBLE CHANGES: for each changed file that might render in a \
     person's browser (a file under a page, route, layout, component, view or feature folder, \
     whatever its name), report in `visible` whether THIS CHANGE alters what a person sees \
     (UI, a flow, visible content). The path is only a hint: read what the diff does. A \
     crawler file (robots, sitemap), a manifest, a metadata or social-image route, an API route \
     handler, middleware, configuration, tracking that renders nothing, and server-only code are \
     not visible: `visible`: \"no\". For a file you call visible (\"yes\"), `shows` copies the diff \
     line that changes what renders, exactly. `proven_by` is the path of an existing test (unit, \
     integration or end-to-end) that asserts the exact behaviour the change makes, or empty when \
     none does; a unit test that asserts the changed output counts. `spec_adds` is one sentence \
     only when a browser spec would show something no other test does, else empty. When a person \
     replied to a finding about an end-to-end spec, judge their reason on the diff and the tests, \
     not on who wrote it: when it holds, report \"no\"; when it doesn't, keep \"yes\" and your \
     `shows` is the answer. ";

/// The reviewer's read of one changed file.
#[derive(Debug, Clone, Deserialize, Default, PartialEq, Eq)]
pub struct VisibleRead {
    /// The changed file, as in the diff.
    #[serde(default)]
    pub file: String,
    /// "yes", "no" or "unclear".
    #[serde(default)]
    pub visible: String,
    /// The diff line that changes what renders, copied.
    #[serde(default)]
    pub shows: String,
    /// One sentence on why.
    #[serde(default)]
    pub why: String,
    /// An existing test that asserts the exact changed behaviour.
    #[serde(default)]
    pub proven_by: String,
    /// What a browser spec would add that no other test shows.
    #[serde(default)]
    pub spec_adds: String,
}

/// What the judgment says about one file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Judged {
    /// A person sees it, with the evidence.
    Visible { shows: String, at: u64, why: String },
    /// Not something a person sees, or a test already proves it. A
    /// `suggestion` when a spec would still add something.
    Settled { suggestion: Option<String> },
    /// Nothing shows either way; a note says why.
    Unsure(String),
}

fn norm(p: &str) -> &str {
    p.trim().trim_matches('`').trim_start_matches("./")
}

/// A file that is plainly something a person sees: a component or view of a
/// UI framework, or a page of an app. Anything else (a handler under a
/// `routes` folder, a schema, a stylesheet) is not held without a read.
fn hint_visible(path: &str) -> bool {
    let p = path.to_ascii_lowercase();
    let name = p.rsplit('/').next().unwrap_or(&p);
    let ext = name.rsplit('.').next().unwrap_or("");
    let stem = name.split('.').next().unwrap_or(name);
    let component = ["tsx", "jsx", "vue", "svelte", "astro"].contains(&ext)
        || (format!("/{p}").contains("/components/") && common::pr_facts::is_ui(&p));
    component || stem == "page" || stem == "+page"
}

/// The judgment of one file. `changed` and `tree` say whether the test a
/// read names exists.
pub fn judge(
    file: &str,
    diff: &Diff,
    reads: &[VisibleRead],
    changed: &[String],
    tree: &[String],
) -> Judged {
    let Some(read) = reads.iter().find(|r| norm(&r.file) == file) else {
        // No read: a page or a component is a visible change by its kind;
        // any other file is not held on its path alone.
        return if hint_visible(file) {
            Judged::Visible {
                shows: String::new(),
                at: 0,
                why: "it is a page or a component".into(),
            }
        } else {
            Judged::Settled { suggestion: None }
        };
    };
    let suggestion = Some(read.spec_adds.trim().to_string()).filter(|s| !s.is_empty());
    match read.visible.trim().to_ascii_lowercase().as_str() {
        "no" | "false" => Judged::Settled { suggestion },
        "yes" | "true" => {
            let proof = norm(&read.proven_by);
            if !proof.is_empty()
                && common::preview::may_be_test(proof)
                && (changed.iter().any(|c| c == proof) || tree.iter().any(|t| t == proof))
            {
                return Judged::Settled { suggestion };
            }
            let patch = diff
                .iter()
                .find(|(p, s, _)| p == file && s != "removed")
                .map(|(_, _, patch)| patch.as_str())
                .unwrap_or("");
            match shown_line(patch, &read.shows) {
                Some(at) => Judged::Visible {
                    shows: read.shows.trim().trim_start_matches(['+', ' ']).to_string(),
                    at,
                    why: read.why.trim().trim_end_matches('.').to_string(),
                },
                None => Judged::Unsure(
                    "the read calls it visible but quotes no line of the diff that shows it".into(),
                ),
            }
        }
        _ => Judged::Unsure(format!(
            "the read could not tell: {}",
            read.why.trim().trim_end_matches('.')
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(path: &str, patch: &str) -> Vec<(String, String, String)> {
        vec![(path.into(), "modified".into(), patch.into())]
    }
    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }
    fn read(file: &str, visible: &str) -> VisibleRead {
        VisibleRead {
            file: file.into(),
            visible: visible.into(),
            ..Default::default()
        }
    }

    #[test]
    fn crawler_output_is_not_visible_whatever_the_path() {
        let diff = d(
            "web/src/app/robots.ts",
            "@@ -1,3 +1,4 @@\n+  disallow: ['/metrics/'],\n",
        );
        let j = judge(
            "web/src/app/robots.ts",
            &diff,
            &[read("web/src/app/robots.ts", "no")],
            &[],
            &[],
        );
        assert_eq!(j, Judged::Settled { suggestion: None });
    }

    #[test]
    fn a_file_with_no_read_is_held_only_when_it_is_a_page_or_component() {
        let none: Vec<(String, String, String)> = vec![];
        assert!(matches!(
            judge("web/src/app/robots.ts", &none, &[], &[], &[]),
            Judged::Settled { .. }
        ));
        assert!(matches!(
            judge("web/src/app/cart/page.tsx", &none, &[], &[], &[]),
            Judged::Visible { .. }
        ));
    }

    #[test]
    fn a_handler_or_schema_with_no_read_is_not_held_on_its_path() {
        let none: Vec<(String, String, String)> = vec![];
        for p in [
            "web/src/routes/api/orders.ts",
            "web/src/schemas/order.ts",
            "web/src/styles/site.css",
        ] {
            assert!(matches!(
                judge(p, &none, &[], &[], &[]),
                Judged::Settled { .. }
            ));
        }
    }

    #[test]
    fn a_visible_read_needs_the_diff_line_and_no_proving_test() {
        let diff = d(
            "web/src/app/cart/page.tsx",
            "@@ -1,2 +1,3 @@\n+  <h1>Your cart</h1>\n",
        );
        let mut r = read("web/src/app/cart/page.tsx", "yes");
        r.shows = "<h1>Your cart</h1>".into();
        assert!(matches!(
            judge("web/src/app/cart/page.tsx", &diff, &[r.clone()], &[], &[]),
            Judged::Visible { at: 1, .. }
        ));
        // A quote that isn't in the diff is a note, not a block.
        r.shows = "<h2>Nothing like this</h2>".into();
        assert!(matches!(
            judge("web/src/app/cart/page.tsx", &diff, &[r.clone()], &[], &[]),
            Judged::Unsure(_)
        ));
        // A test the tree has that asserts the exact behaviour proves it.
        r.shows = "<h1>Your cart</h1>".into();
        r.proven_by = "web/src/test/cart.test.tsx".into();
        assert!(matches!(
            judge(
                "web/src/app/cart/page.tsx",
                &diff,
                &[r.clone()],
                &[],
                &s(&["web/src/test/cart.test.tsx"])
            ),
            Judged::Settled { .. }
        ));
        // A path that names no test, or no file, proves nothing.
        r.proven_by = "web/src/app/cart/other.tsx".into();
        assert!(matches!(
            judge(
                "web/src/app/cart/page.tsx",
                &diff,
                &[r],
                &[],
                &s(&["web/src/app/cart/other.tsx"])
            ),
            Judged::Visible { .. }
        ));
    }

    #[test]
    fn a_spec_that_would_add_something_is_a_suggestion() {
        let mut r = read("web/src/app/feed.xml/route.ts", "no");
        r.spec_adds = "a browser spec would show the feed link in the footer".into();
        let none: Vec<(String, String, String)> = vec![];
        assert_eq!(
            judge("web/src/app/feed.xml/route.ts", &none, &[r], &[], &[]),
            Judged::Settled {
                suggestion: Some("a browser spec would show the feed link in the footer".into())
            }
        );
    }
}
