//! What a repository requires of a change, and the findings that block
//! because of it whatever the model called them.
//!
//! The verdict is a function of the findings and the team's policy, never the
//! model's free choice. Four kinds of finding block by rule ([`mandatory`]),
//! and no later model-side step can make them a note (a critic, the team's
//! calibration, the late-blocker rule, a second look at the same commit, the
//! stop judge). That immunity covers those steps only: a person's reasoned
//! reply to the finding is judged on its merits against the diff, the tests
//! and what the change affects, and when the reason holds the finding is
//! dropped, the verdict follows on the same head, and the reply says why
//! (`settles`, `review_pr`):
//!
//! - **A rule the repository requires, broken.** "Require tests" makes a
//!   missing test for a behavior change blocking; a line of the team's or the
//!   repository's instructions written with MUST, MUST NOT, NEVER, REQUIRED or
//!   ALWAYS in capitals is a required rule. Only a stated exemption that the
//!   changed files bear out lifts it ([`check_exemption`]): docs only, config
//!   only, generated files only, tests only, or a pure refactor with the
//!   existing test that proves it. "No test runner in this package" is never
//!   an exemption: the finding says to add the runner the rest of the
//!   repository uses, and the test.
//! - **A failing check on this head** that the PR caused.
//! - **A critical path with no proof**: the change is on something another
//!   system validates or depends on (a signed header, auth, payments, data
//!   writes, a public contract, a deploy step) and no test, check or lookup
//!   shows it holds.
//! - **A possible break of the change's main path, unchecked**: the finding
//!   is about code every request or run of the change goes through
//!   (`main_path`), and neither the reviewer nor the PR's own verification
//!   settled it (no `proof`). It blocks as "needs a check" naming the check
//!   that settles it ([`main_path_unchecked`]); a check that shows it
//!   harmless makes it a note, one that shows it wrong makes it a defect.
//!   "Not verified" is never the last word on a main-path risk.
//!
//! The misses behind it: a new hash for the header a CDN signs uploads with,
//! in a repository that requires tests, was approved with the missing test
//! posted as "a suggestion only" because the package had no test runner
//! (2026-11-10); and an audit of 267 reviews with structured findings found
//! 31 approvals whose own notes named a failing check, a shown defect, a
//! missed goal, a security problem or a critical path with no proof.

use super::review_agent::Finding;

/// Holds `f` to the required `rule`, resting on `premise`: what the check
/// read in the repository and saw hold (the file is one the suite loads,
/// the spec opens an outside page, the diff line that misses the
/// criterion). Every required rule is set here, with the premise it was
/// checked on; a required rule with no premise checked (an empty one) is
/// never a block ([`mandatory`]): the review posts it as a note and says
/// what wasn't checked ([`unchecked_premise`]).
pub fn require(f: &mut Finding, rule: &str, premise: &str) {
    f.required = Some(rule.to_string());
    let premise = premise.trim();
    f.premise = (!premise.is_empty()).then(|| premise.to_string());
}

/// Why a finding held by a required rule is a note: nothing checked the
/// premise its rule rests on against the repository.
pub fn unchecked_premise(f: &Finding) -> Option<String> {
    (f.required.is_some() && f.premise.is_none() && f.exempt.is_none()).then(|| {
        "A note, not a block: what the rule it cites rests on wasn't checked against the repository (the file's kind, what the suite loads, the page the test opens), so it can't be required.".to_string()
    })
}

/// The required rule "Require tests" sets.
pub const TESTS_RULE: &str =
    "tests with behavior changes (this repository's \"Require tests\" setting)";

/// The rule every repository with an end-to-end suite has: a change a
/// person sees in the browser carries a spec for it.
pub const E2E_RULE: &str = "an end-to-end spec with every change a person sees in the browser (the repository has an end-to-end suite)";

/// The title of the end-to-end spec check's finding.
pub const E2E_TITLE: &str = "No end-to-end spec for a change a person sees";

/// The review's finding for a change a person sees that adds no
/// end-to-end spec to the repository's suite, with no read of the diff
/// (`e2e_judged`): a page or a component is a visible change by its kind,
/// any other file is not held on its path alone.
#[cfg(test)]
pub fn e2e_finding(changed: &[String], tree: &[String]) -> Option<Finding> {
    e2e_judged(changed, tree, &[], &[])
}

/// The review's finding for a change a person sees that adds no
/// end-to-end spec to the repository's suite. The paths and the tree are a
/// hint: they name the files that might render and whether the suite can
/// load them (`common::preview::e2e_reach`). Whether the change alters what
/// a person sees is the reviewer's read of the diff
/// (`review_visible::judge`): crawler output, metadata routes, API
/// handlers, configuration and server-only code are not visible, and a
/// visible change a test already proves (a unit test that asserts the exact
/// behaviour) needs no spec. It blocks by rule (`mandatory`) only for a
/// change the read shows is visible, quoting the diff line, in a file the
/// suite can load; the finding says which, and the fix round writes the
/// spec. Where nothing shows either way, or a spec would add something, it
/// is advice and never a block. None when no spec is needed or one is
/// there.
///
/// The misses behind it: CMS studio schema changes were held for a missing
/// spec the suite had no way to open, and a crawler's `robots.ts` was held
/// for one because it sits under `app/`, round after round, against people's
/// rebuttals.
pub fn e2e_judged(
    changed: &[String],
    tree: &[String],
    diff: &super::minimal_change::Diff,
    reads: &[super::review_visible::VisibleRead],
) -> Option<Finding> {
    use super::review_visible::{judge, Judged};
    let suite = common::preview::e2e_suite(tree);
    let need = common::preview::e2e_need(changed, suite.as_ref());
    let common::preview::E2eNeed::Required {
        suite,
        visible,
        covered: false,
    } = &need
    else {
        return None;
    };
    let reach = common::preview::e2e_reach(visible, suite, tree);
    let mut seen: Vec<(String, String, u64, String, String)> = Vec::new();
    let mut unsure: Vec<(String, String)> = Vec::new();
    let mut advice: Vec<(String, String)> = Vec::new();
    for (file, why) in &reach.reached {
        match judge(file, diff, reads, changed, tree) {
            Judged::Visible {
                shows,
                at,
                why: read,
            } => seen.push((file.clone(), why.clone(), at, shows, read)),
            Judged::Settled { suggestion } => {
                if let Some(s) = suggestion {
                    advice.push((file.clone(), s));
                }
            }
            Judged::Unsure(why) => unsure.push((file.clone(), why)),
        }
    }
    if let Some((first, _, at, shows, read)) = seen.first() {
        let reached: Vec<String> = seen.iter().map(|(f, ..)| f.clone()).collect();
        let body = common::preview::E2eNeed::Required {
            suite: suite.clone(),
            visible: reached,
            covered: false,
        }
        .instruction()?;
        let shown: Vec<String> = seen
            .iter()
            .take(2)
            .map(|(_, why, ..)| why.clone())
            .collect();
        let read_line = if shows.is_empty() {
            String::new()
        } else {
            format!(
                "\n\nThe diff shows it at `{first}:{at}`: `{}`{}.",
                shows.split_whitespace().collect::<Vec<_>>().join(" "),
                if read.is_empty() {
                    String::new()
                } else {
                    format!(" ({read})")
                }
            )
        };
        let mut f = Finding {
            file: first.clone(),
            line: *at,
            severity: "blocking".into(),
            category: "tests".into(),
            title: E2E_TITLE.into(),
            body: format!(
                "{body}\n\nThe suite reaches it: {}.{read_line}",
                shown.join("; ")
            ),
            evidence: Some("verified-defect".into()),
            caused_by_diff: Some(true),
            ..Default::default()
        };
        let premise = if shows.is_empty() {
            shown.join("; ")
        } else {
            format!("{}; `{first}:{at}` reads `{shows}`", shown.join("; "))
        };
        require(&mut f, E2E_RULE, &premise);
        return Some(f);
    }
    let advice_finding = |file: &str, body: String| {
        let mut f = Finding {
            file: file.to_string(),
            severity: "low".into(),
            category: "follow-up".into(),
            title: E2E_TITLE.into(),
            body,
            evidence: Some("unverified-concern".into()),
            caused_by_diff: Some(true),
            optional: Some(true),
            ..Default::default()
        };
        super::review_policy::demote(
            &mut f,
            "Advice, not a block: nothing shows a browser spec would prove anything the change's own tests don't.",
        );
        f
    };
    if let Some((file, said)) = advice.first() {
        return Some(advice_finding(
            file,
            format!(
                "A browser spec could add something here: {}.",
                said.trim_end_matches('.')
            ),
        ));
    }
    if let Some((file, why)) = unsure.first() {
        return Some(advice_finding(
            file,
            format!(
                "The change may alter what a person sees (`{file}`), but {why}, so a spec isn't required."
            ),
        ));
    }
    let (first, why) = reach.unreached.first()?;
    let mut f = Finding {
        file: first.clone(),
        severity: "low".into(),
        category: "follow-up".into(),
        title: E2E_TITLE.into(),
        body: format!(
            "The change alters what a person sees ({}), but the repository's {} end-to-end suite can't load it: {why}.",
            reach
                .unreached
                .iter()
                .take(3)
                .map(|(f, _)| format!("`{f}`"))
                .collect::<Vec<_>>()
                .join(", "),
            suite.runner
        ),
        evidence: Some("unverified-concern".into()),
        caused_by_diff: Some(true),
        optional: Some(true),
        ..Default::default()
    };
    super::review_policy::demote(
        &mut f,
        "Advice, not a block: nothing shows the end-to-end suite reaches this, so a spec would prove nothing about the change.",
    );
    Some(f)
}

/// The end-to-end finding under the team's policy. A visible change with no
/// spec is a missing test for a behavior change in the diff: it blocks only
/// where the team turned "Require tests" on, and is advice everywhere else.
pub fn e2e_under_policy(mut f: Finding, require_tests: bool) -> Finding {
    if f.required.as_deref() != Some(E2E_RULE) {
        return f;
    }
    if require_tests {
        // A missing spec is then a missing test for a behavior change.
        f.required = Some(TESTS_RULE.to_string());
    } else {
        f.required = None;
        f.premise = None;
        f.optional = Some(true);
        super::review_policy::demote(
            &mut f,
            "Advice, not a block: a browser spec is a test, and this team hasn't turned \"Require tests\" on.",
        );
    }
    f
}

/// The rule that end-to-end code against another company's page uses only
/// what a probe of that page observed.
pub const PROBE_RULE: &str = "end-to-end selectors and JSON fields on another company's page come from a probe of that page (`probe_page`)";

/// The review's findings for end-to-end code that uses test ids or JSON
/// fields of an outside page no probe observed (`common::e2e::probe`).
pub fn probe_findings(gaps: &[common::e2e::probe::Unprobed]) -> Vec<Finding> {
    gaps.iter()
        .map(|g| {
            let mut f = Finding {
                file: g.path.clone(),
                severity: "blocking".into(),
                category: "tests".into(),
                title: format!("Selectors on `{}` that no probe observed", g.origin),
                body: g.body(),
                evidence: Some("verified-defect".into()),
                caused_by_diff: Some(true),
                ..Default::default()
            };
            // The premise: the file opens that page, not a link in its data.
            let opened = if g.opened.is_empty() {
                String::new()
            } else {
                format!("`{}` opens `{}`: `{}`", g.path, g.origin, g.opened)
            };
            require(&mut f, PROBE_RULE, &opened);
            f
        })
        .collect()
}

/// The rule every change is held to: it does what its ticket asks and no
/// more (`minimal_change`).
pub const SMALLEST_RULE: &str = "the change does what the ticket asks and no more: no deletes or overwrites where the code only added, no test payload nobody observed, no test changed to match another company's page against an acceptance criterion";

/// The review's findings for a change wider than its ticket. Deleting or
/// overwriting where the base only added, and a payload nobody observed,
/// block by rule; the rest block as verified defects the fix round makes
/// smaller.
pub fn wider_findings(found: &[super::minimal_change::Widening]) -> Vec<Finding> {
    use super::minimal_change::Kind;
    found
        .iter()
        .map(|w| {
            let mut f = Finding {
                file: w.path.clone(),
                severity: "blocking".into(),
                category: match w.kind {
                    Kind::TestSize
                    | Kind::UnaskedCases
                    | Kind::InventedPayload
                    | Kind::MadeUpIds => "tests",
                    Kind::Replacing => "data",
                    _ => "scope",
                }
                .into(),
                title: w.point().to_string(),
                body: w.instruction(),
                evidence: Some("verified-defect".into()),
                caused_by_diff: Some(true),
                ..Default::default()
            };
            if !w.excusable() {
                // The premise: what the diff of that file shows.
                require(&mut f, SMALLEST_RULE, &format!("`{}`: {}", w.path, w.what));
            }
            f
        })
        .collect()
}

/// The review's findings, with no model, for a change wider than its
/// ticket (`minimal_change::check`) and for app code that fails when CMS
/// content is missing, each anchored to the line it is about. A test-size
/// finding is raised only for cases that repeat each other
/// (`minimal_change::repeated_cases`), as a note naming what to fold; a
/// test is never cut for its size alone.
pub fn diff_check_findings(
    diff: &super::minimal_change::Diff,
    base: &[(String, String)],
    ticket: &str,
    has_probe: bool,
) -> Vec<Finding> {
    use super::minimal_change::{self as mc, Kind};
    let found = mc::check(diff, base, ticket, has_probe);
    let repeated = mc::repeated_cases(diff);
    let mut out = wider_findings(&found);
    // A test is never asked to be cut for its size: only cases that repeat
    // each other are raised, and as a note naming what to fold. A test that
    // exercises the change is not raised at all.
    let mut keep = found
        .iter()
        .map(|w| w.kind != Kind::TestSize || repeated.contains(w));
    out.retain(|_| keep.next().unwrap_or(true));
    let sizes = found
        .iter()
        .filter(|w| w.kind == Kind::TestSize && repeated.contains(w));
    for (f, _) in out
        .iter_mut()
        .filter(|f| f.title == "A test out of proportion to the change")
        .zip(sizes)
    {
        f.required = None;
        f.premise = None;
        super::review_policy::demote(
            f,
            "Advice, not a block: these cases repeat each other, and repeated tests are never a reason to hold the merge.",
        );
    }
    out.extend(content_throw_findings(diff));
    // Each one names the line it is about, or it can't block
    // (`review_discipline::unactionable`).
    for f in out.iter_mut() {
        if let Some((_, _, patch)) = diff.iter().find(|(p, _, _)| *p == f.file) {
            f.line = anchor_line(patch, &f.body);
        }
    }
    out
}

/// The review's findings, with no model, for data hidden in the wrong
/// place (`common::source_rules`), each only inside its rule's scope
/// (`source_rules::RULES`): a filter on one page of fetched results
/// and a record the ticket names hidden by a pattern or its shape block,
/// as verified defects with the failing input; a website filter for a data
/// problem `plan` (the planner's findings) puts upstream is a note.
/// `files` are path, status and patch; `ticket` the ticket's words.
pub fn source_findings(
    files: &[(String, String, String)],
    ticket: &str,
    plan: &str,
) -> Vec<Finding> {
    use common::source_rules as sr;
    let found = sr::check(files, ticket, plan);
    let mut out = Vec::new();
    let mut seen: Vec<(String, &str)> = Vec::new();
    for (hits, title, rule, body, input) in [
        (
            &found.page_filters,
            sr::PAGE_FILTER_TITLE,
            sr::PAGE_FILTER_RULE,
            "This filters a page of results the API already paginated: a page with a hidden item shows fewer rows than its size, and the total and the page count still include it. Hide it in the query (a WHERE clause or an API parameter) or upstream in the sync, so counts and pages stay right.",
            "a page of ten results from the API with one hidden item: the page shows nine, and the total still counts ten",
        ),
        (
            &found.pattern_hides,
            sr::PATTERN_HIDE_TITLE,
            sr::BY_ID_RULE,
            "The ticket names the record to hide, and this hides it by a guess (a name pattern or the shape of its schedule) that also matches real records. Hide it by its stable ID, in the sync that brings it in, with a comment naming the record.",
            "a real record with the same shape or a matching name (a class with no sessions yet, an item whose name contains the word) is hidden too",
        ),
    ] {
        for h in hits {
            if seen.iter().any(|(p, t)| *p == h.path && *t == title) {
                continue;
            }
            seen.push((h.path.clone(), title));
            let mut f = Finding {
                file: h.path.clone(),
                severity: "blocking".into(),
                category: "data".into(),
                title: title.to_string(),
                body: format!("{body} The line: `{}`.", h.line.replace('`', "'")),
                evidence: Some("verified-defect".into()),
                failing_input: Some(input.to_string()),
                caused_by_diff: Some(true),
                ..Default::default()
            };
            // The premise is the fact that put the change in the rule's
            // scope: a change out of scope has no hit, so the rule never
            // blocks it.
            require(
                &mut f,
                rule,
                &format!("{}: `{}` adds `{}`", h.scope, h.path, h.line),
            );
            out.push(f);
        }
    }
    for h in &found.upstream {
        if seen.iter().any(|(p, _)| *p == h.path) {
            continue;
        }
        seen.push((h.path.clone(), sr::UPSTREAM_NOTE_TITLE));
        let mut f = Finding {
            file: h.path.clone(),
            severity: "low".into(),
            category: "data".into(),
            title: sr::UPSTREAM_NOTE_TITLE.to_string(),
            body: format!(
                "The plan puts this data problem upstream (in the sync or import that brings the data in), and this filters it in the website instead. The fix belongs at the source, by the record's ID; the website filters only what the ticket asks about how the website shows things. The line: `{}`.",
                h.line.replace('`', "'")
            ),
            evidence: Some("verified-defect".into()),
            caused_by_diff: Some(true),
            optional: Some(true),
            ..Default::default()
        };
        super::review_policy::demote(
            &mut f,
            "A note, not a block: the website filter works; the plan says where the fix belongs.",
        );
        out.push(f);
    }
    for f in out.iter_mut() {
        if let Some((_, _, patch)) = files.iter().find(|(p, _, _)| *p == f.file) {
            f.line = anchor_line(patch, &f.body);
        }
    }
    out
}

/// The review's finding for app code that throws, asserts or exits when
/// CMS content is missing (`common::content_gap::content_throws`): one per
/// file, a verified defect the fix round makes tolerant.
pub fn content_throw_findings(files: &[(String, String, String)]) -> Vec<Finding> {
    files
        .iter()
        .filter(|(_, status, _)| status != "removed")
        .filter_map(|(path, _, patch)| {
            let found = common::content_gap::content_throws(path, patch);
            (!found.is_empty()).then(|| Finding {
                file: path.clone(),
                line: anchor_line(patch, &found[0]),
                severity: "blocking".into(),
                category: "data".into(),
                title: common::content_gap::THROW_TITLE.to_string(),
                body: common::content_gap::throw_instruction(&found),
                evidence: Some("verified-defect".into()),
                caused_by_diff: Some(true),
                ..Default::default()
            })
        })
        .collect()
}

/// When each check the review runs with no model started running (the
/// merge of the change that added it), by the title its findings carry.
/// A finding such a check raises on code an earlier review read is new to
/// the review because the check is, not because that review missed it
/// ([`check_started`]). Add a row with every new check.
pub const CHECKS_STARTED: &[(&str, &str)] = &[
    (
        "A parallel structure next to an existing one",
        "2026-11-17T14:31:17Z",
    ),
    (
        "Deletes or overwrites where the code only added",
        "2026-11-17T14:31:17Z",
    ),
    ("A log level changed", "2026-11-17T14:31:17Z"),
    (
        "Reporting the ticket doesn't ask for",
        "2026-11-17T14:31:17Z",
    ),
    (
        "A test out of proportion to the change",
        "2026-11-17T14:31:17Z",
    ),
    ("A test payload nobody observed", "2026-11-17T14:31:17Z"),
    (
        "A test changed to the outside page's behaviour against a criterion",
        "2026-11-17T14:31:17Z",
    ),
    (
        "No end-to-end spec for a change a person sees",
        "2026-11-17T03:33:40Z",
    ),
    (
        "A build or page that fails when CMS content is missing",
        "2026-11-24T18:00:00Z",
    ),
    (
        common::source_rules::PAGE_FILTER_TITLE,
        "2026-12-11T22:00:00Z",
    ),
    (
        common::source_rules::PATTERN_HIDE_TITLE,
        "2026-12-11T22:00:00Z",
    ),
    (
        common::source_rules::UPSTREAM_NOTE_TITLE,
        "2026-12-11T22:00:00Z",
    ),
];

/// When the check that raised `f` started running, for a finding of a
/// check with no model; `None` for the model's own findings.
pub fn check_started(f: &Finding) -> Option<&'static str> {
    CHECKS_STARTED
        .iter()
        .find(|(title, _)| f.title == *title)
        .map(|(_, since)| *since)
}

/// The head line a check's finding is about in `patch`: the added line that
/// carries the first backticked name its `body` gives (the new definition),
/// else the first added line. 0 when the patch adds nothing.
pub fn anchor_line(patch: &str, body: &str) -> u64 {
    let names: Vec<&str> = body
        .split('`')
        .skip(1)
        .step_by(2)
        .filter(|n| !n.contains('/') && !n.is_empty())
        .collect();
    let mut line = 0u64;
    let mut first_added = 0u64;
    for l in patch.lines() {
        if let Some(hdr) = l.strip_prefix("@@") {
            line = hdr
                .split('+')
                .nth(1)
                .and_then(|p| p.trim().split([',', ' ']).next())
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
            continue;
        }
        match l.chars().next() {
            Some('+') => {
                if first_added == 0 {
                    first_added = line.max(1);
                }
                if names.first().is_some_and(|n| l.contains(n)) {
                    return line.max(1);
                }
                line += 1;
            }
            Some('-') | Some('\\') => {}
            _ => line += 1,
        }
    }
    first_added
}

/// A finding of a smallest-change check that a reason in the coder's notes
/// may keep (`minimal_change::Widening::excusable`): advice once the first
/// review has run (`review_policy::hold_late_blockers`).
pub fn advisory_check(f: &Finding) -> bool {
    check_started(f).is_some() && f.required.is_none()
}

/// Whether the check behind `f` started after `previous_review_at` (an
/// RFC 3339 time): the earlier review could not have raised it.
pub fn check_newer_than(f: &Finding, previous_review_at: &str) -> bool {
    let Some(since) = check_started(f) else {
        return false;
    };
    match (
        chrono::DateTime::parse_from_rfc3339(since),
        chrono::DateTime::parse_from_rfc3339(previous_review_at),
    ) {
        (Ok(s), Ok(p)) => s > p,
        _ => false,
    }
}

/// The review's findings for test assertions changed to match another
/// company's page while an acceptance criterion says otherwise: the
/// product changes first.
pub fn vendor_flip_findings(flips: &[super::minimal_change::VendorFlip]) -> Vec<Finding> {
    flips
        .iter()
        .map(|flip| {
            let mut f = Finding {
                file: flip.path.clone(),
                severity: "blocking".into(),
                category: "tests".into(),
                title: "A test changed to the outside page's behaviour against a criterion".into(),
                body: flip.body(),
                evidence: Some("verified-defect".into()),
                caused_by_diff: Some(true),
                ..Default::default()
            };
            let premise = format!(
                "`{}` replaces `{}` with `{}` against \"{}\"",
                flip.path, flip.removed, flip.added, flip.criterion
            );
            require(&mut f, SMALLEST_RULE, &premise);
            f
        })
        .collect()
}

/// Why a required rule broken blocks.
pub const REQUIRED_WHY: &str = "a rule this repository requires is broken";
/// Why a failing check blocks.
pub const FAILING_CHECK_WHY: &str = "a check fails on this commit";
/// Why a critical path without proof blocks.
pub const CRITICAL_WHY: &str = "a critical-path change with no test or proof";
/// Why a possible break of the change's main path, unchecked, blocks.
pub const MAIN_PATH_WHY: &str =
    "a possible break of the change's main path that nothing has checked";

/// Hidden in a posted comment for a required rule: only a fix (or a person
/// resolving the thread) settles it, never an answer.
pub const REQUIRED_MARK: &str = "<!-- coderhelm:required -->";

/// What the repository requires of every change.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Policy {
    /// "Require tests" is on.
    pub require_tests: bool,
    /// Lines of the instructions the team marked required.
    pub required_rules: Vec<String>,
}

/// Words that mark a written rule required, in capitals.
const REQUIRED_MARKERS: &[&str] = &["MUST", "NEVER", "REQUIRED", "ALWAYS"];

impl Policy {
    pub fn new(require_tests: bool, instructions: &str) -> Self {
        Self {
            require_tests,
            required_rules: required_rules(instructions),
        }
    }
}

/// The lines of `instructions` written as required: a marker word in
/// capitals (`MUST`, `MUST NOT`, `NEVER`, `REQUIRED`, `ALWAYS`). Lower-case
/// "must" is advice, so a team decides what blocks by how it writes it.
pub fn required_rules(instructions: &str) -> Vec<String> {
    instructions
        .lines()
        .map(|l| l.trim().trim_start_matches(['-', '*', '#', ' ']).trim())
        .filter(|l| {
            l.split(|c: char| !c.is_ascii_alphabetic())
                .any(|w| REQUIRED_MARKERS.contains(&w))
        })
        .map(str::to_string)
        .collect()
}

/// An exemption from the tests rule that the changed files can bear out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exemption {
    DocsOnly,
    ConfigOnly,
    GeneratedOnly,
    TestsOnly,
    /// No behavior change, with the existing test that covers the code.
    Refactor,
}

impl Exemption {
    pub fn as_str(self) -> &'static str {
        match self {
            Exemption::DocsOnly => "only documentation changed",
            Exemption::ConfigOnly => "only configuration or dependency versions changed",
            Exemption::GeneratedOnly => "only generated files changed",
            Exemption::TestsOnly => "only tests changed",
            Exemption::Refactor => {
                "a refactor with no behavior change, covered by an existing test"
            }
        }
    }
}

/// Reasons people give for a missing test that are not exemptions.
const NO_RUNNER_PHRASES: &[&str] = &[
    "no test runner",
    "no runner",
    "no test infra",
    "no testing infra",
    "no test setup",
    "no test framework",
    "no tests in this package",
    "has no tests",
    "no vitest",
    "no jest",
    "no test script",
    "isn't set up for tests",
    "not set up for tests",
    "when the studio gets tests",
    "when it gets tests",
    "once it has tests",
];

/// The text says the package has no way to run tests.
pub fn says_no_runner(text: &str) -> bool {
    let t = text.to_ascii_lowercase();
    NO_RUNNER_PHRASES.iter().any(|p| t.contains(p))
}

fn ext(path: &str) -> String {
    let name = path.rsplit('/').next().unwrap_or(path);
    name.rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase())
        .unwrap_or_default()
}

fn is_docs(path: &str) -> bool {
    let p = path.to_ascii_lowercase();
    matches!(ext(&p).as_str(), "md" | "mdx" | "rst" | "txt" | "adoc")
        || p.starts_with("docs/")
        || p.contains("/docs/")
        || p.rsplit('/')
            .next()
            .is_some_and(|n| n.starts_with("license") || n.starts_with("changelog"))
}

fn is_generated(path: &str) -> bool {
    let p = path.to_ascii_lowercase();
    [
        "generated",
        ".gen.",
        ".pb.go",
        "_pb2.py",
        ".snap",
        "sanity.types.ts",
        "schema.json",
        "pnpm-lock.yaml",
        "package-lock.json",
        "yarn.lock",
        "cargo.lock",
        "go.sum",
    ]
    .iter()
    .any(|m| p.contains(m))
}

fn is_config(path: &str) -> bool {
    matches!(
        ext(path).as_str(),
        "json" | "yaml" | "yml" | "toml" | "ini" | "env" | "properties" | "tfvars" | "cfg" | "conf"
    ) || is_generated(path)
}

/// A test file: in a test directory, or named as a test or spec.
pub fn is_test_file(path: &str) -> bool {
    let p = path.to_ascii_lowercase();
    let name = p.rsplit('/').next().unwrap_or(&p);
    p.contains("__tests__/")
        || p.starts_with("test/")
        || p.starts_with("tests/")
        || p.contains("/test/")
        || p.contains("/tests/")
        || p.contains("/e2e/")
        || name.contains(".test.")
        || name.contains(".spec.")
        || name.starts_with("test_")
        || name.ends_with("_test.go")
        || name.ends_with("_test.py")
}

/// Whether `text` names a test file (`path/to/x.test.ts`).
fn cites_test_file(text: &str) -> bool {
    text.split(|c: char| c.is_whitespace() || "`'\"(),;".contains(c))
        .map(|w| w.split(':').next().unwrap_or(w))
        .any(|w| !ext(w).is_empty() && is_test_file(w))
}

/// Checks a claimed exemption against the PR's changed files. Err says why
/// it doesn't apply.
pub fn check_exemption(
    claim: &str,
    proof: Option<&str>,
    changed_files: &[String],
) -> Result<Exemption, String> {
    let c = claim.trim().to_ascii_lowercase();
    if says_no_runner(&c) {
        return Err(
            "a package without a test runner still needs the test: add the runner and the test"
                .into(),
        );
    }
    let all =
        |pred: fn(&str) -> bool| !changed_files.is_empty() && changed_files.iter().all(|f| pred(f));
    let (kind, holds): (Exemption, bool) = if c.contains("refactor") {
        let cited = proof.is_some_and(cites_test_file);
        if !cited {
            return Err(
                "a refactor is exempt only with the existing test that covers the code, named in `proof`"
                    .into(),
            );
        }
        (Exemption::Refactor, true)
    } else if c.contains("generat") {
        (Exemption::GeneratedOnly, all(is_generated))
    } else if c.contains("doc") || c.contains("comment") {
        (Exemption::DocsOnly, all(is_docs))
    } else if c.contains("config") || c.contains("dependenc") || c.contains("bump") {
        (Exemption::ConfigOnly, all(is_config))
    } else if c.contains("test") {
        (Exemption::TestsOnly, all(is_test_file))
    } else {
        return Err(format!(
            "\"{}\" is not an exemption (docs, config, generated, tests only, or a covered refactor)",
            claim.trim()
        ));
    };
    if holds {
        Ok(kind)
    } else {
        Err(format!(
            "the PR changes more than that ({} files, not all of that kind)",
            changed_files.len()
        ))
    }
}

/// The exemption the changed files alone bear out, with no claim needed: a
/// PR that only touches docs, config, generated files or tests.
pub fn exempt_by_files(changed_files: &[String]) -> Option<Exemption> {
    let all =
        |pred: fn(&str) -> bool| !changed_files.is_empty() && changed_files.iter().all(|f| pred(f));
    if all(is_docs) {
        Some(Exemption::DocsOnly)
    } else if all(is_test_file) {
        Some(Exemption::TestsOnly)
    } else if all(is_generated) {
        Some(Exemption::GeneratedOnly)
    } else if all(is_config) {
        Some(Exemption::ConfigOnly)
    } else {
        None
    }
}

/// What a missing runner means for the finding.
pub const NO_RUNNER_ADVICE: &str =
    "No test runner in this package is not a reason to skip the test: \
     add the runner the rest of the repository uses (its dev dependency, a `test` script and the \
     smallest config, as another package here has them), then this test. If CoderHelm wrote this \
     PR, its fix round adds both.";

/// The required-tests line on a finding that blocks.
pub const REQUIRED_TESTS_LINE: &str =
    "This repository requires tests with behavior changes, so this blocks the merge until the test is in the PR.";

/// Phrases that talk a finding down. A finding that blocks never carries
/// them: its words match the verdict.
const HEDGES: &[&str] = &[
    "suggestion only",
    "only a suggestion",
    "just a suggestion",
    "this is optional",
    "optional only",
    "minor cleanup",
    "if you like",
    "if you'd like",
    "not a hold",
    "not a block",
    "only a heads-up",
    "just a heads-up",
    "this is a heads-up",
    "this repository asks for tests with behavior changes",
];

/// `body` without its sentences that call it optional.
pub fn strip_hedges(body: &str) -> String {
    let mut out: Vec<String> = Vec::new();
    for para in body.split("\n\n") {
        let mut kept = String::new();
        let mut rest = para;
        while !rest.is_empty() {
            // A sentence ends at ". ", "! " or "? " (code spans rarely hold one).
            let end = ['.', '!', '?']
                .iter()
                .filter_map(|p| rest.find(&format!("{p} ")).map(|i| i + 2))
                .min()
                .unwrap_or(rest.len());
            let sentence = &rest[..end];
            let lower = sentence.to_ascii_lowercase();
            if !HEDGES.iter().any(|h| lower.contains(h)) {
                kept.push_str(sentence);
            }
            rest = &rest[end..];
        }
        let kept = kept.trim().trim_matches('_').trim();
        if !kept.is_empty() {
            out.push(kept.to_string());
        }
    }
    out.join("\n\n")
}

/// What [`apply`] did, for the logs.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Applied {
    /// Findings that block because a required rule is broken.
    pub required: usize,
    /// Tests findings a checked exemption lifted.
    pub exempt: usize,
    /// Exemptions claimed that the changed files don't bear out.
    pub refused: usize,
}

fn is_tests(f: &Finding) -> bool {
    ["tests", "test", "test-coverage", "coverage"]
        .iter()
        .any(|c| f.category.trim().eq_ignore_ascii_case(c))
}

/// Marks each finding that breaks a rule the repository requires. A tests
/// finding in a repository with "Require tests" on blocks unless its
/// exemption holds against `changed_files`; a finding whose `team_rule`
/// quotes a required line of the instructions blocks. Runs after the critic
/// and before every step that can make a finding a note.
pub fn apply(findings: &mut [Finding], policy: &Policy, changed_files: &[String]) -> Applied {
    let mut a = Applied::default();
    for f in findings.iter_mut() {
        if f.caused_by_diff == Some(false) {
            continue;
        }
        if policy.require_tests && is_tests(f) {
            let claimed = f.exemption.clone().filter(|e| !e.trim().is_empty());
            let checked = match claimed.as_deref() {
                Some(c) => check_exemption(c, f.proof.as_deref(), changed_files),
                None => exempt_by_files(changed_files).ok_or_else(String::new),
            };
            match checked {
                Ok(e) => {
                    f.exempt = Some(e.as_str().to_string());
                    f.optional = Some(true);
                    f.body = format!(
                        "{}\n\n_Not required here: {}._",
                        strip_hedges(&f.body),
                        e.as_str()
                    );
                    a.exempt += 1;
                    continue;
                }
                Err(why) if !why.is_empty() => {
                    f.body = format!(
                        "{}\n\n_The exemption given ({}) doesn't apply: {why}._",
                        f.body.trim_end(),
                        claimed.as_deref().unwrap_or("").trim()
                    );
                    a.refused += 1;
                }
                Err(_) => {}
            }
            // The premise: the change edits behaviour code and no
            // exemption the changed files bear out lifts the rule.
            let premise = format!(
                "\"Require tests\" is on and no exemption holds against the changed files ({})",
                changed_files
                    .iter()
                    .take(3)
                    .map(|p| format!("`{p}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            require(f, TESTS_RULE, &premise);
            let mut body = strip_hedges(&f.body);
            let no_runner = says_no_runner(&format!(
                "{} {} {}",
                f.title,
                f.body,
                claimed.as_deref().unwrap_or("")
            ));
            if no_runner && !body.contains(NO_RUNNER_ADVICE) {
                body.push_str(&format!("\n\n{NO_RUNNER_ADVICE}"));
            }
            if !body.contains(REQUIRED_TESTS_LINE) {
                body.push_str(&format!("\n\n_{REQUIRED_TESTS_LINE}_"));
            }
            f.body = body;
            a.required += 1;
            continue;
        }
        let quoted = f.team_rule.as_deref().and_then(|r| {
            policy.required_rules.iter().find(|req| {
                super::review_severity::quotes_team_rule(r, req)
                    || super::review_severity::quotes_team_rule(req, r)
            })
        });
        if let Some(rule) = quoted {
            let quote = f.team_rule.clone().unwrap_or_default();
            require(
                f,
                rule,
                &format!("the finding quotes the required line \"{quote}\""),
            );
            f.body = strip_hedges(&f.body);
            a.required += 1;
        }
    }
    a
}

/// Phrases that cite a check failing on the PR's own commit.
const FAILING_CHECK_PHRASES: &[&str] = &[
    "fails on this head",
    "failed on this head",
    "failing on this head",
    "red on this head",
    "check is red",
    "checks are red",
    "ci is red",
    "job failed on this commit",
    "failed on this commit",
    "fails on this commit",
];

/// The finding cites a check that fails on this commit.
pub fn cites_failing_check(f: &Finding) -> bool {
    let t = format!("{} {}", f.title, f.body).to_ascii_lowercase();
    FAILING_CHECK_PHRASES.iter().any(|p| t.contains(p))
}

/// Proof that says there is none.
fn no_proof(proof: Option<&str>) -> bool {
    let Some(p) = proof.map(|p| p.trim().to_ascii_lowercase()) else {
        return true;
    };
    p.is_empty()
        || ["none", "no", "n/a", "na", "nothing", "-"].contains(&p.as_str())
        || p.starts_with("no ")
        || p.starts_with("none ")
        || p.starts_with("nothing ")
        || p.contains("checked by hand")
        || p.contains("manual")
}

/// Categories a critical-path finding can't be: a preference or a question
/// about wording is never a critical path.
const NOT_CRITICAL: &[&str] = &[
    "style",
    "nit",
    "naming",
    "formatting",
    "docs",
    "documentation",
    "logging",
    "log-level",
];

/// The finding is on a critical path and nothing proves the change holds.
pub fn critical_unproven(f: &Finding) -> bool {
    f.critical_path
        .as_deref()
        .is_some_and(|c| !c.trim().is_empty())
        && no_proof(f.proof.as_deref())
        && !f.file.trim().is_empty()
        && !NOT_CRITICAL
            .iter()
            .any(|c| f.category.trim().eq_ignore_ascii_case(c))
}

/// Categories a main-path risk can't be: a preference, a request for a test
/// (judged by the tests rule), or a by-hand test suggestion.
const NOT_MAIN_PATH: &[&str] = &[
    "style",
    "nit",
    "naming",
    "formatting",
    "docs",
    "documentation",
    "logging",
    "log-level",
    "convention",
    "manual-check",
    "tests",
    "test",
    "test-coverage",
    "coverage",
    "question",
];

/// Proof that says nothing settled a main-path risk. Unlike a critical path,
/// a run by hand that the PR reports (the exact path, once, against the real
/// system) settles it: that is the check such a finding asks for.
fn nothing_settled(proof: Option<&str>) -> bool {
    let Some(p) = proof.map(|p| p.trim().to_ascii_lowercase()) else {
        return true;
    };
    p.is_empty()
        || ["none", "no", "n/a", "na", "nothing", "-"].contains(&p.as_str())
        || p.starts_with("no ")
        || p.starts_with("none ")
        || p.starts_with("nothing ")
}

/// The finding is a possible break of the change's main path and nothing
/// settled it: no proof from the reviewer's checks or the PR's own.
pub fn main_path_unchecked(f: &Finding) -> bool {
    f.main_path.as_deref().is_some_and(|m| !m.trim().is_empty())
        && nothing_settled(f.proof.as_deref())
        && !f.file.trim().is_empty()
        && f.evidence() != super::review_agent::Evidence::Question
        && !NOT_MAIN_PATH
            .iter()
            .any(|c| f.category.trim().eq_ignore_ascii_case(c))
}

/// The check that settles an unchecked main-path risk: the one the
/// finding names, or a run of the path it hits.
pub fn settling_check(f: &Finding) -> String {
    match f.check.as_deref().map(str::trim).filter(|c| !c.is_empty()) {
        Some(c) => c.trim_end_matches('.').to_string(),
        None => format!(
            "make one real call on that path ({}) and paste the result in the PR",
            f.main_path.as_deref().unwrap_or("the changed path").trim()
        ),
    }
}

/// Words a "failing input" gives when it names nothing.
const NO_INPUT: &[&str] = &["none", "no", "n/a", "na", "nothing", "unknown", "-"];

/// The finding names the concrete input that makes the code fail and what
/// goes wrong. A critical path, a main path or a written rule is a block
/// only with one ([`block_reason`]).
pub fn has_failing_input(f: &Finding) -> bool {
    let Some(i) = f
        .failing_input
        .as_deref()
        .map(|i| i.trim().to_ascii_lowercase())
    else {
        return false;
    };
    !i.is_empty()
        && !NO_INPUT.contains(&i.as_str())
        && !i.starts_with("none ")
        && !i.starts_with("nothing ")
}

/// Why a finding may hold the merge by the owner's four reasons, if it
/// may: a correctness bug with a concrete failing input, a security issue,
/// a failing check, or a risk of data loss. Everything else is a note,
/// whatever rule it cites (a "Require tests" setting is the one exception,
/// [`TESTS_RULE`]).
pub fn block_reason(f: &Finding) -> Option<&'static str> {
    if cites_failing_check(f) {
        return Some(REASON_CHECK);
    }
    match super::review_severity::harm_kind(&f.category) {
        Some(true) => return Some(REASON_SECURITY),
        Some(false) => return Some(REASON_DATA),
        None => {}
    }
    has_failing_input(f).then_some(REASON_INPUT)
}

/// The four reasons, in the words a review gives.
pub const REASON_INPUT: &str = "a correctness bug with a concrete failing input";
pub const REASON_SECURITY: &str = "a security issue";
pub const REASON_CHECK: &str = "a failing check";
pub const REASON_DATA: &str = "a risk of data loss";

/// The finding would block by one of the broad automatic rules (a required
/// rule other than "Require tests", an unproven critical path, an unchecked
/// main path) and has none of the four reasons.
pub fn rule_without_reason(f: &Finding) -> bool {
    if f.caused_by_diff == Some(false) || f.exempt.is_some() {
        return false;
    }
    let by_rule = f.required.as_deref().is_some_and(|r| r != TESTS_RULE)
        || critical_unproven(f)
        || main_path_unchecked(f);
    by_rule && block_reason(f).is_none()
}

/// Why the finding blocks by rule, if it does. No model-side step
/// downstream (a critic, calibration, the stop judge) can make such a
/// finding a note; the PR's change can (a fix), and so can a person's
/// reasoned reply, judged on the diff and the tests (`settles`).
///
/// Only the owner's standards block: a missing test under the team's
/// "Require tests" setting, a failing check, or a rule, a critical path or
/// a main path that comes with a concrete failing input, a security issue
/// or a risk of data loss ([`block_reason`]). The same finding without one
/// is a note.
pub fn mandatory(f: &Finding) -> Option<&'static str> {
    if f.caused_by_diff == Some(false) || f.exempt.is_some() {
        return None;
    }
    // A required rule blocks only on the premise its check read in the
    // repository (`require`); without one it is a note (`unchecked_premise`).
    if f.required.is_some() && f.premise.is_some() {
        if f.required.as_deref() == Some(TESTS_RULE) || block_reason(f).is_some() {
            return Some(REQUIRED_WHY);
        }
        return None;
    }
    if f.tracked == Some(true) {
        return None;
    }
    if cites_failing_check(f) {
        return Some(FAILING_CHECK_WHY);
    }
    if critical_unproven(f) && has_failing_input(f) {
        return Some(CRITICAL_WHY);
    }
    if main_path_unchecked(f) && has_failing_input(f) {
        return Some(MAIN_PATH_WHY);
    }
    None
}

/// The label a blocking-by-rule finding carries on its comment.
pub fn mandatory_label(f: &Finding) -> Option<String> {
    Some(match mandatory(f)? {
        REQUIRED_WHY if f.required.as_deref() == Some(TESTS_RULE) => {
            "Blocking (required: tests)".to_string()
        }
        REQUIRED_WHY if f.required.as_deref() == Some(E2E_RULE) => {
            "Blocking (required: end-to-end test)".to_string()
        }
        REQUIRED_WHY if f.required.as_deref() == Some(SMALLEST_RULE) => {
            "Blocking (required: the ticket's scope)".to_string()
        }
        REQUIRED_WHY
            if f.required.as_deref() == Some(super::review_acceptance::ACCEPTANCE_RULE) =>
        {
            "Blocking (required: the ticket's acceptance)".to_string()
        }
        REQUIRED_WHY => "Blocking (required rule)".to_string(),
        FAILING_CHECK_WHY => "Blocking (failing check)".to_string(),
        MAIN_PATH_WHY if f.evidence() == super::review_agent::Evidence::VerifiedDefect => {
            "Blocking (main path)".to_string()
        }
        MAIN_PATH_WHY => "Blocking (main path, failing input)".to_string(),
        _ => "Blocking (critical path, failing input)".to_string(),
    })
}

/// Whether a review's reading settles an earlier thread of CoderHelm's. A
/// thread for a required rule is settled by a fix, by code no longer in the
/// change, or by a person's answer the review judged on the diff and the
/// tests and found holds (`answered`): a rule's name never outweighs the
/// evidence, and an answer the review found does not hold leaves the
/// thread open. An `accepted` suggestion is no answer to a rule.
pub fn settles(thread_body: &str, status: &str) -> bool {
    let gone = super::review_agent::GONE;
    let withdrawn = super::review_agent::WITHDRAWN;
    if thread_body.contains(REQUIRED_MARK) {
        ["fixed", "answered", withdrawn, gone]
            .iter()
            .any(|s| status.eq_ignore_ascii_case(s))
    } else {
        ["fixed", "answered", "accepted", withdrawn, gone]
            .iter()
            .any(|s| status.eq_ignore_ascii_case(s))
    }
}

#[cfg(test)]
mod e2e_rule_tests {
    use super::*;

    #[test]
    fn wider_than_the_ticket_and_vendor_flips_are_findings() {
        use crate::passes::minimal_change::{Kind, VendorFlip, Widening};
        let f = wider_findings(&[
            Widening {
                kind: Kind::Replacing,
                path: "catalog/sync.py".into(),
                what: "`DELETE FROM`".into(),
            },
            Widening {
                kind: Kind::Parallel,
                path: "catalog/shelves.py".into(),
                what: "`A_MAP` next to the existing `B_MAP`".into(),
            },
        ]);
        assert_eq!(mandatory(&f[0]), Some(REQUIRED_WHY));
        assert_eq!(
            mandatory_label(&f[0]).as_deref(),
            Some("Blocking (required: the ticket's scope)")
        );
        assert!(f[1].required.is_none());
        assert_eq!(f[1].severity, "blocking");
        let v = vendor_flip_findings(&[VendorFlip {
            path: "e2e/reviews-widget.spec.ts".into(),
            removed: "expect(x).toBe(false)".into(),
            added: "expect(x).toBe(true)".into(),
            criterion: "The reviews widget never overflows its box".into(),
        }]);
        // Scope and a bent test are notes unless one of the four reasons
        // comes with them (the owner's standards).
        assert_eq!(mandatory(&v[0]), None);
        assert!(!v[0].holds_merge());
        assert!(v[0].body.contains("never overflows its box"));
    }

    #[test]
    fn unobserved_outside_selectors_are_a_must_fix() {
        let code =
            "const url = 'https://pay.vendor.test/s';\nawait page.getByTestId('pay-now').click();";
        let gaps = common::e2e::probe::unprobed(
            &[("e2e/pages/pay.ts".into(), code.into(), code.into())],
            &[],
            &["web.example.org".into()],
        );
        let f = probe_findings(&gaps);
        assert_eq!(f.len(), 1);
        // A selector no probe observed is a test finding: a note.
        assert_eq!(mandatory(&f[0]), None);
        assert!(!f[0].holds_merge());
        assert!(f[0].body.contains("`pay-now`"));
    }

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    /// A visible web change with no new or updated e2e spec, in a
    /// repository with a suite, is a must-fix finding the fix round acts
    /// on; nothing after it makes it a note.
    #[test]
    fn a_visible_change_with_no_e2e_spec_requests_changes() {
        let tree = s(&[
            "e2e/playwright.config.ts",
            "e2e/tests/cart.spec.ts",
            "web/src/app/cart/page.tsx",
        ]);
        let changed = s(&[
            "web/src/components/cart/Total.tsx",
            "web/src/components/cart/Total.test.tsx",
        ]);
        let f = e2e_finding(&changed, &tree).expect("a finding");
        assert_eq!(f.severity, "blocking");
        // A missing spec is a missing test: it blocks only where the team
        // requires tests, and is advice everywhere else.
        assert_eq!(mandatory(&f), None);
        let off = e2e_under_policy(f.clone(), false);
        assert!(!off.holds_merge());
        let f = e2e_under_policy(f, true);
        assert_eq!(mandatory(&f), Some(REQUIRED_WHY));
        assert_eq!(
            mandatory_label(&f).as_deref(),
            Some("Blocking (required: tests)")
        );
        assert!(f.body.contains("`e2e/`"));
        // With a spec, or with no suite, nothing is asked.
        let mut with_spec = changed.clone();
        with_spec.push("e2e/tests/cart.spec.ts".into());
        assert!(e2e_finding(&with_spec, &tree).is_none());
        assert!(e2e_finding(&changed, &s(&["README.md"])).is_none());
        // A change nobody sees needs none.
        assert!(e2e_finding(&s(&["web/src/lib/money.ts"]), &tree).is_none());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn finding(v: serde_json::Value) -> Finding {
        let mut base = json!({"file": "src/a.ts", "line": 3, "title": "t", "body": "b"});
        for (k, val) in v.as_object().unwrap() {
            base[k] = val.clone();
        }
        serde_json::from_value(base).unwrap()
    }

    fn files(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn required_rules_are_the_lines_written_in_capitals() {
        let rules = required_rules(
            "Focus on:\n- Lockfile: any dependency change MUST include a pnpm-lock.yaml update.\n\
             - Tests: changed components should keep coverage.\n- Secrets NEVER go to the client.\n\
             - you must be kind",
        );
        assert_eq!(
            rules,
            vec![
                "Lockfile: any dependency change MUST include a pnpm-lock.yaml update.",
                "Secrets NEVER go to the client."
            ]
        );
    }

    #[test]
    fn exemptions_are_checked_against_the_changed_files() {
        let docs = files(&["README.md", "docs/setup.md"]);
        assert_eq!(
            check_exemption("docs only", None, &docs),
            Ok(Exemption::DocsOnly)
        );
        let mixed = files(&["README.md", "src/a.ts"]);
        assert!(check_exemption("docs only", None, &mixed).is_err());
        assert_eq!(
            check_exemption(
                "generated",
                None,
                &files(&["apps/web/sanity.types.ts", "apps/studio/schema.json"])
            ),
            Ok(Exemption::GeneratedOnly)
        );
        assert!(check_exemption("refactor", Some("none"), &mixed).is_err());
        assert_eq!(
            check_exemption("refactor", Some("covered by `src/a.test.ts`"), &mixed),
            Ok(Exemption::Refactor)
        );
        // No runner is never an exemption.
        let err = check_exemption("apps/studio has no test runner", None, &mixed).unwrap_err();
        assert!(err.contains("add the runner"), "{err}");
        assert!(check_exemption("will add tests later", None, &mixed).is_err());
        assert_eq!(exempt_by_files(&docs), Some(Exemption::DocsOnly));
        assert_eq!(exempt_by_files(&mixed), None);
    }

    #[test]
    fn hedges_are_taken_out_of_a_blocking_finding() {
        let body = "Nothing keeps that check. When it gets tests, a small case would lock it in. \
                    This is a suggestion only.\n\n_This repository asks for tests with behavior changes._";
        let s = strip_hedges(body);
        assert_eq!(
            s,
            "Nothing keeps that check. When it gets tests, a small case would lock it in."
        );
    }

    #[test]
    fn a_required_test_blocks_and_carries_the_runner_advice() {
        let policy = Policy::new(true, "");
        let mut fs = vec![finding(json!({
            "category": "tests", "severity": "medium", "optional": true,
            "title": "sha256Hex check isn't kept as a test",
            "body": "apps/studio has no test runner (no vitest in its package.json), so nothing keeps that check. This is a suggestion only."
        }))];
        let a = apply(
            &mut fs,
            &policy,
            &files(&["apps/studio/plugins/aws-s3/post-to-upload-handler.ts"]),
        );
        assert_eq!(a.required, 1);
        assert_eq!(mandatory(&fs[0]), Some(REQUIRED_WHY));
        assert!(fs[0].holds_merge());
        assert!(fs[0].body.contains(NO_RUNNER_ADVICE));
        assert!(fs[0].body.contains(REQUIRED_TESTS_LINE));
        assert!(!fs[0].body.to_ascii_lowercase().contains("suggestion only"));
        assert_eq!(
            mandatory_label(&fs[0]).as_deref(),
            Some("Blocking (required: tests)")
        );
        // Off: the same finding is a note.
        let mut off = vec![finding(
            json!({"category": "tests", "optional": true, "body": "add a test"}),
        )];
        apply(&mut off, &Policy::new(false, ""), &[]);
        assert!(!off[0].holds_merge());
    }

    #[test]
    fn a_checked_exemption_lifts_the_rule_and_a_refused_one_says_why() {
        let policy = Policy::new(true, "");
        let mut ok = vec![finding(
            json!({"category": "tests", "exemption": "docs only", "file": "README.md"}),
        )];
        assert_eq!(apply(&mut ok, &policy, &files(&["README.md"])).exempt, 1);
        assert!(!ok[0].holds_merge());
        let mut bad = vec![finding(
            json!({"category": "tests", "exemption": "docs only"}),
        )];
        let a = apply(&mut bad, &policy, &files(&["README.md", "src/a.ts"]));
        assert_eq!((a.refused, a.required), (1, 1));
        assert!(bad[0].holds_merge());
        assert!(bad[0].body.contains("doesn't apply"));
    }

    #[test]
    fn a_required_team_rule_blocks_and_an_unmarked_one_does_not() {
        let policy = Policy::new(false, "- Any dependency change MUST include a matching pnpm-lock.yaml update.\n- Prefer small PRs.");
        let mut fs = vec![
            finding(
                json!({"category": "convention", "team_rule": "Any dependency change MUST include a matching pnpm-lock.yaml update."}),
            ),
            finding(json!({"category": "convention", "team_rule": "Prefer small PRs."})),
        ];
        assert_eq!(apply(&mut fs, &policy, &[]).required, 1);
        // The line is a required rule, but it blocks only with one of the
        // four reasons.
        assert!(!fs[0].holds_merge());
        assert!(!fs[1].holds_merge());
        let mut with_input = vec![finding(
            json!({"category": "convention", "team_rule": "Any dependency change MUST include a matching pnpm-lock.yaml update.",
            "failing_input": "a fresh install from the lockfile misses the new package and the build fails"}),
        )];
        apply(&mut with_input, &policy, &[]);
        assert!(with_input[0].holds_merge());
    }

    #[test]
    fn a_critical_path_blocks_without_proof_and_not_with_it() {
        let unproven = finding(
            json!({"category": "correctness", "evidence": "unverified-concern",
            "optional": true, "critical_path": "the x-amz-content-sha256 header CloudFront validates"}),
        );
        // Nothing proves it and no input is named: a note.
        assert_eq!(mandatory(&unproven), None);
        assert!(!unproven.holds_merge());
        let mut with_input = unproven.clone();
        with_input.failing_input =
            Some("an empty body hashes to a value CloudFront rejects".into());
        assert_eq!(mandatory(&with_input), Some(CRITICAL_WHY));
        assert!(with_input.holds_merge());
        let proven = finding(
            json!({"category": "correctness", "critical_path": "the signed header",
            "proof": "apps/studio/test/hash.test.ts compares it with createHash"}),
        );
        assert_eq!(mandatory(&proven), None);
        let style = finding(json!({"category": "style", "critical_path": "x"}));
        assert_eq!(mandatory(&style), None);
        let not_ours =
            finding(json!({"category": "bug", "critical_path": "x", "caused_by_diff": false}));
        assert_eq!(mandatory(&not_ours), None);
    }

    #[test]
    fn a_failing_check_on_this_head_blocks_whatever_its_category() {
        let lint = finding(json!({"category": "style", "severity": "medium",
            "body": "Prettier rewrites it, and the 'Code linting' job failed on this head."}));
        assert!(lint.holds_merge());
        let base = finding(json!({"category": "style", "caused_by_diff": false,
            "body": "The check is red on main too."}));
        assert!(!base.holds_merge());
    }

    #[test]
    fn a_required_thread_is_settled_only_by_a_fix() {
        let body = format!("🔴 **Blocking (required: tests): x**\n\n{REQUIRED_MARK}");
        assert!(settles(&body, "answered"));
        assert!(!settles(&body, "accepted"));
        assert!(!settles(&body, "open"));
        assert!(!settles(&body, "accepted"));
        assert!(settles(&body, "fixed"));
        assert!(settles("💬 **Nit: x**", "answered"));
    }
}
