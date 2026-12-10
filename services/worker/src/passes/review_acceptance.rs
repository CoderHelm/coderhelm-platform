//! Whether the change delivers what its ticket asks, line by line.
//!
//! The reviewer approved, twice at high risk, a change whose code limited
//! the ticket's behaviour to one case behind a flag, while the ticket's
//! acceptance line said it applied to every case going forward. Others
//! built an opt-in variant (a setting and a content migration) where the
//! ticket asked for the existing behaviour everywhere, or wrote by hand a
//! file the repository's generator writes. Each time the code was correct
//! for what it did, and a person found, after the approval, that it did
//! something other than what was asked. People's corrections were the
//! signal the review had missed.
//!
//! The reviewer now reads each acceptance line of the ticket against the
//! diff and reports it in `acceptance` ([`AcceptanceRead`]). A line it
//! calls unmet blocks the merge by rule (`review_rules::mandatory`) only
//! with evidence that holds against this change ([`findings`]): the line
//! is one of the ticket's own acceptance lines, and the read quotes the
//! line of the diff that narrows or misses it (a flag or condition that
//! limits it, the variant built, the hand-written file). A read that can't
//! show both is a note saying what it lacks.
//!
//! [`hand_written_outputs`] needs no model: a changed file that a
//! generator of the repository writes, while none of that generator's
//! inputs changed, was written by hand and the next run overwrites it.

use serde::Deserialize;

use super::generators::{self, GenKind, Generator};
use super::minimal_change::Diff;
use super::review_agent::Finding;

/// The rule an unmet acceptance line breaks.
pub const ACCEPTANCE_RULE: &str =
    "the change delivers each acceptance line of its ticket as written";

/// The title of an unmet acceptance line's finding.
pub const UNMET_TITLE: &str = "An acceptance line the change doesn't deliver";

/// The title of a generated file written by hand.
pub const HAND_WRITTEN_TITLE: &str = "A generated file written by hand";

/// The reviewer's instructions for `acceptance`.
pub const ACCEPTANCE_PROMPT_RULE: &str = "TICKET ACCEPTANCE: when TICKET ACCEPTANCE LINES are \
     listed below, read each one against what the diff delivers and report it in `acceptance`, \
     one entry per line. A line is met only when the change does what it says for every case it \
     names. It is not met (`met`: \"no\" or \"partly\") when the change narrows it: a flag, \
     setting, condition, allow-list or single hard-coded case that limits the behaviour to fewer \
     cases than the line names; when it builds another variant than the one asked (an opt-in \
     where the line asks for the default, a new component where it asks to fix the existing one); \
     or when it writes by hand a file the repository's own generator or scaffolding script \
     produces. For a line not met, `where` is the changed file and line that shows it and \
     `shows` copies that line of the diff exactly; a gap you can't point to in the diff is \
     `met`: \"unclear\". Never call a line unmet from a guess about other systems. A line this \
     repository's code can't deliver is not a block: when it is about records in another company's \
     system, rows another pipeline writes in production, a search index resync, an admin task, or \
     a check that can only happen after release, set `outside` to `source-data`, \
     `production-data`, `index-resync`, `admin-task` or `after-release`; it is listed once under \
     \"After merge\". A line the description puts out of scope (a \"Narrowed\" or \"Not in this \
     ticket\" section) is out of scope: report it `met`: \"yes\" and say so in `why`; never ask for \
     a ticket edit or a quote. ";

/// The reviewer's read of one acceptance line.
#[derive(Debug, Clone, Deserialize, Default, PartialEq, Eq)]
pub struct AcceptanceRead {
    /// The acceptance line, as the ticket writes it.
    #[serde(default)]
    pub criterion: String,
    /// "yes", "no", "partly" or "unclear".
    #[serde(default)]
    pub met: String,
    /// `path:line` of the diff that shows the gap.
    #[serde(default, rename = "where")]
    pub at: String,
    /// The diff's line there, copied.
    #[serde(default)]
    pub shows: String,
    /// Why the line isn't met, in a sentence.
    #[serde(default)]
    pub why: String,
    /// What this repository's code can't deliver, when that is why the
    /// line isn't met: `source-data` (records of another company's system),
    /// `production-data` (rows another pipeline writes), `index-resync`,
    /// `admin-task` or `after-release` (a check that can only run after the
    /// release). Such a line is listed once under "After merge" and never
    /// blocks. Empty when the code here can deliver it.
    #[serde(default)]
    pub outside: String,
}

impl AcceptanceRead {
    fn unmet(&self) -> bool {
        matches!(
            self.met.trim().to_ascii_lowercase().as_str(),
            "no" | "partly" | "partial" | "false"
        )
    }
}

/// The prompt's section listing the ticket's acceptance lines. Empty when
/// the ticket has none.
pub fn section(criteria: &[String]) -> String {
    if criteria.is_empty() {
        return String::new();
    }
    let lines: Vec<String> = criteria.iter().map(|c| format!("- {c}")).collect();
    format!(
        "\n\n## TICKET ACCEPTANCE LINES\nRead each against the diff (TICKET ACCEPTANCE):\n{}\n",
        lines.join("\n")
    )
}

/// The prompt's section for a pull request that is one part of its
/// ticket's change (a plan across repositories, `common::plan_repos`): an
/// acceptance line another part delivers is met there, and a part not built
/// yet is CoderHelm's to build, never a finding on this pull request. Empty
/// for a single-repository change.
pub fn parts_section(
    this_repo: &str,
    plan: &common::plan_repos::PlanRepos,
    prs: &[common::run_prs::RunPr],
) -> String {
    let Some(label) = plan.part_label(this_repo) else {
        return String::new();
    };
    let others: Vec<String> = plan
        .parts
        .iter()
        .filter(|p| !p.repo.eq_ignore_ascii_case(this_repo))
        .map(|p| {
            let at = plan.part_label(&p.repo).unwrap_or_default();
            match prs.iter().find(|r| r.repo.eq_ignore_ascii_case(&p.repo)) {
                Some(r) => format!("- {}#{} ({at})", r.repo, r.pr_number),
                None => format!("- {} ({at}, CoderHelm is building it)", p.repo),
            }
        })
        .collect();
    format!(
        "\n\n## THIS PULL REQUEST IS ONE PART OF ITS TICKET\nIt is {label} of the ticket's change. \
         The other parts:\n{}\nAn acceptance line another part delivers is met by that part: report \
         it `met`: \"yes\" and name the part in `why`. A part of the plan not built yet is \
         CoderHelm's to build, never a finding on this pull request.\n",
        others.join("\n")
    )
}

fn words(text: &str) -> Vec<String> {
    let mut w: Vec<String> = text
        .to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() >= 3)
        .map(str::to_string)
        .collect();
    w.sort();
    w.dedup();
    w
}

/// The ticket's own acceptance line a read names: the same words, or most
/// of the shorter one's.
pub fn ticket_line<'a>(said: &str, criteria: &'a [String]) -> Option<&'a String> {
    let s = words(said);
    if s.is_empty() {
        return None;
    }
    criteria
        .iter()
        .map(|c| {
            let cw = words(c);
            let shared = cw.iter().filter(|w| s.contains(w)).count();
            let smaller = cw.len().min(s.len()).max(1);
            (c, shared * 100 / smaller)
        })
        .filter(|(_, pct)| *pct >= 70)
        .max_by_key(|(_, pct)| *pct)
        .map(|(c, _)| c)
}

fn squash(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The head line where `shows` stands on the new side of `patch` (an added
/// or unchanged line), or None when the patch has no such line.
pub fn shown_line(patch: &str, shows: &str) -> Option<u64> {
    let want = squash(shows.trim().trim_start_matches(['+', ' ']));
    if want.len() < 4 {
        return None;
    }
    let mut line = 0u64;
    for l in patch.lines() {
        if let Some(h) = l.strip_prefix("@@") {
            line = h
                .split('+')
                .nth(1)
                .and_then(|p| p.trim().split([',', ' ']).next())
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
            continue;
        }
        match l.chars().next() {
            Some('+') if !l.starts_with("+++") => {
                if squash(&l[1..]).contains(&want) {
                    return Some(line.max(1));
                }
                line += 1;
            }
            Some('-') | Some('\\') => {}
            _ => {
                if squash(l.get(1..).unwrap_or("")).contains(&want) {
                    return Some(line.max(1));
                }
                line += 1;
            }
        }
    }
    None
}

/// The findings for the acceptance lines the reviewer calls unmet. One
/// with evidence that holds (a ticket line, and the diff line that shows
/// the gap) blocks by rule; one without is a note that says what it lacks.
#[cfg(test)]
pub fn findings(reads: &[AcceptanceRead], criteria: &[String], diff: &Diff) -> Vec<Finding> {
    findings_for(reads, criteria, diff, &[])
}

/// What `outside` may say: why this repository's code can't deliver a line.
const OUTSIDE: &[&str] = &[
    "source-data",
    "production-data",
    "index-resync",
    "admin-task",
    "after-release",
];

/// The title of the one note that lists what this repository's code can't
/// deliver; it never blocks.
pub const AFTER_MERGE_TITLE: &str = "After merge";

/// Whether `criterion` is one of the lines the description puts out of scope:
/// the criterion carries most of the significant words of the out-of-scope
/// line, and at least two of them.
pub fn is_out_of_scope(criterion: &str, out_of_scope: &[String]) -> bool {
    let c = super::review_directives::significant(criterion);
    out_of_scope.iter().any(|o| {
        let ow = super::review_directives::significant(o);
        let shared = ow.iter().filter(|w| c.contains(w)).count();
        !ow.is_empty() && shared >= 2.min(ow.len()) && shared * 100 >= ow.len() * 75
    })
}

/// [`findings`], with the description's out-of-scope lines
/// (`review_directives::narrowed_lines`): a line it names is never raised,
/// a line the repository's code can't deliver is listed once under "After
/// merge", and neither blocks.
pub fn findings_for(
    reads: &[AcceptanceRead],
    criteria: &[String],
    diff: &Diff,
    out_of_scope: &[String],
) -> Vec<Finding> {
    let mut out = Vec::new();
    let mut after: Vec<String> = Vec::new();
    for r in reads.iter().filter(|r| r.unmet()) {
        if is_out_of_scope(&r.criterion, out_of_scope) {
            continue;
        }
        if OUTSIDE.contains(&r.outside.trim().to_ascii_lowercase().as_str()) {
            let line = squash(r.criterion.trim());
            if !after.contains(&line) {
                after.push(line);
            }
            continue;
        }
        let path =
            r.at.trim()
                .trim_matches('`')
                .split(':')
                .next()
                .unwrap_or("")
                .trim()
                .to_string();
        let line = ticket_line(&r.criterion, criteria);
        let patch = diff
            .iter()
            .find(|(p, s, _)| *p == path && s != "removed")
            .map(|(_, _, patch)| patch.as_str());
        let at = patch.and_then(|p| shown_line(p, &r.shows));
        let why = r.why.trim().trim_end_matches('.');
        match (line, at) {
            (Some(criterion), Some(at)) => {
                let mut f = Finding {
                file: path.clone(),
                line: at,
                severity: "blocking".into(),
                category: "correctness".into(),
                title: UNMET_TITLE.into(),
                body: format!(
                    "The ticket asks: \"{criterion}\". {why}.\n\nThe change shows it at `{path}:{at}`: `{}`.\n\nDeliver the line as written, or ask on the ticket whether it may be narrowed and quote the answer in the description.",
                    squash(r.shows.trim().trim_start_matches(['+', ' ']))
                ),
                evidence: Some("verified-defect".into()),
                basis: Some("code".into()),
                caused_by_diff: Some(true),
                defeats_goal: Some(true),
                ..Default::default()
                };
                // The premise: the diff line the read quotes, found at `at`.
                let premise = format!("`{path}:{at}` reads `{}`", squash(r.shows.trim()));
                super::review_rules::require(&mut f, ACCEPTANCE_RULE, &premise);
                out.push(f);
            }
            _ => {
                let lacks = match (line, patch) {
                    (None, _) => "it names no acceptance line the ticket has",
                    (Some(_), None) => "it points to no file this change edits",
                    (Some(_), Some(_)) => "the line it quotes isn't in the diff",
                };
                let mut f = Finding {
                    file: path.clone(),
                    severity: "medium".into(),
                    category: "question".into(),
                    title: UNMET_TITLE.into(),
                    body: format!("The ticket asks: \"{}\". {why}.", r.criterion.trim()),
                    evidence: Some("question".into()),
                    caused_by_diff: Some(true),
                    ..Default::default()
                };
                super::review_policy::demote(
                    &mut f,
                    &format!("A note, not a block: {lacks}, so nothing shows the gap."),
                );
                out.push(f);
            }
        }
    }
    if !after.is_empty() {
        let mut f = Finding {
            file: String::new(),
            severity: "low".into(),
            category: "follow-up".into(),
            title: AFTER_MERGE_TITLE.into(),
            body: format!(
                "These acceptance lines are not this repository's code to deliver (another system's records, rows another pipeline writes, an index resync, an admin task, or a check that can only run after release). They do not hold the merge:\n{}",
                after
                    .iter()
                    .map(|l| format!("- {l}"))
                    .collect::<Vec<_>>()
                    .join("\n")
            ),
            evidence: Some("unverified-concern".into()),
            caused_by_diff: Some(false),
            optional: Some(true),
            tracked: Some(true),
            ..Default::default()
        };
        super::review_policy::demote(&mut f, "Listed once, after merge; never a block.");
        out.push(f);
    }
    out
}

/// Changed files a generator of the repository writes, while none of that
/// generator's inputs changed: written by hand, and the next run of the
/// generator overwrites them. Lockfiles are left to the package manager's
/// own checks.
pub fn hand_written_outputs(gens: &[Generator], diff: &Diff) -> Vec<Finding> {
    let changed: Vec<String> = diff
        .iter()
        .filter(|(_, s, _)| s != "removed")
        .map(|(p, _, _)| p.clone())
        .collect();
    let mut out: Vec<Finding> = Vec::new();
    for g in gens
        .iter()
        .filter(|g| g.kind != GenKind::Lockfile && !g.outputs.is_empty())
    {
        if !generators::affected(std::slice::from_ref(g), &changed).is_empty() {
            continue;
        }
        let Some((path, _, patch)) = diff.iter().find(|(p, s, _)| {
            s != "removed" && g.outputs.iter().any(|o| generators::glob_match(o, p))
        }) else {
            continue;
        };
        if out.iter().any(|f| f.file == *path) {
            continue;
        }
        out.push(Finding {
            file: path.clone(),
            line: super::review_rules::anchor_line(patch, ""),
            severity: "blocking".into(),
            category: "correctness".into(),
            title: HAND_WRITTEN_TITLE.into(),
            body: format!(
                "`{path}` is what `{}` writes, from {}. This change edits it while none of those inputs changed, so it was written by hand and the next run of the generator overwrites it. Change the generator's input and run `{}` instead.",
                g.name,
                g.inputs
                    .iter()
                    .take(3)
                    .map(|i| format!("`{i}`"))
                    .collect::<Vec<_>>()
                    .join(", "),
                g.command
            ),
            evidence: Some("verified-defect".into()),
            basis: Some("code".into()),
            caused_by_diff: Some(true),
            ..Default::default()
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(path: &str, status: &str, patch: &str) -> (String, String, String) {
        (path.into(), status.into(), patch.into())
    }

    const PATCH: &str = "@@ -10,4 +10,7 @@ export function dedupe(rows) {\n   const seen = new Set();\n+  if (!campaign.perChild) {\n+    return rows;\n+  }\n   return rows.filter(keep);\n";

    #[test]
    fn an_unmet_line_with_its_diff_line_blocks_by_rule() {
        let criteria = vec!["Per-child dedup applies to every campaign going forward".to_string()];
        let diff = [d("src/dedupe.ts", "modified", PATCH)];
        let reads = vec![AcceptanceRead {
            criterion: "per-child dedup applies to every campaign going forward".into(),
            met: "partly".into(),
            at: "src/dedupe.ts:11".into(),
            shows: "if (!campaign.perChild) {".into(),
            why: "A `perChild` flag keeps every other campaign on the old path".into(),
            ..Default::default()
        }];
        let f = findings(&reads, &criteria, &diff);
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].line, 11);
        // The unmet line is a scope finding: a note unless one of the four
        // reasons comes with it (the owner's standards).
        assert!(!f[0].holds_merge());
        assert_eq!(super::super::review_rules::mandatory_label(&f[0]), None);
        let mut with_input = f[0].clone();
        with_input.failing_input =
            Some("a campaign without the flag is skipped and mails twice".into());
        assert!(with_input.holds_merge());
        assert_eq!(
            super::super::review_rules::mandatory_label(&with_input).as_deref(),
            Some("Blocking (required: the ticket's acceptance)")
        );
        assert!(f[0].body.contains("every campaign going forward"));
    }

    #[test]
    fn a_read_without_evidence_is_a_note() {
        let criteria = vec!["Per-child dedup applies to every campaign going forward".to_string()];
        let diff = [d("src/dedupe.ts", "modified", PATCH)];
        let invented_quote = AcceptanceRead {
            criterion: criteria[0].clone(),
            met: "no".into(),
            at: "src/dedupe.ts:11".into(),
            shows: "if (campaign.id === 'one')".into(),
            why: "x".into(),
            ..Default::default()
        };
        let no_ticket_line = AcceptanceRead {
            criterion: "Emails are sent in the morning".into(),
            shows: "if (!campaign.perChild) {".into(),
            ..invented_quote.clone()
        };
        let met = AcceptanceRead {
            met: "yes".into(),
            ..invented_quote.clone()
        };
        let f = findings(&[invented_quote, no_ticket_line, met], &criteria, &diff);
        assert_eq!(f.len(), 2);
        assert!(f.iter().all(|f| !f.holds_merge()), "{f:?}");
        assert!(f[0].body.contains("isn't in the diff"));
        assert!(f[1].body.contains("names no acceptance line"));
        // No acceptance lines: nothing to hold the change to.
        let none = findings(
            &[AcceptanceRead {
                criterion: "x".into(),
                met: "no".into(),
                ..Default::default()
            }],
            &[],
            &diff,
        );
        assert!(none.iter().all(|f| !f.holds_merge()));
    }

    #[test]
    fn a_generated_file_edited_without_its_inputs_is_hand_written() {
        let g = Generator {
            kind: GenKind::Documented,
            name: "npm run gen:blocks".into(),
            command: "npm run gen:blocks".into(),
            inputs: vec!["blocks/*.yaml".into()],
            outputs: vec!["src/blocks/generated/*.ts".into()],
        };
        let hand = [d(
            "src/blocks/generated/faq.ts",
            "added",
            "@@ -0,0 +1,2 @@\n+export const faq = {};\n+export default faq;\n",
        )];
        let f = hand_written_outputs(std::slice::from_ref(&g), &hand);
        assert_eq!(f.len(), 1);
        assert!(f[0].holds_merge());
        assert!(f[0].body.contains("npm run gen:blocks"));
        // With its input changed, the generator wrote it.
        let mut generated = hand.to_vec();
        generated.push(d("blocks/faq.yaml", "added", "@@ -0,0 +1 @@\n+name: faq\n"));
        assert!(hand_written_outputs(&[g], &generated).is_empty());
    }

    #[test]
    fn a_part_of_a_two_repo_change_is_read_with_its_other_part() {
        let plan = common::plan_repos::PlanRepos::of_tasks(
            "acme/bookstore-api",
            "## acme/bookstore-infra\n- [x] 1.1 Module\n## acme/bookstore-api\n- [ ] 2.1 Handler\n",
        )
        .unwrap();
        let s = parts_section("acme/bookstore-infra", &plan, &[]);
        assert!(s.contains("part 1 of 2"), "{s}");
        assert!(
            s.contains("acme/bookstore-api (part 2 of 2, CoderHelm is building it)"),
            "{s}"
        );
        let pr = common::run_prs::RunPr {
            repo: "acme/bookstore-api".into(),
            pr_number: 12,
            ..Default::default()
        };
        assert!(parts_section("acme/bookstore-infra", &plan, &[pr])
            .contains("acme/bookstore-api#12 (part 2 of 2)"));
        assert_eq!(parts_section("acme/other", &plan, &[]), "");
    }
}
