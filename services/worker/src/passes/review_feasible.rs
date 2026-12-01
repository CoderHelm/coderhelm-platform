//! A blocking finding on CoderHelm's own pull request is one some route
//! CoderHelm has can satisfy.
//!
//! A fix run's own review once asked for a proof (twenty repeat runs) that
//! CoderHelm's sandbox could not run at the time, and held the pull request
//! for days: CoderHelm "does not merge over its own review", and its review
//! asked for what none of its routes could do. Before CoderHelm's reviewer
//! posts a blocking finding on its own pull request, [`check`] asks whether
//! a route can satisfy it: an edit to the code, a run in the sandbox, a CI
//! run (dispatched, labelled or re-run), a page check. When none can:
//!
//! - what only a person has (a permission, a credential, an approval, a
//!   product decision, a real-world action) is one typed question
//!   (`common::person_only::PersonOnly`), never a block;
//! - anything else is CoderHelm's own gap: a note on the finding and an
//!   internal alert, never a block.

use common::person_only::PersonOnly;

use super::review_agent::Finding;

/// The routes CoderHelm has on this pull request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Available {
    /// Its sandbox is set up for this install.
    pub sandbox: bool,
    /// It can start the repository's CI on the head (a dispatch, a label,
    /// a re-run): true unless the install has no Actions access at all.
    pub ci: bool,
}

/// A route that can satisfy a finding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    Edit,
    Sandbox,
    Ci,
    PageCheck,
}

/// What [`check`] found for a blocking finding no route satisfies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Infeasible {
    /// Only a person has it: one typed question.
    Person(PersonOnly),
    /// CoderHelm lacks every route for it: its own gap.
    Own(String),
}

fn asks_for_proof(t: &str) -> bool {
    [
        "unproven",
        "not proven",
        "no proof",
        "prove ",
        "repeat run",
        "repeat-each",
        "runs in a row",
        "never ran",
        "not run",
        "run the test",
    ]
    .iter()
    .any(|m| t.contains(m))
}

/// The routes that could satisfy `f`, given what is available.
pub fn routes(f: &Finding, a: &Available) -> Vec<Route> {
    let t = format!("{} {}", f.title, f.body).to_lowercase();
    let mut out = Vec::new();
    // A finding on a line of the change is answered by an edit, unless it
    // asks only for proof.
    if !f.file.trim().is_empty() && !asks_for_proof(&t) {
        out.push(Route::Edit);
    }
    if a.sandbox {
        out.push(Route::Sandbox);
    }
    if a.ci {
        out.push(Route::Ci);
    }
    if t.contains("page") || t.contains("preview") {
        out.push(Route::PageCheck);
    }
    out
}

/// Whether `f`, which holds the merge, is one CoderHelm can satisfy.
/// `None`: it can, and it stays a block.
pub fn check(f: &Finding, a: &Available) -> Option<Infeasible> {
    if !f.holds_merge() {
        return None;
    }
    let text = format!("{} {}", f.title, f.body);
    // What only a person has is never satisfied by CoderHelm's routes,
    // when no edit answers it.
    if f.suggestion.is_none() {
        if let Some(p) = common::person_only::person_need_in(&text) {
            return Some(Infeasible::Person(p));
        }
    }
    if routes(f, a).is_empty() {
        return Some(Infeasible::Own(format!(
            "no route CoderHelm has satisfies \"{}\" (no edit answers it, and neither its sandbox nor CI is available)",
            common::truncate_str(&f.title, 160)
        )));
    }
    None
}

/// Makes each blocking finding no route satisfies a note: the person's one
/// question, or CoderHelm's own gap. Returns what changed, as
/// `(title, why)`, and the own gaps to alert on.
pub fn apply(findings: &mut [Finding], a: &Available) -> (Vec<(String, String)>, Vec<String>) {
    let mut made = Vec::new();
    let mut gaps = Vec::new();
    for f in findings.iter_mut() {
        let Some(why) = check(f, a) else { continue };
        let note = match &why {
            Infeasible::Person(p) => format!(
                "A question, not a block: nothing CoderHelm can do settles this. {}",
                p.line()
            ),
            Infeasible::Own(g) => {
                gaps.push(g.clone());
                format!("A note, not a block: {g}; CoderHelm's maintainers were alerted.")
            }
        };
        super::review_policy::demote(f, &note);
        made.push((f.title.clone(), note));
    }
    (made, gaps)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(title: &str, body: &str, file: &str) -> Finding {
        Finding {
            file: file.into(),
            line: if file.is_empty() { 0 } else { 3 },
            severity: "blocking".into(),
            category: "bug".into(),
            title: title.into(),
            body: body.into(),
            evidence: Some("verified-defect".into()),
            ..Default::default()
        }
    }

    const ALL: Available = Available {
        sandbox: true,
        ci: true,
    };

    #[test]
    fn a_proof_some_route_can_run_stays_a_block() {
        let proof = f(
            "Fix is unproven",
            "Prove it with 20 repeat runs of the cart checkout spec.",
            "tests/cart.spec.ts",
        );
        assert_eq!(check(&proof, &ALL), None);
        // Only CI is left: still a route.
        assert_eq!(
            check(
                &proof,
                &Available {
                    sandbox: false,
                    ci: true
                }
            ),
            None
        );
    }

    #[test]
    fn a_proof_no_route_can_run_is_coderhelms_gap_not_a_block() {
        let mut v = vec![f(
            "Fix is unproven",
            "Prove it with 20 repeat runs.",
            "tests/cart.spec.ts",
        )];
        let (made, gaps) = apply(
            &mut v,
            &Available {
                sandbox: false,
                ci: false,
            },
        );
        assert_eq!(made.len(), 1);
        assert_eq!(gaps.len(), 1);
        assert!(!v[0].holds_merge());
    }

    #[test]
    fn what_only_a_person_has_is_one_question_never_a_block() {
        let mut v = vec![f(
            "Storefront key",
            "Only an org owner can grant the app access to the bookstore's payments repository.",
            "src/pay.ts",
        )];
        let (made, gaps) = apply(&mut v, &ALL);
        assert!(gaps.is_empty());
        assert!(made[0].1.contains("A question, not a block"));
        assert!(!v[0].holds_merge());
    }

    #[test]
    fn a_code_defect_stays_a_block() {
        let bug = f(
            "Off by one in the page count",
            "`pages` skips the last page of the catalog.",
            "src/catalog.ts",
        );
        assert_eq!(check(&bug, &ALL), None);
        // Even with no sandbox or CI, an edit answers it.
        assert_eq!(
            check(
                &bug,
                &Available {
                    sandbox: false,
                    ci: false
                }
            ),
            None
        );
    }
}
