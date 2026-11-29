//! rp. A ledger ticket named a few imported titles that landed under the
//! wrong genre. The import already had a genre overrides table for exactly
//! this, with entries for those titles. Its lookup matched whole titles,
//! and the publisher feed adds the series name in square brackets after
//! the title, so the entries never matched: the lookup returned `None` for
//! each of the ticket's titles on the base. The run's own notes said so,
//! then planned "a keyword step after the override": a large diff across
//! the import, a moved parser, keyword matching, new logging, a fixture,
//! other feeds moved to another lookup (its own reviewer flagged that), and
//! two questions on the pull request that one page load answered. The new
//! test was never run on the base: the repository's CI runs each test file
//! with a `python "$t"` loop, which CoderHelm couldn't narrow, so the test
//! was recorded as not run and the description said nothing of it. The
//! right change dropped the bracketed series in the lookup and added two
//! entries, a small diff that was mostly a test of the titles as stored,
//! and that test fails on the base. Other bug runs showed the same shape:
//! nothing run before the first edit, diffs of hundreds of lines for a
//! ticket naming a few records, and no test shown to fail on the base.
//!
//! Guarantee: a bug plan reproduces before it plans (`## Reproduce`: the
//! ticket's exact inputs and their stored variants, a command this run ran
//! on the base with `reproduce_on_base` and its quoted output, the wrong
//! line), or says `Unverified:` after trying. The fix goes in the mechanism
//! the wrong line is in; a new resolution path beside it goes back. A
//! question a page load or a query answers is looked up before it is
//! decided. A diff that rewrites a path for a few named records goes back
//! to be narrowed (`minimal_change::whole_path`). Each new test runs on the
//! base and the head the way CI runs it, and a bug fix no test was shown to
//! fail for says `Unverified:` in its description.

use crate::passes::habits_check::{self, FileRun, PrFacts, TestResult, Verdict};
use crate::passes::minimal_change::{self, Kind};
use crate::passes::plan::PlanResult;
use crate::passes::reproduce;
use common::repro_first::{self, Attempt};
use common::test_env;

const TICKET: &str = "Moonlit titles show up under Cookery\nAfter the spring import the four Moonlit novels sit on the Cookery shelf, though the genre overrides list has them as Fantasy. Seen on the catalog admin:\nNight Garden [Moonlit] (c1000000-0000-4000-8000-000000000010)\nThe Glass Orchard [Moonlit] (c1000000-0000-4000-8000-000000000020)\nSalt and Ember [Moonlit 3] (c1000000-0000-4000-8000-000000000030)\nThe Long Tide [Moonlit] (c1000000-0000-4000-8000-000000000040)";

/// The call that reproduces it on the base, and what it printed.
const CALL: &str = "cd etl && python -c \"from catalog.genres import genre_override as g; [print(n, g(n)) for n in ['Night Garden [Moonlit]', 'The Glass Orchard [Moonlit]', 'Salt and Ember [Moonlit 3]', 'The Long Tide [Moonlit]']]\"";
const PRINTED: &str = "Night Garden [Moonlit] None\nThe Glass Orchard [Moonlit] None\nSalt and Ember [Moonlit 3] None\nThe Long Tide [Moonlit] None";

fn ran() -> Vec<Attempt> {
    vec![Attempt {
        command: CALL.into(),
        exit: Some(0),
        output: PRINTED.into(),
        error: String::new(),
    }]
}

const REUSE: &str = "## Reuse\n- `GENRE_OVERRIDES` and `genre_override` in etl/catalog/genres.py\n\n## Must not change\nOther feeds' genre lookups; logging.\n\n## Measure first\nNone: the change stays inside this repository.\n";

/// The plan the run wrote.
fn plan_as_run() -> PlanResult {
    PlanResult {
        proposal: "## Problem\nSome titles sit in the wrong genre.\n\n## Approach\nWhole-title keys miss titles with a series in brackets, so a keyword step is added after the override, and the other feeds move to the shared genre map.".into(),
        design: format!("{REUSE}\n## Smallest change\nAdd `resolve_genre_id` and `build_genre_name_map`: the override first, then a keyword match on the title, for each title the import loads.\n\n## Proof\n`tests/test_genres.py` over 50 titles from the feed.\n\n## Out of scope\n- Out-of-print titles: decided with the default: they show under the genre filter as today\n"),
        tasks: "- [ ] etl/catalog/genres.py: [modify] add resolve_genre_id\n- [ ] etl/import_titles.py: [modify] use it for each title\n- [ ] tests/test_genres.py: [create] the test\n".into(),
        ..Default::default()
    }
}

/// The plan the gates ask for.
fn plan_right() -> PlanResult {
    PlanResult {
        proposal: "## Problem\nSome titles sit in the wrong genre.\n".into(),
        design: format!("{REUSE}\n## Reproduce\nInputs: c1000000-0000-4000-8000-000000000010, c1000000-0000-4000-8000-000000000020, c1000000-0000-4000-8000-000000000030, c1000000-0000-4000-8000-000000000040; staging query Q1 (title LIKE '%[moonlit%'): `Night Garden [Moonlit]`, `Salt and Ember [Moonlit 3]`, `The Glass Orchard [Moonlit]`, `The Long Tide [Moonlit]`, `Moonlit Box Set [Moonlit]`\nRan on base: `{CALL}`\nOutput:\n```\n{PRINTED}\n```\nWrong line: etl/catalog/genres.py:57 `return GENRE_OVERRIDES.get(key)` matches the whole title, bracketed series included.\n\n## Smallest change\nDrop a trailing `[...]` series before `GENRE_OVERRIDES.get` in `genre_override`; add 2 entries.\n\n## Proof\nOne test of the four stored titles; it fails on the base.\n\n## Out of scope\n- Out-of-print titles: decided with the default: they show as today. Looked up: the Fantasy shelf page already shows an out-of-print chip\n"),
        tasks: "- [ ] tests/test_genres.py: [create] the stored titles map to Fantasy\n- [ ] etl/catalog/genres.py: [modify] drop the series in genre_override\n".into(),
        ..Default::default()
    }
}

#[test]
fn the_plan_reproduces_on_the_base_and_fixes_the_lookup_it_lands_in() {
    let g = reproduce::plan_gaps(&plan_as_run(), true, TICKET, &[], true, true);
    let all = g.join("\n");
    assert!(all.contains("lacks `## Reproduce`"), "{all}");
    // The question one page load answers is looked up first.
    assert!(
        all.contains("Out-of-print titles") && all.contains("check_url"),
        "{all}"
    );

    // The plan the send-back asks for passes, with the run it quotes.
    let g = reproduce::plan_gaps(&plan_right(), true, TICKET, &ran(), true, true);
    assert!(g.is_empty(), "{g:?}");
    // The same section with nothing run behind it goes back.
    let g = reproduce::plan_gaps(&plan_right(), true, TICKET, &[], true, true);
    assert!(
        g.iter().any(|l| l.contains("not a command this run ran")),
        "{g:?}"
    );

    // A reproduction that lands in the overrides lookup, with the keyword
    // step planned beside it, goes back.
    let mut beside = plan_right();
    beside.design = beside.design.replace(
        "Drop a trailing `[...]` series before `GENRE_OVERRIDES.get` in `genre_override`; add 2 entries.",
        "Add `resolve_genre_id`: the override first, then a keyword match on the title.",
    );
    let g = reproduce::plan_gaps(&beside, true, TICKET, &ran(), true, true);
    assert!(
        g.iter()
            .any(|l| l.contains("`GENRE_OVERRIDES`") && l.contains("doesn't change it")),
        "{g:?}"
    );
    assert!(g.iter().any(|l| l.contains("keyword match")), "{g:?}");

    // The plan check calls it, on the draft and on the revision.
    let src = include_str!("../plan.rs");
    assert_eq!(src.matches("super::reproduce::plan_gaps(").count(), 2);
    assert!(src.contains("super::reproduce::tool()"));
    // Its inputs are the ticket's own records.
    assert_eq!(repro_first::ticket_ids(TICKET).len(), 4);
}

fn patch(sign: char, lines: &[String]) -> String {
    lines
        .iter()
        .map(|l| format!("{sign}{l}"))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn a_whole_path_rewrite_for_four_titles_goes_back_and_the_lookup_fix_does_not() {
    // The run's diff, in shape: the import that loads each title rewritten.
    let added: Vec<String> = (0..200)
        .map(|i| format!("    genre_id = resolve_genre_id(row, names_{i}, genre_map)"))
        .collect();
    let removed: Vec<String> = (0..50)
        .map(|i| format!("    genre_id = feed_genre.get(row['shelf_{i}'])"))
        .collect();
    let wide = vec![(
        "etl/import_titles.py".to_string(),
        "modified".to_string(),
        format!("{}\n{}", patch('+', &added), patch('-', &removed)),
    )];
    let found = minimal_change::check(&wide, &[], TICKET, false);
    let w = found
        .iter()
        .find(|w| w.kind == Kind::WholePath)
        .expect("whole path");
    assert!(
        w.what.contains("250 changed code lines") && w.what.contains("4 record(s)"),
        "{}",
        w.what
    );
    assert!(w.instruction().contains("Narrow it"));

    // The right change: the series dropped in the lookup, two entries.
    let narrow = vec![
        (
            "etl/catalog/genres.py".to_string(),
            "modified".to_string(),
            "-    key = \" \".join(str(title).lower().split())\n+    key = re.sub(r\"\\s*\\[[^\\]]*\\]$\", \"\", \" \".join(str(title).lower().split()))\n+    'moonlit box set': 'fantasy',\n+    'the long tide': 'fantasy',".to_string(),
        ),
        (
            "tests/test_genres.py".to_string(),
            "added".to_string(),
            patch('+', &(0..30).map(|i| format!("    check_title({i})")).collect::<Vec<_>>()),
        ),
    ];
    let found = minimal_change::check(&narrow, &[], TICKET, false);
    assert!(found.is_empty(), "{found:?}");
    // A reason the narrower change can't work keeps a wide one.
    assert!(minimal_change::standing(
        &minimal_change::check(&wide, &[], TICKET, false),
        "Wider than the ticket: etl/import_titles.py: the feed gives no series field for these titles"
    )
    .is_empty());
}

const CI: &str = r#"
name: Tests
on: [pull_request]
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/setup-python@v5
        with:
          python-version: "3.11"
      - run: pip install --quiet -r requirements.txt
      - name: Run tests
        run: |
          failed=0
          for t in tests/test_*.py; do
            echo "::group::$t"
            python "$t" || failed=1
            echo "::endgroup::"
          done
          exit $failed
"#;

#[test]
fn the_new_test_runs_on_the_base_the_way_ci_runs_it() {
    let env = test_env::from_workflows(&[(".github/workflows/tests.yml".into(), CI.into())], &[])
        .expect("the test job");
    // CoderHelm's runner list knows no command here; the loop runs the file.
    assert_eq!(
        habits_check::file_cmd(None, Some(&env), "tests/test_genres.py").as_deref(),
        Ok("python tests/test_genres.py")
    );
    assert!(habits_check::file_cmd(None, None, "tests/test_genres.py")
        .unwrap_err()
        .contains("no unit test command"));
    // Fails on the base with the reported names, passes on the head.
    let base = FileRun {
        code: Some(1),
        output: "AssertionError: 'Night Garden [Moonlit]' maps to None, expected fantasy".into(),
    };
    let head = FileRun {
        code: Some(0),
        output: String::new(),
    };
    assert_eq!(habits_check::verdict(&head, &base).0, Verdict::Proven);
    // A test that passes on the base goes back to the coder.
    let plan = PlanResult {
        tasks: "- [ ] tests/test_genres.py: [create] x\n".into(),
        ..Default::default()
    };
    let either = PrFacts {
        bug: true,
        tests: vec![TestResult {
            path: "tests/test_genres.py".into(),
            verdict: habits_check::verdict(&head, &head).0,
            detail: String::new(),
            why: None,
        }],
        ..Default::default()
    };
    assert!(habits_check::blocking(&either, &plan)
        .iter()
        .any(|l| l.contains("passes with the change taken out")));
    // A bug fix whose test never ran both ways says so in its description.
    let not_run = PrFacts {
        bug: true,
        tests: vec![TestResult {
            path: "tests/test_genres.py".into(),
            verdict: Verdict::NotRun,
            detail: "the sandbox gave no result for it".into(),
            why: None,
        }],
        ..Default::default()
    };
    assert!(habits_check::section(&plan, &not_run).contains(habits_check::UNVERIFIED_FIX));
    let proven = PrFacts {
        bug: true,
        tests: vec![TestResult {
            path: "tests/test_genres.py".into(),
            verdict: Verdict::Proven,
            detail: "AssertionError".into(),
            why: None,
        }],
        ..Default::default()
    };
    assert!(!habits_check::section(&plan, &proven).contains("Unverified"));
}
