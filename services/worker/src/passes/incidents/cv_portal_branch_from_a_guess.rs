//! cv. The storefront's checkout page embeds a carrier's shipping-rates
//! widget in a frame. The run that added it wrote an end-to-end page
//! object with two branches on the widget's state: express not offered
//! (the option disabled, it must say why) and express offered (choosing it
//! must change the shipping line). Its coder tried to load the widget with
//! Playwright; the shell refused the command, and it wrote the offered
//! branch from test-id strings it found in the widget's script bundle. Only
//! the disabled branch ever ran. The next ticket's run edited the same
//! file, kept the branch untouched, and re-wrapped a test's lines nobody's
//! formatter checks. The day the carrier started offering express the
//! offered branch failed on every branch: a signed-out shopper who picks
//! it gets the widget's postcode prompt, and the shipping line stays
//! pending. The review's probe gate saw none of it: it read only added
//! lines, and only `getByTestId('…')` written on one line, so the page
//! object's wrapped and pattern ids were invisible to it.
//!
//! Guarantee: an end-to-end file that drives another company's page (named
//! by its host, or in a frame) carries only test ids a probe of that page
//! saw, the ones a write adds and the ones it keeps, wrapped or written as
//! patterns; the write is refused until the `probe_page` tool has run, and
//! the round commits its record. The probe clicks through the states a
//! branch reads and lists what each click brings up. Each arm of a test
//! branch on the page's state is labelled unverified in the pull request
//! until a run takes it; when a fresh probe shows the page in the state an
//! arm needs, the coder is sent to run it against the live page. A write
//! that only reformats a file is not made, and a write's formatting hunks
//! are put back where CI doesn't check formatting.

use common::e2e::branches::state_branches;
use common::e2e::probe::{self, ProbeRecord, ProbeState, ProbeStep};

use crate::passes::live_guard::{assess, LiveGuard, Shaped, RAN_LINE};

const WIDGET: &str = "rates.carrier.test";
const URL: &str = "https://rates.carrier.test/embed/v2/acme";
const FILE: &str = "e2e/pages/checkout-shipping.ts";

/// The page object as the first run left it.
const PAGE_OBJECT: &str = r#"import { expect, type FrameLocator, type Locator, type Page } from "@playwright/test";

export const RATES_URL =
  "https://rates.carrier.test/embed/v2/acme";

export class CheckoutShipping {
  readonly ratesFrame: FrameLocator;

  constructor(readonly page: Page) {
    this.ratesFrame = page.frameLocator(`iframe[title="Shipping rates"]`);
  }

  panel(): Locator {
    return this.ratesFrame.getByTestId("rates-panel");
  }

  carriers(): Locator {
    return this.ratesFrame.getByTestId(
      /^rates-carrier-tab-\d+$/,
    );
  }

  options(): Locator {
    return this.ratesFrame.getByTestId(
      /^rates-option-\d+$/,
    );
  }

  shippingLine(): Locator {
    return this.ratesFrame.getByTestId(
      "rates-shipping-line",
    );
  }

  async chooseFirstOption(): Promise<{ name: string; offered: boolean }> {
    const option = this.options().first();
    const name = (await option.innerText()).split("\n")[0]?.trim() ?? "";
    const offered = await option.isEnabled();

    if (offered) {
      await option.click();
      await expect(
        this.shippingLine(),
        `Choosing "${name}" did not change the shipping line`,
      ).not.toHaveText(/pending/i, { timeout: 30_000 });
    } else {
      await expect(
        option,
        `"${name}" is disabled but doesn't say why`,
      ).toContainText(/not offered/i);
    }
    return { name, offered };
  }
}
"#;

fn state(id: &str, enabled: bool) -> ProbeState {
    ProbeState {
        testid: id.into(),
        visible: true,
        enabled,
        ..Default::default()
    }
}

/// A probe of the widget clicking the first carrier, then the first option.
fn probe_of(open: bool) -> ProbeRecord {
    let mut after_option = vec![state("rates-shipping-line", true)];
    if open {
        after_option.push(state("rates-postcode-prompt", true));
    }
    ProbeRecord {
        origin: WIDGET.into(),
        url: URL.into(),
        at: "2030-05-02T11:00:00Z".into(),
        testids: vec![
            "rates-panel".into(),
            "rates-carrier-tab-0".into(),
            "rates-option-0".into(),
            "rates-shipping-line".into(),
        ],
        states: vec![
            state("rates-panel", true),
            state("rates-carrier-tab-0", true),
            state("rates-shipping-line", true),
        ],
        steps: vec![
            ProbeStep {
                click: "rates-carrier-tab-0".into(),
                clicked: true,
                states: vec![state("rates-option-0", open)],
            },
            ProbeStep {
                click: "/^rates-option-\\d+$/".into(),
                clicked: open,
                states: after_option,
            },
        ],
        ..Default::default()
    }
}

fn own() -> Vec<String> {
    vec!["acme-shop.test".into()]
}

#[test]
fn every_widget_id_is_held_to_a_probe_even_wrapped_or_kept() {
    // The ids the gate reads: all four, wrapped and pattern ones too.
    assert_eq!(
        probe::selectors_in(PAGE_OBJECT),
        vec![
            "/^rates-carrier-tab-\\d+$/",
            "/^rates-option-\\d+$/",
            "rates-panel",
            "rates-shipping-line",
        ]
    );
    // The second run's change added no selector line; the kept ones are
    // still the gate's.
    let files = vec![(
        FILE.to_string(),
        PAGE_OBJECT.to_string(),
        "    // the shipping heading moved up".to_string(),
    )];
    let gaps = probe::unprobed(&files, &[], &own());
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].origin, WIDGET);
    assert_eq!(gaps[0].missing.len(), 4);
    assert!(probe::unprobed(&files, &[probe_of(false)], &own()).is_empty());
}

#[test]
fn the_write_waits_for_a_probe_and_the_round_records_it() {
    let g = LiveGuard::new(vec![], own(), vec![]);
    let refusal = g.check_e2e(FILE, PAGE_OBJECT).unwrap_err();
    assert!(refusal.starts_with("Not written:"));
    assert!(refusal.contains("`rates-shipping-line`"));
    assert!(refusal.contains("`clicks`"));
    // The probe tool's answer carries its record; the round keeps it (and
    // commits it at its path) and the write goes through.
    let answer = format!(
        "Probe of the widget.\n{}\n{}",
        probe::RECORD_MARK,
        serde_json::to_string(&probe_of(false)).unwrap()
    );
    let r = g
        .saw_probe(&serde_json::json!({"url": probe_of(false).url}), &answer)
        .expect("a record");
    assert_eq!(
        probe::record_path(&r.origin),
        ".coderhelm/probes/rates.carrier.test.json"
    );
    assert!(g.check_e2e(FILE, PAGE_OBJECT).is_ok());
}

#[test]
fn the_open_branch_is_unverified_until_a_run_takes_it() {
    let b = state_branches(FILE, PAGE_OBJECT);
    assert_eq!(b.len(), 1);
    assert_eq!(b[0].subject.as_deref(), Some("/^rates-option-\\d+$/"));
    let files = vec![(
        FILE.to_string(),
        Some(PAGE_OBJECT.to_string()),
        PAGE_OBJECT.to_string(),
    )];
    // Express not offered, as when the branch was written: the offered
    // arm is unverified in the pull request and nothing asks the coder to
    // run what can't run; the closed arm, which the page shows, is the one
    // it runs and records.
    let closed = assess(&files, &[probe_of(false)], &[], &own(), "");
    let open_arm = closed.arms.iter().find(|a| a.when).unwrap();
    assert_eq!(open_arm.state, "unverified");
    let section = closed.section();
    assert!(section.contains("**Outside pages, as a probe saw them**"));
    assert!(section.contains(
        "unverified: no recorded run took it; CoderHelm runs it once the page shows that state"
    ));
    let lines = closed.blocking();
    assert_eq!(lines.len(), 1);
    assert!(lines[0].contains(" when false: <the command"));
    // The carrier started offering express: the fresh probe shows the
    // option enabled and, after choosing it, the postcode prompt. The
    // coder is sent to run the offered arm against the live page.
    let opened = assess(&files, &[probe_of(false)], &[probe_of(true)], &own(), "");
    assert_eq!(opened.arms.iter().find(|a| a.when).unwrap().state, "now");
    let lines = opened.blocking();
    assert_eq!(lines.len(), 1);
    assert!(lines[0].contains("has never run in a recorded run"));
    assert!(lines[0].contains(&format!("Branch ran: {FILE}:")));
    assert!(
        probe::quote(&probe_of(true)).contains("newly visible: `rates-postcode-prompt` (visible)")
    );
    // Once the coder ran it and said so, the arm reads as run.
    let line = b[0].line;
    let notes =
        format!("{RAN_LINE} {FILE}:{line} when true: playwright test against staging, 1 passed");
    let ran = assess(&files, &[probe_of(true)], &[], &own(), &notes);
    assert_eq!(ran.arms.iter().find(|a| a.when).unwrap().state, "ran");
    assert!(ran.blocking().is_empty());
}

#[test]
fn a_reformat_is_never_written_and_formatting_goes_back() {
    let g = LiveGuard::new(vec![], own(), vec![]);
    // The unit test the second run touched: the fix dropped an
    // assertion, and a call the fix didn't need was re-wrapped.
    let old = "    expect((iframe as HTMLIFrameElement).title).toBe(\"Shipping rates\");\n    expect(iframe).toHaveAttribute(\"loading\", \"eager\");\n  });\n  it(\"has no compare link\", () => {\n    expect(\n      screen.queryByText(\"Compare carriers\")\n    ).toBeNull();\n  });\n";
    let new = "    expect((iframe as HTMLIFrameElement).title).toBe(\"Shipping rates\");\n  });\n  it(\"has no compare link\", () => {\n    expect(screen.queryByText(\"Compare carriers\")).toBeNull();\n  });\n";
    let Shaped::Write(kept, n) = g.shape(
        "apps/storefront/src/components/checkout/shipping-frame.test.tsx",
        None,
        old,
        new,
    ) else {
        panic!("the fix's lines are written");
    };
    assert_eq!(n, 1);
    assert!(!kept.contains("\"eager\""));
    assert!(kept.contains("    expect(\n      screen.queryByText("));
    // An end-to-end file the fix doesn't change is never re-wrapped.
    let e2e_old = "await expect(\n  page.getByRole(\"heading\")\n).toBeVisible();\n";
    let e2e_new = "await expect(page.getByRole('heading')).toBeVisible();\n";
    assert!(matches!(
        g.shape("e2e/checkout/shipping.spec.ts", Some(e2e_old), e2e_old, e2e_new),
        Shaped::Refused(m) if m.contains("only reformats")
    ));
    // A file only reformatted on the branch goes back after the build.
    let facts = assess(
        &[(
            "e2e/checkout/shipping.spec.ts".to_string(),
            Some(e2e_old.to_string()),
            e2e_new.to_string(),
        )],
        &[],
        &[],
        &own(),
        "",
    );
    assert_eq!(facts.reformatted, vec!["e2e/checkout/shipping.spec.ts"]);
    assert!(facts.blocking()[0].contains("restore_file"));
}

#[test]
fn every_write_path_and_the_check_after_the_build_use_the_guard() {
    let implement = include_str!("../implement.rs");
    assert_eq!(implement.matches(".live_write(").count(), 3);
    assert!(implement.contains("live.saw_probe(input, &out)"));
    assert!(implement.contains("commit_probe(&record)"));
    let habits = include_str!("../habits_check.rs");
    assert!(habits.contains("live_guard::facts_for("));
    assert!(habits.contains("f.live.blocking()"));
    assert!(habits.contains("f.live.section()"));
    let review = include_str!("../review_pr.rs");
    assert!(review.contains("probe_gaps("));
}
