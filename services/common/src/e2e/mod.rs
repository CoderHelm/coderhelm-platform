//! E2E test intelligence: reading test reports from CI, telling flaky tests
//! from broken ones, and keeping what was learned.
//!
//! - [`parse`] reads Playwright JSON, JUnit XML and Cucumber JSON reports,
//!   keeping every attempt.
//! - [`signature`] groups failures by what went wrong.
//! - [`detect`] decides healthy, flaky, broken or fixed; pure and tested.
//! - [`coverage`] maps code to the areas tests cover.
//! - [`suggest`] turns changes into tests worth adding, one per page or
//!   journey, ranked by risk.
//! - [`store`] keeps runs, tests, failure groups and recommendations.
//! - [`quarantine`] decides how a test leaves quarantine: by proving itself,
//!   by a fix, or by a pull request that removes it.
//!
//! Fixing a failing or flaky test from a ticket or pull request:
//!
//! - [`report_source`] is where a team keeps each repository's reports.
//! - [`failure`] reads the real error and the page state at the failure.
//! - [`flake`] counts passes and failures across the reports kept.
//! - [`fix_evidence`] holds a fix to the evidence: reproduced first, one
//!   class from a closed set that decides where the fix goes, banned fixes
//!   read from the diff, a repeat count sized by the failure rate, one run
//!   per failure, a watch after merge, and quarantine with terms.
//! - [`fix_guard`] refuses waits without evidence and helpers that walk
//!   every row.
//! - [`test_package`] checks test code in its own package and repeats the
//!   affected spec.
//! - [`check_gate`] keeps the pull request a draft until the checks that
//!   test it are green on its head.
//! - [`workflow_gate`] tells why a check was skipped on the head: a draft,
//!   a missing label, or a reason the workflow doesn't show.
//! - [`fix_ticket`] reads the ticket and shapes the description.
//! - [`integrity`] refuses fixes that ask less of a test.
//! - [`attribution`] decides whether a failure on CoderHelm's own pull
//!   request comes from the change, from the page and the code it runs.
//! - [`bug_rules`] tells a bug from a flake and holds a bug fix to the app,
//!   with a unit test, keeping only the changes that matter.
//! - [`probe`] records what a page another company serves really has, and
//!   holds end-to-end selectors to it.
//! - [`branches`] finds test branches on a page's state and which of them a
//!   recorded run, or the page as it is now, would run.
//! - [`shots`] finds the screenshots a report carries for the tests that
//!   show a change, for the Before and After table of CoderHelm's own pull
//!   request.

pub mod attribution;
pub mod branches;
pub mod bug_rules;
pub mod check_gate;
pub mod ci_setup;
pub mod coverage;
pub mod detect;
pub mod failure;
pub mod failure_read;
pub mod fix_evidence;
pub mod fix_guard;
pub mod fix_ticket;
pub mod flake;
pub mod integrity;
pub mod messages;
pub mod model;
pub mod owners;
pub mod parse;
pub mod probe;
pub mod proof_routes;
pub mod quarantine;
pub mod report_source;
pub mod shots;
pub mod signature;
pub mod stats;
pub mod store;
pub mod suggest;
pub mod test_owner;
pub mod test_package;
pub mod triage;
pub mod workflow_gate;
