//! co. A ticket asked two things of the storefront's help page, which
//! shows a chat widget in a frame: drop the link that opens the chat in a
//! new window, and let the page header scroll away so the widget fills the
//! screen. The build removed the link and gave the frame a full-screen
//! class (`className="fill-screen"`). CoderHelm's own review asked to take
//! the class out; the review round did. The check before the pull request
//! then listed the class as planned work not done, and a planned-work round
//! put it back. The review asked again, and the next review round took it
//! out again: build, take out, build, take out, and the pull request ended
//! up saying it only removed the link while the ticket's second criterion
//! was gone. Other branches had a review round and a planned-work round
//! undoing each other the same way (log lines added and removed again on a
//! flaky-test fix; a handler moved and moved back).
//!
//! Guarantee: planned work a review commit on the pull request took out is
//! not built again (`round_agree::taken_out`, `round_agree::sort`); the run
//! says which commit took it out. When an acceptance criterion of the
//! ticket asks for it, the ticket wins: it is built, and the item carries
//! the criterion so the reply to the review says why it stays. Plain Jira
//! criteria (a bare "Acceptance Criteria" line, one per line) are read
//! (`stop_judge::acceptance`).

use crate::passes::proof::Finding;
use crate::passes::round_agree::{self, answers_review};
use crate::passes::stop_judge::acceptance;

const EMBED: &str = "apps/storefront/src/components/help/chat-frame.tsx";

/// The build's change to the frame, up to the review commit's parent.
const BUILD: &str = "@@ -10,20 +10,16 @@\n-  newWindowLabel: string;\n }\n /**\n- * Chat widget frame. The widget sets its own height.\n+ * Chat widget frame. The frame takes the whole screen: the\n+ * `fill-screen` class wins over the height the widget writes,\n+ * and the header above the frame scrolls away.\n */\n-export function ChatFrame({ src, title, newWindowLabel }: Props) {\n+export function ChatFrame({ src, title }: Props) {\n   return (\n-      <a href={src} target=\"_blank\">{newWindowLabel}</a>\n       <iframe\n         src={src}\n+        className=\"fill-screen\"\n         title={title}\n";

/// The review round: the class and its comment go, the link stays gone.
const REVIEW: &str = "@@ -13,8 +13,7 @@\n- * Chat widget frame. The frame takes the whole screen: the\n- * `fill-screen` class wins over the height the widget writes,\n- * and the header above the frame scrolls away.\n+ * Chat widget frame. The widget sets its own height.\n         src={src}\n-        className=\"fill-screen\"\n         title={title}\n";

const TICKET: &str = "Acceptance Criteria\nRemove the \"Open chat in a new window\" text and link\nLet the help header scroll away so the chat widget fills the screen\nexample page: https://www.example.com/help";

const ITEM: &str = "`apps/storefront/src/components/help/chat-frame.tsx` drops the link but never adds `className=\"fill-screen\"` to the iframe and never rewrites the doc comment, so the widget never fills the screen and the header never scrolls away.";

fn taken() -> Vec<round_agree::TakenOut> {
    round_agree::taken_out(
        &[(EMBED.into(), BUILD.into())],
        &[(EMBED.into(), REVIEW.into())],
        "a1b2c3d4e5f",
    )
}

#[test]
fn the_review_commit_is_known_and_what_it_took_out_is_read() {
    assert!(answers_review("ABC-1: Address the review"));
    assert!(answers_review("Address the review comments\n\nbody"));
    assert!(!answers_review(
        "ABC-1: Finish the planned work still not done"
    ));
    let t = taken();
    assert_eq!(t.len(), 1);
    assert_eq!(t[0].path, EMBED);
    assert!(t[0].lines.iter().any(|l| l.contains("fill-screen")));
    // A trim of a line or two is no take-out.
    let trim = "@@ -1,2 +1,1 @@\n-        className=\"fill-screen\"\n";
    assert!(round_agree::taken_out(
        &[(EMBED.into(), BUILD.into())],
        &[(EMBED.into(), trim.into())],
        "x"
    )
    .is_empty());
}

#[test]
fn the_plain_jira_criteria_are_read() {
    let c = acceptance(TICKET);
    assert_eq!(c.len(), 3, "{c:?}");
    assert!(c[1].contains("header scroll away"));
}

/// The ticket asks for the full-screen widget: the item is built, with the
/// criterion, never dropped.
#[test]
fn a_criterion_keeps_what_the_review_took_out() {
    let sorted = round_agree::sort(&[ITEM.to_string()], &taken(), &acceptance(TICKET));
    assert!(sorted.skipped.is_empty(), "{sorted:?}");
    assert_eq!(sorted.build.len(), 1);
    assert!(sorted.build[0].contains("a1b2c3d"), "{}", sorted.build[0]);
    assert!(
        sorted.build[0].contains("header scroll away"),
        "{}",
        sorted.build[0]
    );
}

/// No criterion asks for it: the planned-work round doesn't build it again,
/// and the check's findings drop it with the commit that took it out.
#[test]
fn without_a_criterion_the_review_take_out_stands() {
    let ticket = "Remove the new-window link from the help page.";
    let sorted = round_agree::sort(&[ITEM.to_string()], &taken(), &acceptance(ticket));
    assert!(sorted.build.is_empty(), "{sorted:?}");
    assert_eq!(sorted.skipped.len(), 1);
    assert!(round_agree::skipped_note(&sorted.skipped).contains("a1b2c3d"));
    let other = Finding {
        point: "external_fact".into(),
        detail: "The live help page wasn't read.".into(),
        ..Default::default()
    };
    let planned = Finding {
        point: "planned_work".into(),
        detail: ITEM.into(),
        ..Default::default()
    };
    let (kept, skipped) =
        round_agree::sort_findings(vec![other.clone(), planned], &taken(), &acceptance(ticket));
    assert_eq!(kept, vec![other]);
    assert_eq!(skipped.len(), 1);
}

/// Planned work the review never touched is built as before, and with no
/// review commit nothing changes.
#[test]
fn work_no_review_took_out_is_built() {
    let other = "`apps/storefront/src/components/help/chat-frame.test.tsx` does not assert the iframe has a title.";
    let sorted = round_agree::sort(&[other.to_string()], &taken(), &[]);
    assert_eq!(sorted.build, vec![other.to_string()]);
    let sorted = round_agree::sort(&[ITEM.to_string()], &[], &[]);
    assert_eq!(sorted.build, vec![ITEM.to_string()]);
}
