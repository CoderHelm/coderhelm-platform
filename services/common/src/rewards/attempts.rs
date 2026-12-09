//! Two cheap attempts on a risky ticket.
//!
//! On a kind of work where the allocator's own record shows that the lighter
//! model's settled value per dollar is high enough that two attempts on it
//! still pay against one stronger attempt ([`decide`]), a ticket may be
//! tried twice on the lighter model, each attempt on its own branch and
//! half of the earned budget ([`split`]). CI and people's actions pick the
//! winner; the separate Claude judge only breaks a tie between two attempts
//! CI cannot tell apart, and a tie after that goes to the cheaper one
//! ([`choose`]). The loser's pull request is closed with a note
//! ([`loser_note`]).
//!
//! It is off for a team until the evidence supports it, and an admin's off
//! switch ([`AttemptSettings`]) always wins. Nothing here can start work
//! without a budget: no earned budget, no second attempt.

use super::audit;
use super::earned::{self, Stats, MIN_TRIAL};
use aws_sdk_dynamodb::types::AttributeValue as Av;
use std::collections::HashMap;

type Item = HashMap<String, Av>;

/// The settings item's sort key (settings table, pk = team).
pub const SETTINGS_SK: &str = "SETTINGS#TWO_ATTEMPTS";
/// The only kind of work two attempts are considered for.
pub const RISKY_WORK: &str = "complex";
/// The least tokens one attempt may be given; below it the budget is not
/// split and the ticket is tried once.
pub const MIN_ATTEMPT_TOKENS: u64 = 150_000;
/// How sure the record must be that two lighter attempts match one stronger
/// attempt per dollar.
pub const PAYS_PROB: f64 = 0.8;

/// A team's switch: `off` is an admin's word and always wins. There is no
/// "on": whether two attempts run is the allocator's evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AttemptSettings {
    pub off: bool,
}

impl AttemptSettings {
    pub fn from_item(item: Option<&Item>) -> Self {
        Self {
            off: item
                .and_then(|i| i.get("off"))
                .and_then(|v| v.as_bool().ok())
                .copied()
                .unwrap_or(false),
        }
    }
}

pub async fn load(
    db: &aws_sdk_dynamodb::Client,
    settings_table: &str,
    team: &str,
) -> AttemptSettings {
    let item = db
        .get_item()
        .table_name(settings_table)
        .key("pk", Av::S(team.to_string()))
        .key("sk", Av::S(SETTINGS_SK.to_string()))
        .send()
        .await
        .ok()
        .and_then(|o| o.item);
    AttemptSettings::from_item(item.as_ref())
}

pub async fn save(
    db: &aws_sdk_dynamodb::Client,
    settings_table: &str,
    team: &str,
    s: &AttemptSettings,
) -> Result<(), String> {
    db.put_item()
        .table_name(settings_table)
        .item("pk", Av::S(team.to_string()))
        .item("sk", Av::S(SETTINGS_SK.to_string()))
        .item("off", Av::Bool(s.off))
        .send()
        .await
        .map(|_| ())
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())
}

/// What the allocator decided for one ticket.
#[derive(Debug, Clone, PartialEq)]
pub enum Decision {
    /// One attempt, and why not two.
    Single(&'static str),
    /// Two attempts of this many tokens each.
    Two { each_tokens: u64 },
}

/// Splits an earned budget between two attempts: each gets half, and the
/// pair never passes the earned budget or the lowest cap (the team's
/// lifetime and daily limits, the feature's ceiling). `None` without a
/// budget or when half is under [`MIN_ATTEMPT_TOKENS`].
pub fn split(earned_tokens: u64, caps: &earned::Caps) -> Option<u64> {
    let total = earned_tokens.min(caps.lowest().unwrap_or(u64::MAX));
    let each = total / 2;
    (each >= MIN_ATTEMPT_TOKENS).then_some(each)
}

/// Whether two attempts on the lighter model pay per dollar. `lighter` and
/// `stronger` are the allocator's settled records of the lighter-model and
/// stronger-model strategies for this kind of work. Two attempts cost twice
/// one, so the lighter record is held to half its value per dollar and must
/// still beat the stronger one with [`PAYS_PROB`] confidence.
pub fn pays(lighter: &Stats, stronger: &Stats) -> bool {
    if lighter.n < MIN_TRIAL || stronger.n < MIN_TRIAL {
        return false;
    }
    let (Some(l), Some(s)) = (lighter.estimate(), stronger.estimate()) else {
        return false;
    };
    if l.mean <= 0.0 {
        return false;
    }
    let halved = earned::Estimate {
        mean: l.mean / 2.0,
        sd: l.sd / 2.0,
        n: l.n,
    };
    earned::prob_better(&halved, &s) >= PAYS_PROB
}

/// What the allocator decides for a ticket of `work` with an earned budget
/// of `earned_tokens` under `caps`. Off by an admin, any work but risky
/// work, thin evidence, or no budget to split each give one attempt.
pub fn decide(
    settings: &AttemptSettings,
    work: &str,
    lighter: &Stats,
    stronger: &Stats,
    earned_tokens: u64,
    caps: &earned::Caps,
) -> Decision {
    if settings.off {
        return Decision::Single("an admin turned two attempts off");
    }
    if work != RISKY_WORK {
        return Decision::Single("only risky tickets are tried twice");
    }
    if earned_tokens == 0 {
        return Decision::Single("no budget to split");
    }
    if !pays(lighter, stronger) {
        return Decision::Single("the record does not show two attempts paying per dollar");
    }
    match split(earned_tokens, caps) {
        Some(each_tokens) => Decision::Two { each_tokens },
        None => Decision::Single("the budget is too small to split"),
    }
}

/// What CI said about an attempt's pull request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ci {
    Passed,
    Pending,
    Failed,
}

/// One attempt, as the choice sees it.
#[derive(Debug, Clone, PartialEq)]
pub struct Attempt {
    pub pr: u64,
    pub ci: Ci,
    pub cost_usd: f64,
    /// A person merged it, marked it ready or asked for it.
    pub person_chose: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Why {
    Person,
    Ci,
    Judge,
    Cheaper,
}

/// Which attempt becomes the pull request. A person's choice first, then CI
/// (a pass beats anything else, a pending result beats a failure), then the
/// judge's preference only when CI cannot tell them apart, then the cheaper
/// attempt, then the first. The judge never outranks CI or a person.
pub fn choose(a: &Attempt, b: &Attempt, judge: Option<usize>) -> (usize, Why) {
    match (a.person_chose, b.person_chose) {
        (true, false) => return (0, Why::Person),
        (false, true) => return (1, Why::Person),
        _ => {}
    }
    let rank = |c: Ci| match c {
        Ci::Passed => 2,
        Ci::Pending => 1,
        Ci::Failed => 0,
    };
    if rank(a.ci) != rank(b.ci) {
        return (if rank(a.ci) > rank(b.ci) { 0 } else { 1 }, Why::Ci);
    }
    if let Some(j) = judge.filter(|j| *j < 2) {
        return (j, Why::Judge);
    }
    if a.cost_usd != b.cost_usd {
        return (if a.cost_usd < b.cost_usd { 0 } else { 1 }, Why::Cheaper);
    }
    (0, Why::Cheaper)
}

/// The note on the pull request that was not kept.
pub fn loser_note(winner_pr: u64, why: Why) -> String {
    let reason = match why {
        Why::Person => "a person chose the other one",
        Why::Ci => "the other one's checks did better",
        Why::Judge => "a separate Claude model, reading only the two changes, preferred the other one, and their checks could not tell them apart",
        Why::Cheaper => "the two could not be told apart, so the cheaper one was kept",
    };
    format!(
        "CoderHelm tried this ticket twice and kept #{winner_pr}: {reason}. This pull request is closed and its branch is left in place; reopen it if you prefer it."
    )
}

/// The question put to the judge when CI cannot tell two attempts apart:
/// the two changes, blinded and labelled A and B, nothing about how either
/// was made. The answer must quote the lines it rests on.
pub fn pair_prompt(diff_a: &str, diff_b: &str) -> (String, String) {
    let system = "You compare two changes made for the same ticket, in a clean context. You see \
                  only the two changes. Reply with `A` or `B` on the first line for the change \
                  that does the ticket more correctly and with less that is unneeded, then one \
                  to three lines that each start with `EVIDENCE:` followed by a line quoted \
                  exactly from one of the changes. An answer with no quoted line is not used."
        .to_string();
    let user = format!(
        "Change A:\n{}\n\nChange B:\n{}\n\nWhich change is better?",
        crate::truncate_str(&audit::blind(diff_a), 6_000),
        crate::truncate_str(&audit::blind(diff_b), 6_000)
    );
    (system, user)
}

/// The judge's preference, `Some(0)` for A and `Some(1)` for B, only when it
/// quotes lines that were shown.
pub fn parse_pair(reply: &str, shown: &str) -> Option<usize> {
    let first = reply.trim().lines().next()?.trim().to_uppercase();
    let word = first
        .trim_start_matches(|c: char| !c.is_alphanumeric())
        .split(|c: char| !c.is_alphanumeric())
        .next()?
        .to_string();
    let side = match word.as_str() {
        "A" => 0,
        "B" => 1,
        _ => return None,
    };
    // Reuse the verdict reader's evidence check by presenting the side as
    // a yes: the quotes are what is verified.
    audit::parse_judgment(
        &format!(
            "yes\n{}",
            reply.lines().skip(1).collect::<Vec<_>>().join("\n")
        ),
        shown,
    )
    .map(|_| side)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stats(n: usize, value: f64, cost: f64) -> Stats {
        let mut s = Stats::default();
        for i in 0..n {
            // A little spread so the estimate has a standard error.
            let jitter = if i % 2 == 0 { 0.1 } else { -0.1 };
            s.add(value + jitter, cost, false);
        }
        s
    }

    fn caps(life: u64, day: u64, ceil: Option<u64>) -> earned::Caps {
        earned::Caps {
            lifetime_left: Some(life),
            daily_left: Some(day),
            feature_ceiling: ceil,
        }
    }

    #[test]
    fn it_is_off_without_evidence_and_an_admin_off_always_wins() {
        let none = Stats::default();
        let open = caps(4_000_000, 2_000_000, None);
        assert_eq!(
            decide(
                &AttemptSettings::default(),
                "complex",
                &none,
                &none,
                900_000,
                &open
            ),
            Decision::Single("the record does not show two attempts paying per dollar")
        );
        // Strong evidence: the lighter model returns far more per dollar.
        let light = stats(30, 1.0, 1.0);
        let strong = stats(30, 1.0, 12.0);
        match decide(
            &AttemptSettings::default(),
            "complex",
            &light,
            &strong,
            900_000,
            &open,
        ) {
            Decision::Two { each_tokens } => assert_eq!(each_tokens, 450_000),
            other => panic!("{other:?}"),
        }
        // The admin's off wins over any evidence.
        assert_eq!(
            decide(
                &AttemptSettings { off: true },
                "complex",
                &light,
                &strong,
                900_000,
                &open
            ),
            Decision::Single("an admin turned two attempts off")
        );
        // Only risky work.
        assert!(matches!(
            decide(
                &AttemptSettings::default(),
                "small",
                &light,
                &strong,
                900_000,
                &open
            ),
            Decision::Single(_)
        ));
    }

    #[test]
    fn thin_or_even_records_do_not_unlock_it() {
        let few = stats(3, 1.0, 1.0);
        let strong = stats(30, 1.0, 12.0);
        assert!(!pays(&few, &strong));
        // Equal value per dollar: two attempts cost double, so no.
        let same = stats(30, 1.0, 12.0);
        assert!(!pays(&same, &strong));
        // A lighter model that loses value never unlocks it.
        let losing = stats(30, -0.5, 1.0);
        assert!(!pays(&losing, &strong));
    }

    #[test]
    fn two_attempts_never_pass_the_earned_budget_or_any_cap() {
        let open = caps(4_000_000, 2_000_000, None);
        assert_eq!(split(900_000, &open), Some(450_000));
        // Under the lowest cap, the pair stays inside it.
        let tight = caps(4_000_000, 2_000_000, Some(600_000));
        assert_eq!(split(900_000, &tight), Some(300_000));
        for earned_tokens in [0u64, 100_000, 299_999, 300_000, 900_000, 1_800_000] {
            for c in [&open, &tight] {
                if let Some(each) = split(earned_tokens, c) {
                    assert!(each * 2 <= earned_tokens, "{earned_tokens}");
                    assert!(each * 2 <= c.lowest().unwrap_or(u64::MAX));
                }
            }
        }
        // Too small to split.
        assert_eq!(split(200_000, &open), None);
    }

    #[test]
    fn the_dec_7_loop_shape_cannot_start_a_second_attempt_without_a_budget() {
        // A run that spent its budget (nothing earned left, or nothing to
        // split) tries once, however strong the record.
        let light = stats(30, 1.0, 1.0);
        let strong = stats(30, 1.0, 12.0);
        let open = caps(4_000_000, 2_000_000, None);
        assert_eq!(
            decide(
                &AttemptSettings::default(),
                "complex",
                &light,
                &strong,
                0,
                &open
            ),
            Decision::Single("no budget to split")
        );
        let spent = caps(0, 2_000_000, None);
        assert!(matches!(
            decide(
                &AttemptSettings::default(),
                "complex",
                &light,
                &strong,
                900_000,
                &spent
            ),
            Decision::Single(_)
        ));
        // A pair settles once: choosing again for the same pair is the same
        // answer, so a repeated wake never starts another round.
        let a = Attempt {
            pr: 1,
            ci: Ci::Passed,
            cost_usd: 2.0,
            person_chose: false,
        };
        let b = Attempt {
            pr: 2,
            ci: Ci::Failed,
            cost_usd: 1.0,
            person_chose: false,
        };
        assert_eq!(choose(&a, &b, None), choose(&a, &b, None));
    }

    fn att(pr: u64, ci: Ci, cost: f64, person: bool) -> Attempt {
        Attempt {
            pr,
            ci,
            cost_usd: cost,
            person_chose: person,
        }
    }

    #[test]
    fn ci_and_people_outrank_the_judge_and_a_tie_goes_to_the_cheaper() {
        // CI red loses even when the judge prefers it.
        let (w, why) = choose(
            &att(1, Ci::Failed, 1.0, false),
            &att(2, Ci::Passed, 3.0, false),
            Some(0),
        );
        assert_eq!((w, why), (1, Why::Ci));
        // A person's choice outranks CI.
        let (w, why) = choose(
            &att(1, Ci::Failed, 1.0, true),
            &att(2, Ci::Passed, 1.0, false),
            Some(1),
        );
        assert_eq!((w, why), (0, Why::Person));
        // Equal CI: the judge breaks the tie.
        let (w, why) = choose(
            &att(1, Ci::Passed, 1.0, false),
            &att(2, Ci::Passed, 2.0, false),
            Some(1),
        );
        assert_eq!((w, why), (1, Why::Judge));
        // No judge: the cheaper one.
        let (w, why) = choose(
            &att(1, Ci::Passed, 3.0, false),
            &att(2, Ci::Passed, 2.0, false),
            None,
        );
        assert_eq!((w, why), (1, Why::Cheaper));
        // Everything equal: the first.
        assert_eq!(
            choose(
                &att(1, Ci::Pending, 1.0, false),
                &att(2, Ci::Pending, 1.0, false),
                None
            )
            .0,
            0
        );
    }

    #[test]
    fn the_pair_question_is_blind_and_needs_quoted_evidence() {
        let (_, user) = pair_prompt(
            "CoderHelm says it fixed it\n+let a = 1;",
            "Strategy: smallest_change\n+let b = 2;",
        );
        assert!(!user.to_lowercase().contains("coderhelm"));
        assert!(!user.contains("smallest_change"));
        assert!(user.contains("+let a = 1;") && user.contains("+let b = 2;"));
        assert_eq!(parse_pair("B\nEVIDENCE: +let b = 2;", &user), Some(1));
        assert_eq!(parse_pair("A\nEVIDENCE: +let a = 1;", &user), Some(0));
        assert_eq!(parse_pair("A", &user), None);
        assert_eq!(parse_pair("A\nEVIDENCE: a line never shown", &user), None);
        assert_eq!(parse_pair("Neither\nEVIDENCE: +let a = 1;", &user), None);
    }

    #[test]
    fn the_loser_is_closed_with_a_plain_note() {
        for why in [Why::Person, Why::Ci, Why::Judge, Why::Cheaper] {
            let n = loser_note(12, why);
            assert!(n.contains("#12") && n.starts_with("CoderHelm tried this ticket twice"));
            assert!(!n.contains('\u{2192}'));
        }
    }
}
