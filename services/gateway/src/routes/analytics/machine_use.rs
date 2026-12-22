//! Tokens on people's own Claude plans, beside the team's token use.
//!
//! A run that plans or codes on a person's machine uses that person's
//! Claude plan. Those tokens are their own series here and are never added
//! to [`super::token_use`], a cost, a budget or a limit: `cloud_tokens`
//! stands beside them so a page can show the two, not sum them.
//!
//! Everyone sees the team's totals. Whose machine used what is shown to
//! nobody else: a person gets their own part (`mine`).

use std::collections::BTreeMap;

use runner_api::usage::Tokens;
use serde_json::{json, Value};

use super::{day, window_days, RunRow, Window};

fn parts(t: &Tokens) -> Value {
    json!({
        "tokens": t.total_tokens,
        "input_tokens": t.input_tokens,
        "cache_read_tokens": t.cache_read_tokens,
        "output_tokens": t.output_tokens,
    })
}

fn sum<'a>(runs: impl Iterator<Item = &'a RunRow>) -> (usize, Tokens) {
    let mut n = 0;
    let mut t = Tokens::default();
    for r in runs.filter(|r| r.machine.total_tokens > 0) {
        n += 1;
        t.add(&r.machine);
    }
    (n, t)
}

/// The period's tokens on people's Claude plans, by day and by month, for
/// the runs started in it.
pub fn machine_use(
    window: Window,
    prev: Window,
    runs: &[RunRow],
    repo: Option<&str>,
    viewer: &str,
) -> Value {
    let pick = |w: Window| -> Vec<&RunRow> {
        runs.iter()
            .filter(|r| {
                w.contains(&r.created_at)
                    && repo.is_none_or(|want| r.repo.eq_ignore_ascii_case(want))
            })
            .collect()
    };
    let (cur, before) = (pick(window), pick(prev));
    let (count, total) = sum(cur.iter().copied());
    let (_, was) = sum(before.into_iter());
    let (my_runs, mine) = sum(
        cur.iter()
            .copied()
            .filter(|r| !viewer.is_empty() && r.machine_person == viewer),
    );
    let mut by_day: BTreeMap<String, Tokens> = BTreeMap::new();
    // Per month: the machines' tokens, and the cloud's beside them.
    let mut by_month: BTreeMap<String, (Tokens, f64)> = BTreeMap::new();
    for r in &cur {
        let Some(d) = day(&r.created_at) else {
            continue;
        };
        let month = by_month
            .entry(d.chars().take(7).collect())
            .or_default();
        month.0.add(&r.machine);
        month.1 += r.tokens();
        by_day.entry(d).or_default().add(&r.machine);
    }
    let mut out = parts(&total);
    out["runs"] = json!(count);
    out["previous_tokens"] = json!(was.total_tokens);
    out["mine"] = parts(&mine);
    out["mine"]["runs"] = json!(my_runs);
    out["daily"] = json!(window_days(window)
        .into_iter()
        .map(|d| {
            let mut v = parts(&by_day.get(&d).copied().unwrap_or_default());
            v["day"] = json!(d);
            v
        })
        .collect::<Vec<_>>());
    out["monthly"] = json!(by_month
        .into_iter()
        .map(|(m, (t, cloud))| {
            let mut v = parts(&t);
            v["month"] = json!(m);
            v["cloud_tokens"] = json!(cloud.round() as u64);
            v
        })
        .collect::<Vec<_>>());
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Duration, Utc};

    fn run(person: &str, machine: u64, cloud: f64) -> RunRow {
        RunRow {
            run_id: format!("r-{person}-{machine}"),
            created_at: (Utc::now() - Duration::hours(3)).to_rfc3339(),
            repo: "fernway/shop".into(),
            tokens_in: cloud,
            machine: Tokens::new(machine, 0, 0),
            machine_person: person.into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_claude_plans_tokens_are_their_own_series() {
        let (w, p) = Window::last_days(Utc::now(), 30);
        let runs = vec![
            run("USER#ana", 400, 10.0),
            run("USER#ben", 50, 0.0),
            run("", 0, 700.0),
        ];
        let v = machine_use(w, p, &runs, None, "USER#ana");
        assert_eq!(v["tokens"], 450);
        assert_eq!(v["runs"], 2);
        // Their own part only; nobody else is named.
        assert_eq!(v["mine"]["tokens"], 400);
        assert!(!v.to_string().contains("USER#"));
        // The month has the cloud's beside it, not in it.
        let m: u64 = v["monthly"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["tokens"].as_u64().unwrap())
            .sum();
        let c: u64 = v["monthly"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["cloud_tokens"].as_u64().unwrap())
            .sum();
        assert_eq!((m, c), (450, 710));
        // The team's token use reads none of it.
        let t = super::super::token_use::token_use(w, p, &runs, &[], None, &Default::default());
        assert!(!t.to_string().contains("450"));
        assert_eq!(runs.iter().map(RunRow::tokens).sum::<f64>(), 710.0);
    }
}
