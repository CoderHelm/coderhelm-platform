//! Which pull requests a team's runs worked on, and which ones a machine's
//! work was carried to.
//!
//! The second is in the settings table under the team, as
//! `LOCAL_WROTE_PR#<owner/name#12>`: the marks ([`super::wrote`]) of work that
//! another run put on that pull request.

use std::collections::HashMap;

use aws_sdk_dynamodb::error::DisplayErrorContext;
use aws_sdk_dynamodb::types::AttributeValue;

use super::store::{set_parts, RunRecord, Tables};
use crate::run_prs::{branch_key, pr_key};

type Item = HashMap<String, AttributeValue>;
type Mark = (&'static str, AttributeValue);

const PULL: &str = "LOCAL_WROTE_PR#";

/// The fields [`keys_of`] reads, and the run's id.
const NAMES: [&str; 11] = [
    "run_id",
    "team_repo",
    "pr_number",
    "pr_url",
    "branch",
    "branches",
    "pr_urls",
    crate::run_prs::FIELD,
    crate::run_prs::KEYS_FIELD,
    crate::run_prs::BRANCH_KEYS_FIELD,
    "repo",
];

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn text(i: &Item, k: &str) -> String {
    let v = i.get(k).and_then(|v| v.as_s().ok());
    v.cloned().unwrap_or_default()
}

fn err<E: std::error::Error>(e: E) -> String {
    DisplayErrorContext(e).to_string()
}

/// The team's runs ([`Tables::every_run`]): each one's id, with the pull
/// requests and branches it names.
#[derive(Default)]
pub struct EveryRun(Vec<(String, Vec<String>)>);

/// Every pull request and branch the run's record names.
fn keys_of(run: &Item) -> Vec<String> {
    let mut keys = Vec::new();
    for p in crate::run_prs::from_item(run) {
        keys.push(pr_key(&p.repo, p.pr_number));
        if !p.branch.is_empty() {
            keys.push(branch_key(&p.repo, &p.branch));
        }
    }
    let lists = [
        crate::run_prs::KEYS_FIELD,
        crate::run_prs::BRANCH_KEYS_FIELD,
    ];
    for field in lists {
        let list = run.get(field).and_then(|v| v.as_l().ok());
        let list = list.into_iter().flatten();
        keys.extend(list.filter_map(|v| v.as_s().ok().cloned()));
    }
    // `<team>#<owner>/<name>`.
    let team_repo = text(run, "team_repo");
    let repo = team_repo.rsplit_once('#').map_or("", |(_, repo)| repo);
    let number = run.get("pr_number").and_then(|v| v.as_n().ok());
    if let Some(n) = number.and_then(|n| n.parse().ok()) {
        keys.push(pr_key(repo, n));
    }
    let branch = text(run, "branch");
    if !branch.is_empty() {
        keys.push(branch_key(repo, &branch));
    }
    keys.sort();
    keys.dedup();
    keys
}

impl Tables {
    /// Writes `marks` for pull request `number` of `repo`: another run's work
    /// goes on it.
    pub async fn mark_wrote_on(
        &self,
        team: &str,
        (repo, number): (&str, u64),
        marks: &[Mark],
    ) -> Result<(), String> {
        if marks.is_empty() {
            return Ok(());
        }
        let (expr, names, values) = set_parts(marks);
        let mut q = self
            .dynamo
            .update_item()
            .table_name(&self.settings)
            .key("pk", s(team))
            .key("sk", s(&format!("{PULL}{}", pr_key(repo, number))))
            .update_expression(expr);
        for (k, v) in names {
            q = q.expression_attribute_names(k, v);
        }
        for (k, v) in values {
            q = q.expression_attribute_values(k, v);
        }
        q.send().await.map(|_| ()).map_err(err)
    }

    /// Those marks, as a run's record that has nothing else.
    pub async fn wrote_on(
        &self,
        team: &str,
        (repo, number): (&str, u64),
    ) -> Result<Option<RunRecord>, String> {
        let sk = format!("{PULL}{}", pr_key(repo, number));
        let item = self.setting(team, &sk).await?;
        Ok(item.as_ref().map(RunRecord::from_item))
    }

    /// Whose work the run has: what its record says, and what other runs put
    /// on its pull requests. `None` when there is no such run.
    pub async fn wrote_in(&self, team: &str, run: &str) -> Result<Option<Vec<RunRecord>>, String> {
        let q = self.dynamo.get_item().table_name(&self.runs);
        let q = q.key("team_id", s(team)).key("run_id", s(run));
        let read = q.consistent_read(true).send().await.map_err(err)?;
        let Some(item) = read.item else {
            return Ok(None);
        };
        let mut all = vec![RunRecord::from_item(&item)];
        for key in keys_of(&item) {
            let brought = self.setting(team, &format!("{PULL}{key}")).await?;
            all.extend(brought.as_ref().map(RunRecord::from_item));
        }
        Ok(Some(all))
    }

    async fn setting(&self, team: &str, sk: &str) -> Result<Option<Item>, String> {
        let q = self.dynamo.get_item().table_name(&self.settings);
        let q = q.key("pk", s(team)).key("sk", s(sk)).consistent_read(true);
        Ok(q.send().await.map_err(err)?.item)
    }

    /// The team's runs, whatever became of them. All of them as they are now, or
    /// an error, never a part: a run of several repositories is listed under
    /// one of them only.
    pub async fn every_run(&self, team: &str) -> Result<EveryRun, String> {
        let names = (0..NAMES.len()).map(|i| format!("#n{i}"));
        let names = names.collect::<Vec<_>>().join(", ");
        let mut all = EveryRun::default();
        let mut start = None;
        loop {
            let mut q = self
                .dynamo
                .query()
                .table_name(&self.runs)
                .key_condition_expression("team_id = :t")
                .projection_expression(&names)
                .expression_attribute_values(":t", s(team))
                .consistent_read(true)
                .set_exclusive_start_key(start);
            for (i, field) in NAMES.iter().enumerate() {
                q = q.expression_attribute_names(format!("#n{i}"), *field);
            }
            let page = q.send().await.map_err(err)?;
            let runs = page.items().iter();
            all.0.extend(runs.map(|r| (text(r, "run_id"), keys_of(r))));
            start = page.last_evaluated_key().filter(|k| !k.is_empty()).cloned();
            if start.is_none() {
                return Ok(all);
            }
        }
    }

    /// Those of `all` that worked on one of `keys` ([`pr_key`],
    /// [`branch_key`]).
    pub async fn runs_among(
        &self,
        team: &str,
        all: &EveryRun,
        keys: &[String],
    ) -> Result<Vec<RunRecord>, String> {
        let mut runs = Vec::new();
        for (run, on) in &all.0 {
            if on.iter().any(|k| keys.contains(k)) {
                runs.extend(self.run_local(team, run).await?);
            }
        }
        Ok(runs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(fields: &[(&str, AttributeValue)]) -> Item {
        let of = |(k, v): &(&str, AttributeValue)| (k.to_string(), v.clone());
        fields.iter().map(of).collect()
    }

    /// Also a run listed under another of its repositories, and one from
    /// before the keys.
    #[test]
    fn a_run_is_found_by_everything_it_names() {
        let one = run(&[
            ("team_repo", s("TEAM#t1#Fernway/Shop")),
            ("pr_number", AttributeValue::N("4".into())),
            ("branch", s("coderhelm/shop-42")),
        ]);
        let keys = ["fernway/shop#4", "fernway/shop:coderhelm/shop-42"];
        assert_eq!(keys_of(&one), keys);
        let url = s("https://github.com/fernway/mail/pull/7");
        let several = run(&[
            ("team_repo", s("t1#fernway/shop")),
            ("pr_urls", AttributeValue::L(vec![url])),
        ]);
        assert_eq!(keys_of(&several), ["fernway/mail#7"]);
    }
}
