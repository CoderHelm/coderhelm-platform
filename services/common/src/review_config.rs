//! One repository's reviewer settings, stored at
//! `pk = team, sk = REVIEW_CONFIG#REPO#<owner>/<name>`.
//!
//! [`view`] is what the settings page reads (defaults filled in) and
//! [`build`] is the item a save writes, every value sanitized on the way in.
//! The reviewer route and Setup both use them, so a value Setup writes goes
//! through exactly the checks the page's save does.
//!
//! Each save records which values someone chose (`chosen`, with who and
//! when) and marks the item with [`DEFAULTS_VERSION`]. A value nobody chose
//! follows CoderHelm's current default ([`FOLLOWS_DEFAULT`]), so a default
//! that changes reaches every repo where nobody picked otherwise. Items saved
//! before choices were recorded wrote every field, chosen or not: there a
//! value counts as chosen only when it differs from the default of its time.
//!
//! The item also holds the reminder webhooks and the release notes email
//! secret. [`build`] carries the secret over from the item before the save;
//! the webhooks are written by the caller (`notify::store::save_attrs`).

use std::collections::{BTreeMap, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::after_deploy;

pub type Item = HashMap<String, AttributeValue>;

/// The item's sort key.
pub fn sk(repo: &str) -> String {
    format!("REVIEW_CONFIG#REPO#{repo}")
}

pub const DEFAULT_LABEL: &str = "ch-review";

/// What starts a review of a person's pull request in this repo (`trigger`).
/// The label always works as a manual ask, whichever is set; CoderHelm's own
/// pull requests follow the label its PR maker adds, so they are never
/// reviewed twice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Trigger {
    /// Only pull requests carrying the review label (the default, so a repo
    /// set up before this setting existed reviews exactly what it did).
    #[default]
    Label,
    /// Every pull request people (and their bots) open: opened, reopened,
    /// marked ready for review, or pushed to.
    EveryPr,
}

impl Trigger {
    /// The stored value; anything unknown is [`Trigger::Label`].
    pub fn parse(v: &str) -> Self {
        match v.trim() {
            "every_pr" => Trigger::EveryPr,
            _ => Trigger::Label,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Trigger::Label => "label",
            Trigger::EveryPr => "every_pr",
        }
    }

    /// The repo's setting as stored in its config item.
    pub fn of(item: &Item) -> Self {
        Trigger::parse(&item_str(item, "trigger", ""))
    }
}

/// Pure: whether a `pull_request` event asks for a review of a pull request.
///
/// - `labeled`: only the review label being added (a manual ask, in either
///   mode); `label_added` says whether the added label is the review label.
/// - `opened` / `reopened` / `ready_for_review` / `synchronize`: the pull
///   request carries the review label, or the repo reviews every pull request
///   and this one is not CoderHelm's own.
///
/// Drafts, the same-head claim, the budget and the stale-commit checks come
/// after this, the same for every trigger.
pub fn asks_review(
    trigger: Trigger,
    action: &str,
    label_added: bool,
    carries_label: bool,
    own_pr: bool,
) -> bool {
    match action {
        "labeled" => label_added,
        "synchronize" | "opened" | "reopened" | "ready_for_review" => {
            carries_label || (trigger == Trigger::EveryPr && !own_pr)
        }
        _ => false,
    }
}
/// Longest review instructions a save accepts.
pub const MAX_INSTRUCTIONS: usize = 20_000;

/// Why a save was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reject {
    /// The instructions are longer than [`MAX_INSTRUCTIONS`].
    TooLarge,
    /// The save would let auto-merge merge people's pull requests that no
    /// person approved, and nobody said yes to exactly that
    /// ([`MERGE_UNREVIEWED_YES`]).
    UnreviewedMerges,
    /// A value is not one the setting takes; the text says which.
    Bad(&'static str),
}

impl std::fmt::Display for Reject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Reject::TooLarge => write!(
                f,
                "The review instructions are longer than {MAX_INSTRUCTIONS} characters."
            ),
            Reject::UnreviewedMerges => write!(
                f,
                "With auto-merge on and a person's approval off, people's pull requests merge \
                 without anyone's review. Make this change in the reviewer settings, which ask \
                 you to confirm."
            ),
            Reject::Bad(why) => write!(f, "{why}"),
        }
    }
}

/// The extra yes of a save that turns a person's approval off while
/// auto-merge is on (or the other way round). Never stored: each such change
/// is asked again.
pub const MERGE_UNREVIEWED_YES: &str = "confirm_merge_without_approval";

/// Whether these settings merge people's pull requests no person approved.
pub fn merges_unreviewed(view: &Value) -> bool {
    view["auto_merge"].as_bool().unwrap_or(false)
        && !view["require_human_approval"].as_bool().unwrap_or(true)
}

fn item_bool(item: &Item, k: &str, d: bool) -> bool {
    item.get(k)
        .and_then(|v| v.as_bool().ok())
        .copied()
        .unwrap_or(d)
}

fn item_str(item: &Item, k: &str, d: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_else(|| d.to_string())
}

fn item_num(item: &Item, k: &str, d: u64) -> u64 {
    item.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(d)
}

/// The settings as the page shows them, defaults applied so the form is
/// always whole and safe. Secrets are never in it: the email webhook secret
/// shows only whether it is set, the reminder webhooks only a hint.
fn view_raw(item: &Item) -> Value {
    let log_groups: Vec<String> = item
        .get("health_log_groups")
        .and_then(|v| v.as_l().ok())
        .map(|l| l.iter().filter_map(|v| v.as_s().ok().cloned()).collect())
        .unwrap_or_default();
    json!({
        "enabled": item_bool(item, "enabled", false),
        "label": item_str(item, "label", DEFAULT_LABEL),
        "trigger": Trigger::of(item).as_str(),
        "killed": item_bool(item, "killed", false),
        "instructions": item_str(item, "instructions", ""),
        "auto_merge": item_bool(item, "auto_merge", now_default("auto_merge")),
        "merge_method": item_str(item, "merge_method", "squash"),
        "require_human_approval": item_bool(item, "require_human_approval", true),
        "retarget_stacked": item_bool(item, "retarget_stacked", now_default("retarget_stacked")),
        "auto_tag": item_bool(item, "auto_tag", false),
        "tag_mode": item_str(item, "tag_mode", "semver"),
        "tag_prefix": item_str(item, "tag_prefix", "v"),
        "tag_batch_minutes": item_num(item, "tag_batch_minutes", 15),
        "health_check": item_bool(item, "health_check", false),
        // Watching a merged change after it deploys (`crate::after_deploy`).
        "after_deploy": after_deploy::Who::parse(&item_str(item, "after_deploy", "")).as_str(),
        "after_deploy_hours": after_deploy::hours(item_num(item, "after_deploy_hours", 0)),
        "after_deploy_auto_fix": item_bool(item, "after_deploy_auto_fix", false),
        "verify_tests": item_bool(item, "verify_tests", false),
        "require_tests": item_bool(item, "require_tests", false),
        "auto_labels": item_bool(item, "auto_labels", false),
        "auto_label_allow": item_str(item, "auto_label_allow", ""),
        "auto_label_requires": item_str(item, "auto_label_requires", ""),
        "auto_label_guide": item_str(item, "auto_label_guide", ""),
        "release_notes": item_bool(item, "release_notes", false),
        "release_notes_branch": item_str(item, "release_notes_branch", ""),
        "release_notes_confluence_space": item_str(item, "release_notes_confluence_space", ""),
        "release_notes_confluence_parent_id": item_str(item, "release_notes_confluence_parent_id", ""),
        "release_notes_confluence_container": item_str(item, "release_notes_confluence_container", "Changelog"),
        "release_notes_email_webhook_url": item_str(item, "release_notes_email_webhook_url", ""),
        // Never returned; the dashboard only learns whether one is set.
        "release_notes_email_webhook_secret_set": !item_str(item, "release_notes_email_webhook_secret", "").is_empty(),
        "release_notes_guide": item_str(item, "release_notes_guide", ""),
        "release_notes_instructions": item_str(item, "release_notes_instructions", ""),
        "deploy_label": item_str(item, "deploy_label", ""),
        "deploy_workflows": item_str(item, "deploy_workflows", ""),
        "health_log_groups": log_groups,
        "reminders_enabled": item_bool(item, "reminders_enabled", now_default("reminders_enabled")),
        // Where reminders and release notes failures post. Shown only as a
        // hint: a webhook posts as the team.
        "webhooks": crate::notify::store::view(item),
        "reminder_cooldown_hours": item_num(item, "reminder_cooldown_hours", 4),
    })
}

/// The item's defaults version once choices are recorded per value.
pub const DEFAULTS_VERSION: u64 = 2;

/// Settings whose value follows CoderHelm's current default until someone
/// chooses one: (field, the default before choices were recorded, now).
///
/// - `auto_merge`: CoderHelm merges once a person approved, every check is
///   green and the repo's own rules are met. Its own pull requests never
///   merge without a person's approval (`worker::passes::await_merge`).
/// - `reminders_enabled`: reminders post only to a chat channel connected
///   for the repo; with none, nothing is sent.
/// - `retarget_stacked`: when a person's pull request merges, the open pull
///   requests stacked on its branch move to its base instead of being left
///   on a merged branch.
pub const FOLLOWS_DEFAULT: &[(&str, bool, bool)] = &[
    ("auto_merge", false, true),
    ("reminders_enabled", false, true),
    ("retarget_stacked", false, true),
];

fn now_default(field: &str) -> bool {
    FOLLOWS_DEFAULT
        .iter()
        .find(|(f, _, _)| *f == field)
        .is_some_and(|(_, _, now)| *now)
}

/// Fields that are not a setting someone picks: the kill switch (its own
/// control), the derived ones, and the stored webhooks.
const NOT_TRACKED: &[&str] = &[
    "killed",
    "webhooks",
    "release_notes_email_webhook_secret_set",
    "chosen",
];

/// How a value came to be chosen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum How {
    /// A person saved it on the settings page.
    Person,
    /// A Setup run wrote it (its own record says whether a person picked it).
    Setup,
    /// Saved before choices were recorded, different from the default of
    /// that time: someone set it, and nobody recorded who.
    Earlier,
}

/// One chosen value: who and when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Chosen {
    #[serde(default)]
    pub by: String,
    #[serde(default)]
    pub at: String,
    pub how: How,
}

/// Who a save is from.
#[derive(Debug, Clone, Copy)]
pub struct Who<'a> {
    pub by: &'a str,
    pub how: How,
    /// The one value this save is for (a Setup write): recorded as chosen
    /// even when it equals what was there.
    pub field: Option<&'a str>,
}

fn recorded(item: &Item) -> bool {
    item.get("defaults")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .is_some_and(|n| n >= DEFAULTS_VERSION)
}

/// The defaults of the time before choices were recorded.
fn legacy_defaults() -> Value {
    let mut d = view_raw(&Item::new());
    for (f, before, _) in FOLLOWS_DEFAULT {
        d[*f] = json!(before);
    }
    d
}

/// The values someone chose in this item, by field.
pub fn choices(item: &Item) -> BTreeMap<String, Chosen> {
    if recorded(item) {
        return item
            .get("chosen")
            .and_then(|v| v.as_s().ok())
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_default();
    }
    // Saved whole before choices were recorded: a field counts only when it
    // differs from the default of its time.
    let raw = view_raw(item);
    let before = legacy_defaults();
    let at = item_str(item, "updated_at", "");
    let mut out = BTreeMap::new();
    if let Some(o) = raw.as_object() {
        for (k, v) in o {
            if NOT_TRACKED.contains(&k.as_str()) || !item.contains_key(k) {
                continue;
            }
            if *v != before[k] {
                out.insert(
                    k.clone(),
                    Chosen {
                        by: String::new(),
                        at: at.clone(),
                        how: How::Earlier,
                    },
                );
            }
        }
    }
    out
}

/// The settings as the page shows them, defaults applied so the form is
/// always whole and safe. Secrets are never in it: the email webhook secret
/// shows only whether it is set, the reminder webhooks only a hint. A value
/// nobody chose reads CoderHelm's current default; `chosen` says who chose
/// the others, and when.
pub fn view(item: &Item) -> Value {
    let mut v = view_raw(item);
    let ch = choices(item);
    for (f, _, now) in FOLLOWS_DEFAULT {
        if !ch.contains_key(*f) {
            v[*f] = json!(now);
        }
    }
    v["chosen"] = json!(ch);
    v
}

/// Records, in a freshly built `item`, which values the save chose: each
/// value that differs from what the page showed before (`prior`'s view) is
/// chosen by `who` now; an earlier choice of an unchanged value is kept.
fn record_choices(item: &mut Item, prior: Option<&Item>, who: Who<'_>, now: &str) {
    let empty = Item::new();
    let before = view(prior.unwrap_or(&empty));
    let mut ch = prior.map(choices).unwrap_or_default();
    let after = view_raw(item);
    if let Some(o) = after.as_object() {
        for (k, v) in o {
            if NOT_TRACKED.contains(&k.as_str()) {
                continue;
            }
            if *v != before[k] || who.field == Some(k.as_str()) {
                ch.insert(
                    k.clone(),
                    Chosen {
                        by: who.by.to_string(),
                        at: now.to_string(),
                        how: who.how,
                    },
                );
            }
        }
    }
    item.insert(
        "defaults".to_string(),
        AttributeValue::N(DEFAULTS_VERSION.to_string()),
    );
    item.insert(
        "chosen".to_string(),
        AttributeValue::S(serde_json::to_string(&ch).unwrap_or_else(|_| "{}".into())),
    );
}

/// Takes `field` back to "nobody chose it" (an undo of a value that was
/// never set): its stored value and its choice both go.
pub fn forget(item: &mut Item, field: &str) {
    item.remove(field);
    if recorded(item) {
        let mut ch = choices(item);
        ch.remove(field);
        item.insert(
            "chosen".to_string(),
            AttributeValue::S(serde_json::to_string(&ch).unwrap_or_else(|_| "{}".into())),
        );
    }
}

/// Whether CoderHelm merges approved pull requests in this repo by itself
/// (`auto_merge`, chosen or the current default).
pub fn auto_merge(item: Option<&Item>) -> bool {
    let empty = Item::new();
    view(item.unwrap_or(&empty))["auto_merge"]
        .as_bool()
        .unwrap_or(false)
}

/// Whether review reminders are on (`reminders_enabled`, chosen or the
/// current default). They post only where a channel is connected.
pub fn reminders_on(item: Option<&Item>) -> bool {
    let empty = Item::new();
    view(item.unwrap_or(&empty))["reminders_enabled"]
        .as_bool()
        .unwrap_or(false)
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// The item a save writes for `repo`, from the request `body` and the item
/// stored before it (`prior`), without the reminder webhooks (the caller adds
/// those). Every value is cut to its range or allowed values; a field left
/// out takes its default, as the page always sends the whole form.
pub fn build(
    team_id: &str,
    repo: &str,
    body: &Value,
    prior: Option<&Item>,
    now: &str,
    who: Who<'_>,
) -> Result<Item, Reject> {
    let instructions = body["instructions"].as_str().unwrap_or("");
    if instructions.len() > MAX_INSTRUCTIONS {
        return Err(Reject::TooLarge);
    }
    let after = serde_json::json!({
        "auto_merge": body["auto_merge"].as_bool().unwrap_or(now_default("auto_merge")),
        "require_human_approval": body["require_human_approval"].as_bool().unwrap_or(true),
    });
    if merges_unreviewed(&after)
        && !prior.is_some_and(|p| merges_unreviewed(&view(p)))
        && body[MERGE_UNREVIEWED_YES].as_bool() != Some(true)
    {
        return Err(Reject::UnreviewedMerges);
    }
    let label = {
        let l = body["label"].as_str().unwrap_or(DEFAULT_LABEL).trim();
        if l.is_empty() || l.len() > 100 {
            DEFAULT_LABEL.to_string()
        } else {
            l.to_string()
        }
    };
    let merge_method = match body["merge_method"].as_str().unwrap_or("squash") {
        m @ ("squash" | "merge" | "rebase") => m,
        _ => "squash",
    };
    let tag_mode = match body["tag_mode"].as_str().unwrap_or("semver") {
        m @ ("semver" | "date") => m,
        _ => "semver",
    };
    let tag_prefix = {
        let t = body["tag_prefix"].as_str().unwrap_or("v");
        if t.len() > 50 {
            "v"
        } else {
            t
        }
    };
    let bounded = |k: &str, max: usize| -> String {
        body[k]
            .as_str()
            .unwrap_or("")
            .trim()
            .chars()
            .take(max)
            .collect()
    };
    // Comma-separated labels added once a pull request is cleared to merge
    // (each triggers the repo's own CI); entries are trimmed worker-side.
    let deploy_label = bounded("deploy_label", 200);
    // Workflows that deploy though their names and jobs don't say where
    // (`file.yml=production`, comma separated): read by deploy stats.
    let deploy_workflows: String = body["deploy_workflows"]
        .as_str()
        .unwrap_or("")
        .trim()
        .chars()
        .filter(|c| !c.is_control())
        .take(500)
        .collect();
    // Reviewer-picked CI labels: free text, bounded. The worker parses and
    // enforces them; nothing outside `auto_label_allow` is ever added.
    let auto_label_allow = bounded("auto_label_allow", 1_000);
    let auto_label_requires = bounded("auto_label_requires", 2_000);
    let auto_label_guide = bounded("auto_label_guide", 5_000);
    // Release notes. The email webhook must be https (the worker posts to
    // it); the Confluence parent is a numeric page id.
    let rn_email = bounded("release_notes_email_webhook_url", 1_000);
    if !rn_email.is_empty() && !rn_email.starts_with("https://") {
        return Err(Reject::Bad(
            "The release notes email webhook must be https.",
        ));
    }
    let rn_parent = bounded("release_notes_confluence_parent_id", 30);
    if !rn_parent.chars().all(|c| c.is_ascii_digit()) {
        return Err(Reject::Bad("The Confluence parent page id is a number."));
    }
    let reminder_cooldown_hours = body["reminder_cooldown_hours"]
        .as_u64()
        .unwrap_or(4)
        .clamp(1, 168);
    // 0 tags every merge at once; otherwise merges within the window share
    // one tag. Capped at 6 hours so a merge can't wait days to deploy.
    let tag_batch_minutes = body["tag_batch_minutes"].as_u64().unwrap_or(15).min(360);
    let log_groups: Vec<AttributeValue> = body["health_log_groups"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str())
                .take(20)
                .map(s)
                .collect()
        })
        .unwrap_or_default();
    let flag = |k: &str, d: bool| AttributeValue::Bool(body[k].as_bool().unwrap_or(d));

    let mut item: Item = HashMap::new();
    let mut put = |k: &str, v: AttributeValue| {
        item.insert(k.to_string(), v);
    };
    put("pk", s(team_id));
    put("sk", s(&sk(repo)));
    put("enabled", flag("enabled", false));
    put("label", s(&label));
    put(
        "trigger",
        s(Trigger::parse(body["trigger"].as_str().unwrap_or("")).as_str()),
    );
    put("killed", flag("killed", false));
    put("instructions", s(instructions));
    put("auto_merge", flag("auto_merge", now_default("auto_merge")));
    put("merge_method", s(merge_method));
    put(
        "require_human_approval",
        flag("require_human_approval", true),
    );
    put(
        "retarget_stacked",
        flag("retarget_stacked", now_default("retarget_stacked")),
    );
    put("auto_tag", flag("auto_tag", false));
    put("tag_mode", s(tag_mode));
    put("tag_prefix", s(tag_prefix));
    put(
        "tag_batch_minutes",
        AttributeValue::N(tag_batch_minutes.to_string()),
    );
    put("health_check", flag("health_check", false));
    // A form that doesn't name these (a page from before them) keeps what
    // was saved.
    let kept = prior.map(view).unwrap_or(Value::Null);
    let now_or_kept = |k: &str| match &body[k] {
        Value::Null => kept[k].clone(),
        v => v.clone(),
    };
    put(
        "after_deploy",
        s(after_deploy::Who::parse(now_or_kept("after_deploy").as_str().unwrap_or("")).as_str()),
    );
    put(
        "after_deploy_hours",
        AttributeValue::N(
            after_deploy::hours(now_or_kept("after_deploy_hours").as_u64().unwrap_or(0))
                .to_string(),
        ),
    );
    put(
        "after_deploy_auto_fix",
        AttributeValue::Bool(
            now_or_kept("after_deploy_auto_fix")
                .as_bool()
                .unwrap_or(false),
        ),
    );
    put("verify_tests", flag("verify_tests", false));
    put("deploy_label", s(&deploy_label));
    put("deploy_workflows", s(&deploy_workflows));
    put("require_tests", flag("require_tests", false));
    put("auto_labels", flag("auto_labels", false));
    put("auto_label_allow", s(&auto_label_allow));
    put("auto_label_requires", s(&auto_label_requires));
    put("auto_label_guide", s(&auto_label_guide));
    put("release_notes", flag("release_notes", false));
    put(
        "release_notes_branch",
        s(&bounded("release_notes_branch", 200)),
    );
    put(
        "release_notes_confluence_space",
        s(&bounded("release_notes_confluence_space", 100)),
    );
    put("release_notes_confluence_parent_id", s(&rn_parent));
    put(
        "release_notes_confluence_container",
        s(&bounded("release_notes_confluence_container", 200)),
    );
    put("release_notes_email_webhook_url", s(&rn_email));
    put(
        "release_notes_guide",
        s(&bounded("release_notes_guide", 300)),
    );
    put(
        "release_notes_instructions",
        s(&bounded("release_notes_instructions", 5_000)),
    );
    put(
        "reminders_enabled",
        flag("reminders_enabled", now_default("reminders_enabled")),
    );
    put(
        "reminder_cooldown_hours",
        AttributeValue::N(reminder_cooldown_hours.to_string()),
    );
    put("updated_at", s(now));
    put("health_log_groups", AttributeValue::L(log_groups));

    // The email webhook secret is write-only: set only when the body carries
    // a new one, cleared on `release_notes_email_webhook_secret_clear`, and
    // otherwise kept (GET never returns it, so the page can't send it back).
    let prior_secret = prior
        .map(|it| item_str(it, "release_notes_email_webhook_secret", ""))
        .unwrap_or_default();
    let new_secret = bounded("release_notes_email_webhook_secret", 500);
    let secret = if body["release_notes_email_webhook_secret_clear"].as_bool() == Some(true) {
        String::new()
    } else if !new_secret.is_empty() {
        new_secret
    } else {
        prior_secret
    };
    item.insert("release_notes_email_webhook_secret".to_string(), s(&secret));
    // The code graph is its own feature with its own switch
    // (`crate::code_graph`); the old `graph_enabled` is carried as it was.
    if let Some(v) = prior.and_then(|it| it.get("graph_enabled")) {
        item.insert("graph_enabled".to_string(), v.clone());
    }
    record_choices(&mut item, prior, who, now);
    Ok(item)
}

#[cfg(test)]
mod tests {
    use super::*;

    const W: Who<'static> = Who {
        by: "dana@fernway.test",
        how: How::Person,
        field: None,
    };

    #[test]
    fn a_saved_form_reads_back_the_same() {
        let body = json!({
            "enabled": true, "label": "review-me", "trigger": "every_pr", "instructions": "Look at SQL.",
            "auto_merge": true, "merge_method": "rebase", "require_human_approval": false,
            "retarget_stacked": true,
            "tag_mode": "date", "tag_prefix": "rel-", "tag_batch_minutes": 30,
            "reminders_enabled": true, "reminder_cooldown_hours": 12,
            "health_log_groups": ["/aws/lambda/x"],
            "after_deploy": "every", "after_deploy_hours": 72, "after_deploy_auto_fix": true,
            MERGE_UNREVIEWED_YES: true,
        });
        let item = build("T", "o/r", &body, None, "now", W).unwrap();
        let v = view(&item);
        for k in [
            "enabled",
            "label",
            "trigger",
            "instructions",
            "auto_merge",
            "merge_method",
            "require_human_approval",
            "retarget_stacked",
            "tag_mode",
            "tag_prefix",
            "tag_batch_minutes",
            "reminders_enabled",
            "reminder_cooldown_hours",
            "health_log_groups",
            "after_deploy",
            "after_deploy_hours",
            "after_deploy_auto_fix",
        ] {
            assert_eq!(v[k], body[k], "{k}");
        }
        // A page from before these settings doesn't undo them.
        let mut older = v.clone();
        for k in [
            "after_deploy",
            "after_deploy_hours",
            "after_deploy_auto_fix",
        ] {
            older.as_object_mut().unwrap().remove(k);
        }
        let kept = build("T", "o/r", &older, Some(&item), "now", W).unwrap();
        assert_eq!(kept, item);
        // A save of the page's own view changes nothing.
        let again = build("T", "o/r", &v, Some(&item), "now", W).unwrap();
        assert_eq!(again, item);
    }

    #[test]
    fn values_are_cut_to_what_the_setting_takes() {
        let item = build(
            "T",
            "o/r",
            &json!({"label": " ", "merge_method": "yolo", "tag_batch_minutes": 9999,
                     "reminder_cooldown_hours": 0}),
            None,
            "now",
            W,
        )
        .unwrap();
        let v = view(&item);
        assert_eq!(v["label"], DEFAULT_LABEL);
        assert_eq!(v["trigger"], "label");
        assert_eq!(v["merge_method"], "squash");
        assert_eq!(v["tag_batch_minutes"], 360);
        assert_eq!(v["reminder_cooldown_hours"], 1);
        let long = "x".repeat(MAX_INSTRUCTIONS + 1);
        assert_eq!(
            build("T", "o/r", &json!({ "instructions": long }), None, "now", W),
            Err(Reject::TooLarge)
        );
        assert!(matches!(
            build(
                "T",
                "o/r",
                &json!({"release_notes_email_webhook_url": "http://x"}),
                None,
                "now",
                W
            ),
            Err(Reject::Bad(_))
        ));
    }

    #[test]
    fn the_secret_is_kept_unless_replaced_or_cleared() {
        let mut prior = Item::new();
        prior.insert("release_notes_email_webhook_secret".into(), s("shh"));
        prior.insert("graph_enabled".into(), AttributeValue::Bool(false));
        let kept = build("T", "o/r", &json!({}), Some(&prior), "now", W).unwrap();
        assert_eq!(kept["release_notes_email_webhook_secret"], s("shh"));
        assert_eq!(kept["graph_enabled"], AttributeValue::Bool(false));
        assert_eq!(view(&kept)["release_notes_email_webhook_secret_set"], true);
        let cleared = build(
            "T",
            "o/r",
            &json!({"release_notes_email_webhook_secret_clear": true}),
            Some(&prior),
            "now",
            W,
        )
        .unwrap();
        assert_eq!(cleared["release_notes_email_webhook_secret"], s(""));
    }

    #[test]
    fn the_trigger_defaults_to_the_label_and_reads_back() {
        // A config saved before the setting existed reviews by label.
        assert_eq!(view(&Item::new())["trigger"], "label");
        assert_eq!(Trigger::of(&Item::new()), Trigger::Label);
        for (sent, kept) in [
            ("every_pr", "every_pr"),
            ("label", "label"),
            ("always", "label"),
            ("", "label"),
        ] {
            let item = build("T", "o/r", &json!({ "trigger": sent }), None, "now", W).unwrap();
            assert_eq!(view(&item)["trigger"], kept, "{sent}");
            assert_eq!(Trigger::of(&item).as_str(), kept);
        }
        let item = build("T", "o/r", &json!({}), None, "now", W).unwrap();
        assert_eq!(view(&item)["trigger"], "label");
    }

    #[test]
    fn every_pr_reviews_peoples_pull_requests_without_the_label() {
        use Trigger::*;
        for action in ["opened", "reopened", "ready_for_review", "synchronize"] {
            // By label: only a labelled pull request.
            assert!(!asks_review(Label, action, false, false, false), "{action}");
            assert!(asks_review(Label, action, false, true, false), "{action}");
            // Every pull request: a person's or a bot's, labelled or not.
            assert!(
                asks_review(EveryPr, action, false, false, false),
                "{action}"
            );
            assert!(asks_review(EveryPr, action, false, true, false), "{action}");
            // CoderHelm's own follows its label, in either mode.
            assert!(
                !asks_review(EveryPr, action, false, false, true),
                "{action}"
            );
            assert!(asks_review(EveryPr, action, false, true, true), "{action}");
        }
        // The label stays a manual ask; another label added asks nothing.
        for t in [Label, EveryPr] {
            assert!(asks_review(t, "labeled", true, true, false));
            assert!(!asks_review(t, "labeled", false, false, false));
            for other in ["edited", "closed", "unlabeled", "converted_to_draft"] {
                assert!(!asks_review(t, other, false, true, false), "{other}");
            }
        }
    }

    /// An item saved whole before choices were recorded, as the page wrote
    /// it: every field, chosen or not.
    fn legacy(over: &[(&str, AttributeValue)]) -> Item {
        let mut it = Item::new();
        for (k, v) in [
            ("enabled", AttributeValue::Bool(true)),
            ("auto_merge", AttributeValue::Bool(false)),
            ("require_human_approval", AttributeValue::Bool(true)),
            ("reminders_enabled", AttributeValue::Bool(false)),
            ("retarget_stacked", AttributeValue::Bool(false)),
            ("verify_tests", AttributeValue::Bool(false)),
            ("label", s(DEFAULT_LABEL)),
            ("updated_at", s("2026-12-10T17:37:09Z")),
        ] {
            it.insert(k.into(), v);
        }
        for (k, v) in over {
            it.insert((*k).into(), v.clone());
        }
        it
    }

    #[test]
    fn untouched_values_follow_the_new_defaults_and_choices_are_kept() {
        // Saved whole before: an old default is not a choice, so auto-merge,
        // reminders and stacked retargeting read on; nothing counts as chosen
        // but the reviewer switch, which differs from its old default.
        let old = legacy(&[]);
        let v = view(&old);
        assert_eq!(v["auto_merge"], true);
        assert_eq!(v["reminders_enabled"], true);
        assert_eq!(v["retarget_stacked"], true);
        assert_eq!(v["require_human_approval"], true);
        let ch = choices(&old);
        assert_eq!(ch.keys().collect::<Vec<_>>(), vec!["enabled"]);
        assert_eq!(ch["enabled"].how, How::Earlier);
        assert_eq!(ch["enabled"].at, "2026-12-10T17:37:09Z");
        assert!(auto_merge(Some(&old)));
        assert!(auto_merge(None));
        // A value that differs from the old default was set by someone: kept.
        let on = legacy(&[("reminders_enabled", AttributeValue::Bool(true))]);
        assert!(choices(&on).contains_key("reminders_enabled"));

        // A person turns auto-merge off: kept, with who and when, and only
        // that value (and none the form merely carried) counts as chosen.
        let mut body = view(&old);
        body["auto_merge"] = json!(false);
        let saved = build("T", "o/r", &body, Some(&old), "2026-12-21T10:00:00Z", W).unwrap();
        let v = view(&saved);
        assert_eq!(v["auto_merge"], false);
        assert_eq!(v["reminders_enabled"], true);
        let ch = choices(&saved);
        assert_eq!(ch["auto_merge"].by, "dana@fernway.test");
        assert_eq!(ch["auto_merge"].how, How::Person);
        assert_eq!(ch["auto_merge"].at, "2026-12-21T10:00:00Z");
        assert!(!ch.contains_key("reminders_enabled"));
        assert!(!ch.contains_key("require_human_approval"));
        assert_eq!(ch["enabled"].how, How::Earlier);
        assert!(!auto_merge(Some(&saved)));

        // Saving the page again as it reads changes no choice.
        let again = build(
            "T",
            "o/r",
            &view(&saved),
            Some(&saved),
            "2026-12-22T10:00:00Z",
            W,
        )
        .unwrap();
        assert_eq!(choices(&again), choices(&saved));
    }

    #[test]
    fn a_setup_write_is_recorded_as_setup() {
        let who = Who {
            by: "automatic",
            how: How::Setup,
            field: None,
        };
        let mut body = view(&Item::new());
        body["verify_tests"] = json!(true);
        let item = build("T", "o/r", &body, None, "now", who).unwrap();
        let ch = choices(&item);
        assert_eq!(ch["verify_tests"].how, How::Setup);
        assert_eq!(ch.len(), 1);
        assert_eq!(view(&item)["auto_merge"], true);
    }
}

#[cfg(test)]
mod unreviewed_merges {
    use super::*;
    use serde_json::json;

    fn save(prior: Option<&Item>, body: Value) -> Result<Item, Reject> {
        build(
            "TEAM#acme",
            "acme/web",
            &body,
            prior,
            "2030-01-01T00:00:00Z",
            Who {
                by: "dana@acme.dev",
                how: How::Person,
                field: None,
            },
        )
    }

    #[test]
    fn merging_without_a_person_takes_its_own_yes() {
        let off = json!({"auto_merge": true, "require_human_approval": false});
        assert!(matches!(
            save(None, off.clone()),
            Err(Reject::UnreviewedMerges)
        ));
        // From either side: auto-merge turned on where the approval is off.
        let apart = save(
            None,
            json!({"auto_merge": false, "require_human_approval": false}),
        );
        let apart = apart.unwrap();
        assert!(matches!(
            save(Some(&apart), off.clone()),
            Err(Reject::UnreviewedMerges)
        ));
        let mut yes = off.clone();
        yes[MERGE_UNREVIEWED_YES] = json!(true);
        let on = save(Some(&apart), yes).unwrap();
        assert!(!on.contains_key(MERGE_UNREVIEWED_YES));
        // Said once: other settings of the repo save without asking again.
        assert!(save(Some(&on), off.clone()).is_ok());
        // Turned back on, then off: asked again.
        let back = save(Some(&on), json!({"auto_merge": true})).unwrap();
        assert!(matches!(
            save(Some(&back), off),
            Err(Reject::UnreviewedMerges)
        ));
    }
}
