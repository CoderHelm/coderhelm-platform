//! What a repo memory records about itself, kept in its tags so the worker
//! (which writes memories and recalls them) and the gateway (which shows and
//! edits them) read the same thing: where it came from, whether a person pinned
//! it, and what it is about. Usage is counted separately (see [`usage_sk`]),
//! because a recall shouldn't rewrite the memory store.

/// A pinned memory reaches the agents on every ticket, not only when relevant.
pub const PINNED: &str = "pinned";

/// How alike two learnings are (cosine of their embeddings) when they are
/// about the same thing: the memory engine's own bar for a correction to
/// replace what it corrects.
pub const SAME_SUBJECT: f32 = 0.5;

/// How close to the task a newer learning must be, as a share of the older
/// one's closeness, to go ahead of it. Likeness alone can't tell an update
/// from another fact in the same area, so without this a newer learning about
/// refund amounts went ahead of the one on refund emails the task asked for.
pub const NEARLY_AS_CLOSE: f32 = 0.85;

/// Cosine similarity of two embeddings; 0 when they can't be compared.
pub fn similarity(a: &[f32], b: &[f32]) -> f32 {
    if a.len() != b.len() {
        return 0.0;
    }
    let dot: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
    let norm = |v: &[f32]| v.iter().map(|x| x * x).sum::<f32>().sqrt();
    let d = norm(a) * norm(b);
    if d > 0.0 {
        dot / d
    } else {
        0.0
    }
}

/// The order recalled learnings are given in, as positions in `chosen`
/// (created at, embedding; most relevant first), for a task's embedding.
///
/// Which learnings are given is decided by relevance alone: with the
/// engine's freshness bonus, any learning stored lately went ahead of an old
/// one that answers the task, and could take its place. Age decides one
/// thing only: of two about the same subject ([`SAME_SUBJECT`]) that answer
/// the task about as well ([`NEARLY_AS_CLOSE`]) the newer goes first, because
/// it may say what the older one no longer does.
/// (Where the engine knows a learning was replaced, it isn't recalled.)
pub fn newer_first(task: &[f32], chosen: &[(u64, &[f32])]) -> Vec<usize> {
    let mut out: Vec<usize> = Vec::with_capacity(chosen.len());
    for (i, (at, v)) in chosen.iter().enumerate() {
        let before = out.iter().position(|&o| {
            let (older, ov) = chosen[o];
            older < *at
                && similarity(ov, v) >= SAME_SUBJECT
                && similarity(v, task) >= NEARLY_AS_CLOSE * similarity(ov, task)
        });
        match before {
            Some(p) => out.insert(p, i),
            None => out.push(i),
        }
    }
    out
}

const RUN: &str = "run:";
const TICKET: &str = "ticket:";
const TITLE: &str = "title:";
const BY: &str = "by:";
const SOURCE: &str = "source:";
const EDITED_BY: &str = "edited-by:";
/// The agent whose outcome taught a memory, when it wasn't the coding agent's
/// own ticket (`feedback`: a fix a person asked for on a pull request).
const LEARNED_BY: &str = "learned-by:";

/// The topics a memory can be about, as tag, label for people, and the order
/// they are shown in.
pub const TOPICS: &[(&str, &str)] = &[
    ("code-style", "Code style"),
    ("architecture", "How the code is built"),
    ("procedure", "How things are done here"),
    ("anti-pattern", "Things to avoid"),
    ("correction", "Corrections"),
    ("learned", "Other things it learned"),
];

/// Where a memory came from.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct Origin {
    /// `run` (learned while doing a ticket) or `person` (someone added it).
    pub source: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub run_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub ticket_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub title: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub added_by: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub edited_by: String,
    /// The agent that learned it, when not the coding agent (see
    /// [`learned_by_tag`]).
    #[serde(skip_serializing_if = "String::is_empty")]
    pub learned_by: String,
}

/// Everything the tags say, plus the ones that mean nothing here.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct Meta {
    pub topic: String,
    pub pinned: bool,
    pub origin: Origin,
}

fn clean(v: &str, max: usize) -> String {
    let one_line: String = v.split_whitespace().collect::<Vec<_>>().join(" ");
    crate::truncate_str(&one_line, max).to_string()
}

/// Tags for a memory learned while doing a ticket.
pub fn run_tags(topic: &str, run_id: &str, ticket_id: &str, title: &str) -> Vec<String> {
    let mut t = vec![topic_tag(topic).to_string(), format!("{SOURCE}run")];
    if !run_id.is_empty() {
        t.push(format!("{RUN}{run_id}"));
    }
    if !ticket_id.is_empty() {
        t.push(format!("{TICKET}{}", clean(ticket_id, 60)));
    }
    if !title.is_empty() {
        t.push(format!("{TITLE}{}", clean(title, 120)));
    }
    t
}

/// Tags for a memory a person added.
pub fn person_tags(topic: &str, by: &str, pinned: bool) -> Vec<String> {
    let mut t = vec![
        topic_tag(topic).to_string(),
        format!("{SOURCE}person"),
        format!("{BY}{}", clean(by, 120)),
    ];
    if pinned {
        t.push(PINNED.to_string());
    }
    t
}

/// A known topic tag, or `learned`.
pub fn topic_tag(topic: &str) -> &'static str {
    TOPICS
        .iter()
        .find(|(t, _)| *t == topic)
        .map(|(t, _)| *t)
        .unwrap_or("learned")
}

pub fn topic_label(topic: &str) -> &'static str {
    TOPICS
        .iter()
        .find(|(t, _)| *t == topic)
        .map(|(_, l)| *l)
        .unwrap_or("Other things it learned")
}

/// Reads what the tags say. Memories written before provenance existed come
/// back as learned from a run with no details, which is what they were.
pub fn parse(tags: &[String]) -> Meta {
    let mut m = Meta {
        topic: "learned".into(),
        origin: Origin {
            source: "run".into(),
            ..Default::default()
        },
        ..Default::default()
    };
    for t in tags {
        if t == PINNED {
            m.pinned = true;
        } else if let Some(v) = t.strip_prefix(RUN) {
            m.origin.run_id = v.into();
        } else if let Some(v) = t.strip_prefix(TICKET) {
            m.origin.ticket_id = v.into();
        } else if let Some(v) = t.strip_prefix(TITLE) {
            m.origin.title = v.into();
        } else if let Some(v) = t.strip_prefix(BY) {
            m.origin.added_by = v.into();
        } else if let Some(v) = t.strip_prefix(EDITED_BY) {
            m.origin.edited_by = v.into();
        } else if let Some(v) = t.strip_prefix(LEARNED_BY) {
            m.origin.learned_by = v.into();
        } else if let Some(v) = t.strip_prefix(SOURCE) {
            m.origin.source = v.into();
        } else if TOPICS.iter().any(|(k, _)| k == t) {
            m.topic = t.clone();
        }
    }
    m
}

/// The tags after a person changes a memory: topic and pin replaced, who edited
/// it recorded, where it came from kept.
pub fn retag(
    tags: &[String],
    topic: Option<&str>,
    pinned: Option<bool>,
    edited_by: &str,
) -> Vec<String> {
    let current = parse(tags);
    let mut out: Vec<String> = tags
        .iter()
        .filter(|t| {
            *t != PINNED
                && !t.starts_with(EDITED_BY)
                && !(topic.is_some() && TOPICS.iter().any(|(k, _)| k == *t))
        })
        .cloned()
        .collect();
    if let Some(t) = topic {
        out.insert(0, topic_tag(t).to_string());
    }
    if pinned.unwrap_or(current.pinned) {
        out.push(PINNED.into());
    }
    if !edited_by.is_empty() {
        out.push(format!("{EDITED_BY}{}", clean(edited_by, 120)));
    }
    out
}

/// Where a memory's use is counted: one item per memory, in the settings
/// table under the team.
pub fn usage_sk(owner: &str, name: &str, memory_id: &str) -> String {
    format!("MEMUSE#{owner}/{name}#{memory_id}")
}

pub fn usage_prefix(owner: &str, name: &str) -> String {
    format!("MEMUSE#{owner}/{name}#")
}

/// The tag saying which agent learned a memory (see [`Origin::learned_by`]).
pub fn learned_by_tag(agent: &str) -> String {
    format!("{LEARNED_BY}{agent}")
}

/// The agents that read a repository's memories, as id and name, in the
/// order the dashboard lists them. Each one counts what it read under
/// [`agent_use_sk`].
pub const AGENTS: &[(&str, &str)] = &[
    ("reviewer", "Reviewer"),
    ("planner", "Planner"),
    ("coder", "Coding agent"),
    ("feedback", "Feedback agent"),
    ("stop_judge", "Stop judge"),
];

/// Where one agent's reads of a repository's memories are counted for a
/// day: one item per agent and day in the settings table under the team,
/// with `reads` (times it read them) and `memories` (memories handed over).
/// The per-memory count ([`usage_sk`]) says which memories are used; this
/// says which agents use them.
pub fn agent_use_sk(owner: &str, name: &str, agent: &str, day: &str) -> String {
    format!("MEMAGENT#{owner}/{name}#{agent}#{day}")
}

pub fn agent_use_prefix(owner: &str, name: &str) -> String {
    format!("MEMAGENT#{owner}/{name}#")
}

/// One agent's read of a repository's memories on one day (`reads` is a
/// DynamoDB reserved word, named through `#reads`).
const AGENT_USE_UPDATE: &str = "ADD #reads :one, memories :n SET last_at = :now, #ttl = :ttl";

/// Days the per-agent counts are kept.
const AGENT_USE_DAYS: i64 = 45;

/// Counts that `agent` was handed the memories `ids` for `run_ref`: each
/// memory's use ([`usage_sk`], what the memory list shows) and the agent's
/// reads for the day ([`agent_use_sk`]). The worker counts its own agents'
/// reads here; the gateway counts a local run's when its brief is
/// delivered to the machine, never before. Best effort: a failed count
/// never fails the work.
#[allow(clippy::too_many_arguments)]
pub async fn record_use(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    agent: &str,
    team_id: &str,
    owner: &str,
    name: &str,
    run_ref: &str,
    title: &str,
    ids: &[String],
) {
    use aws_sdk_dynamodb::types::AttributeValue;
    if ids.is_empty() {
        return;
    }
    let now = chrono::Utc::now();
    let at = now.to_rfc3339();
    for id in ids {
        let res = dynamo
            .update_item()
            .table_name(table)
            .key("pk", AttributeValue::S(team_id.to_string()))
            .key("sk", AttributeValue::S(usage_sk(owner, name, id)))
            .update_expression(
                "ADD uses :one SET last_used_at = :now, last_run_id = :run, last_title = :title, last_agent = :agent",
            )
            .expression_attribute_values(":one", AttributeValue::N("1".into()))
            .expression_attribute_values(":now", AttributeValue::S(at.clone()))
            .expression_attribute_values(":run", AttributeValue::S(run_ref.to_string()))
            .expression_attribute_values(
                ":title",
                AttributeValue::S(crate::truncate_str(title, 120).to_string()),
            )
            .expression_attribute_values(":agent", AttributeValue::S(agent.to_string()))
            .send()
            .await;
        if let Err(e) = res {
            tracing::warn!(
                run_ref,
                error_kind = %crate::aws_error::kind(&e),
                error = %crate::aws_error::detail(&e),
                "Could not count a memory's use"
            );
        }
    }
    let day = now.format("%Y-%m-%d").to_string();
    let ttl = (now + chrono::Duration::days(AGENT_USE_DAYS)).timestamp();
    let res = dynamo
        .update_item()
        .table_name(table)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key(
            "sk",
            AttributeValue::S(agent_use_sk(owner, name, agent, &day)),
        )
        .update_expression(AGENT_USE_UPDATE)
        .expression_attribute_names("#reads", "reads")
        .expression_attribute_names("#ttl", "ttl")
        .expression_attribute_values(":one", AttributeValue::N("1".into()))
        .expression_attribute_values(":n", AttributeValue::N(ids.len().to_string()))
        .expression_attribute_values(":now", AttributeValue::S(at))
        .expression_attribute_values(":ttl", AttributeValue::N(ttl.to_string()))
        .send()
        .await;
    if let Err(e) = res {
        tracing::warn!(
            run_ref,
            error_kind = %crate::aws_error::kind(&e),
            error = %crate::aws_error::detail(&e),
            "Could not count the agent's memory reads"
        );
    }
}

/// One agent's reads in a window: how often it read the memories and how
/// many it was handed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct AgentUse {
    pub reads: u64,
    pub memories: u64,
}

/// Sums the per-day items (`(sort key, reads, memories)`) of the agents
/// under `prefix` for the days from `since` (a `YYYY-MM-DD` date) on.
pub fn agent_uses_since(
    prefix: &str,
    items: &[(String, u64, u64)],
    since: &str,
) -> std::collections::HashMap<String, AgentUse> {
    let mut out: std::collections::HashMap<String, AgentUse> = Default::default();
    for (sk, reads, memories) in items {
        let Some(rest) = sk.strip_prefix(prefix) else {
            continue;
        };
        let Some((agent, day)) = rest.rsplit_once('#') else {
            continue;
        };
        if day < since {
            continue;
        }
        let u = out.entry(agent.to_string()).or_default();
        u.reads += reads;
        u.memories += memories;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_newer_learning_goes_first_only_on_the_same_subject() {
        let (a, near_a, b) = ([1.0, 0.0], [0.8, 0.6], [0.0, 1.0]);
        let task = [0.9, 0.3];
        // Unrelated and stored today: it stays behind the relevant old one.
        assert_eq!(newer_first(&task, &[(1, &a), (9, &b)]), [0, 1]);
        // About the same thing: the newer one first, the older still given.
        assert_eq!(newer_first(&task, &[(1, &a), (9, &near_a)]), [1, 0]);
        // The same area, but another fact: the task is about the older one.
        assert_eq!(newer_first(&a, &[(1, &a), (9, &near_a)]), [0, 1]);
        // Already newest first: nothing moves.
        assert_eq!(newer_first(&task, &[(9, &a), (1, &near_a)]), [0, 1]);
        // It takes the older one's place, not one further up.
        let c = [0.0, 0.0, 1.0];
        let (a3, n3, b3) = ([1.0, 0.0, 0.0], [0.9, 0.1, 0.0], [0.0, 1.0, 0.0]);
        assert_eq!(
            newer_first(&a3, &[(5, &c), (1, &a3), (2, &b3), (9, &n3)]),
            [0, 3, 1, 2]
        );
        assert_eq!(similarity(&a, &[1.0]), 0.0);
        assert_eq!(similarity(&[0.0, 0.0], &a), 0.0);
    }

    #[test]
    fn the_agent_read_count_names_no_reserved_word_bare() {
        // Written as "ADD reads ...", DynamoDB refused it on every run.
        assert!(crate::dynamo_names::bare_reserved(AGENT_USE_UPDATE).is_empty());
        assert!(AGENT_USE_UPDATE.contains("#reads"));
        let src = include_str!("memory_meta.rs");
        assert!(src.contains(".expression_attribute_names(\"#reads\", \"reads\")"));
    }

    #[test]
    fn a_run_memory_says_where_it_came_from() {
        let tags = run_tags("code-style", "01RUN", "PROJ-12", "Fix   the\nlogin  page");
        let m = parse(&tags);
        assert_eq!(
            m,
            Meta {
                topic: "code-style".into(),
                pinned: false,
                origin: Origin {
                    source: "run".into(),
                    run_id: "01RUN".into(),
                    ticket_id: "PROJ-12".into(),
                    title: "Fix the login page".into(),
                    ..Default::default()
                },
            }
        );
    }

    #[test]
    fn a_person_can_add_pin_and_edit() {
        let tags = person_tags("procedure", "a@example.com", true);
        let m = parse(&tags);
        assert!(m.pinned);
        assert_eq!(m.origin.source, "person");
        assert_eq!(m.origin.added_by, "a@example.com");
        let unpinned = retag(&tags, Some("anti-pattern"), Some(false), "b@example.com");
        let m = parse(&unpinned);
        assert!(!m.pinned);
        assert_eq!(m.topic, "anti-pattern");
        assert_eq!(m.origin.added_by, "a@example.com");
        assert_eq!(m.origin.edited_by, "b@example.com");
        // only one topic and one editor survive repeated edits
        let again = retag(&unpinned, Some("procedure"), None, "c@example.com");
        assert_eq!(
            again
                .iter()
                .filter(|t| TOPICS.iter().any(|(k, _)| k == *t))
                .count(),
            1
        );
        assert_eq!(again.iter().filter(|t| t.starts_with(EDITED_BY)).count(), 1);
    }

    #[test]
    fn a_memory_says_which_agent_learned_it() {
        let mut tags = run_tags("procedure", "01RUN", "", "Fix CI");
        tags.push(learned_by_tag("feedback"));
        let m = parse(&tags);
        assert_eq!(m.origin.learned_by, "feedback");
        assert_eq!(m.origin.source, "run");
        assert!(parse(&run_tags("procedure", "", "", ""))
            .origin
            .learned_by
            .is_empty());
    }

    #[test]
    fn agent_reads_are_summed_per_agent_inside_the_window() {
        let p = agent_use_prefix("acme", "web");
        let items = vec![
            (agent_use_sk("acme", "web", "reviewer", "2026-11-10"), 3, 9),
            (agent_use_sk("acme", "web", "reviewer", "2026-11-12"), 1, 2),
            // Before the window.
            (
                agent_use_sk("acme", "web", "reviewer", "2026-10-01"),
                50,
                50,
            ),
            (
                agent_use_sk("acme", "web", "stop_judge", "2026-11-11"),
                2,
                4,
            ),
            // Another repository whose name starts the same way.
            (
                agent_use_sk("acme", "web-admin", "coder", "2026-11-11"),
                7,
                7,
            ),
        ];
        let u = agent_uses_since(&p, &items, "2026-10-13");
        assert_eq!(
            u["reviewer"],
            AgentUse {
                reads: 4,
                memories: 11
            }
        );
        assert_eq!(
            u["stop_judge"],
            AgentUse {
                reads: 2,
                memories: 4
            }
        );
        assert!(!u.contains_key("coder"), "{u:?}");
        assert_eq!(u.len(), 2);
        // Every agent the dashboard lists has a name.
        assert!(AGENTS.iter().any(|(id, _)| *id == "stop_judge"));
    }

    #[test]
    fn old_memories_read_as_learned_from_a_run() {
        let m = parse(&["anti-pattern".into(), "repo:acme/web".into()]);
        assert_eq!(m.topic, "anti-pattern");
        assert_eq!(m.origin.source, "run");
        assert!(m.origin.run_id.is_empty());
        assert_eq!(topic_tag("nonsense"), "learned");
        assert_eq!(topic_label("procedure"), "How things are done here");
    }
}
