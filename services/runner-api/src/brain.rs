//! What a local run knows of CoderHelm's brain, and what it may ask for.
//!
//! **Pushed into the brief** ([`Brain`], on [`crate::run::Brief::brain`]):
//! what is small, stable and always needed. The plan's version, its
//! approach and rationale, the ticket's decisions, the coder's lessons, the
//! likely reviewers' asks, the strategy's addendum, the team's
//! always-apply skills, the App map's impact summary of the plan's files and
//! the repository's recalled memories. Every piece has its own cap
//! ([`Brain::capped`]) and the whole is held to [`BRAIN_MAX`] characters; the
//! runner fences each piece as data in the prompt.
//!
//! **Pulled through the run token** ([`BRAIN_TOOLS`]): what is large,
//! changing or rarely needed. Each tool is scoped to the run, checked
//! against the person's access on every call, answered fenced as data and
//! audited; the costly ones have a budget for each round
//! ([`round_budget`]).

use serde::{Deserialize, Serialize};

/// The most characters the whole [`Brain`] takes in a brief.
pub const BRAIN_MAX: usize = 24_000;
/// The plan's approach (summary, steps, risks).
pub const APPROACH_MAX: usize = 3_000;
/// The planner's reasons: why this way, what it rejected, what would change it.
pub const RATIONALE_MAX: usize = 1_500;
/// Decisions people made on the ticket.
pub const DECISIONS_MAX: usize = 8;
pub const DECISION_CHARS: usize = 600;
/// Lessons from outcomes (`rewards::lessons`).
pub const LESSONS_MAX: usize = 6;
pub const LESSON_CHARS: usize = 400;
/// What the likely reviewers keep asking for.
pub const REVIEWER_ASKS_MAX: usize = 5;
pub const ASK_CHARS: usize = 300;
/// The earned strategy's words (never its numbers).
pub const STRATEGY_MAX: usize = 1_500;
/// Always-apply skills, all together.
pub const SKILLS_MAX: usize = 8_000;
/// The App map's impact summary of the plan's files.
pub const MAP_IMPACT_MAX: usize = 2_000;
/// Recalled memories: at most this many, and this many characters.
pub const MEMORIES_MAX: usize = 8;
pub const MEMORIES_CHARS: usize = 2_500;
pub const MEMORY_CHARS: usize = 500;
/// Other repositories the run may read code in (the `repos` claim).
pub const REPOS_MAX: usize = 10;

/// The tools a run token gets for the brain, named as the spec names them.
pub const BRAIN_TOOLS: &[&str] = &[
    "map_overview",
    "recall",
    "get_plan",
    "get_decisions",
    "list_skills",
    "get_skill",
    "navigator_item",
    "deviate",
    "ask_coderhelm",
    "propose_memory",
];

/// The longest reason `deviate` takes.
pub const DEVIATE_WHY_MAX: usize = 300;
/// The longest question `ask_coderhelm` takes.
pub const ASK_QUESTION_MAX: usize = 2_000;
/// Memories one `recall` returns at most.
pub const RECALL_K: usize = 5;
/// Every answer of a brain tool is cut to this many characters of text.
pub const ANSWER_MAX: usize = 16_000;

/// How many calls of `tool` one round may make, for the tools that cost
/// the team tokens or write something; `None`: only the run's rate limit.
pub fn round_budget(tool: &str) -> Option<u32> {
    match tool {
        // Answered by the server's Chat agent on the team's key.
        "ask_coderhelm" => Some(5),
        // An embedding and a snapshot read each.
        "recall" => Some(10),
        // Proposals: 5 a round (and 20 a person a day, on the server).
        "propose_memory" => Some(5),
        // Deviations are notes for people and the reviewer; a run that
        // writes more than this is not following the plan at all.
        "deviate" => Some(10),
        _ => None,
    }
}

/// One decision people made on the ticket (a question and its answer).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Decision {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub question: String,
    pub answer: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub by: String,
}

/// An always-apply skill's text.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Skill {
    pub name: String,
    pub text: String,
}

/// One recalled memory, as the brief carries it. `id` is the memory's own
/// id: the server counts its use when the brief is delivered.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Memory {
    pub id: String,
    /// `M1`, `M2`...
    pub label: String,
    /// `pinned`, `lesson` (where a fix belonged) or `learned`.
    pub kind: String,
    pub text: String,
}

/// What the brief carries of the brain. Every text in it came from the
/// team's systems (people wrote the decisions, skills and memories): the
/// runner fences each piece as data.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Brain {
    /// The plan version this round works from: the reviewer reviews against
    /// the same one, and every upload names it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub plan_version: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub approach: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub rationale: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decisions: Vec<Decision>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lessons: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reviewer_asks: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub strategy: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skills: Vec<Skill>,
    /// One line for each place the plan's files reach elsewhere (callers in
    /// other repositories, screens, journeys, services, tables).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub map_impact: Vec<String>,
    /// Other repositories the plan's change reaches, which the run may read
    /// code in while the person can read them on GitHub (`repos` claim).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repos: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub memories: Vec<Memory>,
}

fn cut(s: &str, max: usize) -> String {
    let t = s.trim();
    if t.chars().count() <= max {
        return t.to_string();
    }
    let mut out: String = t.chars().take(max.saturating_sub(1)).collect();
    out.push('…');
    out
}

fn one_line(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

impl Brain {
    pub fn is_empty(&self) -> bool {
        self == &Brain::default()
    }

    /// Characters of text it carries.
    pub fn size(&self) -> usize {
        self.plan_version.len()
            + self.approach.len()
            + self.rationale.len()
            + self
                .decisions
                .iter()
                .map(|d| d.question.len() + d.answer.len() + d.by.len())
                .sum::<usize>()
            + self.lessons.iter().map(String::len).sum::<usize>()
            + self.reviewer_asks.iter().map(String::len).sum::<usize>()
            + self.strategy.len()
            + self
                .skills
                .iter()
                .map(|s| s.name.len() + s.text.len())
                .sum::<usize>()
            + self.map_impact.iter().map(String::len).sum::<usize>()
            + self.repos.iter().map(String::len).sum::<usize>()
            + self
                .memories
                .iter()
                .map(|m| m.id.len() + m.label.len() + m.kind.len() + m.text.len())
                .sum::<usize>()
    }

    /// Every piece held to its cap, and the whole to [`BRAIN_MAX`]: when
    /// it is still over, the largest optional pieces go first (skills past
    /// the first, then the map summary, then the approach), never the plan
    /// version, the decisions or the memories' ids.
    pub fn capped(mut self) -> Brain {
        self.plan_version = cut(&self.plan_version, 80);
        self.approach = cut(&self.approach, APPROACH_MAX);
        self.rationale = cut(&self.rationale, RATIONALE_MAX);
        self.decisions.truncate(DECISIONS_MAX);
        for d in &mut self.decisions {
            d.question = cut(&d.question, DECISION_CHARS);
            d.answer = cut(&d.answer, DECISION_CHARS);
            d.by = cut(&one_line(&d.by), 80);
        }
        self.decisions.retain(|d| !d.answer.is_empty());
        self.lessons = self
            .lessons
            .iter()
            .map(|l| cut(&one_line(l), LESSON_CHARS))
            .filter(|l| !l.is_empty())
            .take(LESSONS_MAX)
            .collect();
        self.reviewer_asks = self
            .reviewer_asks
            .iter()
            .map(|l| cut(&one_line(l), ASK_CHARS))
            .filter(|l| !l.is_empty())
            .take(REVIEWER_ASKS_MAX)
            .collect();
        self.strategy = cut(&self.strategy, STRATEGY_MAX);
        // Skills: whole ones while they fit, the first cut to fit if none do.
        let mut used = 0;
        let mut skills = Vec::new();
        for s in std::mem::take(&mut self.skills) {
            let name = cut(&one_line(&s.name), 120);
            let room = SKILLS_MAX.saturating_sub(used + name.len());
            if s.text.trim().is_empty() || room == 0 {
                continue;
            }
            let text = if s.text.trim().len() <= room {
                s.text.trim().to_string()
            } else if skills.is_empty() {
                cut(&s.text, room)
            } else {
                continue;
            };
            used += name.len() + text.len();
            skills.push(Skill { name, text });
        }
        self.skills = skills;
        let mut used = 0;
        let mut lines = Vec::new();
        for l in std::mem::take(&mut self.map_impact) {
            let l = cut(&one_line(&l), 300);
            if l.is_empty() || used + l.len() > MAP_IMPACT_MAX {
                continue;
            }
            used += l.len();
            lines.push(l);
        }
        self.map_impact = lines;
        self.repos = self
            .repos
            .iter()
            .map(|r| r.trim().to_ascii_lowercase())
            .filter(|r| valid_repo(r))
            .fold(Vec::new(), |mut v, r| {
                if !v.contains(&r) {
                    v.push(r);
                }
                v
            });
        self.repos.truncate(REPOS_MAX);
        let mut used = 0;
        let mut mems = Vec::new();
        for m in std::mem::take(&mut self.memories) {
            let text = cut(&one_line(&m.text), MEMORY_CHARS);
            if text.is_empty() || m.id.trim().is_empty() || mems.len() >= MEMORIES_MAX {
                continue;
            }
            if used + text.len() > MEMORIES_CHARS {
                continue;
            }
            used += text.len();
            mems.push(Memory {
                id: cut(&m.id, 80),
                label: format!("M{}", mems.len() + 1),
                kind: match m.kind.as_str() {
                    "pinned" | "lesson" => m.kind.clone(),
                    _ => "learned".into(),
                },
                text,
            });
        }
        self.memories = mems;
        // Still over: drop the largest optional pieces.
        while self.size() > BRAIN_MAX {
            if self.skills.len() > 1 {
                self.skills.pop();
            } else if !self.map_impact.is_empty() {
                self.map_impact.pop();
            } else if !self.approach.is_empty() {
                self.approach.clear();
            } else if !self.skills.is_empty() {
                self.skills.clear();
            } else if !self.strategy.is_empty() {
                self.strategy.clear();
            } else {
                break;
            }
        }
        self
    }

    /// The memory ids the brief hands over, for the use count.
    pub fn memory_ids(&self) -> Vec<String> {
        self.memories.iter().map(|m| m.id.clone()).collect()
    }
}

/// `owner/name`, both parts of GitHub's characters.
pub fn valid_repo(r: &str) -> bool {
    let Some((o, n)) = r.split_once('/') else {
        return false;
    };
    let ok = |s: &str| {
        !s.is_empty()
            && s.len() <= 100
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
            && s != "."
            && s != ".."
    };
    ok(o) && ok(n)
}

/// The kinds of memory a run may propose (`propose_memory`).
pub const PROPOSAL_KINDS: &[&str] = &["lesson", "flaky", "build_needs", "fix_location"];
/// The longest proposal.
pub const PROPOSAL_MAX: usize = 500;

/// `propose_memory`'s arguments.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Proposal {
    pub kind: String,
    pub text: String,
    #[serde(default)]
    pub files: Vec<String>,
    #[serde(default)]
    pub evidence_ids: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_piece_is_held_to_its_cap_and_the_whole_to_the_brief_budget() {
        let big = "x".repeat(50_000);
        let b = Brain {
            plan_version: "pv1".into(),
            approach: big.clone(),
            rationale: big.clone(),
            decisions: (0..20)
                .map(|i| Decision {
                    question: format!("q{i} {big}"),
                    answer: big.clone(),
                    by: "Dana Ortiz".into(),
                })
                .collect(),
            lessons: (0..20).map(|_| big.clone()).collect(),
            reviewer_asks: (0..20).map(|_| big.clone()).collect(),
            strategy: big.clone(),
            skills: (0..5)
                .map(|i| Skill {
                    name: format!("skill {i}"),
                    text: big.clone(),
                })
                .collect(),
            map_impact: (0..40).map(|_| big.clone()).collect(),
            repos: vec!["Acme/Web".into(), "acme/web".into(), "bad repo".into()],
            memories: (0..20)
                .map(|i| Memory {
                    id: format!("m{i}"),
                    label: String::new(),
                    kind: "weird".into(),
                    text: big.clone(),
                })
                .collect(),
        }
        .capped();
        assert!(b.size() <= BRAIN_MAX, "{}", b.size());
        assert!(b.approach.chars().count() <= APPROACH_MAX);
        assert!(b.rationale.chars().count() <= RATIONALE_MAX);
        assert_eq!(b.decisions.len(), DECISIONS_MAX);
        assert!(b.lessons.len() <= LESSONS_MAX);
        assert!(b.reviewer_asks.len() <= REVIEWER_ASKS_MAX);
        assert!(b.skills.iter().map(|s| s.text.len()).sum::<usize>() <= SKILLS_MAX);
        assert!(b.map_impact.iter().map(String::len).sum::<usize>() <= MAP_IMPACT_MAX);
        assert_eq!(b.repos, vec!["acme/web".to_string()]);
        assert!(b.memories.len() <= MEMORIES_MAX);
        assert!(b.memories.iter().map(|m| m.text.len()).sum::<usize>() <= MEMORIES_CHARS);
        assert!(b.memories.iter().all(|m| m.kind == "learned"));
        assert_eq!(b.plan_version, "pv1");
    }

    #[test]
    fn eight_short_memories_are_kept_with_labels_in_order() {
        let b = Brain {
            memories: (0..10)
                .map(|i| Memory {
                    id: format!("id{i}"),
                    label: String::new(),
                    kind: if i == 0 {
                        "pinned".into()
                    } else {
                        "learned".into()
                    },
                    text: format!("The checkout tests need TZ=UTC ({i})"),
                })
                .collect(),
            ..Default::default()
        }
        .capped();
        assert_eq!(b.memories.len(), MEMORIES_MAX);
        assert_eq!(b.memories[0].label, "M1");
        assert_eq!(b.memories[0].kind, "pinned");
        assert_eq!(b.memory_ids()[7], "id7");
    }

    #[test]
    fn an_empty_brain_is_left_out_of_the_brief() {
        assert!(Brain::default().is_empty());
        let v = serde_json::to_value(Brain::default()).unwrap();
        assert_eq!(v, serde_json::json!({}));
    }

    #[test]
    fn budgets_cover_the_costly_tools_only() {
        assert_eq!(round_budget("ask_coderhelm"), Some(5));
        assert_eq!(round_budget("recall"), Some(10));
        assert_eq!(round_budget("propose_memory"), Some(5));
        assert_eq!(round_budget("get_plan"), None);
        for t in BRAIN_TOOLS {
            assert!(!t.is_empty());
        }
    }
}
