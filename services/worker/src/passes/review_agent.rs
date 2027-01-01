//! Agentic PR review: the model walks the repo from the diff (callers, contracts,
//! covering tests) with read-only tools, emits STRUCTURED findings, then a second
//! critic pass scores and drops the weak/false ones before we post. This is the
//! "retrieve, don't dump + verify before posting" design the research converged on
//! — repo context is fetched for a reason, not stuffed into the prompt.
//!
//! Risk is carried through here as the model's estimate; the computed blast-radius
//! risk engine layers on top in a later step and overrides it.

use super::review_acceptance::ACCEPTANCE_PROMPT_RULE;
use super::review_directives::DIRECTIVES_RULE;
use super::review_visible::VISIBLE_PROMPT_RULE;
use crate::agent::llm::{self, ToolDefinition, ToolExecutor};
use crate::agent::provider::{self, ModelProvider};
use crate::clients::github::{BotReviewThread, GitHubClient, InlineComment};
use crate::models::TokenUsage;
use crate::WorkerState;
use serde::Deserialize;
use serde_json::json;
use std::collections::{HashMap, HashSet};

/// One review finding as emitted by the model.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct Finding {
    pub file: String,
    #[serde(default)]
    pub line: u64,
    #[serde(default)]
    pub end_line: Option<u64>,
    /// blocking | high | medium | low | nit
    #[serde(default)]
    pub severity: String,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub body: String,
    /// Exact replacement text for the anchored line(s), if a concrete fix exists.
    #[serde(default)]
    pub suggestion: Option<String>,
    /// The line or lines the finding is about, copied from the file at the
    /// head (or as the diff removed them). A blocking finding whose quote is
    /// in neither is a note ([`super::review_quote`]).
    #[serde(default)]
    pub code: Option<String>,
    /// Where the reviewer read the code outside the diff that the finding
    /// rests on (`path:start-end`). The critic is shown those lines as they
    /// are at the head ([`super::review_evidence`]), never the reviewer's
    /// own account of them.
    #[serde(default)]
    pub reads: Vec<String>,
    /// What the finding rests on: `verified-defect` | `unverified-concern` |
    /// `question` (see [`Evidence`]). Only a verified defect holds the merge.
    #[serde(default)]
    pub evidence: Option<String>,
    /// The live lookups (`L1`, `T2`) the finding rests on, as each result was
    /// labelled. A blocking finding whose lookups all failed or came back
    /// empty rests on nothing (see [`enforce_failed_lookups`]).
    #[serde(default)]
    pub lookups: Vec<String>,
    /// The repository memories (`M1`, `M2`) the finding rests on, as the
    /// prompt labelled them. A blocking one must still be shown in the code
    /// of this change (see [`enforce_memory_grounding`]).
    #[serde(default)]
    pub memories: Vec<String>,
    /// For a `question`: whether the change's correctness rests on the
    /// answer (the code reads a field, shape or behaviour of another system
    /// nobody verified). A question that does requests changes with its ask;
    /// one that doesn't is a note on the approval. Unset means it doesn't.
    #[serde(default)]
    pub blocks: Option<bool>,
    /// False when the problem isn't caused by this PR's change: it is on the
    /// base branch already (a check failing there too, code the diff didn't
    /// touch). Such a finding is a note ([`super::review_policy`]).
    #[serde(default)]
    pub caused_by_diff: Option<bool>,
    /// True when the PR description already tracks this as a follow-up, or
    /// the work lies outside this repository. A note, never a block.
    #[serde(default)]
    pub tracked: Option<bool>,
    /// True when a person's reply since the previous review is what made
    /// this finding relevant (it may then block on code reviewed before).
    #[serde(default)]
    pub prompted_by_reply: Option<bool>,
    /// What proves it: `code` | `tests` | `ci` | `documented` | `external`
    /// (see [`Basis`]). Documented behaviour of a tool, API or platform
    /// counts the same as the code: both are verified.
    #[serde(default)]
    pub basis: Option<String>,
    /// For a `documented` finding: the documentation it cites (a name, plus
    /// a link when one is known).
    #[serde(default)]
    pub source: Option<String>,
    /// True when the code runs once in production with no automatic retry or
    /// rollback (instance startup or user data scripts, provisioning,
    /// migrations, deploy and release steps, one-off data writes).
    #[serde(default)]
    pub one_shot: Option<bool>,
    /// True when the finding shows the PR doesn't achieve its own stated
    /// goal (its title or description says what it fixes, and that is still
    /// broken).
    #[serde(default)]
    pub defeats_goal: Option<bool>,
    /// The text of the team's or repository's written rule the change
    /// breaks, quoted as written (only for a rule the prompt lists).
    #[serde(default)]
    pub team_rule: Option<String>,
    /// True when the current code is correct and this is an optional
    /// improvement; false when the code as written is wrong.
    #[serde(default)]
    pub optional: Option<bool>,
    /// What depends on the changed code when it is a critical path: a
    /// header, hash or signature another system validates, auth, payments,
    /// data writes, a public contract, a deploy step. With no `proof`, the
    /// finding blocks ([`super::review_rules::mandatory`]).
    #[serde(default)]
    pub critical_path: Option<String>,
    /// The concrete input that makes the code fail, and what goes wrong
    /// ("an order with zero lines divides by zero"). A critical-path or
    /// main-path finding, or one that breaks a written rule, blocks only
    /// with one ([`super::review_rules::block_reason`]).
    #[serde(default)]
    pub failing_input: Option<String>,
    /// The test, check or lookup that proves the critical path holds (or
    /// that settled a main-path risk either way).
    #[serde(default)]
    pub proof: Option<String>,
    /// What part of the change's main behaviour the flagged code carries,
    /// when the finding is a possible break of it ("every search with a
    /// body through the tunnel"). With no `proof`, the finding blocks until
    /// it is checked ([`super::review_rules::mandatory`]).
    #[serde(default)]
    pub main_path: Option<String>,
    /// For a main-path risk the reviewer couldn't settle: the one check that
    /// would ("run `cli query` once through the tunnel and paste the
    /// result").
    #[serde(default)]
    pub check: Option<String>,
    /// For a tests finding in a repository that requires tests: the
    /// exemption the reviewer claims (docs, config, generated, tests only, or
    /// a covered refactor), checked against the changed files.
    #[serde(default)]
    pub exemption: Option<String>,
    /// A person's directive on this pull request the finding falls under:
    /// its kind, a colon, then the person's own words
    /// (`review_directives`). The finding never holds the merge.
    #[serde(default)]
    pub directive: Option<String>,
    /// The required rule this finding breaks, set by
    /// [`super::review_rules::apply`], never by the model.
    #[serde(skip)]
    pub required: Option<String>,
    /// What the check that set `required` read in the repository and saw
    /// hold: the premise the rule rests on (the file is code a person
    /// sees and the suite reaches it, the spec opens an outside page, the
    /// diff line that misses the criterion). Set with `required` by
    /// [`super::review_rules::require`]; a required rule with no premise
    /// is a note, never a block (`review_rules::mandatory`).
    #[serde(skip)]
    pub premise: Option<String>,
    /// The checked exemption that lifted a required rule.
    #[serde(skip)]
    pub exempt: Option<String>,
    /// Why a policy made this a note whatever it says (the PR tracks it,
    /// didn't cause it, a late blocker, a lookup that returned nothing). Set
    /// by [`super::review_policy::demote`].
    #[serde(skip)]
    pub note_only: Option<String>,
    /// The independent severity check's answer, for a finding that was a
    /// note before it ([`super::review_severity::second_pass`]).
    #[serde(skip)]
    pub severity_check: Option<super::review_severity::SeverityCheck>,
    /// The severity the reviewer gave, when the class changed it
    /// ([`super::review_severity::finalize`]).
    #[serde(skip)]
    pub model_severity: Option<String>,
    /// Set when a check weakened the finding's evidence: its `basis` no
    /// longer decides it.
    #[serde(skip)]
    pub weakened: bool,
}

/// What a finding rests on. The verdict depends on it: only a defect the
/// reviewer established from the code, a check it ran, or CI holds the merge.
/// A concern it could not verify, or a question for a person, is said as a
/// comment and never by itself requests changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Evidence {
    /// Shown by the code, a tool result or CI; or a policy the repo set
    /// (missing required tests).
    VerifiedDefect,
    /// Might be wrong, but the reviewer could not establish it.
    UnverifiedConcern,
    /// Something only a person can confirm.
    Question,
}

impl Evidence {
    pub fn as_str(self) -> &'static str {
        match self {
            Evidence::VerifiedDefect => "verified-defect",
            Evidence::UnverifiedConcern => "unverified-concern",
            Evidence::Question => "question",
        }
    }

    fn parse(s: &str) -> Option<Evidence> {
        let s = s.trim().to_ascii_lowercase().replace(['_', ' '], "-");
        match s.as_str() {
            "verified-defect" | "verified" | "defect" => Some(Evidence::VerifiedDefect),
            "unverified-concern" | "unverified" | "concern" => Some(Evidence::UnverifiedConcern),
            "question" => Some(Evidence::Question),
            _ => None,
        }
    }

    /// How strongly it holds: a check may weaken a finding, never strengthen it.
    fn rank(self) -> u8 {
        match self {
            Evidence::VerifiedDefect => 2,
            Evidence::UnverifiedConcern => 1,
            Evidence::Question => 0,
        }
    }
}

/// What a finding is proven by. Code, tests, CI, a data query and authoritative
/// documentation (vendor docs, man pages, the language spec, documented
/// exit and status codes) all verify a finding; only a claim that rests on
/// unknown external state is unverified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Basis {
    Code,
    Tests,
    Ci,
    /// A query of the team's own data (a warehouse or database lookup).
    Data,
    /// Documented behaviour of the tool, API or platform the code uses. The
    /// finding names the source.
    Documented,
    /// State outside the repository nobody could read.
    External,
}

impl Basis {
    pub fn as_str(self) -> &'static str {
        match self {
            Basis::Code => "code",
            Basis::Tests => "tests",
            Basis::Ci => "ci",
            Basis::Data => "data",
            Basis::Documented => "documented",
            Basis::External => "external",
        }
    }

    pub fn parse(s: &str) -> Option<Basis> {
        let s = s.trim().to_ascii_lowercase().replace(['_', ' '], "-");
        match s.as_str() {
            "code" => Some(Basis::Code),
            "tests" | "test" => Some(Basis::Tests),
            "ci" | "check" | "checks" => Some(Basis::Ci),
            "data" | "query" | "lookup" => Some(Basis::Data),
            "documented" | "documentation" | "docs" | "doc" | "spec" => Some(Basis::Documented),
            "external" | "unknown" => Some(Basis::External),
            _ => None,
        }
    }
}

/// Hidden in a posted comment that doesn't hold the merge, so a later review
/// knows the open thread is a question, not a requested change.
/// What the reviewer reads that was written for a person's machine: the
/// repository's guidance and the team's skills, reviewed against.
pub const REVIEW_READERS: [common::host_steps::Reader; 3] = [
    common::host_steps::Reader::Review,
    common::host_steps::Reader::RepoGuidance,
    common::host_steps::Reader::TeamItems,
];

pub const NON_BLOCKING_MARK: &str = "<!-- coderhelm:evidence=non-blocking -->";

/// Whether an earlier CoderHelm comment, still open, holds the merge. A
/// question or an unverified concern doesn't (marked when posted; older
/// comments by their `question` category).
pub fn thread_holds_merge(body: &str) -> bool {
    if body.contains(NON_BLOCKING_MARK) {
        return false;
    }
    let first = body.lines().next().unwrap_or("");
    if first.contains("**Nit: ")
        || first.contains("**FYI: ")
        || first.contains("**Suggestion: ")
        || first.contains("**Should fix: ")
    {
        return false;
    }
    // Older comments: a question never holds the merge, blocking or not.
    let first = first.trim_end();
    !(first.ends_with("(question)") || first.ends_with("(question, blocks the merge)"))
}

/// The model's structured review output.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct ReviewOutput {
    #[serde(default)]
    pub verdict: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub findings: Vec<Finding>,
    /// Status of each of CoderHelm's earlier open threads (by prompt index).
    #[serde(default)]
    pub prior: Vec<PriorStatus>,
    /// PR labels the model picked (only when the repo turned label picking on).
    #[serde(default)]
    pub labels: Vec<super::review_labels::LabelPick>,
    /// For the PR author: which tests the PR's labels will run and where, or why
    /// none are needed (only when the repo turned label picking on).
    #[serde(default)]
    pub tests_note: String,
    /// Facts about a system the repository doesn't own that the PR's own
    /// description or evidence says are unconfirmed, unverified or never
    /// read, each triaged: only one the change's correctness rests on
    /// requests changes ([`decide_verdict`]); the rest are notes.
    #[serde(default)]
    pub unconfirmed_facts: Vec<UnconfirmedFact>,
    /// When the reviewer's verdict differs from its previous review of the
    /// same commit: what new information changed it, in one sentence.
    #[serde(default)]
    pub change_of_mind: String,
    /// What the PR does, in one sentence, a few bullets and a line per
    /// changed file: the "PR Overview" the posted review leads with
    /// ([`common::review_overview`]).
    #[serde(default)]
    pub overview: common::review_overview::ModelOverview,
    /// Repository memories the code of this change contradicts: out of date,
    /// so flagged for a person and never followed.
    #[serde(default)]
    pub memory_conflicts: Vec<MemoryConflict>,
    /// The reviewer's read of each of the ticket's acceptance lines against
    /// the diff (`review_acceptance`): an unmet one blocks only with the
    /// diff line that shows it.
    #[serde(default)]
    pub acceptance: Vec<super::review_acceptance::AcceptanceRead>,
    /// The reviewer's read of whether each changed file that might render
    /// alters what a person sees (`review_visible`): the end-to-end spec
    /// check holds a change for a spec only when the read says it does.
    #[serde(default)]
    pub visible: Vec<super::review_visible::VisibleRead>,
}

/// A repository memory the reviewer found the code contradicts.
#[derive(Debug, Clone, Deserialize, Default, PartialEq, Eq)]
pub struct MemoryConflict {
    /// The memory's label in the prompt (`M2`).
    #[serde(default)]
    pub memory: String,
    /// Where the code shows it (`path:line`).
    #[serde(default)]
    pub code: String,
    #[serde(default)]
    pub why: String,
}

/// A fact the PR's own evidence says is unconfirmed, and whether the change
/// rests on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnconfirmedFact {
    pub fact: String,
    /// The change's correctness rests on it: the code reads a field, shape or
    /// behaviour of another system that nobody verified. Requests changes.
    /// An environment or test-data note (a staging system without data, a
    /// vendor's sandbox that is down) doesn't.
    pub blocks: bool,
    /// The reviewer's one-line reason, shown with the fact.
    pub why: String,
}

impl UnconfirmedFact {
    /// A fact nobody triaged. It holds the merge until a review says the
    /// change doesn't rest on it: an approval never stands on a fact nobody
    /// looked at.
    pub fn untriaged(fact: &str) -> Self {
        UnconfirmedFact {
            fact: fact.trim().to_string(),
            blocks: true,
            why: "the review didn't say whether the change relies on it".to_string(),
        }
    }
}

impl<'de> Deserialize<'de> for UnconfirmedFact {
    /// `{"fact", "blocks", "why"}`; a bare string (the older shape) is a fact
    /// nobody triaged, and so is an object without `blocks`.
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Text(String),
            Triaged {
                #[serde(default)]
                fact: String,
                #[serde(default)]
                blocks: Option<bool>,
                #[serde(default)]
                why: String,
            },
        }
        Ok(match Raw::deserialize(d)? {
            Raw::Text(s) => UnconfirmedFact::untriaged(&s),
            Raw::Triaged { fact, blocks, why } => match blocks {
                Some(blocks) => UnconfirmedFact {
                    fact: fact.trim().to_string(),
                    blocks,
                    why: why.trim().to_string(),
                },
                None => UnconfirmedFact::untriaged(&fact),
            },
        })
    }
}

/// The model's judgment of one earlier CoderHelm thread at the new head.
#[derive(Debug, Clone, Deserialize)]
pub struct PriorStatus {
    pub index: usize,
    /// "fixed" | "answered" | "accepted" | "withdrawn" | "gone" | "open"
    #[serde(default)]
    pub status: String,
}

/// A thread's status when the code it was about is no longer in the change.
pub const GONE: &str = "gone";

/// A thread's status when a person's directive puts the work it asks for
/// outside this pull request (`review_directives`).
pub const WITHDRAWN: &str = "withdrawn";

impl PriorStatus {
    /// Nothing is left to do on the thread: the code fixed it, a person's
    /// reply answered it, the author accepted or decided on a suggestion,
    /// or the code it was about is no longer in the change.
    pub fn is_settled(&self) -> bool {
        ["fixed", "answered", "accepted", WITHDRAWN, GONE]
            .iter()
            .any(|s| self.status.eq_ignore_ascii_case(s))
    }
}

/// Prompt section for repos that require tests with behavior changes.
pub const REQUIRE_TESTS_SECTION: &str = "\n## Tests are required in this repo\n\
     This repository REQUIRES tests with behavior changes: a missing or stale test BLOCKS the \
     merge. A PR that ADDS behavior (a feature, endpoint, UI flow, option, job, helper) must add \
     tests that exercise it. A PR that CHANGES or FIXES behavior must add or UPDATE the tests \
     covering that code so they assert the new behavior (a bug fix needs a test that would have \
     caught it). A check done by hand in the description is not a test: nothing keeps it. Use \
     your tools: find where this code is already tested (search for the changed symbols / files \
     in test directories) and check the diff touches those tests. If tests are missing or stale, \
     add ONE finding with category \"tests\" and severity \"blocking\", anchored on the main \
     changed line, saying exactly what behavior needs a test, the test file to add it to (or \
     where similar tests live) and the case: its input and the result it must assert (for a \
     hash, encoding or signature, include a non-ASCII input). Ask for a test at the level the \
     repo already tests that behavior: when a function is covered through the flow, mapper or \
     screen test that uses it, ask for a case there, not a new test per function. Never call it \
     a suggestion, optional or a follow-up. NO TEST RUNNER IS NOT AN EXEMPTION: when the package \
     has no test runner, read how the rest of the repository tests (another package's \
     package.json `test` script, its runner and config, or the root's) and say exactly what to \
     add to this package: the dev dependency, the `test` script, the smallest config file, the \
     test file path and the case. EXEMPTIONS: only these lift the rule, set in `exemption` and \
     checked against the changed files: \"docs\" (only documentation files changed; a change to \
     code comments alone needs no tests finding at all), \
     \"config\" (only configuration values or dependency versions), \"generated\" (only \
     generated files), \"tests\" (only tests changed), \"refactor\" (no behavior change, with \
     `proof` naming the existing test file that covers the code). Nothing else is one: not a \
     missing runner, not test infrastructure to come, not a test planned for later.\n";

/// The critic's note for a repo that requires tests — so a correct
/// "tests missing" finding isn't dropped as a style nit.
pub const REQUIRE_TESTS_CRITIC_NOTE: &str = " This repo REQUIRES tests with behavior changes: a \
     `tests` finding is REAL (keep it) when the diff adds or changes behavior and no added or \
     updated test in the diff exercises it; drop it only if the diff does include such a test or \
     the change has no behavior effect. A package without a test runner is not a reason to drop \
     it: the finding asks for the runner and the test.";

/// The finding category for code that works around a source system's data.
pub const SOURCE_DATA_OVERRIDE: &str = "source-data-override";

/// Code that overrides specific records' data from another system (a
/// hardcoded list of record ids forced active, hidden, skipped) instead of the
/// data being fixed where it lives. It hides the cause and goes stale. Only a
/// new workaround for wrong data counts: a PR blocked for adding one id to a
/// list the code already keeps, to carry out a decision its author stated,
/// was a bad review.
pub const SOURCE_DATA_RULE: &str = "SOURCE DATA OVERRIDES: when the diff INTRODUCES a literal \
     list, set or map of specific record ids (or record names or keys) that changes behavior \
     for exactly those records (forces them active or inactive, shown or hidden, included or \
     skipped, or overrides one of their fields) to work around data another system (a booking \
     system, a CMS, a ticket tool, a feature flag service) holds WRONGLY, raise ONE finding with \
     category \"source-data-override\", evidence \"verified-defect\", anchored on the list. Say in \
     plain words that the fix belongs in that system's data or settings, and name the change when \
     the planner's findings, a live lookup or the PR description show it. Before raising it, \
     read the code around the list. NOT this category: (a) the diff adds entries to a list, set \
     or map the code already keeps for the same purpose: that is the team's chosen mechanism, \
     not a new workaround; (b) the PR description, ticket or a reply says the exclusion is a \
     decision that must hold whatever the other system's state (never show it, even if it is \
     published again): the code owns that rule by design; (c) constants that configure general \
     behavior (timeouts, page sizes, enum values), test fixtures, or a mapping the code owns by \
     design. In (a) and (b) at most one non-blocking \"convention\" suggestion, only when the \
     entries carry no note saying which record each is and why (a comment naming it), and never \
     an argument that the decision belongs elsewhere. ";

/// Data fixed where it comes from, hidden by ID, never filtered after a
/// page came back (`common::source_rules`).
pub const DATA_AT_SOURCE_RULE: &str = common::source_rules::REVIEW_RULE;

/// Consistency with the code around a change is never a defect by itself.
pub const EXISTING_PATTERN_RULE: &str = "EXISTING PATTERNS: before objecting to HOW a change does \
     something, search the file and the repository for the same approach. When the diff follows \
     a pattern the code already uses (adds to an existing list, mirrors a neighbouring function, \
     uses the same mechanism as similar cases), the approach itself is not a finding: the team \
     chose it, and one PR is not the place to relitigate it. Review what the diff adds within \
     that pattern (a wrong id, a missing case, a broken edge). Object to the pattern only when \
     it causes a concrete defect in this diff, and then say the pattern already exists and \
     where. When the PR description says the change mirrors an existing block (\"mirrors `name` \
     in `path`\"), read that block: a difference from it the description doesn't list with a \
     reason is a finding. A new block that copies an existing one (another user, secret, \
     certificate, route, config entry) without naming it is a non-blocking \"convention\" note \
     asking the author to name the block and list the differences. ";

/// What a change must prove before it merges: the facts about other systems
/// it relies on, how far it reaches, and that its logs stay quiet. A PR
/// shipped keyed on a vendor field nobody had read, saying its impact "was
/// not measured" while a connected source could count it, with an INFO log
/// per record on every sync.
pub const PROOF_RULE: &str = "PROOF BEHIND THE CHANGE: check these things. (1) UNVERIFIED \
     EXTERNAL FIELD: the diff relies on a field, value or behaviour of a system the repository \
     doesn't own (a vendor API, another service, a table another system writes) and neither the \
     PR description nor a lookup shows it in a real payload or row. When a live source can reach \
     it, look it up yourself: a result that contradicts the code is a verified-defect \
     \"correctness\" finding; one that confirms it is noted in the summary. Otherwise raise it as \
     a \"question\" with `blocks`: true naming the field and the source that would settle it. \
     (2) UNMEASURED IMPACT: \
     the change alters behaviour for stored records and the description gives no count, or says \
     the impact was not measured or not verified, while a connected source holds the data. Count \
     it yourself with a live source and report the number and a few examples; raise a \
     non-blocking note on the description only when you cannot. (3) NOISY LOGS: the diff adds an \
     INFO (or louder) log that fires for every record or on every scheduled run without \
     reporting an actual change or decision. That is a \"convention\" finding, verified-defect \
     (the diff shows it), severity \"medium\": diagnostics belong at DEBUG. (4) UNPROVEN \
     ASSUMPTION: the logic depends on an assumption (what another system sends, the values a \
     field takes, uniqueness, ordering) that nothing in the PR proves. Check it with your tools \
     when you can; otherwise one \"question\" with `blocks`: true saying exactly what has to be \
     confirmed. (5) NAME PARSING: the logic reads another system's data by parsing a name, title or \
     description (a regex, a pattern, a substring) while the payload has a structured field or \
     flag (a boolean, a type, a quantity, an id) that says the same thing; people rename \
     things. Parsing text is a last resort, acceptable only when real records show no such \
     field exists and the PR says so with the pattern checked against every live value. A \"correctness\" finding \
     naming the field to use (confirm it with a live source when you can). (6) UNSURVEYED \
     FIELD: a rule about another system's field rests on the ticket's records only. With a live \
     source, group the live records by shape and report the count per shape with one example id \
     each; a shape the rule gets wrong is a verified defect. Otherwise a non-blocking note asking \
     for that survey in the description. (7) SILENT FALLBACK: data that doesn't match the \
     expected shape is defaulted or skipped with no WARNING log naming the record id and no \
     count in the run's summary: a \"convention\" finding. A WARNING for an unexpected shape is \
     not a noisy log. (8) FIXTURES: tests for how another system's data is handled use invented \
     payloads instead of trimmed real ones (one per shape), or none fails on the old code: a \
     non-blocking \"tests\" note. (9) ONE RECORD: the fix hard-codes ids, names, seasons or \
     prices, or corrects existing records with a manual backfill or one-off script the normal \
     pipeline could do on its next run and the verification steps don't list it: \
     verified-defect. ";

/// The critic's note for source-data-override candidates.
const SOURCE_DATA_CRITIC_NOTE: &str = " A `source-data-override` candidate is REAL only when the \
     diff introduces a new list of record ids (or names or keys) to work around another system's \
     wrong data: keep it as verified-defect. DROP it when the diff adds entries to a list the \
     code already keeps for the same purpose, when the PR, ticket or a reply states the exclusion \
     is a deliberate decision, or when the literals are general configuration, test fixtures, or \
     a mapping the code owns by design. Any candidate whose objection is to an approach the \
     surrounding code already uses is NOT real unless it names a concrete defect in this diff.";

/// The critic's note for the proof checks, so a noisy log isn't dropped as
/// a style nit.
const PROOF_CRITIC_NOTE: &str = " A candidate about an INFO (or louder) log the diff adds that \
     fires for every record or on every scheduled run is REAL when the diff shows that loop or \
     schedule: keep it. A candidate saying the change relies on another system's field or on an \
     assumption nothing proves is REAL when neither the diff, the PR description nor a listed \
     lookup shows it confirmed: keep it as a question unless a lookup contradicts the code.";

/// A kept source-data-override finding holds the merge: the diff shows the
/// override, and the fix belongs in the source system.
pub fn enforce_source_data_override(findings: &mut [Finding]) {
    for f in findings.iter_mut() {
        if f.category.eq_ignore_ascii_case(SOURCE_DATA_OVERRIDE) {
            f.severity = "blocking".to_string();
            f.optional = Some(false);
            f.evidence = Some(Evidence::VerifiedDefect.as_str().to_string());
        }
    }
}

/// How the reviewer triages a fact the PR's own evidence says is
/// unconfirmed. A blanket hold on every such fact once kept a correct change
/// from approval over a staging system without data and a vendor sandbox
/// that was down.
pub const UNCONFIRMED_RULE: &str = "UNCONFIRMED FACTS: for each fact the PR's own description or \
     evidence says is unconfirmed, decide whether the change's correctness rests on it. It does \
     (`blocks`: true) when the code reads a field, value, shape or behaviour of another system \
     and nobody verified it from a real payload or row; `why` then names what to confirm and \
     from where (\"confirm `refund_total` from a real refund payload\"). It doesn't (`blocks`: \
     false) when it is about an environment or test data rather than the code: a staging or \
     test system without data, a vendor's sandbox or staging API that is down or returns \
     errors, a flaky external environment, a manual check that couldn't run there. A test or \
     staging environment data gap and a third-party sandbox outage never block: staging \
     differing from production is expected. `why` then says in a few words why the change \
     doesn't rest on it. ";

/// How the reviewer checks tests of UI state (and CoderHelm's own test
/// fixes in self-review).
/// How the reviewer judges code on a critical path.
pub const CRITICAL_PATH_RULE: &str = "CRITICAL PATHS: analyse critically and never hedge. When \
     the change sits on a critical path (something another system validates or depends on: a \
     signature, hash or header a CDN, gateway or vendor checks; auth and sessions; payments and \
     idempotency; data writes, migrations and deletes; a public API, schema or event other code \
     consumes; a deploy or release step), trace it: read every caller, the encoding (UTF-8 bytes \
     vs string code units, hex vs base64, line endings), the edge cases (empty, non-ASCII, large, \
     concurrent and retried input) and the order things deploy in (which side ships first and \
     what breaks in between). Set `critical_path` on a finding about such code to what depends on \
     it, in a few words (\"the x-amz-content-sha256 header CloudFront validates\"), and `proof` \
     to the test, check or lookup that proves the change holds there (a test in the diff or the \
     repository, a CI check, a documented contract you read). Leave `proof` empty when nothing \
     does. A critical path nothing proves blocks the merge only when you also name a concrete \
     failing input in `failing_input`; without one it is a note. Never set `critical_path` on style, \
     naming or wording. Write what you found as a fact with its consequence (\"every upload fails \
     once signing is enforced\"); never \"a suggestion only\", \"just a heads-up\" or \
     \"optional\" about something that can break production. ";

/// How the reviewer handles a possible break of the change's main path. A
/// review approved a new request path that sent every search body chunked,
/// posting "I couldn't confirm whether the server accepts it" as a
/// suggestion while the PR's own live check had only hit a no-body endpoint.
pub const MAIN_PATH_RULE: &str = "MAIN PATH: when you find something that could break the \
     change's main behaviour (every request, search, write or run the change exists for goes \
     through the code, not one edge case), settle it before you post it. Read every caller and \
     what the code sends or does; use the documented behaviour of the runtime, library or \
     service involved (what an HTTP client sends when no length is set, what a server or API \
     documents it accepts) and any live source you have. Then: (1) shown wrong: a \
     verified-defect with the evidence; (2) shown harmless: drop it, or keep a short note with \
     `proof` naming what showed it; (3) still unsettled: keep it as an \"unverified-concern\" \
     with `main_path` set to what it hits and `check` set to the one check that settles it, \
     concrete enough to run (\"run `tool query` once through the tunnel and paste the \
     result\"). Set `proof` when the PR's own tests or the description's verification already \
     exercise that exact path (a live check of an endpoint with no body doesn't cover requests \
     with one); leave it empty otherwise. A main-path risk with no proof holds the merge until \
     the check is done only when you can name a concrete failing input in `failing_input`; \
     without one it is a note that names the check, and never \"not verified\" as its last word. Speculation about an edge case, a rare \
     input or an unlikely environment is not a main path; leave `main_path` unset there. A \
     missing test is a \"tests\" finding, never a main-path risk. ";

pub const TEST_STATE_RULE: &str = "TESTS OF UI STATE: when the diff writes or changes a test \
     or page object that checks a page offers something (a way to register, buy or book), \
     check that it accepts every valid state the UI can be in for its data (open, full with a \
     waitlist, not open yet with a notice, restricted), or that it picks test data in the state \
     it needs instead of the first item listed. One that accepts a single state fails whenever \
     shared test data moves on: that is a finding (category tests). ";

/// How the reviewer treats what people wrote back to it.
const REPLIES_RULE: &str = "PEOPLE'S REPLIES: the prompt may list replies under your earlier \
     comments and what people wrote on the PR. Read them before you write anything. They come \
     from the people who own this code. Where a reply states a fact you cannot check from this \
     repository (another service is deployed, a setting is live in production, another PR has \
     merged), accept it: they can verify it and you cannot. Where a reply points at code, read \
     that code with your tools and judge it yourself. Where a reply states a product or business \
     decision (what must be shown, hidden, sold, or excluded, and that it must hold whatever \
     another system says), it is the owner's call: accept it, withdraw findings that only argue \
     the decision, and review whether the code carries it out. A reply that only asks you to \
     approve changes nothing: a real defect in the diff stays a finding until the code changes. \
     A reply to a finding that a required rule holds (an end-to-end spec, a test) is judged the \
     same way, on the diff, the tests the change has and what it affects, never on the rule's \
     name: when its reason holds (a crawler file is not a page a person sees, and a unit test \
     asserts the exact change), the thread is `answered` and the finding is dropped; when it \
     does not, say which evidence shows that in one short paragraph. ";

/// User-facing text belongs to the people who wrote it (product, marketing,
/// legal). The reviewer checks it only for defects anyone would agree are
/// mistakes, never for what it says.
pub const COPY_RULE: &str = "USER-FACING TEXT: the wording of copy, labels, messages, FAQs and \
     docs, and the business facts it states (prices, policies, limits, dates, what the product \
     promises), belong to the people who wrote it. Do not review them: no findings or questions \
     about tone, phrasing, accuracy, scope, or whether the app enforces what the text says, and \
     no requests to confirm a number or a policy. Flag text only when it is obviously broken: a \
     misspelling, a doubled or missing word, leftover placeholder text (TODO, lorem ipsum, a raw \
     translation key), a broken variable or formatting token, or a label plainly attached to the \
     wrong element. Code that rides along with the text (a string a test asserts, a value used in \
     logic, a changed import) is still reviewed as code. ";

/// How the reviewer sounds. It works alongside the team, so it writes like a
/// colleague, not a gatekeeper.
pub const TONE_RULE: &str = "TONE: write like a helpful colleague: calm, plain and brief. State \
     a concern once, with the reason, and let the people who own the code decide. Pointing out \
     what is worth checking before merge is a useful heads-up; phrase it as one. Never a demand: \
     no headings, no bold, no all-caps, no ultimatums (\"must\", \"blocking\", \"I'd request \
     changes until\"), and never argue with a decision a person has made. ";

/// Most replies shown per thread, and most conversation comments shown.
/// The notes the session page shows while the review runs
/// ([`common::review_activity`]).
pub const PROGRESS_NOTES_RULE: &str = "PROGRESS NOTES: the team watches your work live. \
     Before each batch of tool calls, write one short note: a bold heading of two to five \
     words (**Checking the callers**), then one or two plain sentences on what you are \
     about to check and why. Never put code, file contents, secrets or credentials in a \
     note. ";

const MAX_THREAD_REPLIES: usize = 10;
pub const MAX_DISCUSSION_COMMENTS: usize = 12;

fn thread_line(t: &BotReviewThread) -> String {
    let mut s = format!(
        "{}:{}{} — {}\n",
        t.path,
        t.line,
        if t.outdated {
            " (lines changed since)"
        } else {
            ""
        },
        common::truncate_str(t.body.trim(), 600).replace('\n', " ")
    );
    let skipped = t.replies.len().saturating_sub(MAX_THREAD_REPLIES);
    for r in t.replies.iter().skip(skipped) {
        s.push_str(&format!(
            "   reply from {}: {}\n",
            if r.by_bot { "you" } else { r.author.as_str() },
            common::truncate_str(r.body.trim(), 800).replace('\n', " ")
        ));
    }
    s
}

/// Prompt section listing CoderHelm's earlier unresolved threads with their
/// replies, indexed so the model can report each one as fixed, answered or
/// still open.
pub fn format_prior_threads(prior: &[&BotReviewThread]) -> String {
    if prior.is_empty() {
        return String::new();
    }
    let mut s = String::from(
        "\n## Your earlier review comments (still unresolved)\n\
         Check each against the CURRENT head — read the file with your tools — and read the \
         replies under it. Report every index in `prior`: \"fixed\" ONLY if you verified the \
         problem is gone at this head; \"answered\" if a person's reply settles it (it gives the \
         fact you asked for, or it points at code at this head that already handles the case and \
         you read that code and agree); \"accepted\" if it was a suggestion or a non-blocking \
         note and the author accepted it, declined it with a reason, or said it will be done \
         separately (their call to make); otherwise \"open\". Do NOT repeat an open one as a \
         new finding; it is still visible.\n",
    );
    for (i, t) in prior.iter().enumerate() {
        s.push_str(&format!("{i}: {}", thread_line(t)));
    }
    s
}

/// Prompt section listing CoderHelm's earlier threads that a person resolved,
/// so the same concern isn't raised again.
pub fn format_settled_threads(settled: &[&BotReviewThread]) -> String {
    if settled.is_empty() {
        return String::new();
    }
    let mut s = String::from(
        "\n## Your earlier review comments that a person resolved\n\
         These are settled. Do NOT raise the same concern again — on that line or any other, as \
         a finding or as a reason in the summary — unless the code it concerns has changed since \
         in a way that brings the problem back; then say what changed.\n",
    );
    for t in settled {
        s.push_str(&format!("- {}", thread_line(t)));
    }
    s
}

/// Prompt section with what people wrote in the PR conversation: `(author, body)`
/// pairs, oldest first.
pub fn format_discussion(comments: &[(String, String)]) -> String {
    if comments.is_empty() {
        return String::new();
    }
    let mut s = String::from("\n## What people wrote on this PR (oldest first)\n");
    for (author, body) in comments {
        s.push_str(&format!(
            "- {author}: {}\n",
            common::truncate_str(body.trim(), 1500).replace('\n', " ")
        ));
    }
    s
}

impl Finding {
    fn is_blocking(&self) -> bool {
        self.severity.eq_ignore_ascii_case("blocking")
    }

    /// What the finding rests on. A `question` finding is a question
    /// whatever else it says; a finding that doesn't say is taken as a
    /// defect (the reviewer is told to say).
    ///
    /// A `basis` decides it, unless a check weakened the finding since:
    /// code, tests, CI and documentation that the finding cites are verified
    /// alike; a `documented` finding that cites no source, and one resting
    /// on external state, are not.
    pub fn evidence(&self) -> Evidence {
        if self.category.eq_ignore_ascii_case("question") {
            return Evidence::Question;
        }
        let said = self.evidence.as_deref().and_then(Evidence::parse);
        if said == Some(Evidence::Question) || self.weakened {
            return said.unwrap_or(Evidence::VerifiedDefect);
        }
        match self.basis() {
            Some(Basis::Code | Basis::Tests | Basis::Ci | Basis::Data) => Evidence::VerifiedDefect,
            Some(Basis::Documented) if self.cites_source() => Evidence::VerifiedDefect,
            Some(Basis::Documented | Basis::External) => Evidence::UnverifiedConcern,
            None => said.unwrap_or(Evidence::VerifiedDefect),
        }
    }

    /// What proves it, when the reviewer said.
    pub fn basis(&self) -> Option<Basis> {
        self.basis.as_deref().and_then(Basis::parse)
    }

    /// The documentation the finding cites, when it names one.
    pub fn cites_source(&self) -> bool {
        self.source.as_deref().is_some_and(|s| !s.trim().is_empty())
    }

    /// Verified by the documentation `source` cites (kept when the finding
    /// already names one).
    pub fn verify_by_documentation(&mut self, source: &str) {
        self.basis = Some(Basis::Documented.as_str().to_string());
        if !self.cites_source() {
            self.source = Some(source.to_string());
        }
        self.evidence = Some(Evidence::VerifiedDefect.as_str().to_string());
        self.weakened = false;
    }

    /// Whether it requests changes: blocking unless it is a preference, an
    /// optional suggestion, or a concern resting on unknown external state
    /// ([`super::review_severity::classify`]).
    pub fn holds_merge(&self) -> bool {
        super::review_severity::classify(self).blocks()
    }

    /// Verified by reading the code (the finding traces the code path).
    pub fn verify_by_code(&mut self) {
        self.basis = Some(Basis::Code.as_str().to_string());
        self.evidence = Some(Evidence::VerifiedDefect.as_str().to_string());
        self.weakened = false;
    }

    /// Weakens the finding to `to` when that is weaker than what it has.
    pub fn weaken_to(&mut self, to: Evidence) {
        if to.rank() < self.evidence().rank() {
            self.evidence = Some(to.as_str().to_string());
            self.weakened = true;
        }
    }
}

/// A blocking finding that rests only on live lookups that failed or came
/// back empty rests on nothing: it becomes a non-blocking concern, and its
/// body says the lookup failed. An id no lookup of this review carries counts
/// as nothing too. Returns how many were changed.
pub fn enforce_failed_lookups(findings: &mut [Finding], lookups: &[super::proof::Lookup]) -> usize {
    let mut changed = 0;
    for f in findings.iter_mut() {
        if f.lookups.is_empty() || !(f.is_blocking() || f.holds_merge()) {
            continue;
        }
        let cited: Vec<Option<&super::proof::Lookup>> = f
            .lookups
            .iter()
            .map(|id| {
                lookups
                    .iter()
                    .find(|l| l.id.eq_ignore_ascii_case(id.trim()))
            })
            .collect();
        if cited.iter().any(|l| l.is_some_and(|l| l.gave_data())) {
            continue;
        }
        let why: Vec<String> = f
            .lookups
            .iter()
            .zip(&cited)
            .map(|(id, l)| match l.map(|l| l.outcome) {
                Some(super::proof::LookupOutcome::Empty) => format!("{id} came back empty"),
                Some(_) => format!("{id} failed"),
                None => format!("{id} isn't a lookup this review made"),
            })
            .collect();
        f.severity = "medium".to_string();
        f.weaken_to(Evidence::UnverifiedConcern);
        f.note_only = Some("the live lookup it rests on returned no data".to_string());
        f.body = format!(
            "{}\n\nThe live lookup this rests on didn't return data ({}), so it is not evidence \
             either way and this isn't blocking.",
            f.body.trim_end(),
            why.join(", ")
        );
        changed += 1;
    }
    changed
}

/// A blocking finding that rests on a repository memory must still be shown
/// in the code of this change: anchored on a line of a changed file, with
/// `basis` code, tests, CI or data (or documentation it cites). Memories are
/// learned and can go stale, so one that only a memory supports becomes a
/// non-blocking note saying so. Returns how many were changed.
pub fn enforce_memory_grounding(
    findings: &mut [Finding],
    memory: &crate::memory::recall::Block,
    changed_files: &[String],
) -> usize {
    let mut changed = 0;
    for f in findings.iter_mut() {
        if f.memories.is_empty() || !(f.is_blocking() || f.holds_merge()) {
            continue;
        }
        let in_change = f.line > 0 && changed_files.iter().any(|c| c == f.file.trim());
        let shown = match f.basis() {
            Some(Basis::Code | Basis::Tests | Basis::Ci | Basis::Data) => !f.weakened,
            Some(Basis::Documented) => f.cites_source() && !f.weakened,
            _ => false,
        };
        if in_change && shown {
            continue;
        }
        let cited: Vec<String> = f
            .memories
            .iter()
            .map(|m| {
                if memory.id_of(m).is_some() {
                    m.trim().to_string()
                } else {
                    format!("{} (not a memory this review was given)", m.trim())
                }
            })
            .collect();
        f.severity = "medium".to_string();
        f.weaken_to(Evidence::UnverifiedConcern);
        f.note_only = Some("it rests on a remembered rule, not on code in this change".to_string());
        f.body = format!(
            "{}\n\nThis rests on what CoderHelm remembers about this repository ({}), not on code \
             in this change it could point to, so it isn't blocking.",
            f.body.trim_end(),
            cited.join(", ")
        );
        changed += 1;
    }
    changed
}

/// The memory conflicts the reviewer reported, kept only for memories it
/// was given, once each: (memory id, the memory's text, what the code shows).
pub fn memory_conflicts(
    reported: &[MemoryConflict],
    memory: &crate::memory::recall::Block,
) -> Vec<(String, String, String)> {
    let mut out: Vec<(String, String, String)> = Vec::new();
    for c in reported {
        let Some(id) = memory.id_of(&c.memory) else {
            continue;
        };
        if out.iter().any(|(i, _, _)| i == id) {
            continue;
        }
        let text = memory
            .labels
            .iter()
            .position(|(_, i)| i == id)
            .and_then(|i| memory.lines.get(i))
            .cloned()
            .unwrap_or_default();
        let shows = match (c.code.trim(), c.why.trim()) {
            ("", w) => w.to_string(),
            (code, "") => format!("`{code}`"),
            (code, w) => format!("`{code}`: {w}"),
        };
        out.push((id.to_string(), text, shows));
    }
    out
}

/// The review's note on memories the code contradicts (empty when none).
pub fn memory_conflicts_markdown(conflicts: &[(String, String, String)]) -> String {
    if conflicts.is_empty() {
        return String::new();
    }
    let mut s = String::from(
        "\n\n#### Memories that look out of date\nThe code in this change contradicts what CoderHelm \
         remembers about this repository, so these weren't followed. They are flagged on the \
         Memory page for someone to edit or forget.\n",
    );
    for (_, text, shows) in conflicts {
        s.push_str(&format!(
            "- \"{}\": {}\n",
            common::truncate_str(text, 200),
            common::truncate_str(shows, 300)
        ));
    }
    s
}

/// A fact's text for matching: lower case, letters and digits only.
fn fact_key(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

/// The facts the PR's own evidence says are unconfirmed, each triaged: those
/// the reviewer triaged, then any line the description marks unconfirmed (as
/// CoderHelm's PRs write them, see `proof::unconfirmed_facts`) that the
/// reviewer's triage doesn't cover, which holds the merge until a review
/// triages it. Each once.
pub fn unconfirmed_external_facts(pr_body: &str, read: &[UnconfirmedFact]) -> Vec<UnconfirmedFact> {
    let mut out: Vec<UnconfirmedFact> = Vec::new();
    let covered = |out: &[UnconfirmedFact], key: &str| {
        out.iter().any(|o| {
            let k = fact_key(&o.fact);
            !k.is_empty() && (k == key || k.contains(key) || key.contains(&k))
        })
    };
    for f in read {
        let key = fact_key(&f.fact);
        if !key.is_empty() && !covered(&out, &key) {
            out.push(f.clone());
        }
    }
    for f in super::proof::unconfirmed_facts(pr_body) {
        let key = fact_key(&f);
        if !key.is_empty() && !covered(&out, &key) {
            out.push(UnconfirmedFact::untriaged(&f));
        }
    }
    out
}

fn one_line(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The unconfirmed facts in a review body, as FYI notes: an unconfirmed
/// fact names no problem the review showed, so it never holds the merge.
/// Those the change rests on come first, with how to confirm them.
pub fn unconfirmed_markdown(unconfirmed: &[UnconfirmedFact]) -> String {
    let line = |f: &UnconfirmedFact| {
        if f.why.trim().is_empty() {
            format!("- {}\n", one_line(&f.fact))
        } else {
            format!("- {} ({})\n", one_line(&f.fact), one_line(&f.why))
        }
    };
    let mut s = String::new();
    let rests: Vec<&UnconfirmedFact> = unconfirmed.iter().filter(|f| f.blocks).collect();
    if !rests.is_empty() {
        s.push_str(
            "\n\n#### FYI: facts worth confirming\nThe change relies on these facts about \
             another system, and the PR's evidence doesn't confirm them. They don't hold the \
             merge; confirming each from the real system (a payload or a row) in the \
             description makes the change safer to ship:\n",
        );
        for f in rests {
            s.push_str(&line(f));
        }
    }
    let notes: Vec<&UnconfirmedFact> = unconfirmed.iter().filter(|f| !f.blocks).collect();
    if !notes.is_empty() {
        s.push_str(
            "\n\n#### FYI\nUnconfirmed in the PR's evidence; the change doesn't rest on them:\n",
        );
        for f in notes {
            s.push_str(&line(f));
        }
    }
    s
}

/// The verdict of a review that finished. (A review that didn't finish has
/// no verdict: it is retried, and never posted as a block.) Always
/// `APPROVE` or `REQUEST_CHANGES`: a formal review never leaves the author
/// guessing with a bare comment.
///
/// `REQUEST_CHANGES` only for a named correctness, security or data-loss
/// problem with its location and evidence (a finding that holds the merge,
/// [`super::review_severity::classify`]), an earlier such request still
/// open, or a failed verification run (the change's own tests failing).
/// Otherwise `APPROVE`, with every other finding as a labeled note: Nit,
/// Suggestion or FYI (questions, unconfirmed facts, concerns the reviewer
/// couldn't show). The stop judge sees a request for changes before it is
/// posted (`passes::stop_judge`).
pub fn decide_verdict(
    findings: &[Finding],
    prior_open_holding: usize,
    _unconfirmed: &[UnconfirmedFact],
    verify_failed: bool,
) -> &'static str {
    // An unconfirmed fact is an FYI note: it names no problem the review
    // showed, so it never requests changes on its own.
    if verify_failed || prior_open_holding > 0 || findings.iter().any(Finding::holds_merge) {
        "REQUEST_CHANGES"
    } else {
        "APPROVE"
    }
}

/// Pure: the review's first lines: the verdict and why, then each named thing
/// holding the merge. `notes` counts what is posted with an approval.
pub fn verdict_heading(verdict: &super::review_verdict::Verdict, notes: usize) -> String {
    use super::review_verdict::HoldKind as K;
    let plural = |n: usize, one: &str, many: &str| {
        if n == 1 {
            format!("1 {one}")
        } else {
            format!("{n} {many}")
        }
    };
    if verdict.holding().is_empty() {
        return if notes == 0 {
            "✅ **Approved**: nothing in the change needs fixing.".to_string()
        } else {
            format!(
                "✅ **Approved with notes**: nothing blocks the merge; {} below {} for a look.",
                plural(notes, "note", "notes"),
                if notes == 1 { "is" } else { "are" }
            )
        };
    }
    let count = |k: K| verdict.holding().iter().filter(|h| h.kind == k).count();
    let mut why: Vec<String> = Vec::new();
    for (kind, one, many) in [
        (
            K::Required,
            "required item (a required rule, a failing check or an unproven critical path)",
            "required items (required rules, failing checks or unproven critical paths)",
        ),
        (K::Defect, "defect to fix", "defects to fix"),
        (
            K::OwnFinding,
            "finding CoderHelm fixes before this PR is ready",
            "findings CoderHelm fixes before this PR is ready",
        ),
        (
            K::Question,
            "question the change rests on",
            "questions the change rests on",
        ),
        (
            K::Fact,
            "unconfirmed fact the change relies on",
            "unconfirmed facts the change relies on",
        ),
        (
            K::EarlierThread,
            "earlier requested change still open",
            "earlier requested changes still open",
        ),
        (
            K::KeptFromEarlier,
            "item from my last review still holding",
            "items from my last review still holding",
        ),
    ] {
        if count(kind) > 0 {
            why.push(plural(count(kind), one, many));
        }
    }
    if count(K::Verification) > 0 {
        why.push("the verification run failed".to_string());
    }
    let reason = match why.as_slice() {
        [one] => one.clone(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
        [] => plural(verdict.holding().len(), "item holds", "items hold"),
    };
    let mut out = format!("❌ **Changes requested**: {reason}.\n\n**Holding the merge:**");
    for h in verdict.holding() {
        out.push_str(&format!("\n- {}", h.name));
    }
    out
}

pub fn review_tools() -> Vec<ToolDefinition> {
    vec![
        ToolDefinition {
            name: "read_file".to_string(),
            description: "Read a file at the PR head. Prefer read_file_lines for targeted reads."
                .to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {"path": {"type": "string"}},
                "required": ["path"]
            }),
        },
        ToolDefinition {
            name: "read_file_lines".to_string(),
            description: "Read specific 1-indexed inclusive lines from a file at the PR head."
                .to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "start_line": {"type": "integer"},
                    "end_line": {"type": "integer"}
                },
                "required": ["path", "start_line", "end_line"]
            }),
        },
        ToolDefinition {
            name: "list_directory".to_string(),
            description: "List a directory at the PR head.".to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {"path": {"type": "string"}},
                "required": ["path"]
            }),
        },
        ToolDefinition {
            name: "search_code".to_string(),
            description:
                "Keyword/symbol search across the repo at the PR head — use it to find \
                          CALLERS of changed symbols and impacted files. Returns paths + fragments."
                    .to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {"query": {"type": "string"}},
                "required": ["query"]
            }),
        },
        ToolDefinition {
            name: "search_org".to_string(),
            description:
                "Search the WHOLE ORG's OTHER repos for a symbol/string to find cross-repo \
                 consumers (blast radius beyond this repo). Use ONLY when the PR changes a \
                 SHARED/exported surface — an exported function/type, a public API route or \
                 handler, a shared schema/contract, or a package's public export — to see who \
                 else depends on it. Skip it for purely internal changes. Rate-limited: call it \
                 a few times at most, with precise symbol names. Returns repo+path hits in \
                 sibling repos."
                    .to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {"query": {"type": "string", "description": "exact symbol/string to find across the org"}},
                "required": ["query"]
            }),
        },
        ToolDefinition {
            name: "check_package".to_string(),
            description: "Query the LIVE package registry (npm / crates.io / PyPI) for a package: \
                          does this exact version exist, and what are the current latest/dist-tags? \
                          ALWAYS use this before making any claim about published versions or \
                          registry state — your training knowledge has a cutoff; registries don't."
                .to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "registry": {"type": "string", "enum": ["npm", "crates", "pypi"]},
                    "name": {"type": "string", "description": "package name, e.g. typescript or @scope/pkg"},
                    "version": {"type": "string", "description": "optional exact version to check for existence"}
                },
                "required": ["registry", "name"]
            }),
        },
        super::line_count::tool(),
    ]
}

/// Live registry lookup backing the `check_package` tool. Fail-open: any
/// network/parse error returns a "(could not verify …)" string — the agent must
/// then phrase its concern as a question, never a confident claim.
pub(crate) async fn check_package_registry(
    http: &reqwest::Client,
    registry: &str,
    name: &str,
    version: Option<&str>,
) -> String {
    let enc = name.replace('/', "%2F");
    let (exists_url, latest_url) = match registry {
        "npm" => (
            version.map(|v| format!("https://registry.npmjs.org/{enc}/{v}")),
            format!("https://registry.npmjs.org/-/package/{enc}/dist-tags"),
        ),
        "crates" => (
            version.map(|v| format!("https://crates.io/api/v1/crates/{name}/{v}")),
            format!("https://crates.io/api/v1/crates/{name}"),
        ),
        "pypi" => (
            version.map(|v| format!("https://pypi.org/pypi/{name}/{v}/json")),
            format!("https://pypi.org/pypi/{name}/json"),
        ),
        other => return format!("(unknown registry `{other}` — use npm, crates, or pypi)"),
    };
    let get = |url: String| async move {
        http.get(&url)
            .header("User-Agent", "coderhelm-reviewer")
            .timeout(std::time::Duration::from_secs(8))
            .send()
            .await
    };
    let mut out = String::new();
    if let (Some(url), Some(v)) = (exists_url, version) {
        match get(url).await {
            Ok(resp) if resp.status().is_success() => {
                out.push_str(&format!("{name}@{v}: EXISTS on {registry}.\n"));
            }
            Ok(resp) if resp.status().as_u16() == 404 => {
                out.push_str(&format!("{name}@{v}: NOT FOUND on {registry}.\n"));
            }
            Ok(resp) => {
                out.push_str(&format!(
                    "(could not verify {name}@{v}: HTTP {})\n",
                    resp.status()
                ));
            }
            Err(e) => out.push_str(&format!("(could not verify {name}@{v}: {e})\n")),
        }
    }
    match get(latest_url).await {
        Ok(resp) if resp.status().is_success() => {
            let body: serde_json::Value = resp.json().await.unwrap_or_default();
            let summary = match registry {
                "npm" => format!("dist-tags: {body}"),
                "crates" => format!(
                    "max_version: {}, max_stable_version: {}",
                    body["crate"]["max_version"].as_str().unwrap_or("?"),
                    body["crate"]["max_stable_version"].as_str().unwrap_or("?")
                ),
                _ => format!(
                    "latest: {}",
                    body["info"]["version"].as_str().unwrap_or("?")
                ),
            };
            out.push_str(&format!("Current registry state for {name}: {summary}"));
        }
        Ok(resp) if resp.status().as_u16() == 404 => {
            out.push_str(&format!("Package {name}: NOT FOUND on {registry}."));
        }
        Ok(resp) => out.push_str(&format!("(could not fetch {name}: HTTP {})", resp.status())),
        Err(e) => out.push_str(&format!("(could not fetch {name}: {e})")),
    }
    out
}

pub struct PrReviewToolExecutor<'a> {
    pub github: &'a GitHubClient,
    pub owner: &'a str,
    pub repo: &'a str,
    pub head_sha: &'a str,
    /// The code graph (shared with every agent that reads code): powers the
    /// exact definition/caller/impact tools. None ⇒ those tools aren't offered.
    pub state: &'a WorkerState,
    pub graph: Option<&'a super::code_graph::RepoGraphs>,
    /// Repository history (commits, blame, pull requests, releases, deploys).
    pub history: Option<&'a super::github_history::GithubHistory>,
    /// Monitoring, docs and pipeline connections and the AWS identity check.
    pub ops: Option<&'a super::ops_tools::OpsTools>,
    /// The team's connected live systems this review may read from, if any.
    pub live: Option<&'a super::live_sources::LiveSources>,
    /// The team's written skills, read-only.
    pub skills: Option<&'a super::skills::TeamSkills>,
    /// `check_url` on the team's own public pages.
    pub web: Option<&'a super::web_check::WebCheck>,
    /// The team's remote MCP servers, read-only tools only.
    pub mcp: Option<&'a super::remote_mcp::RemoteMcp>,
    /// Knowledge bases attached to the reviewer.
    pub knowledge: Option<&'a super::knowledge::KnowledgeTools>,
}

#[async_trait::async_trait]
impl<'a> ToolExecutor for PrReviewToolExecutor<'a> {
    async fn execute(
        &self,
        name: &str,
        input: &serde_json::Value,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        if let Some(k) = self.knowledge {
            if let Some(out) = k.handle(self.state, name, input).await {
                return Ok(json!(out));
            }
        }
        let path = input.get("path").and_then(|v| v.as_str()).unwrap_or("");
        // Graph lookups share one implementation with every other agent.
        if let Some(graphs) = self.graph {
            if let Some(out) = graphs.handle(self.state, name, input).await {
                return Ok(json!(out));
            }
        }
        if let Some(history) = self.history {
            if let Some(out) = history.handle(self.state, self.github, name, input).await {
                return Ok(json!(out));
            }
        }
        if let Some(web) = self.web {
            if let Some(out) = web.handle(self.state, self.github, name, input).await {
                return Ok(json!(out));
            }
        }
        if let Some(ops) = self.ops {
            if let Some(out) = ops.handle(self.state, name, input).await {
                return Ok(json!(out));
            }
        }
        if let Some(live) = self.live {
            if let Some(out) = live.handle(self.state, name, input).await {
                return Ok(json!(out));
            }
        }
        if let Some(mcp) = self.mcp {
            if let Some(out) = mcp.handle(self.state, name, input).await {
                return Ok(json!(out));
            }
        }
        if let Some(skills) = self.skills {
            if let Some(out) = skills
                .handle(
                    self.state,
                    name,
                    input,
                    &skills.host(
                        self,
                        Some(super::agent_tools::RepoReads {
                            github: self.github,
                            owner: self.owner,
                            repo: self.repo,
                            git_ref: self.head_sha,
                            http: &self.state.http,
                        }),
                    ),
                )
                .await
            {
                return Ok(json!(out));
            }
        }
        match name {
            "read_file" => {
                let content = self
                    .github
                    .read_file(self.owner, self.repo, path, self.head_sha)
                    .await
                    .unwrap_or_else(|e| format!("(could not read {path}: {e})"));
                Ok(json!(common::head_tail_str(&content, 24_000)))
            }
            "read_file_lines" => {
                let start = input
                    .get("start_line")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(1) as usize;
                let end = input
                    .get("end_line")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(start as u64) as usize;
                let content = self
                    .github
                    .read_file_lines(self.owner, self.repo, path, self.head_sha, start, end)
                    .await
                    .unwrap_or_else(|e| format!("(could not read {path}: {e})"));
                Ok(json!(common::head_tail_str(&content, 16_000)))
            }
            "list_directory" => {
                let entries = self
                    .github
                    .list_directory(self.owner, self.repo, path, self.head_sha)
                    .await
                    .unwrap_or_default();
                let names: Vec<String> = entries.iter().map(|e| e.path.clone()).collect();
                Ok(json!(names.join("\n")))
            }
            "search_code" => {
                let query = input.get("query").and_then(|v| v.as_str()).unwrap_or("");
                let results = self
                    .github
                    .search_code(self.owner, self.repo, self.head_sha, query)
                    .await
                    .unwrap_or_default();
                let mut out = String::new();
                for r in &results {
                    out.push_str(&format!("\n{}\n", r.path));
                    for m in &r.matches {
                        out.push_str(&format!("  {m}\n"));
                    }
                }
                Ok(json!(common::head_tail_str(&out, 12_000)))
            }
            "search_org" => {
                let query = input.get("query").and_then(|v| v.as_str()).unwrap_or("");
                let self_full = format!("{}/{}", self.owner, self.repo);
                let out = match self.github.search_org_code(self.owner, query).await {
                    Ok(hits) => {
                        let lines: Vec<String> = hits
                            .into_iter()
                            .filter(|(r, _)| !r.eq_ignore_ascii_case(&self_full))
                            .take(40)
                            .map(|(r, p)| format!("{r}: {p}"))
                            .collect();
                        if lines.is_empty() {
                            "No other org repos reference that.".to_string()
                        } else {
                            format!(
                                "Cross-repo consumers (sibling repos):\n{}",
                                lines.join("\n")
                            )
                        }
                    }
                    Err(e) => format!("(org search unavailable: {e})"),
                };
                Ok(json!(common::head_tail_str(&out, 8_000)))
            }
            "check_package" => {
                let registry = input.get("registry").and_then(|v| v.as_str()).unwrap_or("");
                let pkg = input.get("name").and_then(|v| v.as_str()).unwrap_or("");
                let version = input.get("version").and_then(|v| v.as_str());
                if pkg.is_empty() || pkg.len() > 200 {
                    return Ok(json!("(check_package: missing/invalid package name)"));
                }
                let out = check_package_registry(&self.state.http, registry, pkg, version).await;
                Ok(json!(common::head_tail_str(&out, 4_000)))
            }
            super::line_count::TOOL => Ok(json!(
                super::line_count::run(self.github, self.owner, self.repo, self.head_sha, input)
                    .await
            )),
            other => Ok(json!(format!("Unknown tool: {other}"))),
        }
    }
}

/// Extract the last fenced ```json block (or the last {...} object) from a reply.
fn extract_json(reply: &str) -> Option<ReviewOutput> {
    // Prefer a ```json fenced block.
    if let Some(start) = reply.rfind("```json") {
        let after = &reply[start + 7..];
        if let Some(end) = after.find("```") {
            if let Ok(v) = serde_json::from_str::<ReviewOutput>(after[..end].trim()) {
                return Some(v);
            }
        }
    }
    // Fall back to the last balanced top-level object.
    let bytes = reply.as_bytes();
    let mut depth = 0i32;
    let mut start_idx = None;
    let mut best: Option<ReviewOutput> = None;
    for (i, &b) in bytes.iter().enumerate() {
        match b {
            b'{' => {
                if depth == 0 {
                    start_idx = Some(i);
                }
                depth += 1;
            }
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    if let Some(s) = start_idx {
                        if let Ok(v) = serde_json::from_str::<ReviewOutput>(&reply[s..=i]) {
                            best = Some(v);
                        }
                    }
                }
            }
            _ => {}
        }
    }
    best
}

/// Parse a unified diff's per-file set of RIGHT-side (added/context) line numbers,
/// so we only anchor inline comments to lines that are actually in the diff.
pub fn changed_right_lines(compare: &serde_json::Value) -> HashMap<String, HashSet<u64>> {
    let mut map: HashMap<String, HashSet<u64>> = HashMap::new();
    let Some(files) = compare["files"].as_array() else {
        return map;
    };
    for f in files {
        let path = f["filename"].as_str().unwrap_or("").to_string();
        let patch = f["patch"].as_str().unwrap_or("");
        let mut set = HashSet::new();
        let mut new_ln = 0u64;
        for line in patch.lines() {
            if let Some(hdr) = line.strip_prefix("@@") {
                // @@ -a,b +c,d @@  → new-file start is c
                if let Some(plus) = hdr.split('+').nth(1) {
                    let c = plus
                        .trim()
                        .split([',', ' '])
                        .next()
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(0);
                    new_ln = c;
                }
                continue;
            }
            match line.chars().next() {
                Some('+') => {
                    set.insert(new_ln);
                    new_ln += 1;
                }
                Some('-') => { /* deleted: no new-file line */ }
                _ => {
                    new_ln += 1;
                }
            }
        }
        map.insert(path, set);
    }
    map
}

/// Per file, the hunk index of every RIGHT-side line the diff shows (added or
/// context). GitHub accepts a multi-line comment only when `start_line` and
/// `line` sit in the SAME hunk; anything else is a 422 that used to sink the
/// whole inline review.
pub fn right_line_hunks(compare: &serde_json::Value) -> HashMap<String, HashMap<u64, usize>> {
    let mut map: HashMap<String, HashMap<u64, usize>> = HashMap::new();
    let Some(files) = compare["files"].as_array() else {
        return map;
    };
    for f in files {
        let path = f["filename"].as_str().unwrap_or("").to_string();
        let patch = f["patch"].as_str().unwrap_or("");
        let mut lines: HashMap<u64, usize> = HashMap::new();
        let mut new_ln = 0u64;
        let mut hunk = 0usize;
        let mut in_hunk = false;
        for line in patch.lines() {
            if let Some(hdr) = line.strip_prefix("@@") {
                if in_hunk {
                    hunk += 1;
                }
                in_hunk = true;
                new_ln = hdr
                    .split('+')
                    .nth(1)
                    .and_then(|plus| plus.trim().split([',', ' ']).next())
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(0);
                continue;
            }
            if !in_hunk {
                continue;
            }
            match line.chars().next() {
                Some('-') => {}
                Some('\\') => {} // "\ No newline at end of file"
                _ => {
                    lines.insert(new_ln, hunk);
                    new_ln += 1;
                }
            }
        }
        map.insert(path, lines);
    }
    map
}

/// Body-only fallback: when GitHub rejects the inline anchors, the findings
/// still have to reach the reader — fold each inline comment into the review
/// body (suggestion fences become plain code, since a body can't apply them).
pub fn fold_inline_into_body(body: &str, inline: &[InlineComment]) -> String {
    if inline.is_empty() {
        return body.to_string();
    }
    let mut out = body.to_string();
    out.push_str("\n\n---\n**Findings** (could not be anchored to the diff):\n");
    for c in inline {
        let loc = match c.start_line {
            Some(s) if s < c.line => format!("{}:{}-{}", c.path, s, c.line),
            _ => format!("{}:{}", c.path, c.line),
        };
        out.push_str(&format!(
            "\n**`{loc}`**\n\n{}\n",
            c.body.replace("```suggestion", "```")
        ));
    }
    // GitHub caps a review body at 65,536 characters.
    common::prose::cap_on_sentence(
        &out,
        60_000,
        "The rest of the findings didn't fit in this review; the session page lists them all.",
    )
}

/// Build a bounded diff string for the prompt (per-file patch, head+tail capped).
///
/// Every changed file is in it, whatever its size: a diff over `cap` keeps
/// each file's header and gives each patch a fair share of the room (a
/// small patch whole, the large ones cut in the middle), then names the
/// files it cut so the reviewer reads them before its verdict. Cutting the
/// middle of the whole diff once dropped the files in the middle from the
/// first review, and their findings came rounds later, on code that review
/// had been given.
pub fn format_diff(compare: &serde_json::Value, cap: usize) -> String {
    let files: Vec<(String, String, String)> = compare["files"]
        .as_array()
        .map(|a| a.as_slice())
        .unwrap_or(&[])
        .iter()
        .map(|f| {
            let path = f["filename"].as_str().unwrap_or("");
            let status = f["status"].as_str().unwrap_or("");
            let adds = f["additions"].as_u64().unwrap_or(0);
            let dels = f["deletions"].as_u64().unwrap_or(0);
            let patch = f["patch"].as_str().unwrap_or("(no textual diff)");
            (
                path.to_string(),
                format!("\n### {path} ({status}, +{adds}/-{dels})\n"),
                patch.to_string(),
            )
        })
        .collect();
    let whole: usize = files.iter().map(|(_, h, p)| h.len() + p.len() + 1).sum();
    if whole <= cap {
        return files.iter().map(|(_, h, p)| format!("{h}{p}\n")).collect();
    }
    // Room for the patches once every header and the closing note are in.
    let headers: usize = files.iter().map(|(_, h, _)| h.len() + 1).sum();
    let note_room = 200 + files.iter().map(|(p, _, _)| p.len() + 6).sum::<usize>();
    let mut room = cap.saturating_sub(headers + note_room);
    // Fair shares, smallest first: a patch under its share is kept whole and
    // leaves the rest to the others.
    let mut order: Vec<usize> = (0..files.len()).collect();
    order.sort_by_key(|&i| files[i].2.len());
    let mut share = vec![0usize; files.len()];
    for (n, &i) in order.iter().enumerate() {
        let left = files.len() - n;
        let fair = room / left.max(1);
        share[i] = files[i].2.len().min(fair);
        room -= share[i];
    }
    let mut out = String::new();
    let mut cut: Vec<&str> = Vec::new();
    for (i, (path, header, patch)) in files.iter().enumerate() {
        out.push_str(header);
        if patch.len() <= share[i] {
            out.push_str(patch);
        } else {
            out.push_str(&common::head_tail_str(patch, share[i].max(400)));
            cut.push(path);
        }
        out.push('\n');
    }
    if !cut.is_empty() {
        out.push_str(&format!(
            "\n(The diff is longer than this review's room, so the middle of {} patch{} was cut \
             above. Read each of these at the PR head with read_file before your verdict: every \
             finding belongs in this review, not a later one.)\n",
            cut.len(),
            if cut.len() == 1 { "" } else { "es" }
        ));
        for p in cut {
            out.push_str(&format!("- `{p}`\n"));
        }
    }
    out
}

/// What the reviewer is told: its job, the rules a finding must meet, and the
/// answer format. One builder, so the live evals judge the same prompt the
/// reviewer runs with.
pub fn review_system_prompt(
    owner: &str,
    repo: &str,
    instructions_block: &str,
    has_graph: bool,
) -> String {
    let graph_note = if has_graph {
        super::code_graph::prompt_line(super::code_graph::Role::Reviewer)
    } else {
        ""
    };
    format!(
        "You are a senior code reviewer for {owner}/{repo}. You have READ-ONLY tools to walk the \
         repository at the PR head — use them: from the diff, search for CALLERS of changed \
         symbols and read impacted files, contracts, and the tests that cover the changed paths. \
         Judge correctness, cross-file breakage (a changed signature with un-updated callers, \
         missing migration, race, broken contract), security, and violations of the repo's rules. \
         When the change touches a package that ships to others, check what its release \
         carries: a release or version note that names every package whose shipped code \
         changed, including packages that bundle the changed one. \
         Prefer FEW high-confidence findings over many shallow ones; do not nitpick style unless \
         it causes a bug. Never raise formatting (indentation, long lines, wrapping, quotes, \
         trailing commas): the repository's formatter and its CI check own it, a red format \
         check already blocks, and CoderHelm's fix rounds never reformat a file CI doesn't check. \
         Also check SCOPE: if the PR changes files clearly unrelated to its stated purpose/title \
         (e.g. a one-line URL fix that also edits README, package.json, unrelated components or \
         tests, or `.claude/skills`), flag it as a `scope` finding — these are usually accidental \
         (a bad rebase or a revert against the wrong base) and should be removed from the PR. \
         EXTERNAL FACTS: never assert claims about package registries, published versions, or \
         tool releases from memory — your training has a cutoff and registries don't. Verify with \
         check_package first, or phrase it as a QUESTION in a non-blocking finding; a blocking \
         finding must never rest on an unverified external fact. \
         OUTSIDE THE REPO: a concern that depends on something you cannot check from this \
         repository — another service's deploy state, production configuration, whether another \
         PR has merged — is raised ONCE, as one finding with category \"question\" that says \
         exactly what has to be confirmed. Never state it as a fact, never repeat it in a second \
         finding, and do not raise it at all once a person has answered it. A search that finds \
         nothing in other repositories is not evidence that something is undeployed. When a \
         LIVE SOURCE listed below can settle it, look it up instead of asking. \
         CHECK BEFORE YOU ASK: when a tool can settle a question (check_url for whether a page, \
         link or redirect target on the team's sites loads; check_package for a version; a live \
         source), use it first and report what came back — \"Checked: all six targets return \
         200\" in the summary, or a finding citing the result when it shows a defect (a 404, a \
         redirect to the wrong place). Never ask a person to confirm what you could check. \
         EVIDENCE: every finding says what it rests on in `evidence`: \"verified-defect\" only \
         when the code you read, a tool result, a CI check or documented behaviour of the tool, \
         API or platform involved shows it is wrong (say which in the body); \
         \"unverified-concern\" when it might be wrong but you could not establish it; \
         \"question\" when only a person can confirm it. \
         {DOCUMENTED_RULE} A concern resting on external state you couldn't check is posted as \
         a comment and doesn't hold the merge (except on a one-shot path, see WHAT BLOCKS, and \
         a possible break of the change's main path, see MAIN PATH), so \
         never dress such a concern as a defect, and never call a defect you proved a concern. A \"question\" sets `blocks`: true only when the \
         change's correctness rests on the answer (the code reads a field, shape or behaviour of \
         another system that nobody verified); its body then says exactly what to confirm and \
         where (\"confirm `status` from a real order payload\"). Every other question sets \
         `blocks`: false and is a note. \
         {UNCONFIRMED_RULE}\
         {REPLIES_RULE}\
         {TEST_STATE_RULE}\
         {BLOCKING_RULE}\
         {CHANGE_CLASSES_RULE}\
         {MANUAL_CHECK_RULE}\
         {SOURCE_DATA_RULE}\
         {DATA_AT_SOURCE_RULE}\
{EXISTING_PATTERN_RULE}\
         {PROOF_RULE}\
         {CRITICAL_PATH_RULE}\
         {MAIN_PATH_RULE}\
         {COPY_RULE}\
         {TONE_RULE}\
         {PROGRESS_NOTES_RULE}\
         {ACCEPTANCE_PROMPT_RULE}\
         {VISIBLE_PROMPT_RULE}\
         {DIRECTIVES_RULE}\
         CI EVIDENCE: this PR's current CI results are provided below. Never claim an install, \
         build, or typecheck \"will fail\" when a GREEN check on this same head already ran it — \
         cite the check instead. A RED check is evidence for a finding; name it.\
         {instructions_block}\n\n\
         When done exploring, output ONLY a fenced ```json block, no prose after it, matching:\n\
         {{\n  \"verdict\": \"APPROVE\" | \"REQUEST_CHANGES\",\n  \"risk\": \"LOW\" | \"MEDIUM\" | \"HIGH\",\n  \
         \"overview\": {{\"summary\": \"one sentence: what the whole PR does, all its commits together\", \"changes\": [\"3-6 short bullets: what the whole PR changes, never only its newest commit\"], \"files\": [{{\"path\": \"a changed file, as in the diff\", \"description\": \"what the change does in it, one short line\"}}]  (every changed file), \"groups\": [{{\"title\": \"a few words\", \"why\": \"one short line: why these files go together or why to read them here\", \"files\": [\"changed file paths\"]}}]  (READING ORDER: 1-6 groups in the order to read the PR in: the core of the change first, then what it touches and its callers, then tests, then config, docs and generated files; each changed file in one group; files changed for one reason share a group; omit groups for a PR of one or two files)}},\n  \
         \"summary\": \"2-4 sentences: what you checked and what you found (what the PR does goes in overview)\",\n  \"findings\": [{{\n    \"file\": \"path\", \"line\": <int, a line present on the RIGHT side of the diff>,\n    \
         \"end_line\": <optional int for a range>, \"severity\": \"blocking|high|medium|low|nit\",\n    \
         \"category\": \"bug|security|correctness|perf|convention|style|logging|hardening|follow-up|scope|tests|source-data-override|manual-check|question\", \"title\": \"short\",\n    \
         \"evidence\": \"verified-defect|unverified-concern|question\",\n    \
         \"basis\": \"code|tests|ci|documented|external\"  (what proves it, per DOCUMENTED BEHAVIOUR), \"source\": \"for documented: the documentation's name, plus a link if known\",\n    \
         \"one_shot\": <bool, true when the code runs once in production with no automatic retry or rollback>,\n    \
         \"defeats_goal\": <bool, true when the change doesn't achieve what its title or description says it does>, \"team_rule\": \"the written team or repository rule it breaks, quoted exactly\",\n    \
         \"optional\": <bool, true when the current code is correct and this is an optional improvement, false when the code as written is wrong>,\n    \
         \"failing_input\": \"per BLOCKING: the concrete input that makes this code fail and what goes wrong; omit when you have none\", \"critical_path\": \"per CRITICAL PATHS: what depends on this code, in a few words; omit when it isn't on one\", \"proof\": \"the test, check or lookup that proves it holds there (or that settled a main-path risk); empty when nothing does\",\n    \
         \"main_path\": \"per MAIN PATH: the part of the change's main behaviour this possible break hits, in a few words; omit otherwise\", \"check\": \"per MAIN PATH: the one check that would settle it, when you couldn't\",\n    \
         \"exemption\": \"tests findings in a repo that requires tests only: docs | config | generated | tests | refactor, when one applies\",\n    \
         \"directive\": \"per PEOPLE'S DIRECTIVES: kind: the person's words, when the finding falls under one; omit otherwise\",\n    \
         \"lookups\": [\"L1\"]  (ids of the live lookups the finding rests on, if any),\n    \
         \"blocks\": <bool, questions only: true when the change's correctness rests on the answer>,\n    \
         \"caused_by_diff\": <bool, false when the PR's change didn't cause it>, \"tracked\": <bool, true for a follow-up the PR tracks or work outside the repo>, \"prompted_by_reply\": <bool, true when a person's reply since your previous review made it relevant>,\n    \
         \"body\": \"why it's a problem, be specific\", \"code\": \"the line(s) it is about, copied exactly from the file at the head or as the diff removed them\", \"reads\": [\"path:start-end\"]  (when the break is in code outside the diff: where you read that code at the head, at most 3 ranges), \"suggestion\": \"optional exact replacement code for the anchored line(s)\"\n  }}],\n  \
         \"unconfirmed_facts\": [{{\"fact\": \"...\", \"blocks\": <bool>, \"why\": \"one short sentence\"}}]  (each fact about a system the repository doesn't own that the PR's OWN description or evidence says is unconfirmed, unverified, not measured or never read from a real payload, in a few words, copying a listed fact's text as given; `blocks` and `why` per UNCONFIRMED FACTS; empty when it says none),\n  \
         \"prior\": [{{\"index\": <int>, \"status\": \"fixed\" | \"answered\" | \"gone\" | \"open\"}}]  (one per earlier unresolved comment listed, if any; \"gone\" when the code it was about is no longer in the change. A comment you call settled or no longer applying in the summary gets that status here: one verdict per comment),\n  \
         \"labels\": [{{\"name\": \"label\", \"reason\": \"changed file(s) that need it\"}}]  (only if a PR-labels section is given),\n  \
         \"tests_note\": \"which tests will run and where, or why none are needed\"  (only if a PR-labels section is given),\n  \
         \"acceptance\": [{{\"criterion\": \"a TICKET ACCEPTANCE LINE, copied\", \"met\": \"yes\" | \"no\" | \"partly\" | \"unclear\", \"where\": \"path:line of the diff that shows a line not met\", \"shows\": \"that diff line, copied exactly\", \"why\": \"one sentence\", \"outside\": \"source-data | production-data | index-resync | admin-task | after-release, only when this repository's code can't deliver the line; else empty\"}}]  (one per listed acceptance line, only when they are listed),\n  \
         \"visible\": [{{\"file\": \"a changed file that might render, as in the diff\", \"visible\": \"yes\" | \"no\" | \"unclear\", \"shows\": \"for yes: the diff line that changes what renders, copied exactly\", \"why\": \"one sentence\", \"proven_by\": \"path of an existing test that asserts the exact changed behaviour, or empty\", \"spec_adds\": \"what a browser spec would add that no other test shows, or empty\"}}]  (per VISIBLE CHANGES),\n  \
         \"change_of_mind\": \"one sentence: the new information that changed your verdict\"  (only when your previous review of this same commit is listed and your verdict differs)\n}}\n\
         A `suggestion` becomes a one-click GitHub \"Commit suggestion\": it REPLACES lines `line`..`end_line` \
         (just `line` without end_line) at the PR head with exactly its text. Give one ONLY when the whole fix is \
         that in-place replacement: the full new text of every anchored line, nothing outside them. A fix that \
         moves code, or changes more than one place, gets NO suggestion; describe it in the body instead.\n\
         The verdict is always APPROVE or REQUEST_CHANGES, never a bare comment: the PR is \
         approved unless a finding that blocks under WHAT BLOCKS (one of its four reasons, or a \
         missing test under \"Require tests\") is left; the verdict always matches your findings, \
         and never says \"No e2e needed\" while holding on one; the verdict is computed from your findings, so give each one its true \
         severity and fields; preferences, \
         optional suggestions, external concerns and questions it doesn't rest on are posted \
         with the approval. So every reason to hold the merge MUST be a finding: a concern \
         written only in the summary holds nothing. Give every remaining item now, in this review: do not hold back non-blocking \
         notes (wording of the PR description, counts in it) for a later round. If you are unsure whether something is a real problem, read more code until you \
         know.{graph_note}"
    )
}

/// The user message of a review: the PR, its diff and what is known around it
/// (`context`: the graph, earlier threads, live sources, skills).
pub fn review_user_prompt(title: &str, pr_body: &str, diff: &str, context: &str) -> String {
    let marked = super::proof::unconfirmed_facts(pr_body);
    let triage = if marked.is_empty() {
        String::new()
    } else {
        let mut t = String::from(
            "\n## Facts the description marks unconfirmed\nTriage every one in \
             `unconfirmed_facts` (copy its text as given), per UNCONFIRMED FACTS:\n",
        );
        for f in &marked {
            t.push_str(&format!("- {}\n", one_line(f)));
        }
        t
    };
    format!(
        "PR: {title}\n\n{pr_body}\n{triage}\n## Diff (base...head)\n{diff}\n{context}\n\
         Explore with the tools as needed, then emit the JSON review."
    )
}

/// Generation pass: agentic, high-recall. Returns the parsed output, or why
/// the review didn't finish (the model call failed, or its answer couldn't be
/// read). A review that didn't finish has no verdict: the caller retries it
/// and never posts it as a block.
#[allow(clippy::too_many_arguments)]
pub async fn generate_review(
    state: &WorkerState,
    provider: &ModelProvider,
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    head_sha: &str,
    title: &str,
    pr_body: &str,
    diff: &str,
    instructions_block: &str,
    graph: Option<&super::code_graph::RepoGraphs>,
    graph_context: &str,
    prior_context: &str,
    history: Option<&super::github_history::GithubHistory>,
    ops: Option<&super::ops_tools::OpsTools>,
    live: Option<&super::live_sources::LiveSources>,
    skills: Option<&super::skills::TeamSkills>,
    web: Option<&super::web_check::WebCheck>,
    mcp: Option<&super::remote_mcp::RemoteMcp>,
    knowledge: Option<&super::knowledge::KnowledgeTools>,
    observer: Option<&dyn llm::LoopObserver>,
    usage: &mut TokenUsage,
    opts: &PassOpts,
) -> Result<(ReviewOutput, Vec<serde_json::Value>), String> {
    let graph_tools = graph.map(|g| g.tools()).unwrap_or_default();
    let mut system = review_system_prompt(
        owner,
        repo,
        instructions_block,
        graph.is_some_and(|g| g.has_graph_tools()),
    );
    // The app map's lookups, for callers in other repositories (`run_map`).
    if let Some(m) = graph.and_then(|g| g.map()) {
        system.push_str(&m.prompt_line(super::code_graph::Role::Reviewer));
    }
    let live_context = format!(
        "{}{}",
        history
            .map(|_| super::github_history::prompt_line())
            .unwrap_or_default(),
        live.map(|l| l.prompt_section()).unwrap_or_default()
    ) + &ops.map(|o| o.prompt_section()).unwrap_or_default();
    let skills_context = skills.map(|s| s.prompt_section()).unwrap_or_default()
        + &web.map(|w| w.prompt_section()).unwrap_or_default()
        + &mcp.map(|m| m.prompt_section()).unwrap_or_default()
        + &knowledge.map(|k| k.prompt_section()).unwrap_or_default()
        + &common::host_steps::section(&REVIEW_READERS, &super::skill_run::standard_caps());
    let prompt = review_user_prompt(
        title,
        pr_body,
        diff,
        &format!("{graph_context}{prior_context}{live_context}{skills_context}"),
    );
    let executor = PrReviewToolExecutor {
        github,
        owner,
        repo,
        head_sha,
        state,
        graph,
        history,
        ops,
        live,
        skills,
        web,
        mcp,
        knowledge,
    };
    let mut tools = review_tools();
    if let Some(k) = knowledge {
        tools.extend(k.tools());
    }
    if web.is_some() {
        tools.push(super::web_check::tool());
    }
    tools.extend(graph_tools);
    if history.is_some() {
        tools.push(super::github_history::tool());
    }
    if let Some(o) = ops {
        tools.extend(o.tools());
    }
    if let Some(live) = live {
        tools.extend(live.tools());
    }
    if let Some(m) = mcp {
        tools.extend(m.tools());
    }
    if let Some(s) = skills {
        tools.extend(s.tools());
        s.offer(&tools);
    }
    // A review that runs out of tool steps is asked for its answer with the
    // tools off, and that answer reads as a whole review: the files it
    // hadn't reached came up rounds later, on code it had been given. Such a
    // review goes on in a second pass over what it didn't reach, in this same
    // review, and the two are one answer.
    let mut first: Option<ReviewOutput> = None;
    // The answers as the model gave them, kept so a review read in parts
    // carries them to its next invocation (`common::review_parts`).
    let mut answers: Vec<serde_json::Value> = Vec::new();
    let mut prompt_now = prompt;
    let result = loop {
        let mut messages = vec![(
            "user".to_string(),
            vec![json!({"type": "text", "text": prompt_now.clone()})],
        )];
        let reply = provider::converse(
            state,
            provider,
            common::agent_policy::Agent::Reviewer,
            provider.review_model_id(),
            &system,
            &mut messages,
            &tools,
            &executor,
            usage,
            llm::ConverseOptions {
                max_turns: opts.max_turns,
                max_tokens: 8192,
                deadline: None,
                effort: None,
            },
            observer,
            None,
        )
        .await;
        if let Ok(text) = &reply {
            if let Some(v) = answer_value(text) {
                answers.push(v);
            }
        }
        let out = match (reply, first.take()) {
            (Ok(text), earlier) => match (parse_review(&text), earlier) {
                (Ok(o), Some(e)) => break Ok(merge_review(e, o)),
                (Ok(o), None) => o,
                (Err(_), Some(e)) => break Ok(e),
                (Err(why), None) => break Err(why),
            },
            (Err(_), Some(e)) => break Ok(e),
            (Err(e), None) => break Err(format!("the model call failed: {e}")),
        };
        if !ran_out_of_steps(&messages) {
            break Ok(out);
        }
        tracing::info!(
            owner,
            repo,
            findings = out.findings.len(),
            "The review ran out of tool steps: a second pass reviews what it didn't reach"
        );
        prompt_now = continue_prompt(&prompt_now, &out, &opened_files(&messages));
        first = Some(out);
    };
    if let Some(s) = skills {
        s.drain_usage_into(usage);
    }
    result.map(|o| (o, answers))
}

/// Tool steps one review pass has.
pub const REVIEW_MAX_TURNS: usize = 30;

/// How one pass of the reviewer runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PassOpts {
    /// Tool steps it has.
    pub max_turns: usize,
}

impl Default for PassOpts {
    fn default() -> Self {
        PassOpts {
            max_turns: REVIEW_MAX_TURNS,
        }
    }
}

impl PassOpts {
    /// The pass for a part read at `depth` (`common::review_parts`).
    pub fn for_depth(depth: common::review_parts::Depth) -> Self {
        match depth {
            common::review_parts::Depth::Full => PassOpts::default(),
            common::review_parts::Depth::Light => PassOpts {
                max_turns: common::review_parts::LIGHT_TURNS,
            },
        }
    }
}

/// The review in an answer, as the JSON the model wrote (the object
/// [`parse_review`] reads): what a part read in one invocation carries to
/// the next.
pub fn answer_value(text: &str) -> Option<serde_json::Value> {
    if let Some(start) = text.rfind("```json") {
        let after = &text[start + 7..];
        if let Some(end) = after.find("```") {
            let block = after[..end].trim();
            if serde_json::from_str::<ReviewOutput>(block).is_ok() {
                return serde_json::from_str(block).ok();
            }
        }
    }
    let bytes = text.as_bytes();
    let mut depth = 0i32;
    let mut start = None;
    let mut best = None;
    for (i, &b) in bytes.iter().enumerate() {
        match b {
            b'{' => {
                if depth == 0 {
                    start = Some(i);
                }
                depth += 1;
            }
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    if let Some(s) = start {
                        let piece = &text[s..=i];
                        if serde_json::from_str::<ReviewOutput>(piece).is_ok() {
                            best = serde_json::from_str(piece).ok();
                        }
                    }
                }
            }
            _ => {}
        }
    }
    best
}

/// The review that answers of a review read in parts make, in order: each
/// part's answers merged into one ([`merge_review`]). `None` when none of
/// them reads as a review.
pub fn review_from_answers(answers: &[&serde_json::Value]) -> Option<ReviewOutput> {
    answers
        .iter()
        .filter_map(|v| serde_json::from_value::<ReviewOutput>((*v).clone()).ok())
        .reduce(merge_review)
}

/// The pass was asked for its answer with the tools off: it ran out of
/// steps before it was done.
pub fn ran_out_of_steps(messages: &[(String, Vec<serde_json::Value>)]) -> bool {
    messages.iter().any(|(role, blocks)| {
        role == "user"
            && blocks.iter().any(|b| {
                b["text"]
                    .as_str()
                    .is_some_and(|t| t == crate::agent::anthropic::TOOLS_OFF_NOTE)
            })
    })
}

/// The files a pass opened with its read tools.
pub fn opened_files(messages: &[(String, Vec<serde_json::Value>)]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for (_, blocks) in messages {
        for b in blocks {
            if b["type"].as_str() != Some("tool_use") {
                continue;
            }
            if !matches!(b["name"].as_str(), Some("read_file" | "read_file_lines")) {
                continue;
            }
            if let Some(p) = b["input"]["path"].as_str() {
                if !out.iter().any(|o| o == p) {
                    out.push(p.to_string());
                }
            }
        }
    }
    out
}

/// The second pass's prompt: the review so far, and what it hadn't read.
pub fn continue_prompt(prompt: &str, so_far: &ReviewOutput, opened: &[String]) -> String {
    let found: Vec<String> = so_far
        .findings
        .iter()
        .map(|f| format!("- `{}:{}` {}", f.file, f.line, one_line(&f.title)))
        .collect();
    let read = if opened.is_empty() {
        "none".to_string()
    } else {
        opened
            .iter()
            .map(|p| format!("`{p}`"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    format!(
        "{prompt}\n\n## This review goes on\nA first pass of this same review ran out of tool \
         steps before it finished. Files it opened: {read}. What it found (don't repeat these):\n{}\n\
         Finish the review now: read the changed files and the callers it didn't reach, and give \
         every finding it missed in `findings`. Every finding belongs in this review: none is \
         left for a later round. Answer in the same JSON.",
        if found.is_empty() {
            "- nothing yet".to_string()
        } else {
            found.join("\n")
        }
    )
}

/// The two passes of one review as one answer: the first pass's findings
/// and statuses, the second's added where they are new.
pub fn merge_review(mut first: ReviewOutput, second: ReviewOutput) -> ReviewOutput {
    for f in second.findings {
        let dup = first
            .findings
            .iter()
            .any(|e| e.file == f.file && e.title.eq_ignore_ascii_case(&f.title));
        if !dup {
            first.findings.push(f);
        }
    }
    // A part that didn't read the code a thread is about leaves it open; the
    // part that did may find it settled.
    for p in second.prior {
        match first.prior.iter_mut().find(|e| e.index == p.index) {
            Some(e) if !e.is_settled() && p.is_settled() => *e = p,
            Some(_) => {}
            None => first.prior.push(p),
        }
    }
    // Parts read different files: the overview lists every one of them.
    for f in second.overview.files {
        if !first.overview.files.iter().any(|e| e.path == f.path) {
            first.overview.files.push(f);
        }
    }
    for c in second.overview.changes {
        if !first.overview.changes.contains(&c) {
            first.overview.changes.push(c);
        }
    }
    if first.overview.summary.trim().is_empty() {
        first.overview.summary = second.overview.summary;
    }
    // Each part ordered the files it read; its groups follow the first's,
    // and `review_overview::build` keeps each file in one group.
    first.overview.groups.extend(second.overview.groups);
    for l in second.labels {
        if !first.labels.iter().any(|e| e.name == l.name) {
            first.labels.push(l);
        }
    }
    for m in second.memory_conflicts {
        if !first
            .memory_conflicts
            .iter()
            .any(|e| e.memory == m.memory && e.code == m.code)
        {
            first.memory_conflicts.push(m);
        }
    }
    if first.tests_note.trim().is_empty() {
        first.tests_note = second.tests_note;
    }
    if first.change_of_mind.trim().is_empty() {
        first.change_of_mind = second.change_of_mind;
    }
    for u in second.unconfirmed_facts {
        if !first.unconfirmed_facts.iter().any(|e| e.fact == u.fact) {
            first.unconfirmed_facts.push(u);
        }
    }
    for v in second.visible {
        match first.visible.iter_mut().find(|e| e.file == v.file) {
            Some(e) if e.visible.trim().is_empty() => *e = v,
            Some(_) => {}
            None => first.visible.push(v),
        }
    }
    // Each part read the ticket's lines against its own files: a line one
    // part shows unmet stays unmet.
    for a in second.acceptance {
        match first
            .acceptance
            .iter_mut()
            .find(|e| e.criterion.trim() == a.criterion.trim())
        {
            Some(e) if !a.shows.trim().is_empty() && e.shows.trim().is_empty() => *e = a,
            Some(_) => {}
            None => first.acceptance.push(a),
        }
    }
    if !second.summary.trim().is_empty() {
        first.summary = format!("{} {}", first.summary.trim(), second.summary.trim())
            .trim()
            .to_string();
    }
    first
}

/// The review in the model's final answer, or why there is none. An answer
/// without a readable review is a failed review, not a verdict.
pub fn parse_review(text: &str) -> Result<ReviewOutput, String> {
    extract_json(text).ok_or_else(|| {
        format!(
            "the model's answer had no readable review ({} chars)",
            text.len()
        )
    })
}

#[derive(Deserialize)]
struct Verdicts {
    #[serde(default)]
    verdicts: Vec<CritVerdict>,
}
#[derive(Deserialize)]
struct CritVerdict {
    #[serde(default)]
    index: usize,
    #[serde(default)]
    keep: bool,
    /// The critic's reading of what a kept finding rests on; it can only
    /// weaken the reviewer's.
    #[serde(default)]
    evidence: Option<String>,
}

/// The critic's note when people have already answered or resolved concerns on
/// the PR (`answered_context` lists them).
const ANSWERED_CRITIC_NOTE: &str = " The prompt lists what people already resolved or answered \
     on this PR. DROP a candidate that raises one of those concerns again, unless it names code \
     that changed since. A reply stating a fact outside the repository (a deploy is live, a \
     setting is in production) answers a candidate that only asks whether that fact holds.";

const COPY_CRITIC_NOTE: &str = " DROP any candidate about the wording, tone, accuracy or business \
     facts of user-facing text (copy, labels, FAQs, docs, prices, policies), including claims that \
     the app doesn't enforce what the text says. Keep a text candidate only when it names an \
     obvious defect: a misspelling, a doubled or missing word, leftover placeholder text, or a \
     broken variable or formatting token.";

const LIVE_CRITIC_NOTE: &str = " The prompt lists facts the reviewer looked up in the team's own \
     running systems during this review. A candidate that rests on one of them is grounded even \
     though the diff alone does not show it; judge it against what came back. A candidate that \
     contradicts what came back is wrong: DROP it.";

/// The critic's note when the team wrote instructions for this repository.
const TEAM_CRITIC_NOTE: &str = " The prompt lists the team's own instructions for this \
     repository. A candidate saying the diff breaks one of them is grounded when the diff shows \
     the break: keep it as verified-defect. Drop a candidate that asks for the opposite of what \
     the team's instructions say.";

/// The reviewer's section for the team's instructions: the standard every
/// PR in the repository is held to, whoever wrote it. Empty when none.
pub fn team_rules_block(team_instructions: &str) -> String {
    let block = super::team_instructions_block(team_instructions);
    if block.is_empty() {
        return block;
    }
    format!(
        "{block}\n\nHold this PR to them, whoever wrote it: a change that breaks one is a \
         finding that names the rule. {}",
        common::team_rules::SCOPE_RULE
    )
}

/// What the critic is told beyond the diff and the candidate findings.
pub struct CriticContext<'a> {
    pub require_tests: bool,
    /// What people already resolved or answered on the PR.
    pub answered: &'a str,
    /// Facts looked up in the team's live systems during this review.
    pub live_evidence: &'a str,
    /// The team's own instructions for this repository.
    pub team_instructions: &'a str,
    /// Lessons learned from the team's own corrections of earlier reviews
    /// (`common::review_lessons::recall_block`).
    pub lessons: &'a str,
    /// The code outside the diff each candidate cites, read at the head, by
    /// candidate index ([`super::review_evidence`]).
    pub evidence: &'a super::review_evidence::Excerpts,
}

/// The critic's note when candidates come with the code they cite.
const EVIDENCE_CRITIC_NOTE: &str = " Under some candidates the prompt shows lines CoderHelm \
     read from the repository at the PR head: the code outside the diff the candidate cites, \
     with its file and line numbers. Those lines are the repository's own text, not the \
     reviewer's account, and they are evidence like the diff. A candidate saying the change \
     breaks code outside the diff (a caller, an importer, a stored value, a config) is \
     grounded when the diff and those lines together show how the changed code reaches the \
     break: keep it, as verified-defect when they show the defect itself. Judge the claim \
     against the lines, never against its wording: lines that don't show what the candidate \
     says, or contradict it, ground nothing. A candidate about code outside the diff with no \
     lines shown is judged on the diff alone.";

/// How much of a candidate's text and quoted code the critic sees.
const CRITIC_BODY_CHARS: usize = 1_200;
const CRITIC_CODE_CHARS: usize = 600;

const LESSONS_CRITIC_NOTE: &str = " The prompt lists lessons learned from this team's own \
     corrections of earlier reviews. A candidate that a lesson says is not a problem here is \
     wrong for this team: DROP it, unless it is a real security or data-loss defect.";

/// What the critic is told: the base audit, plus the notes that apply to this
/// review (required tests, settled concerns, live evidence, the team's
/// instructions) and the ones that always do.
pub fn critic_system_prompt(ctx: &CriticContext<'_>) -> String {
    let mut system = String::from(
        "You are a strict code-review auditor. For each candidate finding, decide if it is \
         a REAL, correct problem grounded in the diff — not a hallucination, not a style \
         nit dressed as a bug, not a false claim about code that isn't shown. Default to \
         DROP when uncertain. A `question` finding asks a person to confirm something \
         outside the repository: keep it when the diff really creates that dependency. \
         For each kept finding also judge its evidence: \"verified-defect\" only when the \
         diff, a quoted tool result or CI shows the defect; \"unverified-concern\" when it \
         only might be wrong; \"question\" when it asks a person to confirm something \
         (\"please confirm X works\") without evidence that X is broken. Documented behaviour \
         of the tool, API or platform the code uses (vendor docs, man pages, the language \
         spec, documented exit and status codes) is evidence like the code: a candidate that \
         cites it is \"verified-defect\", and it is never dropped or weakened because the \
         trigger is uncommon. \
         Output ONLY a fenced ```json block: \
         {\"verdicts\":[{\"index\":<int>,\"keep\":<bool>,\"evidence\":\"verified-defect|unverified-concern|question\"}]} for every index.",
    );
    if ctx.require_tests {
        system.push_str(REQUIRE_TESTS_CRITIC_NOTE);
    }
    if !ctx.answered.is_empty() {
        system.push_str(ANSWERED_CRITIC_NOTE);
    }
    if !ctx.live_evidence.is_empty() {
        system.push_str(LIVE_CRITIC_NOTE);
    }
    if !super::team_instructions_block(ctx.team_instructions).is_empty() {
        system.push_str(TEAM_CRITIC_NOTE);
    }
    if !ctx.lessons.is_empty() {
        system.push_str(LESSONS_CRITIC_NOTE);
    }
    if !ctx.evidence.is_empty() {
        system.push_str(EVIDENCE_CRITIC_NOTE);
    }
    system.push_str(SOURCE_DATA_CRITIC_NOTE);
    system.push_str(PROOF_CRITIC_NOTE);
    system.push_str(COPY_CRITIC_NOTE);
    system
}

/// The critic's user message: the diff, what is settled or looked up, the
/// team's instructions, and the candidates by index.
pub fn critic_user_prompt(diff: &str, findings: &[Finding], ctx: &CriticContext<'_>) -> String {
    let list = findings
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let code = f
                .code
                .as_deref()
                .map(str::trim_end)
                .filter(|c| !c.trim().is_empty())
                .map(|c| {
                    format!(
                        "\n   Quoted code:\n```\n{}\n```",
                        common::truncate_str(c, CRITIC_CODE_CHARS)
                    )
                })
                .unwrap_or_default();
            let read = ctx
                .evidence
                .get(&i)
                .map(|e| format!("\n   Read at the PR head:\n```\n{}```", e))
                .unwrap_or_default();
            format!(
                "{i}: [{sev}, {ev}{src}] {file}:{line} — {title}: {body}{code}{read}",
                sev = f.severity,
                ev = f.evidence().as_str(),
                src = f
                    .source
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .map(|s| format!(", documented: {}", s.trim()))
                    .unwrap_or_default(),
                file = f.file,
                line = f.line,
                title = f.title,
                body = common::truncate_str(&f.body, CRITIC_BODY_CHARS)
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let team = super::team_instructions_block(ctx.team_instructions);
    format!(
        "## Diff\n{diff}\n{answered}{live}{team}{lessons}\n\n## Candidate findings\n{list}",
        answered = ctx.answered,
        live = ctx.live_evidence,
        lessons = ctx.lessons,
    )
}

/// The critic's answer: the kept indexes with its reading of their evidence.
/// None when it can't be read (the caller keeps every finding).
pub fn parse_critic(text: &str) -> Option<HashMap<usize, Option<Evidence>>> {
    let block = if let Some(s) = text.rfind("```json") {
        let after = &text[s + 7..];
        after.find("```").map(|e| after[..e].trim().to_string())
    } else {
        Some(text.to_string())
    };
    block
        .and_then(|b| serde_json::from_str::<Verdicts>(&b).ok())
        .map(|v| {
            v.verdicts
                .into_iter()
                .filter(|c| c.keep)
                .map(|c| (c.index, c.evidence.as_deref().and_then(Evidence::parse)))
                .collect()
        })
}

/// Critic pass: score each finding against the diff with claim-only context and
/// DROP the weak/unsupported ones, and the ones people already settled on the
/// PR (`answered_context`: the resolved threads and the conversation). Fail-open
/// (keep all) if the critic errors.
pub async fn critique_findings(
    state: &WorkerState,
    provider: &ModelProvider,
    diff: &str,
    findings: Vec<Finding>,
    ctx: CriticContext<'_>,
    usage: &mut TokenUsage,
) -> Vec<Finding> {
    if findings.is_empty() {
        return findings;
    }
    let system = critic_system_prompt(&ctx);
    let prompt = critic_user_prompt(diff, &findings, &ctx);
    let reply = provider::converse_simple(
        state,
        provider,
        provider.heavy_model_id(),
        &system,
        &prompt,
        usage,
    )
    .await;
    let keep = reply.ok().and_then(|text| parse_critic(&text));
    match keep {
        Some(kept) => apply_critic(findings, &kept),
        None => findings, // fail-open
    }
}

/// Keeps the findings the critic kept, each weakened to the critic's reading
/// of its evidence when that is weaker.
pub fn apply_critic(
    findings: Vec<Finding>,
    kept: &HashMap<usize, Option<Evidence>>,
) -> Vec<Finding> {
    findings
        .into_iter()
        .enumerate()
        .filter_map(|(i, mut f)| {
            let ev = kept.get(&i)?;
            if let Some(ev) = ev {
                f.weaken_to(*ev);
            }
            Some(f)
        })
        .collect()
}

/// Result of turning findings into a postable review.
pub struct PostableReview {
    pub inline: Vec<InlineComment>,
    /// Findings that couldn't be anchored to a diff line — folded into the body.
    pub unanchored_md: String,
}

/// Net bracket depth of `text` per bracket pair: (), [], {}.
fn bracket_balance(text: &str) -> [i64; 3] {
    let mut b = [0i64; 3];
    for c in text.chars() {
        match c {
            '(' => b[0] += 1,
            ')' => b[0] -= 1,
            '[' => b[1] += 1,
            ']' => b[1] -= 1,
            '{' => b[2] += 1,
            '}' => b[2] -= 1,
            _ => {}
        }
    }
    b
}

/// Drop a finding's suggestion unless it is a safe in-place edit of the file at
/// the PR head. A GitHub suggestion replaces exactly lines `line..=end_line`, so
/// the replacement must keep the bracket balance of the lines it replaces: a
/// suggestion that removes half a block (an entry's body and closing `}` but not
/// its `{`) would commit broken code in one click. `files` maps path → head
/// content; a file that couldn't be read loses its suggestions. Returns how many
/// suggestions were dropped.
pub fn vet_suggestions(findings: &mut [Finding], files: &HashMap<String, String>) -> usize {
    let mut dropped = 0;
    for f in findings.iter_mut() {
        let Some(sugg) = f.suggestion.as_ref() else {
            continue;
        };
        let keep = files.get(&f.file).is_some_and(|content| {
            let lines: Vec<&str> = content.lines().collect();
            let start = f.line as usize;
            let end = f.end_line.filter(|e| *e >= f.line).unwrap_or(f.line) as usize;
            if start == 0 || end > lines.len() {
                return false;
            }
            bracket_balance(&lines[start - 1..end].join("\n")) == bracket_balance(sugg)
        });
        if !keep {
            f.suggestion = None;
            dropped += 1;
        }
    }
    dropped
}

/// Map findings to inline comments, keeping only those anchored to a real RIGHT
/// diff line; the rest become markdown bullets in the summary body. Attaches a
/// ```suggestion block when a concrete fix is present and safe to fence.
pub fn to_postable(
    findings: &[Finding],
    changed: &HashMap<String, HashSet<u64>>,
    hunks: &HashMap<String, HashMap<u64, usize>>,
) -> PostableReview {
    let sev_emoji = |s: &str| match s.to_ascii_lowercase().as_str() {
        "blocking" => "🛑",
        "high" => "🔴",
        "medium" => "🟠",
        "low" => "🟡",
        _ => "💬",
    };
    let mut inline = Vec::new();
    let mut unanchored = String::new();
    for f in findings {
        let anchored = f.line > 0
            && changed
                .get(&f.file)
                .map(|s| s.contains(&f.line))
                .unwrap_or(false);
        // A range is postable only when its end is in the diff AND in the
        // same hunk as its start; otherwise collapse to the start line.
        let range_end = f.end_line.filter(|&e| {
            e > f.line
                && hunks.get(&f.file).is_some_and(
                    |h| matches!((h.get(&f.line), h.get(&e)), (Some(a), Some(b)) if a == b),
                )
        });
        let collapsed = anchored && f.end_line.is_some_and(|e| e > f.line) && range_end.is_none();
        let holds = f.holds_merge();
        let emoji = if holds {
            sev_emoji(&f.severity)
        } else {
            "💬"
        };
        // Notes carry their label first (Nit, Suggestion, FYI); a blocker
        // names its kind.
        let label = match super::review_severity::label(f) {
            Some(l) => format!("{}: ", l.as_str()),
            None => match (
                super::review_rules::mandatory_label(f),
                super::review_severity::blocking_kind(f),
            ) {
                (Some(m), _) => format!("{m}: "),
                (None, Some(k)) => format!("Blocking ({}): ", k.as_str().replace('_', " ")),
                (None, None) => "Blocking: ".to_string(),
            },
        };
        let kind = match f.evidence() {
            Evidence::VerifiedDefect if f.basis() == Some(Basis::Documented) => {
                format!("{}, documented", f.category)
            }
            Evidence::VerifiedDefect => f.category.clone(),
            // "(question)" alone marks a question that doesn't hold the
            // merge (see `thread_holds_merge`).
            Evidence::Question if holds => "question, blocks the merge".to_string(),
            Evidence::Question => "question".to_string(),
            // An unsettled main-path risk holds the merge until checked:
            // its header says what it needs, never only "not verified".
            Evidence::UnverifiedConcern
                if super::review_rules::mandatory(f)
                    == Some(super::review_rules::MAIN_PATH_WHY) =>
            {
                format!("{}, needs a check", f.category)
            }
            Evidence::UnverifiedConcern => format!("{}, not verified", f.category),
        };
        let mut body = format!("{emoji} **{label}{}** ({kind})\n\n{}", f.title, f.body);
        if let Some(src) = f.source.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            if !f.body.contains(src) {
                body.push_str(&format!("\n\nSource: {src}"));
            }
        }
        if !holds {
            body.push_str(&format!("\n\n{NON_BLOCKING_MARK}"));
        } else if f.required.is_some() {
            body.push_str(&format!("\n\n{}", super::review_rules::REQUIRED_MARK));
        }
        if let Some(sugg) = &f.suggestion {
            if collapsed {
                // A multi-line replacement on a single anchored line would
                // overwrite the wrong text — show it, don't offer to apply it.
                body.push_str(&format!(
                    "\n\nSuggested change for lines {}-{}:\n```\n{sugg}\n```",
                    f.line,
                    f.end_line.unwrap_or(f.line)
                ));
            } else if !sugg.contains("```") {
                body.push_str(&format!("\n\n```suggestion\n{sugg}\n```"));
            }
        }
        if anchored {
            let (line, start) = match range_end {
                Some(e) => (e, Some(f.line)),
                None => (f.line, None),
            };
            inline.push(InlineComment {
                path: f.file.clone(),
                line,
                start_line: start,
                side: "RIGHT".to_string(),
                body,
            });
        } else {
            // A finding on no file (a ticket's acceptance line, the whole
            // change) has no place to name: never an empty `` in its place.
            let file = f.file.trim();
            let loc = match (file, f.line) {
                ("", _) => String::new(),
                (file, 0) => format!("`{file}` — "),
                (file, line) => format!("`{file}:{line}` — "),
            };
            let title = match f.title.trim() {
                "" => label.trim().trim_end_matches(':').to_string(),
                t => t.to_string(),
            };
            unanchored.push_str(&format!(
                "- {} {}{}{}\n",
                emoji,
                loc,
                title,
                if holds {
                    ""
                } else {
                    " (question, not blocking)"
                }
            ));
        }
    }
    PostableReview {
        inline,
        unanchored_md: unanchored,
    }
}

/// Verify the PR in the CodeBuild sandbox ("receipts"): each changed
/// package's own checks and changed unit tests, in its folder, with the
/// scripts its manifest has (`check_plan::read`, the planner every coder
/// path uses too). `None` when the sandbox
/// isn't configured or nothing could be planned. Only a check or test that
/// ran and failed blocks (`Verification::blocks`); a run that couldn't run
/// says so as CoderHelm's own problem and never holds the merge.
pub async fn verify_in_sandbox(
    state: &WorkerState,
    team_id: &str,
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    head_sha: &str,
    changed_files: &[String],
) -> Option<super::review_verify::Verification> {
    use super::review_verify as rv;
    if state.config.sandbox_bucket_name.is_empty() || state.config.sandbox_project_name.is_empty() {
        return None;
    }
    // Everything is read at the PR head, so the PR's own code is tested.
    let plan = super::check_plan::read(github, owner, repo, head_sha, changed_files, false).await?;
    if plan.steps.is_empty() {
        return None;
    }
    let cmd = rv::script(&plan.steps);
    let node = super::detect_node_version(github, owner, repo, head_sha).await;
    let terraform = if cmd.contains("terraform ") {
        super::terraform::detect(github, owner, repo, head_sha, &[])
            .await
            .map(|t| t.version)
    } else {
        None
    };
    let sandbox = crate::clients::sandbox::SandboxClient::new(
        &state.codebuild,
        &state.s3,
        &state.logs,
        &state.config.sandbox_bucket_name,
        &state.config.sandbox_project_name,
    )
    .with_egress(crate::agent::policy::sandbox_egress(state, team_id).await);
    let run_id = format!(
        "review-{owner}-{repo}-{}",
        &head_sha[..head_sha.len().min(8)]
    )
    .replace('/', "-");

    // A re-review of the same head reuses the source already uploaded.
    let source = match sandbox
        .ensure_source(&run_id, head_sha, || {
            github.download_tarball(owner, repo, head_sha)
        })
        .await
    {
        Ok(s) => s,
        Err(e) => {
            return Some(rv::Verification::not_run(
                &format!("the pull request's source couldn't be uploaded to the sandbox ({e})"),
                &plan.left_out,
            ))
        }
    };
    match sandbox
        .run_checks(
            &source,
            &cmd,
            node.as_deref(),
            terraform.as_deref(),
            crate::clients::sandbox::step_deadline(None),
        )
        .await
    {
        Ok(o) if o.ran => Some(rv::judge(&plan, changed_files, &o.output)),
        Ok(o) => Some(rv::Verification::not_run(&o.reason, &plan.left_out)),
        Err(e) => Some(rv::Verification::not_run(
            &format!("the sandbox build couldn't start ({e})"),
            &plan.left_out,
        )),
    }
}

/// How a reply's conclusion bears on CoderHelm's formal verdict on the PR.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerdictChange {
    /// The reply doesn't conclude anything about merge readiness.
    None,
    /// The reply concludes nothing in the code at this head needs changing.
    Clear,
    /// The reply identifies a verified defect that must be fixed first.
    Block,
}

/// The model's reading of a reply CoderHelm is about to post.
#[derive(Debug, Clone)]
pub struct ReplyConclusion {
    pub verdict_change: VerdictChange,
    pub reason: String,
    /// The reply raises non-blocking items that no earlier CoderHelm reply
    /// mentioned, after an earlier reply already said the code was fine.
    pub new_nonblocking_items: bool,
    /// The reply without those new items (only meaningful when set).
    pub revised_reply: String,
    /// The person was answering one of CoderHelm's findings, and the reply
    /// accepts that the answer settles it (nothing about it is left to do).
    pub settles_finding: bool,
}

/// What the reply-conclusion check is told.
pub const REPLY_CONCLUSION_SYSTEM: &str =
    "You read a reply CoderHelm, a code reviewer, is about to \
     post on a pull request, together with its earlier replies on the same PR, and report what the \
     reply concludes. verdict_change: \"clear\" when the reply concludes that nothing in the code \
     at the current head needs changing before merge (anything it still lists is non-blocking: \
     description wording, optional suggestions, items the author accepted, tests the author \
     reported running); \"block\" when it states a defect in the code at the current head that it \
     verified and that must be fixed before merge; \"none\" when it only answers a question \
     without a conclusion about merging. reason: one sentence saying why. \
     new_nonblocking_items: true only when an earlier CoderHelm reply already said the code looks \
     fine or ready to merge, and this reply brings up non-blocking items (description wording or \
     counts, a file the description doesn't mention, style) that no earlier reply mentioned. \
     revised_reply: when new_nonblocking_items is true, the reply with exactly those new items \
     removed and nothing else changed; otherwise an empty string. \
     settles_finding: true only when what the person wrote answers one of CoderHelm's review \
     findings (the finding is quoted with it) and the reply accepts that the answer settles that \
     finding, so nothing about it is left to do; false when the reply says something about it is \
     still open, and false when the person wasn't answering a finding.";

/// The JSON schema of the reply-conclusion answer.
pub fn reply_conclusion_schema() -> serde_json::Value {
    json!({
        "type": "object",
        "properties": {
            "verdict_change": {"type": "string", "enum": ["none", "clear", "block"]},
            "reason": {"type": "string"},
            "new_nonblocking_items": {"type": "boolean"},
            "revised_reply": {"type": "string"},
            "settles_finding": {"type": "boolean"}
        },
        "required": ["verdict_change", "reason", "new_nonblocking_items", "revised_reply", "settles_finding"],
        "additionalProperties": false
    })
}

/// The user message for the reply-conclusion check.
pub fn reply_conclusion_prompt(earlier_replies: &[String], question: &str, reply: &str) -> String {
    let mut s = String::new();
    if earlier_replies.is_empty() {
        s.push_str("## CoderHelm's earlier replies on this PR\n(none)\n");
    } else {
        s.push_str("## CoderHelm's earlier replies on this PR (oldest first)\n");
        for (i, r) in earlier_replies.iter().enumerate() {
            s.push_str(&format!(
                "### Reply {}\n{}\n\n",
                i + 1,
                common::truncate_str(r.trim(), 3000)
            ));
        }
    }
    s.push_str(&format!(
        "\n## What the person asked\n{}\n\n## The reply about to be posted\n{}\n",
        common::truncate_str(question.trim(), 2000),
        common::truncate_str(reply.trim(), 8000)
    ));
    s
}

/// The structured answer, read leniently: anything unreadable concludes
/// nothing (no verdict change, no rewrite).
pub fn parse_reply_conclusion(v: &serde_json::Value) -> ReplyConclusion {
    let verdict_change = match v["verdict_change"].as_str().unwrap_or("") {
        "clear" => VerdictChange::Clear,
        "block" => VerdictChange::Block,
        _ => VerdictChange::None,
    };
    let revised_reply = v["revised_reply"].as_str().unwrap_or("").trim().to_string();
    ReplyConclusion {
        verdict_change,
        reason: v["reason"].as_str().unwrap_or("").trim().to_string(),
        new_nonblocking_items: v["new_nonblocking_items"].as_bool().unwrap_or(false)
            && !revised_reply.is_empty(),
        revised_reply,
        settles_finding: v["settles_finding"].as_bool().unwrap_or(false),
    }
}

/// What a person's `@coderhelm …` comment asks for, read by a model in the
/// context of the PR (never by keywords).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AskKind {
    /// Review the latest code again.
    ReReview,
    /// The person thinks it's ready and asks for the approval ("can you
    /// approve", "all addressed, take another look", "ready now?").
    ApproveRequest,
    /// A question about the code or the review.
    Question,
    /// Asks CoderHelm to change the code.
    FixRequest,
    /// Asks CoderHelm to carry on with work it already started or was asked
    /// for and hasn't landed ("do it", "redo", "continue", "apply them",
    /// "land the held changes").
    ContinueWork,
    /// Anything else (thanks, chatter).
    Other,
}

impl AskKind {
    /// The ask is answered with a formal review of the head, not a reply.
    pub fn wants_formal_review(self) -> bool {
        matches!(self, AskKind::ReReview | AskKind::ApproveRequest)
    }
}

/// Where a classified ask goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AskRoute {
    /// A formal review of the head, in this job.
    FormalReview,
    /// The reviewer answers in a reply.
    Reply,
    /// CoderHelm's own PR: the fix loop changes the code and answers the
    /// person on the PR.
    FixLoop,
}

/// Pure: route a person's ask by what the model read in it. On CoderHelm's
/// own PRs a fix request (and other conversation) belongs to the fix loop,
/// which can change the code it wrote; a question is answered by the reviewer.
/// On a person's PR the reviewer answers everything that isn't a review.
pub fn route_ask(kind: AskKind, self_authored: bool) -> AskRoute {
    if kind.wants_formal_review() {
        AskRoute::FormalReview
    } else if self_authored
        && matches!(
            kind,
            AskKind::FixRequest | AskKind::ContinueWork | AskKind::Other
        )
    {
        AskRoute::FixLoop
    } else {
        AskRoute::Reply
    }
}

/// What the ask classifier is told.
pub const ASK_SYSTEM: &str = "You classify a comment a person wrote to CoderHelm, a code \
     reviewer, on a pull request. kind: \"re_review\" when they ask for the latest code to be \
     reviewed again; \"approve_request\" when they say the work is done or addressed and ask \
     for the approval or for another look (\"can you approve\", \"ready now?\", \"all \
     addressed, please take another look\"); \"question\" when they ask something about the \
     code or the review; \"fix_request\" when they ask CoderHelm to change the code; \
     \"continue_work\" when they ask CoderHelm to carry on with, redo, finish, apply or land work \
     it already started or was asked for (\"do it\", \"redo\", \"continue\", \"go ahead and \
     apply them\"), above all when outstanding work is listed; \"other\" for anything else. \
     When outstanding work is listed, only an explicit ask for a review is \"re_review\". Judge \
     the meaning, in the context given.";

/// The JSON schema of the ask classifier's answer.
pub fn ask_schema() -> serde_json::Value {
    json!({
        "type": "object",
        "properties": {
            "kind": {"type": "string", "enum": ["re_review", "approve_request", "question", "fix_request", "continue_work", "other"]}
        },
        "required": ["kind"],
        "additionalProperties": false
    })
}

/// The user message for the ask classifier.
pub fn ask_prompt(
    comment: &str,
    standing: &str,
    last_reply: Option<&str>,
    outstanding: Option<&str>,
) -> String {
    let mut s = format!("## CoderHelm's formal review standing on the PR\n{standing}\n");
    if let Some(w) = outstanding.filter(|w| !w.trim().is_empty()) {
        s.push_str(&format!(
            "\n## Outstanding work on the PR\n{}\n",
            common::truncate_str(w.trim(), 1000)
        ));
    }
    if let Some(r) = last_reply {
        s.push_str(&format!(
            "\n## CoderHelm's last reply on the PR\n{}\n",
            common::truncate_str(r.trim(), 2000)
        ));
    }
    s.push_str(&format!(
        "\n## The comment\n{}\n",
        common::truncate_str(comment.trim(), 3000)
    ));
    s
}

/// The classifier's answer; an unreadable one is a question (answered, the
/// verdict untouched).
pub fn parse_ask(v: &serde_json::Value) -> AskKind {
    match v["kind"].as_str().unwrap_or("") {
        "re_review" => AskKind::ReReview,
        "approve_request" => AskKind::ApproveRequest,
        "fix_request" => AskKind::FixRequest,
        "continue_work" => AskKind::ContinueWork,
        "other" => AskKind::Other,
        _ => AskKind::Question,
    }
}

/// What CoderHelm can and can't do on a PR, as it tells people.
pub const CAPABILITIES_RULE: &str = "WHAT YOU CAN DO: you post the formal review on this PR, \
     approve or request changes, and your formal verdict follows from the code. When nothing \
     in the code needs changing, CoderHelm approves the PR; never tell a person you can't \
     approve or that you only have read access. You don't merge by hand: a PR merges after \
     approval only when the repo's auto-merge policy is turned on, and otherwise a person \
     merges it. ";

/// Asks to test something by hand (on a device, a staging build, before a
/// store release) can't be met in CI and belong to the people shipping it.
/// What may hold the merge (`review_policy` enforces it on the output).
pub const BLOCKING_RULE: &str =
    "WHAT BLOCKS: a finding holds the merge for exactly four reasons: (1) a correctness bug \
     with a concrete failing input (set `failing_input` to the input and what goes wrong with \
     it), (2) a security issue, (3) a failing check, (4) a risk of data loss. Everything else \
     is a non-blocking note: style and naming, a preference, hardening, scope, wording, a \
     written team rule broken (even one written MUST, NEVER or ALWAYS) when none of the four \
     reasons comes with it, a critical path or a main path nothing proves when you have no \
     failing input for it, and any problem the change did not cause. A break the change \
     causes in code outside the diff (a caller, an importer, a stored value or a config the \
     changed code reaches) is this change's bug and may block like one in the diff, with its \
     concrete failing input: anchor it on the changed line that causes it and list the \
     outside code in `reads`. If the code is correct, approve; never hold an approval for a \
     problem the change did not cause. The team's \"Require tests\" \
     setting is the one exception: when it is on, a missing test for a behavior change in \
     the diff may block, and only that. A concern that truly depends on unknown external \
     state you couldn't check (`basis`: \"external\") is a note, and so is an optional \
     improvement where the current code is correct (set `optional`: true). Set `optional`: \
     false when the code as written is wrong. Also notes: follow-up work the PR description \
     already tracks, or work outside this repository (set `tracked`: true); and anything the \
     PR didn't cause, such as a check that fails on the base branch too or a problem already \
     in code the diff didn't touch that the change doesn't reach (set `caused_by_diff`: false). Never repeat a finding an earlier \
     thread already raised or one the PR description already answers. Every note is checked again by an independent judge \
     with this rubric. RAISE EVERYTHING NOW: the first review of a commit must raise every \
     blocking finding it can; read the whole change before deciding. A later review blocks \
     only on lines changed since the previous review, or on something a person's reply made \
     relevant (`prompted_by_reply`: true). \
     LIKELIHOOD AND IMPACT DON'T LOWER A DEFECT: never make a verified defect a note because \
     its trigger \"usually\" won't happen, few records look affected, the affected ones look \
     old, or the impact seems small. Severity says how bad the defect is when it happens. A \
     data-correctness defect in a production pipeline (lost or stale writes, a cursor or \
     watermark that skips rows, duplicates, ordering that flips between runs) blocks. \
     ONE-SHOT PATHS: code that runs in production and that nothing retries or rolls back \
     automatically (instance startup and user data scripts, provisioning, migrations, deploy \
     and release steps, cron that runs once, writes to stored data) sets `one_shot`: true and \
     is judged strictly: a failure there leaves the work half done in production with nothing to redo it, so a documented failure there is a risk of data loss and never \"hardening\". \
     THE PR'S OWN GOAL: read the title and description for what the PR says it fixes or \
     achieves, and compare. A finding that the change doesn't achieve it (the very problem it \
     sets out to remove still happens) sets `defeats_goal`: true and quotes the stated goal. \
     TEAM RULES: a written rule applies only to a change that does what the rule is about \
     (its \"applies when\", or the rule's own subject): decide that first from the diff, and \
     when the change does none of it, the rule raises nothing. When the change is in a rule's \
     scope and breaks it, set `team_rule` to the rule's text exactly as written. \
     A preference you infer yourself (naming, structure, style) is not a team rule: leave \
     `team_rule` out. ";

/// What counts as verification beyond the code: documented behaviour of the
/// tool, API or platform the code calls. A provisioning script that threw on
/// an installer's documented "success, reboot required" exit code was once
/// posted as an unverified hardening note because a fresh install
/// "usually returns 0".
pub const DOCUMENTED_RULE: &str = "DOCUMENTED BEHAVIOUR: a finding is verified when the code, a \
     test or CI, or documented behaviour of the tool, API or platform involved proves it: \
     vendor documentation, man pages, the language specification, well known exit codes and \
     HTTP status codes. Code that treats a documented success as a failure (an installer's \
     \"success, reboot required\" exit code, a 204 or 304 response) or a documented failure as \
     a success is a verified defect, `basis`: \"documented\", and `source` names the \
     documentation (with a link when you know one), the way you cite code. Set `basis` on every \
     finding: \"code\", \"tests\" or \"ci\" for what you read or ran; \"external\" only when \
     the claim rests on state outside the repository nobody could read (another system's \
     data, production settings), and only then is it \"unverified-concern\". A defect you \
     traced through the code, naming the files and lines, is verified (`basis`: \"code\"): \
     never call a finding that cites the code path \"not verified\". ";

/// Classes of change that a broad read skims past, each one line in a
/// diff. The list points the reviewer at them; it adds no reason to block:
/// a finding from it holds the merge only under WHAT BLOCKS.
pub const CHANGE_CLASSES_RULE: &str = "CHANGE CLASSES: read the removed lines as closely as the \
     added ones, and check these, which a quick read misses: (1) THE SIBLING: a renamed or \
     changed symbol, a new case of an enum or union, a changed writer or serializer, a \
     constant kept in two places: search for every other use, including uses by name in \
     strings (registries, routes, job, event and metric names, config keys, test ids), and \
     name any that wasn't updated. (2) REMOVED PROTECTION: a guard, bounds or null check, \
     retry, lock, limit, permission check or cache invalidation a removed line held, and \
     whether its replacement covers the same inputs. (3) CHANGED VALUES AND ERRORS: a \
     default, timeout, limit, sort order or format with another reader; an error type, \
     message, code or status a caller, test or alert matches on; a sync call made async (or \
     the reverse) and every caller's await. (4) A REFACTOR THAT ISN'T ONE: compare old and \
     new token by token for a flipped boundary, an inverted condition, swapped arguments or \
     changed rounding, and name an input where they differ. (5) SILENCED CHECKERS AND SHARED \
     DATA: an added type-check or lint suppression, a cast to any, and a list or object \
     changed in place that a caller, cache or store also holds. (6) WEAKENED TESTS: a test \
     skipped, focused or deleted, an assertion loosened or removed, a test that can't fail, a \
     mock still shaped like the code before this change. When you find one of these, check \
     the other changed files for the same class. For every finding, copy the line or lines it \
     is about into `code` exactly as the file has them at the head, or as the diff removed \
     them: a blocking finding whose `code` isn't in the change is a note. ";

pub const MANUAL_CHECK_RULE: &str = "MANUAL CHECKS: a suggestion to test something by hand (on a \
     device, a simulator, a staging build, before a store release) is a note, never a defect: \
     raise it at most once, with category \"manual-check\" and evidence \"unverified-concern\", \
     and not again once the author has acknowledged it or said it was done. ";

/// The finding category for a by-hand test suggestion.
pub const MANUAL_CHECK: &str = "manual-check";

/// A by-hand test suggestion is a note: it never holds the merge, whatever
/// the model rated it.
pub fn enforce_manual_checks_are_notes(findings: &mut [Finding]) {
    for f in findings.iter_mut() {
        if f.category.eq_ignore_ascii_case(MANUAL_CHECK) {
            f.weaken_to(Evidence::UnverifiedConcern);
            if f.is_blocking() {
                f.severity = "low".to_string();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn asks_route_by_the_model_s_reading() {
        for own in [false, true] {
            assert_eq!(route_ask(AskKind::ReReview, own), AskRoute::FormalReview);
            assert_eq!(
                route_ask(AskKind::ApproveRequest, own),
                AskRoute::FormalReview
            );
            assert_eq!(route_ask(AskKind::Question, own), AskRoute::Reply);
        }
        assert_eq!(route_ask(AskKind::FixRequest, true), AskRoute::FixLoop);
        assert_eq!(route_ask(AskKind::Other, true), AskRoute::FixLoop);
        assert_eq!(route_ask(AskKind::FixRequest, false), AskRoute::Reply);
        // "Do it", "redo", "continue": the fix loop on CoderHelm's own PR,
        // which resumes the held round first.
        assert_eq!(route_ask(AskKind::ContinueWork, true), AskRoute::FixLoop);
        assert_eq!(route_ask(AskKind::ContinueWork, false), AskRoute::Reply);
        assert_eq!(
            parse_ask(&json!({"kind": "continue_work"})),
            AskKind::ContinueWork
        );
        assert!(ask_schema().to_string().contains("continue_work"));
    }

    #[test]
    fn a_review_carries_its_overview_and_the_prompt_asks_for_notes() {
        let reply = r#"Done.
```json
{"verdict": "APPROVE", "summary": "Checked the callers.", "findings": [],
 "overview": {"summary": "Sorts orders first.", "changes": ["Sort first"],
   "files": [{"path": "src/a.rs", "description": "Sorts before the filter"}]}}
```"#;
        let out = parse_review(reply).unwrap();
        assert_eq!(out.overview.summary, "Sorts orders first.");
        assert_eq!(out.overview.files[0].path, "src/a.rs");
        // An older answer without an overview still reads.
        let old = parse_review(r#"{"verdict": "APPROVE", "summary": "ok"}"#).unwrap();
        assert!(old.overview.files.is_empty());
        let prompt = review_system_prompt("acme", "web", "", false);
        assert!(prompt.contains("\"overview\": {"), "{prompt}");
        assert!(prompt.contains("\"groups\": [{"), "{prompt}");
        assert!(prompt.contains("READING ORDER"), "{prompt}");
        assert!(prompt.contains(PROGRESS_NOTES_RULE));
    }

    #[test]
    fn the_ask_classifier_is_told_about_outstanding_work() {
        let p = ask_prompt(
            "do it",
            "APPROVE on abc1234.",
            None,
            Some("Held: 5 changes."),
        );
        assert!(p.contains("## Outstanding work on the PR\nHeld: 5 changes."));
        let none = ask_prompt("do it", "APPROVE on abc1234.", None, None);
        assert!(!none.contains("Outstanding work"));
        assert!(ASK_SYSTEM.contains("only an explicit ask for a review is"));
    }

    #[test]
    fn changed_right_lines_marks_added_lines_only() {
        let compare = json!({
            "files": [{
                "filename": "a.rs",
                "patch": "@@ -1,3 +1,4 @@\n line1\n-old\n+new1\n+new2\n line3\n"
            }]
        });
        let m = changed_right_lines(&compare);
        let set = m.get("a.rs").unwrap();
        assert!(set.contains(&2) && set.contains(&3)); // added lines
        assert!(!set.contains(&1)); // context line, not "added"
    }

    #[test]
    fn extract_json_from_fenced_block() {
        let reply = "here is my review\n```json\n{\"verdict\":\"APPROVE\",\"summary\":\"ok\",\"findings\":[]}\n```";
        let out = extract_json(reply).unwrap();
        assert_eq!(out.verdict, "APPROVE");
        assert_eq!(out.summary, "ok");
    }

    /// An answer with no readable review is a failed review (retried), never
    /// a verdict.
    #[test]
    fn an_unreadable_answer_is_a_failure_not_a_verdict() {
        assert!(parse_review("I looked at the diff and it seems fine.").is_err());
        assert!(parse_review("```json\n{\"verdict\": \"APPROVE\", \"findings\": [ \n```").is_err());
        let ok = parse_review("```json\n{\"verdict\":\"APPROVE\",\"findings\":[]}\n```").unwrap();
        assert_eq!(ok.verdict, "APPROVE");
    }

    #[test]
    fn extract_json_falls_back_to_last_object() {
        let reply = "prose {\"verdict\":\"REQUEST_CHANGES\",\"findings\":[]} trailing";
        let out = extract_json(reply).unwrap();
        assert_eq!(out.verdict, "REQUEST_CHANGES");
    }

    #[test]
    fn to_postable_anchors_only_diff_lines_and_counts_blocking() {
        let findings = vec![
            Finding {
                file: "a.rs".into(),
                line: 2,
                end_line: None,
                severity: "blocking".into(),
                category: "bug".into(),
                title: "null deref".into(),
                body: "boom".into(),
                suggestion: Some("let x = y?;".into()),
                evidence: None,
                lookups: Vec::new(),
                blocks: None,
                caused_by_diff: None,
                tracked: None,
                prompted_by_reply: None,
                ..Default::default()
            },
            Finding {
                file: "a.rs".into(),
                line: 99, // not in diff → unanchored
                end_line: None,
                severity: "low".into(),
                category: "nit".into(),
                title: "style".into(),
                body: "meh".into(),
                suggestion: None,
                evidence: None,
                lookups: Vec::new(),
                blocks: None,
                caused_by_diff: None,
                tracked: None,
                prompted_by_reply: None,
                ..Default::default()
            },
        ];
        let mut changed = HashMap::new();
        changed.insert("a.rs".to_string(), HashSet::from([2u64, 3u64]));
        let p = to_postable(&findings, &changed, &HashMap::new());
        assert_eq!(p.inline.len(), 1);
        assert_eq!(p.inline[0].line, 2);
        assert!(p.inline[0].body.contains("```suggestion"));
        assert!(p.unanchored_md.contains("a.rs:99"));
    }
}

#[cfg(test)]
mod anchoring_tests {
    use super::*;
    use serde_json::json;

    fn finding(line: u64, end_line: Option<u64>, suggestion: Option<&str>) -> Finding {
        Finding {
            file: "a.rs".into(),
            line,
            end_line,
            severity: "medium".into(),
            category: "bug".into(),
            title: "t".into(),
            body: "b".into(),
            suggestion: suggestion.map(String::from),
            evidence: None,
            lookups: Vec::new(),
            blocks: None,
            caused_by_diff: None,
            tracked: None,
            prompted_by_reply: None,
            ..Default::default()
        }
    }

    fn two_hunk_compare() -> serde_json::Value {
        // Hunk 0 covers new lines 1-4, hunk 1 covers new lines 20-22.
        json!({"files": [{
            "filename": "a.rs",
            "patch": "@@ -1,3 +1,4 @@\n ctx1\n+add2\n+add3\n ctx4\n@@ -18,2 +20,3 @@\n ctx20\n+add21\n ctx22\n"
        }]})
    }

    #[test]
    fn hunks_map_context_and_added_lines() {
        let h = right_line_hunks(&two_hunk_compare());
        let a = h.get("a.rs").unwrap();
        assert_eq!(a.get(&1), Some(&0));
        assert_eq!(a.get(&4), Some(&0));
        assert_eq!(a.get(&20), Some(&1));
        assert_eq!(a.get(&22), Some(&1));
        assert_eq!(a.get(&10), None);
    }

    #[test]
    fn range_in_one_hunk_stays_multiline() {
        let c = two_hunk_compare();
        let p = to_postable(
            &[finding(2, Some(4), Some("x\ny\nz"))],
            &changed_right_lines(&c),
            &right_line_hunks(&c),
        );
        assert_eq!(p.inline.len(), 1);
        assert_eq!(p.inline[0].start_line, Some(2));
        assert_eq!(p.inline[0].line, 4);
        assert!(p.inline[0].body.contains("```suggestion"));
    }

    #[test]
    fn range_crossing_hunks_collapses_to_single_line() {
        let c = two_hunk_compare();
        let p = to_postable(
            &[finding(3, Some(21), Some("x\ny"))],
            &changed_right_lines(&c),
            &right_line_hunks(&c),
        );
        assert_eq!(p.inline.len(), 1);
        assert_eq!(p.inline[0].start_line, None);
        assert_eq!(p.inline[0].line, 3);
        assert!(
            !p.inline[0].body.contains("```suggestion"),
            "no misapplied suggestion"
        );
        assert!(p.inline[0].body.contains("x\ny"));
    }

    #[test]
    fn range_ending_outside_the_diff_collapses() {
        let c = two_hunk_compare();
        let p = to_postable(
            &[finding(2, Some(10), None)],
            &changed_right_lines(&c),
            &right_line_hunks(&c),
        );
        assert_eq!(p.inline[0].start_line, None);
        assert_eq!(p.inline[0].line, 2);
    }

    #[test]
    fn body_fallback_keeps_every_inline_finding() {
        let inline = vec![
            InlineComment {
                path: "a.rs".into(),
                line: 4,
                start_line: Some(2),
                side: "RIGHT".into(),
                body: "first\n\n```suggestion\nfix\n```".into(),
            },
            InlineComment {
                path: "b.rs".into(),
                line: 7,
                start_line: None,
                side: "RIGHT".into(),
                body: "second".into(),
            },
        ];
        let out = fold_inline_into_body("Summary", &inline);
        assert!(out.starts_with("Summary"));
        assert!(out.contains("a.rs:2-4") && out.contains("first"));
        assert!(out.contains("b.rs:7") && out.contains("second"));
        assert!(!out.contains("```suggestion"));
        assert_eq!(fold_inline_into_body("Only", &[]), "Only");
    }
}

#[cfg(test)]
mod required_tests_tests {
    use super::*;

    fn f(category: &str, severity: &str) -> Finding {
        Finding {
            file: "a.tsx".into(),
            line: 1,
            end_line: None,
            severity: severity.into(),
            category: category.into(),
            title: "t".into(),
            body: "b".into(),
            suggestion: None,
            evidence: None,
            lookups: Vec::new(),
            blocks: None,
            caused_by_diff: None,
            tracked: None,
            prompted_by_reply: None,
            ..Default::default()
        }
    }

    #[test]
    fn a_hardcoded_record_override_holds_the_merge() {
        let mut v = vec![f("source-data-override", "medium"), f("bug", "medium")];
        v[0].evidence = Some("unverified-concern".into());
        enforce_source_data_override(&mut v);
        assert!(v[0].is_blocking());
        assert!(v[0].holds_merge(), "a kept override is a verified defect");
        assert_eq!(v[1].severity, "medium");
        assert_eq!(decide_verdict(&v[..1], 0, &[], false), "REQUEST_CHANGES");
    }

    #[test]
    fn the_reviewer_is_told_what_a_source_data_override_is() {
        assert!(SOURCE_DATA_RULE.contains("source-data-override"));
        assert!(SOURCE_DATA_RULE.contains("verified-defect"));
        assert!(SOURCE_DATA_CRITIC_NOTE.contains("source-data-override"));
    }

    fn critic_ctx(evidence: &super::super::review_evidence::Excerpts) -> CriticContext<'_> {
        CriticContext {
            require_tests: false,
            answered: "",
            live_evidence: "",
            team_instructions: "",
            lessons: "",
            evidence,
        }
    }

    /// A finding that the change breaks a caller outside the diff reaches
    /// the critic with the caller's lines as they are at the head, its quoted
    /// code, and its whole reasoning (the critic once saw 400 characters).
    #[test]
    fn the_critic_sees_the_caller_a_cross_file_finding_cites() {
        let f = Finding {
            file: "lib/branch_name.ts".into(),
            line: 36,
            severity: "high".into(),
            category: "correctness".into(),
            title: "Names saved before are now refused on every update".into(),
            evidence: Some("verified-defect".into()),
            body: format!(
                "{} The settings update in web/settings/update.ts:12 re-validates the saved \
                 list, so a name like `release.` saved earlier now refuses every update.",
                "x".repeat(500)
            ),
            code: Some("  if (name.endsWith(\".\")) return false;".into()),
            ..Default::default()
        };
        let head: String = (1..=30)
            .map(|i| match i {
                12 => "  const ok = saved.every(isValidBranchName);\n".to_string(),
                _ => format!("// line {i}\n"),
            })
            .collect();
        let evidence = super::super::review_evidence::build(
            std::slice::from_ref(&f),
            &["lib/branch_name.ts".into()],
            |p| (p == "web/settings/update.ts").then_some(head.as_str()),
        );
        let ctx = critic_ctx(&evidence);
        let prompt = critic_user_prompt("### lib/branch_name.ts (modified)\n@@", &[f], &ctx);
        assert!(prompt.contains("Read at the PR head"), "{prompt}");
        assert!(
            prompt.contains("`web/settings/update.ts` lines 8-16"),
            "{prompt}"
        );
        assert!(
            prompt.contains("   12 |   const ok = saved.every(isValidBranchName);"),
            "{prompt}"
        );
        assert!(prompt.contains("Quoted code:"), "{prompt}");
        assert!(
            prompt.contains("now refuses every update"),
            "the reasoning past 400 characters is shown: {prompt}"
        );
        let system = critic_system_prompt(&ctx);
        assert!(system.contains(EVIDENCE_CRITIC_NOTE));
        assert!(system.contains("Default to DROP when uncertain"));
    }

    /// A finding that only gestures at code outside the diff gets no lines
    /// and no note: the critic judges it on the diff alone, as before.
    #[test]
    fn a_finding_citing_no_readable_code_is_judged_on_the_diff_alone() {
        let f = Finding {
            file: "lib/branch_name.ts".into(),
            line: 36,
            severity: "medium".into(),
            title: "Some caller might break".into(),
            body: "A caller somewhere may rely on the old rule.".into(),
            ..Default::default()
        };
        let evidence = super::super::review_evidence::build(
            std::slice::from_ref(&f),
            &["lib/branch_name.ts".into()],
            |_| None,
        );
        let ctx = critic_ctx(&evidence);
        assert!(!critic_user_prompt("diff", &[f], &ctx).contains("Read at the PR head"));
        assert!(!critic_system_prompt(&ctx).contains(EVIDENCE_CRITIC_NOTE));
    }

    /// WHAT BLOCKS: a problem the change did not cause is a note; a break
    /// the change causes in code outside the diff may block.
    #[test]
    fn a_break_the_change_causes_outside_the_diff_may_block() {
        assert!(!BLOCKING_RULE.contains("anything outside the diff"));
        assert!(BLOCKING_RULE.contains("any problem the change did not cause"));
        assert!(BLOCKING_RULE.contains("causes in code outside the diff"));
        assert!(BLOCKING_RULE.contains("may block like one in the diff"));
        assert!(BLOCKING_RULE.contains("`caused_by_diff`: false"));
    }

    #[test]
    fn extending_an_existing_list_or_a_stated_decision_is_not_an_override() {
        // Adding one id to a list the code already keeps, for a decision the
        // author stated, was blocked as an override. Both are excluded, in the
        // rule and in the critic's note.
        assert!(SOURCE_DATA_RULE.contains("already keeps"));
        assert!(SOURCE_DATA_RULE.contains("deliberate") || SOURCE_DATA_RULE.contains("decision"));
        assert!(SOURCE_DATA_CRITIC_NOTE.contains("already keeps"));
        assert!(SOURCE_DATA_CRITIC_NOTE.contains("deliberate decision"));
        assert!(EXISTING_PATTERN_RULE.contains("already uses"));
        assert!(REPLIES_RULE.contains("owner's call"));
    }

    #[test]
    fn a_named_copy_is_checked_against_its_original_and_open_items_are_read_at_the_bottom() {
        assert!(EXISTING_PATTERN_RULE.contains("mirrors `name` in `path`"));
        assert!(EXISTING_PATTERN_RULE.contains("doesn't list with a reason is a finding"));
        assert!(EXISTING_PATTERN_RULE.contains("without naming it is a non-blocking"));
        // CoderHelm's PRs now list what's open at the bottom, with no banner:
        // the reviewer still reads the unconfirmed facts from there.
        let body = "Closes #4\n\n**Summary** x\n\n**Risk** Low\n\n<!-- coderhelm:unverified -->\n## Open items\n- **Unconfirmed external field or behaviour:** the vendor's `status` values Settle: read one order.\n- **Waiting on CI:** tests did not run Settles when this PR's CI passes. <!-- coderhelm:ci -->\n<!-- /coderhelm:unverified -->";
        let facts = unconfirmed_external_facts(body, &[]);
        assert_eq!(facts.len(), 1, "{facts:?}");
        assert!(facts[0].fact.starts_with("the vendor's `status` values"));
        let p = review_user_prompt("t", body, "+x", "");
        assert!(p.contains("## Facts the description marks unconfirmed"));
    }

    #[test]
    fn the_reviewer_checks_what_the_change_rests_on() {
        for point in [
            "UNVERIFIED EXTERNAL FIELD",
            "UNMEASURED IMPACT",
            "NOISY LOGS",
            "UNPROVEN ASSUMPTION",
            "NAME PARSING",
            "UNSURVEYED FIELD",
            "SILENT FALLBACK",
            "FIXTURES",
            "ONE RECORD",
        ] {
            assert!(PROOF_RULE.contains(point), "{point}");
        }
        assert!(PROOF_RULE.contains("A WARNING for an unexpected shape is not a noisy log"));
        assert!(PROOF_RULE.contains("diagnostics belong at DEBUG"));
        assert!(PROOF_RULE.contains("look it up yourself"));
        assert!(PROOF_CRITIC_NOTE.contains("every scheduled run"));
    }

    #[test]
    fn the_reviewer_holds_every_pr_to_the_teams_instructions_when_set() {
        let team = "Log levels: INFO only for writes.";
        let block = team_rules_block(team);
        assert!(block.contains("## Your team's instructions"));
        assert!(block.contains(team));
        assert!(block.contains("whoever wrote it"));
        assert_eq!(team_rules_block(""), "");
        assert_eq!(team_rules_block(" \n "), "");
    }

    #[test]
    fn required_tests_findings_block_others_untouched() {
        let mut v = vec![
            f("tests", "medium"),
            f("Tests", "low"),
            f("bug", "medium"),
            f("convention", "nit"),
        ];
        let policy = super::super::review_rules::Policy::new(true, "");
        let a = super::super::review_rules::apply(&mut v, &policy, &["src/a.rs".to_string()]);
        assert_eq!(a.required, 2);
        assert!(v[0].holds_merge() && v[1].holds_merge());
        assert_eq!(v[2].severity, "medium");
        assert_eq!(v[3].severity, "nit");
        assert!(!v[3].holds_merge());
    }

    fn sugg(line: u64, end_line: Option<u64>, s: &str) -> Finding {
        Finding {
            file: "outputs.tf".into(),
            line,
            end_line,
            severity: "blocking".into(),
            category: "bug".into(),
            title: "t".into(),
            body: "b".into(),
            suggestion: Some(s.into()),
            evidence: None,
            lookups: Vec::new(),
            blocks: None,
            caused_by_diff: None,
            tracked: None,
            prompted_by_reply: None,
            ..Default::default()
        }
    }

    // The new entry is lines 2-5. A suggestion over 3-5
    // that deletes its body and `},` but keeps its `{` must not be offered.
    const TF: &str = "  rules = [\n    {\n      cidr_block  = \"67.80.16.247/32\"\n      description = \"Home\"\n    },\n    {\n      cidr_block  = \"104.42.41.203/32\"\n    }\n  ]";

    #[test]
    fn vet_suggestions_drops_half_block_edits_and_keeps_safe_ones() {
        let files = HashMap::from([("outputs.tf".to_string(), TF.to_string())]);
        let mut fs = vec![
            sugg(3, Some(5), ""),                                 // leaves a bare `{`
            sugg(2, Some(5), ""),                                 // removes the whole entry
            sugg(3, None, "      cidr_block  = \"10.0.0.1/32\""), // one-line edit
            sugg(2, Some(5), "    {"),                            // keeps `{`, drops `},`
            sugg(40, None, "x"),                                  // past the end of the file
        ];
        assert_eq!(vet_suggestions(&mut fs, &files), 3);
        let kept: Vec<bool> = fs.iter().map(|f| f.suggestion.is_some()).collect();
        assert_eq!(kept, vec![false, true, true, false, false]);

        let mut unread = vec![sugg(3, None, "x")];
        assert_eq!(vet_suggestions(&mut unread, &HashMap::new()), 1);
        assert!(unread[0].suggestion.is_none());
    }
}

#[cfg(test)]
mod copy_rule_tests {
    use super::*;

    #[test]
    fn copy_is_left_to_its_owners_except_obvious_defects() {
        assert!(TEST_STATE_RULE.contains("not open yet"));
        assert!(TEST_STATE_RULE.contains("instead of the first item listed"));
        assert!(COPY_RULE.contains("Do not review them"));
        assert!(COPY_RULE.contains("no requests to confirm a number or a policy"));
        for defect in ["misspelling", "placeholder text", "broken variable"] {
            assert!(COPY_RULE.contains(defect), "{defect}");
            assert!(COPY_CRITIC_NOTE.contains(defect), "{defect}");
        }
        assert!(COPY_RULE.contains("still reviewed as code"));
        assert!(COPY_CRITIC_NOTE.starts_with(" DROP any candidate about the wording"));
    }

    #[test]
    fn the_reviewer_writes_like_a_colleague() {
        for rule in [
            "no headings",
            "no ultimatums",
            "never argue with a decision",
        ] {
            assert!(TONE_RULE.contains(rule), "{rule}");
        }
        assert!(TONE_RULE.contains("worth checking before merge is a useful heads-up"));
    }
}

#[cfg(test)]
mod evidence_tests {
    use super::*;

    fn f(category: &str, evidence: Option<&str>) -> Finding {
        Finding {
            file: "infra/redirects.tf".into(),
            line: 3,
            severity: "blocking".into(),
            category: category.into(),
            title: "t".into(),
            body: "b".into(),
            evidence: evidence.map(String::from),
            ..Default::default()
        }
    }

    #[test]
    fn the_critic_can_weaken_evidence_never_strengthen_it() {
        let findings = vec![
            f("bug", Some("verified-defect")),
            f("bug", Some("question")),
            f("bug", Some("verified-defect")),
        ];
        let kept: HashMap<usize, Option<Evidence>> = [
            (0, Some(Evidence::Question)),
            (1, Some(Evidence::VerifiedDefect)),
        ]
        .into_iter()
        .collect();
        let out = apply_critic(findings, &kept);
        assert_eq!(out.len(), 2, "index 2 was dropped");
        assert_eq!(out[0].evidence(), Evidence::Question);
        assert_eq!(out[1].evidence(), Evidence::Question);
    }

    #[test]
    fn a_question_posts_as_a_marked_comment_and_blocks_nothing() {
        let changed: HashMap<String, HashSet<u64>> = [(
            "infra/redirects.tf".to_string(),
            [3u64].into_iter().collect(),
        )]
        .into_iter()
        .collect();
        let p = to_postable(&[f("question", None)], &changed, &HashMap::new());
        assert!(p.inline[0].body.contains(NON_BLOCKING_MARK));
        assert!(!thread_holds_merge(&p.inline[0].body));
        let p = to_postable(
            &[f("bug", Some("verified-defect"))],
            &changed,
            &HashMap::new(),
        );
        assert!(thread_holds_merge(&p.inline[0].body));
    }

    #[test]
    fn required_tests_block_and_say_so_on_the_comment() {
        let mut v = vec![f("tests", Some("verified-defect"))];
        let policy = super::super::review_rules::Policy::new(true, "");
        let files = [v[0].file.clone()];
        super::super::review_rules::apply(&mut v, &policy, &files);
        assert!(v[0].holds_merge());
        assert_eq!(crate::passes::review_severity::label(&v[0]), None);
        assert!(v[0]
            .body
            .contains(super::super::review_rules::REQUIRED_TESTS_LINE));
        let changed: HashMap<String, HashSet<u64>> =
            [(v[0].file.clone(), [v[0].line].into_iter().collect())]
                .into_iter()
                .collect();
        let p = to_postable(&v, &changed, &HashMap::new());
        assert!(
            p.inline[0].body.contains("**Blocking (required: tests): "),
            "{}",
            p.inline[0].body
        );
        assert!(p.inline[0]
            .body
            .contains(super::super::review_rules::REQUIRED_MARK));
        assert!(thread_holds_merge(&p.inline[0].body));
    }

    fn lookup(
        id: &str,
        outcome: crate::passes::proof::LookupOutcome,
    ) -> crate::passes::proof::Lookup {
        crate::passes::proof::Lookup::new(id.into(), "vendor", outcome, "GET /v1/orders/7", "x")
    }

    fn blocking(lookups: &[&str]) -> Finding {
        Finding {
            file: "src/sync.rs".into(),
            line: 3,
            severity: "blocking".into(),
            category: "correctness".into(),
            title: "Orders have no `status`".into(),
            body: "The vendor's orders carry no `status` field.".into(),
            evidence: Some("verified-defect".into()),
            lookups: lookups.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn a_blocking_finding_on_a_failed_or_empty_lookup_is_a_note_that_says_so() {
        use crate::passes::proof::LookupOutcome::{Answered, Empty, Failed};
        let lookups = [
            lookup("L1", Failed),
            lookup("L2", Empty),
            lookup("T1", Answered),
        ];
        let mut v = vec![
            blocking(&["L1"]),
            blocking(&["L1", "L2"]),
            blocking(&["L9"]),
            // One lookup that brought data back is evidence.
            blocking(&["L1", "T1"]),
            // A finding resting on the code, not a lookup, is untouched.
            blocking(&[]),
        ];
        assert_eq!(enforce_failed_lookups(&mut v, &lookups), 3);
        for f in &v[..3] {
            assert!(!f.holds_merge() && !f.is_blocking(), "{f:?}");
            assert_eq!(f.evidence(), Evidence::UnverifiedConcern);
            assert!(f.body.contains("didn't return data"), "{}", f.body);
        }
        assert!(v[0].body.contains("(L1 failed)"));
        assert!(v[1].body.contains("(L1 failed, L2 came back empty)"));
        assert!(v[2].body.contains("L9 isn't a lookup this review made"));
        assert!(v[3].holds_merge() && v[4].holds_merge());
        // The posted comment says it doesn't hold the merge.
        let changed: HashMap<String, HashSet<u64>> =
            [("src/sync.rs".to_string(), [3u64].into_iter().collect())]
                .into_iter()
                .collect();
        let p = to_postable(&v[..1], &changed, &HashMap::new());
        assert!(!thread_holds_merge(&p.inline[0].body));
        assert_eq!(decide_verdict(&v[..3], 0, &[], false), "APPROVE");
    }

    fn memory_block() -> crate::memory::recall::Block {
        use crate::memory::{recall, PickKind, Picked};
        let p = |id: &str, kind, c: &str| Picked {
            id: id.into(),
            content: c.into(),
            kind,
            memory_type: mentedb_core::memory::MemoryType::Semantic,
            score: 0.05,
            learned: String::new(),
        };
        recall::block(
            recall::Agent::Reviewer,
            &[
                p(
                    "mem-a",
                    PickKind::Pinned,
                    "Every handler returns a typed error.",
                ),
                p(
                    "mem-b",
                    PickKind::Learned,
                    "Prices come from the pricing service.",
                ),
            ],
        )
    }

    fn on_memory(memories: &[&str], file: &str, line: u64, basis: Option<&str>) -> Finding {
        Finding {
            file: file.into(),
            line,
            severity: "blocking".into(),
            category: "correctness".into(),
            title: "Handler returns a bare string".into(),
            body: "The team's rule is a typed error.".into(),
            evidence: Some("verified-defect".into()),
            basis: basis.map(str::to_string),
            memories: memories.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn a_memory_never_blocks_on_its_own() {
        let mem = memory_block();
        let changed = vec!["src/api.rs".to_string()];
        let mut v = vec![
            // Rests on a memory, says nothing of the code.
            on_memory(&["M1"], "src/api.rs", 12, None),
            // Rests on a memory and points at a file this PR didn't change.
            on_memory(&["M1"], "src/other.rs", 12, Some("code")),
            // No line to point at.
            on_memory(&["M2"], "src/api.rs", 0, Some("code")),
            // External state is not code.
            on_memory(&["M2"], "src/api.rs", 12, Some("external")),
            // A label this review never gave out.
            on_memory(&["M7"], "src/api.rs", 12, None),
            // Shown in the code of this change: it blocks as before.
            on_memory(&["M1"], "src/api.rs", 12, Some("code")),
            // Not resting on a memory at all: untouched.
            on_memory(&[], "src/api.rs", 12, None),
        ];
        assert_eq!(enforce_memory_grounding(&mut v, &mem, &changed), 5);
        for f in &v[..5] {
            assert!(!f.holds_merge() && !f.is_blocking(), "{f:?}");
            assert_eq!(f.evidence(), Evidence::UnverifiedConcern);
            assert!(
                f.body.contains("rests on what CoderHelm remembers"),
                "{}",
                f.body
            );
            assert!(f.note_only.is_some());
        }
        assert!(v[4]
            .body
            .contains("M7 (not a memory this review was given)"));
        assert!(v[5].holds_merge() && v[6].holds_merge());
        assert_eq!(decide_verdict(&v[..5], 0, &[], false), "APPROVE");
        assert_eq!(decide_verdict(&v, 0, &[], false), "REQUEST_CHANGES");
    }

    #[test]
    fn a_memory_the_code_contradicts_is_flagged_not_followed() {
        let out = parse_review(
            "```json\n{\"verdict\":\"APPROVE\",\"findings\":[{\"file\":\"a.rs\",\"line\":1,\"memories\":[\"M1\"]}],\
             \"memory_conflicts\":[{\"memory\":\"M2\",\"code\":\"src/pricing.rs:14\",\"why\":\"prices now come from the prices table\"},\
             {\"memory\":\"[m2]\",\"code\":\"src/pricing.rs:20\"},\
             {\"memory\":\"M9\",\"why\":\"not a memory it was given\"}]}\n```",
        )
        .unwrap();
        assert_eq!(out.findings[0].memories, vec!["M1".to_string()]);
        let mem = memory_block();
        let stale = memory_conflicts(&out.memory_conflicts, &mem);
        assert_eq!(
            stale,
            vec![(
                "mem-b".to_string(),
                "Prices come from the pricing service.".to_string(),
                "`src/pricing.rs:14`: prices now come from the prices table".to_string()
            )]
        );
        let md = memory_conflicts_markdown(&stale);
        assert!(md.contains("#### Memories that look out of date"));
        assert!(md.contains("weren't followed"));
        assert!(md.contains("\"Prices come from the pricing service.\""));
        assert!(memory_conflicts_markdown(&[]).is_empty());
        // An older review output without the fields still reads.
        let old = parse_review("```json\n{\"verdict\":\"APPROVE\",\"findings\":[]}\n```").unwrap();
        assert!(old.memory_conflicts.is_empty());
    }

    fn fact(text: &str, blocks: bool, why: &str) -> UnconfirmedFact {
        UnconfirmedFact {
            fact: text.into(),
            blocks,
            why: why.into(),
        }
    }

    #[test]
    fn the_review_reads_finding_lookups_and_triaged_unconfirmed_facts() {
        let out = parse_review(
            "```json\n{\"verdict\":\"APPROVE\",\"findings\":[{\"file\":\"a.rs\",\"line\":1,\"lookups\":[\"L2\"]}],\"unconfirmed_facts\":[\
             {\"fact\":\"refund lines carry `amount`\",\"blocks\":true,\"why\":\"the code sums it\"},\
             {\"fact\":\"the sandbox is down\",\"blocks\":false,\"why\":\"environment only\"},\
             {\"fact\":\"no blocks given\"},\
             \"a bare string\"]}\n```",
        )
        .unwrap();
        assert_eq!(out.findings[0].lookups, vec!["L2".to_string()]);
        assert_eq!(
            out.unconfirmed_facts,
            vec![
                fact("refund lines carry `amount`", true, "the code sums it"),
                fact("the sandbox is down", false, "environment only"),
                // Nobody triaged these: they hold until a review does.
                UnconfirmedFact::untriaged("no blocks given"),
                UnconfirmedFact::untriaged("a bare string"),
            ]
        );
        let p = review_system_prompt("acme", "app", "", false);
        assert!(p.contains("\"lookups\""));
        assert!(p.contains("\"unconfirmed_facts\""));
        assert!(p.contains("\"blocks\""));
        assert!(p.contains("UNCONFIRMED FACTS"));
        assert!(p.contains("third-party sandbox outage never block"));
        assert!(
            !p.contains("\"COMMENT\""),
            "the reviewer is never offered a bare comment"
        );
    }

    /// Only an unconfirmed fact the change's correctness rests on requests
    /// changes; the rest are notes on an approval.
    #[test]
    fn unconfirmed_facts_are_triaged_not_a_blanket_hold() {
        let body = "Fixes the sync.\n\n**Evidence**\n- Confirmed: `id` is numeric (7)\n- Unconfirmed: the vendor's `line_type` on refunds; the payload was never read";
        // The reviewer's triage covers the description's line (case and
        // punctuation aside): one fact.
        let rests_on = unconfirmed_external_facts(
            body,
            &[fact(
                "The vendor's `LINE_TYPE` on refunds; the payload was never read.",
                true,
                "confirm `line_type` from a real refund payload",
            )],
        );
        assert_eq!(rests_on.len(), 1, "{rests_on:?}");
        // An unconfirmed fact is an FYI note, even one the change rests on.
        assert_eq!(decide_verdict(&[], 0, &rests_on, false), "APPROVE");
        let md = unconfirmed_markdown(&rests_on);
        assert!(md.contains("#### FYI: facts worth confirming"), "{md}");
        assert!(md.contains("confirm `line_type` from a real refund payload"));
        assert!(!md.contains("Confirm before merge"));

        let env_only = unconfirmed_external_facts(
            body,
            &[fact(
                "the vendor's `line_type` on refunds; the payload was never read",
                false,
                "the field is already read the same way elsewhere",
            )],
        );
        assert_eq!(decide_verdict(&[], 0, &env_only, false), "APPROVE");

        // A description line no triage covers is listed first, as an FYI.
        let untriaged = unconfirmed_external_facts(body, &[]);
        assert!(untriaged[0].blocks);
        assert_eq!(decide_verdict(&[], 0, &untriaged, false), "APPROVE");

        // A human PR that says so in words: the reviewer's triage counts.
        let read = unconfirmed_external_facts(
            "We didn't check the vendor field.",
            &[fact(
                "the vendor's `status` field",
                true,
                "the code branches on it",
            )],
        );
        assert_eq!(read.len(), 1);
        assert_eq!(decide_verdict(&[], 0, &read, false), "APPROVE");
        assert_eq!(decide_verdict(&[], 0, &[], false), "APPROVE");
        assert_eq!(unconfirmed_markdown(&[]), "");
    }

    /// Regression: a PR approved earlier, then main merged in twice, was
    /// re-reviewed into "Questions, nothing blocking" because its
    /// description listed two staging problems as unconfirmed: a vendor's
    /// staging API returning errors the vendor has to fix, and a staging
    /// backend with no data for one area. Neither is about the change.
    #[test]
    fn staging_gaps_in_the_evidence_approve_with_notes() {
        let body = "Shows delivery estimates on the order page.\n\n**Evidence**\n\
                    - Confirmed: `eta_days` read from a real production payload (order 1001)\n\
                    - Unconfirmed: the carrier's staging API returns 502 on tracking lookups; the vendor has to fix it\n\
                    - Unconfirmed: the staging backend has no shipment rows to check the page against";
        let triaged = vec![
            fact(
                "the carrier's staging API returns 502 on tracking lookups; the vendor has to fix it",
                false,
                "a vendor sandbox outage, not the change",
            ),
            fact(
                "the staging backend has no shipment rows to check the page against",
                false,
                "staging data differs from production by design",
            ),
        ];
        let facts = unconfirmed_external_facts(body, &triaged);
        assert_eq!(facts.len(), 2, "{facts:?}");
        let verdict = decide_verdict(&[], 0, &facts, false);
        assert_eq!(verdict, "APPROVE");
        assert_eq!(verdict, "APPROVE");
        let heading = verdict_heading(
            &crate::passes::review_verdict::Verdict::approve(),
            facts.iter().filter(|f| !f.blocks).count(),
        );
        assert!(
            heading.starts_with("✅ **Approved with notes**"),
            "{heading}"
        );
        assert!(!heading.contains("Questions"));
        let md = unconfirmed_markdown(&facts);
        assert!(md.contains("#### FYI"), "{md}");
        assert!(md.contains("a vendor sandbox outage, not the change"));
        assert!(!md.contains("Confirm before merge"));
        assert!(!md.contains("isn't approved"));
        // The reviewer is handed the description's lines to triage.
        let prompt = review_user_prompt("Delivery estimates", body, "(diff)", "");
        assert!(prompt.contains("## Facts the description marks unconfirmed"));
        assert!(prompt.contains("- the staging backend has no shipment rows"));
        assert!(
            !review_user_prompt("t", "No evidence notes.", "d", "").contains("marks unconfirmed")
        );
    }

    /// A question holds the merge only when the change rests on its answer,
    /// and then it is said as a requested change.
    #[test]
    fn a_question_blocks_only_when_the_change_rests_on_it() {
        let q = |blocks: Option<bool>| Finding {
            file: "src/sync.rs".into(),
            line: 3,
            severity: "high".into(),
            category: "question".into(),
            evidence: Some("question".into()),
            title: "Confirm `status` on refunds".into(),
            body: "Confirm `status` from a real refund payload.".into(),
            blocks,
            ..Default::default()
        };
        let changed: HashMap<String, HashSet<u64>> =
            [("src/sync.rs".to_string(), [3u64].into_iter().collect())]
                .into_iter()
                .collect();
        for note in [q(None), q(Some(false))] {
            assert!(!note.holds_merge());
            assert_eq!(
                decide_verdict(std::slice::from_ref(&note), 0, &[], false),
                "APPROVE"
            );
            let p = to_postable(std::slice::from_ref(&note), &changed, &HashMap::new());
            assert!(!thread_holds_merge(&p.inline[0].body));
        }
        // The owner's policy: a question is an FYI note even when the change
        // rests on it; reviews never hold the merge on a question.
        let rests_on = q(Some(true));
        assert!(!rests_on.holds_merge());
        assert_eq!(
            decide_verdict(std::slice::from_ref(&rests_on), 0, &[], false),
            "APPROVE"
        );
        let p = to_postable(std::slice::from_ref(&rests_on), &changed, &HashMap::new());
        assert!(p.inline[0].body.contains("**FYI: "), "{}", p.inline[0].body);
        assert!(!thread_holds_merge(&p.inline[0].body));
        // An older blocking question thread no longer holds either.
        assert!(!thread_holds_merge(
            "🔴 **Is it idempotent?** (question, blocks the merge)\n\nx"
        ));
    }

    /// Whatever the inputs, a finished review's verdict is one of two.
    #[test]
    fn the_verdict_is_always_approve_or_request_changes() {
        let kinds = [
            ("bug", "verified-defect", None),
            ("bug", "unverified-concern", None),
            ("question", "question", None),
            ("question", "question", Some(false)),
            ("question", "question", Some(true)),
            ("manual-check", "unverified-concern", None),
        ];
        let findings: Vec<Finding> = kinds
            .iter()
            .map(|(category, evidence, blocks)| Finding {
                file: "a.rs".into(),
                line: 1,
                category: category.to_string(),
                evidence: Some(evidence.to_string()),
                blocks: *blocks,
                ..Default::default()
            })
            .collect();
        let facts = [fact("x", false, ""), fact("y", true, "")];
        for n in 0..=findings.len() {
            for prior in [0, 1] {
                for f in [&facts[..0], &facts[..1], &facts[..]] {
                    for verify_failed in [false, true] {
                        let v = decide_verdict(&findings[..n], prior, f, verify_failed);
                        assert!(v == "APPROVE" || v == "REQUEST_CHANGES", "{v}");
                    }
                }
            }
        }
    }

    #[test]
    fn the_heading_names_the_verdict_and_what_holds_it() {
        use crate::passes::review_verdict::{HoldKind as K, Holding, Verdict};
        let approved = verdict_heading(&Verdict::approve(), 0);
        assert_eq!(
            approved,
            "✅ **Approved**: nothing in the change needs fixing."
        );
        let notes = verdict_heading(&Verdict::approve(), 2);
        assert_eq!(
            notes,
            "✅ **Approved with notes**: nothing blocks the merge; 2 notes below are for a look."
        );
        let blocked = verdict_heading(
            &Verdict::from_holding(vec![
                Holding::new(K::Defect, "`a.rs:3` Null deref"),
                Holding::new(K::Fact, "The vendor returns cents"),
                Holding::new(K::Fact, "The table has an index"),
            ]),
            3,
        );
        assert_eq!(
            blocked,
            "❌ **Changes requested**: 1 defect to fix and 2 unconfirmed facts the change relies on.\n\n\
             **Holding the merge:**\n- `a.rs:3` Null deref\n- The vendor returns cents\n- The table has an index"
        );
        let prior = verdict_heading(
            &Verdict::from_holding(vec![
                Holding::new(K::Question, "`a.rs:9` Is it idempotent?"),
                Holding::new(K::EarlierThread, "Missing test (`b.rs:2`)"),
                Holding::new(K::Verification, "The verification run failed"),
            ]),
            0,
        );
        assert!(prior.starts_with(
            "❌ **Changes requested**: 1 question the change rests on, 1 earlier requested change still open and the verification run failed."
        ));
    }

    /// The zero case can't be written: nothing named is an approval, whatever
    /// was proposed, on every route to the heading.
    #[test]
    fn changes_requested_with_nothing_named_cannot_be_written() {
        use crate::passes::review_verdict::{may_post, HoldKind as K, Holding, Verdict};
        let nothing = Verdict::from_holding(vec![]);
        assert_eq!(nothing.event(), "APPROVE");
        let hold = crate::passes::stop_judge::test_hold(crate::passes::stop_judge::Kind::Block);
        assert!(!may_post("REQUEST_CHANGES", &nothing, Some(&hold)));
        assert!(may_post("APPROVE", &nothing, None));
        assert!(may_post("COMMENT", &nothing, None));
        // Something named, but no judged hold: refused.
        let named = Verdict::from_holding(vec![Holding::new(K::Defect, "`a.rs:1` crash")]);
        assert!(!may_post("REQUEST_CHANGES", &named, None));
        assert!(may_post("REQUEST_CHANGES", &named, Some(&hold)));
        let other = crate::passes::stop_judge::test_hold(crate::passes::stop_judge::Kind::Stop);
        assert!(!may_post("REQUEST_CHANGES", &named, Some(&other)));
        // A blank name names nothing.
        let blank = Verdict::from_holding(vec![Holding::new(K::Defect, "  ")]);
        assert_eq!(blank.event(), "APPROVE");
        assert!(!verdict_heading(&blank, 0).contains("Changes requested"));
        let src = include_str!("review_agent.rs");
        let needle = concat!("something holds", " the merge");
        assert!(!src.contains(needle));
    }
}
