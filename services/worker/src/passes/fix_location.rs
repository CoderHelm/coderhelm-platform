//! Where a ticket's fix belongs: in the code, outside it (data or settings in
//! another system), both, or not yet known.
//!
//! The planner decides this as structured output (a ```fix_location.json
//! block next to the openspec files) from what it looked up: the rule the code
//! is meant to follow, and what the data or settings show. When the code works
//! as designed and the outcome comes from a source system (a supplier's
//! setting, a CMS entry, a feature flag in another tool), the fix is a change
//! there. Overriding that system's data in code (a hardcoded list of record
//! ids) hides the real cause and goes stale, so the run reports the change to
//! make instead of opening a pull request.

use serde::{Deserialize, Deserializer, Serialize};

pub use super::triage::TicketIntent;

/// The fence the planner writes its decision in.
pub const FENCE: &str = "fix_location.json";

/// Stored next to the openspec files, so a reused plan keeps its decision.
pub const FILE: &str = "fix_location.json";

/// The run status when the whole fix is a change outside the code.
pub const STATUS_OUTSIDE: &str = "needs_outside_change";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FixLocation {
    /// A change in this code (what every run did before this field existed).
    #[default]
    Code,
    /// The code behaves as designed; data or settings in another system
    /// produce the outcome, and changing them there is the fix.
    OutsideCode,
    /// A code change and a change in another system are both needed.
    Both,
    /// The planner looked and could not tell which.
    Unknown,
}

impl FixLocation {
    /// Reads the planner's value; anything it can't name is `Unknown`.
    pub fn parse(s: &str) -> FixLocation {
        match s
            .trim()
            .to_ascii_lowercase()
            .replace(['-', ' '], "_")
            .as_str()
        {
            "code" => FixLocation::Code,
            "outside_code" | "outside_the_code" | "outside" => FixLocation::OutsideCode,
            "both" => FixLocation::Both,
            _ => FixLocation::Unknown,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            FixLocation::Code => "code",
            FixLocation::OutsideCode => "outside_code",
            FixLocation::Both => "both",
            FixLocation::Unknown => "unknown",
        }
    }
}

impl<'de> Deserialize<'de> for FixLocation {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        Ok(FixLocation::parse(&s))
    }
}

/// What the decision rests on.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FixEvidence {
    /// What was looked up (the query or tool, and a summary of what came
    /// back), one item per lookup.
    #[serde(default, deserialize_with = "string_or_list")]
    pub looked_up: Vec<String>,
    /// The rule the code is meant to follow, in plain words.
    #[serde(default)]
    pub code_rule: String,
    /// What the data or settings show.
    #[serde(default)]
    pub data_shows: String,
    /// What the decision rests on: `code` (a bug in code the planner read),
    /// `data` (stored records or a source system) or `feature` (new work,
    /// nothing wrong to trace). Decides what the trace must show.
    #[serde(default)]
    pub basis: String,
    /// What writes the wrong value, when the ticket is about one.
    #[serde(default)]
    pub producer: Producer,
    /// How many records have the same defect, from a query.
    #[serde(default)]
    pub scope: String,
    /// Which environment each lookup hit, and the data that proves it.
    #[serde(default)]
    pub environments: Vec<EnvCheck>,
    /// Existing objects close to what the ticket names, followed to the end.
    #[serde(default)]
    pub near_matches: Vec<NearMatch>,
    /// For missing or wrong data: each layer the record passes through
    /// (source, store, index or cache, page), where that layer lives and what
    /// the record looks like there. The first wrong layer is the fault.
    #[serde(default)]
    pub layers: Vec<Layer>,
}

/// One layer a record passes through, as the trace found it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Layer {
    /// What the layer is (`source warehouse`, `app database`, `search
    /// index`, `site`).
    #[serde(default)]
    pub layer: String,
    /// Where it lives: the repository that produces it (`owner/repo:path`)
    /// or the system that holds it.
    #[serde(default, rename = "where")]
    pub where_: String,
    /// What the record looks like there, from a lookup (by its id), or why
    /// it couldn't be looked up.
    #[serde(default)]
    pub shows: String,
    /// `ok`, `wrong`, `missing` or `unchecked`.
    #[serde(default)]
    pub state: String,
}

/// The one action a person takes when the run can't take the next step
/// itself, and what each outcome would mean.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NextStep {
    /// The action, exactly (`run the full rebuild of the search index`).
    #[serde(default)]
    pub action: String,
    /// Why the run can't take it itself (the access or tool it lacks).
    #[serde(default)]
    pub why_person: String,
    /// Each outcome and what it means for the fix.
    #[serde(default)]
    pub outcomes: Vec<Outcome>,
}

/// One outcome of a [`NextStep`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outcome {
    /// What the person sees (`the record appears`).
    #[serde(default, rename = "if")]
    pub if_: String,
    /// What it means (`the incremental sync skipped it`).
    #[serde(default)]
    pub means: String,
}

impl NextStep {
    /// An action and at least two outcomes, each with its meaning: a step
    /// whose result would change nothing is not worth a person's time.
    pub fn is_usable(&self) -> bool {
        !self.action.trim().is_empty()
            && self
                .outcomes
                .iter()
                .filter(|o| !o.if_.trim().is_empty() && !o.means.trim().is_empty())
                .count()
                >= 2
    }
}

/// One environment the evidence concerns, and how the planner proved a
/// lookup hit it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvCheck {
    /// The environment (`prod`, `staging`, an account or cluster name).
    #[serde(default)]
    pub env: String,
    /// The data the lookup returned that only exists in that environment,
    /// or, when unproven, the access that is missing.
    #[serde(default)]
    pub proof: String,
    /// Whether a lookup proved it.
    #[serde(default)]
    pub proven: bool,
}

/// An existing object close to what the ticket names (a similar name, the
/// same purpose), and what the planner found about it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NearMatch {
    /// The existing object.
    #[serde(default)]
    pub name: String,
    /// What the ticket names instead.
    #[serde(default)]
    pub asked_for: String,
    /// Who owns it.
    #[serde(default)]
    pub owner: String,
    /// Who can use it (grants, permissions, policies).
    #[serde(default)]
    pub grants: String,
    /// What is in it.
    #[serde(default)]
    pub contents: String,
    /// What created it (a repository file, a job), or where it was searched for.
    #[serde(default)]
    pub origin: String,
    /// The one decisive question for a person.
    #[serde(default)]
    pub question: String,
}

impl NearMatch {
    /// What the planner left unfound about it, by name.
    pub fn missing(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        for (field, value) in [
            ("owner", &self.owner),
            ("contents", &self.contents),
            ("origin", &self.origin),
            ("question", &self.question),
        ] {
            if value.trim().is_empty() {
                out.push(field);
            }
        }
        out
    }
}

/// What writes a wrong value: code (a repository file and function the
/// planner read) or a record in the source system.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Producer {
    /// `code` or `source`.
    #[serde(default)]
    pub kind: String,
    /// For code: `owner/repo:path` and the function. For a source record:
    /// the system and the record.
    #[serde(default, rename = "where")]
    pub where_: String,
}

/// The change a person makes outside the code.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutsideChange {
    /// The system the change is made in ("the supplier's system").
    #[serde(default)]
    pub system: String,
    /// Exactly what to change.
    #[serde(default)]
    pub change: String,
    /// Who makes it, or where in that system.
    #[serde(default, rename = "where")]
    pub where_: String,
    /// How to confirm it worked afterwards.
    #[serde(default)]
    pub verify: String,
    /// For a change that adds content (a block, an entry, a record): what
    /// was looked up about content of that kind already in the environment
    /// the tests use, and what came back (by id); or why it couldn't be
    /// looked up. Empty when nothing was looked up.
    #[serde(default)]
    pub existing: String,
    /// The work outside the code, in the order it must happen, each with who
    /// does it (`this_pr`, `coderhelm`, `person`) and, for a person, why
    /// CoderHelm couldn't and how to grant it (see `outside_work`).
    #[serde(default)]
    pub steps: Vec<super::outside_work::NoteStep>,
    /// The lookup behind the note: query, endpoint, result or error.
    #[serde(default)]
    pub lookup: Option<super::outside_work::ContentLookup>,
    /// Items already there that the work replaces.
    #[serde(default)]
    pub existing_items: Vec<super::outside_work::ExistingItem>,
    /// How to confirm: the query and the result it must return, the page,
    /// the end-to-end test.
    #[serde(default)]
    pub confirm: Option<super::outside_work::Confirm>,
    /// Identifiers the note uses, each with its label.
    #[serde(default)]
    pub names: Vec<super::outside_work::Labelled>,
    /// The pull request whose branch CoderHelm's steps run on, set when
    /// they start, so a later resume continues them there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placed: Option<super::outside_work::Placement>,
}

/// Words that make a change add content.
const ADD_WORDS: &[&str] = &["add", "adds", "create", "creates", "insert", "new"];
/// Words that name content a person adds in another system.
const CONTENT_WORDS: &[&str] = &[
    "block",
    "blocks",
    "document",
    "documents",
    "entry",
    "entries",
    "record",
    "records",
    "page",
    "pages",
    "item",
    "items",
    "content",
    "row",
    "rows",
    "post",
    "posts",
];

impl OutsideChange {
    fn is_usable(&self) -> bool {
        !self.change.trim().is_empty() && !self.system.trim().is_empty()
    }

    /// Whether the change asks a person to add content in another system.
    pub fn adds_content(&self) -> bool {
        let low = self.change.to_ascii_lowercase();
        let words: Vec<&str> = low
            .split(|c: char| !c.is_ascii_alphanumeric())
            .filter(|w| !w.is_empty())
            .collect();
        words.iter().any(|w| ADD_WORDS.contains(w))
            && words.iter().any(|w| CONTENT_WORDS.contains(w))
    }
}

/// The planner's structured decision.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FixDecision {
    #[serde(default)]
    pub fix_location: FixLocation,
    /// The cause, in one or two plain sentences.
    #[serde(default)]
    pub cause: String,
    #[serde(default)]
    pub evidence: FixEvidence,
    #[serde(default)]
    pub outside_change: Option<OutsideChange>,
    /// When the ticket has history (an earlier CoderHelm pull request closed
    /// without merging, a lesson or a person saying the fix is elsewhere):
    /// why a code change is still right, answering that history. Empty when
    /// the ticket has none.
    #[serde(default)]
    pub history_check: String,
    /// Every step the ticket needs to work in production, and who does each
    /// one: this PR, another repository's PR, a person or team, a vendor.
    /// The PR lists the steps outside it under "Not in this PR".
    #[serde(default)]
    pub end_to_end: Vec<EndToEndStep>,
    /// What the ticket asks for, from triage (never from the planner's
    /// block): a bug is traced to its fault; new work is not.
    #[serde(default)]
    pub intent: TicketIntent,
    /// What only a person can answer, one decision each. Shown in the plan,
    /// on the ticket and in the pull request.
    #[serde(default, deserialize_with = "string_or_list")]
    pub questions: Vec<String>,
    /// What the plan's own check found still open after the planner was
    /// sent back once (see `plan_judge`), one line each.
    #[serde(default, deserialize_with = "string_or_list")]
    pub open_gaps: Vec<String>,
    /// For a change that migrates data or content: the fields, the expand
    /// and contract migrations, the fallback and its test, the affected
    /// counts per environment (see `release_plan`).
    #[serde(default)]
    pub release: Option<super::release_plan::Release>,
    /// When the run stops without a fix because the next step is one it
    /// can't take: that one action and what each outcome would mean.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_step: Option<NextStep>,
    /// Set when the planner's own answer carried no readable decision (a
    /// format failure, never a question for a person): what was wrong with
    /// it and how the run settled where the fix belongs instead (asked the
    /// planner again for the block, or fell back from the plan itself).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub planner_failure: String,
    /// What a careful engineer settles before writing code: how a bug is
    /// reproduced first, what the touched files' history shows, who the
    /// change affects, and what is asked early with a default (see
    /// `habits`).
    #[serde(default)]
    pub habits: super::habits::Habits,
    /// Follow-up tickets the ticket's deliverable asks for: CoderHelm files
    /// them itself (`followups`), never a person.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub followup_tickets: Vec<common::followup_tickets::Draft>,
    /// The tickets and pull requests that build what this ticket needs and
    /// haven't merged yet, one each: the run waits for all of them
    /// (`change_wait`).
    #[serde(
        default,
        deserialize_with = "string_or_list",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub waits_for: Vec<String>,
}

/// One step of the whole job, and who does it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndToEndStep {
    /// What has to happen, in plain words.
    #[serde(default)]
    pub step: String,
    /// `this_pr`, `other_repo`, `person` or `vendor`.
    #[serde(default)]
    pub by: String,
    /// Who does it: a repository's PR, a team or person, the vendor.
    #[serde(default)]
    pub owner: String,
    /// `owner/repo` for a step that is code (`this_pr`, `other_repo`).
    #[serde(default)]
    pub repo: String,
}

impl EndToEndStep {
    /// Whether this step is done by the pull request in `repo`
    /// (`owner/name`). A `this_pr` step that names no repository belongs to
    /// every PR of the run.
    pub fn in_pr(&self, repo: &str) -> bool {
        let named = self.repo.trim();
        match self.by.trim() {
            "this_pr" => named.is_empty() || named.eq_ignore_ascii_case(repo),
            "other_repo" => !named.is_empty() && named.eq_ignore_ascii_case(repo),
            _ => false,
        }
    }

    /// Who does it, as the PR names them: the owner given, else the
    /// repository whose PR does it, else a plain "not named yet".
    pub fn owner_label(&self) -> String {
        let owner = one_line(&self.owner);
        if !owner.is_empty() {
            return owner;
        }
        match self.repo.trim() {
            "" => "not named yet".to_string(),
            r => format!("a pull request in {r}"),
        }
    }
}

pub(crate) fn string_or_list<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum OneOrMany {
        One(String),
        Many(Vec<String>),
    }
    Ok(match Option::<OneOrMany>::deserialize(d)? {
        None => Vec::new(),
        Some(OneOrMany::One(s)) if s.trim().is_empty() => Vec::new(),
        Some(OneOrMany::One(s)) => vec![s],
        Some(OneOrMany::Many(v)) => v.into_iter().filter(|s| !s.trim().is_empty()).collect(),
    })
}

/// What the run does with the plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    /// Implement and open a pull request, as before.
    Code,
    /// No branch, no pull request: report the change to make outside the code.
    OutsideOnly,
    /// Implement the code part; the PR and the ticket also carry the outside change.
    CodeAndOutside,
    /// Not sure where the fix belongs: report what was found and ask.
    Ask,
}

impl FixDecision {
    /// Adds the plan check's open gaps, each said once: the checks run
    /// line by line (a task, an item), and one finding read on five task
    /// lines is still one gap.
    pub fn add_gaps<I: IntoIterator<Item = String>>(&mut self, lines: I) {
        for l in lines {
            let l = l.trim().to_string();
            if !l.is_empty() && !self.open_gaps.iter().any(|g| g.trim() == l) {
                self.open_gaps.push(l);
            }
        }
    }

    /// What the decision actually supports. An outside change with nothing to
    /// change is not a decision: it is reported as unknown, never coded around.
    pub fn effective_location(&self) -> FixLocation {
        let usable = self
            .outside_change
            .as_ref()
            .is_some_and(OutsideChange::is_usable);
        match self.fix_location {
            FixLocation::OutsideCode | FixLocation::Both if !usable => FixLocation::Unknown,
            l => l,
        }
    }
}

/// Whether a layer's `where` is code in a repository (`owner/repo:path`),
/// as opposed to a system that holds data.
fn is_code_layer(l: &Layer) -> bool {
    let w = l.where_.trim();
    w.split_once(':')
        .is_some_and(|(repo, path)| repo.contains('/') && !repo.contains(' ') && !path.is_empty())
}

/// The kind of a layer, from its name's first word (`source`, `store`,
/// `index`, `page`).
fn layer_kind(l: &Layer) -> String {
    l.layer
        .split(|c: char| !c.is_alphanumeric())
        .find(|w| !w.is_empty())
        .unwrap_or("")
        .to_ascii_lowercase()
}

/// A wrong value from a source that has a working alternative in our own
/// reach: the trace shows a layer of the same kind as a wrong one holding
/// a working value (a sibling field, a parent record, a second source of the
/// same thing), and a layer that is code in one of our repositories, which
/// passes the wrong one along. Our code chooses which value reaches the
/// page, so the fix is in that code: prefer, or fall back to, the working
/// value. `None` when the trace shows no such alternative.
///
/// A ticket once reported a broken image on a page: a source record held an
/// address that returned an error, a second source record of the same kind
/// held a working one, and our pipeline gave the first priority. The run
/// called it a change outside the code (edit the source record), though a
/// thousand other records carried addresses of the same kind and our own
/// pipeline already had the working one in hand.
pub fn working_alternative(d: &FixDecision) -> Option<String> {
    let layers = &d.evidence.layers;
    let code = layers.iter().find(|l| is_code_layer(l))?;
    let state = |l: &Layer| l.state.trim().to_ascii_lowercase();
    let wrong: Vec<&Layer> = layers
        .iter()
        .filter(|l| state(l) == "wrong" && !is_code_layer(l))
        .collect();
    let ok = layers.iter().find(|o| {
        state(o) == "ok"
            && !is_code_layer(o)
            && !o.shows.trim().is_empty()
            && wrong
                .iter()
                .any(|w| !layer_kind(w).is_empty() && layer_kind(w) == layer_kind(o))
    })?;
    Some(format!(
        "Your trace shows a working value in reach: `{}` holds \"{}\", and `{}` ({}) is our code, which passes the broken value along instead. A broken source value that our code chooses over a working one is a code fix: make that code prefer, or fall back to, the working value (`code`, or `both` when the source record should be corrected too), with a test of the fallback. `outside_code` is right only when no layer our code reads holds a working value.",
        ok.layer.trim(),
        common::truncate_str(ok.shows.trim(), 160),
        code.where_.trim(),
        code.layer.trim()
    ))
}

/// What a settled decision about data still lacks, in plain instructions
/// (empty when nothing is missing): a lookup at all, what writes the wrong
/// value, that code named as the writer was actually opened in this run
/// (`read_paths`: `owner/repo:path` of every file the planner read), and how
/// many records share the defect.
/// Whether the decision traces the problem to code the planner opened in
/// this run: a bug in the code itself (a style, a branch, a mapping) rests on
/// that code, and no data lookup could add to it.
fn rests_on_opened_code(d: &FixDecision, read_paths: &[String]) -> bool {
    let p = &d.evidence.producer;
    let cited = p.where_.trim();
    p.kind.trim() == "code"
        && !cited.is_empty()
        && read_paths.iter().any(|r| {
            let file = r.split_once(':').map_or(r.as_str(), |(_, f)| f);
            !file.is_empty() && cited.contains(file)
        })
}

/// What the decision itself says it opened: the file it names as writing
/// the wrong value. For a plan written on a person's machine, whose reads
/// this server doesn't see; the plan still has to name it.
pub fn opened_as_written(d: Option<&FixDecision>) -> Vec<String> {
    d.map(|d| d.evidence.producer.where_.trim())
        .filter(|w| !w.is_empty())
        .map(|w| {
            let path = w.split_whitespace().next().unwrap_or(w).trim_matches('`');
            vec![path.to_string()]
        })
        .unwrap_or_default()
}

/// Whether the decision rests on data it never looked up: its basis is
/// data, it could look things up and it made no lookup.
pub fn needs_lookup(
    d: Option<&FixDecision>,
    can_look_up: bool,
    lookups: usize,
    _read_paths: &[String],
) -> bool {
    can_look_up && lookups == 0 && d.is_some_and(|d| basis_of(d) == "data")
}

pub fn gaps(
    d: Option<&FixDecision>,
    can_look_up: bool,
    lookups: usize,
    read_paths: &[String],
) -> Vec<String> {
    let Some(d) = d else { return Vec::new() };
    let mut out = Vec::new();
    let basis = basis_of(d);
    let settled = matches!(
        d.fix_location,
        FixLocation::Code | FixLocation::OutsideCode | FixLocation::Both
    );
    if basis == "data" && can_look_up && lookups == 0 {
        out.push("Your decision rests on data, but you made no lookups. Check the records the ticket and the comments name against the connected data (stored values by id, and the sync or pipeline that writes them).".to_string());
    }
    // New work, upkeep and questions have no fault to trace: no producer of
    // a wrong value, no count of records sharing a defect.
    if !settled || basis == "feature" || !d.intent.is_bug() {
        return out;
    }
    if basis.is_empty() {
        out.push("Say what your decision rests on (`basis`): `code` when the bug is in code you read, `data` when it depends on stored records or a source system, `feature` for new work.".to_string());
        return out;
    }
    let p = &d.evidence.producer;
    if d.fix_location == FixLocation::OutsideCode {
        if let Some(why) = working_alternative(d) {
            out.push(why);
        }
    }
    if p.kind.trim() == "code" && d.fix_location == FixLocation::OutsideCode {
        out.push("You found that code writes the wrong value, so it is our bug: the fix is in that code (`code`, or `both` when a source record must change too), not outside it. A display fallback alone isn't the fix.".to_string());
    }
    match p.kind.trim() {
        "code" => {
            let cited = p.where_.trim();
            if cited.is_empty() {
                out.push("Name the file and function that write the wrong value (`producer.where`: owner/repo:path:line function).".to_string());
            } else if !rests_on_opened_code(d, read_paths) {
                out.push(format!(
                    "You named `{cited}` as what writes the wrong value but didn't open it in this run. Read the code that writes it (the write statement itself) before deciding."
                ));
            }
        }
        "source" if !p.where_.trim().is_empty() => {}
        _ => out.push("Say what writes the wrong value (`producer`): the code (repository file and function) or the source record. Read it before deciding.".to_string()),
    }
    if d.evidence.scope.trim().is_empty() {
        out.push("Say how widespread it is (`scope`): how many records have the same defect (from a query), or how many places in the code.".to_string());
    }
    out
}

/// The decision's basis as declared; for a decision without one, what its
/// producer says (`code` or `data`), else `feature` when it claims nothing
/// about data. Empty when it can't be told.
fn basis_of(d: &FixDecision) -> &'static str {
    match d.evidence.basis.trim() {
        "code" => return "code",
        "data" => return "data",
        "feature" => return "feature",
        _ => {}
    }
    if !d.intent.is_bug() {
        return "feature";
    }
    match d.evidence.producer.kind.trim() {
        "code" => "code",
        "source" => "data",
        _ if d.evidence.data_shows.trim().is_empty() => "feature",
        _ => "",
    }
}

/// What a decision that stops without a fix still lacks: the one action a
/// person takes next and what each outcome means. Only a bug or a question
/// that ends `unknown` needs one; new work asks its questions instead.
pub fn next_step_gaps(d: Option<&FixDecision>) -> Vec<String> {
    let Some(d) = d else { return Vec::new() };
    let stops = d.effective_location() == FixLocation::Unknown
        && matches!(d.intent, TicketIntent::Bug | TicketIntent::Question);
    if !stops || d.next_step.as_ref().is_some_and(NextStep::is_usable) {
        return Vec::new();
    }
    vec!["Your decision stops without a fix. First take every next step you can yourself (look it up, read the other repositories, query the data). Then fill `next_step`: the ONE action a person must take that you can't (say why in `why_person`), and at least two `outcomes`, each with what it would mean for the fix (for example: \"run the full rebuild\"; if the record appears, the incremental sync skipped it; if not, the inclusion rule drops it).".to_string()]
}

/// The message that sends a planner back with what its decision lacks.
pub fn send_back(gaps: &[String]) -> String {
    format!(
        "Before this decision stands:\n{}\nThen answer with `data_shows` saying only what your lookups returned. {}",
        gaps.iter().map(|g| format!("- {g}")).collect::<Vec<_>>().join("\n"),
        common::run_questions::CHANGED_FILES_ONLY
    )
}

/// A decision still missing part of its trace after being sent back: no
/// code is written on it. It becomes `unknown`, saying what is missing.
pub fn mark_untraced(mut d: FixDecision, gaps: &[String]) -> FixDecision {
    d.fix_location = FixLocation::Unknown;
    d.cause = format!(
        "Not traced far enough to decide ({}): {}",
        gaps.first()
            .map(String::as_str)
            .unwrap_or("the trace is incomplete"),
        d.cause.trim()
    );
    d
}

/// Pure: every lookup a planner made, from the data sources (`live`) and
/// the monitoring tools (`ops`: CloudWatch metrics, New Relic, AWS WAF,
/// Airflow). A decision is "unchecked" only when this is zero.
pub fn lookups_made(live: usize, ops: usize) -> usize {
    live + ops
}

/// A decision still unchecked after being sent back: no code is written on
/// it. It becomes `unknown`, saying the data wasn't checked.
pub fn mark_unchecked(mut d: FixDecision) -> FixDecision {
    d.fix_location = FixLocation::Unknown;
    d.cause = format!(
        "Not checked against the data (no lookups were made): {}",
        d.cause.trim()
    );
    d
}

/// How the run proceeds. A plan without a decision (a model that left the
/// block out, or one that didn't read) is not a code plan: where the fix
/// belongs was never decided, so the run asks instead of coding.
pub fn route(decision: Option<&FixDecision>) -> Route {
    match decision.map(FixDecision::effective_location) {
        None => Route::Ask,
        Some(FixLocation::Code) => Route::Code,
        Some(FixLocation::OutsideCode) => Route::OutsideOnly,
        Some(FixLocation::Both) => Route::CodeAndOutside,
        Some(FixLocation::Unknown) => Route::Ask,
    }
}

/// The sentinel tasks.md carries when the planner plans no code.
pub const NO_CODE_CHANGE: &str = "NO_CODE_CHANGE:";

/// How the run proceeds for this plan. A plan that says it changes no code
/// but decided `code` contradicts itself: nothing would be implemented, so it
/// is reported and asked about instead.
pub fn route_for_plan(decision: Option<&FixDecision>, tasks: &str) -> Route {
    match route(decision) {
        Route::Code | Route::CodeAndOutside if tasks.trim_start().starts_with(NO_CODE_CHANGE) => {
            Route::Ask
        }
        // The plan stops on a question (an outside step handed to a person
        // with no reason, see `plan::unjustified_stop`): the run asks it
        // before posting any outside note.
        Route::CodeAndOutside | Route::OutsideOnly
            if tasks.trim_start().starts_with("CLARIFICATION_NEEDED:") =>
        {
            Route::Code
        }
        // Something outside the code never replaces the code change the
        // plan makes: a plan with tasks is implemented and its pull request
        // opened, and the outside part rides along (done by CoderHelm where
        // it can, the rest listed once for a person). A run once ended with
        // "do this, then I'll do it" and no pull request.
        Route::OutsideOnly if plans_code(tasks) => Route::CodeAndOutside,
        r => r,
    }
}

/// How a run goes on when a person's feedback says (part of) the fix is
/// outside the code: the code change stays and its pull request stays open
/// whenever the plan changed code and the pull request carries it, with the
/// outside part attached ([`Route::CodeAndOutside`], as [`route_for_plan`]
/// routes a plan); only a pull request that changes nothing the plan
/// decided as code is closed ([`Route::OutsideOnly`]).
pub fn route_for_feedback(planned: Option<&FixDecision>, pr_changed_files: u64) -> Route {
    let planned_code = match planned {
        Some(d) => matches!(route(Some(d)), Route::Code | Route::CodeAndOutside),
        // A run that opened a pull request with no recorded decision coded
        // what its plan named.
        None => true,
    };
    if pr_changed_files > 0 && planned_code {
        Route::CodeAndOutside
    } else {
        Route::OutsideOnly
    }
}

/// `planned` with the outside part a person named added: the location is
/// both, and the outside change is the planner's when it had one, else
/// what the person said.
pub fn with_outside_part(planned: Option<&FixDecision>, where_: &str, cause: &str) -> FixDecision {
    let mut d = planned.cloned().unwrap_or_default();
    d.fix_location = FixLocation::Both;
    let usable = d
        .outside_change
        .as_ref()
        .is_some_and(OutsideChange::is_usable);
    if !usable {
        d.outside_change = Some(OutsideChange {
            system: if where_.trim().is_empty() {
                "the system that holds this data".to_string()
            } else {
                where_.trim().to_string()
            },
            change: cause.trim().to_string(),
            ..Default::default()
        });
    }
    if d.cause.trim().is_empty() {
        d.cause = cause.trim().to_string();
    }
    d
}

/// Whether a plan's tasks change code: anything but the sentinels that say
/// it changes none.
pub fn plans_code(tasks: &str) -> bool {
    let t = tasks.trim_start();
    !t.is_empty()
        && !t.starts_with(NO_CODE_CHANGE)
        && !t.starts_with("NO_CHANGES_NEEDED:")
        && !t.starts_with("CLARIFICATION_NEEDED:")
}

/// The report as Jira shows it: the Jira app turns each paragraph into one
/// plain-text paragraph (no markdown, single newlines become spaces), so
/// every line becomes its own paragraph and the emphasis marks go.
pub fn jira_text(markdown: &str) -> String {
    markdown
        .lines()
        .map(|l| l.replace("**", "").trim().to_string())
        .filter(|l| !l.is_empty())
        .map(|l| match l.strip_prefix("- ") {
            Some(item) => format!("• {item}"),
            None => l,
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// The decision in the planner's reply with the ticket's intent from
/// triage on it (the planner's block never sets it).
pub fn parse_for(response: &str, intent: TicketIntent) -> Option<FixDecision> {
    parse(response).map(|mut d| {
        d.intent = intent;
        d
    })
}

/// The decision in the planner's reply, if it wrote one that reads.
pub fn parse(response: &str) -> Option<FixDecision> {
    match parse_detailed(response) {
        Ok(d) => Some(d),
        Err(BlockProblem::Missing) => None,
        Err(p) => {
            tracing::warn!(problem = %p.describe(), "Planner's fix_location block didn't read");
            None
        }
    }
}

/// Why a planner's reply has no decision that reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlockProblem {
    /// No ```fix_location.json fence at all.
    Missing,
    /// The fence opens but never closes: the answer was cut off (usually
    /// at the output limit, since the block comes last).
    Unterminated,
    /// The fence closes but its JSON doesn't read.
    Invalid(String),
}

impl BlockProblem {
    /// For the run's notes and record.
    pub fn describe(&self) -> String {
        match self {
            BlockProblem::Missing => "the planner's answer had no fix_location block".to_string(),
            BlockProblem::Unterminated => {
                "the planner's fix_location block was cut off before it closed".to_string()
            }
            BlockProblem::Invalid(e) => format!(
                "the planner's fix_location block didn't read as JSON ({})",
                common::truncate_str(e, 160)
            ),
        }
    }

    /// A short kind for analytics.
    pub fn kind(&self) -> &'static str {
        match self {
            BlockProblem::Missing => "fix_location_missing",
            BlockProblem::Unterminated => "fix_location_cut_off",
            BlockProblem::Invalid(_) => "fix_location_malformed",
        }
    }
}

/// The decision in the planner's reply, or what is wrong with it.
pub fn parse_detailed(response: &str) -> Result<FixDecision, BlockProblem> {
    let marker = format!("```{FENCE}");
    let start = response.find(&marker).ok_or(BlockProblem::Missing)?;
    let Some(nl) = response[start..].find('\n') else {
        return Err(BlockProblem::Unterminated);
    };
    let body_start = start + nl + 1;
    let closed = response[body_start..].find("```").map(|i| body_start + i);
    let raw = response[body_start..closed.unwrap_or(response.len())].trim();
    match serde_json::from_str::<FixDecision>(raw) {
        Ok(mut d) => {
            // What the ticket asks for comes from triage, never the block.
            d.intent = TicketIntent::default();
            // What is still open is the plan check's to say.
            d.open_gaps.clear();
            // How a missing block was settled is the run's to say.
            d.planner_failure.clear();
            Ok(d)
        }
        Err(_) if closed.is_none() => Err(BlockProblem::Unterminated),
        Err(e) => Err(BlockProblem::Invalid(e.to_string())),
    }
}

/// The one cheap call that asks the planner again for only its decision,
/// when its answer carried none that reads: the ticket, the plan it wrote
/// and the block's shape. No tools, no research: the plan is already made.
pub fn reask_prompt(
    title: &str,
    intent: TicketIntent,
    problem: &BlockProblem,
    proposal: &str,
    design: &str,
    tasks: &str,
    also: &[String],
) -> String {
    // What the plan's checks asked the block to carry (a data migration's
    // `release`): a re-ask that left it out lost it, and the check then
    // found it missing with no turn left to write it.
    let also = if also.is_empty() {
        String::new()
    } else {
        let lines: Vec<String> = also
            .iter()
            .map(|g| format!("- {}", common::truncate_str(g.trim(), 1500)))
            .collect();
        format!(
            "\n\n## The plan's checks also need in the block\nWrite these fields in the same block, \
             from the plan:\n{}",
            lines.join("\n")
        )
    };
    format!(
        "You planned this ticket, but {problem}. Write that block now, from the plan below, and \
         nothing else: no other text, no other files.\n\n\
         ## Ticket\nTitle: {title}\nTriage read it as: {intent}\n\n\
         ## Your plan\n### proposal.md\n{proposal}\n\n### design.md\n{design}\n\n### tasks.md\n{tasks}\n\n\
         ## The block\n\
         - `fix_location`: `code` when the tasks change files in the repository (new work always is, \
         unless a person or vendor does part of it: then `both`), `outside_code` only when the plan \
         itself says the fix is a change in another system, `unknown` only when tasks.md says \
         `NO_CODE_CHANGE:`.\n\
         - `cause`: one or two sentences, from the plan.\n\
         - `evidence.basis`: `feature` for new work, `code` or `data` for a bug.\n\
         - `questions`: only what the plan says a person must decide, each naming the options; [] \
         when none.\n\
         - `outside_change`: null unless `outside_code` or `both`, then `system` and `change`.{also}\n\n\
         ```{FENCE}\n{{\"fix_location\": \"code\", \"cause\": \"...\", \"evidence\": {{\"basis\": \"feature\"}}, \"outside_change\": null, \"questions\": []}}\n```",
        problem = problem.describe(),
        intent = intent.as_str(),
        proposal = common::truncate_str(proposal.trim(), 6000),
        design = common::truncate_str(design.trim(), 6000),
        tasks = common::truncate_str(tasks.trim(), 6000),
    )
}

/// Where the fix belongs when the planner gave no decision that reads,
/// even after being asked once more: decided from the plan itself, never
/// by asking a person. New work or upkeep, and a plan whose tasks name
/// files in the repository, is `code`; a plan that says it changes no code
/// is `unknown` with its own line as the cause. `None` when the plan has
/// nothing to decide from (no tasks): that is a planner failure.
pub fn fallback(intent: TicketIntent, tasks: &str, failure: &str) -> Option<FixDecision> {
    let t = tasks.trim_start();
    if t.is_empty() || t.starts_with("NO_CHANGES_NEEDED:") || t.starts_with("CLARIFICATION_NEEDED:")
    {
        return None;
    }
    let mut d = FixDecision {
        intent,
        planner_failure: failure.to_string(),
        ..Default::default()
    };
    if let Some(line) = t.strip_prefix(NO_CODE_CHANGE) {
        d.fix_location = FixLocation::Unknown;
        d.cause = line.trim().to_string();
        return Some(d);
    }
    let files = super::feature::plan_files::planned_files(tasks);
    let new_work = matches!(intent, TicketIntent::Feature | TicketIntent::Chore);
    if !new_work && files.is_empty() {
        return None;
    }
    d.fix_location = FixLocation::Code;
    d.evidence.basis = if new_work { "feature" } else { "code" }.to_string();
    let names: Vec<&str> = files.iter().take(5).map(|f| f.path.as_str()).collect();
    d.cause = if names.is_empty() {
        "The plan's tasks change this repository's code.".to_string()
    } else {
        format!(
            "The plan's tasks change {} in this repository.",
            names.join(", ")
        )
    };
    Some(d)
}

/// What a run asks a person when it stops without a fix: the plan's own
/// questions not answered already and fit to ask (see
/// `run_questions::too_open`), else one concrete question built from what
/// the run found, with the options it considered. Never an open "where
/// does the fix belong". Empty when there is nothing concrete to ask.
pub fn person_questions(
    d: &FixDecision,
    answers: &[common::run_questions::Answer],
    tasks: &str,
) -> Vec<common::run_questions::Question> {
    use common::run_questions::{too_open, unanswered, Question};
    let renumber = |qs: Vec<Question>| -> Vec<Question> {
        qs.into_iter()
            .enumerate()
            .map(|(i, q)| Question {
                id: format!("q{}", i + 1),
                ..q
            })
            .collect()
    };
    let own: Vec<Question> = unanswered(common::run_questions::from_lines(&d.questions), answers)
        .into_iter()
        .filter(|q| too_open(q).is_none())
        .collect();
    if !own.is_empty() {
        return renumber(own);
    }
    let why = common::truncate_str(&one_line(&d.cause), 600).to_string();
    let q = |question: String, suggestions: Vec<String>| Question {
        id: "q1".to_string(),
        question,
        why: why.clone(),
        suggestions,
        ..Default::default()
    };
    let built = if let Some(n) = d.next_step.as_ref().filter(|n| n.is_usable()) {
        q(
            format!(
                "Can you {} and tell me what you see?",
                one_line(&n.action).trim_end_matches('.')
            ),
            n.outcomes
                .iter()
                .filter(|o| !o.if_.trim().is_empty())
                .map(|o| one_line(&o.if_))
                .collect(),
        )
    } else if let Some(c) = d
        .outside_change
        .as_ref()
        .filter(|c| !c.change.trim().is_empty())
    {
        let system = if c.system.trim().is_empty() {
            "another system".to_string()
        } else {
            one_line(&c.system)
        };
        q(
            format!(
                "I think the fix is this change in {system}: {}. Is that the fix, or should I change the code instead?",
                one_line(&c.change).trim_end_matches('.')
            ),
            vec![
                format!("Yes: make that change in {system}"),
                "No: change the code in this repository".to_string(),
            ],
        )
    } else {
        let files: Vec<String> = super::feature::plan_files::planned_files(tasks)
            .into_iter()
            .take(5)
            .map(|f| f.path)
            .collect();
        if !files.is_empty() {
            q(
                format!(
                    "I plan to change {}. Go ahead, or does it need anything else?",
                    files.join(", ")
                ),
                vec![
                    "Go ahead with this plan".to_string(),
                    "It also needs: (say what)".to_string(),
                ],
            )
        } else if let Some(line) = tasks.trim_start().strip_prefix(NO_CODE_CHANGE) {
            q(
                format!(
                    "I found no code change to make: {}. Is that right?",
                    one_line(line).trim_end_matches('.')
                ),
                vec![
                    "Yes: nothing to change in the code".to_string(),
                    "No: the code should change (say where)".to_string(),
                ],
            )
        } else if !why.is_empty() {
            q(
                "I stopped before changing code for the reason above. I recommend changing the \
                 code in this repository; go ahead?"
                    .to_string(),
                vec![
                    "Go ahead and change the code".to_string(),
                    "No: the fix is somewhere else (say where)".to_string(),
                ],
            )
        } else {
            return Vec::new();
        }
    };
    unanswered(vec![built], answers)
}

/// The planner's instructions for the decision, appended to its prompt, by
/// what the ticket asks for: a bug is traced to where its fault is; new
/// work, upkeep and questions are not framed as a fault. Every plan gets the
/// rules on the ticket's earlier pull requests, environments and near
/// matches, and the end-to-end checklist with the block.
pub fn planner_guidance(intent: TicketIntent) -> String {
    let framing = match intent {
        TicketIntent::Bug => format!("{BUG_GUIDANCE}\n\n{MISSING_DATA_GUIDANCE}"),
        TicketIntent::Feature | TicketIntent::Chore => NEW_WORK_GUIDANCE.to_string(),
        TicketIntent::Question => format!("{QUESTION_GUIDANCE}\n\n{MISSING_DATA_GUIDANCE}"),
    };
    format!(
        "{framing}\n\n{EVERY_PLAN_GUIDANCE}\n\n{CHECKLIST_GUIDANCE}\n\n{}",
        super::habits::planner_guidance(intent.is_bug())
    )
}

/// For a ticket about data that is missing or wrong (a record that should
/// show and doesn't, a value that is off): how to find the first layer
/// where it goes wrong, across every repository and source the team has.
pub const MISSING_DATA_GUIDANCE: &str = r#"## Missing or wrong data (a record that should show and doesn't, a wrong value)

Trace the record through every layer it passes, in order, and find the FIRST layer where it is wrong or missing. That layer is where the fault is.
- Reproduce first, past every cache: add a cache-busting query parameter to the page or API URL and confirm the response was a cache miss.
- Name the layers first: where the record starts (a source system or warehouse), where it is stored (the app database), where it is copied for reading (a search index, a cache), and where it is shown (the page or API). Record each one in `evidence.layers`: the repository or system that holds it, and what the record looks like there.
- The code that produces a layer is often in another of the team's repositories (a sync, an indexer or a pipeline job in a data or pipelines repository). When a search in this repository finds nothing, search the team's other repositories by the same names before you call a step unknown; pass `repo` to `search_code`, `read_file_lines` and `list_directory`. Read only; the fix still goes where the fault is.
- Look records up by their stable ids, never by display names: names can be hidden, renamed or shared by several records. When two findings disagree about one record (the same record under two ids, two values for one field), settle which is right before you build on either.
- Before reading a field's meaning from its name, read the code that writes it. A field can be copied from another field or filled by a default, and then its name says nothing.
- For an incremental sync, compare the record's change time (`updated_at` or the like) with the sync's cursor or last run mark, and read the sync's recent runs and warnings, before you suspect a business rule. A record changed before the cursor moved past it, or a run that failed or warned, explains a missing record without any rule being wrong.
- Every layer looking healthy while the person still can't see the record means the trace is incomplete, not done. Find the exact query the client sends (its filters, sort, page size), run it, and remove one filter at a time until the record comes back. Diff its fields against a similar record that does show.
- In every date comparison, check the time zone of each side: a stored wall-clock time compared with a UTC instant shifts records across the boundary.
- Measure the blast radius: how many records share the defect, and which other pages, queries or paths use the same filter. The fix covers every one of them.
- A fix is proven only when the real API response or page shows the record. A matching filter or a passing test is not that proof: until that check runs, call the fix unproven and name the exact check.
- Never print or fetch credentials to answer a question (production secrets, API keys, tokens). If one reaches a tool's output, stop using it and put "rotate this credential" first in what you report.
- When the ticket is about production, check production data directly with the connected sources.
- Use the team's own tools and data sources first (the tools named for this team, its saved lookups, its knowledge bases); they were built for exactly these questions. Never guess what a lookup can show.
- When the next step is one you can't take (a job only a person can run, access you don't have), don't ask an open question: set `fix_location` to `unknown` and fill `next_step` with that one action and what each outcome would mean."#;

/// For a ticket that asks for something new (or upkeep): what to build, not
/// where a fault is.
const NEW_WORK_GUIDANCE: &str = r#"## This ticket asks for new work (not a bug)

Triage read this ticket as something new to build (or upkeep), not as a fault. Don't frame it as a bug: there is no "is the code or the data at fault" question and no root cause to trace.
- Say what to build: each object, file and setting to create or change, which repository each lives in, and the order the pull requests merge.
- Look at what exists first: the pattern the team's repositories use for the same kind of thing (copy it), and anything already close to what the ticket names (see "Something close to what the ticket names" below).
- Ask only what a person must decide: put each in `questions`, one decision per question, specific (name the options you found). Never ask what a lookup, the code or the ticket's history can answer.
- Set `fix_location` to `code`, or `both` when a person or a vendor makes part of it outside the code. Use `unknown` only when a question in `questions` blocks every task; then tasks.md is `NO_CODE_CHANGE: <the blocking question>`.
- `evidence.basis` is `feature`; `producer` and `scope` stay empty; `cause` says in one or two sentences what is being built and why.
- If an earlier pull request for this ticket already holds the design, build on it: plan code again and say in `history_check` what you kept, what changes this time and why."#;

/// For a ticket that asks a question: answer it, don't trace a fault.
const QUESTION_GUIDANCE: &str = r#"## This ticket asks a question (not a bug)

Triage read this ticket as a request for information. Answer it from what you can read and look up; don't frame it as a fault.
- Put the answer in `cause`, each lookup behind it in `looked_up`, and what only a person can decide in `questions`.
- When the ticket also asks for a change, plan it as new work (`code`); otherwise set `fix_location` to `unknown` and tasks.md to `NO_CODE_CHANGE: <the answer in one line>`.
- `evidence.basis` is `feature`; `producer` and `scope` stay empty."#;

/// Every plan, whatever the ticket asks for.
pub const EVERY_PLAN_GUIDANCE: &str = r#"## Earlier pull requests for this ticket (every plan)

When the prompt lists earlier pull requests for this ticket (CoderHelm's or anyone's, in any of the team's repositories), they are the ticket's own history. Read each one listed (its description, review threads, comments and how it ended) before you plan.
- Reuse what was right in them. Say in `history_check` what changes this time and why, naming each pull request by number (`#123`).
- A pull request closed without merging: when its comments give the reason, build on it. When they don't, write in `history_check` who closed it and the date, exactly as the close event is listed, and ask ONE question about why in `questions`. Never write that you couldn't find out why it was closed while its close event is listed.

## Which environment a lookup hit (every plan that looks things up)

When the change or the evidence concerns more than one environment (production and staging, several accounts or clusters) and a live data source is connected, prove which environment each lookup hit with data that only exists there: a record, a name or a setting that the team's instructions or the source's guide name for that environment, or one only that environment has. Record it in `evidence.environments`, one entry per environment, quoting that data in `proof`.
- Never write that you didn't confirm which environment you queried while a lookup could confirm it: make that lookup.
- When no connected source reaches an environment, add it with `proven: false` and name the missing access in `proof`.

## Something close to what the ticket names (every plan)

When a lookup or a search finds an existing object close to what the ticket names (a similar name, the same purpose: a schema, user, role, table, bucket, queue, job, secret), follow it to the end before you plan around it:
- who owns it, what grants or permissions it has, and what is in it (look them up);
- what created it: search the team's repositories for its name.
Record it in `evidence.near_matches` with those findings and ONE decisive question for a person (for example "use the existing X instead of creating Y?"), and put that question in `questions` too."#;

/// For a bug: find where the fault is before planning code.
const BUG_GUIDANCE: &str = r#"## Where the fix belongs (decide before you plan code)

Before writing tasks, decide whether the fix belongs in this code at all.

- Find the rule the code is meant to follow for the case in the ticket (read the code path; read its comments, names and tests for intent).
- When a live source, data lookup or check can show the actual record or setting, look it up and compare it with that rule.
- Debug it; don't guess. For a wrong value on a page or in a result:
  - Find the exact field the code reads to produce it (for example the id a displayed name or address is looked up by), then look up that stored value for the ticket's own records by id. A display name, label or short code is not the value: several records can share one.
  - Follow it hop by hop (the record, the row it points to, the setting it is matched against) until you reach the value that is shown.
  - When a saved lookup doesn't return the field you need, write your own read-only query against the connected database.
  - When the ticket names a page you can check with `check_url`, look at what it shows.
  - Your cause must explain the exact wrong value in the ticket (why that one and not another). If it doesn't, keep looking.
  - Production first: every claim about data or behaviour comes from production; use a test environment only to try a change. Label each check with where it ran (for example `[prod database]`, `[staging API]`).
  - Values, not schema: confirm a field by querying it on the same path the failing screen uses and reading the value it returns. A field existing in a schema or type says nothing about what it holds.
  - Record the value at every step it passes through (source record, pipeline output, database, search index, API response, the code that maps it, the page). The first step where it is wrong is where the bug is.
  - When the data comes from another system and a copy of that system's own records is connected (a raw or staging copy in a warehouse), compare the source record with what the pipeline wrote, so you know whether the source, the pipeline or the code is wrong.
  - Don't stop at "not sure where the fix belongs" while you can still read the code that serves the request: read the handler or resolver that actually answers it.
  - Start from what was actually shown: check the page with `check_url` and `find` (the record id, the field, the wrong text), or query the live API, before reading the code you expect ran.
  - A field's name can carry another record's value. Read what the code that fills it assigns (the resolver, serializer or mapper), then confirm it with a live query.
  - A value on a parent record (a group, a category, a summary) is not the value of each item under it. Anything shown for one item must come from that item; check whether a parent spans items with different values.
  - Data often lives in several copies (the database, search indexes, caches). Compare them before calling something a sync or cache problem.
  - Timestamps copied from a source system are the source's, not when the row was written.
  - Before showing a per-item value instead of the parent's, look for items whose value has nothing to show (no mapping, an internal record) and keep the parent's as the fallback.
  - When the trace crosses repositories, read the files in those repositories; a path belongs to the repository that contains it. Plan one change per repository, in the order they must ship.
- What people wrote on the ticket are leads, not facts. Check a person's finding against the data before you build on it, and say which lookup confirmed it.
- When the wrong value is written by a sync or pipeline, the producer is where the cause usually is: read that pipeline's code (in its repository) and the rows it writes. A change in the code that reads the data instead is a workaround; plan one only when you can say why the producer can't or shouldn't be fixed.
- If a person says the fix is tracked in another ticket, check that ticket's fix against your own trace. If it covers the cause you found, use `outside_code` naming that ticket. If your trace finds a deeper cause it doesn't cover, say so and plan the fix for that cause; the other ticket can stay as a safeguard.
- Never call a cause settled while you haven't read the code that writes the wrong value. If you write "I did not read" about the step that produces it, read it before deciding.
- When records that should be separate are merged, or a value flips between runs, read the table's unique constraints AND unique indexes (query both `pg_constraint` and `pg_indexes`: a unique key is often only a unique index, sometimes partial with a `WHERE`, and then `pg_constraint` shows nothing), the upsert's conflict target (`ON CONFLICT`) and the code that matches existing rows: a key that leaves out a field forces records that differ in that field into one, and the last write wins.
- Only call it a data problem when the source system's own record holds the wrong value: look the record up in the source (or its raw copy) and quote the value. If the source is right and ours is wrong, it is our bug, in the code that copies or transforms it.
- "Can't reproduce" is a finding, not noise: when a value differs between checks, look for what rewrites it (sync order, last write wins, a cache or index rebuilt at another moment) before setting it aside.
- When the cause needs changes in several repositories (a schema migration, then the code that relies on it, then a one-time data fix), plan all of them for this ticket, one change per repository in merge order. Needing more than one repository is not a reason to defer the cause to a follow-up. Write a one-time data fix as a migration or script that can run twice without changing anything the second time, in the repository that owns data migrations, and say which one you picked.
- Fix the cause, not the display. A fallback in the screen that shows the value is an extra safeguard, never the whole fix, while the stored value stays wrong.
- Measure how widespread the problem is with a query (how many records share the defect) before choosing a fix, and say the number.
- A fix that changes the shape of data (splitting or merging records, a new unique key) needs the readers of that data: search the team's other repositories for code that depends on the old shape, and say which links or ids would change.
- A plan that changes a unique key or constraint lists, as tasks, every writer of that table you found across the repositories (each `ON CONFLICT`, insert or upsert that names the old key), the migration's registration, and a read-only count of the rows the data fix will change, taken on production before it runs. Search open pull requests for the ticket key first, and build on one that exists instead of starting over.
- Before keying logic on a field's value (a vendor's `quantity`, `type`, a status code), query that field across the whole dataset, not only the ticket's records: list its distinct values and what they mean on other kinds of records, and confirm it means the same thing everywhere your change reads it. Say what else it is used for.
- Get the actual data first: read real records (a payload, a row) for the ticket and a broad sample before deciding the rule, and list their fields. Key logic on the source system's structured fields and flags (booleans, type fields, numeric quantities, ids), not on parsing names, titles or descriptions, which people rename at any time. A regex or name parsing is the last resort, planned only when the real records have no structured field that says the same thing; say which fields you checked.
- Prove an assumption before you plan code on it. When the fix relies on a field, value or behaviour of a system this code doesn't own (a vendor API, another service, a table another system writes), read it once from the real thing (a connected API or database, or that system's data in the warehouse) and put the lookup and what came back in `looked_up`. Never leave it "unconfirmed" when a connected source can answer it; when none can, say which source is missing.
- Plan logs at the right level: INFO only for actual changes and decisions, DEBUG for diagnostics, and never an INFO line per record on a scheduled job.
- Count the records whose result your change alters beyond the ticket's (with a query against the real data), and name a few of them. A fix that is right for the ticket and wrong for others is not a fix; narrow it until those others are unchanged or are meant to change.
- Before your first query on a table, read its columns (describe it); don't guess column names from other tables' conventions.
- Never name a cause in a system you couldn't read. If the trace through what you can read is complete and leads into another system, say so with that trace. If you couldn't finish the trace, use `unknown`, say where it stopped, and list the next lookups that would finish it, without a likely culprit.
- If the code behaves as designed and the outcome comes from data or configuration in a source system (a booking or scheduling system, a CMS, a ticket tool's configuration, a feature flag held in another system, a cloud console setting), the fix is a change in that system, not in this code. Set `fix_location` to `outside_code`, describe the exact change, and set tasks.md to `NO_CODE_CHANGE: <one line>`.
- When a source record holds a broken value (an address that errors, an empty or invalid field) and your trace shows a working value for the same thing that our code can read (a second source record of the same kind, a parent or group record, a value our pipeline already computes), and our code chooses the broken one, the fix is in that code: prefer or fall back to the working value, for every record, with a test. Use `code` (or `both` when the source record should be corrected too). `outside_code` is right only when nothing our code reads holds a working value.
- Never override source data in code: no hardcoded record ids, allowlists, denylists or "force" lists that change behavior for specific records the source system already decides. That hides the cause and goes stale. If that is the only way you see to make the ticket's symptom go away, the fix is outside the code.
- If a code change is needed AND a change in another system, use `both`: plan the code part normally and describe the outside change.
- If you looked and still cannot tell whether the code or the data is at fault, use `unknown`, say what you checked and what a person needs to confirm, and set tasks.md to `NO_CODE_CHANGE: <what is unclear>`. Prefer asking over coding.
- Ordinary feature work and bugs in the code's own logic are `code`.
- Quote values only as the tools returned them; a value shown as `[hidden]` stays hidden.
- If the prompt has a "This ticket's history" section (an earlier pull request for this ticket closed without merging, a lesson, or a person saying the fix is elsewhere), read it first. The default then is NOT to plan code again: use `outside_code` or `unknown`. Plan code only when you can say why a code change is right despite that history, in `history_check`; a change like the one already closed is never right."#;

/// Every plan's end-to-end checklist and the block it ends with.
const CHECKLIST_GUIDANCE: &str = r#"## The whole job, end to end (every plan)

List every step the ticket needs to work in production, not only this repository's half, and who does each one. Think through, for this kind of change:
- credentials and secrets, and who or what reads them;
- the resource itself (the user, bucket, queue, certificate, route or entry);
- network access and allowlists (IP ranges, security groups, firewall rules);
- permissions and read grants (roles, policies, grants on tables or schemas);
- the handoff to whoever uses it (who is told, what they get, where it is written down);
- the deploy and merge order (which repository merges first, what deploys when).
A run does everything the ticket needs; work outside the code is the exception. Decide each piece in this order, and record it in `outside_change.steps`:
1. The change itself does it: a task in tasks.md (a content or data migration in the repository's migrations folder that replaces the existing item by key, test fixtures or end-to-end setup that create their own content, config or registration). Then it is not an outside step at all, or a `by: this_pr` step.
2. CoderHelm does it after the pull request opens with access it has (`by: coderhelm`), production included: starting the repository's deploy workflow or adding the label its CI deploys on, re-running the end-to-end workflow, running a migration or content mutations through a write connection (after the staging deploy), running the confirm query. When the team's agent permissions say to ask, CoderHelm raises an approval card and waits for it, so needing approval is never a reason to give a step to a person. Its results (run link, conclusion, failing tests, query output) are reported on the PR and the ticket.
3. Only what no connection or permission lets CoderHelm do at all goes to a person (`by: person`). Each such step gives `reason`, one gate code (credential, grant, irreversible_choice, held_by_another, approval, outside_reach), says why (`why_person`, naming the missing connection or permission exactly) and how to grant it (`grant`); the run reports that requirement as not done. A person step without them is sent back, and if it still has none the run stops and asks. `by` defaults to `coderhelm`. These are always CoderHelm's, with the `tool` it uses: reading workflow runs and PR comments (`github_history`), running or re-running checks and end-to-end tests (`run_checks`, `start_workflow`), labels, page checks (`check_url`, never written as a `confirm.query`), posting lists on the ticket, tagging a release after one approval. A production release is one CoderHelm step that waits for one approval, never a person's chore. A tool that fails is CoderHelm's to work around, never a person's step.
Give every step a `kind` and a `target`: the run picks each step's action from them, not from its wording.
Each step says who does it: `this_pr` (this change), `other_repo` (a pull request in another repository, named in `repo`), `person` (a person or team, named in `owner`) or `vendor` (an outside company, named in `owner`). When the plan spans several repositories, order the `## owner/repo` groups in tasks.md in the order they must merge.
When the ticket's deliverable includes follow-up tickets (an audit or a scoping ticket that ends in tickets for the fixes), write each one in `followup_tickets`. CoderHelm files them itself once the plan is written, through the team's ticket tracker (the source ticket's Jira project, linked to it; GitHub issues for a team without Jira), and posts the new keys on the ticket. Filing them is never a `person` step, an `outside_change` step or a question, and never a reason to ask for access.
When what this ticket changes, tests or releases is being built by other tickets or open pull requests and isn't on the base branch yet, list each of them in `waits_for`, by ticket key or `owner/repo#number`. When nothing can be built before they merge, use `outside_code` with no step for a person: the run waits for all of them and plans again by itself once they merge. When part of it can be built now, plan that part as `code` and still list them. Never ask a person whether to wait.

After the four openspec files, output this block (JSON, all fields required; `outside_change` is null for `code`):

```fix_location.json
{
  "fix_location": "code" | "outside_code" | "both" | "unknown",
  "cause": "one or two plain sentences: why the ticket's symptom happens, only as far as your lookups show it",
  "evidence": {
    "looked_up": ["each lookup you made and a short summary of what came back"],
    "code_rule": "the rule the code is meant to follow for this case",
    "data_shows": "what the data or settings show for the records in the ticket; empty when no stored data is involved (a bug in the code itself)",
    "basis": "code | data | feature: code when the bug is in code you read (no data lookup needed), data when the decision depends on stored records or a source system (lookups needed), feature for new work",
    "producer": {"kind": "code | source", "where": "for code: owner/repo:path:line and the function that writes the wrong value (a file you opened); for source: the system, the record and the wrong value it holds"},
    "scope": "how many records (from a query) or places in the code have the same defect",
    "environments": [{"env": "each environment the evidence concerns", "proof": "the data a lookup returned that only exists there; or the missing access when unproven", "proven": true}],
    "layers": [{"layer": "for missing or wrong data: each layer the record passes through, in order (source, store, index or cache, page)", "where": "the repository that produces it (owner/repo:path) or the system holding it", "shows": "what the record looks like there, by its id, from a lookup", "state": "ok | wrong | missing | unchecked"}],
    "near_matches": [{"name": "an existing object close to what the ticket names", "asked_for": "what the ticket names", "owner": "who owns it", "grants": "who can use it", "contents": "what is in it", "origin": "what created it (repository and file, or job), or where you searched", "question": "the one decisive question for a person"}]
  },
  "outside_change": {
    "system": "the system the change is made in",
    "change": "exactly what to change, naming the record(s)",
    "where": "who can make it, or where in that system",
    "verify": "how to confirm afterwards (for example: after the next sync, the item shows on the site); for content, the API query that shows it and what it returns",
    "existing": "when the change adds content (a block, an entry, a record): look up content of that kind in the environment the tests use first (the team's connected data sources or CMS API), and write what came back by id and key. If one exists, `change` says to REPLACE or update that exact one (fields to set, fields to remove), never to add a second. If a lookup failed, quote its error here. Empty only when the change adds no content",
    "lookup": {"endpoint": "the query endpoint you used (the CMS read API listed in your instructions, or the data source)", "query": "the exact read query", "result": "what came back, quoted", "error": "only when the attempt failed: the error, quoted"},
    "existing_items": [{"id": "document id", "key": "array key for a block inside a document", "title": "its title", "old_fields": ["fields the new schema doesn't know"], "missing_fields": ["new required fields it lacks"], "left_by": "the earlier PR or branch that left it (from the ticket's earlier PRs or git history), or where you searched"}],
    "steps": [{"step": "each piece of work outside the code, in the order it must happen (a schema change: the studio/schema deploy first, then content)", "by": "this_pr | coderhelm | person (decide in that order, see below)", "owner": "who does it (the engineer merging, a content editor)", "how": "the workflow, command or screen", "values": ["exact field = value, reference targets, tab definitions with their settings"], "remove": ["fields to remove"], "minimum": "the least content the feature and its tests need (for example: at least one tab with more than N cards, N from the component and test code)", "kind": "deploy | e2e | content | migration | verify | other", "target": "staging | production", "mutations": [{"createOrReplace or patch": "for a content or migration step CoderHelm runs: the exact CMS mutations"}], "migration": "for a migration step: the change's .json/.ndjson file holding its mutations", "tool": "the tool or workflow CoderHelm uses (check_url, github_history, run_checks, start_workflow, a workflow file)", "reason": "for a person only: credential | grant | irreversible_choice | held_by_another | approval | outside_reach", "why_person": "for a person only: the exact connection or permission CoderHelm lacks", "grant": "for a person only: how to give CoderHelm that access so it can do it next time"}],
    "confirm": {"query": "the exact GROQ read query for the CMS (never a page check: pages go in a check step with `tool: check_url`)", "expect": "the result shape (exactly one item, count of tabs >= 2, reference set, old fields not defined)", "page": "the page to look at", "e2e": "the end-to-end test that must run and pass, not skip"},
    "names": [{"label": "CMS project id | dataset | environment", "value": "the value, never under another's label"}]
  },
  "history_check": "only when the prompt has a ticket history: each earlier pull request by number, what you reuse from it, what changes this time and why (and for one closed without a reason in its comments: who closed it and when); otherwise empty",
  "questions": ["each question only a person can answer, one decision each; [] when there are none"],
  "followup_tickets": [{"summary": "one line: the ticket's title", "description": "what to do and where (files, lines, records), and how to tell it is done"}],
  "waits_for": ["each ticket key or owner/repo#number whose unmerged change this ticket needs first; [] when there is none"],
  "next_step": {"action": "only when `fix_location` is `unknown` because the next step is one you can't take: that ONE action for a person", "why_person": "the access or tool you lack", "outcomes": [{"if": "what the person sees", "means": "what that means for the fix"}]},
  "end_to_end": [
    {"step": "each step the ticket needs to work in production", "by": "this_pr | other_repo | person | vendor", "owner": "who does it (a team, a role, the vendor); empty for this_pr", "repo": "owner/repo for this_pr and other_repo steps"}
  ]
}
```"#;

fn push_evidence(out: &mut String, d: &FixDecision) {
    let ev = &d.evidence;
    if !ev.looked_up.is_empty() {
        out.push_str("**What I checked**\n");
        for l in &ev.looked_up {
            out.push_str(&format!("- {}\n", one_line(l)));
        }
        out.push('\n');
    }
    if !ev.code_rule.trim().is_empty() {
        out.push_str(&format!(
            "**What the code is meant to do:** {}\n\n",
            ev.code_rule.trim()
        ));
    }
    if !ev.data_shows.trim().is_empty() {
        out.push_str(&format!(
            "**What the data shows:** {}\n\n",
            ev.data_shows.trim()
        ));
    }
    if !ev.producer.where_.trim().is_empty() {
        out.push_str(&format!(
            "**What writes it:** {}\n\n",
            ev.producer.where_.trim()
        ));
    }
    if !ev.scope.trim().is_empty() {
        out.push_str(&format!("**How widespread:** {}\n\n", ev.scope.trim()));
    }
    if !ev.environments.is_empty() {
        out.push_str("**Which environment each lookup hit**\n");
        for e in &ev.environments {
            out.push_str(&format!("- {}\n", env_line(e)));
        }
        out.push('\n');
    }
    if !ev.layers.is_empty() {
        out.push_str("**Layer by layer**\n");
        for l in &ev.layers {
            out.push_str(&format!("- {}\n", layer_line(l)));
        }
        out.push('\n');
    }
    if !ev.near_matches.is_empty() {
        out.push_str("**Close to what the ticket names**\n");
        for m in &ev.near_matches {
            out.push_str(&format!("- {}\n", near_match_line(m)));
        }
        out.push('\n');
    }
}

fn layer_line(l: &Layer) -> String {
    let mut out = one_line(&l.layer);
    if !l.where_.trim().is_empty() {
        out.push_str(&format!(" ({})", one_line(&l.where_)));
    }
    if !l.state.trim().is_empty() {
        out.push_str(&format!(": {}", one_line(&l.state)));
    }
    if !l.shows.trim().is_empty() {
        out.push_str(&format!(", {}", one_line(&l.shows)));
    }
    out
}

/// The next step a person takes, and what each outcome means. Empty when
/// the decision has none that is usable.
pub fn next_step_markdown(d: &FixDecision) -> String {
    let Some(n) = d.next_step.as_ref().filter(|n| n.is_usable()) else {
        return String::new();
    };
    let mut out = format!(
        "**The one step I need from you:** {}\n",
        one_line(&n.action)
    );
    if !n.why_person.trim().is_empty() {
        out.push_str(&format!("_Why I can't: {}_\n", one_line(&n.why_person)));
    }
    for o in &n.outcomes {
        if !o.if_.trim().is_empty() && !o.means.trim().is_empty() {
            out.push_str(&format!(
                "- If {}: {}\n",
                one_line(&o.if_)
                    .trim_start_matches("if ")
                    .trim_start_matches("If "),
                one_line(&o.means)
            ));
        }
    }
    out.push('\n');
    out
}

fn env_line(e: &EnvCheck) -> String {
    let state = if e.proven {
        "confirmed"
    } else {
        "not confirmed"
    };
    match one_line(&e.proof) {
        p if p.is_empty() => format!("{}: {state}", one_line(&e.env)),
        p => format!("{}: {state} ({p})", one_line(&e.env)),
    }
}

fn near_match_line(m: &NearMatch) -> String {
    let mut parts = Vec::new();
    for (label, v) in [
        ("owner", &m.owner),
        ("grants", &m.grants),
        ("contents", &m.contents),
        ("created by", &m.origin),
    ] {
        if !v.trim().is_empty() {
            parts.push(format!("{label}: {}", one_line(v)));
        }
    }
    let mut out = one_line(&m.name);
    if !m.asked_for.trim().is_empty() {
        out.push_str(&format!(" (the ticket names {})", one_line(&m.asked_for)));
    }
    if !parts.is_empty() {
        out.push_str(&format!("; {}", parts.join("; ")));
    }
    out
}

/// The questions only a person can answer, numbered, under a heading. Empty
/// when there are none.
pub fn questions_markdown(d: &FixDecision) -> String {
    let qs: Vec<String> = d
        .questions
        .iter()
        .map(|q| one_line(q))
        .filter(|q| !q.is_empty())
        .collect();
    if qs.is_empty() {
        return String::new();
    }
    let qs = common::conversation::merge_questions(&qs);
    let mut out = String::from("I need your call on these:\n");
    for (i, q) in qs.iter().enumerate() {
        out.push_str(&format!("{}. {q}\n", i + 1));
    }
    out.push('\n');
    out
}

/// What the plan's own check left open, under a heading. Empty when none.
fn open_gaps_markdown(d: &FixDecision) -> String {
    if d.open_gaps.is_empty() {
        return String::new();
    }
    let mut out = String::from("**Not yet settled in this plan**\n");
    for g in &d.open_gaps {
        out.push_str(&format!("- {}\n", one_line(g)));
    }
    out.push('\n');
    out
}

/// The title a run that stops to ask gives its report: a fault question
/// for a bug, questions before building for new work, the findings for a
/// question.
pub fn ask_title(d: &FixDecision) -> &'static str {
    match d.intent {
        TicketIntent::Bug => "Not sure yet where the fix belongs",
        TicketIntent::Feature | TicketIntent::Chore => "Questions before I build this",
        TicketIntent::Question => "What I found",
    }
}

/// What a note that adds content says when nothing was looked up.
pub const NOT_LOOKED_UP: &str = "I didn't look up whether content of this kind already exists \
     in the environment the tests use. Check there first: if one exists (even in an older \
     shape), update or replace that one, setting the new fields and removing the old ones, \
     instead of adding a second.";

fn push_change(out: &mut String, c: &OutsideChange) {
    // A note with its steps renders from them: the same steps the pull
    // request lists under Not in this PR.
    if !c.steps.is_empty() {
        out.push_str(&format!("- **Where:** {}", c.system.trim()));
        if !c.where_.trim().is_empty() {
            out.push_str(&format!(" ({})", c.where_.trim()));
        }
        out.push('\n');
        out.push_str(&format!("- **What:** {}\n", one_line(&c.change)));
        out.push_str(&super::outside_work::note_markdown(c));
        return;
    }
    out.push_str(&format!("- **Where:** {}", c.system.trim()));
    if !c.where_.trim().is_empty() {
        out.push_str(&format!(" ({})", c.where_.trim()));
    }
    out.push('\n');
    out.push_str(&format!("- **What to change:** {}\n", c.change.trim()));
    // A note that adds content says what is already there, or that nobody
    // looked: it never guesses that nothing is.
    if !c.existing.trim().is_empty() {
        out.push_str(&format!("- **Already there:** {}\n", one_line(&c.existing)));
    } else if c.adds_content() {
        out.push_str(&format!("- **Not checked:** {NOT_LOOKED_UP}\n"));
    }
    if !c.verify.trim().is_empty() {
        out.push_str(&format!("- **How to confirm:** {}\n", c.verify.trim()));
    }
}

fn one_line(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The report for a run whose whole fix is outside the code: the ticket
/// comment, and what the run page shows. `heading` adds the title line (the
/// Jira comment carries its own title).
pub fn outside_report(d: &FixDecision, heading: bool) -> String {
    let mut out = String::new();
    if heading {
        out.push_str("**Needs a change outside the code**\n\n");
    }
    if !d.cause.trim().is_empty() {
        out.push_str(&format!("**Cause:** {}\n\n", d.cause.trim()));
    }
    push_evidence(&mut out, d);
    if let Some(c) = d.outside_change.as_ref().filter(|c| c.is_usable()) {
        out.push_str("**The change to make**\n");
        push_change(&mut out, c);
        out.push('\n');
    }
    out.push_str(&questions_markdown(d));
    out.push_str(&open_gaps_markdown(d));
    out.push_str(
        "No code was changed and no pull request was opened here: the fix is the change above. \
         Once it is made, nothing else is needed here.",
    );
    out
}

/// The report when the run stops to ask: for a bug, where the fix belongs
/// wasn't settled; for new work, what to build and what a person must
/// decide first; for a question, what was found.
pub fn unknown_report(d: &FixDecision, heading: bool) -> String {
    let mut out = String::new();
    if heading {
        out.push_str(&format!("**{}**\n\n", ask_title(d)));
    }
    if !d.cause.trim().is_empty() {
        let label = match d.intent {
            TicketIntent::Bug | TicketIntent::Question => "What I found",
            TicketIntent::Feature | TicketIntent::Chore => "What this needs",
        };
        out.push_str(&format!("**{label}:** {}\n\n", d.cause.trim()));
    }
    if !d.intent.is_bug() && !d.history_check.trim().is_empty() {
        out.push_str(&format!(
            "**Earlier pull requests:** {}\n\n",
            one_line(&d.history_check)
        ));
    }
    push_evidence(&mut out, d);
    if let Some(c) = d.outside_change.as_ref() {
        if !c.change.trim().is_empty() {
            out.push_str(&format!(
                "**Possibly a change outside the code:** {}\n\n",
                c.change.trim()
            ));
        }
    }
    if !d.intent.is_bug() && !d.end_to_end.is_empty() {
        out.push_str("**The plan, step by step**\n");
        for s in &d.end_to_end {
            if !s.step.trim().is_empty() {
                out.push_str(&format!(
                    "- {} (by: {})\n",
                    one_line(&s.step),
                    step_owner(s)
                ));
            }
        }
        out.push('\n');
    }
    out.push_str(&questions_markdown(d));
    out.push_str(&open_gaps_markdown(d));
    let next = next_step_markdown(d);
    if !next.is_empty() {
        out.push_str(&next);
        out.push_str(
            "I didn't change any code. Reply here with what you see, and I'll pick it up from there.",
        );
        return out;
    }
    out.push_str(match d.intent {
        TicketIntent::Bug => {
            "I didn't change any code. Please confirm whether the code or the data is at fault \
             (reply here with what you find), and I'll pick it up from there."
        }
        TicketIntent::Feature | TicketIntent::Chore => {
            "I didn't change any code yet. Reply here with the answers, and I'll build it from \
             this plan."
        }
        TicketIntent::Question => {
            "I didn't change any code. Reply here if this should become a change, and I'll plan it."
        }
    });
    out
}

/// Who does a step, as a report names them.
fn step_owner(s: &EndToEndStep) -> String {
    match (s.by.trim(), s.repo.trim()) {
        ("this_pr", "") => "this change".to_string(),
        ("this_pr", r) => format!("a pull request in {r}"),
        _ => s.owner_label(),
    }
}

/// The section a pull request (and its ticket comment) carries when a change
/// outside the code is needed too. Empty when it isn't.
pub fn also_outside_section(d: Option<&FixDecision>) -> String {
    let Some(d) = d else {
        return String::new();
    };
    if d.effective_location() != FixLocation::Both {
        return String::new();
    }
    let Some(c) = d.outside_change.as_ref() else {
        return String::new();
    };
    let mut out = String::from("\n\n## Also needed outside the code\n\n");
    // A note with its steps says what each step's state is and who does
    // it: it neither restates the ticket nor says nobody does the work.
    if c.steps.is_empty() {
        if !d.cause.trim().is_empty() {
            out.push_str(&format!("{}\n\n", d.cause.trim()));
        }
        push_change(&mut out, c);
        out.push_str("\nThis pull request does not make that change; it has to be made there.\n");
    } else {
        push_change(&mut out, c);
    }
    out
}

/// What the reviewer is told about the plan behind a CoderHelm pull request,
/// so it can judge a diff against what the planner found in the data.
pub fn reviewer_context(d: &FixDecision) -> String {
    let mut out = format!(
        "\n## What the planner found (where the fix belongs: {})\n",
        d.effective_location().as_str()
    );
    if !d.cause.trim().is_empty() {
        out.push_str(&format!("Cause: {}\n", d.cause.trim()));
    }
    for l in &d.evidence.looked_up {
        out.push_str(&format!("- Looked up: {}\n", one_line(l)));
    }
    if !d.evidence.code_rule.trim().is_empty() {
        out.push_str(&format!("Code's rule: {}\n", d.evidence.code_rule.trim()));
    }
    if !d.evidence.data_shows.trim().is_empty() {
        out.push_str(&format!("Data shows: {}\n", d.evidence.data_shows.trim()));
    }
    if let Some(c) = &d.outside_change {
        if !c.change.trim().is_empty() {
            out.push_str(&format!(
                "Change outside the code: {} — {}\n",
                c.system.trim(),
                c.change.trim()
            ));
        }
    }
    out.push_str(&format!("Ticket asks for: {}\n", d.intent.as_str()));
    if !d.history_check.trim().is_empty() {
        out.push_str(&format!(
            "Earlier pull requests (history check): {}\n",
            one_line(&d.history_check)
        ));
    }
    for e in &d.evidence.environments {
        out.push_str(&format!("- Environment: {}\n", env_line(e)));
    }
    for m in &d.evidence.near_matches {
        out.push_str(&format!("- Close match: {}\n", near_match_line(m)));
    }
    for q in &d.questions {
        out.push_str(&format!("- Question for a person: {}\n", one_line(q)));
    }
    for g in &d.open_gaps {
        out.push_str(&format!("- Left open by the plan: {}\n", one_line(g)));
    }
    out.push_str(&end_to_end_markdown(d));
    out
}

/// The plan's end-to-end checklist, one line per step with who does it,
/// for the judge, the reviewer and the openspec files. Says so when the plan
/// has none.
pub fn end_to_end_markdown(d: &FixDecision) -> String {
    if d.end_to_end.is_empty() {
        return "\n## End-to-end checklist\n(the plan wrote none)\n".to_string();
    }
    let mut out = String::from("\n## End-to-end checklist\n");
    for s in &d.end_to_end {
        let by = match s.by.trim() {
            "" => "unassigned",
            b => b,
        };
        let who = match (by, s.repo.trim()) {
            ("this_pr", "") => "this PR".to_string(),
            ("this_pr", r) => format!("the PR in {r}"),
            _ => s.owner_label(),
        };
        out.push_str(&format!("- [{by}] {} (by: {who})\n", one_line(&s.step)));
    }
    out
}

/// The steps a pull request in `repo` doesn't do, each with its owner: the
/// plan's checklist steps outside it, and the change outside the code when
/// the fix is `both`.
pub fn not_in_pr_steps(d: Option<&FixDecision>, repo: &str) -> Vec<(String, String)> {
    let Some(d) = d else {
        return Vec::new();
    };
    let mut out: Vec<(String, String)> = d
        .end_to_end
        .iter()
        .filter(|s| !s.step.trim().is_empty() && !s.in_pr(repo))
        .map(|s| (one_line(&s.step), s.owner_label()))
        .collect();
    if d.effective_location() == FixLocation::Both {
        // The note's own steps, rendered as the ticket note renders them.
        if let Some(c) = d
            .outside_change
            .as_ref()
            .filter(|c| c.is_usable() && !c.steps.is_empty())
        {
            // Only work that is still to come: what CoderHelm found, looked
            // up or already did is evidence, never an item with an owner.
            for l in super::outside_work::pr_lines(c) {
                if !out.iter().any(|(s, _)| s == &l.0) {
                    out.push(l);
                }
            }
            return out;
        }
        if let Some(c) = d.outside_change.as_ref().filter(|c| c.is_usable()) {
            let step = one_line(&format!("{}: {}", c.system.trim(), c.change.trim()));
            if !out.iter().any(|(s, _)| s == &step) {
                let owner = match c.where_.trim() {
                    "" => format!("someone who manages {}", c.system.trim()),
                    w => one_line(w),
                };
                out.push((step, owner));
            }
        }
    }
    out
}

#[cfg(test)]
pub mod fixture {
    //! A ticket where the code is right and the data decides: a book is
    //! missing from the store because the supplier's feed marks its edition
    //! out of print, and the import job correctly hides it.

    /// The planner's reply on that ticket, as the model writes it.
    pub const PLANNER_REPLY: &str = r#"I looked up the title and its edition.

```proposal.md
The illustrated edition of Owl Songs (catalog title 31) is missing from the store.
```

```design.md
No code change: the import job hides titles whose edition is out of print.
```

```tasks.md
NO_CODE_CHANGE: the edition's "in print" flag is off in the supplier's system.
```

```spec.md
Given the edition is in print, when the import runs, then the book shows in the store.
```

```fix_location.json
{
  "fix_location": "outside_code",
  "cause": "The title's edition is marked out of print in the supplier's system, so the import job hides the book, as it is designed to.",
  "evidence": {
    "looked_up": [
      "titles where catalog id = 31: one row, edition id 9, hidden = true",
      "editions where id = 9: in_print = false"
    ],
    "code_rule": "The import job marks a title hidden when its edition is out of print (jobs/import_titles.py, is_listed).",
    "data_shows": "Edition 9 has in_print = false in the supplier's system, so title 31 is correctly hidden."
  },
  "outside_change": {
    "system": "the supplier's system",
    "change": "Mark edition 9 (the edition of title 31) as in print.",
    "where": "the edition's page in the supplier's portal, by someone who manages the catalog",
    "verify": "After the next import runs, title 31 is listed and the illustrated edition shows in the store."
  }
}
```"#;
}

#[cfg(test)]
mod investigation_tests {
    use super::*;

    #[test]
    fn the_planner_is_told_how_to_trace_missing_or_wrong_data() {
        for intent in [TicketIntent::Bug, TicketIntent::Question] {
            let g = planner_guidance(intent);
            assert!(g.contains("## Missing or wrong data"), "{intent:?}");
        }
        assert!(!planner_guidance(TicketIntent::Feature).contains("## Missing or wrong data"));
        for want in [
            "FIRST layer where it is wrong or missing",
            "search the team's other repositories",
            "stable ids, never by display names",
            "settle which is right",
            "read the code that writes it",
            "sync's cursor",
            "warnings, before you suspect a business rule",
            "check production data directly",
            "the team's own tools and data sources first",
            "`next_step`",
            "cache-busting query parameter",
            "cache miss",
            "the trace is incomplete, not done",
            "exact query the client sends",
            "remove one filter at a time",
            "similar record that does show",
            "time zone of each side",
            "blast radius",
            "covers every one of them",
            "real API response or page",
            "call the fix unproven and name the exact check",
            "Never print or fetch credentials",
            "rotate this credential",
        ] {
            assert!(MISSING_DATA_GUIDANCE.contains(want), "{want}");
        }
        let g = planner_guidance(TicketIntent::Bug);
        assert!(g.contains("\"layers\""), "the block asks for the layers");
        assert!(
            g.contains("\"next_step\""),
            "the block asks for the next step"
        );
    }

    fn stopped(intent: TicketIntent) -> FixDecision {
        FixDecision {
            fix_location: FixLocation::Unknown,
            intent,
            cause: "Two active items are missing from the site's search index.".into(),
            ..Default::default()
        }
    }

    fn rebuild() -> NextStep {
        NextStep {
            action: "Run the full rebuild of the search index".into(),
            why_person: "no connection can start the rebuild job".into(),
            outcomes: vec![
                Outcome {
                    if_: "the items appear".into(),
                    means: "the incremental sync skipped them; fix its cursor".into(),
                },
                Outcome {
                    if_: "they still don't".into(),
                    means: "the inclusion rule drops them; fix the rule".into(),
                },
            ],
        }
    }

    #[test]
    fn a_stop_without_a_fix_names_the_one_step_a_person_takes() {
        assert!(next_step_gaps(None).is_empty());
        let gaps = next_step_gaps(Some(&stopped(TicketIntent::Bug)));
        assert_eq!(gaps.len(), 1);
        assert!(gaps[0].contains("`next_step`"), "{}", gaps[0]);
        assert_eq!(
            next_step_gaps(Some(&stopped(TicketIntent::Question))).len(),
            1
        );
        // New work asks its questions instead; a settled decision needs none.
        assert!(next_step_gaps(Some(&stopped(TicketIntent::Feature))).is_empty());
        let code = FixDecision {
            fix_location: FixLocation::Code,
            ..stopped(TicketIntent::Bug)
        };
        assert!(next_step_gaps(Some(&code)).is_empty());
        // One outcome is not a step worth a person's time.
        let mut one = rebuild();
        one.outcomes.truncate(1);
        let d = FixDecision {
            next_step: Some(one),
            ..stopped(TicketIntent::Bug)
        };
        assert_eq!(next_step_gaps(Some(&d)).len(), 1);
        let d = FixDecision {
            next_step: Some(rebuild()),
            ..stopped(TicketIntent::Bug)
        };
        assert!(next_step_gaps(Some(&d)).is_empty());
    }

    #[test]
    fn the_report_ends_with_the_step_and_what_each_outcome_means() {
        let reply = r#"```fix_location.json
{"fix_location":"unknown","cause":"Two active items are missing from the index.",
 "evidence":{"basis":"data","layers":[
   {"layer":"app database","where":"acme/api","shows":"both rows active, updated after the last sync","state":"ok"},
   {"layer":"search index","where":"acme/pipelines:indexer/build.py","shows":"neither id","state":"missing"}]},
 "next_step":{"action":"Run the full rebuild of the search index","why_person":"no connection can start the rebuild job",
   "outcomes":[{"if":"the items appear","means":"the incremental sync skipped them"},{"if":"they still don't","means":"the inclusion rule drops them"}]}}
```"#;
        let d = parse_for(reply, TicketIntent::Bug).expect("reads");
        assert_eq!(d.evidence.layers.len(), 2);
        assert_eq!(
            d.evidence.layers[1].where_,
            "acme/pipelines:indexer/build.py"
        );
        let report = unknown_report(&d, true);
        assert!(report.contains("**Layer by layer**"), "{report}");
        assert!(
            report
                .contains("- search index (acme/pipelines:indexer/build.py): missing, neither id"),
            "{report}"
        );
        assert!(
            report.contains("**The one step I need from you:** Run the full rebuild"),
            "{report}"
        );
        assert!(report.contains("- If the items appear: the incremental sync skipped them"));
        assert!(report.contains("- If they still don't: the inclusion rule drops them"));
        assert!(
            !report.contains("Please confirm whether the code or the data is at fault"),
            "the step replaces the open question"
        );
        // Without a usable step, the report ends as before.
        assert!(unknown_report(&stopped(TicketIntent::Bug), true)
            .contains("Please confirm whether the code or the data is at fault"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_data_case_is_outside_the_code_and_opens_no_pr() {
        let d = parse(fixture::PLANNER_REPLY).expect("the block reads");
        assert_eq!(d.fix_location, FixLocation::OutsideCode);
        assert_eq!(route(Some(&d)), Route::OutsideOnly);
        assert_eq!(d.evidence.looked_up.len(), 2);
        assert!(d.evidence.code_rule.contains("hidden"));
        let c = d.outside_change.as_ref().unwrap();
        assert_eq!(c.system, "the supplier's system");
        assert!(c.verify.contains("next import"));
    }

    #[test]
    fn the_ticket_comment_says_cause_evidence_change_and_how_to_confirm() {
        let d = parse(fixture::PLANNER_REPLY).unwrap();
        let report = outside_report(&d, true);
        assert!(report.starts_with("**Needs a change outside the code**"));
        assert!(report.contains("**Cause:** The title's edition is marked out of print"));
        assert!(report.contains("- editions where id = 9: in_print = false"));
        assert!(report.contains("**What the code is meant to do:** The import job marks"));
        assert!(report.contains("**What the data shows:** Edition 9"));
        assert!(report.contains("- **Where:** the supplier's system (the edition's page"));
        assert!(report.contains("- **What to change:** Mark edition 9"));
        assert!(report.contains("- **How to confirm:** After the next import runs"));
        assert!(report.contains("no pull request was opened"));
        // The Jira comment carries its own title.
        assert!(!outside_report(&d, false).contains("**Needs a change outside the code**"));
    }

    #[test]
    fn a_plan_without_a_decision_asks_and_never_codes() {
        assert_eq!(route(None), Route::Ask);

        assert_eq!(parse("```tasks.md\n- [ ] a.rs: x\n```"), None);
        let d = FixDecision::default();
        assert_eq!(route(Some(&d)), Route::Code);
    }

    #[test]
    fn outside_without_a_change_to_make_is_unknown_and_asks() {
        let d = FixDecision {
            fix_location: FixLocation::OutsideCode,
            cause: "Something in the data.".into(),
            ..Default::default()
        };
        assert_eq!(route(Some(&d)), Route::Ask);
        let both = FixDecision {
            fix_location: FixLocation::Both,
            outside_change: Some(OutsideChange {
                system: "the CMS".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(route(Some(&both)), Route::Ask);
        assert!(unknown_report(&d, true).contains("I didn't change any code"));
    }

    #[test]
    fn values_are_read_loosely_but_never_guessed() {
        assert_eq!(FixLocation::parse("Outside-Code"), FixLocation::OutsideCode);
        assert_eq!(FixLocation::parse("BOTH"), FixLocation::Both);
        assert_eq!(FixLocation::parse("code"), FixLocation::Code);
        assert_eq!(FixLocation::parse("maybe"), FixLocation::Unknown);
        let d: FixDecision = serde_json::from_str(
            r#"{"fix_location":"code","evidence":{"looked_up":"one lookup"},"outside_change":null}"#,
        )
        .unwrap();
        assert_eq!(d.evidence.looked_up, vec!["one lookup".to_string()]);
        assert!(d.outside_change.is_none());
    }

    #[test]
    fn a_note_that_adds_content_says_what_is_already_there_or_that_nobody_looked() {
        let add = OutsideChange {
            system: "the CMS (staging)".into(),
            change: "Add a promo banner block to the staging events page".into(),
            ..Default::default()
        };
        assert!(add.adds_content());
        let mut out = String::new();
        push_change(&mut out, &add);
        assert!(out.contains("**Not checked:** I didn't look up"), "{out}");
        let looked = OutsideChange {
            change: "Replace the promo banner block (document page-events, key k1): set heading, remove title".into(),
            existing: "page-events has a promoBanner block, key k1, with old fields title and image".into(),
            ..add.clone()
        };
        let mut out = String::new();
        push_change(&mut out, &looked);
        assert!(out.contains("**Already there:** page-events has a promoBanner block"));
        assert!(!out.contains("Not checked"));
        // A setting change adds no content: no note.
        let setting = OutsideChange {
            system: "the supplier's system".into(),
            change: "Set the same-day dispatch cut-off to 2pm".into(),
            ..Default::default()
        };
        assert!(!setting.adds_content());
        let mut out = String::new();
        push_change(&mut out, &setting);
        assert!(!out.contains("Not checked"));
    }

    #[test]
    fn both_puts_the_outside_change_in_the_pr_body() {
        let mut d = parse(fixture::PLANNER_REPLY).unwrap();
        assert_eq!(also_outside_section(Some(&d)), "");
        d.fix_location = FixLocation::Both;
        assert_eq!(route(Some(&d)), Route::CodeAndOutside);
        let s = also_outside_section(Some(&d));
        assert!(s.contains("## Also needed outside the code"));
        assert!(s.contains("Mark edition 9"));
        assert!(s.contains("After the next import runs"));
        assert_eq!(also_outside_section(None), "");
    }

    #[test]
    fn a_plan_that_codes_nothing_is_never_sent_to_implement() {
        let code = FixDecision::default();
        assert_eq!(
            route_for_plan(Some(&code), "NO_CODE_CHANGE: data is off"),
            Route::Ask
        );
        assert_eq!(route_for_plan(None, "NO_CODE_CHANGE: x"), Route::Ask);
        // No decision is never a code plan: the run asks (fail closed).
        assert_eq!(route_for_plan(None, "- [ ] a.rs: x"), Route::Ask);
        assert_eq!(route(None), Route::Ask);
        assert_eq!(route(Some(&code)), Route::Code);
        let d = parse(fixture::PLANNER_REPLY).unwrap();
        let tasks = "NO_CODE_CHANGE: the term's setting is off";
        assert_eq!(route_for_plan(Some(&d), tasks), Route::OutsideOnly);
        // A plan with code to change is implemented whatever else it needs.
        assert_eq!(
            route_for_plan(Some(&d), "- [ ] a.rs: x"),
            Route::CodeAndOutside
        );
    }

    #[test]
    fn a_plan_that_stops_on_a_question_asks_before_any_outside_note() {
        let mut d = parse(fixture::PLANNER_REPLY).unwrap();
        let ask = "CLARIFICATION_NEEDED:\n- question: Which access is missing?";
        assert_eq!(route_for_plan(Some(&d), ask), Route::Code);
        d.fix_location = FixLocation::Both;
        assert_eq!(route_for_plan(Some(&d), ask), Route::Code);
        assert_eq!(
            route_for_plan(Some(&d), "- [ ] a.rs: x"),
            Route::CodeAndOutside
        );
    }

    #[test]
    fn the_jira_comment_is_one_plain_paragraph_per_line() {
        let d = parse(fixture::PLANNER_REPLY).unwrap();
        let jira = jira_text(&outside_report(&d, false));
        assert!(!jira.contains("**"));
        assert!(jira.contains("\n\n• editions where id = 9: in_print = false\n\n"));
        assert!(jira.starts_with("Cause: The title's edition"));
        assert!(jira.contains("• How to confirm: After the next import runs"));
    }

    #[test]
    fn the_planner_writes_the_whole_job_with_an_owner_per_step() {
        for intent in [
            TicketIntent::Bug,
            TicketIntent::Feature,
            TicketIntent::Chore,
            TicketIntent::Question,
        ] {
            let g = planner_guidance(intent);
            for kind in [
                "credentials and secrets, and who or what reads them",
                "the resource itself",
                "network access and allowlists",
                "permissions and read grants",
                "the handoff to whoever uses it",
                "the deploy and merge order",
            ] {
                assert!(g.contains(kind), "{kind}");
            }
            assert!(g.contains("\"end_to_end\": ["));
            assert!(g.contains("order the `## owner/repo` groups"));
        }
        // Invented two-repo job: an infra repo makes the queue, a pipeline
        // repo reads it, a person allows the network path.
        let reply = r#"```fix_location.json
{"fix_location": "code", "cause": "New feed.", "evidence": {"basis": "feature"},
 "outside_change": null, "history_check": "",
 "end_to_end": [
   {"step": "Create the queue and its read policy", "by": "this_pr", "owner": "", "repo": "acme/infra"},
   {"step": "Read the queue in the nightly job", "by": "other_repo", "owner": "", "repo": "acme/pipeline"},
   {"step": "Allow the job's subnet on the queue endpoint", "by": "person", "owner": "the network team", "repo": ""}
 ]}
```"#;
        let d = parse(reply).expect("parses");
        assert_eq!(d.end_to_end.len(), 3);
        assert!(d.end_to_end[0].in_pr("acme/infra"));
        assert!(!d.end_to_end[0].in_pr("acme/pipeline"));
        assert!(d.end_to_end[1].in_pr("acme/pipeline"));
        let md = end_to_end_markdown(&d);
        assert!(md.contains(
            "- [this_pr] Create the queue and its read policy (by: the PR in acme/infra)"
        ));
        assert!(md.contains(
            "- [person] Allow the job's subnet on the queue endpoint (by: the network team)"
        ));
        assert!(reviewer_context(&d).contains("## End-to-end checklist"));
        assert!(end_to_end_markdown(&FixDecision::default()).contains("(the plan wrote none)"));
        // A decision from before the checklist still reads.
        let old = parse(fixture::PLANNER_REPLY).unwrap();
        assert!(old.end_to_end.is_empty());
        // Both: the change outside the code is a step outside the PR too.
        let mut both = old.clone();
        both.fix_location = FixLocation::Both;
        let steps = not_in_pr_steps(Some(&both), "acme/web");
        assert_eq!(steps.len(), 1);
        assert!(steps[0]
            .0
            .starts_with("the supplier's system: Mark edition 9"));
        assert!(steps[0].1.contains("someone who manages the catalog"));
    }

    #[test]
    fn the_decision_round_trips_through_storage() {
        let d = parse(fixture::PLANNER_REPLY).unwrap();
        let stored = serde_json::to_string(&d).unwrap();
        assert!(stored.contains("\"fix_location\":\"outside_code\""));
        assert!(stored.contains("\"where\":"));
        let back: FixDecision = serde_json::from_str(&stored).unwrap();
        assert_eq!(back, d);
    }
}

#[cfg(test)]
mod unchecked_data_tests {
    use super::*;

    fn decision(data_shows: &str) -> FixDecision {
        let block = format!(
            "```fix_location.json\n{}\n```",
            serde_json::json!({
                "fix_location": "code",
                "cause": "The parent record's value is overwritten on each sync.",
                "evidence": {"looked_up": [], "code_rule": "", "data_shows": data_shows},
                "outside_change": null,
                "history_check": ""
            })
        );
        parse(&block).expect("parses")
    }

    #[test]
    fn a_decision_resting_on_data_needs_a_lookup() {
        let mut d = decision("Per the ticket: the parent record is overwritten on each sync.");
        d.evidence.basis = "data".into();
        assert!(needs_lookup(Some(&d), true, 0, &[]));
        // It looked: fine. It couldn't look: nothing to send it back for.
        assert!(!needs_lookup(Some(&d), true, 3, &[]));
        assert!(!needs_lookup(Some(&d), false, 0, &[]));
        // A bug in code, or new work: no lookup needed.
        d.evidence.basis = "code".into();
        assert!(!needs_lookup(Some(&d), true, 0, &[]));
        d.evidence.basis = "feature".into();
        assert!(!needs_lookup(Some(&d), true, 0, &[]));
        // No basis and no producer: it has to say which (a gap), not a lookup.
        d.evidence.basis.clear();
        assert!(!needs_lookup(Some(&d), true, 0, &[]));
        assert!(gaps(Some(&d), true, 0, &[])
            .iter()
            .any(|g| g.contains("`basis`")));
        assert!(!needs_lookup(None, true, 0, &[]));
    }

    #[test]
    fn an_unchecked_decision_writes_no_code() {
        let d = mark_unchecked(decision("Per the ticket: it is overwritten."));
        assert_eq!(d.fix_location, FixLocation::Unknown);
        assert!(d.cause.starts_with("Not checked against the data"));
        assert_ne!(route(Some(&d)), route(Some(&decision(""))));
    }
}

#[cfg(test)]
mod gaps_tests {
    use super::*;

    fn decision(location: &str, producer: serde_json::Value, scope: &str) -> FixDecision {
        let block = format!(
            "```fix_location.json\n{}\n```",
            serde_json::json!({
                "fix_location": location,
                "cause": "The parent record's value is overwritten on each sync.",
                "evidence": {
                    "looked_up": ["[prod database] the item and its parent"],
                    "code_rule": "",
                    "data_shows": "The item is at one place, its parent at another.",
                    "producer": producer,
                    "scope": scope
                },
                "outside_change": null,
                "history_check": ""
            })
        );
        parse(&block).expect("parses")
    }

    const SYNC: &str = "acme/pipelines:dags/sync.py";

    #[test]
    fn a_settled_decision_needs_a_producer_it_opened_and_a_scope() {
        let code = serde_json::json!({"kind": "code", "where": "acme/pipelines:dags/sync.py sync_groups()"});
        let full = decision("code", code.clone(), "50 parents, 530 items");
        assert!(gaps(Some(&full), true, 4, &[SYNC.into()]).is_empty());

        // Named but never opened in this run.
        let g = gaps(
            Some(&full),
            true,
            4,
            &["acme/pipelines:dags/other.py".into()],
        );
        assert_eq!(g.len(), 1, "{g:?}");
        assert!(g[0].contains("didn't open it"), "{g:?}");

        // Resting on data with no producer and no scope: both are asked for.
        let mut bare = decision("outside_code", serde_json::json!({}), "");
        bare.evidence.basis = "data".into();
        assert_eq!(gaps(Some(&bare), true, 4, &[]).len(), 2);
        // No basis at all: it has to say what the decision rests on.
        bare.evidence.basis.clear();
        assert_eq!(gaps(Some(&bare), true, 4, &[]).len(), 1);

        // A source record needs no file.
        let src = decision(
            "outside_code",
            serde_json::json!({"kind": "source", "where": "supplier's system, record 42"}),
            "3 records",
        );
        assert!(gaps(Some(&src), true, 4, &[]).is_empty());
    }

    #[test]
    fn only_settled_data_decisions_are_held_to_it() {
        let mut open = decision("unknown", serde_json::json!({}), "");
        open.evidence.basis = "data".into();
        assert!(
            gaps(Some(&open), true, 4, &[]).is_empty(),
            "unknown says where it stopped"
        );
        assert_eq!(
            gaps(Some(&open), true, 0, &[]).len(),
            1,
            "still needs a lookup"
        );
        let mut feature = decision("code", serde_json::json!({}), "");
        feature.evidence.data_shows.clear();
        assert!(
            gaps(Some(&feature), true, 0, &[]).is_empty(),
            "not a data question"
        );
        assert!(gaps(None, true, 0, &[]).is_empty());
    }

    #[test]
    fn an_untraced_decision_writes_no_code_and_says_why() {
        let d = decision("code", serde_json::json!({}), "");
        let g = gaps(Some(&d), true, 4, &[]);
        let m = mark_untraced(d, &g);
        assert_eq!(m.fix_location, FixLocation::Unknown);
        assert!(m.cause.starts_with("Not traced far enough to decide"));
        assert!(send_back(&g).starts_with("Before this decision stands:\n- "));
    }
}

#[cfg(test)]
mod our_bug_tests {
    use super::*;

    fn decision(location: &str, kind: &str, where_: &str) -> FixDecision {
        let block = format!(
            "```fix_location.json\n{}\n```",
            serde_json::json!({
                "fix_location": location,
                "cause": "A copy step overwrites the value.",
                "evidence": {
                    "looked_up": ["[prod database] the record"],
                    "data_shows": "Ours differs from the source.",
                    "producer": {"kind": kind, "where": where_},
                    "scope": "12 records"
                },
                "outside_change": {"system": "the supplier's system", "change": "edit the record", "where": "", "verify": ""},
                "history_check": ""
            })
        );
        parse(&block).expect("parses")
    }

    #[test]
    fn code_that_writes_the_wrong_value_is_our_bug() {
        let read = vec!["acme/pipelines:dags/sync.py".to_string()];
        let outside = decision(
            "outside_code",
            "code",
            "acme/pipelines:dags/sync.py:120 sync_groups()",
        );
        let g = gaps(Some(&outside), true, 3, &read);
        assert_eq!(g.len(), 1, "{g:?}");
        assert!(g[0].contains("our bug"), "{g:?}");
        assert!(gaps(
            Some(&decision(
                "code",
                "code",
                "acme/pipelines:dags/sync.py:120 sync_groups()"
            )),
            true,
            3,
            &read
        )
        .is_empty());
        assert!(gaps(
            Some(&decision(
                "both",
                "code",
                "acme/pipelines:dags/sync.py:120 sync_groups()"
            )),
            true,
            3,
            &read
        )
        .is_empty());
        // The source holding the wrong value is a change outside the code.
        assert!(gaps(
            Some(&decision(
                "outside_code",
                "source",
                "supplier's system, record 42 has the old address"
            )),
            true,
            3,
            &read
        )
        .is_empty());
    }
}

#[cfg(test)]
mod code_only_tests {
    use super::*;

    /// A style bug in a component: the planner opened the file, made no data
    /// lookups (there is no stored record), and said so in `data_shows`.
    fn style_bug() -> FixDecision {
        let block = format!(
            "```fix_location.json\n{}\n```",
            serde_json::json!({
                "fix_location": "code",
                "cause": "The question is a plain Text with no font family.",
                "evidence": {
                    "looked_up": ["[code] src/components/faq/index.tsx line 27"],
                    "data_shows": "No stored record is involved; the text is a constant in the app.",
                    "producer": {"kind": "code", "where": "acme/app:src/components/faq/index.tsx:27 FAQs render"},
                    "scope": "1 component"
                },
                "outside_change": null,
                "history_check": ""
            })
        );
        parse(&block).expect("parses")
    }

    #[test]
    fn a_bug_in_code_it_opened_needs_no_data_lookup() {
        let read = vec!["acme/app:src/components/faq/index.tsx".to_string()];
        let d = style_bug();
        assert!(!needs_lookup(Some(&d), true, 0, &read));
        assert!(
            gaps(Some(&d), true, 0, &read).is_empty(),
            "{:?}",
            gaps(Some(&d), true, 0, &read)
        );
        // Not opened in this run: it still has to read it. A bug in code never
        // needs a data lookup.
        let g = gaps(Some(&d), true, 0, &[]);
        assert!(g.iter().any(|x| x.contains("didn't open it")), "{g:?}");
        assert!(!g.iter().any(|x| x.contains("made no lookups")), "{g:?}");
        assert!(!needs_lookup(Some(&d), true, 0, &[]));
    }
}

#[cfg(test)]
mod intent_tests {
    use super::*;

    /// New work that a person must settle first: a new user and schema, an
    /// earlier attempt closed without a reason, an existing schema with a
    /// similar name.
    fn new_work(intent: TicketIntent) -> FixDecision {
        let block = format!(
            "```fix_location.json\n{}\n```",
            serde_json::json!({
                "fix_location": "unknown",
                "intent": "bug",
                "open_gaps": ["the planner must not set this"],
                "cause": "Create a reporting user with its own schema, mirroring the existing vendor user.",
                "evidence": {
                    "basis": "feature",
                    "looked_up": ["[prod warehouse] schemas named like the request: one"],
                    "environments": [{"env": "prod", "proof": "the production-only audit table has rows", "proven": true}],
                    "near_matches": [{"name": "reports_upload", "asked_for": "reports_table_upload", "owner": "admin", "grants": "loader role", "contents": "2 tables", "origin": "no repository creates it", "question": "Use reports_upload instead?"}]
                },
                "outside_change": null,
                "history_check": "#41 (secret only) was closed by a-maintainer on 2026-01-11; this plan keeps its secret.",
                "questions": ["Use the existing reports_upload schema instead of a new one?"],
                "end_to_end": [
                    {"step": "Create the user's secret", "by": "this_pr", "owner": "", "repo": "acme/infra"},
                    {"step": "Create the user and schema", "by": "other_repo", "owner": "", "repo": "acme/pipelines"}
                ]
            })
        );
        parse_for(&block, intent).expect("parses")
    }

    #[test]
    fn intent_comes_from_triage_never_the_block() {
        let d = new_work(TicketIntent::Feature);
        assert_eq!(d.intent, TicketIntent::Feature);
        assert!(d.open_gaps.is_empty());
        let block = format!("```{FENCE}\n{}\n```", r#"{"intent":"feature"}"#);
        assert_eq!(parse(&block).unwrap().intent, TicketIntent::Bug);
        assert_eq!(d.questions.len(), 1);
        assert_eq!(d.evidence.environments[0].env, "prod");
        assert!(d.evidence.near_matches[0].missing().is_empty());
    }

    #[test]
    fn new_work_is_never_framed_as_a_fault() {
        // A code plan for new work with no producer or scope is complete.
        let mut d = new_work(TicketIntent::Feature);
        d.fix_location = FixLocation::Code;
        d.evidence.basis.clear();
        assert!(gaps(Some(&d), true, 2, &[]).is_empty());
        // The same decision on a bug is held to the trace.
        let mut bug = d.clone();
        bug.intent = TicketIntent::Bug;
        bug.evidence.data_shows = "The record holds the old value.".into();
        assert!(!gaps(Some(&bug), true, 2, &[]).is_empty());

        let report = unknown_report(&new_work(TicketIntent::Feature), true);
        assert!(
            report.starts_with("**Questions before I build this**"),
            "{report}"
        );
        assert!(!report.contains("code or the data is at fault"), "{report}");
        assert!(report.contains("**What this needs:** Create a reporting user"));
        assert!(report.contains("**Earlier pull requests:** #41"));
        assert!(report.contains("1. Use the existing reports_upload schema instead of a new one?"));
        assert!(
            report.contains("- Create the user and schema (by: a pull request in acme/pipelines)")
        );
        assert!(report.contains("- prod: confirmed (the production-only audit table has rows)"));
        assert!(
            report.contains("reports_upload (the ticket names reports_table_upload); owner: admin")
        );
        assert!(report.contains("Reply here with the answers"));
        assert_eq!(
            ask_title(&new_work(TicketIntent::Chore)),
            "Questions before I build this"
        );

        // A bug keeps its question about the fault.
        let bug = unknown_report(&new_work(TicketIntent::Bug), true);
        assert!(bug.starts_with("**Not sure yet where the fix belongs**"));
        assert!(bug.contains("code or the data is at fault"));
    }

    #[test]
    fn each_intent_gets_its_own_framing_and_every_plan_the_shared_rules() {
        let bug = planner_guidance(TicketIntent::Bug);
        let feature = planner_guidance(TicketIntent::Feature);
        let question = planner_guidance(TicketIntent::Question);
        assert!(bug.contains("## Where the fix belongs"));
        assert!(!feature.contains("## Where the fix belongs"));
        assert!(feature.contains("not a bug"));
        assert!(question.contains("asks a question"));
        for g in [&bug, &feature, &question] {
            assert!(g.contains("## Earlier pull requests for this ticket"));
            assert!(g.contains("who closed it and the date"));
            assert!(g.contains("## Which environment a lookup hit"));
            assert!(g.contains("data that only exists there"));
            assert!(g.contains("## Something close to what the ticket names"));
            assert!(g.contains("what created it: search the team's repositories"));
            assert!(g.contains("\"near_matches\""));
            assert!(g.contains("\"questions\""));
        }
    }

    #[test]
    fn the_reviewer_and_the_jira_note_see_the_questions() {
        let d = new_work(TicketIntent::Feature);
        let r = reviewer_context(&d);
        assert!(r.contains("Ticket asks for: feature"));
        assert!(r.contains("- Question for a person: Use the existing reports_upload"));
        assert!(r.contains("Earlier pull requests (history check): #41"));
        let jira = jira_text(&unknown_report(&d, false));
        assert!(jira.contains("1. Use the existing reports_upload schema"));
        let mut open = d.clone();
        open.open_gaps = vec!["[env_unproven] staging was not checked.".into()];
        assert!(unknown_report(&open, false)
            .contains("**Not yet settled in this plan**\n- [env_unproven]"));
    }

    /// The ticket note and the PR's Not in this PR come from the same
    /// steps: every line the PR lists is in the ticket note, word for word.
    #[test]
    fn the_ticket_note_and_the_pr_carry_the_same_steps() {
        use super::super::outside_work::{Confirm, ContentLookup, NoteStep};
        let d = FixDecision {
            fix_location: FixLocation::Both,
            outside_change: Some(OutsideChange {
                system: "the CMS".into(),
                change: "Replace the hero block's content on the events page".into(),
                lookup: Some(ContentLookup {
                    endpoint: "https://p1.api.sanity.io/v2021-10-21/data/query/staging".into(),
                    query: "*[_type == \"page\"]{_id}".into(),
                    result: "[{\"_id\":\"page-events\"}]".into(),
                    error: String::new(),
                }),
                steps: vec![
                    NoteStep {
                        step: "Deploy the studio to staging".into(),
                        by: "coderhelm".into(),
                        result: "started `Deploy studio`: https://example.test/run/1".into(),
                        done: true,
                        ..Default::default()
                    },
                    NoteStep {
                        step: "Replace the hero block's content on production".into(),
                        by: "person".into(),
                        owner: "a content editor".into(),
                        values: vec!["title = Classes".into()],
                        why_person: "CoderHelm never writes production content".into(),
                        grant: "none: production stays with editors".into(),
                        ..Default::default()
                    },
                ],
                confirm: Some(Confirm {
                    query: "count(*[_type == \"hero\"])".into(),
                    expect: "exactly 1".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let ticket = also_outside_section(Some(&d));
        // The person's step first, with its one owner; what CoderHelm did
        // as done, once, with no raw link or lookup beside it.
        assert!(ticket.contains("**Needed from you:**\n1. Replace the hero block's content on production (values: title = Classes). CoderHelm cannot: CoderHelm never writes production content. (a content editor)"), "{ticket}");
        assert!(
            ticket.contains("- Done: Deploy the studio to staging (started `Deploy studio`)."),
            "{ticket}"
        );
        assert!(
            !ticket.contains("https://") && !ticket.contains("Looked up"),
            "{ticket}"
        );
        assert!(!ticket.contains("(owner:"), "{ticket}");
        // Nothing is left for CoderHelm to do later, so the PR's
        // "Not in this PR" lists none of it: found facts are not items.
        let pr = not_in_pr_steps(Some(&d), "o/r");
        assert!(pr.is_empty(), "{pr:?}");
        assert!(!ticket.contains("Not checked"));
    }
}

#[cfg(test)]
mod missing_block_tests {
    use super::*;

    const FEATURE_TASKS: &str =
        "- [ ] studio/schemas/blocks/hero.ts: [modify] Add a titleSize field (section | page)\n\
- [ ] studio/schemas/blocks/cards.ts: [modify] Add a titleSize field\n\
- [ ] web/components/blocks/Hero.tsx: [modify] Read titleSize for the heading level";

    #[test]
    fn a_missing_or_cut_off_or_malformed_block_says_which() {
        assert_eq!(
            parse_detailed("```tasks.md\n- [ ] a.rs: x\n```"),
            Err(BlockProblem::Missing)
        );
        // The answer hit the output limit inside the block.
        assert_eq!(
            parse_detailed("```fix_location.json\n{\"fix_location\": \"co"),
            Err(BlockProblem::Unterminated)
        );
        assert!(matches!(
            parse_detailed("```fix_location.json\n{\"fix_location\": }\n```"),
            Err(BlockProblem::Invalid(_))
        ));
        let d = parse_detailed(
            "```fix_location.json\n{\"fix_location\": \"code\", \"planner_failure\": \"x\"}\n```",
        )
        .unwrap();
        assert_eq!(d.fix_location, FixLocation::Code);
        assert!(d.planner_failure.is_empty(), "the block never sets it");
    }

    #[test]
    fn a_feature_phrased_as_a_complaint_with_no_block_proceeds_to_code() {
        // The live case: new work, the planner left the block out (twice).
        let d = fallback(
            TicketIntent::Feature,
            FEATURE_TASKS,
            "fix_location_missing; asked again: still none",
        )
        .expect("a plan with tasks always decides");
        assert_eq!(route_for_plan(Some(&d), FEATURE_TASKS), Route::Code);
        assert_eq!(d.evidence.basis, "feature");
        assert!(
            d.cause.contains("studio/schemas/blocks/hero.ts"),
            "{}",
            d.cause
        );
        assert!(!d.planner_failure.is_empty());
        // Even read as a bug, a plan whose tasks name this repo's files codes.
        let d = fallback(TicketIntent::Bug, FEATURE_TASKS, "x").unwrap();
        assert_eq!(route_for_plan(Some(&d), FEATURE_TASKS), Route::Code);
        // New work codes even when the tasks name no files the parser knows.
        let d = fallback(TicketIntent::Chore, "- [ ] bump the SDK", "x").unwrap();
        assert_eq!(d.fix_location, FixLocation::Code);
    }

    #[test]
    fn a_plan_with_nothing_to_decide_from_is_a_planner_failure_not_a_question() {
        assert_eq!(fallback(TicketIntent::Bug, "  ", "x"), None);
        assert_eq!(fallback(TicketIntent::Feature, "", "x"), None);
        assert_eq!(fallback(TicketIntent::Bug, "- [ ] look into it", "x"), None);
        // Directives are handled before any decision is needed.
        assert_eq!(
            fallback(TicketIntent::Bug, "NO_CHANGES_NEEDED: done", "x"),
            None
        );
        assert_eq!(
            fallback(
                TicketIntent::Bug,
                "CLARIFICATION_NEEDED:\n- question: x",
                "x"
            ),
            None
        );
        // A plan that says it changes no code keeps its own line as the cause.
        let d = fallback(
            TicketIntent::Bug,
            "NO_CODE_CHANGE: the shop's shipping rates are unset in the settings",
            "x",
        )
        .unwrap();
        assert_eq!(d.fix_location, FixLocation::Unknown);
        assert_eq!(
            d.cause,
            "the shop's shipping rates are unset in the settings"
        );
        // A decision settled for new work never reads as a fault question.
        let d = fallback(TicketIntent::Feature, FEATURE_TASKS, "x").unwrap();
        assert_eq!(ask_title(&d), "Questions before I build this");
    }

    #[test]
    fn the_reask_is_small_and_asks_only_for_the_block() {
        let p = reask_prompt(
            "Add a title size setting",
            TicketIntent::Feature,
            &BlockProblem::Unterminated,
            "proposal",
            "design",
            FEATURE_TASKS,
            &[],
        );
        assert!(p.contains("cut off before it closed"), "{p}");
        assert!(p.contains("```fix_location.json"), "{p}");
        assert!(p.contains("nothing else"), "{p}");
        assert!(p.len() < 8000, "{}", p.len());
        // What the model then writes reads as a decision.
        let reply = "```fix_location.json\n{\"fix_location\": \"code\", \"cause\": \"Adds the setting.\", \"evidence\": {\"basis\": \"feature\"}, \"outside_change\": null, \"questions\": []}\n```";
        let d = parse_for(reply, TicketIntent::Feature).unwrap();
        assert_eq!(route(Some(&d)), Route::Code);
    }

    /// A run's planner was sent back for a data migration's `release`, and
    /// its revised block was cut off. The re-ask asked for the core fields
    /// only, so the block came back without `release` and the plan went on
    /// with that gap open. The re-ask now names what the checks need.
    #[test]
    fn the_reask_carries_what_the_checks_need_in_the_block() {
        let gap = "The plan migrates data (`apps/cms/migrations/add-level/index.ts`). Write \
                   `release` in the fix_location.json block: the fields it changes, an expand and \
                   a separate contract migration, the fallback and its test, and the affected \
                   counts per environment.";
        let p = reask_prompt(
            "Add a title size setting",
            TicketIntent::Feature,
            &BlockProblem::Unterminated,
            "proposal",
            "design",
            FEATURE_TASKS,
            &[gap.to_string()],
        );
        assert!(p.contains("also need in the block"), "{p}");
        assert!(
            p.contains("Write `release` in the fix_location.json block"),
            "{p}"
        );
        // Still one block and nothing else, and still small.
        assert!(p.contains("nothing else"), "{p}");
        assert!(p.len() < 10_000, "{}", p.len());
        // Nothing asked: the prompt is as before.
        let plain = reask_prompt(
            "t",
            TicketIntent::Feature,
            &BlockProblem::Unterminated,
            "p",
            "d",
            FEATURE_TASKS,
            &[],
        );
        assert!(!plain.contains("also need in the block"), "{plain}");
        // The planning step passes the release check's gaps to the re-ask.
        let plan_src = include_str!("plan.rs");
        assert!(plan_src.contains("release_plan::plan_gaps(&files, &abilities.release);\n        let again =\n            reask_decision("));
    }

    #[test]
    fn a_question_to_a_person_is_never_an_open_where_does_it_belong() {
        use common::run_questions::too_open;
        // No decision questions, a plan with files: the question names them.
        let d = FixDecision {
            fix_location: FixLocation::Unknown,
            intent: TicketIntent::Bug,
            cause: "Not sure yet.".into(),
            questions: vec!["Where does the fix belong: which system or part of it?".into()],
            ..Default::default()
        };
        let qs = person_questions(&d, &[], FEATURE_TASKS);
        assert_eq!(qs.len(), 1);
        assert!(
            qs[0]
                .question
                .starts_with("I plan to change studio/schemas/blocks/hero.ts"),
            "{}",
            qs[0].question
        );
        assert!(qs[0].suggestions.len() >= 2);
        for q in &qs {
            assert_eq!(too_open(q), None, "{}", q.question);
        }
        // Nothing concrete at all: nothing is asked.
        assert!(person_questions(&FixDecision::default(), &[], "").is_empty());
    }

    #[test]
    fn a_real_bug_outside_the_code_still_asks_with_a_concrete_next_step() {
        let mut d = parse(fixture::PLANNER_REPLY).unwrap();
        d.intent = TicketIntent::Bug;
        d.questions.clear();
        assert_eq!(route(Some(&d)), Route::OutsideOnly);
        // Unsure, with the one step a person takes: the question is that step.
        d.fix_location = FixLocation::Unknown;
        d.next_step = Some(NextStep {
            action: "run the full rebuild of the search index".into(),
            why_person: "no access to the indexer".into(),
            outcomes: vec![
                Outcome {
                    if_: "the item appears".into(),
                    means: "the incremental sync skipped it".into(),
                },
                Outcome {
                    if_: "it still doesn't".into(),
                    means: "the inclusion rule drops it".into(),
                },
            ],
        });
        assert_eq!(route(Some(&d)), Route::Ask);
        let qs = person_questions(&d, &[], "NO_CODE_CHANGE: unsure");
        assert_eq!(
            qs[0].question,
            "Can you run the full rebuild of the search index and tell me what you see?"
        );
        assert_eq!(
            qs[0].suggestions,
            vec![
                "the item appears".to_string(),
                "it still doesn't".to_string()
            ]
        );
        // Without a next step, the outside change it found is offered.
        d.next_step = None;
        let qs = person_questions(&d, &[], "NO_CODE_CHANGE: unsure");
        assert!(
            qs[0]
                .question
                .starts_with("I think the fix is this change in the supplier's system"),
            "{}",
            qs[0].question
        );
        assert_eq!(common::run_questions::too_open(&qs[0]), None);
    }
}
