//! UI proof of an Expo app on a hosted simulator (EAS Simulators), in the
//! cloud and with no build of its own.
//!
//! The web's proof opens a preview's address in a browser. A mobile app has
//! no address, but a team that publishes its pull requests as EAS Updates
//! already has both sides ready: the pull request's update and the base
//! branch's, each opened on the same development build. So:
//!
//! - **The model still only writes the steps** ([`SYSTEM`]), in the web's own
//!   form ([`super::scenario`]). CoderHelm's driver
//!   (`services/worker/ui_proof/expo.mjs`) runs them from the sandbox on a
//!   simulator Expo hosts. No model key is given to Expo, and no model runs
//!   there.
//! - **Off until a team connects Expo** ([`ExpoProof`]): one record per
//!   repository with the project, where its updates are published and
//!   [`When`] the proof runs: `off`, `label` (the default once connected) or
//!   `always`.
//! - **A person's pull request too**, only while it carries the label
//!   ([`ExpoProof::wants_from_person`]), whatever [`When`] says. It has no
//!   run: what to show comes from its description, its ticket or its title
//!   ([`person_criteria`]), the frames go on the check, and a one line
//!   comment says how it went ([`note`]). Nothing is sent to a coder.
//! - **Bounded**: at most [`MAX_MINUTES`] simulator minutes per proof, one
//!   proof per head and one at a time on a pull request ([`LEASE_FIELD`]).
//!   The driver is told when the sandbox stops ([`config_json`]) and ends
//!   before it, and the session is given a limit of its own, so a driver
//!   that is cut off can't leave one running.
//! - **The secrets** ([`Secrets`]): an Expo access token and, when the app
//!   needs one, a test account. Sealed together, never returned by the API,
//!   handed to the driver through its one-time secret once its packages are
//!   installed ([`setup_command`]), and looked for in every frame before it
//!   leaves the sandbox.
//!
//! Pure: no I/O. `passes::ui_proof_expo` reads GitHub and runs the sandbox.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::driver::{Config, DriverSide};
use super::scenario::{self, Scenario, Step, Written};
use super::{Allowed, Budget, How};

/// The settings-table sort key for a repository's record.
pub fn sk(repo: &str) -> String {
    format!("EXPO_PROOF#REPO#{repo}")
}

/// Where the sealed [`Secrets`] are kept on the record.
pub const SECRET_ATTR: &str = "secret_sealed";
/// The record that keeps which head of a person's pull request was proved.
pub fn person_sk(repo: &str, pr: u64) -> String {
    format!("EXPO_PROOF#PR#{repo}#{pr}")
}

/// The attribute naming the head a proof was started for.
pub const CLAIM_FIELD: &str = "ui_proof_expo_head";
/// The attribute saying until when (epoch seconds) a proof is running. It
/// outlives the worker's longest invocation: past it, the proof was cut off.
pub const LEASE_FIELD: &str = "ui_proof_expo_until";
pub const LEASE_SECS: i64 = 16 * 60;
/// The label that asks for a proof, unless the team names another.
pub const DEFAULT_LABEL: &str = "ui-proof";
/// How the reason starts while the label isn't on the pull request.
pub const LABEL_MISSING: &str = "add the `";

/// Simulator minutes one proof may use: at least, unless set, and at most.
/// The most leaves the sandbox's 12 minutes room for the install before the
/// session and the reading of every frame after it.
pub const MIN_MINUTES: u32 = 3;
pub const DEFAULT_MINUTES: u32 = 7;
pub const MAX_MINUTES: u32 = 8;

/// Scenarios run per head at most: the minutes bound them too.
pub const MAX_SCENARIOS: usize = 6;
/// The oldest reading whose proofs still stand.
pub const READER: u32 = 2;

const MAX_SETUP: usize = 20;
const MAX_NOTES: usize = 4000;
const MAX_FIELD: usize = 200;

/// The driver's packages, pinned: CoderHelm's own, never the repository's.
/// Node is here because the device client needs Node 22 and the sandbox
/// starts on an older one: the sandbox's own platform's package, since
/// `node` itself only fetches it from an install script.
pub const PACKAGES: &[&str] = &[
    "node-linux-x64@22.21.1",
    "eas-cli@28.5.0",
    "agent-device@0.22.9",
    "tesseract.js@7.0.0",
    "@tesseract.js-data/eng@1.0.0",
];

/// The hosts one proof's build reaches beyond the team's allowlist, added to
/// that build only: the package registry, Expo, and the hosts its simulator
/// sessions are served from.
pub const HOSTS: &[&str] = &["registry.npmjs.org", "expo.dev"];

/// When the proof runs on a pull request.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum When {
    /// Never.
    Off,
    /// While the pull request carries the label.
    #[default]
    Label,
    /// On every pull request that changes a screen.
    Always,
}

impl When {
    pub fn parse(s: &str) -> Option<When> {
        match s.trim() {
            "off" => Some(When::Off),
            "" | "label" => Some(When::Label),
            "always" => Some(When::Always),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            When::Off => "off",
            When::Label => "label",
            When::Always => "always",
        }
    }
}

/// One step between opening the app and its first screen: closing the
/// development client's welcome, signing in with the test account. `{email}`
/// and `{password}` in a value are filled in by the driver, from the secret.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetupStep {
    #[serde(flatten)]
    pub step: Step,
    /// Skipped when what it acts on isn't there (a dialog shown only once).
    #[serde(default)]
    pub optional: bool,
}

/// A repository's Expo proof, without its secrets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ExpoProof {
    /// `owner/name`.
    pub repo: String,
    pub when: When,
    pub label: String,
    /// The EAS project's id and slug (`extra.eas.projectId` and `slug`).
    pub project_id: String,
    pub slug: String,
    /// The app's link scheme; "" uses the development client's own.
    pub scheme: String,
    /// The EAS Update branch of a pull request, holding `{pr}` (its number)
    /// or `{branch}` (its git branch).
    pub pr_branch: String,
    /// The EAS Update branch of the base; "" is the branch the pull request
    /// merges into.
    pub base_branch: String,
    /// Proves the base too, for a frame from before the change. Off, a proof
    /// shows only the pull request, in about half the simulator time.
    pub before: bool,
    /// The build profile of the development build for simulators.
    pub build_profile: String,
    pub minutes: u32,
    pub setup: Vec<SetupStep>,
    /// How to get around the app, for the model that writes the steps.
    pub notes: String,
}

impl Default for ExpoProof {
    fn default() -> Self {
        ExpoProof {
            repo: String::new(),
            when: When::default(),
            label: DEFAULT_LABEL.into(),
            project_id: String::new(),
            slug: String::new(),
            scheme: String::new(),
            pr_branch: "pr-{pr}".into(),
            base_branch: String::new(),
            before: false,
            build_profile: String::new(),
            minutes: DEFAULT_MINUTES,
            setup: Vec::new(),
            notes: String::new(),
        }
    }
}

/// Letters, digits and a few marks: values that reach a command's arguments
/// or an address never hold anything else.
fn plain(v: &str, extra: &str) -> bool {
    !v.is_empty()
        && v.len() <= MAX_FIELD
        && !v.starts_with('-')
        && v.chars()
            .all(|c| c.is_ascii_alphanumeric() || extra.contains(c))
}

/// What a branch's name holds besides letters and digits.
const BRANCH_MARKS: &str = "-_./#+@";

/// The pull request a proof is of, as GitHub gives it.
#[derive(Debug, Clone, Copy, Default)]
pub struct Pull<'a> {
    pub number: u64,
    pub head: &'a str,
    /// GitHub's test merge of the head into the base: the commit a workflow
    /// on `pull_request` checks out unless told otherwise, so the one its
    /// update is published from.
    pub merge: &'a str,
    pub head_ref: &'a str,
    pub base_ref: &'a str,
}

impl ExpoProof {
    /// Checks the record as a team entered it; the error is one sentence a
    /// person can act on.
    pub fn validate(&self) -> Result<(), String> {
        if !self.repo.contains('/') || self.repo.len() > MAX_FIELD {
            return Err("Pick the repository this is for.".into());
        }
        let l = self.label.trim();
        if l.is_empty() || l.chars().count() > 50 || l.chars().any(char::is_control) {
            return Err("Name the label that asks for a proof (50 characters at most).".into());
        }
        if !plain(&self.project_id, "-") {
            return Err("Enter the EAS project's id (`extra.eas.projectId`).".into());
        }
        if !plain(&self.slug, "-_.") {
            return Err("Enter the Expo project's slug.".into());
        }
        if !self.scheme.is_empty() && !plain(&self.scheme, "-+.") {
            return Err("The link scheme is only its name, without `://`.".into());
        }
        let named = self.branch_of(1, "b");
        if named == self.pr_branch || !plain(&named, BRANCH_MARKS) {
            return Err(
                "The pull request's update branch holds `{pr}` where its number goes \
                        (`pr-{pr}`), or `{branch}` where its git branch does."
                    .into(),
            );
        }
        if !self.base_branch.is_empty() && !plain(&self.base_branch, BRANCH_MARKS) {
            return Err(
                "Enter the update branch the base is published to, or leave it out to use \
                 the branch the pull request merges into."
                    .into(),
            );
        }
        if !plain(&self.build_profile, "-_") {
            return Err("Enter the build profile of the simulator development build.".into());
        }
        if !(MIN_MINUTES..=MAX_MINUTES).contains(&self.minutes) {
            return Err(format!(
                "A proof may use {MIN_MINUTES} to {MAX_MINUTES} simulator minutes."
            ));
        }
        if self.notes.chars().count() > MAX_NOTES {
            return Err(format!("The notes are longer than {MAX_NOTES} characters."));
        }
        if self.setup.len() > MAX_SETUP {
            return Err(format!(
                "At most {MAX_SETUP} steps before the app is ready."
            ));
        }
        for (i, s) in self.setup.iter().enumerate() {
            s.step
                .check()
                .and_then(|()| app_step(&s.step))
                .map_err(|e| format!("Setup step {}: {e}.", i + 1))?;
        }
        Ok(())
    }

    /// The link scheme the update is opened with.
    pub fn link_scheme(&self) -> String {
        if self.scheme.is_empty() {
            format!("exp+{}", self.slug)
        } else {
            self.scheme.clone()
        }
    }

    /// The EAS Update branch of the pull request `pr`, opened from `git_branch`.
    pub fn branch_of(&self, pr: u64, git_branch: &str) -> String {
        self.pr_branch
            .replace("{pr}", &pr.to_string())
            .replace("{branch}", git_branch)
    }

    /// The EAS Update branches of a pull request and its base. A git branch
    /// can hold marks an update's never does; the error says so.
    pub fn branches(&self, p: &Pull) -> Result<(String, String), String> {
        let head = self.branch_of(p.number, p.head_ref);
        let base = if self.base_branch.is_empty() {
            p.base_ref.to_string()
        } else {
            self.base_branch.clone()
        };
        if plain(&head, BRANCH_MARKS) && plain(&base, BRANCH_MARKS) {
            Ok((head, base))
        } else {
            Err("its git branch holds a character an update branch's name can't".into())
        }
    }

    /// The setup uses the test account.
    pub fn signs_in(&self) -> bool {
        self.setup.iter().any(|s| {
            matches!(&s.step, Step::Fill { value, .. }
                if value.contains("{email}") || value.contains("{password}"))
        })
    }

    /// Leave to prove a pull request carrying `labels`: this record is the
    /// switch, and off never gives any. The error says what it waits for.
    /// GitHub's labels ignore case.
    pub fn wants(&self, labels: &[String]) -> Result<Allowed, String> {
        // Expo films its own sessions: no video is made here.
        let go = Allowed { video: false };
        match self.when {
            When::Off => Err("the simulator proof is off for this repository".into()),
            When::Always => Ok(go),
            When::Label => labels
                .iter()
                .any(|l| self.asked_by(l))
                .then_some(go)
                .ok_or_else(|| {
                    format!(
                        "{LABEL_MISSING}{}` label to run it on a simulator",
                        self.label.trim()
                    )
                }),
        }
    }

    /// Leave to prove a pull request a person opened: only while it carries
    /// the label, so `always` never spends minutes on every one.
    pub fn wants_from_person(&self, labels: &[String]) -> Option<Allowed> {
        labels
            .iter()
            .any(|l| self.asked_by(l))
            .then_some(Allowed { video: false })
    }

    /// Whether adding `label` asks for a proof now.
    pub fn asked_by(&self, label: &str) -> bool {
        self.when != When::Off && label.trim().eq_ignore_ascii_case(self.label.trim())
    }

    /// The record, without the secrets.
    pub fn item(&self, team_id: &str) -> HashMap<String, AttributeValue> {
        let s = |v: &str| AttributeValue::S(v.to_string());
        HashMap::from([
            ("pk".to_string(), s(team_id)),
            ("sk".to_string(), s(&sk(&self.repo))),
            (
                "expo_proof".to_string(),
                s(&serde_json::to_string(self).unwrap_or_default()),
            ),
        ])
    }

    /// Reads a record. `None` when it isn't one.
    pub fn from_item(item: &HashMap<String, AttributeValue>) -> Option<ExpoProof> {
        let e: ExpoProof = serde_json::from_str(item.get("expo_proof")?.as_s().ok()?).ok()?;
        (!e.repo.is_empty()).then_some(e)
    }

    /// The API's view: never the secrets, only which are set.
    pub fn view(&self, secrets: &Secrets) -> Value {
        let mut v = serde_json::to_value(self).unwrap_or_default();
        v["configured"] = json!(true);
        v["token_set"] = json!(!secrets.token.is_empty());
        v["account_set"] = json!(secrets.has_account());
        v
    }
}

/// What a team stores sealed.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Secrets {
    /// An Expo access token, best a robot user's.
    pub token: String,
    /// The test account the setup signs in with.
    pub email: String,
    pub password: String,
}

/// Never prints a value.
impl std::fmt::Debug for Secrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Secrets(token: {}, account: {})",
            !self.token.is_empty(),
            self.has_account()
        )
    }
}

impl Secrets {
    pub fn has_account(&self) -> bool {
        !self.email.is_empty() && !self.password.is_empty()
    }

    /// Checks them against what the setup needs, never repeating one.
    pub fn check(&self, e: &ExpoProof) -> Result<(), String> {
        if self.token.is_empty() {
            return Err("Enter an Expo access token.".into());
        }
        if [&self.token, &self.email, &self.password]
            .iter()
            .any(|v| v.len() > 500 || v.chars().any(char::is_control))
        {
            return Err("A secret is too long or holds a control character.".into());
        }
        if e.signs_in() && !self.has_account() {
            return Err(
                "The setup signs in: enter the test account's email address and password.".into(),
            );
        }
        Ok(())
    }

    /// The values no frame may show.
    pub fn held(&self) -> Vec<String> {
        [&self.token, &self.email, &self.password]
            .into_iter()
            .filter(|v| v.chars().count() >= super::redact::MIN_HELD)
            .cloned()
            .collect()
    }

    /// The driver's one-time secret.
    pub fn bundle(&self) -> String {
        json!({
            "expo_token": self.token,
            "email": self.email,
            "password": self.password,
            "held": self.held(),
        })
        .to_string()
    }
}

/// The encryption context: the team, the repository and the purpose.
pub fn context(team_id: &str, repo: &str) -> HashMap<String, String> {
    HashMap::from([
        ("team".to_string(), team_id.to_string()),
        ("repo".to_string(), repo.to_string()),
        ("purpose".to_string(), "expo-proof".to_string()),
    ])
}

/// Seals the secrets for one team's repository.
pub async fn seal(
    cipher: &dyn crate::mcp_credentials::Cipher,
    team_id: &str,
    repo: &str,
    secrets: &Secrets,
) -> Result<String, String> {
    use base64::Engine;
    let text = serde_json::to_string(secrets).map_err(|_| "the secrets didn't encode")?;
    let blob = cipher
        .encrypt(context(team_id, repo), text.as_bytes())
        .await?;
    Ok(base64::engine::general_purpose::STANDARD.encode(blob))
}

/// Opens the secrets sealed for one team's repository.
pub async fn open(
    cipher: &dyn crate::mcp_credentials::Cipher,
    team_id: &str,
    repo: &str,
    sealed: &str,
) -> Result<Secrets, String> {
    use base64::Engine;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(sealed)
        .map_err(|_| "stored secret is not valid".to_string())?;
    let plain = cipher.decrypt(context(team_id, repo), &bytes).await?;
    serde_json::from_slice(&plain).map_err(|_| "stored secret is not readable".to_string())
}

// ── the scenario, for an app ─────────────────────────────────────────────

/// The scenario writer's system prompt for an app.
pub const SYSTEM: &str = "You write scenarios that show, step by step, that a change to a mobile app does what one acceptance criterion asks. A driver runs each scenario on an iOS simulator, on the pull request and on the base branch: it must pass on the pull request; on the base it is expected to fail where the change shows. You never run anything yourself; you only write the steps.\n\
Rules:\n\
- One scenario per criterion given, 3 to 12 steps. The first step is always `goto` with the path `/`: it opens the app on its first screen, already signed in when the app has a sign-in. No other step uses `goto`; reach a screen by tapping (`click`) the way a person does, following the notes on the app.\n\
- Find elements only by what the screen says: `role` with the accessible `name`, `label`, `text` or `placeholder`. Use the names, labels and texts the changed code gives them; read them in the diff. Never test ids or scripts.\n\
- Never use `expect_url`, `select` or `press`: an app has no address, and a choice is a tap.\n\
- End with the `expect` that decides the criterion, and give each `expect` a `says`: what a person sees, in a few plain words (\"The cart shows one total line\").\n\
- Never pay, book, cancel, send or delete anything unless the criterion is about exactly that.\n\
- Type only invented values (a made-up name, `buyer@example.com`); never a real person's details, never a password.\n\
- If a criterion can't be shown on a simulator, or needs data or a state the notes don't say the test account has, leave it out and say why in `skipped`.";

/// The scenario writer's prompt: the web's, with the change alone for code,
/// then the team's notes.
pub fn prompt(
    criteria: &[crate::e2e_proof::Criterion],
    map: &[crate::e2e_proof::MapLine],
    diff: &str,
    e: &ExpoProof,
) -> String {
    let code = scenario::Code { screens: &[], diff };
    let web = scenario::prompt_of(MAX_SCENARIOS, criteria, map, &[], false, &code);
    if e.notes.trim().is_empty() {
        return web;
    }
    format!(
        "{web}\nNotes on the app, from the team:\n{}\n",
        e.notes.trim()
    )
}

/// What a person's pull request is to show: the criteria its description
/// lists, else its ticket's (`ticket`: summary and description), else its
/// title. The person asked for the proof, so there is always one.
pub fn person_criteria(
    title: &str,
    body: &str,
    ticket: Option<(&str, &str)>,
) -> Vec<crate::e2e_proof::Criterion> {
    use crate::e2e_proof::{criteria, Criterion};
    let listed = |text: &str| -> Vec<Criterion> {
        criteria("", text, &crate::related_tickets::criteria(text))
            .into_iter()
            .filter(Criterion::needs_e2e)
            .collect()
    };
    let own = listed(body);
    if !own.is_empty() {
        return own;
    }
    let theirs = ticket.map(|(_, d)| listed(d)).unwrap_or_default();
    if !theirs.is_empty() {
        return theirs;
    }
    let one = [title, ticket.map(|(s, _)| s).unwrap_or("")]
        .into_iter()
        .map(str::trim)
        .find(|t| !t.is_empty());
    one.map(|t| Criterion {
        text: t.to_string(),
        page: None,
        visible: true,
    })
    .into_iter()
    .collect()
}

/// The comment on a person's pull request: how it went in one line, and
/// the pull request's own frames, with links to every frame (`checks_url`)
/// and to the session's video.
pub fn note(st: &super::State, checks_url: &str) -> String {
    let head = st.head.get(..7).unwrap_or(&st.head);
    let why = [&st.why, &st.head_side.why]
        .into_iter()
        .find(|w| !w.is_empty());
    if let Some(w) = why {
        return format!(
            "UI proof didn't run on `{head}`: {}.",
            w.trim_end_matches('.')
        );
    }
    let mut out = format!("UI proof of `{head}`: {}", super::present::tally(st));
    let links: Vec<String> = [("Every frame", checks_url), ("Video", &st.session)]
        .into_iter()
        .filter(|(_, u)| !u.is_empty())
        .map(|(t, u)| format!("[{t}]({u})"))
        .collect();
    // On their own line, where a long repository's name can't cut them; one
    // line each when both don't fit.
    if !links.is_empty() {
        let one = links.join(", ");
        let fits = one.chars().count() <= crate::comment_style::MAX_LINE_CHARS;
        out.push_str(&format!("\n{}", if fits { one } else { links.join("\n") }));
    }
    let frames = super::present::comment_frames(st);
    if !frames.is_empty() {
        out.push_str(&format!("\n{frames}"));
    }
    out
}

/// A step an app can take.
fn app_step(s: &Step) -> Result<(), String> {
    match s {
        Step::Goto { path } if path.trim() == "/" => Ok(()),
        Step::Goto { path } => Err(format!("`{path}`: an app is opened on its first screen")),
        Step::ExpectUrl { .. } => Err("an app has no address to check".into()),
        Step::Select { .. } | Step::Press { .. } => {
            Err("an app has no menus to select from or keys to press".into())
        }
        Step::Click { .. } | Step::Fill { .. } | Step::Check { .. } | Step::Expect { .. } => Ok(()),
    }
}

/// Reads the scenario writer's answer, as the web's, and refuses what an app
/// can't do.
pub fn read(
    answer: &Value,
    criteria: &[crate::e2e_proof::Criterion],
) -> (Vec<Written>, Vec<String>) {
    let (written, cuts) = scenario::read_of(MAX_SCENARIOS, answer, criteria);
    let written = written
        .into_iter()
        .map(|w| match w {
            Written::Ok(s) => match s.steps.iter().find_map(|st| app_step(st).err()) {
                Some(why) => {
                    Written::No(format!("the scenario written for it was refused ({why})"))
                }
                None => Written::Ok(s),
            },
            Written::No(why) => {
                Written::No(why.replace("shown in a browser", "shown on a simulator"))
            }
        })
        .collect();
    (written, cuts)
}

// ── the driver ───────────────────────────────────────────────────────────

/// The scenarios' time: what is left of the minutes after the session's
/// start, split evenly so the base always gets its share.
pub fn budget(minutes: u32) -> Budget {
    let total_ms = u64::from(minutes.saturating_sub(1)) * 60_000;
    Budget {
        side_ms: total_ms / 2,
        total_ms,
        step_ms: 15_000,
        ocr_ms: 60_000,
        // This driver goes by the sandbox's own end (`ends_at`).
        wall_ms: u64::from(minutes) * 60_000,
    }
}

/// The results' contract with the web's reader ([`super::driver::read`]).
pub fn config(e: &ExpoProof, scenarios: Vec<Scenario>, base_ref: &str) -> Config {
    let side = |name: &str| DriverSide {
        name: name.into(),
        url: String::new(),
        how: How::Simulator,
        access: false,
        why: String::new(),
        local: None,
    };
    let mut c = Config::new(
        scenarios,
        vec![side("head"), side("base")],
        &[],
        crate::preview_access::Kind::None,
    );
    c.budget = budget(e.minutes);
    c.base_ref = base_ref.to_string();
    c
}

/// `config.json`: the web driver's, and what only this driver reads.
/// `ends_at` (epoch milliseconds) is when the sandbox stops waiting: the
/// install and the session's start are counted in it, not added to it.
pub fn config_json(cfg: &Config, e: &ExpoProof, p: &Pull, ends_at: i64) -> Result<String, String> {
    let (head_branch, base_branch) = e.branches(p)?;
    let commits: Vec<&str> = [p.head, p.merge]
        .into_iter()
        .filter(|c| !c.is_empty())
        .collect();
    let mut v = serde_json::to_value(cfg).unwrap_or_default();
    v["expo"] = json!({
        "project_id": e.project_id,
        "slug": e.slug,
        "scheme": e.link_scheme(),
        "head_branch": head_branch,
        "base_branch": base_branch,
        "before": e.before,
        "build_profile": e.build_profile,
        "minutes": e.minutes,
        "setup": e.setup,
        "session": format!("UI proof of #{}", p.number),
        "head": p.head,
        "commits": commits,
        "ends_at": ends_at,
    });
    Ok(serde_json::to_string_pretty(&v).unwrap_or_default())
}

/// Installs the driver's packages. Run before the secrets are fetched, and
/// no package's own script runs, then or later.
pub fn setup_command(_go: &Allowed) -> String {
    format!(
        "npm init -y >/dev/null 2>&1; npm i --no-save --no-audit --no-fund --ignore-scripts {} >/tmp/setup.log 2>&1 || {{ tail -3 /tmp/setup.log; exit 1; }}",
        PACKAGES.join(" ")
    )
}

/// The command that runs the driver (saved as `expo.mjs`, beside the web's
/// `driver.mjs`, whose redaction it uses).
pub const COMMAND: &str = "./node_modules/node-linux-x64/bin/node expo.mjs";

/// Whether the head's other checks have finished: the pull request's update
/// is published by one of them, so with none yet (right after a push) there
/// is nothing to open. CoderHelm's own never count.
pub fn checks_done(check_runs: &[Value]) -> bool {
    let mut others = others(check_runs).peekable();
    others.peek().is_some() && others.all(|c| c["status"].as_str() == Some("completed"))
}

fn others(check_runs: &[Value]) -> impl Iterator<Item = &Value> {
    check_runs.iter().filter(|c| {
        !c["app"]["slug"]
            .as_str()
            .unwrap_or("")
            .to_ascii_lowercase()
            .contains("coderhelm")
    })
}

/// What the head still waits for while [`checks_done`] says no: the checks
/// that haven't finished, or the one that publishes the update when none
/// has started.
pub fn waits(check_runs: &[Value]) -> super::Waits {
    let mut unfinished: Vec<String> = others(check_runs)
        .filter(|c| c["status"].as_str() != Some("completed"))
        .map(|c| c["name"].as_str().unwrap_or("a check").to_string())
        .collect();
    unfinished.sort();
    unfinished.dedup();
    if unfinished.is_empty() {
        unfinished.push("the check that publishes the app's update".into());
    }
    super::Waits {
        red: Vec::new(),
        unfinished,
    }
}

#[cfg(test)]
mod tests {
    use super::super::scenario::Locator;
    use super::super::{State, Verdict};
    use super::*;

    fn shop() -> ExpoProof {
        ExpoProof {
            repo: "acme/shop-app".into(),
            project_id: "00000000-1111-2222-3333-444444444444".into(),
            slug: "acme-shop".into(),
            build_profile: "dev-sim".into(),
            ..Default::default()
        }
    }

    fn labels(l: &[&str]) -> Vec<String> {
        l.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn what_a_simulators_proof_waits_for_is_always_named() {
        let run = |name: &str, status: &str, app: &str| serde_json::json!({"name": name, "status": status, "app": {"slug": app}});
        let runs = [
            run("CoderHelm UI proof", "in_progress", "coderhelm"),
            run("publish", "in_progress", "github-actions"),
            run("lint", "completed", "github-actions"),
        ];
        assert!(!checks_done(&runs));
        assert_eq!(waits(&runs).words(), "publish to finish");
        assert!(!checks_done(&runs[..1]));
        assert!(waits(&runs[..1]).words().contains("publishes"));
    }

    #[test]
    fn a_connected_repository_waits_for_its_label_unless_it_says_otherwise() {
        let mut e = shop();
        assert_eq!(e.when, When::Label);
        assert!(e
            .wants(&labels(&["bug"]))
            .unwrap_err()
            .contains("`ui-proof`"));
        assert!(e.wants(&labels(&["bug", "UI-Proof"])).is_ok());
        assert!(e.asked_by("ui-proof") && !e.asked_by("bug"));
        e.when = When::Always;
        assert!(e.wants(&[]).is_ok());
        e.when = When::Off;
        assert!(e.wants(&labels(&["ui-proof"])).is_err());
        assert!(!e.asked_by("ui-proof"));
    }

    #[test]
    fn what_reaches_a_command_is_plain_and_the_minutes_are_capped() {
        assert_eq!(shop().validate(), Ok(()));
        let bad: [fn(&mut ExpoProof); 10] = [
            |e| e.project_id = "x; rm -rf /".into(),
            |e| e.slug = "--json".into(),
            |e| e.scheme = "acme://".into(),
            |e| e.pr_branch = "previews".into(),
            |e| e.base_branch = "$(id)".into(),
            |e| e.build_profile = String::new(),
            |e| e.minutes = MAX_MINUTES + 1,
            |e| e.minutes = 0,
            |e| e.label = " ".into(),
            |e| {
                e.setup = vec![SetupStep {
                    step: Step::Goto {
                        path: "/cart".into(),
                    },
                    optional: false,
                }]
            },
        ];
        for (i, change) in bad.iter().enumerate() {
            let mut e = shop();
            change(&mut e);
            assert!(e.validate().is_err(), "case {i}");
        }
        // The sandbox's 12 minutes keep some for the install and the frames.
        const { assert!(MAX_MINUTES + 4 <= 12) };
        assert!(budget(MAX_MINUTES).total_ms < u64::from(MAX_MINUTES) * 60_000);
        assert_eq!(budget(8).side_ms * 2, budget(8).total_ms);
    }

    fn pull() -> Pull<'static> {
        Pull {
            number: 7,
            head: "aaa1",
            merge: "bbb2",
            head_ref: "feature/cart",
            base_ref: "main",
        }
    }

    #[test]
    fn the_update_branches_fit_how_a_team_publishes() {
        let mut e = shop();
        let of = |e: &ExpoProof| e.branches(&pull()).unwrap();
        assert_eq!(of(&e), ("pr-7".into(), "main".into()));
        e.pr_branch = "{branch}".into();
        e.base_branch = "staging".into();
        assert_eq!(e.validate(), Ok(()));
        assert_eq!(of(&e), ("feature/cart".into(), "staging".into()));
        let odd = Pull {
            head_ref: "a`b",
            ..pull()
        };
        assert!(e.branches(&odd).is_err());
    }

    #[test]
    fn the_driver_knows_both_commits_and_when_the_sandbox_stops() {
        let e = shop();
        let cfg = config(&e, vec![], "main");
        let v: Value = serde_json::from_str(&config_json(&cfg, &e, &pull(), 99).unwrap()).unwrap();
        assert_eq!(v["expo"]["commits"], json!(["aaa1", "bbb2"]));
        assert_eq!(v["expo"]["ends_at"], 99);
        // GitHub has no test merge of a pull request in conflict.
        let p = Pull {
            merge: "",
            ..pull()
        };
        let v: Value = serde_json::from_str(&config_json(&cfg, &e, &p, 99).unwrap()).unwrap();
        assert_eq!(v["expo"]["commits"], json!(["aaa1"]));
    }

    #[test]
    fn the_install_runs_no_package_script_and_never_the_driver() {
        let setup = setup_command(&Allowed { video: false });
        assert!(setup.contains("--ignore-scripts"));
        assert!(!setup.contains("expo.mjs"));
        assert!(!COMMAND.contains("npm"));
    }

    #[test]
    fn the_setup_reads_as_steps_and_asks_for_the_account_it_types() {
        let mut e = shop();
        e.setup = serde_json::from_value(json!([
            {"do": "click", "target": {"by": "text", "text": "Continue"}, "optional": true},
            {"do": "fill", "target": {"by": "label", "text": "Email"}, "value": "{email}", "optional": true},
        ]))
        .unwrap();
        assert_eq!(e.validate(), Ok(()));
        assert!(e.setup[0].optional && e.signs_in());
        let mut s = Secrets {
            token: "expo-token-1".into(),
            ..Default::default()
        };
        assert!(s.check(&e).unwrap_err().contains("test account"));
        s.email = "tester@example.com".into();
        s.password = "made-up-pass".into();
        assert!(s.check(&e).is_ok());
        assert!(Secrets::default().check(&shop()).is_err());
    }

    #[test]
    fn the_record_round_trips_and_no_secret_is_shown_or_printed() {
        let e = shop();
        let item = e.item("team-1");
        assert_eq!(ExpoProof::from_item(&item), Some(e.clone()));
        assert!(!item.contains_key(SECRET_ATTR));
        let s = Secrets {
            token: "expo-token-1".into(),
            email: "tester@example.com".into(),
            password: "made-up-pass".into(),
        };
        for text in [
            e.view(&s).to_string(),
            format!("{s:?}"),
            config_json(&config(&e, vec![], "main"), &e, &pull(), 1).unwrap(),
        ] {
            for held in s.held() {
                assert!(!text.contains(&held), "{text}");
            }
        }
        assert_eq!(e.view(&s)["token_set"], true);
        assert_eq!(context("team-1", "acme/shop-app")["purpose"], "expo-proof");
    }

    #[test]
    fn an_app_scenario_never_names_an_address() {
        let criteria = vec![
            crate::e2e_proof::Criterion {
                text: "The cart shows one total line".into(),
                page: Some("/cart".into()),
                ..Default::default()
            },
            crate::e2e_proof::Criterion {
                text: "Place order opens the order".into(),
                ..Default::default()
            },
        ];
        let answer = json!({"scenarios": [
            {"criterion": 1, "steps": [
                {"do": "goto", "path": "/"},
                {"do": "click", "target": {"by": "role", "role": "button", "name": "Cart"}},
                {"do": "expect", "target": {"by": "text", "text": "Total"}, "says": "One total line"}]},
            {"criterion": 2, "steps": [
                {"do": "goto", "path": "/"},
                {"do": "click", "target": {"by": "text", "text": "Place order"}},
                {"do": "expect_url", "contains": "/orders/", "says": "The order opens"}]}
        ]});
        let (w, _) = read(&answer, &criteria);
        assert!(matches!(&w[0], Written::Ok(s) if s.steps.len() == 3));
        assert!(matches!(&w[1], Written::No(why) if why.contains("no address")));
    }

    #[test]
    fn the_drivers_answer_reads_as_a_proof_on_a_simulator() {
        let e = shop();
        let sc = Scenario {
            criterion: "The cart shows one total line".into(),
            page: "/".into(),
            steps: vec![
                Step::Goto { path: "/".into() },
                Step::Click {
                    target: Locator::Text {
                        text: "Cart".into(),
                    },
                },
            ],
            film: false,
            in_code: Vec::new(),
        };
        let cfg = config(&e, vec![sc.clone()], "main");
        let leg = |passed: bool| {
            json!({"ran": true, "opened": true, "secs": 9.0, "assertions": [
                {"says": "One total line", "passed": passed, "held": "code", "desktop": "s0/a0.png"}]})
        };
        let results = json!({
            "sides": {"head": {"how": "simulator", "why": ""}, "base": {"how": "simulator", "why": ""}},
            "scenarios": [{"sides": {"head": leg(true), "base": leg(false)}}],
        });
        let r = super::super::driver::read(&results, &cfg);
        let st = State {
            head: "abcdef1".into(),
            base_ref: "main".into(),
            screen: true,
            head_side: r.head.clone(),
            base_side: r.base.clone(),
            criteria: super::super::driver::proofs(&[sc], &r, &[]),
            ..Default::default()
        };
        assert_eq!(st.criteria.0[0].verdict(), Verdict::Shown);
        let block = super::super::present::block(&st, "").unwrap();
        assert!(
            block.contains("this pull request on an iOS simulator"),
            "{block}"
        );
        assert!(block.contains("`main` on an iOS simulator"), "{block}");
        // A GIF is shown when there is one.
        let mut moving = st.clone();
        moving.criteria.0[0].head.gif = "https://github.com/acme/shop-app/blob/c/m.gif".into();
        let block = super::super::present::block(&moving, "").unwrap();
        assert!(block.contains("blob/c/m.gif\" width=\"640\""), "{block}");
        // What fails goes back to the coder with its frame.
        let check = &mut moving.criteria.0[0].head.assertions[0];
        check.passed = Some(false);
        check.desktop = "https://github.com/acme/shop-app/blob/c/a0.png".into();
        let items = super::super::Decision::of(&moving).coder().to_vec();
        assert!(items[0].contains("blob/c/a0.png"), "{items:?}");
    }

    #[test]
    fn a_persons_pull_request_is_proved_only_while_it_carries_the_label() {
        let mut e = shop();
        for when in [When::Label, When::Always] {
            e.when = when;
            assert!(e.wants_from_person(&labels(&["bug"])).is_none());
            assert!(e.wants_from_person(&labels(&["bug", "ui-proof"])).is_some());
        }
        e.when = When::Off;
        assert!(e.wants_from_person(&labels(&["ui-proof"])).is_none());
        assert_ne!(sk("acme/shop-app"), person_sk("acme/shop-app", 7));
    }

    #[test]
    fn a_persons_criteria_come_from_the_description_then_the_ticket_then_the_title() {
        let texts = |c: Vec<crate::e2e_proof::Criterion>| -> Vec<String> {
            c.into_iter().map(|c| c.text).collect()
        };
        let body = "## Acceptance criteria\n- The cart page shows one total line\n\n## Checklist\n- [ ] I ran the tests";
        let ticket = (
            "Cart totals",
            "Acceptance criteria:\n- The cart screen shows the discount",
        );
        assert_eq!(
            texts(person_criteria("Fix totals", body, Some(ticket))),
            ["The cart page shows one total line"]
        );
        assert_eq!(
            texts(person_criteria(
                "Fix totals",
                "- [ ] I ran the tests",
                Some(ticket)
            )),
            ["The cart screen shows the discount"]
        );
        let title = person_criteria("Fix totals", "", None);
        assert!(title[0].needs_e2e());
        assert_eq!(texts(title), ["Fix totals"]);
    }

    #[test]
    fn the_note_says_why_nothing_ran_or_links_the_frames() {
        let mut st = State {
            head: "abcdef1234".into(),
            why: "no screen changed".into(),
            ..Default::default()
        };
        assert_eq!(
            note(&st, "https://example.com/c"),
            "UI proof didn't run on `abcdef1`: no screen changed."
        );
        st.why = String::new();
        let said = note(&st, "https://example.com/c");
        assert!(
            said.ends_with("\n[Every frame](https://example.com/c)"),
            "{said}"
        );
        assert!(crate::comment_style::lint(&said).is_empty(), "{said}");
    }

    #[test]
    fn a_proof_of_the_pull_request_alone_shows_its_frame_and_video_in_the_comment() {
        let e = shop();
        assert!(!e.before);
        let sc = Scenario {
            criterion: "The cart shows one total line".into(),
            page: "/".into(),
            steps: vec![Step::Goto { path: "/".into() }],
            film: false,
            in_code: Vec::new(),
        };
        let cfg = config(&e, vec![sc.clone()], "main");
        let sha = "0a1b2c3d4e5f60718293a4b5c6d7e8f901234567";
        let frame = format!(
            "https://github.com/acme/shop-app/blob/{sha}/pr-7/0a1b2c3d4e5f/ui-proof/s0/head/a0.png?raw=true"
        );
        let video = "https://expo.dev/accounts/acme/projects/shop-app/simulator-sessions/01a2c2cc-4afa-7c65-8313-dc8aa9b0235f";
        let read = |session: &str| {
            let results = json!({
                "sides": {"head": {"how": "simulator", "why": ""}, "base": {"how": "none", "why": ""}},
                "scenarios": [{"sides": {
                    "head": {"ran": true, "assertions": [{"says": "One total line", "passed": true, "desktop": frame}]},
                    "base": {"ran": false, "skipped": true, "assertions": []}}}],
                "session": session,
            });
            super::super::driver::read(&results, &cfg)
        };
        assert_eq!(read("https://example.com/x").session, "");
        let r = read(video);
        let st = State {
            head: "abcdef1".into(),
            base_ref: "main".into(),
            screen: true,
            head_side: r.head.clone(),
            base_side: r.base.clone(),
            session: r.session.clone(),
            criteria: super::super::driver::proofs(&[sc], &r, &[]),
            ..Default::default()
        };
        assert_eq!(st.criteria.0[0].verdict(), Verdict::Works);
        assert!(st.unverified().is_empty());
        let block = super::super::present::block(&st, "").unwrap();
        assert!(block.contains(&frame), "{block}");
        assert!(
            !block.contains("Before") && !block.contains("`main`"),
            "{block}"
        );

        // The longest names GitHub and Expo take keep both links whole.
        let long = State {
            session: video.replace("shop-app", &"s".repeat(100)),
            ..st.clone()
        };
        let far = format!(
            "https://github.com/{}/{}/pull/7/checks",
            "o".repeat(39),
            "r".repeat(100)
        );
        let place = crate::conversation::Place::Github {
            repo: "acme/shop-app".into(),
            number: 7,
        };
        let said = crate::comment_style::for_thread(&note(&long, &far), &place, 5).unwrap();
        assert!(
            said.contains(&format!("\n[Every frame]({far})\n")),
            "{said}"
        );
        assert!(
            said.contains(&format!("\n[Video]({})\n", long.session)),
            "{said}"
        );
        assert!(said.contains(&frame), "{said}");

        // What reaches GitHub: the comment's style, then the ids' rules.
        let checks = "https://github.com/acme/shop-app/pull/7/checks";
        let said = crate::comment_style::for_thread(&note(&st, checks), &place, 5).unwrap();
        assert_eq!(crate::outbound_text::scrub(&said), said);
        assert_eq!(
            said,
            format!(
                "UI proof of `abcdef1`: 1 of 1 checked: it works on this pull request.\n\
                 [Every frame]({checks}), [Video]({video})\n\
                 <img src=\"{frame}\" width=\"260\" alt=\"This pull request\">"
            )
        );
    }

    /// A reading of the web that made nothing never stands for the app's
    /// proof, and one this proof made before the web's reading moved on does.
    #[test]
    fn a_head_is_settled_by_its_own_proof_never_by_the_webs_switch() {
        let made = State {
            head: "abc".into(),
            reader: READER,
            ..Default::default()
        };
        assert!(made.settled_on_simulator("abc") && !made.settled_on_simulator("def"));
        for st in [
            State {
                off: true,
                ..made.clone()
            },
            State {
                limit: "the day's are used up".into(),
                ..made.clone()
            },
            State {
                recording: true,
                ..made.clone()
            },
        ] {
            assert!(!st.settled_on_simulator("abc"), "{st:?}");
        }
    }

    #[test]
    fn as_many_criteria_are_shown_as_before_the_web_showed_fewer() {
        let criteria: Vec<_> = (0..8)
            .map(|i| crate::e2e_proof::Criterion {
                text: format!("Card {i} shows"),
                ..Default::default()
            })
            .collect();
        let (w, cuts) = read(&json!({"scenarios": []}), &criteria);
        assert_eq!(w.len(), MAX_SCENARIOS);
        assert!(cuts[0].contains("2 criteria past the first 6"), "{cuts:?}");
        let p = prompt(&criteria, &[], "+ <Text>Total</Text>", &shop());
        assert!(
            p.contains("6. Card 5 shows") && !p.contains("Card 6"),
            "{p}"
        );
        assert!(p.contains("<diff>"));
    }

    #[test]
    fn the_update_is_waited_for_through_the_other_checks() {
        let c = |app: &str, status: &str| json!({"app": {"slug": app}, "status": status});
        // Right after a push there is no check yet, or only CoderHelm's.
        assert!(!checks_done(&[]));
        assert!(!checks_done(&[c("CoderHelm-beta", "completed")]));
        assert!(checks_done(&[
            c("github-actions", "completed"),
            c("CoderHelm-beta", "in_progress")
        ]));
        assert!(!checks_done(&[c("github-actions", "queued")]));
    }
}
