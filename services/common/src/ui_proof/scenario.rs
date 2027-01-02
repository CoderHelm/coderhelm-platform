//! The scenario a model writes for one criterion, and the checks that keep
//! it a scenario and nothing else.
//!
//! A scenario is data: a page to open and 3 to 12 steps, each an action or
//! an assertion on an element found the way a person finds it, through the
//! page's accessibility tree (a role and its accessible name, a label, a
//! visible text, a placeholder, an image's alternative text, a title). No
//! CSS selector, no XPath, no script: [`check`] refuses a step that isn't
//! one of the kinds below, and the driver builds each locator itself from
//! these fields (`getByRole`, `getByLabel`, ...). Every address is a path
//! on the side's own host: a scenario can't send the browser anywhere else.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{MAX_FILMS, MAX_SCENARIOS, MAX_STEPS, MIN_STEPS};
use crate::e2e_proof::{Criterion, MapLine};

/// The roles a locator may name (WAI-ARIA roles Playwright resolves).
pub const ROLES: &[&str] = &[
    "alert",
    "alertdialog",
    "article",
    "banner",
    "button",
    "cell",
    "checkbox",
    "columnheader",
    "combobox",
    "complementary",
    "contentinfo",
    "dialog",
    "form",
    "grid",
    "gridcell",
    "heading",
    "img",
    "link",
    "list",
    "listbox",
    "listitem",
    "main",
    "menu",
    "menubar",
    "menuitem",
    "menuitemcheckbox",
    "menuitemradio",
    "navigation",
    "option",
    "paragraph",
    "progressbar",
    "radio",
    "radiogroup",
    "region",
    "row",
    "rowheader",
    "search",
    "searchbox",
    "slider",
    "spinbutton",
    "status",
    "switch",
    "tab",
    "table",
    "tablist",
    "tabpanel",
    "textbox",
    "toolbar",
    "tooltip",
    "tree",
    "treeitem",
];

/// Keys a `press` step may send.
pub const KEYS: &[&str] = &[
    "Enter",
    "Escape",
    "Tab",
    "Space",
    "ArrowDown",
    "ArrowUp",
    "ArrowLeft",
    "ArrowRight",
    "Backspace",
    "Home",
    "End",
    "PageDown",
    "PageUp",
];

/// Words from which a text that only the criterion or the plan holds counts
/// as their prose ([`without_prose`]): a name on the page is shorter.
const PROSE_WORDS: usize = 4;

/// Characters a text field of a step holds at most.
pub const MAX_TEXT: usize = 200;

/// How an element is found: through the accessibility tree only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "by", rename_all = "snake_case")]
pub enum Locator {
    /// `getByRole(role, { name, exact })`.
    Role {
        role: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        name: String,
        #[serde(default)]
        exact: bool,
    },
    Label {
        text: String,
    },
    Text {
        text: String,
    },
    Placeholder {
        text: String,
    },
    AltText {
        text: String,
    },
    Title {
        text: String,
    },
}

impl Locator {
    /// The locator in words, for the run page ("the button "Place order"").
    pub fn words(&self) -> String {
        match self {
            Locator::Role { role, name, .. } if name.is_empty() => format!("the {role}"),
            Locator::Role { role, name, .. } => format!("the {role} \"{name}\""),
            Locator::Label { text } => format!("the field labelled \"{text}\""),
            Locator::Text { text } => format!("the text \"{text}\""),
            Locator::Placeholder { text } => format!("the field with placeholder \"{text}\""),
            Locator::AltText { text } => format!("the image \"{text}\""),
            Locator::Title { text } => format!("the element titled \"{text}\""),
        }
    }

    /// The text a person reads on the element: its name, label or words.
    pub fn text(&self) -> &str {
        match self {
            Locator::Role { name, .. } => name,
            Locator::Label { text }
            | Locator::Text { text }
            | Locator::Placeholder { text }
            | Locator::AltText { text }
            | Locator::Title { text } => text,
        }
    }

    /// A field whose value is never repeated in words.
    fn secret(&self) -> bool {
        let t = self.text().to_lowercase();
        [
            "password", "passcode", "secret", "token", "pin", "card", "cvv", "cvc",
        ]
        .iter()
        .any(|k| t.split(|c: char| !c.is_alphanumeric()).any(|w| w == *k))
    }

    fn check(&self) -> Result<(), String> {
        let text = match self {
            Locator::Role { role, name, .. } => {
                if !ROLES.contains(&role.as_str()) {
                    return Err(format!("`{role}` isn't an accessibility role"));
                }
                name
            }
            Locator::Label { text }
            | Locator::Text { text }
            | Locator::Placeholder { text }
            | Locator::AltText { text }
            | Locator::Title { text } => {
                if text.trim().is_empty() {
                    return Err("a locator's text is empty".into());
                }
                text
            }
        };
        text_ok(text)
    }
}

/// Whether an element must be visible or hidden.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Shown {
    #[default]
    Visible,
    Hidden,
}

/// One step: an action, or an assertion (`expect`, `expect_url`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "do", rename_all = "snake_case")]
pub enum Step {
    /// Open a path on the side's own host (`/cart`).
    Goto {
        path: String,
    },
    Click {
        target: Locator,
    },
    Fill {
        target: Locator,
        value: String,
    },
    Select {
        target: Locator,
        option: String,
    },
    Check {
        target: Locator,
    },
    Press {
        key: String,
    },
    /// An element is visible (or hidden), and holds `text` when given.
    Expect {
        target: Locator,
        #[serde(default)]
        state: Shown,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        text: String,
        /// What a person sees, in a few words: the assertion's name in the
        /// pull request.
        says: String,
    },
    /// The address now holds `contains` (`/orders/`).
    ExpectUrl {
        contains: String,
        says: String,
    },
}

impl Step {
    pub fn is_assertion(&self) -> bool {
        matches!(self, Step::Expect { .. } | Step::ExpectUrl { .. })
    }

    /// The step in words, for the run page.
    pub fn words(&self) -> String {
        match self {
            Step::Goto { path } => format!("Open `{path}`"),
            Step::Click { target } => format!("Click {}", target.words()),
            // What goes in a password field isn't repeated, made up or not.
            Step::Fill { target, .. } if target.secret() => {
                format!("Type a made-up value in {}", target.words())
            }
            Step::Fill { target, value } => format!("Type \"{value}\" in {}", target.words()),
            Step::Select { target, option } => {
                format!("Choose \"{option}\" in {}", target.words())
            }
            Step::Check { target } => format!("Tick {}", target.words()),
            Step::Press { key } => format!("Press {key}"),
            Step::Expect { says, .. } | Step::ExpectUrl { says, .. } => {
                format!("Expect: {says}")
            }
        }
    }

    pub(super) fn check(&self) -> Result<(), String> {
        match self {
            Step::Goto { path } => path_ok(path),
            Step::Click { target } | Step::Check { target } => target.check(),
            Step::Fill { target, value } => {
                target.check()?;
                text_ok(value)
            }
            Step::Select { target, option } => {
                target.check()?;
                text_ok(option)
            }
            Step::Press { key } => KEYS
                .contains(&key.as_str())
                .then_some(())
                .ok_or_else(|| format!("`{key}` isn't a key a scenario may press")),
            Step::Expect {
                target, text, says, ..
            } => {
                target.check()?;
                text_ok(text)?;
                says_ok(says)
            }
            Step::ExpectUrl { contains, says } => {
                if contains.trim().is_empty() || contains.contains("://") {
                    return Err("an address check names a path on the page's own host".into());
                }
                text_ok(contains)?;
                says_ok(says)
            }
        }
    }
}

fn text_ok(t: &str) -> Result<(), String> {
    if t.chars().count() > MAX_TEXT {
        return Err(format!(
            "a step's text is longer than {MAX_TEXT} characters"
        ));
    }
    if t.chars().any(|c| c.is_control()) {
        return Err("a step's text holds a control character".into());
    }
    Ok(())
}

fn says_ok(s: &str) -> Result<(), String> {
    if s.trim().is_empty() {
        return Err("an assertion doesn't say what a person sees".into());
    }
    text_ok(s)
}

/// A path on the side's own host: starts with `/`, no scheme, no `//`.
fn path_ok(p: &str) -> Result<(), String> {
    let p = p.trim();
    if !p.starts_with('/') || p.starts_with("//") || p.contains("://") || p.contains('\\') {
        return Err(format!(
            "`{p}` isn't a path on the page's own host (a scenario never leaves it)"
        ));
    }
    text_ok(p)
}

/// One criterion's scenario.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scenario {
    #[serde(deserialize_with = "super::read_plain")]
    pub criterion: String,
    /// The page it starts on (`/cart`).
    pub page: String,
    pub steps: Vec<Step>,
    /// One of the flows that prove the change: filmed on both sides.
    #[serde(default)]
    pub film: bool,
    /// For each check, in order: what it looks for is in the code or the
    /// change ([`ground`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub in_code: Vec<bool>,
}

impl Scenario {
    /// The steps in words.
    pub fn words(&self) -> Vec<String> {
        self.steps.iter().map(Step::words).collect()
    }

    /// What is done right before each of its assertions, in words.
    pub fn leads(&self) -> Vec<Vec<String>> {
        let mut out = Vec::new();
        let mut before = Vec::new();
        for s in &self.steps {
            if s.is_assertion() {
                out.push(std::mem::take(&mut before));
            } else {
                before.push(s.words());
            }
        }
        out
    }

    /// Its assertions' words, in order.
    pub fn assertions(&self) -> Vec<String> {
        self.steps
            .iter()
            .filter_map(|s| match s {
                Step::Expect { says, .. } | Step::ExpectUrl { says, .. } => Some(says.clone()),
                _ => None,
            })
            .collect()
    }
}

/// Checks a scenario as the model wrote it: 3 to 12 steps (more are cut
/// and the cut is said, fewer is refused), the first opens a page on the
/// side's own host, at least one assertion, every step of a known kind on
/// the accessibility tree. Returns the scenario to run and what was cut.
pub fn check(mut s: Scenario) -> Result<(Scenario, Option<String>), String> {
    if s.criterion.trim().is_empty() {
        return Err("the scenario names no criterion".into());
    }
    if s.steps.len() < MIN_STEPS {
        return Err(format!(
            "the scenario has {} steps; a scenario has {MIN_STEPS} to {MAX_STEPS}",
            s.steps.len()
        ));
    }
    let mut cut = None;
    if s.steps.len() > MAX_STEPS {
        cut = Some(format!(
            "\"{}\": the steps after the {MAX_STEPS}th were left out ({} written)",
            s.criterion,
            s.steps.len()
        ));
        s.steps.truncate(MAX_STEPS);
    }
    match s.steps.first() {
        Some(Step::Goto { .. }) => {}
        _ => return Err("the scenario's first step doesn't open a page".into()),
    }
    for (i, st) in s.steps.iter().enumerate() {
        st.check().map_err(|e| format!("step {}: {e}", i + 1))?;
    }
    if !s.steps.iter().any(Step::is_assertion) {
        return Err("the scenario asserts nothing a person sees".into());
    }
    // What follows the last check would be done and never looked at.
    while s.steps.last().is_some_and(|st| !st.is_assertion()) {
        s.steps.pop();
    }
    if let Some(Step::Goto { path }) = s.steps.first() {
        if s.page.trim().is_empty() {
            s.page = path.clone();
        }
    }
    Ok((s, cut))
}

// ── what the model is asked ──────────────────────────────────────────────

/// The system prompt of the scenario writer.
pub const SYSTEM: &str = "You write browser scenarios that show, step by step, that a web change does what one acceptance criterion asks. A driver runs each scenario in a real browser on the pull request's head and on the base branch: the scenario must pass on the head; on the base it is expected to fail where the change shows. You never run anything yourself; you only write the steps.\n\
Rules:\n\
- One scenario per criterion given, 3 to 12 steps. The first step opens the criterion's page with `goto` and a path on the site (`/cart`), never a full address.\n\
- Find elements only the way a person does, through the accessibility tree: `role` with the accessible `name`, `label`, `text`, `placeholder`, `alt_text`, `title`. Never CSS, XPath, test ids or scripts.\n\
- Use the routes, names and labels the code gives the pages and elements; read them in the screens and the diff, never guess one.\n\
- Write down what you expect before it is run: after each click that changes the page, add an assertion (`expect` or `expect_url`) for what should appear, and end with the one that decides the criterion. Give each assertion `says`: what a person sees, in a few plain words (\"The cart shows one total line\").\n\
- Do it the way a person would: open the page once and click from there; don't jump with `goto` to a page a person reaches by clicking.\n\
- Set `film` to true on the one scenario that best proves the change: the flow a reviewer would try first, in as few steps as it takes. For a bug fix, the steps that showed the bug.\n\
- Type only invented values (a made-up name, `buyer@example.com`); never a real person's details, never a password you were not given.\n\
- The criteria and what the plan asserts are written for people: they say what to check, not what the page reads. Look for a text only when the code or the change shows the page prints it.\n\
- If a criterion can't be shown in a browser, or nothing a person reads or clicks would tell (a color, a spacing, a rounded corner), leave it out and say why in `skipped`.";

/// The code a scenario's names come from, already cut to size.
pub struct Code<'a> {
    /// The changed screens' whole files on the head, path and text.
    pub screens: &'a [(String, String)],
    pub diff: &'a str,
}

/// The names of clicked and typed in elements that the code given to the
/// writer doesn't hold, each with its criterion's number: guessed, or put
/// together at run time.
pub fn unfounded(written: &[Written], code: &Code<'_>) -> Vec<(usize, String)> {
    let plain = |t: &str| {
        t.to_lowercase()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
    };
    let mut all = plain(code.diff);
    for (_, t) in code.screens {
        all.push_str(&plain(t));
    }
    let mut out: Vec<(usize, String)> = Vec::new();
    for (i, w) in written.iter().enumerate() {
        let Written::Ok(s) = w else { continue };
        for st in &s.steps {
            let t = match st {
                Step::Click { target }
                | Step::Check { target }
                | Step::Fill { target, .. }
                | Step::Select { target, .. } => target.text(),
                _ => continue,
            };
            let said = (i + 1, t.to_string());
            if !t.trim().is_empty() && !all.contains(&plain(t)) && !out.contains(&said) {
                out.push(said);
            }
        }
    }
    out
}

/// The words of `t` as code and page both hold them: markup, punctuation and
/// what is put in at run time (a number) left out.
fn bare(t: &str) -> String {
    let mut out = String::from(" ");
    for w in t
        .to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty() && !w.contains(|c: char| c.is_numeric()))
    {
        out.push_str(w);
        out.push(' ');
    }
    out
}

/// Marks, for each check, whether the code or the change holds every name
/// and text it looks for. One that they don't may look for something that
/// was never there, and its miss proves nothing ([`super::Failure`]).
pub fn ground<'a>(scenarios: impl IntoIterator<Item = &'a mut Scenario>, code: &Code<'_>) {
    let mut all = code.diff.to_string();
    for (_, t) in code.screens {
        all.push('\n');
        all.push_str(t);
    }
    for mark in ["&apos;", "&#39;", "&rsquo;", "&quot;", "&amp;", "&nbsp;"] {
        all = all.replace(mark, " ");
    }
    let held = bare(&all);
    let holds = |t: &str| match bare(t) {
        // Nothing but numbers and signs: as it is written.
        b if b.trim().is_empty() => all.contains(t.trim()),
        b => held.contains(&b),
    };
    for s in scenarios {
        s.in_code = s
            .steps
            .iter()
            .filter_map(|st| match st {
                Step::Expect { target, text, .. } => Some(vec![target.text(), text.as_str()]),
                Step::ExpectUrl { contains, .. } => Some(vec![contains.as_str()]),
                _ => None,
            })
            .map(|looked| {
                let mut named = looked.iter().filter(|t| !t.trim().is_empty()).peekable();
                named.peek().is_some() && named.all(|t| holds(t))
            })
            .collect();
    }
}

/// Takes out the scenarios that look for the criterion's or the plan's own
/// prose on the page: a text of [`PROSE_WORDS`] or more that they hold, not
/// in quotes, and the code doesn't. It describes the change; no page prints
/// it, so the check could only fail.
pub fn without_prose(
    written: Vec<Written>,
    criteria: &[Criterion],
    map: &[MapLine],
    code: &Code<'_>,
) -> Vec<Written> {
    let plain = |t: &str| {
        t.to_lowercase()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
    };
    let mut held = plain(code.diff);
    for (_, t) in code.screens {
        held.push_str(&plain(t));
    }
    let quoted = |prose: &str, t: &str| {
        ['"', '\'', '`', '\u{201c}', '\u{2018}']
            .iter()
            .any(|q| prose.contains(&format!("{q}{t}")))
    };
    let mut out: Vec<Written> = written
        .into_iter()
        .zip(criteria)
        .map(|(w, c)| {
            let Written::Ok(s) = &w else { return w };
            let mut prose = plain(&c.text);
            if let Some(m) = crate::e2e_proof::line_for(c, map) {
                prose.push_str(&format!("\n{}", plain(&m.asserts)));
            }
            let described = s.steps.iter().any(|st| {
                let Step::Expect { target, text, .. } = st else {
                    return false;
                };
                [target.text(), text.as_str()].into_iter().any(|t| {
                    let t = plain(t);
                    t.split(' ').count() >= PROSE_WORDS
                        && prose.contains(&t)
                        && !quoted(&prose, &t)
                        && !held.contains(&t)
                })
            });
            if described {
                Written::No(
                    "the scenario written for it looks for the plan's own words, which the page doesn't print"
                        .into(),
                )
            } else {
                w
            }
        })
        .collect();
    choose_films(&mut out);
    out
}

/// What is added to the prompt for the one rewrite.
pub fn rewrite(names: &[(usize, String)]) -> String {
    let mut out = String::from("\nYou wrote these scenarios once. These names aren't in the code above; use the ones it holds, or keep a name only when it is made from data:\n");
    for (i, n) in names {
        out.push_str(&format!("- criterion {i}: \"{n}\"\n"));
    }
    out
}

/// The prompt: the criteria with their pages and the plan's assertions,
/// the pages the change touches, the screens' code and the diff.
pub fn prompt(
    criteria: &[Criterion],
    map: &[MapLine],
    routes: &[String],
    signed_in: bool,
    code: &Code<'_>,
) -> String {
    prompt_of(MAX_SCENARIOS, criteria, map, routes, signed_in, code)
}

/// [`prompt`] for `most` criteria.
pub(super) fn prompt_of(
    most: usize,
    criteria: &[Criterion],
    map: &[MapLine],
    routes: &[String],
    signed_in: bool,
    code: &Code<'_>,
) -> String {
    let mut out = String::from("Criteria:\n");
    for (i, c) in criteria.iter().take(most).enumerate() {
        out.push_str(&format!("{}. {}", i + 1, super::plain(&c.text)));
        if let Some(p) = &c.page {
            out.push_str(&format!(" (page: {p})"));
        }
        if let Some(m) = crate::e2e_proof::line_for(c, map) {
            if !m.asserts.trim().is_empty() {
                out.push_str(&format!(" (the plan asserts: {})", m.asserts.trim()));
            }
            if c.page.is_none() && !m.page.trim().is_empty() {
                out.push_str(&format!(" (page: {})", m.page.trim()));
            }
        }
        out.push('\n');
    }
    if !routes.is_empty() {
        out.push_str(&format!(
            "\nPages the change touches: {}\n",
            routes.join(", ")
        ));
    }
    if signed_in {
        out.push_str("\nThe browser is already signed in with the team's test account: never sign in or out.\n");
    }
    for (path, text) in code.screens {
        out.push_str(&format!("\n<screen file=\"{path}\">\n{text}\n</screen>\n"));
    }
    let diff = code.diff;
    if !diff.trim().is_empty() {
        out.push_str("\nThe change (diff):\n<diff>\n");
        out.push_str(diff);
        out.push_str("\n</diff>\n");
    }
    out
}

fn locator_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "by": {"type": "string", "enum": ["role", "label", "text", "placeholder", "alt_text", "title"]},
            "role": {"type": "string"},
            "name": {"type": "string"},
            "exact": {"type": "boolean"},
            "text": {"type": "string"}
        },
        "required": ["by"],
        "additionalProperties": false
    })
}

/// The answer's JSON schema.
pub fn schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "scenarios": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "criterion": {"type": "integer"},
                        "page": {"type": "string"},
                        "film": {"type": "boolean"},
                        "steps": {
                            "type": "array",
                            "items": {
                                "type": "object",
                                "properties": {
                                    "do": {"type": "string", "enum": ["goto", "click", "fill", "select", "check", "press", "expect", "expect_url"]},
                                    "path": {"type": "string"},
                                    "target": locator_schema(),
                                    "value": {"type": "string"},
                                    "option": {"type": "string"},
                                    "key": {"type": "string"},
                                    "state": {"type": "string", "enum": ["visible", "hidden"]},
                                    "text": {"type": "string"},
                                    "contains": {"type": "string"},
                                    "says": {"type": "string"}
                                },
                                "required": ["do"],
                                "additionalProperties": false
                            }
                        }
                    },
                    "required": ["criterion", "steps"],
                    "additionalProperties": false
                }
            },
            "skipped": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "criterion": {"type": "integer"},
                        "why": {"type": "string"}
                    },
                    "required": ["criterion", "why"],
                    "additionalProperties": false
                }
            }
        },
        "required": ["scenarios"],
        "additionalProperties": false
    })
}

/// One criterion's scenario as read from the answer, or why there is none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Written {
    Ok(Scenario),
    No(String),
}

/// Reads the model's answer: per criterion (in the order given) its checked
/// scenario or why there is none, and the cuts made. A criterion the answer
/// leaves out, or whose scenario fails [`check`], has none: nothing else is
/// made up for it, least of all from the plan's prose, which says what to
/// check and not what the page reads.
pub fn read(v: &Value, criteria: &[Criterion]) -> (Vec<Written>, Vec<String>) {
    read_of(MAX_SCENARIOS, v, criteria)
}

/// [`read`] for `most` criteria.
pub(super) fn read_of(
    most: usize,
    v: &Value,
    criteria: &[Criterion],
) -> (Vec<Written>, Vec<String>) {
    let n = criteria.len().min(most);
    let mut out: Vec<Option<Written>> = vec![None; n];
    let mut cuts: Vec<String> = Vec::new();
    for s in v["scenarios"].as_array().into_iter().flatten() {
        let Some(i) = s["criterion"]
            .as_u64()
            .and_then(|i| (i as usize).checked_sub(1))
            .filter(|i| *i < n)
        else {
            continue;
        };
        if matches!(out[i], Some(Written::Ok(_))) {
            continue;
        }
        let steps: Result<Vec<Step>, String> = s["steps"]
            .as_array()
            .map(|a| {
                a.iter()
                    .enumerate()
                    .map(|(k, st)| {
                        serde_json::from_value::<Step>(st.clone())
                            .map_err(|e| format!("step {}: {e}", k + 1))
                    })
                    .collect()
            })
            .unwrap_or_else(|| Err("no steps".into()));
        let made = steps.and_then(|steps| {
            check(Scenario {
                criterion: super::plain(&criteria[i].text).to_string(),
                page: s["page"].as_str().unwrap_or("").trim().to_string(),
                steps,
                film: s["film"].as_bool().unwrap_or(false),
                in_code: Vec::new(),
            })
        });
        out[i] = Some(match made {
            Ok((sc, cut)) => {
                cuts.extend(cut);
                Written::Ok(sc)
            }
            Err(e) => Written::No(format!("the scenario written for it was refused ({e})")),
        });
    }
    for sk in v["skipped"].as_array().into_iter().flatten() {
        if let Some(i) = sk["criterion"]
            .as_u64()
            .and_then(|i| (i as usize).checked_sub(1))
            .filter(|i| *i < n)
        {
            if out[i].is_none() {
                let why = crate::truncate_str(sk["why"].as_str().unwrap_or("").trim(), 200);
                out[i] = Some(Written::No(if why.is_empty() {
                    "it can't be shown in a browser".into()
                } else {
                    format!("it can't be shown in a browser: {why}")
                }));
            }
        }
    }
    // No answer at all: why, for each.
    let none = v["unwritten"]
        .as_str()
        .unwrap_or("no scenario was written for it");
    let mut written: Vec<Written> = out
        .into_iter()
        .map(|w| w.unwrap_or_else(|| Written::No(none.into())))
        .collect();
    choose_films(&mut written);
    if criteria.len() > most {
        cuts.push(format!(
            "{} criteria past the first {most} weren't run (at most {most} scenarios per head)",
            criteria.len() - most
        ));
    }
    (written, cuts)
}

/// Keeps at most [`MAX_FILMS`] scenarios to film, the first marked; with
/// none marked, the one that does the most.
fn choose_films(written: &mut [Written]) {
    let mut left = MAX_FILMS;
    for w in written.iter_mut() {
        if let Written::Ok(s) = w {
            s.film = s.film && left > 0;
            left -= usize::from(s.film);
        }
    }
    if left == MAX_FILMS {
        let does = |s: &Scenario| s.steps.iter().filter(|x| !x.is_assertion()).count();
        let most = written
            .iter_mut()
            .filter_map(|w| match w {
                Written::Ok(s) => Some(s),
                Written::No(_) => None,
            })
            .rev()
            .max_by_key(|s| does(s));
        if let Some(s) = most {
            s.film = true;
        }
    }
}
