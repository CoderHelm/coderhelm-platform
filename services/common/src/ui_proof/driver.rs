//! What the sandbox driver (`services/worker/ui_proof/driver.mjs`) is given
//! and what it gives back.
//!
//! [`Config`] is `config.json`, written beside the driver: the scenarios,
//! the two sides, the masks, the OCR patterns, the budgets. Its shape is
//! the contract with the driver, kept in a golden file the driver's own
//! end-to-end test reads (`services/worker/ui_proof/fixture/config.shop.json`).
//!
//! [`read`] turns the driver's `results.json` into each criterion's legs,
//! with the media named by their paths in the media archive, which stay
//! their names in [`super::media`].

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::redact::{self, Patterns};
use super::scenario::Scenario;
use super::{media, Assertion, Budget, CriterionProof, How, Leg, Proofs, Side, BUDGET};

/// Characters of one media part the driver writes (each part is one file the
/// sandbox brings back, at most 5 MB).
pub const PART_CHARS: usize = 4_800_000;
/// How long the app started in the sandbox gets to print its address.
pub const READY_MS: u64 = 180_000;
/// How long a page of that app gets to open the first time, unrecorded: a
/// development server builds it then.
pub const WARM_MS: u64 = 90_000;

/// How the app is started in the sandbox for one side.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Local {
    /// The package's folder in the repository ("" for its root).
    pub dir: String,
    /// Its serve script (`dev`).
    pub script: String,
    /// `npm`, `pnpm`, `yarn` or `bun`.
    pub manager: String,
    /// Which source archive: `head` or `base`.
    pub source: String,
}

/// One side as the driver gets it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriverSide {
    /// `head` or `base`.
    pub name: String,
    /// Its address; "" when the app is started in the sandbox or the side
    /// can't be reached.
    pub url: String,
    pub how: How,
    /// The preview's access secret goes to this side's host.
    pub access: bool,
    /// Why the earlier ways weren't used, or why it can't be reached.
    pub why: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local: Option<Local>,
}

/// The page opened and filmed when a person asked for a video and no
/// criterion could be checked.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Look {
    pub page: String,
}

/// `config.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Config {
    pub scenarios: Vec<Scenario>,
    /// Each scenario's steps in words: the video's captions.
    pub words: Vec<Vec<String>>,
    pub sides: Vec<DriverSide>,
    pub masks: Vec<String>,
    pub patterns: Patterns,
    pub budget: Budget,
    pub trace_max: u64,
    pub desktop: [u32; 2],
    pub phone: [u32; 2],
    /// How the preview is protected (`crate::preview_access::Kind`).
    pub access_kind: String,
    /// The saved sign-in, run before anything is filmed; its account comes
    /// in the one-time secret.
    pub sign_in: Option<crate::preview_access::SignIn>,
    pub ready_ms: u64,
    pub warm_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub look: Option<Look>,
    /// What this proof's media names start with ([`media::take`]).
    pub take: String,
    pub part_chars: usize,
    /// The base branch, for the driver's own lines ("on `main`").
    pub base_ref: String,
}

impl Config {
    /// The config for `scenarios` on `sides`, masking `hidden` fields.
    pub fn new(
        scenarios: Vec<Scenario>,
        sides: Vec<DriverSide>,
        hidden: &[String],
        access: crate::preview_access::Kind,
    ) -> Config {
        Config {
            words: scenarios.iter().map(Scenario::words).collect(),
            scenarios,
            sides,
            masks: redact::mask_selectors(hidden),
            patterns: redact::patterns(),
            budget: BUDGET,
            trace_max: super::TRACE_MAX_BYTES,
            desktop: [crate::preview::DESKTOP.0, crate::preview::DESKTOP.1],
            phone: [crate::preview::PHONE.0, crate::preview::PHONE.1],
            access_kind: access.as_str().to_string(),
            sign_in: None,
            ready_ms: READY_MS,
            warm_ms: WARM_MS,
            look: None,
            take: media::take(1),
            part_chars: PART_CHARS,
            base_ref: String::new(),
        }
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string_pretty(self).unwrap_or_default()
    }
}

/// The one-time secret handed to the driver: the preview's access, the
/// values the OCR looks for, the source archives' addresses, and the test
/// account a saved sign-in uses.
pub fn secret_bundle(
    access: &str,
    held: &[String],
    sources: &[(&str, String)],
    account: Option<&crate::preview_access::Account>,
) -> String {
    let src: serde_json::Map<String, Value> = sources
        .iter()
        .map(|(k, v)| (k.to_string(), Value::String(v.clone())))
        .collect();
    serde_json::json!({"access": access, "held": held, "sources": src, "account": account})
        .to_string()
}

/// What `results.json` gives back.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Results {
    /// Each scenario's head and base, in the config's order.
    pub legs: Vec<(Leg, Leg)>,
    /// The look at the page, when one was made ([`Look`]).
    pub look: Option<CriterionProof>,
    pub head: Side,
    pub base: Side,
    pub cut: Vec<String>,
    pub dropped: Vec<String>,
    pub secs: f32,
    /// The simulator session's page, on Expo's own host.
    pub session: String,
    /// The driver stopped as a whole (one line).
    pub error: String,
}

fn strings(v: &Value) -> Vec<String> {
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(|x| x.as_str())
        .map(|s| crate::truncate_str(s, 300).to_string())
        .collect()
}

fn leg_of(v: &Value) -> Leg {
    if v.is_null() {
        return Leg {
            why: "it wasn't run".into(),
            ..Default::default()
        };
    }
    let s = |k: &str| v[k].as_str().unwrap_or("").to_string();
    let mut leg = Leg {
        ran: v["ran"].as_bool().unwrap_or(false),
        skipped: v["skipped"].as_bool().unwrap_or(false),
        opened: v["opened"].as_bool().unwrap_or(false),
        unreached: strings(&v["unreached"]),
        waiting: strings(&v["waiting"]),
        broke: serde_json::from_value(v["broke"].clone()).unwrap_or_default(),
        why: crate::truncate_str(&s("why"), 300).to_string(),
        assertions: v["assertions"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|a| {
                let t = |k: &str| a[k].as_str().unwrap_or("").to_string();
                Assertion {
                    says: t("says"),
                    passed: a["passed"].as_bool(),
                    error: crate::truncate_str(&t("error"), 300).to_string(),
                    desktop: t("desktop"),
                    desktop_full: t("desktop_full"),
                    phone: t("phone"),
                    phone_full: t("phone_full"),
                    phone_passed: a["phone_passed"].as_bool(),
                    held: serde_json::from_value(a["held"].clone()).unwrap_or_default(),
                    dropped: t("dropped"),
                    film_from: a["film_from"].as_f64().unwrap_or(0.0) as f32,
                    film_at: a["film_at"].as_f64().unwrap_or(0.0) as f32,
                    does: Vec::new(),
                }
            })
            .collect(),
        video: s("video"),
        film_secs: v["film_secs"].as_f64().unwrap_or(0.0) as f32,
        no_video: crate::truncate_str(&s("no_video"), 300).to_string(),
        gif: s("gif"),
        trace: s("trace"),
        console_errors: strings(&v["console_errors"]),
        failed_requests: strings(&v["failed_requests"]),
        secs: v["secs"].as_f64().unwrap_or(0.0) as f32,
    };
    super::verdict::only_proven(&mut leg);
    leg
}

fn side_of(v: &Value, given: &DriverSide) -> Side {
    let how = serde_json::from_value::<How>(v["how"].clone()).unwrap_or(given.how);
    Side {
        how,
        host: if how == How::LocalApp {
            String::new()
        } else {
            super::host_of(&given.url).unwrap_or_default()
        },
        why: v["why"].as_str().unwrap_or(&given.why).to_string(),
        local: v["local"].as_str().unwrap_or("").to_string(),
        ci: String::new(),
    }
}

/// Reads `results.json` against the config it was run with.
pub fn read(results: &Value, cfg: &Config) -> Results {
    let mut r = Results {
        error: results["error"].as_str().unwrap_or("").to_string(),
        cut: strings(&results["cut"]),
        dropped: strings(&results["dropped"]),
        secs: results["secs"].as_f64().unwrap_or(0.0) as f32,
        session: results["session"]
            .as_str()
            .filter(|u| u.starts_with("https://expo.dev/") && !u.contains(char::is_whitespace))
            .unwrap_or("")
            .to_string(),
        ..Default::default()
    };
    for s in &cfg.sides {
        let side = side_of(&results["sides"][&s.name], s);
        if s.name == "head" {
            r.head = side;
        } else {
            r.base = side;
        }
    }
    let look = &results["look"];
    if let Some(l) = cfg.look.as_ref().filter(|_| look.is_object()) {
        r.look = Some(CriterionProof {
            page: l.page.clone(),
            head: leg_of(&look["sides"]["head"]),
            base: leg_of(&look["sides"]["base"]),
            ..Default::default()
        });
    }
    let got: Vec<&Value> = results["scenarios"]
        .as_array()
        .into_iter()
        .flatten()
        .collect();
    for (i, _) in cfg.scenarios.iter().enumerate() {
        let sc = got.get(i).copied().unwrap_or(&Value::Null);
        let why = if r.error.is_empty() {
            "the driver gave no result for it".to_string()
        } else {
            format!("the driver stopped: {}", r.error)
        };
        let leg = |name: &str| {
            let v = &sc["sides"][name];
            if v.is_null() {
                Leg {
                    why: why.clone(),
                    ..Default::default()
                }
            } else {
                leg_of(v)
            }
        };
        r.legs.push((leg("head"), leg("base")));
    }
    r
}

/// A leg with each check told what is done right before it.
fn told(leg: &Leg, s: &Scenario) -> Leg {
    let mut leg = leg.clone();
    for (a, does) in leg.assertions.iter_mut().zip(s.leads()) {
        a.does = does;
    }
    leg
}

/// The criteria's proofs from the scenarios and what the driver gave back;
/// `none` holds the criteria with no scenario and why.
pub fn proofs(scenarios: &[Scenario], r: &Results, none: &[(String, String, String)]) -> Proofs {
    let mut out: Vec<CriterionProof> = scenarios
        .iter()
        .zip(r.legs.iter())
        .map(|(s, (head, base))| CriterionProof {
            criterion: s.criterion.clone(),
            page: s.page.clone(),
            steps: s.words(),
            head: told(head, s),
            base: told(base, s),
            why: String::new(),
        })
        .collect();
    for (criterion, page, why) in none {
        out.push(CriterionProof {
            criterion: super::plain(criterion).to_string(),
            page: page.clone(),
            why: why.clone(),
            ..Default::default()
        });
    }
    Proofs(out)
}

/// Every media path the legs name, in order, once.
pub(super) fn media_paths<'a>(
    criteria: impl IntoIterator<Item = &'a CriterionProof>,
) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut add = |p: &str| {
        if !p.is_empty() && !out.iter().any(|x| x == p) {
            out.push(p.to_string());
        }
    };
    for c in criteria {
        for leg in [&c.head, &c.base] {
            for a in &leg.assertions {
                add(&a.desktop);
                add(&a.desktop_full);
                add(&a.phone);
                add(&a.phone_full);
            }
            add(&leg.video);
            add(&leg.gif);
            add(&leg.trace);
        }
    }
    out
}

/// Clears each medium that wasn't kept, or whose name isn't one.
pub(super) fn only_kept<'a>(
    criteria: impl IntoIterator<Item = &'a mut CriterionProof>,
    kept: &dyn Fn(&str) -> bool,
) {
    let see = |p: &mut String| {
        if !p.is_empty() && !(media::name_ok(p) && kept(p)) {
            p.clear();
        }
    };
    for c in criteria {
        for leg in [&mut c.head, &mut c.base] {
            for a in &mut leg.assertions {
                see(&mut a.desktop);
                see(&mut a.desktop_full);
                see(&mut a.phone);
                see(&mut a.phone_full);
            }
            see(&mut leg.trace);
            let filmed = !leg.video.is_empty();
            see(&mut leg.video);
            if filmed && leg.video.is_empty() {
                leg.no_video = "its file couldn't be kept".into();
            }
            see(&mut leg.gif);
            if leg.video.is_empty() {
                leg.film_secs = 0.0;
                for a in &mut leg.assertions {
                    a.film_from = 0.0;
                    a.film_at = 0.0;
                }
            }
        }
    }
}

/// Replaces each media path of a simulator's proof with its address on the
/// repository (`url_of`); a path with no address (not kept) is cleared.
pub(super) fn link(criteria: &mut [CriterionProof], url_of: &dyn Fn(&str) -> Option<String>) {
    let swap = |p: &mut String| {
        if !p.is_empty() {
            *p = url_of(p).unwrap_or_default();
        }
    };
    for c in criteria {
        for leg in [&mut c.head, &mut c.base] {
            for a in &mut leg.assertions {
                swap(&mut a.desktop);
                swap(&mut a.desktop_full);
                swap(&mut a.phone);
                swap(&mut a.phone_full);
            }
            swap(&mut leg.video);
            swap(&mut leg.gif);
            swap(&mut leg.trace);
        }
    }
}
