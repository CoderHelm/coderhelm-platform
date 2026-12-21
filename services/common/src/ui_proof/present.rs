//! How the UI proof reads on the pull request: the "UI proof" block of the
//! description, the "CoderHelm UI proof" check, and the items the coder
//! gets back.
//!
//! - The block is rebuilt from the run's [`State`] on every push: a line on
//!   what ran where, then per criterion its verdict, the base's and the
//!   head's decisive frames, cut to what the assertion is about so they read
//!   on a phone too (images on CoderHelm's private screenshots ref, shown
//!   only to people who can read the repository, the whole page one click
//!   away), and one GIF of the decisive moment, cut the same way; the video,
//!   the trace and every frame are on the run page.
//! - The check is neutral unless the repository requires the proof, then
//!   green only when every criterion passes on the head. Its text always
//!   says what wasn't verified and why ([`State::unverified`]); "nothing"
//!   only when everything was.

use serde_json::{json, Value};

use super::{CriterionProof, State, Verdict, CHECK_NAME, HEADING};

fn short(sha: &str) -> &str {
    &sha[..sha.len().min(7)]
}

/// Only an https address is linked or shown.
fn https(u: &str) -> Option<&str> {
    u.starts_with("https://").then_some(u)
}

fn img(src: &str, alt: &str, width: u32) -> String {
    match https(src) {
        Some(s) => format!(
            "<img src=\"{s}\" width=\"{width}\" alt=\"{}\">",
            alt.replace('"', "'").replace(['<', '>'], "")
        ),
        None => String::new(),
    }
}

/// The verdict in a few words, from the change's side.
pub fn verdict_words(v: &Verdict, base_ref: &str) -> String {
    let base = if base_ref.is_empty() {
        "the base".to_string()
    } else {
        format!("`{base_ref}`")
    };
    match v {
        Verdict::Shown => format!("Shown: fails on {base}, passes on this pull request."),
        Verdict::AlreadyTrue => {
            format!("Passes on this pull request and on {base} too: true before the change.")
        }
        Verdict::HeadOnly(_) => "Passes on this pull request; the base wasn't checked.".into(),
        Verdict::Fails(w) => format!("Fails on this pull request: {w}. CoderHelm is fixing it."),
        Verdict::Unverified(w) => format!("Not verified: {w}."),
    }
}

/// How many criteria pass on the head, in a phrase.
pub fn tally(st: &State) -> String {
    let v = st.verdicts();
    let n = v.len();
    let shown = v.iter().filter(|(_, v)| *v == Verdict::Shown).count();
    let passes = v.iter().filter(|(_, v)| v.passes()).count();
    let fails = v
        .iter()
        .filter(|(_, v)| matches!(v, Verdict::Fails(_)))
        .count();
    let open = n - passes - fails;
    let mut parts = vec![format!("{passes} of {n} criteria pass on the head")];
    if shown > 0 {
        parts.push(format!("{shown} shown failing on the base"));
    }
    if fails > 0 {
        parts.push(format!("{fails} failing"));
    }
    if open > 0 {
        parts.push(format!("{open} not verified"));
    }
    parts.join(", ")
}

fn sides_line(st: &State) -> String {
    let head = st.head_side.label();
    let base = if st.base_side.how.browsed() {
        format!(
            "`{}` on {}",
            if st.base_ref.is_empty() {
                "the base"
            } else {
                &st.base_ref
            },
            st.base_side.label()
        )
    } else {
        "no base".to_string()
    };
    format!("On `{}`: the head on {head}, {base}.", short(&st.head))
}

/// The decisive assertion of a leg: its first failure, else its last.
fn decisive(leg: &super::Leg) -> Option<&super::Assertion> {
    leg.failed().or_else(|| leg.assertions.last())
}

/// One side's decisive frame, cut to what the assertion is about and shown
/// at its own size (readable on a phone too: GitHub scales an image down to
/// the column, never up), with the whole page one click away.
fn side_frame(title: &str, leg: &super::Leg, criterion: &str) -> String {
    let a = decisive(leg);
    // An app's frame is the device's own (`phone`, no desktop frame): shown
    // at a phone's width so a tall screen stays readable beside the text.
    let device = a.is_some_and(|a| a.desktop.is_empty() && !a.phone.is_empty());
    let frame = a
        .map(|a| {
            if device {
                a.phone.as_str()
            } else {
                a.desktop.as_str()
            }
        })
        .unwrap_or("");
    let full = a.map(|a| a.desktop_full.as_str()).unwrap_or("");
    let mut out = format!("**{title}**");
    if let Some(u) = https(full) {
        out.push_str(&format!(" \u{b7} [whole page]({u})"));
    }
    match https(frame) {
        Some(src) => out.push_str(&format!(
            "\n\n<img src=\"{src}\"{} alt=\"{}\">",
            if device { " width=\"300\"" } else { "" },
            format!("{title}: {criterion}")
                .replace('"', "'")
                .replace(['<', '>', '`'], "")
        )),
        None if !leg.ran => out.push_str(&format!(
            ": not run{}",
            if leg.why.is_empty() {
                String::new()
            } else {
                format!(" ({})", crate::pr_body::one_line(&leg.why))
            }
        )),
        None => out.push_str(": no frame was kept"),
    }
    out
}

fn criterion_block(i: usize, c: &CriterionProof, st: &State) -> String {
    let v = c.verdict();
    let mut out = format!(
        "**{}. {}** {}",
        i + 1,
        c.criterion.trim().trim_end_matches('.'),
        verdict_words(&v, &st.base_ref)
    );
    if c.head.ran || c.base.ran {
        let base = format!(
            "Before \u{b7} `{}` on {}",
            if st.base_ref.is_empty() {
                "base"
            } else {
                &st.base_ref
            },
            st.base_side.label()
        );
        let head = format!("After \u{b7} this pull request on {}", st.head_side.label());
        out.push_str("\n\n");
        out.push_str(&side_frame(&base, &c.base, &c.criterion));
        out.push_str("\n\n");
        out.push_str(&side_frame(&head, &c.head, &c.criterion));
    }
    let gif = img(
        &c.head.gif,
        &format!("The decisive moment: {}", c.criterion),
        super::GIF_WIDTH,
    );
    if !gif.is_empty() {
        out.push_str(&format!("\n\n**The decisive moment on the head**\n\n{gif}"));
    }
    out
}

/// The "UI proof" block of the description, `None` when the change
/// touches no screen. `run_url`: the run page, where the video, trace and
/// every frame are.
pub fn block(st: &State, run_url: &str) -> Option<String> {
    if !st.screen || st.head.is_empty() {
        return None;
    }
    let mut out = format!("{HEADING}\n\n{}", sides_line(st));
    if !st.criteria.is_empty() {
        out.push_str(&format!(" {}.", upper_first(&tally(st))));
    }
    if let Some(u) = https(run_url) {
        out.push_str(&format!(
            " The videos, traces and every frame {} are on the [run page]({u}).",
            if st.head_side.how.native() {
                "at the device's own size"
            } else {
                "at desktop and phone width"
            }
        ));
    }
    for (i, c) in st.criteria.iter().enumerate() {
        out.push_str("\n\n");
        out.push_str(&criterion_block(i, c, st));
    }
    let open = st.unverified();
    if !open.is_empty() {
        out.push_str("\n\n**Not verified:**");
        for (what, why) in open.iter().take(8) {
            out.push_str(&format!(
                "\n- {}: {}",
                crate::pr_body::one_line(what),
                crate::pr_body::one_line(why)
            ));
        }
        if open.len() > 8 {
            out.push_str(&format!("\n- {} more on the run page", open.len() - 8));
        }
    }
    Some(out)
}

fn upper_first(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
        None => String::new(),
    }
}

/// The check's conclusion: neutral unless the repository requires the
/// proof; then success only when there are criteria and every one passes
/// on the head.
pub fn conclusion(st: &State) -> &'static str {
    if !st.required {
        return "neutral";
    }
    if !st.screen {
        return "success";
    }
    let v = st.verdicts();
    if !v.is_empty() && v.iter().all(|(_, v)| v.passes()) {
        "success"
    } else {
        "failure"
    }
}

/// The check's title, one line.
pub fn title(st: &State) -> String {
    if !st.screen {
        return "No screen changed".into();
    }
    if st.criteria.is_empty() {
        return "Nothing verified in a browser".into();
    }
    upper_first(&tally(st))
}

/// The check's summary: each criterion's verdict, then what wasn't
/// verified and why, always.
pub fn summary(st: &State, run_url: &str) -> String {
    let mut out = String::new();
    if !st.screen {
        out.push_str(&format!(
            "{}; nothing to show in a browser on `{}`.\n\n",
            upper_first(st.why.trim_end_matches('.')),
            short(&st.head)
        ));
    } else {
        out.push_str(&sides_line(st));
        out.push_str("\n\n");
        for (i, c) in st.criteria.iter().enumerate() {
            out.push_str(&format!(
                "{}. {}. {}\n",
                i + 1,
                c.criterion.trim().trim_end_matches('.'),
                verdict_words(&c.verdict(), &st.base_ref)
            ));
        }
    }
    let open = st.unverified();
    out.push_str("\n**Not verified:**");
    if open.is_empty() {
        if st.screen {
            out.push_str(" nothing; every criterion ran on both sides with every frame kept.");
        } else {
            out.push_str(" nothing needed it.");
        }
    } else {
        for (what, why) in &open {
            out.push_str(&format!("\n- {what}: {why}"));
        }
    }
    if !st.required {
        out.push_str("\n\nThis check is neutral: it turns red only for a repository that turns on **UI proof required** (Settings, Repositories, Preview access).");
    }
    if let Some(u) = https(run_url) {
        out.push_str(&format!(
            "\n\nVideos, traces and every frame: [the run page]({u})."
        ));
    }
    crate::truncate_str(&out, 60_000).to_string()
}

/// The check run's body (create or update) for `head`.
pub fn check_body(st: &State, run_url: &str) -> Value {
    let mut b = json!({
        "name": CHECK_NAME,
        "head_sha": st.head,
        "status": "completed",
        "conclusion": conclusion(st),
        "output": {
            "title": title(st),
            "summary": summary(st, run_url),
        },
    });
    if let Some(u) = https(run_url) {
        b["details_url"] = json!(u);
    }
    b
}

/// What goes back to the coder: each criterion failing on the head, with
/// the assertion, its error and the head's frames, so its next round sees
/// what the browser saw.
pub fn coder_items(st: &State) -> Vec<String> {
    st.criteria
        .iter()
        .filter_map(|c| match c.verdict() {
            Verdict::Fails(w) => {
                let mut line = format!(
                    "UI proof on {}: \"{}\" {w}",
                    st.head_side.label(),
                    c.criterion.trim().trim_end_matches('.')
                );
                let frames: Vec<String> = [c.head.decisive("desktop"), c.head.decisive("phone")]
                    .into_iter()
                    .filter_map(https)
                    .map(str::to_string)
                    .collect();
                if !frames.is_empty() {
                    line.push_str(&format!("; the head's frames: {}", frames.join(" , ")));
                }
                if let Some(e) = c.head.console_errors.first() {
                    line.push_str(&format!(
                        "; the console said: {}",
                        crate::truncate_str(e, 160)
                    ));
                }
                if !c.steps.is_empty() {
                    line.push_str(&format!("; the scenario: {}", c.steps.join(" / ")));
                }
                Some(line)
            }
            _ => None,
        })
        .collect()
}
