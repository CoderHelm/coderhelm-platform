//! How the UI proof reads on the pull request: the "UI proof" block of the
//! description, the "CoderHelm UI proof" check, and the items the coder
//! gets back.
//!
//! - The block is rebuilt from the run's [`State`] on every push: a line on
//!   what ran where, the link to the video when there is one, then what was
//!   checked, each with its result. No picture or video a browser took is
//!   ever put on GitHub: whoever can read a repository isn't always allowed to
//!   see the run, and a file GitHub was given can't be taken back for sure.
//!   They are on the run page. A simulator's frames ([`super::expo`]) are
//!   kept on the repository and shown here, before and after the change.
//! - The check is neutral unless the repository requires the proof, then
//!   green only when every criterion passes on the head, or the change
//!   touches no screen. Until then it holds: no wait, no limit and no ask
//!   lets a merge through, and it always says why it holds and how to go on
//!   ([`on_head`]). Its text also says what wasn't verified and why
//!   ([`State::unverified`]); "nothing" only when everything was.

use serde_json::{json, Value};

use super::decision::{self, Decision, Merge, Setting};
use super::{listed, CriterionProof, State, Verdict, Wait, CHECK_NAME, HEADING};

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

/// Frames a comment shows, at most: the check has the rest.
const COMMENT_FRAMES: usize = 3;

/// The pull request's own decisive frames on one line, for a comment.
pub fn comment_frames(st: &State) -> String {
    st.criteria
        .0
        .iter()
        .map(|c| img(c.head.decisive("desktop"), "This pull request", 260))
        .filter(|i| !i.is_empty())
        .take(COMMENT_FRAMES)
        .collect::<Vec<_>>()
        .join(" ")
}

/// The verdict in a few words, from the change's side.
pub fn verdict_words(v: &Verdict, st: &State) -> String {
    let base = base_words(&st.base_ref);
    let off = decision::setting(st) == Setting::Off;
    match v {
        Verdict::Shown => format!("Works now: broken on {base}, works on this pull request."),
        Verdict::AlreadyTrue => {
            format!("Works on this pull request, and already worked on {base}.")
        }
        Verdict::Works => "Works on this pull request.".to_string(),
        Verdict::HeadOnly(_) => format!("Works on this pull request; {base} couldn't be checked."),
        Verdict::Fails(w) if off => {
            format!("Didn't work on this pull request: {}.", w.words())
        }
        Verdict::Fails(w) => {
            format!(
                "Still broken on this pull request: {}. CoderHelm is fixing it.",
                w.words()
            )
        }
        Verdict::Unverified(w) => format!("Couldn't check: {w}."),
    }
}

/// The base branch in a person's words: its name, else "the base branch".
pub fn base_words(base_ref: &str) -> String {
    if base_ref.is_empty() {
        "the base branch".to_string()
    } else {
        format!("`{base_ref}`")
    }
}

/// The subject and verb agreement for `k` of `of` criteria: "it", "both",
/// "all 3", or the count; plural or not.
fn subject(k: usize, of: usize) -> (String, bool) {
    let s = if k == of {
        match k {
            1 => "it".to_string(),
            2 => "both".to_string(),
            _ => format!("all {k}"),
        }
    } else {
        k.to_string()
    };
    (s, k != 1)
}

/// What the proof came to, in plain words: "2 of 3 checked: both work on
/// this pull request and were broken on `main`. 1 couldn't be checked."
pub fn tally(st: &State) -> String {
    if let Some(l) = st.looked() {
        return format!("A look at `{}`: nothing could be checked.", l.page);
    }
    let v = st.verdicts();
    let n = v.len();
    let count = |f: &dyn Fn(&Verdict) -> bool| v.iter().filter(|(_, x)| f(x)).count();
    let shown = count(&|x| *x == Verdict::Shown);
    let before = count(&|x| *x == Verdict::AlreadyTrue);
    let works = count(&|x| *x == Verdict::Works);
    let only = count(&|x| matches!(x, Verdict::HeadOnly(_)));
    let fails = count(&|x| matches!(x, Verdict::Fails(_)));
    let open = count(&|x| matches!(x, Verdict::Unverified(_)));
    let checked = n - open;
    let base = base_words(&st.base_ref);
    let mut out = String::new();
    if checked == 0 {
        return if n == 1 {
            "It couldn't be checked.".to_string()
        } else {
            format!("None of the {n} could be checked.")
        };
    }
    let mut parts: Vec<String> = Vec::new();
    let mut part = |k: usize, f: &dyn Fn(&str, bool) -> String| {
        if k > 0 {
            let (sub, plural) = subject(k, checked);
            parts.push(f(&sub, plural));
        }
    };
    part(shown, &|s, p| {
        format!(
            "{s} {} on this pull request and {} broken on {base}",
            if p { "work" } else { "works" },
            if p { "were" } else { "was" }
        )
    });
    part(before, &|s, p| {
        format!(
            "{s} {} on this pull request and already worked on {base}",
            if p { "work" } else { "works" }
        )
    });
    part(works, &|s, p| {
        format!(
            "{s} {} on this pull request",
            if p { "work" } else { "works" }
        )
    });
    part(only, &|s, p| {
        format!(
            "{s} {} on this pull request, with {base} not checked",
            if p { "work" } else { "works" }
        )
    });
    part(fails, &|s, p| {
        format!(
            "{s} {}",
            match (decision::setting(st) == Setting::Off, p) {
                (true, _) => "didn't work on this pull request",
                (_, true) => "are still broken on this pull request",
                _ => "is still broken on this pull request",
            }
        )
    });
    out.push_str(&format!("{checked} of {n} checked: {}.", parts.join("; ")));
    if open > 0 {
        out.push_str(&format!(" {open} couldn't be checked."));
    }
    out
}

fn sides_line(st: &State) -> String {
    let head = st.head_side.label();
    // Nothing was checked in a look: it was opened.
    let done = if st.looked().is_some() {
        "Opened"
    } else {
        "Checked"
    };
    if st.after_only() {
        return format!(
            "{done} on `{}`: this pull request on {head}.",
            short(&st.head)
        );
    }
    let base = if st.base_side.how.browsed() {
        format!(
            "`{}` on {}",
            if st.base_ref.is_empty() {
                "the base branch"
            } else {
                &st.base_ref
            },
            st.base_side.label()
        )
    } else {
        "the base branch not reached".to_string()
    };
    format!(
        "{done} on `{}`{}: this pull request on {head}, {base}.",
        short(st.media_head()),
        if st.media_head() == st.head {
            String::new()
        } else {
            format!(" (the screens are the same on `{}`)", short(&st.head))
        }
    )
}

/// A length as a person says it: "14 seconds", "1 minute 5 seconds".
fn length(secs: f32) -> String {
    let s = (secs.round() as u64).max(1);
    let n = |k: u64, w: &str| format!("{k} {w}{}", if k == 1 { "" } else { "s" });
    match (s / 60, s % 60) {
        (0, s) => n(s, "second"),
        (m, 0) => n(m, "minute"),
        (m, s) => format!("{} {}", n(m, "minute"), n(s, "second")),
    }
}

/// The link to the videos on the run page, one line; "" when none was kept.
fn film_line(st: &State, run_url: &str) -> String {
    let films = match st.looked() {
        Some(l) => vec![(l, l.head.film_secs, l.base.film_secs)],
        None => st.films(),
    };
    let (Some((c, head, base)), Some(url)) = (films.first(), https(run_url)) else {
        return String::new();
    };
    let what = match (films.len(), *head > 0.0, *base > 0.0) {
        (1, true, true) => format!(
            "Watch it before and after the change ({} and {})",
            length(*base),
            length(*head)
        ),
        (1, true, false) => format!("Watch it on this pull request ({})", length(*head)),
        (1, false, _) => format!("Watch it before the change ({})", length(*base)),
        _ => format!("Watch the {} videos", films.len()),
    };
    // One side alone says why the other has none.
    let missing = match (*head > 0.0, *base > 0.0) {
        (true, false) => ("before the change", &c.base.no_video),
        (false, true) => ("of this pull request", &c.head.no_video),
        _ => ("", &c.head.no_video),
    };
    let missing = match missing {
        (side, why) if films.len() == 1 && !side.is_empty() && !why.is_empty() => format!(
            " There is no video {side}: {}.",
            crate::pr_body::one_line(why).trim_end_matches('.')
        ),
        _ => String::new(),
    };
    format!("**[{what}]({url}#ui-proof)**. It opens in CoderHelm, for people who can see this run.{missing}")
}

/// What a look at the page is, in the block and the check: never a word on
/// whether the change works.
fn look_line(l: &CriterionProof) -> String {
    format!(
        "CoderHelm opened `{}` and scrolled to what changed. Nothing could be checked, so this is only a look at the page: it doesn't say whether the change works.",
        l.page
    )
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
    let frame = a.map(|a| a.desktop.as_str()).unwrap_or("");
    let full = a.map(|a| a.desktop_full.as_str()).unwrap_or("");
    let mut out = format!("**{title}**");
    if let Some(u) = https(full) {
        out.push_str(&format!(" \u{b7} [whole page]({u})"));
    }
    match https(frame) {
        Some(src) => out.push_str(&format!(
            "\n\n<img src=\"{src}\" alt=\"{}\">",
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
        None => match a.map(|a| a.dropped.trim()).filter(|d| !d.is_empty()) {
            Some(d) => out.push_str(&format!(": hidden, {}", d.trim_end_matches('.'))),
            None => out.push_str(": no picture was taken"),
        },
    }
    out
}

/// A criterion as the block shows it, by what the state holds: a
/// simulator's proof with its frames, which are on GitHub; a browser's with
/// each check's result, and its pictures only on the run page.
fn criterion_block(i: usize, c: &CriterionProof, st: &State) -> String {
    if st.on_simulator() {
        criterion_frames(i, c, st)
    } else {
        criterion_checks(i, c, st)
    }
}

/// A criterion with its decisive frame before and after the change.
fn criterion_frames(i: usize, c: &CriterionProof, st: &State) -> String {
    let mut out = format!(
        "\n**{}. {}** {}",
        i + 1,
        c.criterion.trim().trim_end_matches('.'),
        verdict_words(&c.verdict(), st)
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
        if !c.base.skipped {
            out.push_str("\n\n");
            out.push_str(&side_frame(&base, &c.base, &c.criterion));
        }
        out.push_str("\n\n");
        out.push_str(&side_frame(&head, &c.head, &c.criterion));
    }
    let gif = img(
        &c.head.gif,
        &format!("The deciding moment: {}", c.criterion),
        super::GIF_WIDTH,
    );
    if !gif.is_empty() {
        out.push_str(&format!(
            "\n\n**The deciding moment on this pull request**\n\n{gif}"
        ));
    }
    out
}

/// A criterion with what was checked on the pull request, each marked
/// passed, failed or couldn't check.
fn criterion_checks(i: usize, c: &CriterionProof, st: &State) -> String {
    let mut out = format!(
        "{}. **{}.** {}",
        i + 1,
        c.criterion.trim().trim_end_matches('.'),
        verdict_words(&c.verdict(), st)
    );
    if c.head.ran {
        for a in &c.head.assertions {
            out.push_str(&format!(
                "\n   - {}: {}",
                result_words(a.passed),
                crate::pr_body::one_line(&a.says)
            ));
        }
    }
    out
}

/// A check's result as it reads everywhere.
pub fn result_words(passed: Option<bool>) -> &'static str {
    match passed {
        Some(true) => "Passed",
        Some(false) => "Failed",
        None => "Couldn't check",
    }
}

/// The "UI proof" block of the description, `None` when the change
/// touches no screen, or while it is being recorded. `run_url`: the run
/// page, where the video, trace and every frame are.
pub fn block(st: &State, run_url: &str) -> Option<String> {
    if !st.screen || st.off || st.recording || st.head.is_empty() {
        return None;
    }
    if !st.limit.is_empty() {
        return Some(format!("{HEADING}\n\nNothing was made: {}.", st.limit));
    }
    let mut out = format!("{HEADING}\n\n{}", sides_line(st));
    if let Some(l) = st.looked() {
        out.push_str(&format!("\n\n{}", look_line(l)));
    } else if !st.criteria.is_empty() {
        out.push_str(&format!(" {}", tally(st)));
    }
    let film = film_line(st, run_url);
    if !film.is_empty() {
        out.push_str(&format!("\n\n{film}"));
    } else if let Some(u) = https(run_url) {
        out.push_str(&format!(
            " The pictures are on the [run page]({u}#ui-proof)."
        ));
    }
    // Under a look, what couldn't be checked is the list below alone.
    let listed = if st.looked().is_some() {
        &[]
    } else {
        st.criteria.0.as_slice()
    };
    if !listed.is_empty() && !st.on_simulator() {
        out.push('\n');
    }
    for (i, c) in listed.iter().enumerate() {
        out.push_str(&format!("\n{}", criterion_block(i, c, st)));
    }
    let open = st.unverified();
    if !open.is_empty() {
        out.push_str("\n\n**Couldn't check:**");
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
/// on the head, or the change touches no screen. Waiting, stopped by a
/// limit or not run, it holds the merge.
pub fn conclusion(st: &State) -> &'static str {
    match Decision::of(st).merge() {
        Merge::Free => "neutral",
        Merge::Passes => "success",
        Merge::Holds => "failure",
    }
}

/// The check's title, one line.
pub fn title(st: &State) -> String {
    if st.off {
        return "UI proof is off for this repository".into();
    }
    if st.recording {
        return "Checking the change now".into();
    }
    let because = |why: &str| {
        crate::truncate_str(
            &format!("Couldn't be checked: {}", why.trim_end_matches('.')),
            250,
        )
        .replace('`', "")
    };
    if !st.limit.is_empty() {
        return if st.required {
            because(&st.limit)
        } else {
            "Nothing was made: a limit was reached".into()
        };
    }
    if st.no_screen() {
        return "No screen changed".into();
    }
    // Where it holds the merge, the title says why.
    let why = [&st.why, &st.head_side.why]
        .into_iter()
        .find(|w| !w.is_empty())
        .cloned()
        .or_else(|| {
            st.verdicts().into_iter().find_map(|(_, v)| match v {
                Verdict::Unverified(w) => Some(w),
                _ => None,
            })
        });
    if st.criteria.is_empty() || (st.required && !st.criteria.0.iter().any(|c| c.head.ran)) {
        return why.map_or("Nothing could be checked".into(), |w| because(&w));
    }
    // A check's title is plain text: no code marks.
    upper_first(&tally(st)).replace('`', "")
}

/// The check's summary: each criterion's verdict, then what wasn't
/// verified and why, always.
pub fn summary(st: &State, run_url: &str) -> String {
    if st.off {
        return "Nothing ran. An admin can turn it on in Settings, Repositories, Preview access."
            .into();
    }
    let held = way_on(st, run_url);
    if !st.limit.is_empty() {
        return format!("Nothing ran on `{}`: {}.{held}", short(&st.head), st.limit);
    }
    if st.label_missing() {
        return format!(
            "Nothing ran on `{}`: {}.{held}",
            short(&st.head),
            st.why.trim_end_matches('.')
        );
    }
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
        if let Some(l) = st.looked() {
            out.push_str(&format!("{}\n\n", look_line(l)));
        }
        for (i, c) in st.criteria.0.iter().enumerate() {
            out.push_str(&format!(
                "{}. {}. {}\n",
                i + 1,
                c.criterion.trim().trim_end_matches('.'),
                verdict_words(&c.verdict(), st)
            ));
        }
    }
    let open = st.unverified();
    out.push_str("\n**Couldn't check:**");
    if open.is_empty() {
        if st.after_only() {
            out.push_str(" nothing; every criterion ran with every frame kept.");
        } else if st.screen {
            out.push_str(" nothing; every criterion ran on both sides with every frame kept.");
        } else {
            out.push_str(" nothing needed it.");
        }
    } else {
        for (what, why) in &open {
            out.push_str(&format!("\n- {what}: {why}"));
        }
    }
    out.push_str(&held);
    if decision::setting(st) == Setting::Off {
        out.push_str("\n\nSomeone asked for this on this pull request alone. It shows what CoderHelm found, and nothing else follows from it.");
    } else if !st.required {
        out.push_str("\n\nThis check doesn't block merging. It fails only for a repository that turns on **UI proof required** (Settings, Repositories, Preview access).");
    }
    if let Some(u) = https(run_url) {
        out.push_str(&format!(
            "\n\nVideos, traces and every frame: [the run page]({u}#ui-proof)."
        ));
    }
    crate::truncate_str(&out, 60_000).to_string()
}

/// The way past a required proof on a commit that has no check for it.
pub const TURN_OFF_HERE: &str =
    "An admin can also turn off **Required to merge** in Settings, Repositories, Preview access.";
/// The way past a required proof that isn't there.
const TURN_OFF: &str = "An admin can also turn off **Required to merge** in Settings, Repositories, Preview access: the check then lets the merge go, without a push.";

/// How to go on where the check holds the merge; "" where it doesn't.
fn way_on(st: &State, run_url: &str) -> String {
    if conclusion(st) != "failure" {
        return String::new();
    }
    let to_fix = !Decision::of(st).coder().is_empty();
    // No run follows a person's own pull request.
    let person = st.app && https(run_url).is_none();
    let next = if !st.limit.is_empty() {
        if st.again_at > 0 {
            "CoderHelm tries again by itself."
        } else {
            ""
        }
    } else if to_fix && person {
        "A new commit is checked again while the label is on."
    } else if to_fix {
        "CoderHelm fixes what is still broken, and checks the commit it pushes."
    } else if st.label_missing() {
        "The proof starts when the label is added."
    } else if st.app || st.on_simulator() {
        "To try again on this commit, add the label again."
    } else if https(run_url).is_some() {
        "To try again on this commit, press **Record a video** on the run page."
    } else {
        ""
    };
    let off = if person {
        "An admin can also turn off **Required to merge** in Settings, Repositories, Preview access; add the label again after that."
    } else {
        TURN_OFF
    };
    let all: Vec<&str> = [
        "This repository requires the UI proof, so the merge is held.",
        next,
        off,
    ]
    .into_iter()
    .filter(|s| !s.is_empty())
    .collect();
    format!("\n\n{}", all.join(" "))
}

/// What a look has for the head's check.
#[derive(Debug, Clone, Copy)]
pub enum Next<'a> {
    /// The proof waits for the head's other checks.
    Waits(&'a Wait),
    /// The proof starts.
    Starts(&'a State),
    /// What came of it.
    Is(&'a State),
}

/// The check to write on the head for `next`, `None` to leave the one there.
/// A finished proof of this head (`kept`) keeps its check until another
/// finished one replaces it; a proof that isn't required says nothing while
/// it waits or runs.
pub fn on_head(kept: Option<&State>, next: Next, run_url: &str) -> Option<Value> {
    let stands = |head: &str| kept.is_some_and(|k| k.finished(head));
    match next {
        Next::Waits(w) => (w.said && !stands(&w.head)).then(|| wait_body(w, run_url)),
        Next::Starts(st) => (st.required && !stands(&st.head)).then(|| starts_body(st, run_url)),
        Next::Is(st) => (!(st.head.is_empty() || st.recording)
            && (st.screen || st.required)
            && (st.finished(&st.head) || !stands(&st.head)))
        .then(|| check_body(st, run_url)),
    }
}

/// The check of `head` as the run keeps it: what its proof waits for, that
/// it is being made, or what came of it. `None` when nothing is kept of this
/// head.
pub fn kept_body(
    kept: Option<&State>,
    wait: Option<&Wait>,
    head: &str,
    run_url: &str,
) -> Option<Value> {
    let kept = kept.filter(|k| k.head == head);
    if let Some(w) = wait.filter(|w| w.head == head) {
        if !kept.is_some_and(|k| k.finished(head)) {
            return Some(wait_body(w, run_url));
        }
    }
    let st = kept?;
    Some(if st.recording && st.required {
        starts_body(st, run_url)
    } else {
        check_body(st, run_url)
    })
}

/// The check of a required proof that is being made.
fn starts_body(st: &State, run_url: &str) -> Value {
    let mut b = json!({
        "name": CHECK_NAME,
        "head_sha": st.head,
        "status": "in_progress",
        "output": {
            "title": "Checking the change now",
            "summary": format!("CoderHelm clicks through the change on `{}`. This repository requires the UI proof, so the merge waits for what it finds.", short(&st.head)),
        },
    });
    if let Some(u) = https(run_url) {
        b["details_url"] = json!(u);
    }
    b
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
    match https(run_url) {
        Some(u) => b["details_url"] = json!(u),
        // No run page (a person's pull request): the frames are read here.
        None => {
            if let Some(t) = block(st, "") {
                b["output"]["text"] = json!(t);
            }
        }
    }
    b
}

/// The check of a head whose proof waits for its other checks: it holds
/// while the repository requires the proof, and lets go when it no longer
/// does (`said` taken back).
pub fn wait_body(w: &Wait, run_url: &str) -> Value {
    let head = short(&w.head);
    let (title, conclusion, summary) = if !w.said {
        (
            format!("Waiting for {}", w.waits.words()),
            Some("neutral"),
            format!(
                "Nothing ran on `{head}` yet. This repository doesn't require the UI proof, so this check doesn't hold the merge."
            ),
        )
    } else if !w.over {
        (
            format!("Waiting for {}", w.waits.words()),
            None,
            format!(
                "CoderHelm checks the change on `{head}` once its other checks have finished, whether they pass or not. After an hour it doesn't wait any longer. This repository requires the UI proof, so the merge waits for it. {TURN_OFF}"
            ),
        )
    } else {
        (
            format!(
                "Couldn't be checked yet: after an hour it still waits for {}",
                w.waits.words()
            ),
            Some("failure"),
            format!(
                "The app's update for `{head}` wasn't published when CoderHelm looked for it. This repository requires the UI proof, so the merge is held. Open {} on GitHub: it may be stuck, or waiting for a person's approval. Once it finishes, CoderHelm makes the UI proof by itself. {TURN_OFF}",
                listed(&w.waits.unfinished)
            ),
        )
    };
    let mut b = json!({
        "name": CHECK_NAME,
        "head_sha": w.head,
        "status": "in_progress",
        "output": { "title": crate::truncate_str(&title, 250), "summary": summary },
    });
    if let Some(c) = conclusion {
        b["status"] = json!("completed");
        b["conclusion"] = json!(c);
    }
    if let Some(u) = https(run_url) {
        b["details_url"] = json!(u);
    }
    b
}

/// `body` with the "UI proof" block replaced by `block` ("" takes it out),
/// or added under the pull request's checks when it has none. Nothing else
/// in it changes.
pub fn with_block(body: &str, block: &str) -> String {
    let lines: Vec<&str> = body.lines().collect();
    let ends = |l: &str| {
        let t = l.trim_start();
        ["# ", "## ", "### ", "<!--", "<details", "</details", "---"]
            .iter()
            .any(|m| t.starts_with(m))
    };
    let section = |from: usize| {
        lines[from + 1..]
            .iter()
            .position(|l| ends(l))
            .map_or(lines.len(), |n| from + 1 + n)
    };
    let at = |heading: &str| lines.iter().position(|l| l.trim_end() == heading);
    let (from, to) = match (at(HEADING), at("### Verification")) {
        (Some(i), _) => (i, section(i)),
        (None, _) if block.trim().is_empty() => return body.to_string(),
        (None, Some(v)) => (section(v), section(v)),
        // No such section: before CoderHelm's own hidden lines at the end.
        (None, None) => {
            let end = lines
                .iter()
                .rposition(|l| !l.trim().is_empty() && !l.trim_start().starts_with("<!--"))
                .map_or(0, |i| i + 1);
            (end, end)
        }
    };
    [
        lines[..from].join("\n").trim_end(),
        block.trim(),
        lines[to..].join("\n").trim_start_matches('\n'),
    ]
    .into_iter()
    .filter(|p| !p.trim().is_empty())
    .collect::<Vec<_>>()
    .join("\n\n")
}

/// What goes back to the coder when [`Decision`] says so: each criterion
/// failing on the head, with the assertion, its error, what the page's
/// console said and the steps that led there.
pub(super) fn coder_lines(st: &State) -> Vec<String> {
    st.criteria
        .0
        .iter()
        .filter_map(|c| match c.verdict() {
            Verdict::Fails(w) => {
                let mut line = format!(
                    "UI proof on {}: \"{}\" {}",
                    st.head_side.label(),
                    c.criterion.trim().trim_end_matches('.'),
                    w.words()
                );
                // Only a simulator's are addresses the coder can open.
                let frames: Vec<&str> = [c.head.decisive("desktop"), c.head.decisive("phone")]
                    .into_iter()
                    .filter(|_| st.on_simulator())
                    .filter_map(https)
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
