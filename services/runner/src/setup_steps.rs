//! What setup asks after the sign-ins, one question at a time, and the
//! settings editor `coderhelm settings` opens (setup's "Change another
//! setting" opens it too).
//!
//! The order is the order a person decides in: which repos, whether their
//! tickets run here, whether plans run here, team work, their own MCP
//! servers, notifications. Each question starts on its recommended answer
//! (or the one chosen before), so Enter takes it. The rest of the settings
//! are on the summary at the end, one step away.
//!
//! Every answer stays in the [`Screen`] until the summary's Save: leaving
//! early (Escape, Ctrl-C) saves nothing. A question a `--set` flag answered
//! isn't asked.

use std::io::Write;

use runner_api::choices::{self, Choices, ChoicesPatch, Kind, Setting, SETTINGS};
use runner_api::own_mcp::McpScope;
use runner_api::team_work::{self, WorkKind};

use crate::form::{Answer, Cancelled, Opt, Ui};
use crate::repos_cli::{screen_label, McpRow, Screen};
use crate::setup::{OwnKind, OwnRow};

/// What the steps need from the machine, so tests give stand-ins.
pub struct Machine<'a> {
    /// "Mac" or "machine".
    pub mac: &'a str,
    /// A typed plan folder, as kept (`~/code`), or why it can't be used.
    pub folder: &'a dyn Fn(&str) -> Result<String, String>,
    /// Asks the OS to allow notifications while the person looks, writing
    /// what happened. None where there's nothing to ask.
    pub ask_os: Option<AskOs<'a>>,
}

/// Asks the OS about notifications, writing what happened.
pub type AskOs<'a> = &'a mut dyn FnMut(&mut dyn Write);

/// How setup ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ending {
    Save,
    /// The OS was asked about notifications already.
    SaveAsked,
}

const RECOMMENDED: &str = "recommended";

fn yes_no(question: &str, help: &str, yes: &str, no: &str, now: bool, ui: &mut Ui) -> Answer<bool> {
    let opts = [Opt::new(yes).hint(RECOMMENDED), Opt::new(no)];
    Ok(ui.select(question, help, &opts, if now { 0 } else { 1 })? == 0)
}

/// Setup's questions, then the summary with Save. `given`: setting keys a
/// flag answered.
pub fn first_run(ui: &mut Ui, s: &mut Screen, m: &mut Machine, given: &[String]) -> Answer<Ending> {
    let mac = m.mac;
    let asked = |k: &str| given.iter().any(|g| g == k);

    // Repos.
    if s.found.is_empty() {
        ui.done(
            &format!("No clones of your team's repos found on this {mac}"),
            "Runs use CoderHelm's own copy of each repo. Add a clone later: coderhelm add <folder>",
        );
    } else {
        let opts: Vec<Opt> = s
            .found
            .iter()
            .map(|f| {
                Opt::new(&f.repo).hint(if f.here {
                    format!("{}  (this folder)", f.label)
                } else {
                    f.label.clone()
                })
            })
            .collect();
        let picked = ui.multiselect(
            &format!("Which repos run on this {mac}?"),
            &format!(
                "Found on this {mac}. Runs work in a new worktree of each clone; an unticked one runs in CoderHelm's cloud."
            ),
            &opts,
            &s.picked,
        )?;
        s.picked = picked;
        // What each picked clone's runs bring and run: names only.
        let lines: Vec<String> = s
            .found
            .iter()
            .zip(&s.picked)
            .filter(|(_, on)| **on)
            .map(|(f, _)| format!("{}: {}", f.repo, crate::repos_cli::detail_line(&f.project)))
            .collect();
        ui.note(&lines.join("\n"));
        ui.note("");
    }
    let mut more = Vec::new();
    if !s.kept.is_empty() {
        more.push(format!(
            "Also picked before, in CoderHelm's own copy: {}.",
            s.kept.join(", ")
        ));
    }
    if s.others > 0 {
        more.push(format!(
            "{} more of your team's repos run in CoderHelm's cloud. Add one later: coderhelm add <folder>",
            s.others
        ));
    }
    if !more.is_empty() {
        ui.note(&more.join("\n"));
        ui.note("");
    }

    // Your tickets.
    if !asked("run-here") {
        s.choices.on = yes_no(
            &format!("Run your tickets on this {mac}?"),
            "Tickets assigned to you with the CoderHelm label run here with your own Claude Code.",
            &format!("Yes, on this {mac}"),
            "No, in CoderHelm's cloud",
            s.choices.on,
            ui,
        )?;
    }

    // Plans.
    if s.choices.on && !asked("plan-here") && !asked("plan-folder") {
        let words = s.plan_folder_words();
        plan_step(ui, &mut s.choices, &words, m.folder, mac)?;
    }

    // Team work.
    if !asked("team-work") {
        team_work_step(ui, &mut s.choices, mac)?;
    }

    // Own MCP servers.
    if !s.mcp.is_empty() {
        mcp_step(ui, &mut s.mcp, mac)?;
    }

    // Their own skills, helper agents and CLAUDE.md.
    if !s.own.is_empty() {
        own_step(ui, &mut s.own, mac)?;
    }

    // Notifications, with the OS's own prompt right away.
    let mut ending = Ending::Save;
    if !asked("notifications") {
        let on = yes_no(
            &format!("Notifications on this {mac}?"),
            "When a run needs you, has a plan ready, or opens a pull request.",
            "Yes",
            "No",
            s.choices.notifications,
            ui,
        )?;
        s.choices.notifications = on;
        if on {
            if let Some(ask) = m.ask_os.as_mut() {
                let mut w = crate::form::Barred::new(&mut *ui.out, ui.look);
                ask(&mut w);
                drop(w);
                ui.note("");
                ending = Ending::SaveAsked;
            }
        }
    }

    // The summary, with everything else one step away.
    loop {
        let opts = [
            Opt::new("Save").hint(RECOMMENDED),
            Opt::new("Change another setting"),
            Opt::new("Leave without saving"),
        ];
        match ui.select("Save these choices?", &review(s, mac), &opts, 0)? {
            0 => return Ok(ending),
            1 => {
                let words = s.plan_folder_words();
                let mut mcp = std::mem::take(&mut s.mcp);
                let mut own = std::mem::take(&mut s.own);
                // Escape in the editor comes back here.
                let _ = editor(
                    ui,
                    &mut s.choices,
                    &mut mcp,
                    &mut own,
                    m,
                    &words,
                    "Back to the summary",
                );
                s.mcp = mcp;
                s.own = own;
            }
            _ => return Err(Cancelled),
        }
    }
}

/// Every choice, one line each, for the summary.
pub fn review(s: &Screen, mac: &str) -> String {
    let mut lines = Vec::new();
    let repos = s.repos();
    lines.push(format!(
        "Repos: {}",
        if repos.is_empty() {
            "any repo you can read".to_string()
        } else {
            repos.join(", ")
        }
    ));
    for set in SETTINGS {
        lines.push(format!(
            "{}: {}",
            screen_label(set.label, mac),
            shown(&s.choices, set, &s.plan_folder_words())
        ));
    }
    if !s.mcp.is_empty() {
        lines.push(format!("Your MCP servers: {}", mcp_words(&s.mcp)));
    }
    if !s.own.is_empty() {
        lines.push(format!("Your Claude setup: {}", own_words(&s.own)));
    }
    lines.join("\n")
}

fn mcp_words(rows: &[McpRow]) -> String {
    let on: Vec<&str> = rows
        .iter()
        .filter(|r| r.on)
        .map(|r| r.label.as_str())
        .collect();
    if on.is_empty() {
        "none on".into()
    } else {
        format!("{} on", on.join(", "))
    }
}

/// A setting's value in words, as the summary and the editor say it.
pub fn shown(c: &Choices, set: &Setting, folder_words: &str) -> String {
    match set.key {
        "plan-folder" if c.plan_folder.is_empty() => folder_words.to_string(),
        k => match crate::repos_cli::screen_value(c, k).as_str() {
            "on" => "yes".into(),
            "off" => "no".into(),
            v => v.to_string(),
        },
    }
}

fn plan_step(
    ui: &mut Ui,
    c: &mut Choices,
    folder_words: &str,
    check: &dyn Fn(&str) -> Result<String, String>,
    mac: &str,
) -> Answer<()> {
    let where_ = if c.plan_folder.is_empty() {
        folder_words.to_string()
    } else {
        c.plan_folder.clone()
    };
    let opts = [
        Opt::new("Yes, plan here too").hint(format!("reads {where_}, {RECOMMENDED}")),
        Opt::new("Yes, and choose the folder plans read"),
        Opt::new("No, plan in CoderHelm's cloud"),
    ];
    let pick = ui.select(
        &format!("Plan your tickets on this {mac} too?"),
        "A plan reads your clones with your Claude, so it sees what you see. It never writes there.",
        &opts,
        if c.plan_here { 0 } else { 2 },
    )?;
    c.plan_here = pick != 2;
    if pick == 1 {
        c.plan_folder = folder_question(ui, c, check)?;
    }
    Ok(())
}

fn folder_question(
    ui: &mut Ui,
    c: &Choices,
    check: &dyn Fn(&str) -> Result<String, String>,
) -> Answer<String> {
    let default = if c.plan_folder.is_empty() {
        "auto".to_string()
    } else {
        c.plan_folder.clone()
    };
    let kept = ui.text(
        "Which folder do plans read?",
        "A folder holding your clones, like ~/code. auto picks it from your clones.",
        &default,
        &|t: &str| {
            if t.eq_ignore_ascii_case("auto") {
                Ok("auto".into())
            } else {
                check(t)
            }
        },
    )?;
    Ok(if kept == "auto" { String::new() } else { kept })
}

/// Starts on what the machine has: every kind on a new one
/// (`Screen::new`), or the answer saved before, No included.
fn team_work_step(ui: &mut Ui, c: &mut Choices, mac: &str) -> Answer<()> {
    let now = if c.team_work.len() == WorkKind::ALL.len() {
        0
    } else if c.team_work.is_empty() {
        2
    } else {
        1
    };
    let opts = [
        Opt::new("Yes, every kind").hint(RECOMMENDED),
        Opt::new("Yes, some kinds"),
        Opt::new("No"),
    ];
    let pick = ui.select(
        &format!("Let your team send its work to this {mac}?"),
        team_work::NOTICE,
        &opts,
        now,
    )?;
    c.team_work = match pick {
        0 => WorkKind::ALL.to_vec(),
        2 => Vec::new(),
        _ => {
            let opts: Vec<Opt> = WorkKind::ALL.iter().map(|k| Opt::new(k.label())).collect();
            let ticked: Vec<bool> = WorkKind::ALL
                .iter()
                .map(|k| c.team_work.contains(k))
                .collect();
            let on = ui.multiselect("Which kinds?", "", &opts, &ticked)?;
            WorkKind::ALL
                .iter()
                .zip(on)
                .filter(|(_, on)| *on)
                .map(|(k, _)| *k)
                .collect()
        }
    };
    Ok(())
}

/// The order setup groups servers in.
fn group_rank(k: McpScope) -> u8 {
    match k {
        McpScope::Account => 0,
        McpScope::Project => 2,
        _ => 1,
    }
}

/// What runs get, one line per group, every group said even when it has
/// nothing: "From your Claude account: Notion, Linear on; Gmail off".
pub fn mcp_groups(rows: &[McpRow], mac: &str) -> String {
    let mut lines = vec![format!("What runs on this {mac} get:")];
    for kind in [McpScope::Account, McpScope::User, McpScope::Project] {
        let of: Vec<&McpRow> = rows
            .iter()
            .filter(|r| group_rank(r.kind) == group_rank(kind))
            .collect();
        let names = |on: bool| -> Vec<&str> {
            of.iter()
                .filter(|r| r.on == on)
                .map(|r| r.label.as_str())
                .collect()
        };
        let (on, off) = (names(true), names(false));
        let mut parts = Vec::new();
        if !on.is_empty() {
            parts.push(format!("{} on", on.join(", ")));
        }
        if !off.is_empty() {
            parts.push(format!("{} off", off.join(", ")));
        }
        let words = if parts.is_empty() {
            "none".to_string()
        } else {
            parts.join("; ")
        };
        lines.push(format!("{}: {words}", kind.group(mac)));
    }
    lines.join("\n")
}

fn mcp_step(ui: &mut Ui, rows: &mut [McpRow], mac: &str) -> Answer<()> {
    rows.sort_by_key(|r| group_rank(r.kind));
    ui.note(&mcp_groups(rows, mac));
    ui.note("");
    let opts: Vec<Opt> = rows
        .iter()
        .map(|r| {
            // A connector's reason already says where it is.
            let hint = if r.scope.is_empty() || r.kind == McpScope::Account {
                r.why.clone()
            } else {
                format!("{}: {}", r.scope, r.why)
            };
            let o = Opt::new(&r.label).hint(&hint);
            if r.locked {
                o.locked(&r.why)
            } else {
                o
            }
        })
        .collect();
    let ticked: Vec<bool> = rows.iter().map(|r| r.on).collect();
    let on = ui.multiselect(
        &format!("Which of these can runs on this {mac} use?"),
        "Tools marked read only run; every other tool asks you first. Connectors ask for every tool, and so does a server that looks like a database, cloud administration, payments, email or chat.",
        &opts,
        &ticked,
    )?;
    for (r, on) in rows.iter_mut().zip(on) {
        if !r.locked && r.on != on {
            r.on = on;
            r.why = if on {
                "you turned it on".into()
            } else {
                "you turned it off".into()
            };
        }
    }
    Ok(())
}

/// "2 skills, 1 helper agent and CLAUDE.md on; 1 off".
fn own_words(rows: &[OwnRow]) -> String {
    let n = |k: OwnKind| rows.iter().filter(|r| r.on && r.kind == k).count();
    let mut on = Vec::new();
    for (count, one, many) in [
        (n(OwnKind::Skill), "skill", "skills"),
        (n(OwnKind::Agent), "helper agent", "helper agents"),
    ] {
        match count {
            0 => {}
            1 => on.push(format!("1 {one}")),
            c => on.push(format!("{c} {many}")),
        }
    }
    if n(OwnKind::ClaudeMd) > 0 {
        on.push("CLAUDE.md".into());
    }
    if n(OwnKind::Toolchains) > 0 {
        on.push("mise".into());
    }
    let off = rows.iter().filter(|r| !r.on).count();
    match (on.is_empty(), off) {
        (true, _) => "none on".into(),
        (false, 0) => format!("{} on", on.join(", ")),
        (false, n) => format!("{} on; {n} off", on.join(", ")),
    }
}

fn own_step(ui: &mut Ui, rows: &mut [OwnRow], mac: &str) -> Answer<()> {
    let opts: Vec<Opt> = rows
        .iter()
        .map(|r| {
            let what = match r.kind {
                OwnKind::Skill => "skill",
                OwnKind::Agent => "helper agent",
                OwnKind::ClaudeMd => "your own notes",
                OwnKind::Toolchains => "installs the versions a repo pins",
            };
            let o = Opt::new(&r.name).hint(what);
            if r.refused.is_empty() {
                o
            } else {
                o.locked(&r.refused)
            }
        })
        .collect();
    let ticked: Vec<bool> = rows.iter().map(|r| r.on).collect();
    let on = ui.multiselect(
        &format!("Which of your own Claude setup can runs on this {mac} use?"),
        "Your team's rules win over it. Scripts and hooks stay out.",
        &opts,
        &ticked,
    )?;
    for (r, on) in rows.iter_mut().zip(on) {
        if r.refused.is_empty() {
            r.on = on;
        }
    }
    Ok(())
}

/// Changes `c` by a patch `choices::parse` made: the fields a patch sets.
pub fn apply(p: &ChoicesPatch, c: &mut Choices) {
    let set = |v: Option<bool>, f: &mut bool| {
        if let Some(v) = v {
            *f = v;
        }
    };
    set(p.on, &mut c.on);
    set(p.keep_awake, &mut c.keep_awake);
    set(p.open_window, &mut c.open_window);
    set(p.low_priority, &mut c.low_priority);
    set(p.accept_voyage_items, &mut c.accept_voyage_items);
    set(p.ask_before_start, &mut c.ask_before_start);
    set(p.pause_on_low_battery, &mut c.pause_on_low_battery);
    set(p.notifications, &mut c.notifications);
    set(p.local_review, &mut c.local_review);
    set(p.plan_here, &mut c.plan_here);
    if let Some(n) = p.slots {
        c.slots = n;
    }
    if let Some(f) = &p.plan_folder {
        c.plan_folder = f.trim().to_string();
    }
    let model = |v: &str| {
        let v = v.trim();
        if v.eq_ignore_ascii_case("team") {
            String::new()
        } else {
            v.to_string()
        }
    };
    if let Some(m) = &p.plan_model {
        c.plan_model = model(m);
    }
    if let Some(m) = &p.code_model {
        c.code_model = model(m);
    }
    if let Some(k) = &p.team_work {
        c.team_work = k.clone();
    }
}

/// `key=value` flags (`--set keep-awake=off`), each checked as
/// `coderhelm settings set` checks it, applied to `c`. Answers the keys.
pub fn take_flags(args: &[String], c: &mut Choices) -> Result<Vec<String>, String> {
    let mut keys = Vec::new();
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let kv = if a == "--set" {
            it.next().cloned().unwrap_or_default()
        } else if let Some(v) = a.strip_prefix("--set=") {
            v.to_string()
        } else {
            continue;
        };
        let Some((k, v)) = kv.split_once('=') else {
            return Err(format!(
                "--set takes setting=value, for example --set keep-awake=off, not {kv}"
            ));
        };
        let p = choices::parse(k.trim(), v.trim())?;
        apply(&p, c);
        if let Some(s) = choices::setting(k.trim()) {
            keys.push(s.key.to_string());
        }
    }
    Ok(keys)
}

/// The settings list: pick one, change it, back to the list; the first
/// line leaves with the changes. Escape on the list answers Cancelled
/// (nothing kept); Escape while changing one goes back to the list.
/// Answers whether anything changed.
pub fn editor(
    ui: &mut Ui,
    c: &mut Choices,
    mcp: &mut [McpRow],
    own: &mut [OwnRow],
    m: &mut Machine,
    folder_words: &str,
    leave: &str,
) -> Answer<bool> {
    let start = c.clone();
    let start_mcp: Vec<bool> = mcp.iter().map(|r| r.on).collect();
    let start_own: Vec<bool> = own.iter().map(|r| r.on).collect();
    let mut at = 0usize;
    loop {
        let mut opts = vec![Opt::new(leave)];
        for set in SETTINGS {
            let changed = choices::value_words(&start, set.key) != choices::value_words(c, set.key);
            opts.push(Opt::new(screen_label(set.label, m.mac)).hint(format!(
                "{}{}",
                shown(c, set, folder_words),
                if changed { "  (changed)" } else { "" }
            )));
        }
        if !mcp.is_empty() {
            opts.push(Opt::new("Your MCP servers").hint(mcp_words(mcp)));
        }
        if !own.is_empty() {
            opts.push(Opt::new("Your Claude setup").hint(own_words(own)));
        }
        at = ui.select(
            "Which setting?",
            "Enter changes one. Saved only when you leave from the first line.",
            &opts,
            at,
        )?;
        if at == 0 {
            let changed = &start != c
                || mcp.iter().map(|r| r.on).ne(start_mcp.iter().copied())
                || own.iter().map(|r| r.on).ne(start_own.iter().copied());
            return Ok(changed);
        }
        match SETTINGS.get(at - 1) {
            Some(set) => {
                let _ = edit_one(ui, set, c, m);
            }
            None if at == SETTINGS.len() + 1 && !mcp.is_empty() => {
                let _ = mcp_step(ui, mcp, m.mac);
            }
            None => {
                let _ = own_step(ui, own, m.mac);
            }
        }
    }
}

/// One setting changed by the question its kind takes.
fn edit_one(ui: &mut Ui, set: &Setting, c: &mut Choices, m: &mut Machine) -> Answer<()> {
    let q = screen_label(set.label, m.mac);
    let value: String = match set.kind {
        Kind::Switch => {
            let on = choices::value_words(c, set.key) == "on";
            let pick = ui.select(
                &q,
                set.help,
                &[Opt::new("On"), Opt::new("Off")],
                if on { 0 } else { 1 },
            )?;
            if pick == 0 { "on" } else { "off" }.into()
        }
        Kind::Count => {
            let opts = [Opt::new("1"), Opt::new("2"), Opt::new("3")];
            let now = (c.slots.clamp(1, 3) - 1) as usize;
            (ui.select(&q, set.help, &opts, now)? + 1).to_string()
        }
        Kind::Teammates => {
            let opts = [
                Opt::new("Ask me each time"),
                Opt::new("Accept without asking"),
            ];
            let pick = ui.select(
                &q,
                set.help,
                &opts,
                if c.accept_voyage_items { 1 } else { 0 },
            )?;
            if pick == 0 { "ask" } else { "accept" }.into()
        }
        Kind::Folder => {
            let f = folder_question(ui, c, m.folder)?;
            if f.is_empty() {
                "auto".into()
            } else {
                f
            }
        }
        Kind::Model => {
            let now = choices::value_words(c, set.key);
            let opts = [
                Opt::new("Your team's model").hint("team"),
                Opt::new("Another model").hint(if now == "team" {
                    String::new()
                } else {
                    now.clone()
                }),
            ];
            match ui.select(&q, set.help, &opts, if now == "team" { 0 } else { 1 })? {
                0 => "team".into(),
                _ => ui.text(
                    "Which model?",
                    "A model id, like claude-opus-5-6.",
                    if now == "team" {
                        "claude-opus-5-6"
                    } else {
                        &now
                    },
                    &|t: &str| {
                        if choices::model_ok(t) {
                            Ok(t.to_string())
                        } else {
                            Err("A model is written as its id, like claude-opus-5-6.".into())
                        }
                    },
                )?,
            }
        }
        Kind::Kinds => {
            team_work_step(ui, c, m.mac)?;
            return Ok(());
        }
    };
    match choices::parse(set.key, &value) {
        Ok(p) => apply(&p, c),
        Err(e) => ui.warn(&e),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::form::{Key, Look, Script};
    use crate::repos_cli::Found;
    use runner_api::choices::RunnerSettings;
    use runner_api::project::ProjectFound;
    use std::path::PathBuf;

    fn screen(found: &[&str]) -> Screen {
        let rs = RunnerSettings {
            team_repos: vec![
                "larkspur/checkout".into(),
                "larkspur/api".into(),
                "larkspur/docs".into(),
            ],
            ..Default::default()
        };
        let found = found
            .iter()
            .map(|r| Found {
                repo: r.to_string(),
                dir: PathBuf::from("/nowhere").join(r),
                label: format!("~/code/{}", r.split('/').nth(1).unwrap_or("")),
                here: false,
                project: ProjectFound::default(),
            })
            .collect();
        Screen::new(&rs, found, true, 1)
    }

    fn folder_ok(t: &str) -> Result<String, String> {
        if t.starts_with("~/") {
            Ok(t.to_string())
        } else {
            Err("That folder isn't there.".into())
        }
    }

    struct Ran {
        r: Answer<Ending>,
        out: String,
        asked_os: bool,
    }

    fn setup(s: &mut Screen, keys: &[Key], given: &[&str]) -> Ran {
        let mut script = Script::keys(keys);
        let mut out = Vec::new();
        let mut asked = false;
        let r = {
            let mut ask = |w: &mut dyn Write| {
                asked = true;
                let _ = writeln!(w, "Notifications: allowed. Sending one now.");
            };
            let mut m = Machine {
                mac: "Mac",
                folder: &folder_ok,
                ask_os: Some(&mut ask),
            };
            let mut ui = Ui::new(&mut script, &mut out, Look::test());
            let given: Vec<String> = given.iter().map(|g| g.to_string()).collect();
            first_run(&mut ui, s, &mut m, &given)
        };
        Ran {
            r,
            out: String::from_utf8_lossy(&out).into_owned(),
            asked_os: asked,
        }
    }

    use Key::*;

    #[test]
    fn enter_at_every_step_takes_the_recommended_choices_and_asks_macos() {
        let mut s = screen(&["larkspur/checkout", "larkspur/api"]);
        // Repos, tickets, plans, team work, notifications, save.
        let ran = setup(&mut s, &[Enter, Enter, Enter, Enter, Enter, Enter], &[]);
        assert_eq!(ran.r, Ok(Ending::SaveAsked), "{}", ran.out);
        assert!(ran.asked_os);
        assert_eq!(s.repos(), vec!["larkspur/checkout", "larkspur/api"]);
        let c = &s.choices;
        assert!(c.on && c.plan_here && c.notifications);
        assert_eq!(c.team_work, WorkKind::ALL.to_vec(), "Enter: every kind");
        assert!(c.plan_folder.is_empty());
        let o = &ran.out;
        // The order a person decides in.
        let at = |t: &str| o.find(t).unwrap_or_else(|| panic!("{t} missing in {o}"));
        assert!(at("Which repos run on this Mac?") < at("Run your tickets on this Mac?"));
        assert!(at("Run your tickets on this Mac?") < at("Plan your tickets on this Mac too?"));
        assert!(at("Plan your tickets") < at("Let your team send its work"));
        assert!(at("Let your team send its work") < at("Notifications on this Mac?"));
        assert!(at("Notifications on this Mac?") < at("|  Notifications: allowed"));
        assert!(at("|  Notifications: allowed") < at("Save these choices?"));
        assert!(
            o.contains("1 more of your team's repos run in CoderHelm's cloud"),
            "{o}"
        );
        assert!(o.contains("Repos: larkspur/checkout, larkspur/api"), "{o}");
    }

    #[test]
    fn each_step_changes_its_own_choice() {
        let mut s = screen(&["larkspur/checkout", "larkspur/api"]);
        let keys = [
            Down,
            Space,
            Enter, // untick api
            Enter, // tickets here
            Down,
            Enter, // choose the plan folder
            Backspace,
            Backspace,
            Backspace,
            Backspace, // clear nothing typed
            Char('~'),
            Char('/'),
            Char('s'),
            Char('r'),
            Char('c'),
            Enter,
            Down,
            Enter, // some kinds: every kind ticked to start
            Space,
            Down,
            Down,
            Space,
            Enter, // untick assigned, security
            Down,
            Enter, // notifications off
            Enter, // save
        ];
        let ran = setup(&mut s, &keys, &[]);
        assert_eq!(ran.r, Ok(Ending::Save), "{}", ran.out);
        assert!(!ran.asked_os, "notifications off: macOS isn't asked");
        assert_eq!(s.repos(), vec!["larkspur/checkout"]);
        assert_eq!(s.choices.plan_folder, "~/src");
        let kept: Vec<WorkKind> = WorkKind::ALL
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != 0 && *i != 2)
            .map(|(_, k)| *k)
            .collect();
        assert_eq!(s.choices.team_work, kept);
        assert!(!s.choices.notifications);
    }

    #[test]
    fn team_work_no_is_still_a_choice() {
        let mut s = screen(&[]);
        // Tickets, plans, team work: No (the third), notifications, save.
        let ran = setup(
            &mut s,
            &[Enter, Enter, Down, Down, Enter, Enter, Enter],
            &[],
        );
        assert_eq!(ran.r, Ok(Ending::SaveAsked), "{}", ran.out);
        assert!(s.choices.team_work.is_empty());
        assert!(
            ran.out
                .lines()
                .any(|l| l.contains("Yes, every kind") && l.contains("recommended")),
            "{}",
            ran.out
        );
    }

    #[test]
    fn a_machine_that_chose_before_keeps_its_team_work_answer() {
        let mut rs = RunnerSettings::default();
        rs.choices.team_work.clear();
        // Set up before, with No saved: Enter keeps No.
        let mut s = Screen::new(&rs, Vec::new(), false, 1);
        let ran = setup(&mut s, &[Enter, Enter, Enter, Enter, Enter], &[]);
        assert_eq!(ran.r, Ok(Ending::SaveAsked), "{}", ran.out);
        assert!(s.choices.team_work.is_empty());
        // Some kinds saved, even on a new install: Enter keeps them.
        let mut rs = RunnerSettings::default();
        rs.choices.team_work = vec![WorkKind::Security];
        let mut s = Screen::new(&rs, Vec::new(), true, 1);
        let ran = setup(&mut s, &[Enter, Enter, Enter, Enter, Enter, Enter], &[]);
        assert_eq!(ran.r, Ok(Ending::SaveAsked), "{}", ran.out);
        assert_eq!(s.choices.team_work, vec![WorkKind::Security]);
    }

    #[test]
    fn tickets_in_the_cloud_skip_the_plan_question() {
        let mut s = screen(&[]);
        let ran = setup(&mut s, &[Down, Enter, Enter, Enter, Enter], &[]);
        assert_eq!(ran.r, Ok(Ending::SaveAsked), "{}", ran.out);
        assert!(!s.choices.on);
        assert!(!ran.out.contains("Plan your tickets"), "{}", ran.out);
        assert!(ran
            .out
            .contains("No clones of your team's repos found on this Mac"));
    }

    #[test]
    fn leaving_at_any_step_answers_cancelled() {
        for n in 0..6 {
            let mut s = screen(&["larkspur/checkout"]);
            let before = s.choices.clone();
            let mut keys = vec![Enter; n];
            keys.push(Quit);
            let ran = setup(&mut s, &keys, &[]);
            assert_eq!(ran.r, Err(Cancelled), "step {n}: {}", ran.out);
            // Answers before it changed only the screen, never a save;
            // the caller saves only on Save.
            let _ = before;
        }
        // Leave without saving, on the summary.
        let mut s = screen(&[]);
        let ran = setup(
            &mut s,
            &[Enter, Enter, Enter, Enter, Down, Down, Enter],
            &[],
        );
        assert_eq!(ran.r, Err(Cancelled), "{}", ran.out);
    }

    #[test]
    fn a_question_a_flag_answered_is_not_asked() {
        let mut s = screen(&[]);
        let given = take_flags(
            &[
                "--set".into(),
                "team-work=security".into(),
                "--set=notifications=off".into(),
            ],
            &mut s.choices,
        )
        .unwrap();
        assert_eq!(given, vec!["team-work", "notifications"]);
        let g: Vec<&str> = given.iter().map(String::as_str).collect();
        let ran = setup(&mut s, &[Enter, Enter, Enter], &g);
        assert_eq!(ran.r, Ok(Ending::Save), "{}", ran.out);
        assert!(!ran.out.contains("Let your team send"), "{}", ran.out);
        assert!(
            !ran.out.contains("Notifications on this Mac?"),
            "{}",
            ran.out
        );
        assert_eq!(s.choices.team_work, vec![WorkKind::Security]);
        assert!(take_flags(&["--set".into(), "keep-awake".into()], &mut s.choices).is_err());
        assert!(take_flags(&["--set".into(), "nope=1".into()], &mut s.choices).is_err());
    }

    #[test]
    fn the_summary_opens_the_editor_and_comes_back() {
        let mut s = screen(&[]);
        // Tickets, plans, team work, notifications; then Change another
        // setting, Tickets at the same time (b, the 3rd line), 3, back,
        // save.
        let at_once = SETTINGS.iter().position(|x| x.key == "at-once").unwrap() + 1;
        let mut keys = vec![Enter, Enter, Enter, Enter, Down, Enter];
        keys.extend(std::iter::repeat_n(Down, at_once));
        keys.extend([Enter, Down, Down, Enter, Home, Enter, Enter]);
        let ran = setup(&mut s, &keys, &[]);
        assert_eq!(ran.r, Ok(Ending::SaveAsked), "{}", ran.out);
        assert_eq!(s.choices.slots, 3);
        assert!(ran.out.contains("3  (changed)"), "{}", ran.out);
    }

    #[test]
    fn the_editor_keeps_nothing_on_escape_from_the_list() {
        let mut c = Choices::default();
        let start = c.clone();
        let mut script = Script::keys(&[Down, Enter, Down, Enter, Esc]);
        let mut out = Vec::new();
        let mut m = Machine {
            mac: "Mac",
            folder: &folder_ok,
            ask_os: None,
        };
        let r = {
            let mut ui = Ui::new(&mut script, &mut out, Look::test());
            editor(
                &mut ui,
                &mut c,
                &mut [],
                &mut [],
                &mut m,
                "~/code (picked)",
                "Save and leave",
            )
        };
        assert_eq!(r, Err(Cancelled));
        // The caller keeps its own copy: `c` changed, the saved one didn't.
        assert_ne!(c, start);
    }

    #[test]
    fn setup_lists_the_persons_own_items_by_name_with_a_switch_each() {
        let row = |kind, name: &str, refused: &str| OwnRow {
            kind,
            id: format!("user:{name}"),
            name: name.into(),
            on: refused.is_empty(),
            was: refused.is_empty(),
            refused: refused.into(),
        };
        let mut rows = vec![
            row(OwnKind::Skill, "release-notes", ""),
            row(OwnKind::Skill, "hooky", "it has hooks"),
            row(OwnKind::Agent, "tester", ""),
            row(OwnKind::ClaudeMd, "CLAUDE.md", ""),
        ];
        assert_eq!(
            own_words(&rows),
            "1 skill, 1 helper agent, CLAUDE.md on; 1 off"
        );
        let mut script = Script::keys(&[Space, Down, Space, Enter]);
        let mut out = Vec::new();
        {
            let mut ui = Ui::new(&mut script, &mut out, Look::test());
            own_step(&mut ui, &mut rows, "Mac").unwrap();
        }
        let on: Vec<bool> = rows.iter().map(|r| r.on).collect();
        assert_eq!(on, [false, false, true, true]);
        let out = String::from_utf8_lossy(&out);
        for said in ["release-notes", "it has hooks", "tester", "CLAUDE.md"] {
            assert!(out.contains(said), "{said}: {out}");
        }
    }

    #[test]
    fn mcp_servers_tick_and_the_team_locked_one_stays() {
        let mut rows = vec![
            McpRow {
                name: "aws-readonly".into(),
                on: true,
                was: true,
                why: "all 4 tools are marked read only".into(),
                locked: false,
                scope: "yours".into(),
                label: "aws-readonly".into(),
                repo: String::new(),
                kind: McpScope::User,
            },
            McpRow {
                name: "orders-db".into(),
                on: false,
                was: false,
                why: "your team allows only aws-readonly".into(),
                locked: true,
                scope: "yours".into(),
                label: "orders-db".into(),
                repo: String::new(),
                kind: McpScope::User,
            },
        ];
        let mut script = Script::keys(&[Space, Down, Space, Enter]);
        let mut out = Vec::new();
        let r = {
            let mut ui = Ui::new(&mut script, &mut out, Look::test());
            mcp_step(&mut ui, &mut rows, "Mac")
        };
        assert_eq!(r, Ok(()));
        assert!(!rows[0].on && rows[0].why == "you turned it off");
        assert!(!rows[1].on);
        let out = String::from_utf8_lossy(&out);
        assert!(
            out.contains("orders-db: your team allows only aws-readonly."),
            "{out}"
        );
    }

    #[test]
    fn the_mcp_step_shows_the_claude_accounts_connectors_in_their_own_group() {
        use runner_api::own_mcp::OwnMcpPolicy;
        // The owner's case: no server on the Mac, connectors on claude.ai.
        let _h = crate::home::testenv::home("setup_steps_connectors");
        let empty = std::env::temp_dir().join(format!("ch-mcp-none-{}", rand::random::<u32>()));
        let account = crate::own_mcp::parse_connectors(
            "claude.ai Notion: https://mcp.example.test/n - ✔ Connected\n\
             claude.ai Google Drive: https://mcp.example.test/d - ✔ Connected\n\
             claude.ai Gmail: https://mcp.example.test/g - ! Needs authentication\n",
        );
        let inv = crate::own_mcp::inventory_at(
            &crate::home::PersonClaude::in_home(&empty),
            &[],
            &[],
            &OwnMcpPolicy::default(),
            &account,
            &|_| None,
        );
        let mut s = screen(&[]).with_mcp(&inv, &[], &OwnMcpPolicy::default());
        assert_eq!(
            mcp_groups(&s.mcp, "Mac"),
            "What runs on this Mac get:\n\
             From your Claude account: Notion, Google Drive on; Gmail off\n\
             On this Mac: none\n\
             From your repositories: none"
        );
        let mut script = Script::keys(&[Enter]);
        let mut out = Vec::new();
        let r = {
            let mut ui = Ui::new(&mut script, &mut out, Look::test());
            mcp_step(&mut ui, &mut s.mcp, "Mac")
        };
        assert_eq!(r, Ok(()));
        let out = String::from_utf8_lossy(&out).to_string();
        for line in [
            "From your Claude account: Notion",
            "On this Mac: none",
            "Google Drive",
            runner_api::own_mcp::ACCOUNT_WHY,
            "Connectors ask",
        ] {
            assert!(out.contains(line), "{line} isn't shown:\n{out}");
        }
        // Never the jargon of before, and never the server names.
        assert!(!out.contains("not approved"), "{out}");
        assert!(!out.contains("claude_ai_"), "{out}");
        // Saved by the name Claude Code gives its tools.
        assert!(!s.mcp[2].on, "Gmail isn't connected: {:?}", s.mcp[2]);
        s.mcp[1].on = false;
        assert_eq!(
            s.mcp_changes(),
            vec![runner_api::own_mcp::McpChoice {
                server: "claude_ai_Google_Drive".into(),
                on: false,
                ..Default::default()
            }]
        );
    }

    #[test]
    fn the_mcp_step_lists_every_server_in_the_claude_config_dir_with_its_scope() {
        use runner_api::own_mcp::OwnMcpPolicy;
        use serde_json::json;
        let _h = crate::home::testenv::home("setup_steps_mcp_dir");
        let root = std::env::temp_dir().join(format!(
            "ch-mcp-step-{}-{}",
            std::process::id(),
            rand::random::<u32>()
        ));
        let put = |p: &std::path::Path, v: serde_json::Value| {
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, v.to_string()).unwrap();
        };
        let home = root.join("home");
        let dir = home.join("profiles/work");
        let clone = home.join("code/checkout");
        put(
            &home.join(".claude.json"),
            json!({"mcpServers": {"default-only": {"command": "x"}}}),
        );
        put(
            &dir.join(".claude.json"),
            json!({"mcpServers": {"issue-tracker": {"command": "tracker-mcp"}},
                "projects": {clone.to_string_lossy(): {
                    "mcpServers": {"checkout-notes": {"command": "notes-mcp"}},
                    "enabledMcpjsonServers": ["design-tokens"]}}}),
        );
        put(
            &clone.join(".mcp.json"),
            json!({"mcpServers": {"design-tokens": {"command": "tokens-mcp"},
                "preview": {"command": "preview-mcp"}}}),
        );
        put(
            &dir.join("settings.json"),
            json!({"enabledPlugins": {"stack-kit@larkspur-tools": true}}),
        );
        put(
            &dir.join("plugins/cache/larkspur-tools/stack-kit/1.0.0/.mcp.json"),
            json!({"mcpServers": {"stacks": {"command": "stacks-mcp"}}}),
        );
        // The service's view: no CLAUDE_CONFIG_DIR, the folder setup kept.
        let pc = crate::home::PersonClaude::resolve(None, &dir.to_string_lossy(), &home);
        let inv = crate::own_mcp::inventory_at(
            &pc,
            &[("larkspur/checkout".into(), clone.clone())],
            &[],
            &OwnMcpPolicy::default(),
            &[],
            &|_| None,
        );
        let mut s = screen(&[]).with_mcp(&inv, &[], &OwnMcpPolicy::default());
        let mut script = Script::keys(&[Enter]);
        let mut out = Vec::new();
        let r = {
            let mut ui = Ui::new(&mut script, &mut out, Look::test());
            mcp_step(&mut ui, &mut s.mcp, "Mac")
        };
        let _ = std::fs::remove_dir_all(&root);
        assert_eq!(r, Ok(()));
        let out = String::from_utf8_lossy(&out).to_string();
        for line in [
            "issue-tracker",
            "yours: ",
            "plugin_stack-kit_stacks",
            "plugin: ",
            "checkout-notes",
            "yours, for larkspur/checkout: ",
            "design-tokens",
            "preview",
            "larkspur/checkout's .mcp.json: ",
            "What runs on this Mac get:",
            "From your Claude account: none",
            "From your repositories: design-tokens on; preview off",
        ] {
            assert!(out.contains(line), "{line} isn't shown:\n{out}");
        }
        assert!(!out.contains("default-only"), "{out}");
        let preview = s.mcp.iter().find(|r| r.name == "preview").unwrap();
        assert_eq!(preview.why, runner_api::own_mcp::PROJECT_NOT_USED_WHY);
        assert_eq!(preview.kind, McpScope::Project);
        // Every one the person set up or approved is ticked.
        assert!(!preview.on);
        let on = s.mcp.iter().filter(|r| r.on).count();
        assert_eq!(on, s.mcp.len() - 1, "{:?}", s.mcp);
        assert_eq!(s.mcp.len(), 5);
    }

    #[test]
    fn the_plain_look_asks_the_same_with_numbers() {
        let mut s = screen(&["larkspur/checkout"]);
        let mut script = Script::lines(&["", "", "3", "", "2", ""]);
        let mut out = Vec::new();
        let mut m = Machine {
            mac: "Mac",
            folder: &folder_ok,
            ask_os: None,
        };
        let r = {
            let mut ui = Ui::new(&mut script, &mut out, Look::plain_test());
            first_run(&mut ui, &mut s, &mut m, &[])
        };
        assert_eq!(r, Ok(Ending::Save));
        assert!(!s.choices.plan_here);
        assert!(!s.choices.notifications);
        let out = String::from_utf8_lossy(&out);
        assert!(!out.contains('\x1b'));
    }

    #[test]
    fn a_folder_that_cant_be_used_is_asked_again() {
        let mut s = screen(&["larkspur/checkout"]);
        let mut keys = vec![Enter, Enter, Down, Enter, Char('x'), Enter, Backspace];
        keys.extend("~/code".chars().map(Char));
        keys.extend([Enter, Enter, Enter, Enter]);
        let ran = setup(&mut s, &keys, &[]);
        assert!(ran.r.is_ok(), "{}", ran.out);
        assert!(ran.out.contains("That folder isn't there."), "{}", ran.out);
        assert_eq!(s.choices.plan_folder, "~/code");
    }

    /// The screen a terminal shows after `out`: what the questions'
    /// redraws (up N lines, clear below) leave.
    fn screen_of(out: &str) -> String {
        let mut lines: Vec<String> = vec![String::new()];
        let mut rest = out.replace("\x1b[?25l", "").replace("\x1b[?25h", "");
        while let Some(i) = rest.find("\x1b[") {
            let (text, tail) = rest.split_at(i);
            for ch in text.chars() {
                if ch == '\n' {
                    lines.push(String::new());
                } else {
                    lines.last_mut().unwrap().push(ch);
                }
            }
            let tail = &tail[2..];
            let end = tail.find(|c: char| c.is_ascii_alphabetic()).unwrap_or(0);
            let (n, cmd) = (&tail[..end], &tail[end..end + 1]);
            if cmd == "A" {
                let n: usize = n.parse().unwrap_or(1);
                let keep = lines.len().saturating_sub(n + 1);
                lines.truncate(keep);
                lines.push(String::new());
            }
            rest = tail[end + 1..].replace("\r", "");
        }
        for ch in rest.chars() {
            if ch == '\n' {
                lines.push(String::new());
            } else {
                lines.last_mut().unwrap().push(ch);
            }
        }
        lines.join("\n")
    }

    /// Keys that keep the screen as it was before each one.
    struct Shots<'a> {
        keys: Script,
        out: &'a std::cell::RefCell<Vec<u8>>,
        frames: Vec<String>,
    }

    impl crate::form::Keys for Shots<'_> {
        fn key(&mut self) -> std::io::Result<Key> {
            self.frames
                .push(screen_of(&String::from_utf8_lossy(&self.out.borrow())));
            self.keys.key()
        }
        fn line(&mut self) -> std::io::Result<Option<String>> {
            self.keys.line()
        }
    }

    struct Shared<'a>(&'a std::cell::RefCell<Vec<u8>>);
    impl Write for Shared<'_> {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.borrow_mut().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// `CODERHELM_SHOTS=<folder> cargo test -p coderhelm-runner --lib
    /// shots -- --ignored`: the screens of a first run, for the pull
    /// request.
    #[test]
    #[ignore]
    fn shots() {
        let Ok(dir) = std::env::var("CODERHELM_SHOTS") else {
            return;
        };
        let dir = PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut s = screen(&["larkspur/checkout", "larkspur/api"]);
        s.found[0].here = true;
        s.choices.plan_folder = "~/code".into();
        s.mcp = vec![
            McpRow {
                name: "aws-readonly".into(),
                on: true,
                was: true,
                why: "all 4 tools are marked read only".into(),
                locked: false,
                scope: "yours".into(),
                label: "aws-readonly".into(),
                repo: String::new(),
                kind: McpScope::User,
            },
            McpRow {
                name: "orders-db".into(),
                on: false,
                was: false,
                why: "it looks like a database that can change live data".into(),
                locked: false,
                scope: "yours".into(),
                label: "orders-db".into(),
                repo: String::new(),
                kind: McpScope::User,
            },
        ];
        let buf = std::cell::RefCell::new(Vec::new());
        let mut keys = Shots {
            keys: Script::keys(&[
                // Repos (api unticked and ticked again), tickets, plans,
                // team work, MCP servers, notifications, save.
                Down, Space, Space, Enter, Enter, Enter, Enter, Enter, Enter, Enter,
            ]),
            out: &buf,
            frames: Vec::new(),
        };
        let mut w = Shared(&buf);
        let mut asked = |w: &mut dyn Write| {
            let _ = writeln!(w, "Notifications: macOS is asking: choose Allow on the CoderHelm prompt (top right of your screen).");
            let _ = writeln!(
                w,
                "Notifications: allowed. Sending one now: \"CoderHelm is set up\"."
            );
            let _ = writeln!(w, "Shown. A click on one opens its run in CoderHelm.");
        };
        let mut m = Machine {
            mac: "Mac",
            folder: &folder_ok,
            ask_os: Some(&mut asked),
        };
        let look = Look {
            unicode: true,
            width: 92,
            ..Look::test()
        };
        let r = {
            let mut ui = Ui::new(&mut keys, &mut w, look);
            ui.intro("CoderHelm setup");
            ui.done(
                "Signed in",
                "Connected as Priya (Larkspur). Claude Code 2.1.400 found; runs here use a personal Claude Max plan.",
            );
            first_run(&mut ui, &mut s, &mut m, &[])
        };
        assert!(r.is_ok());
        let mut fin = screen_of(&String::from_utf8_lossy(&buf.borrow()));
        fin.push('\n');
        fin.push_str(&crate::repos_cli::summary(
            &s.result(),
            "https://app.coderhelm.example/machine/settings?id=dev_1",
            "Mac",
        ));
        keys.frames.push(fin);
        for (i, f) in keys.frames.iter().enumerate() {
            std::fs::write(dir.join(format!("setup-{:02}.txt", i + 1)), f).unwrap();
        }
    }
}
