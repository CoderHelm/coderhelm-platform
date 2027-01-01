//! The choices a person makes for running tickets on their machine, as
//! `coderhelm setup` asks them, `coderhelm settings` changes them and Your
//! machine shows them. There is one record: the person's
//! [`PersonSettings`] on the server (and, for notifications, the desktop
//! column of their notification choices). The runner reads and changes it
//! with `POST /api/runner/settings`: a [`ChoicesPatch`], never a whole
//! record, so a runner that doesn't know a newer field never resets it.

use serde::{Deserialize, Serialize};

use crate::machines::PersonSettings;

/// The choices, as the CLI shows them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Choices {
    /// "Run my tickets on my machine".
    pub on: bool,
    /// Repositories (`owner/name`) that run here; empty: every repository
    /// the machine reports ready.
    #[serde(default)]
    pub repos: Vec<String>,
    /// Tickets at the same time, 1 to 3.
    pub slots: u32,
    pub keep_awake: bool,
    /// The run page's button opens a window with Claude on this machine.
    #[serde(default = "yes")]
    pub open_window: bool,
    pub low_priority: bool,
    /// Items teammates give the person are accepted without asking each
    /// time. Off: "ask me each time".
    pub accept_voyage_items: bool,
    pub ask_before_start: bool,
    pub pause_on_low_battery: bool,
    /// The desktop column of the person's notification choices has any
    /// moment on.
    pub notifications: bool,
    pub local_review: bool,
    /// "Run team work here": the kinds of team work an admin may route to
    /// this machine (empty: none). It uses their own Claude plan. Setup
    /// starts a new machine on every kind ([`Choices::default`]); only what
    /// the person saves counts.
    #[serde(default)]
    pub team_work: Vec<crate::team_work::WorkKind>,
    /// "Plan on this Mac too" (`crate::plan_here`).
    #[serde(default = "yes")]
    pub plan_here: bool,
    /// This machine's plan folder; empty: picked.
    #[serde(default)]
    pub plan_folder: String,
    /// The planning model on this machine; empty: the team's.
    #[serde(default)]
    pub plan_model: String,
    /// The coding model on this machine; empty: the team's.
    #[serde(default)]
    pub code_model: String,
}

fn yes() -> bool {
    true
}

impl Default for Choices {
    /// What a new person starts with (the record's own defaults,
    /// notifications on, and team work of every kind on this machine).
    fn default() -> Self {
        Choices {
            team_work: crate::team_work::WorkKind::ALL.to_vec(),
            ..Choices::of(&PersonSettings::default(), true)
        }
    }
}

impl Choices {
    pub fn of(set: &PersonSettings, notifications: bool) -> Choices {
        Choices {
            on: set.on,
            repos: set.repos.clone(),
            slots: set.slots.clamp(1, 3),
            keep_awake: set.keep_awake,
            open_window: set.open_window,
            low_priority: set.low_priority,
            accept_voyage_items: set.accept_voyage_items,
            ask_before_start: set.ask_before_start,
            pause_on_low_battery: set.pause_on_low_battery,
            notifications,
            local_review: set.local_review,
            team_work: Vec::new(),
            plan_here: set.plan_here,
            plan_folder: String::new(),
            plan_model: set.plan_model.clone(),
            code_model: set.code_model.clone(),
        }
    }

    /// The choices as `device_id` sees them: its own plan folder too.
    pub fn of_device(set: &PersonSettings, notifications: bool, device_id: &str) -> Choices {
        Choices::on_machine(set, notifications, device_id)
    }

    /// The choices as `device` sees them: its "Run team work here" and its
    /// plan folder.
    pub fn on_machine(set: &PersonSettings, notifications: bool, device: &str) -> Choices {
        Choices {
            team_work: set.team_work.get(device).cloned().unwrap_or_default(),
            plan_folder: set.plan_folder.get(device).cloned().unwrap_or_default(),
            ..Choices::of(set, notifications)
        }
    }
}

/// Some choices to change. Absent fields stay as they are.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ChoicesPatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slots: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_awake: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_window: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub low_priority: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accept_voyage_items: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ask_before_start: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_on_low_battery: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notifications: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_review: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_here: Option<bool>,
    /// The calling machine's plan folder; `""`: picked again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_folder: Option<String>,
    /// A model id, or `""` / `team` for the team's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code_model: Option<String>,
    /// "Run team work here" on the machine that sends the patch: the kinds
    /// allowed there (empty: off).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_work: Option<Vec<crate::team_work::WorkKind>>,
    /// Repositories to add to the picked list (kept in its order, no
    /// repeats).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub add_repos: Vec<String>,
    /// Repositories to take off the picked list.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub remove_repos: Vec<String>,
    /// "Use my MCP servers": servers to turn on or off on the calling
    /// machine.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp: Vec<crate::own_mcp::McpChoice>,
    /// "Use my setup": what of the person's own setup no run on the calling
    /// machine uses. The whole choice, not a change to it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup_off: Option<crate::setup::SetupOff>,
    /// Servers to put back to their default on the calling machine.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_reset: Vec<String>,
}

/// A repository name as `owner/name`.
pub fn repo_ok(r: &str) -> bool {
    let mut parts = r.split('/');
    let (Some(o), Some(n), None) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    let part = |s: &str| {
        !s.is_empty()
            && s != "."
            && s != ".."
            && s.len() <= 100
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };
    part(o) && part(n)
}

impl ChoicesPatch {
    /// Nothing to change: a read.
    pub fn is_empty(&self) -> bool {
        *self == ChoicesPatch::default()
    }

    /// Why it can't be saved.
    pub fn invalid(&self) -> Option<&'static str> {
        if self.slots.is_some_and(|s| !(1..=3).contains(&s)) {
            return Some("Tickets at the same time is 1, 2 or 3.");
        }
        for m in [&self.plan_model, &self.code_model].into_iter().flatten() {
            if !model_ok(m) {
                return Some("A model is written as its id, like claude-opus-5-6, or team.");
            }
        }
        if self
            .plan_folder
            .as_deref()
            .is_some_and(|f| f.len() > 1024 || f.chars().any(char::is_control))
        {
            return Some("That folder can't be used.");
        }
        if self
            .team_work
            .as_ref()
            .is_some_and(|k| k.len() > crate::team_work::WorkKind::ALL.len())
        {
            return Some("One entry per kind of team work.");
        }
        if self.add_repos.len() + self.remove_repos.len() > 100 {
            return Some("At most 100 repositories at once.");
        }
        if self
            .add_repos
            .iter()
            .chain(&self.remove_repos)
            .any(|r| !repo_ok(r))
        {
            return Some("Repositories are written as owner/name.");
        }
        if let Some(why) = self.mcp.iter().find_map(|c| c.invalid()) {
            return Some(why);
        }
        if self.mcp.len() + self.mcp_reset.len() > 100
            || self
                .mcp_reset
                .iter()
                .any(|n| !crate::own_mcp::server_name_ok(n))
        {
            return Some(
                "MCP server names are letters, digits, - and _, as Claude Code names them.",
            );
        }
        None
    }

    /// Changes `set` as the machine `device` asked: its "Run team work
    /// here" and its "Use my MCP servers" choices included.
    pub fn apply_on(&self, set: &mut PersonSettings, device: &str) {
        // The plan folder is this machine's own too.
        self.apply_for(set, device);
        if let Some(k) = &self.team_work {
            let mut k = k.clone();
            k.sort();
            k.dedup();
            if k.is_empty() {
                set.team_work.remove(device);
            } else {
                set.team_work.insert(device.to_string(), k);
            }
        }
        match &self.setup_off {
            Some(o) if *o == Default::default() => {
                set.setup_off.remove(device);
            }
            Some(o) => {
                set.setup_off.insert(device.to_string(), o.clone());
            }
            None => {}
        }
        if self.mcp.is_empty() && self.mcp_reset.is_empty() {
            return;
        }
        let list = set.mcp.entry(device.to_string()).or_default();
        for c in &self.mcp {
            c.put_in(list);
        }
        list.retain(|x| !self.mcp_reset.contains(&x.server));
        if list.is_empty() {
            set.mcp.remove(device);
        }
        if let Some(were) = set.mcp_were_on.get_mut(device) {
            were.retain(|n| {
                !self.mcp_reset.contains(n) && !self.mcp.iter().any(|c| c.server == *n)
            });
            if were.is_empty() {
                set.mcp_were_on.remove(device);
            }
        }
    }

    /// Changes `set` (everything but notifications, which live in the
    /// person's notification choices, and "Run team work here", which is
    /// per machine: [`ChoicesPatch::apply_on`]).
    pub fn apply(&self, set: &mut PersonSettings) {
        if let Some(v) = self.on {
            set.on = v;
        }
        if let Some(v) = self.slots {
            set.slots = v.clamp(1, 3);
        }
        if let Some(v) = self.keep_awake {
            set.keep_awake = v;
        }
        if let Some(v) = self.open_window {
            set.open_window = v;
        }
        if let Some(v) = self.low_priority {
            set.low_priority = v;
        }
        if let Some(v) = self.accept_voyage_items {
            set.accept_voyage_items = v;
        }
        if let Some(v) = self.ask_before_start {
            set.ask_before_start = v;
        }
        if let Some(v) = self.pause_on_low_battery {
            set.pause_on_low_battery = v;
        }
        if let Some(v) = self.local_review {
            set.local_review = v;
        }
        if let Some(v) = self.plan_here {
            set.plan_here = v;
        }
        if let Some(v) = &self.plan_model {
            set.plan_model = model_choice(v);
        }
        if let Some(v) = &self.code_model {
            set.code_model = model_choice(v);
        }
        for r in &self.add_repos {
            if !set.repos.iter().any(|x| x.eq_ignore_ascii_case(r)) {
                set.repos.push(r.clone());
            }
        }
        set.repos
            .retain(|x| !self.remove_repos.iter().any(|r| r.eq_ignore_ascii_case(x)));
    }
}

impl ChoicesPatch {
    /// [`ChoicesPatch::apply`], with the plan folder kept for `device_id`
    /// (the machine that sent the patch).
    pub fn apply_for(&self, set: &mut PersonSettings, device_id: &str) {
        self.apply(set);
        if let Some(f) = &self.plan_folder {
            let f = f.trim();
            if f.is_empty() {
                set.plan_folder.remove(device_id);
            } else if !device_id.is_empty() {
                set.plan_folder.insert(device_id.to_string(), f.to_string());
            }
        }
    }
}

/// A model choice as kept: `""` for the team's.
fn model_choice(v: &str) -> String {
    let v = v.trim();
    if v.is_empty() || v.eq_ignore_ascii_case(crate::plan_here::TEAM_MODEL) {
        String::new()
    } else {
        v.to_string()
    }
}

/// A model id the CLI may save: `team`, or `claude-` and letters, digits,
/// dashes and dots.
pub fn model_ok(v: &str) -> bool {
    let v = v.trim();
    v.is_empty()
        || v.eq_ignore_ascii_case(crate::plan_here::TEAM_MODEL)
        || (v.starts_with("claude-")
            && v.len() <= 80
            && v.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '.')))
}

/// `POST /api/runner/settings`: the choices after the patch, and what the
/// runner needs to suggest repositories.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunnerSettings {
    pub choices: Choices,
    /// Bumped on every save of the record.
    #[serde(default)]
    pub version: u64,
    /// The team's repositories the person may run on a machine
    /// (`owner/name`): the ones the runner looks for clones of.
    #[serde(default)]
    pub team_repos: Vec<String>,
    /// The machine's settings page on the dashboard.
    #[serde(default)]
    pub link: String,
    /// "Use my MCP servers": the person's on and off for this machine.
    #[serde(default)]
    pub mcp: Vec<crate::own_mcp::McpChoice>,
    /// The team's bounds on them.
    #[serde(default)]
    pub own_mcp: crate::own_mcp::OwnMcpPolicy,
    /// The team's bounds on people's own setup. Absent: an older server,
    /// which doesn't know [`Self::setup_off`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub own_setup: Option<crate::setup::SetupPolicy>,
    /// What of the person's own setup no run on this machine uses.
    #[serde(default)]
    pub setup_off: crate::setup::SetupOff,
    /// Only the machine's owner answers what a run asks. Absent (an older
    /// server): not promised, and live systems stay off by default
    /// ([`crate::own_mcp::with_older_server`]).
    #[serde(default)]
    pub owner_answers: bool,
    /// The page shows what a repository's server would start before the
    /// person says yes. Absent (an older server): the runner lists one as
    /// before ([`crate::own_mcp::OwnServer::look`]).
    #[serde(default)]
    pub shows_mcp: bool,
    /// Servers on before the defaults changed
    /// ([`crate::machines::PersonSettings::mcp_were_on`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_were_on: Vec<String>,
}

/// What kind of value a setting takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// `on` or `off`.
    Switch,
    /// 1, 2 or 3.
    Count,
    /// `ask` or `accept`.
    Teammates,
    /// A folder, or `auto`.
    Folder,
    /// A model id, or `team`.
    Model,
    /// `off`, `all`, or kinds of team work (`security,alert`).
    Kinds,
}

/// One choice, with the name the CLI uses and the words the dashboard
/// shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Setting {
    /// `coderhelm settings set <key> <value>`.
    pub key: &'static str,
    /// The setup screen's and the dashboard's label.
    pub label: &'static str,
    /// One line on what it does.
    pub help: &'static str,
    pub kind: Kind,
}

/// Every choice, in the order setup shows them.
pub const SETTINGS: &[Setting] = &[
    Setting {
        key: "run-here",
        label: "Run my tickets on this machine",
        help: "Tickets given to CoderHelm and assigned to you run here; off sends them to CoderHelm's cloud.",
        kind: Kind::Switch,
    },
    Setting {
        key: "at-once",
        label: "Tickets at the same time",
        help: "More at once uses more of your laptop and your Claude plan's limits.",
        kind: Kind::Count,
    },
    Setting {
        key: "keep-awake",
        label: "Keep this machine awake while a run is going",
        help: "Only while it's plugged in.",
        kind: Kind::Switch,
    },
    Setting {
        key: "open-window",
        label: "Open Claude on this machine from a run's page",
        help: "Off: you get a notification instead.",
        kind: Kind::Switch,
    },
    Setting {
        key: "low-priority",
        label: "Run Claude at lower priority",
        help: "Off by default: runs go at normal speed. On: your own apps get the processor first, and a run may take longer.",
        kind: Kind::Switch,
    },
    Setting {
        key: "teammate-items",
        label: "Items teammates give me",
        help: "ask: each one waits for your yes before it uses your machine and your plan. accept: they start without asking.",
        kind: Kind::Teammates,
    },
    Setting {
        key: "notifications",
        label: "Notifications on this machine",
        help: "When a run needs you, finishes or is blocked.",
        kind: Kind::Switch,
    },
    Setting {
        key: "ask-first",
        label: "Ask before each start",
        help: "A notification asks first; no answer in 2 minutes and the ticket goes where your offline choice says.",
        kind: Kind::Switch,
    },
    Setting {
        key: "battery-pause",
        label: "Pause on battery below 20%",
        help: "A run that's going keeps going.",
        kind: Kind::Switch,
    },
    Setting {
        key: "review",
        label: "Review my change before it uploads",
        help: "Your Claude reviews the change with the team's rules before it uploads.",
        kind: Kind::Switch,
    },
    Setting {
        key: "plan-here",
        label: "Plan on this machine too",
        help: "A ticket that runs here is planned here too, with your Claude and what's on this machine; off plans it in CoderHelm's cloud.",
        kind: Kind::Switch,
    },
    Setting {
        key: "plan-folder",
        label: "Where plans run",
        help: "The folder a plan reads from: auto picks the folder holding your repos' clones (like ~/code). Plans never write there.",
        kind: Kind::Folder,
    },
    Setting {
        key: "plan-model",
        label: "Planning model",
        help: "The model plans here use: team (your team's planning model) or a model id like claude-opus-5-6.",
        kind: Kind::Model,
    },
    Setting {
        key: "code-model",
        label: "Coding model",
        help: "The model coding here uses: team (your team's coding model) or a model id like claude-opus-5-6.",
        kind: Kind::Model,
    },
    Setting {
        key: "team-work",
        label: "Run team work here",
        help: crate::team_work::NOTICE,
        kind: Kind::Kinds,
    },
];

/// The setting called `key` (an underscore works as a dash).
pub fn setting(key: &str) -> Option<&'static Setting> {
    let k = key.trim().to_ascii_lowercase().replace('_', "-");
    SETTINGS.iter().find(|s| s.key == k)
}

/// A setting's value in words, as `coderhelm settings` prints it.
pub fn value_words(c: &Choices, key: &str) -> String {
    let yes = |b: bool| if b { "on" } else { "off" }.to_string();
    match key {
        "run-here" => yes(c.on),
        "at-once" => c.slots.to_string(),
        "keep-awake" => yes(c.keep_awake),
        "open-window" => yes(c.open_window),
        "low-priority" => yes(c.low_priority),
        "teammate-items" => if c.accept_voyage_items {
            "accept"
        } else {
            "ask"
        }
        .into(),
        "notifications" => yes(c.notifications),
        "ask-first" => yes(c.ask_before_start),
        "battery-pause" => yes(c.pause_on_low_battery),
        "review" => yes(c.local_review),
        "plan-here" => yes(c.plan_here),
        "plan-folder" => {
            if c.plan_folder.is_empty() {
                "auto".into()
            } else {
                c.plan_folder.clone()
            }
        }
        "plan-model" => model_words(&c.plan_model),
        "code-model" => model_words(&c.code_model),
        "team-work" => crate::team_work::kinds_words(&c.team_work),
        _ => String::new(),
    }
}

fn model_words(m: &str) -> String {
    if m.is_empty() {
        crate::plan_here::TEAM_MODEL.into()
    } else {
        m.to_string()
    }
}

fn switch(v: &str) -> Option<bool> {
    match v.trim().to_ascii_lowercase().as_str() {
        "on" | "yes" | "y" | "true" | "1" => Some(true),
        "off" | "no" | "n" | "false" | "0" => Some(false),
        _ => None,
    }
}

/// The patch `coderhelm settings set <key> <value>` sends, or what to
/// type instead.
pub fn parse(key: &str, value: &str) -> Result<ChoicesPatch, String> {
    let Some(s) = setting(key) else {
        let keys: Vec<&str> = SETTINGS.iter().map(|s| s.key).collect();
        return Err(format!(
            "No setting called {key}. Settings: {}. See them all: coderhelm settings",
            keys.join(", ")
        ));
    };
    let bad = |want: &str| {
        format!(
            "{} takes {want}. For example: coderhelm settings set {} {}",
            s.key,
            s.key,
            want.split(' ').next().unwrap_or("on")
        )
    };
    let mut p = ChoicesPatch::default();
    match s.kind {
        Kind::Switch => {
            let v = switch(value).ok_or_else(|| bad("on or off"))?;
            match s.key {
                "run-here" => p.on = Some(v),
                "keep-awake" => p.keep_awake = Some(v),
                "open-window" => p.open_window = Some(v),
                "low-priority" => p.low_priority = Some(v),
                "notifications" => p.notifications = Some(v),
                "ask-first" => p.ask_before_start = Some(v),
                "battery-pause" => p.pause_on_low_battery = Some(v),
                "review" => p.local_review = Some(v),
                "plan-here" => p.plan_here = Some(v),
                _ => return Err(bad("on or off")),
            }
        }
        Kind::Count => match value.trim().parse::<u32>() {
            Ok(n @ 1..=3) => p.slots = Some(n),
            _ => return Err(bad("1, 2 or 3")),
        },
        Kind::Teammates => match value.trim().to_ascii_lowercase().as_str() {
            "ask" | "off" | "no" => p.accept_voyage_items = Some(false),
            "accept" | "on" | "yes" => p.accept_voyage_items = Some(true),
            _ => return Err(bad("ask or accept")),
        },
        Kind::Folder => {
            let v = value.trim();
            if v.is_empty() {
                return Err(bad("a folder or auto"));
            }
            p.plan_folder = Some(if v.eq_ignore_ascii_case("auto") {
                String::new()
            } else {
                v.to_string()
            });
        }
        Kind::Model => {
            if value.trim().is_empty() || !model_ok(value) {
                return Err(bad("team or a model id like claude-opus-5-6"));
            }
            let m = Some(value.trim().to_string());
            match s.key {
                "plan-model" => p.plan_model = m,
                _ => p.code_model = m,
            }
        }
        Kind::Kinds => p.team_work = Some(crate::team_work::parse_kinds(value)?),
    }
    Ok(p)
}

/// The patch that turns `from` into `to` (only what differs; repos
/// included).
pub fn diff(from: &Choices, to: &Choices) -> ChoicesPatch {
    let ch = |a: bool, b: bool| (a != b).then_some(b);
    ChoicesPatch {
        on: ch(from.on, to.on),
        slots: (from.slots != to.slots).then_some(to.slots),
        keep_awake: ch(from.keep_awake, to.keep_awake),
        open_window: ch(from.open_window, to.open_window),
        low_priority: ch(from.low_priority, to.low_priority),
        accept_voyage_items: ch(from.accept_voyage_items, to.accept_voyage_items),
        ask_before_start: ch(from.ask_before_start, to.ask_before_start),
        pause_on_low_battery: ch(from.pause_on_low_battery, to.pause_on_low_battery),
        notifications: ch(from.notifications, to.notifications),
        local_review: ch(from.local_review, to.local_review),
        plan_here: ch(from.plan_here, to.plan_here),
        plan_folder: (from.plan_folder != to.plan_folder).then(|| to.plan_folder.clone()),
        plan_model: (from.plan_model != to.plan_model).then(|| to.plan_model.clone()),
        code_model: (from.code_model != to.code_model).then(|| to.code_model.clone()),
        team_work: (from.team_work != to.team_work).then(|| to.team_work.clone()),
        add_repos: to
            .repos
            .iter()
            .filter(|r| !from.repos.iter().any(|x| x.eq_ignore_ascii_case(r)))
            .cloned()
            .collect(),
        remove_repos: from
            .repos
            .iter()
            .filter(|r| !to.repos.iter().any(|x| x.eq_ignore_ascii_case(r)))
            .cloned()
            .collect(),
        // The caller adds these: they aren't among [`Choices`].
        setup_off: None,
        mcp: Vec::new(),
        mcp_reset: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_person_starts_on_with_one_at_a_time_and_teammates_items_accepted() {
        let c = Choices::default();
        assert!(c.on && c.keep_awake && c.notifications);
        assert!(!c.low_priority, "runs go at normal priority by default");
        assert_eq!(c.slots, 1);
        assert!(
            c.accept_voyage_items,
            "teammates' items are accepted by default"
        );
        assert!(c.repos.is_empty());
    }

    #[test]
    fn team_work_starts_on_every_kind_and_is_set_per_machine() {
        assert_eq!(
            Choices::default().team_work,
            crate::team_work::WorkKind::ALL.to_vec(),
            "a new machine starts on every kind"
        );
        // Nothing saved for a machine: none, whatever setup would start on.
        assert!(
            Choices::on_machine(&PersonSettings::default(), true, "dev-desk")
                .team_work
                .is_empty()
        );
        let p = parse("team-work", "security,alerts").unwrap();
        assert_eq!(
            p.team_work,
            Some(vec![
                crate::team_work::WorkKind::Security,
                crate::team_work::WorkKind::Alert
            ])
        );
        let mut set = PersonSettings::default();
        p.apply_on(&mut set, "dev-desk");
        let on_desk = Choices::on_machine(&set, true, "dev-desk");
        assert_eq!(value_words(&on_desk, "team-work"), "security,alert");
        assert!(Choices::on_machine(&set, true, "dev-laptop")
            .team_work
            .is_empty());
        // A patch without it leaves it; off clears this machine only.
        ChoicesPatch::default().apply_on(&mut set, "dev-desk");
        assert_eq!(set.team_work.len(), 1);
        parse("team-work", "off")
            .unwrap()
            .apply_on(&mut set, "dev-desk");
        assert!(set.team_work.is_empty());
        assert!(parse("team-work", "bogus").is_err());
        // Setup's diff carries it.
        let d = diff(&Choices::default(), &on_desk);
        assert_eq!(d.team_work, Some(on_desk.team_work.clone()));
        assert!(setting("team-work").unwrap().help.contains("Claude plan"));
    }

    #[test]
    fn a_patch_changes_only_what_it_names() {
        let mut set = PersonSettings {
            repos: vec!["larkspur/checkout".into()],
            ..Default::default()
        };
        let before = set.clone();
        ChoicesPatch::default().apply(&mut set);
        assert_eq!(set, before);
        let p = ChoicesPatch {
            keep_awake: Some(false),
            add_repos: vec!["larkspur/api".into(), "Larkspur/Checkout".into()],
            ..Default::default()
        };
        p.apply(&mut set);
        assert!(!set.keep_awake);
        assert!(!set.low_priority);
        assert_eq!(set.repos, vec!["larkspur/checkout", "larkspur/api"]);
        ChoicesPatch {
            remove_repos: vec!["LARKSPUR/checkout".into()],
            ..Default::default()
        }
        .apply(&mut set);
        assert_eq!(set.repos, vec!["larkspur/api"]);
    }

    #[test]
    fn settings_parse_from_the_cli_and_say_what_to_type_when_wrong() {
        assert_eq!(
            parse("open-window", "off").unwrap().open_window,
            Some(false)
        );
        assert_eq!(parse("keep-awake", "off").unwrap().keep_awake, Some(false));
        assert_eq!(parse("keep_awake", "ON").unwrap().keep_awake, Some(true));
        assert_eq!(parse("at-once", "2").unwrap().slots, Some(2));
        assert_eq!(
            parse("teammate-items", "accept")
                .unwrap()
                .accept_voyage_items,
            Some(true)
        );
        let e = parse("at-once", "5").unwrap_err();
        assert!(e.contains("coderhelm settings set at-once 1"), "{e}");
        let e = parse("keep-awak", "on").unwrap_err();
        assert!(
            e.contains("keep-awake") && e.contains("coderhelm settings"),
            "{e}"
        );
        assert!(ChoicesPatch {
            slots: Some(4),
            ..Default::default()
        }
        .invalid()
        .is_some());
        assert!(ChoicesPatch {
            add_repos: vec!["../etc".into()],
            ..Default::default()
        }
        .invalid()
        .is_some());
    }

    #[test]
    fn every_setting_has_words_and_a_value() {
        let c = Choices::default();
        for s in SETTINGS {
            assert!(!value_words(&c, s.key).is_empty(), "{}", s.key);
            assert!(!s.label.is_empty() && !s.help.is_empty());
        }
        assert_eq!(value_words(&c, "teammate-items"), "accept");
    }

    #[test]
    fn plan_choices_parse_save_per_machine_and_read_back() {
        assert_eq!(parse("plan-here", "off").unwrap().plan_here, Some(false));
        assert_eq!(
            parse("plan-folder", "~/code")
                .unwrap()
                .plan_folder
                .as_deref(),
            Some("~/code")
        );
        assert_eq!(
            parse("plan-folder", "auto").unwrap().plan_folder.as_deref(),
            Some("")
        );
        assert_eq!(
            parse("plan-model", "claude-fable-5-1")
                .unwrap()
                .plan_model
                .as_deref(),
            Some("claude-fable-5-1")
        );
        assert!(parse("code-model", "opus; rm -rf").is_err());
        let mut set = PersonSettings::default();
        assert!(set.plan_here, "plan here is on by default");
        let p = ChoicesPatch {
            plan_folder: Some("~/code".into()),
            plan_model: Some("claude-opus-5-5".into()),
            code_model: Some("team".into()),
            ..Default::default()
        };
        p.apply_for(&mut set, "dev_1");
        assert_eq!(
            set.plan_folder.get("dev_1").map(String::as_str),
            Some("~/code")
        );
        assert_eq!(set.plan_model, "claude-opus-5-5");
        assert_eq!(set.code_model, "");
        let c = Choices::of_device(&set, true, "dev_1");
        assert_eq!(value_words(&c, "plan-folder"), "~/code");
        assert_eq!(value_words(&c, "code-model"), "team");
        assert_eq!(
            value_words(&Choices::of_device(&set, true, "dev_2"), "plan-folder"),
            "auto"
        );
        ChoicesPatch {
            plan_folder: Some(String::new()),
            ..Default::default()
        }
        .apply_for(&mut set, "dev_1");
        assert!(set.plan_folder.is_empty());
    }

    #[test]
    fn diff_sends_only_changes() {
        let a = Choices::default();
        let mut b = a.clone();
        assert!(diff(&a, &b).is_empty());
        b.slots = 2;
        b.repos = vec!["larkspur/checkout".into()];
        let d = diff(&a, &b);
        assert_eq!(d.slots, Some(2));
        assert_eq!(d.add_repos, vec!["larkspur/checkout"]);
        assert!(d.on.is_none());
    }
}
