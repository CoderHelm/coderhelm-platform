//! The emails CoderHelm's mail relay may carry, and how it writes them.
//!
//! A self-hosted install that sends its email through CoderHelm names a
//! template and fills in its parameters; it never sends a subject, HTML or
//! free text of its own. Every subject is fixed here. Every parameter has a
//! type and a length limit, is plain text, and is escaped when written into
//! the email. Text parameters lose anything that looks like a link or an
//! address, and a link parameter must point at the install's own verified
//! address. Parameters marked `secret` (signed approval and unsubscribe
//! links) are never logged or stored.
//!
//! The same definitions check a request on the install (before it is sent)
//! and on the hosted side (before anything is written), so the two can't
//! drift.

use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// What a parameter may hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// One line of plain text, at most this many characters.
    Line(usize),
    /// Plain text that may span lines, at most this many characters.
    Text(usize),
    /// A whole number.
    Number,
    /// A release name such as `v1.4.0` or `1.4.0-rc.1`.
    Version,
    /// A ticket's key (`SHOP-412`, `#18`) and nothing else ([`ticket_key`]),
    /// so a subject may name it.
    Key,
    /// One of these words.
    OneOf(&'static [&'static str]),
    /// An `https://` link to the install's own verified address.
    Link,
    /// A link to one GitHub pull request, `https://github.com/<owner>/<repo>/pull/<n>`
    /// and nothing else: the one address a relayed email may name besides
    /// the install's own.
    PullLink,
    /// Up to this many short ids, comma separated (`2030-03-04-faster-reviews`):
    /// lowercase letters, digits and hyphens. Never written into an email;
    /// they only pick entries from a list CoderHelm wrote (the release
    /// notes, [`super::whats_new`]).
    Ids(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Param {
    pub name: &'static str,
    pub kind: Kind,
    /// Kept out of every log, record and preview (signed links).
    pub secret: bool,
    pub required: bool,
    /// Added after installs already sent this template: optional, and left
    /// out when an older relay doesn't know it yet ([`without_newer`]).
    pub newer: bool,
    /// Written by CoderHelm from its own words (the release notes,
    /// [`super::whats_new`]), never by an install: an install that sends
    /// it is refused, so such a value may be named in a subject.
    pub filled: bool,
}

const fn p(name: &'static str, kind: Kind) -> Param {
    Param {
        name,
        kind,
        secret: false,
        required: true,
        newer: false,
        filled: false,
    }
}

const fn secret(name: &'static str, kind: Kind) -> Param {
    Param {
        name,
        kind,
        secret: true,
        required: true,
        newer: false,
        filled: false,
    }
}

const fn optional(name: &'static str, kind: Kind) -> Param {
    Param {
        name,
        kind,
        secret: false,
        required: false,
        newer: false,
        filled: false,
    }
}

const fn newer(name: &'static str, kind: Kind) -> Param {
    Param {
        name,
        kind,
        secret: false,
        required: false,
        newer: true,
        filled: false,
    }
}

/// A value CoderHelm fills in from its own release notes ([`Param::filled`]).
const fn filled(name: &'static str, kind: Kind) -> Param {
    Param {
        name,
        kind,
        secret: false,
        required: false,
        newer: false,
        filled: true,
    }
}

/// Whether `v` can only be a ticket's key: a project's short code and a
/// number, or `#` and a number. Never words.
pub fn ticket_key(v: &str) -> bool {
    let number = |n: &str| (1..=7).contains(&n.len()) && n.bytes().all(|b| b.is_ascii_digit());
    match v.split_once('-') {
        Some((code, n)) => {
            (1..=10).contains(&code.len())
                && code.starts_with(|c: char| c.is_ascii_uppercase())
                && code
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
                && number(n)
        }
        None => v.strip_prefix('#').is_some_and(number),
    }
}

/// One piece of an email body. `{name}` in any text is replaced by that
/// parameter, escaped; `{install}` is the install's address, which the
/// relay supplies. A piece that names an optional parameter the request left
/// out is left out whole, so an email never shows a blank where a number
/// should be.
#[derive(Debug, Clone, Copy)]
pub enum Part {
    /// A paragraph.
    Para(&'static str),
    /// A parameter's text set apart as a quote, under a short heading.
    Quote(&'static str, &'static str),
    /// Label and value rows (`("Running now", "{current}")`).
    Facts(&'static [(&'static str, &'static str)]),
    /// A command to paste into a terminal.
    Command(&'static str),
    /// The parts for one value of a `OneOf` parameter; a `"*"` entry is
    /// used when no other value matches (or the parameter is missing).
    Case(&'static str, &'static [(&'static str, &'static [Part])]),
    /// A button: label and the link parameter it opens. The first button
    /// an email shows is its one primary button; any later one is a plain
    /// link under it.
    Button(&'static str, &'static str),
    /// The email's heading and a quiet line under it, in place of the
    /// subject (which is the heading otherwise).
    Title(&'static str, &'static str),
    /// The hidden line mail apps show next to the subject.
    Preview(&'static str),
    /// Numbers with their change since the period before: label, the
    /// number, the number the period before (optional), and what the
    /// period before is called ("last week").
    Stats(
        &'static [(&'static str, &'static str, &'static str)],
        &'static str,
    ),
    /// A list sent as numbered parameters (see [`Items`]).
    Items(&'static Items),
    /// Only what went wrong, each on its own card (see [`Problems`]), then
    /// one quiet line for everything that was fine.
    Problems(&'static Problems),
    /// A small link in the footer, never a button (unsubscribe, settings).
    FooterLink(&'static str, &'static str),
    /// Why the reader gets this email, in the footer.
    Why(&'static str),
    /// A status chip above the body: `"bad"` (red) for something that went
    /// wrong, `"wait"` (amber) for something waiting on the reader. Grey
    /// emails have none. The label may name parameters.
    Status(&'static str, &'static str),
    /// A small, quiet line set apart at the bottom (where an install
    /// stands), and a small link after it: text, the link's label, and the
    /// link parameter ("" for none).
    Note(&'static str, &'static str, &'static str),
}

/// A list an install sends as numbered parameters: `{prefix}1_title`,
/// `{prefix}1_repo`, `{prefix}1_link` and, when `why` is set,
/// `{prefix}1_why`, up to `max`. Each item is its own row with its title
/// linked; `total` counts every item, so the rest show as "and N more".
#[derive(Debug, Clone, Copy)]
pub struct Items {
    pub heading: &'static str,
    pub prefix: &'static str,
    pub max: usize,
    /// Items listed under their repository, in the order sent.
    pub by_repo: bool,
    /// The values of `{prefix}N_why` and how each reads.
    pub why: &'static [(&'static str, &'static str)],
    /// The parameter holding how many there are in all.
    pub total: &'static str,
    /// The link for "and N more" and for a count sent without items.
    pub more: &'static str,
    /// Shown when `total` is 0 ("" for nothing).
    pub none: &'static str,
    /// Shown when an older install sends only `total`.
    pub count_only: &'static str,
    /// An older install's text parameter with one item per line.
    pub legacy: &'static str,
    /// What each of those lines starts with that the heading already says.
    pub legacy_lead: &'static str,
    /// Each item may also carry `{prefix}N_note` (one plain sentence under
    /// it) and `{prefix}N_pull` (its pull request on GitHub).
    pub extras: bool,
}

impl Items {
    /// Every parameter name the list reads, in item order.
    pub fn names(&self) -> Vec<String> {
        let mut out = Vec::new();
        for i in 1..=self.max {
            for f in ["title", "repo", "link"] {
                out.push(format!("{}{i}_{f}", self.prefix));
            }
            if !self.why.is_empty() {
                out.push(format!("{}{i}_why", self.prefix));
            }
            if self.extras {
                out.push(format!("{}{i}_note", self.prefix));
                out.push(format!("{}{i}_pull", self.prefix));
            }
        }
        out
    }
}

/// How many items a list sends by name; the rest are counted.
pub const LIST_MAX: usize = 5;

/// What is waiting on a person in the weekly summary.
pub const NEEDS_WHY: &[&str] = &["answer", "review"];

/// The weekly summary's parameters: the numbers every install sends, then
/// what newer installs add (last week's numbers, and the waiting and merged
/// items, each with the install's own link).
macro_rules! weekly_params {
    ($($n:literal),*) => {
        &[
            p("team", Kind::Line(80)),
            p("period", Kind::Line(40)),
            p("merged", Kind::Number),
            p("runs", Kind::Number),
            p("reviews", Kind::Number),
            p("waiting", Kind::Number),
            optional("highlights", Kind::Text(1500)),
            p("link", Kind::Link),
            secret("unsubscribe", Kind::Link),
            newer("prev_merged", Kind::Number),
            newer("prev_runs", Kind::Number),
            newer("prev_reviews", Kind::Number),
            newer("runs_link", Kind::Link),
            newer("settings", Kind::Link),
            $(
                newer(concat!("need", $n, "_title"), Kind::Line(200)),
                newer(concat!("need", $n, "_repo"), Kind::Line(100)),
                newer(concat!("need", $n, "_link"), Kind::Link),
                newer(concat!("need", $n, "_why"), Kind::OneOf(NEEDS_WHY)),
                newer(concat!("merged", $n, "_title"), Kind::Line(200)),
                newer(concat!("merged", $n, "_repo"), Kind::Line(100)),
                newer(concat!("merged", $n, "_link"), Kind::Link),
            )*
        ]
    };
}

const WEEKLY_NEEDS: Items = Items {
    heading: "Needs you",
    prefix: "need",
    max: LIST_MAX,
    by_repo: false,
    why: &[
        ("answer", "Waiting for your answer"),
        ("review", "Waiting for a review"),
    ],
    total: "waiting",
    more: "runs_link",
    none: "Nothing is waiting on anyone.",
    count_only:
        "{waiting|item is|items are} waiting on someone. The Runs page lists them, oldest first.",
    legacy: "",
    legacy_lead: "",
    extras: false,
};

const WEEKLY_MERGED: Items = Items {
    heading: "Merged this week",
    prefix: "merged",
    max: LIST_MAX,
    by_repo: true,
    why: &[],
    total: "merged",
    more: "runs_link",
    none: "",
    count_only: "",
    legacy: "highlights",
    legacy_lead: "Merged: ",
    extras: false,
};

/// How a checked change turned out. `held` and `outranked` were fine;
/// the rest went wrong.
pub const CHECK_WHY: &[&str] = &[
    "held",
    "reverted",
    "incident",
    "closed",
    "disagreed",
    "outranked",
];

/// What a list of problems reads: `{prefix}N_title` (linked to
/// `{prefix}N_pull` on GitHub, else `{prefix}N_link`), `{prefix}N_repo`,
/// `{prefix}N_why` (one of `what`), `{prefix}N_note` (what happened, one
/// line) and `{prefix}N_link` (its run in CoderHelm).
#[derive(Debug, Clone, Copy)]
pub struct Problems {
    pub prefix: &'static str,
    pub max: usize,
    /// Each `why` value that is a problem, and its short label.
    pub what: &'static [(&'static str, &'static str)],
    /// What CoderHelm did about each kind of problem.
    pub did: &'static [(&'static str, &'static str)],
    /// The parameter counting what was fine, for the closing line.
    pub fine: &'static str,
}

const CHECK_PROBLEMS: Problems = Problems {
    prefix: "chk",
    max: CHECK_MAX,
    what: &[
        ("reverted", "Reverted"),
        ("incident", "Caused an incident"),
        ("closed", "Closed as wrong"),
    ],
    did: &[
        ("reverted", "CoderHelm counted it against itself and lowered its own budget for this kind of change. It will learn from the revert."),
        ("incident", "CoderHelm counted it against itself and lowered its own budget for this kind of change. It will learn from the incident."),
        ("closed", "CoderHelm counted it against itself and lowered its own budget for this kind of change."),
    ],
    fine: "held",
};

/// What leads the weekly check: the one kind of problem, or several.
pub const CHECK_LEAD: &[&str] = &["reverted", "incident", "closed", "several"];

/// How many results the weekly check lists by name.
pub const CHECK_MAX: usize = 8;

macro_rules! check_params {
    ($($n:literal),*) => {
        &[
            p("team", Kind::Line(80)),
            p("checked", Kind::Number),
            p("held", Kind::Number),
            // The preview line.
            p("summary", Kind::Text(600)),
            optional("reason", Kind::Text(600)),
            p("link", Kind::Link),
            newer("lead", Kind::OneOf(CHECK_LEAD)),
            newer("lead_pr", Kind::Number),
            newer("bad", Kind::Number),
            $(
                optional(concat!("chk", $n, "_title"), Kind::Line(200)),
                optional(concat!("chk", $n, "_repo"), Kind::Line(100)),
                optional(concat!("chk", $n, "_link"), Kind::Link),
                optional(concat!("chk", $n, "_why"), Kind::OneOf(CHECK_WHY)),
                optional(concat!("chk", $n, "_note"), Kind::Line(300)),
                optional(concat!("chk", $n, "_pull"), Kind::PullLink),
            )*
        ]
    };
}

#[derive(Debug, Clone, Copy)]
pub struct Template {
    pub id: &'static str,
    /// The subject after the install's prefix (`Acme CoderHelm: `, added by
    /// [`render`]). It may name only parameters whose values can't carry
    /// words (versions, numbers, one of a fixed list), never free text, and
    /// for what an install may send it never names CoderHelm itself.
    pub subject: &'static str,
    /// A sharper subject for one value of the parameter `subject_by`; the
    /// plain `subject` when that value has none or names a missing
    /// parameter.
    pub subject_by: &'static str,
    pub subjects: &'static [(&'static str, &'static str)],
    /// The subject when the install sends the email itself (its own SES, or
    /// the hosted deployment), by the same `subject_by` value. Only the
    /// relay's subjects are limited to values that can't carry words: here
    /// a title may be named. Without one, the plain subject, capitalized.
    pub own_subjects: &'static [(&'static str, &'static str)],
    pub params: &'static [Param],
    pub body: &'static [Part],
    /// Whether an install may ask for it (false: the relay's own notices).
    pub install_may_send: bool,
}

pub const UPDATE_WHAT: &[&str] = &[
    // Installs from before 2026-11 still send these two; newer ones never do
    // (Settings, System shows a new release and the update history).
    "available",
    "succeeded",
    "failed",
    "rolled_back",
    "blocked",
    "domain_live",
    "domain_failed",
    "domain_removed",
    // A prepared update waiting for an admin's OK (and its one reminder).
    "review",
    // The optional weekly or biweekly summary of new releases.
    "digest",
];

/// How to update from a terminal (docs/self-host/updates.md).
macro_rules! cli {
    ($rest:literal) => {
        concat!("npx -y github:CoderHelm/coderhelm-platform ", $rest)
    };
}

const UPDATE_PARAMS: &[Param] = &[
    p("what", Kind::OneOf(UPDATE_WHAT)),
    optional("version", Kind::Version),
    p("link", Kind::Link),
    // What the install ran when this happened (before an update, or now).
    optional("current", Kind::Version),
    // When the updater looked, as the install's admins read it
    // ("2026-10-31 14:05 UTC").
    optional("checked_at", Kind::Line(40)),
    // Why: the update check's findings, the build's error, the domain's
    // problem. Links in it are taken out.
    optional("reason", Kind::Text(1500)),
    // What a person has to do about it.
    optional("action", Kind::Text(800)),
    // Why an available release hasn't been applied yet.
    optional("waiting", Kind::Line(160)),
    // The start of the release notes.
    optional("notes", Kind::Text(1200)),
    optional("major", Kind::OneOf(&["yes"])),
    optional("notes_link", Kind::Link),
    // The digest: whether the install already runs the newest release.
    optional("on_latest", Kind::OneOf(&["yes", "no"])),
];

// ── What's new ───────────────────────────────────────────────────────────

/// What the install sends for the "What's new" email: which release's notes
/// hold the changes, and which of them are new since its last email (ids
/// only). CoderHelm writes every word from its own notes
/// ([`super::whats_new::fill`]): the subject, each change, its link.
macro_rules! whats_new_params {
    ($($n:literal),*) => {
        &[
            // The release whose notes (its `whats-new.json`) list the changes.
            p("version", Kind::Version),
            p("ids", Kind::Ids(super::whats_new::MAX_IDS)),
            // Settings, System.
            p("link", Kind::Link),
            // Where the Update button is, when an update is waiting.
            optional("update_link", Kind::Link),
            optional("current", Kind::Version),
            // The newest release on the install's channel.
            optional("newest", Kind::Version),
            optional("on_latest", Kind::OneOf(&["yes", "no"])),
            // When the last email went out and when this one was written,
            // in the install's time zone ("Dec 11", "Dec 18, 9:05 AM (Europe/Madrid)").
            optional("since", Kind::Line(40)),
            optional("checked_at", Kind::Line(60)),
            filled("headline", Kind::Line(200)),
            filled("lead", Kind::Line(300)),
            filled("total", Kind::Number),
            filled("more", Kind::Link),
            $(
                filled(concat!("wn", $n, "_title"), Kind::Line(200)),
                filled(concat!("wn", $n, "_repo"), Kind::Line(60)),
                filled(concat!("wn", $n, "_link"), Kind::Link),
                filled(concat!("wn", $n, "_note"), Kind::Line(300)),
                filled(concat!("wn", $n, "_pull"), Kind::PullLink),
            )*
        ]
    };
}

/// The changes, under what each lets a person do (`wnN_repo` holds the
/// area), newest first.
const WHATS_NEW_ITEMS: Items = Items {
    heading: "",
    prefix: "wn",
    max: super::whats_new::MAX_ITEMS,
    by_repo: true,
    why: &[],
    total: "total",
    more: "more",
    none: "",
    count_only: "",
    legacy: "",
    legacy_lead: "",
    extras: true,
};

// ── Billing email pieces ─────────────────────────────────────────────────

/// What a Free plan limit email is about.
pub const LIMIT_KINDS: &[&str] = &["runs", "reviews", "build_minutes"];

const TEAM: Param = p("team", Kind::Line(80));
const LINK: Param = p("link", Kind::Link);
/// Settings, Notifications, where a person turns off the billing emails
/// that can be turned off.
const PREFS: Param = optional("prefs", Kind::Link);
const FOOTER_PREFS: Part = Part::FooterLink("Choose billing emails", "prefs");
const WHY_BILLING: Part =
    Part::Why("You get this because you manage billing for {team} on CoderHelm.");
const WHY_ADMIN: Part = Part::Why(
    "You get this because you manage billing for {team} on CoderHelm, or you're one of its admins.",
);
const WHY_MODEL_KEY: Part =
    Part::Why("You get this because you can change {team}'s model provider on CoderHelm.");
const WHY_INSTALL: Part =
    Part::Why("You get this because you're an admin of the self-hosted install {address}, or you manage billing for it.");
const WHY_ASSIGNED: Part =
    Part::Why("You get this because you assigned one of these runs on {team}.");

/// A billing email: hosted only, its subject the own subject (which may
/// name the team), the same words as its heading.
macro_rules! billing {
    ($id:literal, $subject:literal, [$($param:expr),* $(,)?], [$($part:expr),* $(,)?]) => {
        Template {
            id: $id,
            subject: "a note about CoderHelm billing",
            subject_by: "",
            subjects: &[],
            own_subjects: &[("*", $subject)],
            params: &[$($param),*],
            body: &[Part::Title($subject, ""), $($part),*],
            install_may_send: false,
        }
    };
}

// ── Runs on people's machines ────────────────────────────────────────────

macro_rules! local_digest_params {
    ($($n:literal),*) => {
        &[
            p("team", Kind::Line(80)),
            p("total", Kind::Number),
            p("link", Kind::Link),
            secret("unsubscribe", Kind::Link),
            optional("settings", Kind::Link),
            newer("what", Kind::OneOf(LOCAL_LIST_WHAT)),
            $(
                optional(concat!("item", $n, "_title"), Kind::Line(200)),
                optional(concat!("item", $n, "_repo"), Kind::Line(100)),
                optional(concat!("item", $n, "_link"), Kind::Link),
            )*
        ]
    };
}

/// What a list of a person's runs is: the ones that wait for them, or the
/// daily digest they turned on.
pub const LOCAL_LIST_WHAT: &[&str] = &["waiting", "daily"];

/// What the email about one run asks for.
pub const LOCAL_MOMENT_WHAT: &[&str] = &["answer", "approval", "you", "stopped", "test"];

/// The person's runs, each a ticket key and a fixed line, never a title or
/// code.
const LOCAL_DIGEST_ITEMS: Items = Items {
    heading: "Your runs",
    prefix: "item",
    max: LIST_MAX,
    by_repo: false,
    why: &[],
    total: "total",
    more: "link",
    none: "",
    count_only: "",
    legacy: "",
    legacy_lead: "",
    extras: false,
};

/// Why a person gets a voyage's daily digest.
pub const VOYAGE_DIGEST_REASON: &[&str] = &["owner", "chosen"];

macro_rules! voyage_digest_params {
    ($($n:literal),*) => {
        &[
            p("voyage", Kind::Line(120)),
            p("date", Kind::Line(40)),
            p("likely", Kind::Line(40)),
            optional("p80", Kind::Line(40)),
            optional("moved", Kind::Line(200)),
            p("merged", Kind::Number),
            p("total", Kind::Number),
            p("tokens", Kind::Line(20)),
            optional("tokens_yesterday", Kind::Line(20)),
            optional("budget", Kind::Line(20)),
            optional("laptop_tokens", Kind::Line(20)),
            p("needs", Kind::Number),
            p("stuck", Kind::Number),
            p("since", Kind::Number),
            p("reason", Kind::OneOf(VOYAGE_DIGEST_REASON)),
            p("link", Kind::Link),
            secret("unsubscribe", Kind::Link),
            optional("settings", Kind::Link),
            $(
                optional(concat!("need", $n, "_title"), Kind::Line(200)),
                optional(concat!("need", $n, "_repo"), Kind::Line(100)),
                optional(concat!("need", $n, "_link"), Kind::Link),
                optional(concat!("need", $n, "_note"), Kind::Line(300)),
                optional(concat!("need", $n, "_pull"), Kind::PullLink),
                optional(concat!("stuck", $n, "_title"), Kind::Line(200)),
                optional(concat!("stuck", $n, "_repo"), Kind::Line(100)),
                optional(concat!("stuck", $n, "_link"), Kind::Link),
                optional(concat!("stuck", $n, "_note"), Kind::Line(300)),
                optional(concat!("stuck", $n, "_pull"), Kind::PullLink),
                optional(concat!("since", $n, "_title"), Kind::Line(200)),
                optional(concat!("since", $n, "_repo"), Kind::Line(100)),
                optional(concat!("since", $n, "_link"), Kind::Link),
            )*
        ]
    };
}

const fn voyage_list(
    heading: &'static str,
    prefix: &'static str,
    total: &'static str,
    none: &'static str,
    extras: bool,
) -> Items {
    Items {
        heading,
        prefix,
        max: LIST_MAX,
        by_repo: false,
        why: &[],
        total,
        more: "link",
        none,
        count_only: "",
        legacy: "",
        legacy_lead: "",
        extras,
    }
}

const VOYAGE_NEEDS: Items =
    voyage_list("Needs you", "need", "needs", "Nothing waits on you.", true);
const VOYAGE_STUCK: Items = voyage_list("Stuck", "stuck", "stuck", "", true);
const VOYAGE_SINCE: Items = voyage_list(
    "Since yesterday",
    "since",
    "since",
    "Nothing changed since yesterday.",
    false,
);

macro_rules! voyage_weekly_params {
    ($($n:literal),*) => {
        &[
            p("voyage", Kind::Line(120)),
            p("week", Kind::Line(60)),
            p("likely", Kind::Line(40)),
            optional("p80", Kind::Line(40)),
            p("merged", Kind::Number),
            p("total", Kind::Number),
            p("merged_week", Kind::Number),
            p("needs", Kind::Number),
            p("link", Kind::Link),
            secret("unsubscribe", Kind::Link),
            optional("settings", Kind::Link),
            $(
                optional(concat!("need", $n, "_title"), Kind::Line(200)),
                optional(concat!("need", $n, "_repo"), Kind::Line(100)),
                optional(concat!("need", $n, "_link"), Kind::Link),
                optional(concat!("need", $n, "_note"), Kind::Line(300)),
                optional(concat!("need", $n, "_pull"), Kind::PullLink),
                optional(concat!("merged", $n, "_title"), Kind::Line(200)),
                optional(concat!("merged", $n, "_repo"), Kind::Line(100)),
                optional(concat!("merged", $n, "_link"), Kind::Link),
            )*
        ]
    };
}

const VOYAGE_WEEK_NEEDS: Items = voyage_list(
    "Waiting on someone",
    "need",
    "needs",
    "Nothing is waiting on anyone.",
    true,
);
/// Why a voyage assignment email is sent.
pub const VOYAGE_ASSIGNMENT_KIND: &[&str] = &["asked", "declined"];

macro_rules! voyage_assignment_params {
    ($($n:literal),*) => {
        &[
            p("voyage", Kind::Line(120)),
            p("headline", Kind::Line(160)),
            p("line", Kind::Line(300)),
            p("kind", Kind::OneOf(VOYAGE_ASSIGNMENT_KIND)),
            p("count", Kind::Number),
            p("link", Kind::Link),
            secret("unsubscribe", Kind::Link),
            optional("settings", Kind::Link),
            $(
                optional(concat!("item", $n, "_title"), Kind::Line(200)),
                optional(concat!("item", $n, "_repo"), Kind::Line(100)),
                optional(concat!("item", $n, "_link"), Kind::Link),
                optional(concat!("item", $n, "_note"), Kind::Line(300)),
                optional(concat!("item", $n, "_pull"), Kind::PullLink),
            )*
        ]
    };
}

const VOYAGE_ASSIGN_ITEMS: Items = voyage_list("The items", "item", "count", "", true);

const VOYAGE_WEEK_MERGED: Items =
    voyage_list("Merged this week", "merged", "merged_week", "", false);

pub const TEMPLATES: &[Template] = &[
    Template {
        id: "test_email",
        subject: "test email, delivery works",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[],
        body: &[
            Part::Para("This is a test email from your CoderHelm install. It arrived, so email works: run results, invites and update notices will come the same way."),
            Part::Facts(&[("Install", "{install}")]),
            Part::Para("Nothing to do. An admin sent it with Send test email in Setup."),
        ],
        install_may_send: true,
    },
    Template {
        id: "team_invite",
        subject: "you're invited to join a team",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[
            p("team", Kind::Line(80)),
            p("inviter", Kind::Line(80)),
            p("role", Kind::OneOf(&["viewer", "member", "billing", "admin", "owner"])),
            p("link", Kind::Link),
        ],
        body: &[
            Part::Case(
                "role",
                &[
                    ("viewer", &[Part::Para("{inviter} invited you to join the {team} team on CoderHelm as a viewer.")]),
                    ("member", &[Part::Para("{inviter} invited you to join the {team} team on CoderHelm as a member.")]),
                    ("billing", &[Part::Para("{inviter} invited you to join the {team} team on CoderHelm to look after billing.")]),
                    ("admin", &[Part::Para("{inviter} invited you to join the {team} team on CoderHelm as an admin.")]),
                    ("owner", &[Part::Para("{inviter} invited you to join the {team} team on CoderHelm as an owner.")]),
                ],
            ),
            Part::Para("Accept to create your account, or sign in, and join. If you weren't expecting this, ignore it: nothing happens until you accept."),
            Part::Button("Accept the invite", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "welcome",
        subject: "your account is ready",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[p("link", Kind::Link)],
        body: &[
            Part::Para("Your CoderHelm account is ready."),
            Part::Facts(&[("Install", "{install}")]),
            Part::Para("Next: connect a repository in Settings, Repositories, then assign CoderHelm a ticket. It opens a pull request and keeps working on it through review."),
            Part::Button("Open CoderHelm", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "plugin_approval",
        subject: "a plugin draft is waiting for your approval",
        subject_by: "",
        subjects: &[],
        own_subjects: &[("*", "Approve or reject: {title}")],
        params: &[
            p("plugin", Kind::Line(80)),
            p("title", Kind::Line(200)),
            p("excerpt", Kind::Text(1200)),
            p("version", Kind::Number),
            secret("approve_link", Kind::Link),
            p("review_link", Kind::Link),
        ],
        body: &[
            Part::Para("A draft from the {plugin} plugin waits for your approval before it publishes."),
            Part::Facts(&[("Draft", "{title}"), ("Version", "{version}")]),
            Part::Quote("What it says", "excerpt"),
            Part::Para("Approve or reject this exact version. The link works for three days and only for you; nothing is published until someone other than the requester approves it."),
            Part::Button("Approve or reject", "approve_link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "skill_run_result",
        subject: "a scheduled skill run ended",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[
            p("skill", Kind::Line(120)),
            p("outcome", Kind::Text(1500)),
            p("run_link", Kind::Link),
        ],
        body: &[
            Part::Para("The scheduled run of the {skill} skill ended."),
            Part::Quote("How it went", "outcome"),
            Part::Para("Its report and every file it made are on the run's page."),
            Part::Button("Open the run", "run_link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "auto_task_off",
        subject: "an automatic task was turned off",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[
            p("task", Kind::Line(80)),
            p("why", Kind::Text(300)),
            p("link", Kind::Link),
        ],
        body: &[
            Part::Para("CoderHelm turned off the automatic task {task}."),
            Part::Quote("Why", "why"),
            Part::Para("It starts nothing until someone turns it on again."),
            Part::Button("Open the task", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "local_run",
        subject: "news on a ticket running on your machine",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[
            p("ticket", Kind::Line(40)),
            p("what", Kind::Line(200)),
            p("link", Kind::Link),
        ],
        body: &[
            Part::Para("{ticket}: {what}."),
            Part::Para("The run's page says what happened and what you can do next."),
            Part::Button("Open the run", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "local_runs_link",
        subject: "set up runs on your computer",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[p("link", Kind::Link)],
        body: &[
            Part::Para("You asked for the link to run your CoderHelm tickets on your own computer."),
            Part::Para("Open it on the computer you code on: it shows the one command that installs CoderHelm there."),
            Part::Button("Open the setup page", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "local_runs_ask",
        subject: "a teammate asks to run tickets on their own machine",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[p("person", Kind::Line(80)), p("link", Kind::Link)],
        body: &[
            Part::Para("{person} asks to run their CoderHelm tickets on their own machine, with their own Claude."),
            Part::Para("Your team's local runs policy decides who may. CoderHelm still plans each ticket, checks the work again and opens the pull request."),
            Part::Button("Open local runs settings", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "knowledge_signin",
        subject: "a knowledge source needs signing in again",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[
            p("source", Kind::Line(80)),
            p("problem", Kind::Text(300)),
            p("link", Kind::Link),
        ],
        body: &[
            Part::Para("CoderHelm can't read the {source} knowledge source any more, so it stopped syncing. Work goes on without what it holds until someone signs in again."),
            Part::Quote("What went wrong", "problem"),
            Part::Para("Open the source in Settings, Knowledge and sign in again. The next sync picks up where it stopped."),
            Part::Button("Sign in again", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "reward_check",
        // Sent only when a change CoderHelm took credit for went wrong
        // (`worker::passes::earned`): it leads with that change.
        subject: "weekly check: {held} of {checked} changes were fine",
        subject_by: "lead",
        subjects: &[
            ("reverted", "a change was reverted (#{lead_pr})"),
            ("incident", "a change caused an incident (#{lead_pr})"),
            ("closed", "a change was closed as wrong (#{lead_pr})"),
            ("several", "{bad} changes went wrong this week"),
        ],
        own_subjects: &[
            ("reverted", "A CoderHelm change was reverted: {chk1_title}"),
            ("incident", "A CoderHelm change caused an incident: {chk1_title}"),
            ("closed", "A CoderHelm change was closed as wrong: {chk1_title}"),
            ("several", "{bad} CoderHelm changes went wrong this week"),
        ],
        params: check_params!("1", "2", "3", "4", "5", "6", "7", "8"),
        body: &[
            Part::Preview("{summary}"),
            Part::Case(
                "lead",
                &[
                    ("reverted", &[Part::Title("A change was reverted", "{team}")]),
                    ("incident", &[Part::Title("A change caused an incident", "{team}")]),
                    ("closed", &[Part::Title("A change was closed as wrong", "{team}")]),
                    ("several", &[Part::Title("{bad} changes went wrong", "{team}")]),
                    ("*", &[Part::Title("This week's check of CoderHelm's changes", "{team}")]),
                ],
            ),
            Part::Problems(&CHECK_PROBLEMS),
            Part::Case(
                "lead",
                &[
                    ("several", &[Part::Button("Review these changes", "link")]),
                    ("*", &[Part::Button("Open the run", "link")]),
                ],
            ),
            Part::Why("You get this because you're an admin of {team}. It comes only when a change CoderHelm made went wrong."),
        ],
        install_may_send: true,
    },
    Template {
        id: "reward_frozen",
        subject: "agents are back on their standard budget",
        subject_by: "",
        subjects: &[],
        own_subjects: &[("*", "CoderHelm is back on its standard budget")],
        params: check_params!("1", "2", "3", "4", "5", "6", "7", "8"),
        body: &[
            Part::Preview("{reason}"),
            Part::Title("CoderHelm is back on its standard budget", "{team}"),
            Part::Para("{reason}"),
            Part::Para("Every agent keeps working, on its standard budget, until fewer of its changes go wrong, or an admin lifts the hold."),
            Part::Problems(&CHECK_PROBLEMS),
            Part::Button("Review and lift the hold", "link"),
            Part::Why("You get this because you're an admin of {team}."),
        ],
        install_may_send: true,
    },
    Template {
        id: "token_warning",
        subject: "{pct}% of the monthly token limit used",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[
            p("limit_name", Kind::Line(40)),
            p("month", Kind::Line(20)),
            p("used", Kind::Line(20)),
            p("limit", Kind::Line(20)),
            p("pct", Kind::Number),
            p("pace", Kind::Text(300)),
            p("link", Kind::Link),
        ],
        body: &[
            Part::Para("Your team has used {pct}% of its monthly {limit_name} limit for {month}."),
            Part::Facts(&[("Used", "{used}"), ("Limit", "{limit}"), ("Month", "{month}")]),
            Part::Para("{pace}"),
            Part::Para("To keep runs going now, an admin raises the limit in Settings, Usage."),
            Part::Button("See usage", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "token_limit_reached",
        subject: "monthly token limit reached, new work waits",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[
            p("limit_name", Kind::Line(40)),
            p("month", Kind::Line(20)),
            p("used", Kind::Line(20)),
            p("limit", Kind::Line(20)),
            p("link", Kind::Link),
        ],
        body: &[
            Part::Para("Your team reached its monthly {limit_name} limit for {month}. Runs pause with their work kept and go on by themselves when the month turns or an admin raises the limit."),
            Part::Facts(&[("Used", "{used}"), ("Limit", "{limit}"), ("Month", "{month}")]),
            Part::Para("To go on now, an admin raises the limit in Settings, Usage."),
            Part::Button("See usage", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "support_update",
        subject: "news on a support ticket",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[
            p("ticket", Kind::Line(200)),
            p("note", Kind::Text(2000)),
            p("link", Kind::Link),
        ],
        body: &[
            Part::Para("There is news on the support ticket \"{ticket}\"."),
            Part::Quote("The update", "note"),
            Part::Para("Reply or follow it from the ticket page."),
            Part::Button("Open the ticket", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "whats_new",
        subject: "what's new since the last email",
        subject_by: "",
        subjects: &[("*", "{headline}")],
        own_subjects: &[("*", "{headline}")],
        params: whats_new_params!(1, 2, 3, 4, 5, 6, 7, 8, 9, 10),
        body: &[
            Part::Preview("{lead}"),
            Part::Title("{headline}", "New in CoderHelm since {since}"),
            Part::Items(&WHATS_NEW_ITEMS),
            Part::Case(
                "on_latest",
                &[
                    ("yes", &[Part::Note("This install runs {current}, the newest release. Checked {checked_at}.", "", "")]),
                    ("no", &[Part::Note("This install runs {current}, and {newest} is ready to install. Checked {checked_at}.", "Update now", "update_link")]),
                    ("*", &[Part::Note("Checked {checked_at}.", "Open Settings, System", "link")]),
                ],
            ),
            Part::Why("You get this because you're an admin of the CoderHelm install at {install}."),
            Part::FooterLink("Change how often it comes, or turn it off", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "update_notice",
        subject: "an update notice",
        subject_by: "what",
        subjects: &[
            ("available", "{version} is available"),
            ("succeeded", "updated to {version}"),
            ("failed", "update to {version} failed"),
            ("rolled_back", "update to {version} rolled back"),
            ("blocked", "update to {version} needs your OK"),
            ("domain_live", "the new address is live"),
            ("domain_failed", "the address change failed"),
            ("domain_removed", "back on the AWS address"),
            ("review", "update to {version} needs your OK"),
            ("digest", "what's new, up to {version}"),
        ],
        own_subjects: &[],
        params: UPDATE_PARAMS,
        body: &[Part::Case(
            "what",
            &[
                (
                    "available",
                    &[
                        Part::Para("CoderHelm {version} is out, and this install can move to it."),
                        Part::Facts(&[
                            ("Install", "{install}"),
                            ("Running now", "{current}"),
                            ("New release", "{version}"),
                            ("Not applied yet because", "{waiting}"),
                            ("Checked", "{checked_at}"),
                        ]),
                        Part::Case("major", &[("yes", &[Part::Para("This is a major release. Read its notes before you update.")])]),
                        Part::Para("To update, open Settings, then System, and press Update now. The release notes say what changed."),
                        Part::Button("Open Settings, System", "link"),
                        Part::Button("Read the release notes", "notes_link"),
                    ],
                ),
                (
                    "blocked",
                    &[
                        Part::Para("This install won't update to {version} until someone fixes what the update check found. Nothing has changed yet."),
                        Part::Facts(&[
                            ("Install", "{install}"),
                            ("Running now", "{current}"),
                            ("Waiting to install", "{version}"),
                            ("Checked", "{checked_at}"),
                        ]),
                        Part::Quote("Why it's blocked", "reason"),
                        Part::Quote("What to do", "action"),
                        Part::Para("Once it is fixed, open Settings, then System, then Update readiness, and press Check again. Once it passes, press Update now to {version}. The check also runs by itself every day, and with automatic updates on the update then goes ahead on its own."),
                        Part::Para("From a terminal, see what fails and how to fix it:"),
                        Part::Command(cli!("doctor")),
                        Part::Button("Open Update readiness", "link"),
                        Part::Button("Read the release notes", "notes_link"),
                    ],
                ),
                (
                    "succeeded",
                    &[
                        Part::Para("This install finished updating to {version}."),
                        Part::Facts(&[
                            ("Install", "{install}"),
                            ("Updated from", "{current}"),
                            ("Now running", "{version}"),
                            ("Finished", "{checked_at}"),
                        ]),
                        Part::Quote("Notes from the update", "reason"),
                        Part::Para("Nothing to do. The release notes say what changed."),
                        Part::Button("Open Settings, System", "link"),
                        Part::Button("Read the release notes", "notes_link"),
                    ],
                ),
                (
                    "failed",
                    &[
                        Part::Para("The update to {version} failed."),
                        Part::Facts(&[
                            ("Install", "{install}"),
                            ("Was running", "{current}"),
                            ("Tried to install", "{version}"),
                            ("Failed", "{checked_at}"),
                        ]),
                        Part::Quote("What went wrong", "reason"),
                        Part::Quote("What to do", "action"),
                        Part::Para("Open Settings, then System, then Update history for the full log. Fix what it shows, then press Update now to try again. From a terminal:"),
                        Part::Command(cli!("doctor")),
                        Part::Button("Open Settings, System", "link"),
                        Part::Button("Read the release notes", "notes_link"),
                    ],
                ),
                (
                    "rolled_back",
                    &[
                        Part::Para("This install tried {version}, found it unhealthy, and went back to the release it ran before."),
                        Part::Facts(&[
                            ("Install", "{install}"),
                            ("Running now", "{current}"),
                            ("Tried", "{version}"),
                            ("Rolled back", "{checked_at}"),
                        ]),
                        Part::Quote("What went wrong", "reason"),
                        Part::Quote("What to do", "action"),
                        Part::Para("Open Settings, then System, then Update history for the full log. Fix what it shows, then press Update now to try again. From a terminal:"),
                        Part::Command(cli!("doctor")),
                        Part::Button("Open Settings, System", "link"),
                        Part::Button("Read the release notes", "notes_link"),
                    ],
                ),
                (
                    "review",
                    &[
                        Part::Para("An update to {version} is prepared and waits for an admin's OK. Nothing has changed yet."),
                        Part::Facts(&[
                            ("Install", "{install}"),
                            ("Running now", "{current}"),
                            ("Waiting to install", "{version}"),
                            ("Waiting since", "{waiting}"),
                            ("Checked", "{checked_at}"),
                        ]),
                        Part::Quote("Why it waits", "reason"),
                        Part::Quote("What to do", "action"),
                        Part::Button("Open Settings, System", "link"),
                        Part::Button("Read the release notes", "notes_link"),
                    ],
                ),
                (
                    "digest",
                    &[
                        Part::Para("What's new in CoderHelm since the last summary."),
                        Part::Facts(&[
                            ("Install", "{install}"),
                            ("Running now", "{current}"),
                            ("Newest release", "{version}"),
                            ("Checked", "{checked_at}"),
                        ]),
                        Part::Quote("Releases", "notes"),
                        Part::Case(
                            "on_latest",
                            &[
                                ("yes", &[Part::Para("This install runs the newest release. Nothing to do.")]),
                                ("no", &[Part::Para("This install isn't on the newest release yet. Settings, System shows the release notes and Update now.")]),
                            ],
                        ),
                        Part::Button("Open Settings, System", "link"),
                    ],
                ),
                (
                    "domain_live",
                    &[
                        Part::Para("This install now answers on its new address. Tell your team to sign in there from now on."),
                        Part::Facts(&[("Install", "{install}"), ("Changed", "{checked_at}")]),
                        Part::Button("Open Settings, System", "link"),
                    ],
                ),
                (
                    "domain_failed",
                    &[
                        Part::Para("This install couldn't change its address, so it still answers on the old one."),
                        Part::Facts(&[("Install", "{install}"), ("Tried", "{checked_at}")]),
                        Part::Quote("What went wrong", "reason"),
                        Part::Para("Open Settings, then System, then Domain to see the DNS records and certificate it waits for. Fix them and try again."),
                        Part::Button("Open Settings, System", "link"),
                    ],
                ),
                (
                    "domain_removed",
                    &[
                        Part::Para("This install is back on its AWS address. People sign in there from now on."),
                        Part::Facts(&[("Install", "{install}"), ("Changed", "{checked_at}")]),
                        Part::Button("Open Settings, System", "link"),
                    ],
                ),
            ],
        )],
        install_may_send: true,
    },
    Template {
        id: "weekly_summary",
        subject: "your week: {merged} merged, {runs} runs",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: weekly_params!("1", "2", "3", "4", "5"),
        body: &[
            Part::Preview("{waiting} waiting on someone · {merged} merged · {runs|run|runs} finished"),
            Part::Title("Your week with CoderHelm", "{team} · {period}"),
            Part::Para("{merged|pull request|pull requests} merged, {runs|run|runs} finished and {reviews|review|reviews} written."),
            Part::Items(&WEEKLY_NEEDS),
            Part::Stats(
                &[
                    ("Pull requests merged", "merged", "prev_merged"),
                    ("Runs finished", "runs", "prev_runs"),
                    ("Reviews written", "reviews", "prev_reviews"),
                ],
                "last week",
            ),
            Part::Items(&WEEKLY_MERGED),
            Part::Button("Open CoderHelm", "link"),
            Part::Why("You get this every Monday because weekly summaries are on for your account on this install."),
            Part::FooterLink("Email settings", "settings"),
            Part::FooterLink("Unsubscribe", "unsubscribe"),
        ],
        install_may_send: true,
    },
    Template {
        id: "local_digest",
        subject: "your runs this morning",
        subject_by: "what",
        subjects: &[("waiting", "{total} runs need you")],
        own_subjects: &[],
        params: local_digest_params!("1", "2", "3", "4", "5"),
        body: &[
            Part::Case(
                "what",
                &[
                    ("waiting", &[
                        Part::Preview("They wait for you before they go on"),
                        Part::Status("wait", "Waiting for you"),
                        Part::Title("{total} runs need you", ""),
                        Part::Para("They wait for you before they go on."),
                        Part::Items(&LOCAL_DIGEST_ITEMS),
                        Part::Button("See what they need", "link"),
                        Part::Why("CoderHelm emails you only when a run needs you and you haven't seen it, and never more than twice a day."),
                    ]),
                    // `team` is the day here ("Monday 14 December").
                    ("*", &[
                        Part::Preview("{total|run|runs} to look at"),
                        Part::Title("{total|run|runs} to look at", "{team}"),
                        Part::Items(&LOCAL_DIGEST_ITEMS),
                        Part::Button("Open CoderHelm", "link"),
                        Part::Why("You get this because you turned the daily digest on in your notification settings."),
                    ]),
                ],
            ),
            Part::FooterLink("Notification choices", "settings"),
            Part::FooterLink("Unsubscribe", "unsubscribe"),
        ],
        install_may_send: true,
    },
    Template {
        id: "voyage_digest",
        subject: "your voyage today: {merged} of {total} merged",
        subject_by: "",
        subjects: &[],
        own_subjects: &[("*", "{voyage}: daily digest")],
        params: voyage_digest_params!("1", "2", "3", "4", "5"),
        body: &[
            Part::Preview("Likely done {likely} · {needs|thing needs|things need} you"),
            Part::Title("Likely done {likely}", "{voyage} · your daily voyage digest · {date}"),
            Part::Para("{moved}"),
            Part::Para("8 in 10 by {p80}. {merged} of {total} merged."),
            Part::Items(&VOYAGE_NEEDS),
            Part::Items(&VOYAGE_STUCK),
            Part::Items(&VOYAGE_SINCE),
            Part::Facts(&[
                ("Tokens yesterday", "{tokens_yesterday}"),
                ("Tokens so far", "{tokens}"),
                ("Budget", "{budget} tokens"),
                ("On laptops", "{laptop_tokens}, on people's own Claude plans"),
            ]),
            Part::Button("Open the voyage", "link"),
            Part::Case(
                "reason",
                &[
                    ("owner", &[Part::Why("You get this because you own this voyage. Change it in the voyage's Settings, Notifications.")]),
                    ("*", &[Part::Why("You get this because the voyage's owner added you to its daily digest. They can change it in the voyage's Settings, Notifications.")]),
                ],
            ),
            Part::FooterLink("Notification settings", "settings"),
            Part::FooterLink("Unsubscribe", "unsubscribe"),
        ],
        install_may_send: true,
    },
    Template {
        id: "voyage_weekly",
        subject: "your voyage this week: {merged} of {total} merged",
        subject_by: "",
        subjects: &[],
        own_subjects: &[("*", "{voyage}: the week")],
        params: voyage_weekly_params!("1", "2", "3", "4", "5"),
        body: &[
            Part::Preview("Likely done {likely} · {merged_week} merged this week"),
            Part::Title("Likely done {likely}", "{voyage} · {week}"),
            Part::Para("8 in 10 by {p80}. {merged} of {total} merged, {merged_week} of them this week."),
            Part::Items(&VOYAGE_WEEK_NEEDS),
            Part::Items(&VOYAGE_WEEK_MERGED),
            Part::Button("Open the voyage", "link"),
            Part::Why("You get this every Monday because you are on this voyage and weekly summaries are on for your account."),
            Part::FooterLink("Email settings", "settings"),
            Part::FooterLink("Unsubscribe", "unsubscribe"),
        ],
        install_may_send: true,
    },
    Template {
        id: "voyage_assignment",
        subject: "voyage items need your answer",
        subject_by: "",
        subjects: &[],
        own_subjects: &[("*", "{voyage}: {headline}")],
        params: voyage_assignment_params!("1", "2", "3", "4", "5"),
        body: &[
            Part::Preview("{line}"),
            Part::Title("{headline}", "{voyage}"),
            Part::Para("{line}"),
            Part::Items(&VOYAGE_ASSIGN_ITEMS),
            Part::Button("Answer in CoderHelm", "link"),
            Part::Case(
                "kind",
                &[
                    ("asked", &[Part::Why("You get this because a teammate gave you items in this voyage. Nothing of yours runs until you accept, and your machine settings still decide where and when.")]),
                    ("*", &[Part::Why("You get this because you gave this item to a teammate in this voyage.")]),
                ],
            ),
            Part::FooterLink("Notification settings", "settings"),
            Part::FooterLink("Unsubscribe", "unsubscribe"),
        ],
        install_may_send: true,
    },
    Template {
        id: "local_moment",
        subject: "a run needs you",
        subject_by: "what",
        subjects: &[
            ("answer", "{key} needs your answer"),
            ("approval", "{key} needs your approval"),
            ("you", "{key} needs you"),
            ("stopped", "{key} stopped and needs you"),
            ("test", "a test email"),
        ],
        own_subjects: &[],
        params: &[
            p("ticket", Kind::Line(60)),
            p("line", Kind::Line(200)),
            p("link", Kind::Link),
            secret("unsubscribe", Kind::Link),
            optional("settings", Kind::Link),
            newer("key", Kind::Key),
            newer("what", Kind::OneOf(LOCAL_MOMENT_WHAT)),
            newer("headline", Kind::Line(80)),
        ],
        body: &[
            Part::Preview("{line}"),
            Part::Case(
                "what",
                &[
                    ("stopped", &[Part::Status("bad", "Stopped")]),
                    ("test", &[]),
                    ("*", &[Part::Status("wait", "Waiting for you")]),
                ],
            ),
            Part::Title("{headline}", ""),
            Part::Para("{line}."),
            Part::Case(
                "what",
                &[
                    ("answer", &[Part::Button("Answer it", "link")]),
                    ("approval", &[Part::Button("Answer it", "link")]),
                    ("test", &[Part::Button("Open notification settings", "link")]),
                    ("*", &[Part::Button("Open the run", "link")]),
                ],
            ),
            Part::Why("CoderHelm emails you only when a run needs you and you haven't seen it, and never more than twice a day."),
            Part::FooterLink("Notification choices", "settings"),
            Part::FooterLink("Unsubscribe", "unsubscribe"),
        ],
        install_may_send: true,
    },
    Template {
        id: "token_spend",
        // The headline names the feature and the dollars in the body; a
        // subject names only values that cannot carry words.
        subject: "a feature's token spend needs a look",
        subject_by: "",
        subjects: &[],
        own_subjects: &[("*", "{headline}")],
        params: &[
            p("headline", Kind::Line(120)),
            p("detail", Kind::Text(500)),
            p("link", Kind::Link),
        ],
        body: &[
            Part::Title("{headline}", ""),
            Part::Para("{detail}"),
            Part::Para("Where tokens went, on the Token limits page, lists the runs and pull requests behind it. An admin can set the feature's daily limit there, or resume it for the day."),
            Part::Button("See where tokens went", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "webhook_disabled",
        subject: "a webhook endpoint was turned off after {days} days of failures",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        // No endpoint URL or host: the address can carry a secret, and
        // the relay never needs it.
        params: &[p("days", Kind::Number), p("link", Kind::Link)],
        body: &[
            Part::Para("Every delivery to one of your team's webhook endpoints failed for {days} days, so CoderHelm stopped sending to it."),
            Part::Para("Open Settings, Webhooks to see the endpoint's last errors. Fix the receiving side, turn the endpoint back on, then replay what it missed."),
            Part::Button("Open Webhooks", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "two_factor_lockout",
        subject: "two-factor sign-in paused for {minutes} minutes",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        // No name or address: the install's own SES email carries those.
        params: &[p("minutes", Kind::Number), p("link", Kind::Link)],
        body: &[
            Part::Para("Two-factor sign-in was paused for {minutes} minutes for someone in your organization after too many wrong codes."),
            Part::Para("If they lost their phone, check it's really them, then reset their two-factor sign-in in Settings, Sign-in. If it wasn't them, someone may know their password: ask them to change it."),
            Part::Button("Open Settings", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "two_factor_required",
        subject: "two-factor sign-in is now required",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        // No team or admin name: the install's own SES email carries those.
        params: &[p("link", Kind::Link)],
        body: &[
            Part::Para("An admin now requires two-factor sign-in for you."),
            Part::Para("The next time you sign in, you'll set up an authenticator app on your phone first (it takes about a minute); nothing else works until then. You can do it now instead."),
            Part::Button("Set it up now", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "okta_domain_failing",
        subject: "an Okta email domain failed its DNS check",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        // No team name: the install's own SES email carries it.
        // No domain name: a name in an email reads as a link to it.
        params: &[p("until", Kind::Line(40)), p("link", Kind::Link)],
        body: &[
            Part::Para("The DNS record that proves one of your team's Okta email domains is gone."),
            Part::Para("Okta sign-in is required, so CoderHelm keeps the domain until {until} and people can still sign in. Add the TXT record back, then choose Verify domains in Settings, Sign-in rules. If it is still gone then, the domain is released."),
            Part::Button("Open Sign-in rules", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "okta_domain_released",
        subject: "an Okta email domain was released",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[p("reason", Kind::Line(240)), p("link", Kind::Link)],
        body: &[
            // Why: its record is gone, it stayed gone past the grace
            // period, or another team proved the domain meanwhile.
            Part::Para("{reason}"),
            Part::Para("People at it can't sign in with Okta until you add the TXT record back and choose Verify domains in Settings, Sign-in rules."),
            Part::Button("Open Sign-in rules", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "sso_recovered",
        subject: "Require single sign-on was turned off",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        // Who did it is fixed text: no parameter may claim to be support.
        params: &[p("provider", Kind::Line(40)), p("link", Kind::Link)],
        body: &[
            Part::Para("Require single sign-on ({provider}) was turned off for your team from outside the product: by CoderHelm support after verifying an owner, or on a self-hosted install with its recovery script. Your audit log says who and why."),
            Part::Para("People can sign in again the usual ways. When {provider} works again, an owner turns the rule back on in Settings, Sign-in rules. If nobody at your team asked for this, contact CoderHelm support now."),
            Part::Button("Open Sign-in rules", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "sso_claim_issued",
        subject: "a single sign-on claim link was issued",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        // No member named: an address in an email reads as a link.
        params: &[p("actor", Kind::Line(80)), p("provider", Kind::Line(40)), p("link", Kind::Link)],
        body: &[
            Part::Para("{actor} made a one-time link for a member of your team to link their {provider} account and sign in. It works once, for 72 hours."),
            Part::Para("The audit log says who it is for. If you didn't expect this, revoke it in Settings, Sign-in rules."),
            Part::Button("Open Sign-in rules", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "sso_claim_used",
        subject: "a single sign-on claim link was used",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[p("provider", Kind::Line(40)), p("link", Kind::Link)],
        body: &[
            Part::Para("A member of your team used their one-time link: their {provider} account is now linked and they signed in."),
            Part::Para("The audit log says who. If you didn't expect this, check Settings, Team."),
            Part::Button("Open Sign-in rules", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "two_factor_reset",
        subject: "your two-factor sign-in was reset",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[p("link", Kind::Link)],
        body: &[
            Part::Para("An admin reset your two-factor sign-in. You'll set it up again at your next sign-in."),
            Part::Para("If you didn't ask for this, tell your admins and change your password now."),
            Part::Button("Open Security settings", "link"),
        ],
        install_may_send: true,
    },
    Template {
        id: "two_factor_changed",
        subject: "your authenticator app was changed",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[p("link", Kind::Link)],
        body: &[
            Part::Para("The authenticator app for your two-factor sign-in was changed. Your old app no longer works."),
            Part::Para("If you didn't do this, tell your admins and change your password now."),
            Part::Button("Open Security settings", "link"),
        ],
        install_may_send: true,
    },
    // The relay's own notice to an install's admins. Installs can't ask for it.
    Template {
        id: "relay_paused",
        subject: "CoderHelm paused email for your install",
        subject_by: "",
        subjects: &[],
        own_subjects: &[],
        params: &[p("reason", Kind::OneOf(&["bounces", "complaints"]))],
        body: &[
            Part::Para("CoderHelm stopped sending email for your self-hosted install because too many recent emails {reason}."),
            Part::Para("Check the recipients in Settings, Emails and remove addresses that bounce, then ask CoderHelm to resume. Or switch the install to its own Amazon SES in the same place."),
        ],
        install_may_send: false,
    },
    // ── Billing (hosted only; never sent by or for an install) ──────────
    //
    // Written by the hosted deployment with `render_own`, from
    // `billing::mail`. Their subject is the own subject; the relay subject
    // is a fixed line no install can ask for. Red (`bad`) only for what
    // went wrong, amber (`wait`) for what waits on the reader.
    billing!(
        "subscription_started",
        "You're on CoderHelm Team",
        [TEAM, p("amount", Kind::Line(20)), p("card", Kind::Line(60)), p("plan", Kind::Line(40)),
         optional("next_date", Kind::Line(40)), optional("next_amount", Kind::Line(20)),
         optional("invoice", Kind::Line(40)), LINK, PREFS],
        [
            Part::Preview("{team} is on Team from today."),
            Part::Para("{team} is on Team from today: unlimited repositories, runs and reviews. We charged {amount} to {card}."),
            Part::Facts(&[("Plan", "{plan}"), ("Next charge", "{next_amount} plus tax on {next_date}"), ("Invoice", "{invoice}")]),
            Part::Button("See billing", "link"),
            WHY_BILLING,
            FOOTER_PREFS,
        ]
    ),
    billing!(
        "payment_receipt",
        "Receipt for CoderHelm Team, {date}",
        [TEAM, p("date", Kind::Line(40)), p("total", Kind::Line(20)), p("card", Kind::Line(60)),
         p("period", Kind::Line(60)), optional("subtotal", Kind::Line(20)), optional("tax", Kind::Line(40)),
         optional("invoice", Kind::Line(40)), LINK, PREFS],
        [
            Part::Para("We charged {total} to {card} for Team, {period}."),
            Part::Facts(&[("Subtotal", "{subtotal}"), ("Tax", "{tax}"), ("Total", "{total}"), ("Invoice", "{invoice}")]),
            Part::Button("Download invoice", "link"),
            WHY_BILLING,
            FOOTER_PREFS,
        ]
    ),
    billing!(
        "annual_renewal_upcoming",
        "Your CoderHelm Team plan renews on {day}",
        [TEAM, p("day", Kind::Line(20)), p("date", Kind::Line(40)), p("amount", Kind::Line(20)),
         p("card", Kind::Line(60)), LINK],
        [
            Part::Para("{team}'s annual Team plan renews on {date} for {amount} plus tax, charged to {card}."),
            Part::Para("To change or cancel, do it before then. Nothing to do if it should renew."),
            Part::Button("Review billing", "link"),
            WHY_BILLING,
        ]
    ),
    billing!(
        "payment_failed",
        "Payment for CoderHelm Team didn't go through",
        [TEAM, p("amount", Kind::Line(20)), p("card", Kind::Line(60)), p("why", Kind::Line(120)),
         optional("retry_date", Kind::Line(40)), LINK],
        [
            Part::Status("wait", "Payment failed"),
            Part::Para("We couldn't charge {card} for {amount}: {why}"),
            Part::Para("We'll try again on {retry_date}. Team keeps running for {team} for now."),
            Part::Para("Update the card and we'll pay the invoice with it right away."),
            Part::Button("Update card", "link"),
            WHY_BILLING,
        ]
    ),
    billing!(
        "payment_failed_reminder",
        "Reminder: CoderHelm Team payment still failing",
        [TEAM, p("amount", Kind::Line(20)), p("card", Kind::Line(60)), p("attempts", Kind::Number),
         p("pause_date", Kind::Line(40)), LINK],
        [
            Part::Status("wait", "Payment still failing"),
            Part::Para("We've tried {attempts|time|times} to charge {amount} to {card}. Team pauses for {team} on {pause_date} if it isn't paid."),
            Part::Para("Paused means new work follows the Free plan's limits. Nothing is deleted."),
            Part::Button("Update card", "link"),
            WHY_ADMIN,
        ]
    ),
    billing!(
        "payment_failed_final",
        "CoderHelm Team pauses in {days|day|days}",
        [TEAM, p("days", Kind::Number), p("amount", Kind::Line(20)), p("pause_date", Kind::Line(40)), LINK],
        [
            Part::Status("bad", "Team pauses on {pause_date}"),
            Part::Para("Unless the {amount} invoice is paid by {pause_date}, {team} moves to the Free plan's limits. Nothing is deleted."),
            Part::Button("Pay now", "link"),
            WHY_ADMIN,
        ]
    ),
    billing!(
        "team_restricted",
        "CoderHelm Team is paused for {team}",
        [TEAM, p("amount", Kind::Line(20)), p("restore_by", Kind::Line(40)), LINK],
        [
            Part::Status("bad", "Team paused"),
            Part::Para("The {amount} invoice wasn't paid, so new work follows the Free plan's limits. Pay by {restore_by} to restore Team at once."),
            Part::Para("Nothing is deleted, and work already running finishes. Paused days aren't billed: paying starts a new period that day."),
            Part::Button("Pay {amount}", "link"),
            WHY_ADMIN,
        ]
    ),
    billing!(
        "payment_recovered",
        "Thanks, payment received",
        [TEAM, optional("amount", Kind::Line(20)), optional("card", Kind::Line(60)),
         optional("invoice", Kind::Line(40)), LINK],
        [
            Part::Para("Team is running normally for {team}."),
            Part::Facts(&[("Paid", "{amount}"), ("Card", "{card}"), ("Invoice", "{invoice}")]),
            Part::Button("See billing", "link"),
            WHY_BILLING,
        ]
    ),
    billing!(
        "payment_action_required",
        "Your bank wants to confirm a CoderHelm payment",
        [TEAM, p("amount", Kind::Line(20)), LINK],
        [
            Part::Status("wait", "Waiting on you"),
            Part::Para("Confirm the {amount} payment so Team keeps running for {team}."),
            Part::Para("Banks ask for this now and then. It takes a moment in your bank's app or with a code they send you."),
            Part::Button("Confirm payment", "link"),
            WHY_BILLING,
        ]
    ),
    billing!(
        "card_expiring",
        "Your card for CoderHelm expires soon",
        [TEAM, p("card", Kind::Line(60)), p("expires", Kind::Line(40)), optional("next_date", Kind::Line(40)), LINK],
        [
            Part::Status("wait", "Card expiring"),
            Part::Para("{card} expires at the end of {expires}."),
            Part::Para("The next charge for {team} is on {next_date}. Update the card before then so Team keeps running."),
            Part::Button("Update card", "link"),
            WHY_BILLING,
        ]
    ),
    billing!(
        "card_changed",
        "Card for CoderHelm changed",
        [TEAM, p("card", Kind::Line(60)), optional("actor", Kind::Line(80)), LINK],
        [
            Part::Para("The card for {team}'s plan is now {card}."),
            Part::Para("Changed by {actor}."),
            Part::Para("If this wasn't you or someone you know, contact support."),
            Part::Button("See billing", "link"),
            WHY_BILLING,
        ]
    ),
    billing!(
        "cancel_scheduled",
        "Team ends on {day}",
        [TEAM, p("day", Kind::Line(20)), p("date", Kind::Line(40)), LINK, PREFS],
        [
            Part::Para("{team} keeps Team until {date}, then moves to the Free plan. Nothing is deleted."),
            Part::Para("Changed your mind? Keep Team any time before then."),
            Part::Button("Keep Team", "link"),
            WHY_BILLING,
            FOOTER_PREFS,
        ]
    ),
    billing!(
        "cancel_undone",
        "Team will keep renewing",
        [TEAM, p("date", Kind::Line(40)), LINK, PREFS],
        [
            Part::Para("{team}'s Team plan renews on {date}."),
            Part::Button("See billing", "link"),
            WHY_BILLING,
            FOOTER_PREFS,
        ]
    ),
    billing!(
        "subscription_ended",
        "{team} is on the Free plan now",
        [TEAM, p("date", Kind::Line(40)), p("repos", Kind::Number), p("runs", Kind::Number),
         p("reviews", Kind::Number), optional("kept", Kind::Line(200)), LINK, PREFS],
        [
            Part::Para("Team ended on {date}. Free: {repos} repositories, {runs} runs and {reviews} reviews a month. Nothing is deleted."),
            Part::Facts(&[("Kept on", "{kept}")]),
            Part::Button("Upgrade again", "link"),
            WHY_BILLING,
            FOOTER_PREFS,
        ]
    ),
    billing!(
        "subscription_ended_unpaid",
        "Team ended for {team}",
        [TEAM, p("invoice_date", Kind::Line(40)), LINK],
        [
            Part::Para("The {invoice_date} invoice wasn't paid, so Team ended. The invoice is written off. {team} is on the Free plan."),
            Part::Para("Nothing is deleted. Upgrading again starts Team the day you pay."),
            Part::Button("Upgrade again", "link"),
            WHY_BILLING,
        ]
    ),
    Template {
        id: "plan_changed",
        subject: "a note about CoderHelm billing",
        subject_by: "change",
        subjects: &[
            ("to_annual", "your plan is now annual"),
            ("to_monthly", "your plan moves to monthly"),
        ],
        own_subjects: &[
            ("to_annual", "{team} is now on Team, annual"),
            ("to_monthly", "{team} moves to monthly on {day}"),
        ],
        params: &[
            TEAM,
            p("change", Kind::OneOf(&["to_annual", "to_monthly"])),
            optional("day", Kind::Line(20)),
            optional("date", Kind::Line(40)),
            optional("amount", Kind::Line(20)),
            optional("card", Kind::Line(60)),
            optional("next_date", Kind::Line(40)),
            optional("next_amount", Kind::Line(20)),
            LINK,
            PREFS,
        ],
        body: &[
            Part::Case(
                "change",
                &[
                    (
                        "to_annual",
                        &[
                            Part::Title("{team} is now on Team, annual", ""),
                            Part::Para("{team} is on Team, annual, from today. We charged {amount} to {card}, with the unused part of the month credited."),
                            Part::Facts(&[("Next charge", "{next_amount} plus tax on {next_date}")]),
                        ],
                    ),
                    (
                        "to_monthly",
                        &[
                            Part::Title("{team} moves to monthly on {day}", ""),
                            Part::Para("{team} stays on annual until {date}, then moves to Team, monthly at {next_amount} a month plus tax."),
                            Part::Para("Changed your mind? Stay on annual from the Billing page any time before then."),
                        ],
                    ),
                ],
            ),
            Part::Button("See billing", "link"),
            WHY_BILLING,
            FOOTER_PREFS,
        ],
        install_may_send: false,
    },
    billing!(
        "plan_changed_by_staff",
        "Your CoderHelm plan changed",
        [TEAM, p("plan", Kind::Line(40)), optional("reason", Kind::Text(500)), LINK],
        [
            Part::Para("CoderHelm staff moved {team} to {plan}."),
            Part::Quote("Why", "reason"),
            Part::Para("Questions? Reply to this email or open a support ticket."),
            Part::Button("See billing", "link"),
            WHY_BILLING,
        ]
    ),
    billing!(
        "refund_issued",
        "Refund of {amount} from CoderHelm",
        [TEAM, p("amount", Kind::Line(20)), p("card", Kind::Line(60)), optional("invoice", Kind::Line(40)), LINK],
        [
            Part::Para("We refunded {amount} to {card}. It can take 5 to 10 days to show on your statement."),
            Part::Facts(&[("Invoice", "{invoice}")]),
            Part::Button("Download credit note", "link"),
            WHY_BILLING,
        ]
    ),
    billing!(
        "dispute_opened",
        "A CoderHelm charge was disputed",
        [TEAM, p("amount", Kind::Line(20)), LINK],
        [
            Part::Status("bad", "Charge disputed"),
            Part::Para("Your bank told us you disputed a {amount} charge from CoderHelm. While it's open, {team} is on the Free plan."),
            Part::Para("If this was a mistake, reply to this email or open a support ticket and we'll sort it out with you. Nothing is deleted."),
            Part::Button("Contact support", "link"),
            WHY_ADMIN,
        ]
    ),
    Template {
        id: "free_limit_near",
        subject: "a note about CoderHelm billing",
        subject_by: "kind",
        subjects: &[
            ("runs", "most of this month's runs are used"),
            ("reviews", "most of this month's reviews are used"),
            ("build_minutes", "most of this month's build minutes are used"),
        ],
        own_subjects: &[
            ("runs", "{team} has used {used} of {limit} runs this month"),
            ("reviews", "{team} has used {used} of {limit} pull request reviews this month"),
            ("build_minutes", "{team} has used {used} of {limit} build minutes this month"),
        ],
        params: &[
            TEAM,
            p("kind", Kind::OneOf(LIMIT_KINDS)),
            p("used", Kind::Number),
            p("limit", Kind::Number),
            p("reset", Kind::Line(60)),
            LINK,
        ],
        body: &[
            Part::Status("wait", "Free plan, {used} of {limit}"),
            Part::Case(
                "kind",
                &[
                    ("runs", &[
                        Part::Title("{team} has used {used} of {limit} runs this month", ""),
                        Part::Para("Runs reset on {reset}. Team has no limits."),
                    ]),
                    ("reviews", &[
                        Part::Title("{team} has used {used} of {limit} pull request reviews this month", ""),
                        Part::Para("Reviews reset on {reset}. A review counts when it starts, once per pull request a month. Team has no limits."),
                    ]),
                    ("build_minutes", &[
                        Part::Title("{team} has used {used} of {limit} build minutes this month", ""),
                        Part::Para("Build minutes reset on {reset}. Team has no limits."),
                    ]),
                ],
            ),
            Part::Button("Upgrade to Team", "link"),
            WHY_BILLING,
        ],
        install_may_send: false,
    },
    Template {
        id: "free_limit_reached",
        subject: "a note about CoderHelm billing",
        subject_by: "kind",
        subjects: &[
            ("runs", "this month's runs are used"),
            ("reviews", "this month's reviews are used"),
            ("build_minutes", "this month's build minutes are used"),
        ],
        own_subjects: &[
            ("runs", "{team} reached the Free plan's {limit} runs"),
            ("reviews", "{team} reached the Free plan's {limit} reviews"),
            ("build_minutes", "{team} reached the Free plan's {limit} build minutes"),
        ],
        params: &[
            TEAM,
            p("kind", Kind::OneOf(LIMIT_KINDS)),
            p("limit", Kind::Number),
            p("reset", Kind::Line(60)),
            LINK,
        ],
        body: &[
            Part::Status("bad", "Free plan limit reached"),
            Part::Case(
                "kind",
                &[
                    ("runs", &[
                        Part::Title("{team} reached the Free plan's {limit} runs", ""),
                        Part::Para("New runs wait until {reset}. Work already running finishes; nothing is lost."),
                    ]),
                    ("reviews", &[
                        Part::Title("{team} reached the Free plan's {limit} reviews", ""),
                        Part::Para("New pull requests aren't reviewed until {reset}. Each gets a neutral \"Review skipped\" check, which never blocks a merge."),
                    ]),
                    ("build_minutes", &[
                        Part::Title("{team} reached the Free plan's {limit} build minutes", ""),
                        Part::Para("Runs that need a build wait until {reset}. Nothing is lost."),
                    ]),
                ],
            ),
            Part::Para("On Team, everything waiting starts right away."),
            Part::Button("Upgrade to Team", "link"),
            WHY_BILLING,
        ],
        install_may_send: false,
    },
    billing!(
        "billing_email_changed",
        "Billing email for CoderHelm changed",
        [TEAM, optional("actor", Kind::Line(80))],
        [
            Part::Para("Invoices and billing emails for {team} now go to a new billing email address. Its owner gets this email too."),
            Part::Para("Changed by {actor}."),
            Part::Para("If this wasn't you or someone you know, contact support."),
            WHY_BILLING,
        ]
    ),
    billing!(
        "invoice_copy",
        "Invoice {invoice} from CoderHelm",
        [TEAM, p("invoice", Kind::Line(40)), p("amount", Kind::Line(20)), optional("period", Kind::Line(60)),
         p("status", Kind::Line(40)), LINK],
        [
            Part::Para("Here is invoice {invoice} for {team}, as asked."),
            Part::Facts(&[("Amount", "{amount}"), ("Period", "{period}"), ("Status", "{status}")]),
            Part::Button("Download invoice", "link"),
            WHY_BILLING,
        ]
    ),
    billing!(
        "relay_free_started",
        "CoderHelm's relay is free until {day} for {address}",
        [p("address", Kind::Line(120)), p("day", Kind::Line(20)), p("date", Kind::Line(40)), LINK],
        [
            Part::Para("The self-hosted install {address} started using CoderHelm's relay. It's free until {date}."),
            Part::Para("After that, the relay is $19 a month per install plus tax, or included when the team that pays for it is on Team."),
            Part::Button("Set up billing", "link"),
            WHY_INSTALL,
        ]
    ),
    billing!(
        "relay_billing_needed",
        "Set up billing for CoderHelm's relay by {day}",
        [p("address", Kind::Line(120)), p("day", Kind::Line(20)), p("date", Kind::Line(40)), LINK],
        [
            Part::Status("wait", "Free month ends {day}"),
            Part::Para("Without it, GitHub events, tokens and email through CoderHelm stop for {address} on {date}. Everything else keeps working."),
            Part::Button("Set up billing", "link"),
            WHY_INSTALL,
        ]
    ),
    billing!(
        "relay_stopped",
        "CoderHelm's relay stopped for {address}",
        [p("address", Kind::Line(120)), optional("address_until", Kind::Line(40)), LINK],
        [
            Part::Status("bad", "Relay stopped"),
            Part::Para("Billing for CoderHelm's relay isn't set up, so these parts stopped for {address}. Everything else on the install keeps working, and each part can move to your own:"),
            Part::Facts(&[
                ("GitHub", "Events and tokens: use your own GitHub App in Settings, System, Hybrid"),
                ("Jira", "Your own Jira app, or a plain Jira webhook"),
                ("Sign-ins", "Notion, Confluence and Google Drive: register your own app for each"),
                ("Email", "Send through your own Amazon SES in Settings, System, Emails"),
                ("Address", "Your CoderHelm address works until {address_until}; then use your own domain or the CloudFront address"),
            ]),
            Part::Button("Set up billing", "link"),
            WHY_INSTALL,
        ]
    ),
    billing!(
        "relay_address_ending",
        "The CoderHelm address for {address} stops on {date}",
        [p("address", Kind::Line(120)), p("date", Kind::Line(40)), LINK],
        [
            Part::Status("wait", "Address stops soon"),
            Part::Para("CoderHelm's relay isn't paid for {address}, so on {date} its CoderHelm address shows a holding page instead of the install. The install itself keeps working at its CloudFront address, and on your own domain."),
            Part::Para("Set up billing before then and nothing changes. After it, the name stays yours for 60 more days."),
            Part::Button("Set up billing", "link"),
            WHY_INSTALL,
        ]
    ),
    billing!(
        "relay_address_releasing",
        "The CoderHelm address for {address} is released on {date}",
        [p("address", Kind::Line(120)), p("date", Kind::Line(40)), LINK],
        [
            Part::Status("bad", "Address released soon"),
            Part::Para("CoderHelm's relay for {address} has been unpaid for 90 days, so its CoderHelm address is released on {date}. After that, someone else can claim the name."),
            Part::Para("Set up billing before then to keep it. The install itself keeps working at its CloudFront address, and on your own domain."),
            Part::Button("Set up billing", "link"),
            WHY_INSTALL,
        ]
    ),
    billing!(
        "relay_linked",
        "{address}'s relay is paid by {team}",
        [TEAM, p("address", Kind::Line(120)), p("how", Kind::OneOf(&["included", "paid"])), LINK, PREFS],
        [
            Part::Case("how", &[
                ("included", &[Part::Para("CoderHelm's relay for the self-hosted install {address} is included with {team}'s Team plan. Nothing more to pay.")]),
                ("paid", &[Part::Para("{team} now pays for CoderHelm's relay for the self-hosted install {address}: $19 a month plus tax.")]),
            ]),
            Part::Para("To stop, choose Stop paying for this install on the Billing page."),
            Part::Button("See billing", "link"),
            WHY_BILLING,
            FOOTER_PREFS,
        ]
    ),
    billing!(
        "relay_payment_warning",
        "Payment problem for CoderHelm's relay on {address}",
        [TEAM, p("address", Kind::Line(120)), p("date", Kind::Line(40)), LINK],
        [
            Part::Status("wait", "Payment problem"),
            Part::Para("{team}'s Team payment didn't go through. The relay keeps working for {address} until {date}; after that it stops unless the invoice is paid."),
            Part::Para("Ask whoever manages billing for {team} on CoderHelm to pay it. Nothing else on the install changes."),
            Part::Button("See relay billing", "link"),
            WHY_INSTALL,
        ]
    ),
    billing!(
        "vat_id_unverified",
        "Your VAT number couldn't be verified",
        [TEAM, p("vat", Kind::Line(40)), LINK],
        [
            Part::Status("wait", "Check your VAT number"),
            Part::Para("The tax authority couldn't verify {vat} for {team}. Update it so invoices stay correct."),
            Part::Button("Update tax ID", "link"),
            WHY_BILLING,
        ]
    ),
    billing!(
        "free_waiting_runs",
        "Runs still waiting from last month",
        [TEAM, LINK],
        [
            Part::Para("Runs assigned last month waited more than 7 days on {team}'s Free plan limit, so they didn't start by themselves when the month turned."),
            Part::Para("Start or cancel each from its run page. Nothing is lost."),
            Part::Button("Review waiting runs", "link"),
            WHY_ASSIGNED,
        ]
    ),
    billing!(
        "relay_restored",
        "CoderHelm's relay is back for {address}",
        [p("address", Kind::Line(120)), optional("held", Kind::Line(200))],
        [
            Part::Para("Billing is set up, so GitHub events, tokens and email through CoderHelm work again for {address}."),
            Part::Para("{held}"),
            WHY_INSTALL,
        ]
    ),
    billing!(
        "model_key_refused",
        "Anthropic refused CoderHelm's calls for {team}",
        [TEAM, p("provider_message", Kind::Line(200)), LINK],
        [
            Part::Status("bad", "Model calls refused"),
            Part::Para("Your Anthropic account refused CoderHelm's calls for {team}:"),
            Part::Para("{provider_message}"),
            Part::Para("Runs are paused and resume by themselves when it works again. CoderHelm checks every 15 minutes, and right away when a key is saved. This is between {team} and Anthropic: your CoderHelm plan is unchanged."),
            Part::Button("Check your key", "link"),
            WHY_MODEL_KEY,
        ]
    ),
];

pub fn get(id: &str) -> Option<&'static Template> {
    TEMPLATES.iter().find(|t| t.id == id)
}

/// Why a request was refused. `code()` is what the install's Deliveries
/// page explains.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    UnknownTemplate,
    NotForInstalls,
    UnknownParam(String),
    MissingParam(String),
    BadParam(String),
    TooLong(String),
    LinkNotOwnHost(String),
    Reserved(String),
}

impl Refusal {
    pub fn code(&self) -> &'static str {
        match self {
            Self::UnknownTemplate => "unknown_template",
            Self::NotForInstalls => "template_not_allowed",
            Self::UnknownParam(_) => "unknown_param",
            Self::MissingParam(_) => "missing_param",
            Self::BadParam(_) => "bad_param",
            Self::TooLong(_) => "param_too_long",
            Self::LinkNotOwnHost(_) => "link_not_own_host",
            Self::Reserved(_) => "param_reserved",
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::UnknownTemplate => "No such email template.".into(),
            Self::NotForInstalls => "Installs can't send this template.".into(),
            Self::UnknownParam(n) => format!("The template has no parameter {n}."),
            Self::MissingParam(n) => format!("The parameter {n} is required."),
            Self::BadParam(n) => format!("The parameter {n} has the wrong type."),
            Self::TooLong(n) => format!("The parameter {n} is too long."),
            Self::LinkNotOwnHost(n) => {
                format!("The link {n} must point at this install's own verified address.")
            }
            Self::Reserved(n) => {
                format!("The parameter {n} uses wording reserved for CoderHelm itself.")
            }
        }
    }
}

/// Checked parameter values, ready to render.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Values(pub BTreeMap<String, String>);

impl Values {
    pub fn get(&self, k: &str) -> &str {
        self.0.get(k).map(String::as_str).unwrap_or("")
    }
}

/// The parameters with every secret one taken out (for logs and previews).
pub fn without_secrets(t: &Template, params: &Map<String, Value>) -> Map<String, Value> {
    params
        .iter()
        .filter(|(k, _)| t.params.iter().any(|p| p.name == k.as_str() && !p.secret))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// Wording a parameter may not use: it would read as CoderHelm itself
/// speaking (support, security, billing), not as the install.
const RESERVED_PHRASES: &[&str] = &[
    "coderhelm support",
    "coderhelm security",
    "coderhelm team",
    "coderhelm staff",
    "coderhelm billing",
    "coderhelm trust",
    "coderhelm admin",
    "from coderhelm",
    "coderhelm account",
];

fn squash(s: &str) -> String {
    let mut out = String::new();
    let mut last_space = true;
    for c in s.chars() {
        let c = c.to_ascii_lowercase();
        if c.is_ascii_alphanumeric() {
            out.push(c);
            last_space = false;
        } else if !last_space {
            out.push(' ');
            last_space = true;
        }
    }
    out.trim().to_string()
}

pub fn uses_reserved_wording(s: &str) -> bool {
    let sq = squash(s);
    // "Coder Helm" and "Coder-Helm" read the same. // brand-spelling: allow: look-alikes
    let joined = sq.replace("coder helm", "coderhelm");
    RESERVED_PHRASES.iter().any(|p| joined.contains(p))
}

/// Every top-level domain (IANA's list, `tlds.txt`, refreshed with the
/// version line at its top): any of them turns a word into a link in mail
/// apps.
const IANA_TLDS: &str = include_str!("tlds.txt");

/// File extensions that are also country domains, left out so PR titles keep
/// their file names.
const FILE_EXTENSION_TLDS: &[&str] = &["md", "rs", "py", "sh"];

fn is_tld(tld: &str) -> bool {
    !FILE_EXTENSION_TLDS.contains(&tld)
        && IANA_TLDS
            .lines()
            .filter(|l| !l.starts_with('#'))
            .any(|l| l.trim() == tld)
}

/// Dots mail apps also read as dots: ideographic (U+3002), full-width
/// (U+FF0E) and half-width ideographic (U+FF61).
fn ascii_dots(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            '\u{3002}' | '\u{FF0E}' | '\u{FF61}' => '.',
            c => c,
        })
        .collect()
}

const LINK_REMOVED: &str = "[link removed]";

fn looks_like_link(token: &str) -> bool {
    let t = token.trim_matches(|c: char| {
        !c.is_alphanumeric()
            && !matches!(
                c,
                '/' | ':' | '@' | '.' | '-' | '\u{3002}' | '\u{FF0E}' | '\u{FF61}'
            )
    });
    if t.is_empty() {
        return false;
    }
    let lower = ascii_dots(&t.to_lowercase());
    // `hxxp://`, `hxxps[:]//`: a defanged link a reader puts back together.
    if lower.contains("://") || lower.starts_with("www.") || lower.contains("hxxp") {
        return true;
    }
    for scheme in [
        "javascript:",
        "data:",
        "mailto:",
        "tel:",
        "vbscript:",
        "file:",
        "sms:",
    ] {
        if lower.contains(scheme) {
            return true;
        }
    }
    // An address (`someone@host.tld`).
    if let Some((_, host)) = lower.split_once('@') {
        if host.contains('.') {
            return true;
        }
    }
    let host = lower
        .split(['/', '?', '#'])
        .next()
        .unwrap_or("")
        .trim_end_matches('.');
    if !host.contains('.') {
        return false;
    }
    // A host written with letters from another alphabet.
    if !host.is_ascii() {
        return true;
    }
    // An IP address.
    if host.split('.').count() == 4 && host.split('.').all(|o| o.parse::<u8>().is_ok()) {
        return true;
    }
    let tld = host.rsplit('.').next().unwrap_or("");
    let labels_ok = host
        .split('.')
        .all(|l| !l.is_empty() && l.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'));
    labels_ok && is_tld(tld)
}

/// Plain text with every link-looking word taken out, and no control
/// characters. `one_line` also turns line breaks into spaces.
pub fn plain(s: &str, one_line: bool) -> String {
    let mut lines = Vec::new();
    for line in s.lines() {
        let words: Vec<String> = line
            .split_whitespace()
            .map(|w| {
                let w: String = w.chars().filter(|c| !c.is_control()).collect();
                // Bidirectional overrides and zero-width characters hide
                // what a word says.
                let w: String = w
                    .chars()
                    .filter(|c| {
                        !matches!(
                            *c,
                            '\u{200B}'..='\u{200F}' | '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}' | '\u{FEFF}'
                        )
                    })
                    .collect();
                if looks_like_link(&w) {
                    LINK_REMOVED.to_string()
                } else {
                    w
                }
            })
            .collect();
        lines.push(words.join(" "));
    }
    if one_line {
        lines.join(" ").trim().to_string()
    } else {
        lines.join("\n").trim().to_string()
    }
}

/// Whether `link` is an `https://` link to one of `own_hosts`, with no
/// user, password or port.
/// A link parameter as it may go out: on the install's own hosts, with no
/// whitespace or control character (the URL parser drops tabs and newlines
/// silently, so such a link would pass the host check yet put free text,
/// with a link of its own, in the plain-text part), and in its parsed form,
/// never the input as written.
fn link_value(link: &str, own_hosts: &[String]) -> Option<String> {
    if link.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return None;
    }
    if !link_on_own_host(link, own_hosts) {
        return None;
    }
    url::Url::parse(link).ok().map(|u| u.to_string())
}

pub fn link_on_own_host(link: &str, own_hosts: &[String]) -> bool {
    let Ok(u) = url::Url::parse(link) else {
        return false;
    };
    if u.scheme() != "https" || !u.username().is_empty() || u.password().is_some() {
        return false;
    }
    if u.port().is_some() {
        return false;
    }
    let Some(host) = u.host_str() else {
        return false;
    };
    let host = host.to_ascii_lowercase();
    own_hosts
        .iter()
        .any(|h| !h.is_empty() && h.eq_ignore_ascii_case(&host))
}

fn as_text(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

/// Checks a request's parameters against its template. `own_hosts` are
/// the install's verified addresses (its CloudFront host and its name).
pub fn check(
    template_id: &str,
    params: &Map<String, Value>,
    own_hosts: &[String],
    from_install: bool,
) -> Result<(&'static Template, Values), Refusal> {
    let t = get(template_id).ok_or(Refusal::UnknownTemplate)?;
    if from_install && !t.install_may_send {
        return Err(Refusal::NotForInstalls);
    }
    if let Some(k) = params.keys().find(|k| {
        !t.params
            .iter()
            .any(|p| p.name == k.as_str() && !(from_install && p.filled))
    }) {
        return Err(Refusal::UnknownParam(k.clone()));
    }
    let mut out = BTreeMap::new();
    for spec in t.params {
        let Some(raw) = params.get(spec.name).filter(|v| !v.is_null()) else {
            if spec.required {
                return Err(Refusal::MissingParam(spec.name.into()));
            }
            continue;
        };
        let bad = || Refusal::BadParam(spec.name.into());
        let value = match spec.kind {
            Kind::Line(max) | Kind::Text(max) => {
                let s = raw.as_str().ok_or_else(bad)?;
                if s.chars().count() > max {
                    return Err(Refusal::TooLong(spec.name.into()));
                }
                let clean = plain(s, matches!(spec.kind, Kind::Line(_)));
                if uses_reserved_wording(&clean) {
                    return Err(Refusal::Reserved(spec.name.into()));
                }
                clean
            }
            Kind::Number => {
                let s = as_text(raw).ok_or_else(bad)?;
                if s.is_empty() || s.len() > 12 || !s.chars().all(|c| c.is_ascii_digit()) {
                    return Err(bad());
                }
                s
            }
            Kind::Version => {
                let s = raw.as_str().ok_or_else(bad)?;
                let ok = !s.is_empty()
                    && s.len() <= 40
                    && s.chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-' || c == '+')
                    && s.chars().any(|c| c.is_ascii_digit())
                    && !looks_like_link(s);
                if !ok {
                    return Err(bad());
                }
                s.to_string()
            }
            Kind::Key => {
                let s = raw.as_str().ok_or_else(bad)?;
                if !ticket_key(s) {
                    return Err(bad());
                }
                s.to_string()
            }
            Kind::OneOf(words) => {
                let s = raw.as_str().ok_or_else(bad)?;
                if !words.contains(&s) {
                    return Err(bad());
                }
                s.to_string()
            }
            Kind::Link => {
                let s = raw.as_str().ok_or_else(bad)?;
                if s.len() > 2048 {
                    return Err(Refusal::TooLong(spec.name.into()));
                }
                link_value(s, own_hosts).ok_or_else(|| Refusal::LinkNotOwnHost(spec.name.into()))?
            }
            Kind::PullLink => {
                let s = raw.as_str().ok_or_else(bad)?;
                if !is_pull_link(s) {
                    return Err(bad());
                }
                s.to_string()
            }
            Kind::Ids(max) => {
                let s = raw.as_str().ok_or_else(bad)?;
                let ids: Vec<&str> = s.split(',').map(str::trim).collect();
                let id_ok = |id: &str| {
                    !id.is_empty()
                        && id.len() <= 80
                        && id
                            .chars()
                            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
                };
                if ids.len() > max {
                    return Err(Refusal::TooLong(spec.name.into()));
                }
                if !ids.iter().all(|id| id_ok(id)) {
                    return Err(bad());
                }
                ids.join(",")
            }
        };
        out.insert(spec.name.to_string(), value);
    }
    Ok((t, Values(out)))
}

/// Whether `s` is exactly the address of a GitHub pull request.
pub fn is_pull_link(s: &str) -> bool {
    let Some(rest) = s.strip_prefix("https://github.com/") else {
        return false;
    };
    let parts: Vec<&str> = rest.split('/').collect();
    let name = |p: &str| {
        !p.is_empty()
            && p.len() <= 100
            && p.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
    };
    parts.len() == 4
        && name(parts[0])
        && name(parts[1])
        && parts[2] == "pull"
        && !parts[3].is_empty()
        && parts[3].len() <= 9
        && parts[3].chars().all(|c| c.is_ascii_digit())
}

/// Cuts text to at most `max` characters (the install side, before it asks).
pub fn fit(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// Like [`fit`], but a cut text ends on a whole word (titles in a list).
pub fn fit_words(s: &str, max: usize) -> String {
    let s = s.trim();
    if s.chars().count() <= max {
        return s.to_string();
    }
    let head: String = s.chars().take(max.saturating_sub(1)).collect();
    let cut = match head.rsplit_once(char::is_whitespace) {
        Some((words, _)) if !words.trim().is_empty() => words.trim_end().to_string(),
        _ => head,
    };
    format!("{cut}…")
}

/// The parameters an older relay knows: everything but the ones marked
/// [`Param::newer`]. An install sends this when the relay refuses a newer
/// parameter, so a summary still goes out in the older form.
pub fn without_newer(t: &Template, params: &Map<String, Value>) -> Map<String, Value> {
    params
        .iter()
        .filter(|(k, _)| t.params.iter().any(|p| p.name == k.as_str() && !p.newer))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// A written email.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rendered {
    pub subject: String,
    pub text: String,
    pub html: String,
}

pub fn escape(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for c in v.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

/// One `{...}` slot's value: `{name}` is the parameter, and
/// `{name|one|many}` is a count with its word ("1 run", "3 runs").
fn slot_value(slot: &str, v: &Values) -> String {
    let mut bits = slot.split('|');
    let name = bits.next().unwrap_or("");
    let value = v.get(name);
    match (bits.next(), bits.next()) {
        (Some(one), Some(many)) => {
            format!("{value} {}", if value == "1" { one } else { many })
        }
        _ => value.to_string(),
    }
}

fn fill(pattern: &str, v: &Values, html: bool) -> String {
    let mut out = String::new();
    let mut rest = pattern;
    let esc = |s: &str| if html { escape(s) } else { s.to_string() };
    while let Some(start) = rest.find('{') {
        out.push_str(&esc(&rest[..start]));
        let after = &rest[start + 1..];
        let Some(end) = after.find('}') else {
            out.push_str(&rest[start..]);
            return out;
        };
        out.push_str(&esc(&slot_value(&after[..end], v)));
        rest = &after[end + 1..];
    }
    out.push_str(&esc(rest));
    out
}

/// The `{name}`s a piece of text uses (`{name|one|many}` uses `name`).
pub fn slots(text: &str) -> Vec<&str> {
    text.split('{')
        .skip(1)
        .filter_map(|x| x.split_once('}').map(|(n, _)| n))
        .map(|n| n.split('|').next().unwrap_or(""))
        .collect()
}

/// Whether every `{name}` in `text` has a value.
fn complete(text: &str, v: &Values) -> bool {
    slots(text).iter().all(|n| !v.get(n).is_empty())
}

/// The value `{install}` stands for: the install's address.
pub const INSTALL_SLOT: &str = "install";

/// The subject after the install's prefix: the sharper one for the
/// `subject_by` value when every parameter it names is there, else the
/// plain one.
pub fn subject(t: &Template, v: &Values) -> String {
    let value = if t.subject_by.is_empty() {
        ""
    } else {
        v.get(t.subject_by)
    };
    let sharp = t
        .subjects
        .iter()
        .find(|(k, _)| *k == value && *k != "*")
        .filter(|_| !t.subject_by.is_empty())
        .or_else(|| t.subjects.iter().find(|(k, _)| *k == "*"))
        .map(|(_, s)| *s)
        .filter(|s| complete(s, v));
    fill(sharp.unwrap_or(t.subject), v, false)
}

// ── How every relayed email looks ─────────────────────────────────────────
//
// Built the way mail apps need it: tables for layout, every style inline
// (the <style> block only adds dark mode, phone spacing and guards on top),
// a 600px column that narrows on phones, system fonts, no images (the mark
// is text, so nothing breaks with images off), and a hidden preview line.
// Light by default; mail apps that support it get the dark palette from
// `prefers-color-scheme`, and Outlook.com's dark mode (`data-ogsc`,
// `data-ogsb`) gets the same values. Text colors pass AA contrast on both.
//
// One type ramp, nothing between: 24/32 the heading, 16/24 reading text,
// 14/20 details, 12/18 labels and the footer. Red means something went
// wrong; amber, something waits on a person; grey, everything else.

/// The light palette, used inline everywhere.
mod c {
    pub const PAGE: &str = "#f4f4f5";
    pub const CARD: &str = "#ffffff";
    pub const TILE: &str = "#fafafa";
    pub const BORDER: &str = "#e4e4e7";
    pub const T1: &str = "#18181b";
    pub const T2: &str = "#3f3f46";
    pub const T3: &str = "#71717a";
    pub const LINK: &str = "#1d4ed8";
    pub const BLUE: &str = "#2563eb";
    pub const BUTTON: &str = "#2563eb";
    pub const BAR: &str = "#d4d4d8";
    /// Status chips: (background, text). Bad: something went wrong.
    pub const CHIP_BAD: (&str, &str) = ("#fee2e2", "#991b1b");
    /// Something waits on the reader.
    pub const CHIP_WAIT: (&str, &str) = ("#fef3c7", "#92400e");
    /// Anything else.
    pub const CHIP_INFO: (&str, &str) = ("#f4f4f5", "#3f3f46");
    /// The edge of a card for something that went wrong.
    pub const BAD_EDGE: &str = "#dc2626";
}

const FONT: &str = "-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif";
const MONO: &str = "ui-monospace,SFMono-Regular,Menlo,Consolas,'Liberation Mono',monospace";

/// The dark palette by class, for `prefers-color-scheme` and Outlook.com.
const DARK_RULES: &str = ".bg-page{background:#09090b !important}\
.bg-card{background:#18181b !important;border-color:#27272a !important}\
.bg-tile{background:#202024 !important;border-color:#27272a !important}\
.ln{border-color:#27272a !important}\
.t1{color:#f4f4f5 !important}\
.t2{color:#d4d4d8 !important}\
.t3{color:#a1a1aa !important}\
.lk{color:#93c5fd !important}\
.chip-bad{background:#450a0a !important;color:#fecaca !important}\
.chip-wait{background:#422006 !important;color:#fde68a !important}\
.chip-info{background:#27272a !important;color:#d4d4d8 !important}\
.bg-bad{background:#18181b !important;border-color:#3f3f46 !important;border-left-color:#f87171 !important}";

fn style_block() -> String {
    let ogsc: String = DARK_RULES
        .split('}')
        .filter(|r| !r.is_empty())
        .map(|r| {
            let sel = r.split('{').next().unwrap_or("");
            let attr = if sel.starts_with(".bg") || sel.starts_with(".chip") {
                "[data-ogsb]"
            } else {
                "[data-ogsc]"
            };
            format!("{attr} {r}}}")
        })
        .collect();
    format!(
        ":root{{color-scheme:light dark;supported-color-schemes:light dark}}\
body{{margin:0;padding:0;-webkit-text-size-adjust:100%}}\
a[x-apple-data-detectors]{{color:inherit !important;text-decoration:none !important;font:inherit !important}}\
@media (prefers-color-scheme:dark){{{DARK_RULES}}}\
{ogsc}\
@media (max-width:480px){{\
.px{{padding:28px 24px 24px !important}}\
.pg{{padding:16px 8px 24px !important}}\
.stack{{display:block !important;width:100% !important;box-sizing:border-box;margin:0 0 8px}}\
.gap{{display:none !important}}\
}}"
    )
}

fn p_html(inner: &str) -> String {
    format!(
        r#"<p class="t2" style="margin:0 0 16px;font-size:16px;line-height:24px;color:{t2}">{inner}</p>"#,
        t2 = c::T2
    )
}

fn h2_html(text: &str) -> String {
    format!(
        r#"<h2 class="t1" style="margin:0 0 4px;font-family:{FONT};font-size:14px;line-height:20px;font-weight:600;color:{t1}">{}</h2>"#,
        escape(text),
        t1 = c::T1
    )
}

/// A section with space and a hairline above it.
fn section_html(inner: &str) -> String {
    format!(
        r#"<table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" style="width:100%;margin:8px 0 24px"><tr><td class="ln" style="padding:24px 0 0;border-top:1px solid {line}">{inner}</td></tr></table>"#,
        line = c::BORDER
    )
}

/// Line breaks a mail app keeps even where it drops `white-space`.
fn lines_html(s: &str) -> String {
    escape(s).replace('\n', "<br>")
}

fn primary_button(label: &str, url: &str) -> String {
    format!(
        r#"<table role="presentation" cellpadding="0" cellspacing="0" border="0" style="margin:8px 0 4px"><tr><td align="center" bgcolor="{bg}" style="border-radius:8px;background:{bg}"><a href="{url}" style="display:inline-block;padding:12px 24px;font-family:{FONT};font-size:16px;line-height:24px;font-weight:600;color:#ffffff;text-decoration:none;border-radius:8px;white-space:nowrap">{label}</a></td></tr></table>"#,
        bg = c::BUTTON,
        url = escape(url),
        label = escape(label),
    )
}

fn link_html(label: &str, url: &str) -> String {
    format!(
        r#"<a href="{}" class="lk" style="color:{lk};font-weight:600;text-decoration:none">{}</a>"#,
        escape(url),
        escape(label),
        lk = c::LINK
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tone {
    Bad,
    Wait,
    Info,
}

fn chip_html(label: &str, tone: Tone) -> String {
    let ((bg, fg), class) = match tone {
        Tone::Bad => (c::CHIP_BAD, "chip-bad"),
        Tone::Wait => (c::CHIP_WAIT, "chip-wait"),
        Tone::Info => (c::CHIP_INFO, "chip-info"),
    };
    format!(
        r#"<span class="{class}" style="display:inline-block;padding:1px 8px;border-radius:999px;background:{bg};color:{fg};font-size:12px;line-height:18px;font-weight:600;white-space:nowrap">{}</span>"#,
        escape(label)
    )
}

/// What went wrong, one card each, then one line for the rest.
fn write_problems(list: &Problems, v: &Values, out: &mut Out) {
    let button = v.get("link");
    let mut html = String::new();
    let mut text = Vec::new();
    let mut shown = 0;
    for i in 1..=list.max {
        let get = |f: &str| v.get(&format!("{}{i}_{f}", list.prefix)).to_string();
        let title = get("title");
        let why = get("why");
        let Some((_, label)) = list.what.iter().find(|(k, _)| *k == why) else {
            // Fine, or an older install's item without a kind: not listed.
            continue;
        };
        if title.is_empty() {
            continue;
        }
        shown += 1;
        let (repo, run, pull, note) = (get("repo"), get("link"), get("pull"), get("note"));
        let did = list
            .did
            .iter()
            .find(|(k, _)| *k == why)
            .map(|(_, d)| *d)
            .unwrap_or("");
        let target = if pull.is_empty() { &run } else { &pull };
        let title_html = if target.is_empty() {
            format!(
                r#"<span class="t1" style="color:{t1};font-size:16px;line-height:24px;font-weight:600">{}</span>"#,
                escape(&title),
                t1 = c::T1
            )
        } else {
            format!(
                r#"<a href="{}" class="t1" style="color:{t1};font-size:16px;line-height:24px;font-weight:600;text-decoration:none">{}</a>"#,
                escape(target),
                escape(&title),
                t1 = c::T1,
            )
        };
        let mut head = chip_html(label, Tone::Bad);
        if !repo.is_empty() {
            head.push_str(&format!(
                r#"&nbsp;&nbsp;<span class="t3" style="font-size:14px;line-height:20px;color:{t3}">{}</span>"#,
                escape(&repo),
                t3 = c::T3
            ));
        }
        let line = |s: &str, top: u8, cls: &str, color: &str| {
            format!(
                r#"<div class="{cls}" style="margin-top:{top}px;font-size:14px;line-height:20px;color:{color}">{s}</div>"#
            )
        };
        let mut body = format!(
            r#"<div style="font-size:12px;line-height:18px">{head}</div><div style="margin-top:8px">{title_html}</div>"#
        );
        if !note.is_empty() {
            body.push_str(&line(&escape(&note), 4, "t2", c::T2));
        }
        if !did.is_empty() {
            body.push_str(&line(&escape(did), 12, "t3", c::T3));
        }
        // Its run, unless the button already opens it.
        let own_link = !run.is_empty() && run != button;
        if own_link {
            body.push_str(&format!(
                r#"<div style="margin-top:12px;font-size:14px;line-height:20px">{}</div>"#,
                link_html("Open the run", &run)
            ));
        }
        html.push_str(&format!(
            r#"<table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" style="width:100%;margin:0 0 16px;border-collapse:separate"><tr><td class="bg-bad" style="padding:20px 20px 20px 18px;border:1px solid {border};border-left:4px solid {edge};border-radius:8px;word-break:break-word">{body}</td></tr></table>"#,
            border = c::BORDER,
            edge = c::BAD_EDGE,
        ));
        let mut t = vec![format!("{} ({label})", title)];
        if !repo.is_empty() {
            t.push(repo.clone());
        }
        if !note.is_empty() {
            t.push(note.clone());
        }
        if !did.is_empty() {
            t.push(did.to_string());
        }
        if !pull.is_empty() {
            t.push(format!("On GitHub: {pull}"));
        }
        if own_link {
            t.push(format!("Open the run: {run}"));
        }
        text.push(t.join("\n"));
    }
    if shown == 0 {
        return;
    }
    let fine: u64 = v.get(list.fine).parse().unwrap_or(0);
    let bad: u64 = v.get("bad").parse().unwrap_or(0);
    let mut quiet = Vec::new();
    if bad > shown as u64 {
        let more = bad - shown as u64;
        quiet.push(if more == 1 {
            "One more went wrong.".to_string()
        } else {
            format!("{more} more went wrong.")
        });
    }
    if fine == 1 {
        quiet.push("The other one checked was fine.".to_string());
    } else if fine > 1 {
        quiet.push(format!("The other {fine} checked were fine."));
    }
    if !quiet.is_empty() {
        let q = quiet.join(" ");
        html.push_str(&format!(
            r#"<p class="t3" style="margin:4px 0 24px;font-size:14px;line-height:20px;color:{t3}">{}</p>"#,
            escape(&q),
            t3 = c::T3
        ));
        text.push(q);
    }
    out.html.push_str(&html);
    out.text.push(text.join("\n\n"));
}

/// Everything a template's parts add, before the page is put together.
#[derive(Default)]
struct Out {
    text: Vec<String>,
    html: String,
    title: Option<(String, String)>,
    preview: String,
    buttons: usize,
    footer_links: Vec<(String, String)>,
    why: Vec<String>,
}

/// One item of a list.
struct Item {
    title: String,
    repo: String,
    link: String,
    why: String,
    note: String,
    pull: String,
}

fn items_of(list: &Items, v: &Values) -> Vec<Item> {
    let mut out: Vec<Item> = (1..=list.max)
        .filter_map(|i| {
            let get = |f: &str| v.get(&format!("{}{i}_{f}", list.prefix)).to_string();
            let title = get("title");
            if title.is_empty() {
                return None;
            }
            let why = list
                .why
                .iter()
                .find(|(k, _)| *k == get("why"))
                .map(|(_, label)| label.to_string())
                .unwrap_or_default();
            Some(Item {
                title,
                repo: get("repo"),
                link: get("link"),
                why,
                note: if list.extras {
                    get("note")
                } else {
                    String::new()
                },
                pull: if list.extras {
                    get("pull")
                } else {
                    String::new()
                },
            })
        })
        .collect();
    if out.is_empty() && !list.legacy.is_empty() {
        out = v
            .get(list.legacy)
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(|l| Item {
                title: l.strip_prefix(list.legacy_lead).unwrap_or(l).to_string(),
                repo: String::new(),
                link: String::new(),
                why: String::new(),
                note: String::new(),
                pull: String::new(),
            })
            .collect();
    }
    out
}

fn item_row_html(it: &Item, show_repo: bool, first: bool) -> String {
    let border = if first {
        String::new()
    } else {
        format!("border-top:1px solid {};", c::BORDER)
    };
    let title = if it.link.is_empty() {
        format!(
            r#"<span class="t1" style="color:{t1};font-size:16px;line-height:24px;font-weight:600">{}</span>"#,
            escape(&it.title),
            t1 = c::T1
        )
    } else {
        format!(
            r#"<a href="{}" class="t1" style="color:{t1};font-size:16px;line-height:24px;font-weight:600;text-decoration:none">{}</a>"#,
            escape(&it.link),
            escape(&it.title),
            t1 = c::T1
        )
    };
    let mut meta = Vec::new();
    if !it.why.is_empty() {
        // Waiting on the reader is amber; anything else is grey.
        let tone = if it.why.contains("your answer") {
            Tone::Wait
        } else {
            Tone::Info
        };
        meta.push(chip_html(&it.why, tone));
    }
    if show_repo && !it.repo.is_empty() {
        meta.push(format!(r#"<span>{}</span>"#, escape(&it.repo)));
    }
    let meta = if meta.is_empty() {
        String::new()
    } else {
        format!(
            r#"<div class="t3" style="margin-top:4px;font-size:14px;line-height:20px;color:{t3}">{}</div>"#,
            meta.join("&nbsp;&nbsp;"),
            t3 = c::T3
        )
    };
    let note = if it.note.is_empty() {
        String::new()
    } else {
        format!(
            r#"<div class="t2" style="margin-top:4px;font-size:14px;line-height:20px;color:{t2}">{}</div>"#,
            escape(&it.note),
            t2 = c::T2
        )
    };
    let pull = if it.pull.is_empty() {
        String::new()
    } else {
        format!(
            r#"<div style="margin-top:4px;font-size:14px;line-height:20px">{}</div>"#,
            link_html("The pull request on GitHub", &it.pull)
        )
    };
    format!(
        r#"<tr><td class="ln item" style="padding:12px 0;{border}word-break:break-word">{title}{meta}{note}{pull}</td></tr>"#
    )
}

fn write_items(list: &Items, v: &Values, out: &mut Out) {
    let total: u64 = v.get(list.total).parse().unwrap_or(0);
    let items = items_of(list, v);
    let more_link = v.get(list.more);
    let heading = if list.heading.is_empty() {
        String::new()
    } else if total > 0 {
        format!("{} · {total}", list.heading)
    } else {
        list.heading.to_string()
    };
    let h2 = |h: &str| {
        if h.is_empty() {
            String::new()
        } else {
            h2_html(h)
        }
    };
    if items.is_empty() {
        let line = if total == 0 {
            list.none.to_string()
        } else if complete(list.count_only, v) {
            fill(list.count_only, v, false)
        } else {
            String::new()
        };
        if line.is_empty() {
            return;
        }
        let mut html = format!("{}{}", h2(&heading), p_html(&escape(&line)));
        let mut text = format!("{}\n{line}", heading.to_uppercase());
        if total > 0 && !more_link.is_empty() {
            html.push_str(&p_html(&link_html("Open the Runs page", more_link)));
            text.push_str(&format!("\nOpen the Runs page: {more_link}"));
        }
        out.html.push_str(&section_html(&html));
        out.text.push(text);
        return;
    }
    // Groups in the order sent: one group without a heading unless by repo.
    let mut groups: Vec<(String, Vec<&Item>)> = Vec::new();
    for it in &items {
        let key = if list.by_repo {
            it.repo.clone()
        } else {
            String::new()
        };
        match groups.iter_mut().find(|(k, _)| *k == key) {
            Some((_, g)) => g.push(it),
            None => groups.push((key, vec![it])),
        }
    }
    let mut rows = String::new();
    let mut text = if heading.is_empty() {
        vec![]
    } else {
        vec![heading.to_uppercase()]
    };
    for (gi, (repo, group)) in groups.iter().enumerate() {
        if !repo.is_empty() {
            rows.push_str(&format!(
                r#"<tr><td class="t3" style="padding:{top} 0 2px;font-size:12px;line-height:18px;font-weight:600;color:{t3}">{}</td></tr>"#,
                escape(repo),
                top = if gi == 0 { "8px" } else { "18px" },
                t3 = c::T3
            ));
            text.push(if gi == 0 {
                repo.clone()
            } else {
                format!("\n{repo}")
            });
        }
        for (i, it) in group.iter().enumerate() {
            rows.push_str(&item_row_html(it, !list.by_repo, i == 0));
            let mut t = format!("- {}", it.title);
            let mut meta = Vec::new();
            if !it.why.is_empty() {
                meta.push(it.why.clone());
            }
            if !list.by_repo && !it.repo.is_empty() {
                meta.push(it.repo.clone());
            }
            if !meta.is_empty() {
                t.push_str(&format!("\n  {}", meta.join(" · ")));
            }
            if !it.note.is_empty() {
                t.push_str(&format!("\n  {}", it.note));
            }
            if !it.link.is_empty() {
                t.push_str(&format!("\n  {}", it.link));
            }
            if !it.pull.is_empty() {
                t.push_str(&format!("\n  On GitHub: {}", it.pull));
            }
            text.push(t);
        }
    }
    let mut html = format!(
        r#"{}<table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" class="items" style="width:100%">{rows}</table>"#,
        h2(&heading)
    );
    let more = total.saturating_sub(items.len() as u64);
    if more > 0 {
        let label = format!("and {more} more");
        if more_link.is_empty() {
            html.push_str(&format!(
                r#"<p class="t3" style="margin:8px 0 0;font-size:14px;line-height:20px;color:{t3}">{}</p>"#,
                escape(&label),
                t3 = c::T3
            ));
            let indent = if list.by_repo { "\n" } else { "  " };
            text.push(format!("{indent}{label}"));
        } else {
            html.push_str(&format!(
                r#"<p style="margin:8px 0 0;font-size:14px;line-height:20px">{}</p>"#,
                link_html(&label, more_link)
            ));
            let indent = if list.by_repo { "\n" } else { "  " };
            text.push(format!("{indent}{label}: {more_link}"));
        }
    }
    out.html.push_str(&section_html(&html));
    out.text.push(text.join("\n"));
}

/// "+3 vs last week", "-2 vs last week", "same as last week".
fn change(now: &str, before: &str, since: &str) -> Option<String> {
    let (now, before) = (now.parse::<i64>().ok()?, before.parse::<i64>().ok()?);
    Some(match now - before {
        0 => format!("same as {since}"),
        d if d > 0 => format!("+{d} vs {since}"),
        d => format!("{d} vs {since}"),
    })
}

fn write_stats(rows: &[(&str, &str, &str)], since: &str, v: &Values, out: &mut Out) {
    let rows: Vec<_> = rows
        .iter()
        .filter(|(_, n, _)| !v.get(n).is_empty())
        .collect();
    if rows.is_empty() {
        return;
    }
    let mut cells = Vec::new();
    let mut text = Vec::new();
    for (label, n, prev) in &rows {
        let delta = change(v.get(n), v.get(prev), since);
        text.push(match &delta {
            Some(d) => format!("{label}: {} ({d})", v.get(n)),
            None => format!("{label}: {}", v.get(n)),
        });
        let delta = delta
            .map(|d| {
                format!(
                    r#"<div class="t3" style="margin-top:2px;font-size:12px;line-height:18px;color:{t3}">{}</div>"#,
                    escape(&d),
                    t3 = c::T3
                )
            })
            .unwrap_or_default();
        cells.push(format!(
            r#"<td valign="top" width="32%" class="stack bg-tile" bgcolor="{tile}" style="width:32%;padding:16px;background:{tile};border:1px solid {border};border-radius:10px"><div class="t1" style="font-size:24px;line-height:32px;font-weight:700;letter-spacing:-0.01em;color:{t1};font-variant-numeric:tabular-nums">{}</div><div class="t2" style="margin-top:4px;font-size:14px;line-height:20px;color:{t2}">{}</div>{delta}</td>"#,
            escape(v.get(n)),
            escape(label),
            tile = c::TILE,
            border = c::BORDER,
            t1 = c::T1,
            t2 = c::T2,
        ));
    }
    let gap =
        r#"<td width="2%" class="gap" style="width:2%;font-size:0;line-height:0">&nbsp;</td>"#;
    out.html.push_str(&format!(
        r#"<table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" class="stats" style="width:100%;margin:8px 0 16px;border-collapse:separate"><tr>{}</tr></table>"#,
        cells.join(gap)
    ));
    out.text.push(text.join("\n"));
}

fn write_parts(parts: &[Part], v: &Values, out: &mut Out) {
    for part in parts {
        match part {
            Part::Para(p) => {
                if !complete(p, v) {
                    continue;
                }
                out.text.push(fill(p, v, false));
                out.html.push_str(&p_html(&fill(p, v, true)));
            }
            Part::Quote(heading, name) => {
                let q = v.get(name);
                if q.is_empty() {
                    continue;
                }
                let quoted = q.lines().map(|l| format!("> {l}")).collect::<Vec<_>>();
                out.text.push(format!("{heading}:\n{}", quoted.join("\n")));
                out.html.push_str(&format!(
                    r#"<p class="t1" style="margin:0 0 6px;font-size:14px;line-height:20px;font-weight:600;color:{t1}">{}</p><table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" style="width:100%;margin:0 0 16px"><tr><td class="t2" style="border-left:3px solid {bar};padding:2px 0 2px 12px;font-size:16px;line-height:24px;color:{t2}">{}</td></tr></table>"#,
                    escape(heading),
                    lines_html(q),
                    t1 = c::T1,
                    t2 = c::T2,
                    bar = c::BAR,
                ));
            }
            Part::Facts(rows) => {
                let rows: Vec<_> = rows.iter().filter(|(_, val)| complete(val, v)).collect();
                if rows.is_empty() {
                    continue;
                }
                out.text.push(
                    rows.iter()
                        .map(|(label, val)| format!("{label}: {}", fill(val, v, false)))
                        .collect::<Vec<_>>()
                        .join("\n"),
                );
                let mut html = String::new();
                for (i, (label, val)) in rows.iter().enumerate() {
                    let border = if i == 0 {
                        String::new()
                    } else {
                        format!("border-top:1px solid {};", c::BORDER)
                    };
                    html.push_str(&format!(
                        r#"<tr><td class="t3 ln" style="{border}padding:8px 16px 8px 0;font-size:14px;line-height:20px;color:{t3};vertical-align:top;white-space:nowrap">{}</td><td class="t1 ln" style="{border}padding:8px 0;font-size:14px;line-height:20px;color:{t1};vertical-align:top;word-break:break-word">{}</td></tr>"#,
                        escape(label),
                        fill(val, v, true),
                        t1 = c::T1,
                        t3 = c::T3,
                    ));
                }
                out.html.push_str(&format!(
                    r#"<table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" style="width:100%;margin:0 0 16px;border-collapse:collapse">{html}</table>"#
                ));
            }
            Part::Command(cmd) => {
                if !complete(cmd, v) {
                    continue;
                }
                out.text.push(format!("    {}", fill(cmd, v, false)));
                out.html.push_str(&format!(
                    r#"<table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" style="width:100%;margin:0 0 16px"><tr><td class="bg-tile t1" bgcolor="{tile}" style="background:{tile};border:1px solid {border};border-radius:6px;padding:10px 12px;font-family:{MONO};font-size:14px;line-height:20px;color:{t1};word-break:break-all">{}</td></tr></table>"#,
                    fill(cmd, v, true),
                    tile = c::TILE,
                    border = c::BORDER,
                    t1 = c::T1,
                ));
            }
            Part::Case(name, cases) => {
                let value = v.get(name);
                let chosen = cases
                    .iter()
                    .find(|(k, _)| *k == value && *k != "*")
                    .or_else(|| cases.iter().find(|(k, _)| *k == "*"));
                if let Some((_, inner)) = chosen {
                    write_parts(inner, v, out);
                }
            }
            Part::Button(label, name) => {
                let link = v.get(name);
                if link.is_empty() || !complete(label, v) {
                    continue;
                }
                let label = &fill(label, v, false);
                out.text.push(format!("{label}: {link}"));
                // One primary button; the rest are plain links under it.
                if out.buttons == 0 {
                    out.html.push_str(&primary_button(label, link));
                } else {
                    out.html.push_str(&format!(
                        r#"<p style="margin:12px 0 0;font-size:14px;line-height:20px">{}</p>"#,
                        link_html(label, link)
                    ));
                }
                out.buttons += 1;
            }
            Part::Title(title, sub) => {
                if complete(title, v) {
                    let sub = if complete(sub, v) {
                        fill(sub, v, false)
                    } else {
                        String::new()
                    };
                    out.title = Some((sentence_case(&fill(title, v, false)), sub));
                }
            }
            Part::Preview(p) => {
                if complete(p, v) {
                    out.preview = fill(p, v, false);
                }
            }
            Part::Stats(rows, since) => write_stats(rows, since, v, out),
            Part::Items(list) => write_items(list, v, out),
            Part::Problems(list) => write_problems(list, v, out),
            Part::FooterLink(label, name) => {
                let link = v.get(name);
                if !link.is_empty() {
                    out.footer_links.push((label.to_string(), link.to_string()));
                }
            }
            Part::Why(w) => {
                if complete(w, v) {
                    out.why.push(fill(w, v, false));
                }
            }
            Part::Note(text, label, name) => {
                if !complete(text, v) {
                    continue;
                }
                let link = if name.is_empty() { "" } else { v.get(name) };
                let mut t = fill(text, v, false);
                let mut h = fill(text, v, true);
                if !link.is_empty() {
                    t.push_str(&format!("\n{label}: {link}"));
                    h.push_str(&format!(" {}", link_html(label, link)));
                }
                out.text.push(t);
                out.html.push_str(&format!(
                    r#"<table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" style="width:100%;margin:8px 0 0"><tr><td class="ln t3" style="padding:16px 0 0;border-top:1px solid {line};font-size:14px;line-height:20px;color:{t3}">{h}</td></tr></table>"#,
                    line = c::BORDER,
                    t3 = c::T3
                ));
            }
            Part::Status(tone, label) => {
                if !complete(label, v) {
                    continue;
                }
                let tone = match *tone {
                    "bad" => Tone::Bad,
                    "wait" => Tone::Wait,
                    _ => Tone::Info,
                };
                out.html.push_str(&format!(
                    r#"<p style="margin:0 0 16px;font-size:12px;line-height:18px">{}</p>"#,
                    chip_html(&fill(label, v, false), tone)
                ));
            }
        }
    }
}

/// The hidden line mail apps show next to the subject, padded so no body
/// text shows after it.
fn preheader(text: &str) -> String {
    if text.is_empty() {
        return String::new();
    }
    let filler = "&#8199;&#65279;&#847; ".repeat(60);
    format!(
        r#"<div style="display:none;max-height:0;max-width:0;overflow:hidden;mso-hide:all;font-size:1px;line-height:1px;opacity:0" aria-hidden="true">{}{filler}</div>"#,
        escape(text)
    )
}

/// "Your account is ready" from "your account is ready".
fn sentence_case(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
        None => String::new(),
    }
}

/// The subject when the install or the hosted deployment sends the email
/// itself: the own subject for the `subject_by` value (or `"*"`) when every
/// parameter it names is there, else the relay's, capitalized.
pub fn own_subject(t: &Template, v: &Values) -> String {
    let value = if t.subject_by.is_empty() {
        ""
    } else {
        v.get(t.subject_by)
    };
    t.own_subjects
        .iter()
        .find(|(k, _)| *k == value && *k != "*")
        .or_else(|| t.own_subjects.iter().find(|(k, _)| *k == "*"))
        .map(|(_, s)| *s)
        .filter(|s| complete(s, v))
        .map(|s| sentence_case(&fill(s, v, false)))
        .unwrap_or_else(|| sentence_case(&subject(t, v)))
}

/// Who sends an email: CoderHelm's relay for an install, or the install
/// (or the hosted deployment) itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sender {
    Relay,
    Own { hosted: bool },
}

/// Writes the email. `install_host` is the install's address, named in the
/// body and footer so a reader knows whose email this is; `contact` is the
/// install admin people can ask (the relay checks it is one); `label` is
/// the install's name for the subject ([`super::naming::label`]).
pub fn render(
    t: &Template,
    v: &Values,
    install_host: &str,
    contact: Option<&str>,
    label: Option<&str>,
) -> Rendered {
    render_as(t, v, install_host, contact, label, Sender::Relay)
}

/// Writes the email the install (or the hosted deployment, `hosted`) sends
/// through its own Amazon SES: the same body, its own subject
/// ([`own_subject`]), and a footer that says it sent it.
pub fn render_own(t: &Template, v: &Values, host: &str, hosted: bool) -> Rendered {
    render_as(t, v, host, None, None, Sender::Own { hosted })
}

fn render_as(
    t: &Template,
    v: &Values,
    install_host: &str,
    contact: Option<&str>,
    label: Option<&str>,
    sender: Sender,
) -> Rendered {
    let mut v = v.clone();
    v.0.insert(INSTALL_SLOT.to_string(), install_host.to_string());
    let mut out = Out::default();
    write_parts(t.body, &v, &mut out);
    let subject_line = subject(t, &v);
    let subject = match sender {
        Sender::Own { .. } => own_subject(t, &v),
        Sender::Relay if t.install_may_send => {
            format!("{}{subject_line}", super::naming::subject_prefix(label))
        }
        Sender::Relay => subject_line.clone(),
    };
    let (title, sub) = out
        .title
        .clone()
        .unwrap_or_else(|| (sentence_case(&subject_line), String::new()));
    let footer = match sender {
        Sender::Relay => footer(install_host, contact),
        Sender::Own { hosted } => own_footer(install_host, hosted),
    };
    let label = if sender == Sender::Relay { label } else { None };

    // ── Plain text ──
    let mut text = vec![if sub.is_empty() {
        title.clone()
    } else {
        format!("{title}\n{sub}")
    }];
    text.extend(out.text.iter().cloned());
    let mut foot = vec!["--".to_string()];
    foot.extend(out.why.iter().cloned());
    for (l, link) in &out.footer_links {
        foot.push(format!("{l}: {link}"));
    }
    foot.push(footer.clone());
    text.push(foot.join("\n"));

    // ── HTML ──
    let brand = match label.filter(|_| t.install_may_send) {
        Some(l) if !l.trim().is_empty() => format!(
            r#"<td align="right" class="t3" style="padding:0 4px 16px;font-size:13px;line-height:24px;color:{t3}">{}</td>"#,
            escape(l.trim()),
            t3 = c::T3
        ),
        _ => String::new(),
    };
    let sub_html = if sub.is_empty() {
        String::new()
    } else {
        format!(
            r#"<p class="t3" style="margin:6px 0 0;font-size:14px;line-height:20px;color:{t3}">{}</p>"#,
            escape(&sub),
            t3 = c::T3
        )
    };
    let mut foot_html = String::new();
    for w in &out.why {
        foot_html.push_str(&format!(r#"<p style="margin:0 0 8px">{}</p>"#, escape(w)));
    }
    if !out.footer_links.is_empty() {
        let links: Vec<String> = out
            .footer_links
            .iter()
            .map(|(l, link)| {
                format!(
                    r#"<a href="{}" class="t3" style="color:{t3};text-decoration:underline;white-space:nowrap">{}</a>"#,
                    escape(link),
                    escape(l),
                    t3 = c::T3
                )
            })
            .collect();
        foot_html.push_str(&format!(
            r#"<p style="margin:0 0 8px">{}</p>"#,
            links.join(" &nbsp;·&nbsp; ")
        ));
    }
    foot_html.push_str(&format!(
        r#"<p style="margin:8px 0 0">{}</p>"#,
        escape(&footer)
    ));
    let html = format!(
        r#"<!DOCTYPE html>
<html lang="en" dir="ltr" xmlns="http://www.w3.org/1999/xhtml">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="x-apple-disable-message-reformatting">
<meta name="format-detection" content="telephone=no,date=no,address=no,email=no,url=no">
<meta name="color-scheme" content="light dark">
<meta name="supported-color-schemes" content="light dark">
<title>{title_tag}</title>
<!--[if mso]><style>td,th,div,p,a,h1,h2{{font-family:Arial,sans-serif}}</style><![endif]-->
<style>{style}</style>
</head>
<body class="bg-page" bgcolor="{page}" style="margin:0;padding:0;background:{page};word-spacing:normal">
{pre}
<div role="article" aria-roledescription="email" aria-label="{title_tag}" lang="en" dir="ltr" class="bg-page" style="background:{page};font-family:{FONT};font-size:16px">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" class="bg-page" bgcolor="{page}" style="width:100%;background:{page}"><tr><td align="center" class="pg" style="padding:32px 16px 40px">
<!--[if mso]><table role="presentation" width="600" align="center" cellpadding="0" cellspacing="0" border="0"><tr><td><![endif]-->
<div style="max-width:600px;margin:0 auto">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0"><tr>
<td style="padding:0 4px 16px;font-family:{MONO};font-size:16px;line-height:24px;font-weight:700;white-space:nowrap"><span class="t1" style="color:{t1};letter-spacing:-0.08em">/</span><span style="color:{blue};letter-spacing:-0.08em">/</span><span class="t1" style="color:{t1};letter-spacing:-0.08em">/</span>&nbsp;<span class="t1" style="color:{t1};letter-spacing:-0.02em">CoderHelm</span></td>{brand}
</tr></table>
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" class="bg-card" bgcolor="{card}" style="width:100%;background:{card};border:1px solid {border};border-radius:12px;border-collapse:separate">
<tr><td class="px" style="padding:40px 40px 32px;text-align:left">
<h1 class="t1" style="margin:0;font-family:{FONT};font-size:24px;line-height:32px;font-weight:700;letter-spacing:-0.01em;color:{t1}">{title_html}</h1>{sub_html}
<div style="height:24px;line-height:24px;font-size:0">&nbsp;</div>
{body}
</td></tr>
</table>
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0"><tr><td align="center" class="t3" style="padding:24px 24px 0;font-size:12px;line-height:18px;color:{t3}">{foot_html}</td></tr></table>
</div>
<!--[if mso]></td></tr></table><![endif]-->
</td></tr></table>
</div>
</body>
</html>"#,
        title_tag = escape(&subject),
        style = style_block(),
        page = c::PAGE,
        card = c::CARD,
        border = c::BORDER,
        t1 = c::T1,
        t3 = c::T3,
        blue = c::BLUE,
        pre = preheader(&out.preview),
        title_html = escape(&title),
        body = out.html,
    );
    Rendered {
        subject,
        text: text.join("\n\n"),
        html,
    }
}

/// What an email the install or the hosted deployment sends itself ends with.
pub fn own_footer(host: &str, hosted: bool) -> String {
    if hosted {
        "Sent by CoderHelm. CoderHelm never asks for your password or sign-in codes by email."
            .to_string()
    } else {
        format!("Sent by your team's CoderHelm at {host}. It never asks for your password or sign-in codes by email.")
    }
}

/// Every relayed email ends with this: whose install sent it, and that
/// CoderHelm never asks for passwords or codes.
pub fn footer(install_host: &str, contact: Option<&str>) -> String {
    let ask = match contact {
        Some(c) if !c.is_empty() => format!(" Questions go to its admin, {c}."),
        _ => " Questions go to its admins.".to_string(),
    };
    format!(
        "Sent for the self-hosted CoderHelm install at {install_host}; its links go only there.{ask} CoderHelm never asks for your password or sign-in codes by email."
    )
}

#[cfg(test)]
mod tests {

    #[test]
    fn a_link_with_a_newline_or_tab_is_refused() {
        let hosts = vec!["acme.coderhelm.com".to_string()];
        for bad in [
            "https://acme.coderhelm.com/a\n\nReset at evil-reset.com now",
            "https://acme.coderhelm.com/a\tb",
            "https://acme.coderhelm.com/a\rb",
        ] {
            assert_eq!(link_value(bad, &hosts), None, "{bad:?}");
        }
        assert_eq!(
            link_value("https://acme.coderhelm.com/settings/", &hosts).as_deref(),
            Some("https://acme.coderhelm.com/settings/")
        );
    }

    #[test]
    fn every_top_level_domain_and_wide_dots_read_as_links() {
        for t in [
            "acme-reset.vip/login",
            "x.bond",
            "x.sbs",
            "x.cfd",
            "x.lol",
            "x.cx",
            "x.club",
            "x.monster",
        ] {
            assert!(looks_like_link(t), "{t}");
        }
        assert!(looks_like_link("evil\u{3002}com"));
        assert!(looks_like_link("evil\u{FF0E}com/reset"));
        assert!(looks_like_link("evil\u{FF61}com"));
        assert!(looks_like_link("hxxps://evil[.]com"));
        // File names in PR titles stay.
        for t in ["README.md", "main.rs", "setup.py", "build.sh"] {
            assert!(!looks_like_link(t), "{t}");
        }
        assert!(plain("see acme-reset.vip now", true).contains("[link removed]"));
    }

    #[test]
    fn the_vendored_tld_list_is_complete_enough() {
        let n = IANA_TLDS
            .lines()
            .filter(|l| !l.starts_with('#') && !l.trim().is_empty())
            .count();
        assert!(n > 1000, "{n}");
        assert!(IANA_TLDS.lines().filter(|l| !l.starts_with('#')).all(|l| l
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')));
        for t in ["com", "net", "org", "io", "vip", "xn--p1ai"] {
            assert!(is_tld(t), "{t}");
        }
    }

    use super::*;
    use serde_json::json;

    fn hosts() -> Vec<String> {
        vec![
            "d111.cloudfront.net".to_string(),
            "acme.coderhelm.com".to_string(),
        ]
    }

    fn obj(v: Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    /// Every `{name}` and parameter a list of parts uses, with buttons'
    /// links and cases' parameters.
    fn used(parts: &[Part], out: &mut Vec<(String, bool)>) {
        let text = |s: &str, out: &mut Vec<(String, bool)>| {
            out.extend(slots(s).into_iter().map(|n| (n.to_string(), false)));
        };
        for part in parts {
            match part {
                Part::Para(s) | Part::Command(s) | Part::Preview(s) | Part::Why(s) => text(s, out),
                Part::Title(a, b) => {
                    text(a, out);
                    text(b, out);
                }
                Part::Facts(rows) => {
                    for (_, v) in *rows {
                        text(v, out);
                    }
                }
                Part::Stats(rows, _) => {
                    for (_, n, prev) in *rows {
                        out.push((n.to_string(), false));
                        out.push((prev.to_string(), false));
                    }
                }
                Part::Items(list) => {
                    for n in list.names() {
                        out.push((n.clone(), n.ends_with("_link")));
                    }
                    out.push((list.total.to_string(), false));
                    out.push((list.more.to_string(), true));
                    if !list.legacy.is_empty() {
                        out.push((list.legacy.to_string(), false));
                    }
                    text(list.count_only, out);
                }
                Part::Problems(list) => {
                    for i in 1..=list.max {
                        for f in ["title", "repo", "why", "note"] {
                            out.push((format!("{}{i}_{f}", list.prefix), false));
                        }
                        out.push((format!("{}{i}_link", list.prefix), true));
                    }
                    out.push((list.fine.to_string(), false));
                }
                Part::Quote(_, n) => out.push((n.to_string(), false)),
                Part::Button(label, n) => {
                    text(label, out);
                    out.push((n.to_string(), true));
                }
                Part::FooterLink(_, n) => out.push((n.to_string(), true)),
                Part::Status(_, label) => text(label, out),
                Part::Note(s, _, n) => {
                    text(s, out);
                    if !n.is_empty() {
                        out.push((n.to_string(), true));
                    }
                }
                Part::Case(n, cases) => {
                    out.push((n.to_string(), false));
                    for (_, inner) in *cases {
                        used(inner, out);
                    }
                }
            }
        }
    }

    #[test]
    fn every_template_uses_only_known_parameters() {
        for t in TEMPLATES {
            assert!(
                !t.params.iter().any(|p| p.name == INSTALL_SLOT),
                "{}: {INSTALL_SLOT} is the relay's",
                t.id
            );
            let mut names = Vec::new();
            used(t.body, &mut names);
            for (n, button) in names {
                if n == INSTALL_SLOT {
                    continue;
                }
                let spec = t.params.iter().find(|p| p.name == n.as_str());
                assert!(spec.is_some(), "{} uses {n} without declaring it", t.id);
                if button {
                    assert_eq!(
                        spec.unwrap().kind,
                        Kind::Link,
                        "{}: a button opens a link",
                        t.id
                    );
                }
            }
            for part in t.body {
                if let Part::Case(n, cases) = part {
                    let Kind::OneOf(words) = t.params.iter().find(|p| p.name == *n).unwrap().kind
                    else {
                        panic!("{}: a case is on a OneOf parameter", t.id);
                    };
                    for (k, _) in *cases {
                        assert!(
                            *k == "*" || words.contains(k),
                            "{}: {k} isn't a value of {n}",
                            t.id
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn a_subject_names_only_values_that_cannot_carry_words() {
        for t in TEMPLATES {
            let all = std::iter::once(t.subject).chain(t.subjects.iter().map(|(_, s)| *s));
            for subject in all {
                for n in slots(subject) {
                    let spec = t.params.iter().find(|p| p.name == n);
                    let kind = spec.map(|p| p.kind);
                    assert!(
                        matches!(
                            kind,
                            Some(Kind::Version | Kind::Number | Kind::Key | Kind::OneOf(_))
                        ) || spec.is_some_and(|p| p.filled),
                        "{}: subject \"{subject}\" names {n}",
                        t.id
                    );
                }
            }
            // The plain subject works whatever optional value is missing.
            for n in slots(t.subject) {
                assert!(
                    t.params.iter().any(|p| p.name == n && p.required),
                    "{}: the plain subject needs {n}",
                    t.id
                );
            }
            if !t.subject_by.is_empty() {
                let Some(Kind::OneOf(words)) = t
                    .params
                    .iter()
                    .find(|p| p.name == t.subject_by)
                    .map(|p| p.kind)
                else {
                    panic!("{}: subject_by is a OneOf parameter", t.id);
                };
                for (k, _) in t.subjects {
                    assert!(words.contains(k), "{}: {k}", t.id);
                }
            }
        }
    }

    /// An own subject is the install's own email and may name a title, but
    /// only parameters the template has, for a value `subject_by` can take.
    #[test]
    fn a_key_is_a_ticket_and_never_words() {
        for ok in ["SHOP-412", "A-1", "OPS2-7", "#18"] {
            assert!(ticket_key(ok), "{ok}");
        }
        for no in [
            "",
            "#",
            "SHOP",
            "shop-412",
            "Your run",
            "PAY-NOW-1",
            "SHOP-412 today",
            "VERYLONGWORD-1",
            "#18a",
        ] {
            assert!(!ticket_key(no), "{no}");
        }
    }

    #[test]
    fn own_subjects_name_only_known_parameters() {
        for t in TEMPLATES {
            for (k, subject) in t.own_subjects {
                for n in slots(subject) {
                    assert!(
                        t.params.iter().any(|p| p.name == n),
                        "{}: own subject names {n}",
                        t.id
                    );
                }
                if *k != "*" {
                    assert!(t.subjects.iter().any(|(s, _)| s == k), "{}: {k}", t.id);
                }
            }
        }
    }

    #[test]
    fn what_an_install_sends_has_a_subject_that_never_names_coderhelm() {
        for t in TEMPLATES.iter().filter(|t| t.install_may_send) {
            let all = std::iter::once(t.subject).chain(t.subjects.iter().map(|(_, s)| *s));
            for subject in all {
                let plain = subject.to_ascii_lowercase().replace([' ', '-'], "");
                assert!(
                    !plain.contains("coderhelm") && !uses_reserved_wording(subject),
                    "{}: {subject}",
                    t.id
                );
            }
        }
        // The relay's own notice is CoderHelm speaking, and says so.
        assert!(get("relay_paused").unwrap().subject.contains("CoderHelm"));
    }

    #[test]
    fn the_subject_says_what_happened_and_whose_install() {
        let (t, v) = check(
            "update_notice",
            &obj(json!({"what": "blocked", "version": "v0.8.0", "link": "https://acme.coderhelm.com/settings/system/"})),
            &hosts(),
            true,
        )
        .unwrap();
        let r = render(t, &v, "acme.coderhelm.com", None, Some("acme"));
        assert_eq!(r.subject, "acme CoderHelm: update to v0.8.0 needs your OK");
        let r = render(t, &v, "acme.coderhelm.com", None, None);
        assert_eq!(
            r.subject,
            "Your CoderHelm install: update to v0.8.0 needs your OK"
        );
        // Without a version, the plain subject (never "update to  needs...").
        let (t, v) = check(
            "update_notice",
            &obj(json!({"what": "blocked", "link": "https://acme.coderhelm.com/settings/system/"})),
            &hosts(),
            true,
        )
        .unwrap();
        let r = render(t, &v, "acme.coderhelm.com", None, Some("Acme"));
        assert_eq!(r.subject, "Acme CoderHelm: an update notice");
        // The relay's own notice keeps its own subject.
        let (t, v) = check(
            "relay_paused",
            &obj(json!({"reason": "bounces"})),
            &hosts(),
            false,
        )
        .unwrap();
        let r = render(t, &v, "acme.coderhelm.com", None, Some("acme"));
        assert_eq!(r.subject, "CoderHelm paused email for your install");
    }

    #[test]
    fn a_part_naming_a_missing_value_is_left_out() {
        // An older install sends only what, version and link.
        let (t, v) = check(
            "update_notice",
            &obj(json!({"what": "available", "version": "v0.8.0", "link": "https://acme.coderhelm.com/settings/system/"})),
            &hosts(),
            true,
        )
        .unwrap();
        let r = render(t, &v, "acme.coderhelm.com", None, None);
        assert!(r.text.contains("CoderHelm v0.8.0 is out"));
        assert!(r.text.contains("New release: v0.8.0"));
        assert!(!r.text.contains("Running now"), "{}", r.text);
        assert!(
            !r.text.contains(": \n") && !r.text.contains(" ."),
            "{}",
            r.text
        );
        assert!(!r.text.contains("update --to"), "{}", r.text);
        assert!(!r.text.contains("npx"), "{}", r.text);
        assert!(r
            .text
            .contains("press Update now. The release notes say what changed."));
    }

    #[test]
    fn a_link_must_point_at_the_installs_own_verified_host() {
        let ok = check(
            "welcome",
            &obj(json!({"link": "https://acme.coderhelm.com/runs/1"})),
            &hosts(),
            true,
        );
        assert!(ok.is_ok());
        for bad in [
            "https://evil.example/runs/1",
            "http://acme.coderhelm.com/",
            "https://acme.coderhelm.com.evil.example/",
            "https://user@acme.coderhelm.com/",
            "https://acme.coderhelm.com:8443/",
            "javascript:alert(1)",
            "https://coderhelm.com/login",
            "https://app.coderhelm.com/settings",
        ] {
            let r = check("welcome", &obj(json!({ "link": bad })), &hosts(), true);
            assert_eq!(
                r.unwrap_err(),
                Refusal::LinkNotOwnHost("link".into()),
                "{bad}"
            );
        }
    }

    #[test]
    fn text_parameters_lose_links_and_addresses() {
        for (raw, want) in [
            (
                "Fix login at https://evil.example/x",
                "Fix login at [link removed]",
            ),
            ("see www.evil.example now", "see [link removed] now"),
            ("mail help@evil.example", "mail [link removed]"),
            ("go to evil.com/reset", "go to [link removed]"),
            ("ping 10.0.0.1", "ping [link removed]"),
            ("visit сoderhelm.com", "visit [link removed]"),
            ("click javascript:alert(1)", "click [link removed]"),
            (
                "Update README.md and main.rs",
                "Update README.md and main.rs",
            ),
        ] {
            assert_eq!(plain(raw, true), want, "{raw}");
        }
        assert_eq!(plain("a\u{202E}b\u{200B}c", true), "abc");
        assert_eq!(plain("one\ntwo", true), "one two");
        assert_eq!(plain("one\ntwo", false), "one\ntwo");
    }

    #[test]
    fn parameters_are_escaped_when_written() {
        let (t, v) = check(
            "support_update",
            &obj(json!({
                "ticket": "<b>Hi</b>",
                "note": "<script>x</script> & <a href=x>y</a>",
                "link": "https://acme.coderhelm.com/support/ticket/?id=1"
            })),
            &hosts(),
            true,
        )
        .unwrap();
        let r = render(t, &v, "acme.coderhelm.com", Some("admin@acme.test"), None);
        assert!(r.text.contains("admin@acme.test"));
        assert!(!r.html.contains("<script>"));
        assert!(!r.html.contains("<b>Hi"));
        assert!(r.html.contains("&lt;script&gt;"));
        assert!(r.html.contains("&lt;a href=x&gt;"));
        assert_eq!(
            r.subject,
            "Your CoderHelm install: news on a support ticket"
        );
        assert!(r.text.contains("acme.coderhelm.com"));
    }

    #[test]
    fn wording_that_reads_as_coderhelm_itself_is_refused() {
        for raw in [
            "CoderHelm Support",
            "coder-helm security team",
            "A message from CoderHelm",
            "CODERHELM   STAFF",
        ] {
            let r = check(
                "support_update",
                &obj(json!({
                    "ticket": raw,
                    "note": "hello",
                    "link": "https://acme.coderhelm.com/x"
                })),
                &hosts(),
                true,
            );
            assert_eq!(r.unwrap_err(), Refusal::Reserved("ticket".into()), "{raw}");
        }
        assert!(!uses_reserved_wording("Acme platform team"));
    }

    #[test]
    fn unknown_missing_wrong_and_long_parameters_are_refused() {
        assert_eq!(
            check("nope", &Map::new(), &hosts(), true).unwrap_err(),
            Refusal::UnknownTemplate
        );
        assert_eq!(
            check(
                "relay_paused",
                &obj(json!({"reason": "bounces"})),
                &hosts(),
                true
            )
            .unwrap_err(),
            Refusal::NotForInstalls
        );
        assert_eq!(
            check(
                "test_email",
                &obj(json!({"subject": "Reset your password"})),
                &hosts(),
                true
            )
            .unwrap_err(),
            Refusal::UnknownParam("subject".into())
        );
        assert_eq!(
            check(
                "test_email",
                &obj(json!({"html": "<p>hi</p>"})),
                &hosts(),
                true
            )
            .unwrap_err(),
            Refusal::UnknownParam("html".into())
        );
        assert_eq!(
            check("welcome", &Map::new(), &hosts(), true).unwrap_err(),
            Refusal::MissingParam("link".into())
        );
        let long = "x".repeat(81);
        let r = check(
            "team_invite",
            &obj(
                json!({"team": long, "inviter": "a", "role": "member", "link": "https://acme.coderhelm.com/"}),
            ),
            &hosts(),
            true,
        );
        assert_eq!(r.unwrap_err(), Refusal::TooLong("team".into()));
        let r = check(
            "team_invite",
            &obj(
                json!({"team": "t", "inviter": "a", "role": "superuser", "link": "https://acme.coderhelm.com/"}),
            ),
            &hosts(),
            true,
        );
        assert_eq!(r.unwrap_err(), Refusal::BadParam("role".into()));
        let r = check(
            "update_notice",
            &obj(
                json!({"what": "available", "version": "evil.com", "link": "https://acme.coderhelm.com/"}),
            ),
            &hosts(),
            true,
        );
        assert_eq!(r.unwrap_err(), Refusal::BadParam("version".into()));
    }

    #[test]
    fn secret_parameters_are_marked_and_dropped_for_logs() {
        let t = get("plugin_approval").unwrap();
        assert!(t
            .params
            .iter()
            .any(|p| p.name == "approve_link" && p.secret));
        let t2 = get("weekly_summary").unwrap();
        assert!(t2
            .params
            .iter()
            .any(|p| p.name == "unsubscribe" && p.secret));
        let params =
            obj(json!({"approve_link": "https://acme.coderhelm.com/a?t=SECRET", "plugin": "p"}));
        let shown = without_secrets(t, &params);
        assert!(!serde_json::to_string(&shown).unwrap().contains("SECRET"));
        assert!(shown.contains_key("plugin"));
    }

    #[test]
    fn every_relayed_email_rendered_for_a_self_hosted_install_names_no_hosted_address() {
        use crate::public_urls::{app_url_from_env, hosted_mentions, pretend_self_hosted};
        pretend_self_hosted();
        let app = app_url_from_env().to_string();
        let host = crate::public_urls::host_of(&app).to_string();
        for t in TEMPLATES {
            let mut params = Map::new();
            for p in t.params {
                let v = match p.kind {
                    Kind::Line(_) | Kind::Text(_) => Value::from("Acme platform"),
                    Kind::Number => Value::from(3),
                    Kind::Version => Value::from("v1.2.3"),
                    Kind::Key => Value::from("SHOP-412"),
                    Kind::OneOf(words) => Value::from(words[0]),
                    Kind::Link => Value::from(format!("{app}/settings/")),
                    Kind::PullLink => Value::from("https://github.com/acme/web/pull/12"),
                    Kind::Ids(_) => Value::from("2030-03-04-faster-reviews"),
                };
                params.insert(p.name.to_string(), v);
            }
            let (t, v) = check(t.id, &params, std::slice::from_ref(&host), false)
                .unwrap_or_else(|e| panic!("{}: {e:?}", t.id));
            let r = render(t, &v, &host, Some("admin@acme.test"), Some("Acme"));
            for part in [&r.subject, &r.text, &r.html] {
                assert_eq!(hosted_mentions(part), Vec::<String>::new(), "{}", t.id);
            }
        }
    }

    #[test]
    fn fit_cuts_to_the_limit() {
        assert_eq!(fit("abc", 5), "abc");
        assert_eq!(fit("abcdef", 4).chars().count(), 4);
    }
}
