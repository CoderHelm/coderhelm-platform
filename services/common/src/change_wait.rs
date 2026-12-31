//! A run waiting on another change (`awaiting_change`).
//!
//! A ticket can be about a file, a resource or a table another ticket's
//! work creates and hasn't merged yet. The planner sees that the target
//! doesn't exist yet; before this, the plan check read it as "a change
//! outside the code that leaves nothing for a person and waits for
//! nothing", planned again, and ended the run failed. It does wait for
//! something: the other change.
//!
//! [`find`] reads the planner's cause, the ticket and its links for the
//! changes that create the target: the ticket keys it names, the pull
//! requests it names, and the team's open runs on the same feature (a
//! ticket that tests or releases a feature waits for every ticket still
//! building it). With one or more, the run waits
//! ([`AWAITING_CHANGE`](crate::run_status::AWAITING_CHANGE)): the
//! [`Dependency`] is kept on the run (`waiting_change`), the ticket hears
//! [`note`] once, and [`settle`] decides what the run does when the
//! dependency moves: merged, the run plans again against the new base and
//! goes on; closed without merging, it stops as "needs you" with that
//! reason; its run failed or stuck, the page says so and the self-heal
//! sweep resumes that run.

use serde::{Deserialize, Serialize};

/// Run attribute holding the [`Dependency`] JSON.
pub const FIELD: &str = "waiting_change";

/// The change a waiting run waits for.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dependency {
    /// Its ticket key, when known.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ticket: String,
    /// `owner/repo` of its pull request, when known.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub repo: String,
    /// Its pull request, when known (0: none yet).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub pr: u64,
    /// The run building it, when one of the team's runs is.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
    /// When the wait started (RFC 3339).
    #[serde(default)]
    pub since: String,
    /// Whether the ticket was told (one note per wait).
    #[serde(default)]
    pub noted: bool,
    /// The order rule that holds this run before it starts (Navigator), empty
    /// for a wait the planner found. Such a wait ends when the ticket's
    /// binding rules are all met (`crate::order_rules`), not when one pull
    /// request merges, since what it waits on may be a deploy, a ticket
    /// CoderHelm has no run for, or the rest of the sprint.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub rule_id: String,
    /// What the ticket and the run page say about an order-rule wait.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub line: String,
    /// What an order-rule wait waits for, to follow "Waiting for" ("ACME-9 to
    /// merge"). Empty for a wait the planner found ([`Dependency::waiting_for`]).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub waits_for: String,
    /// The other changes of the same wait: the run goes on once this one and
    /// all of these merged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub also: Vec<Dependency>,
    /// Planned work left on the run's open pull request that needs these
    /// changes: everything else is built, and once they merged the run goes
    /// on with exactly this. Empty for a run that waits before it codes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub planned: Vec<String>,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

impl Dependency {
    /// Every change of the wait, this one first.
    pub fn parts(&self) -> Vec<Dependency> {
        std::iter::once(Dependency {
            also: Vec::new(),
            ..self.clone()
        })
        .chain(self.also.iter().cloned())
        .collect()
    }

    /// One wait for all of `parts` (`None` without any), each change once.
    pub fn of_parts(parts: Vec<Dependency>) -> Option<Dependency> {
        let mut once: Vec<Dependency> = Vec::new();
        for p in parts {
            if !once.iter().any(|o| o.one_is(&p)) {
                once.push(p);
            }
        }
        let mut parts = once.into_iter();
        let mut first = parts.next()?;
        first.also = parts.collect();
        Some(first)
    }

    /// What the ticket and the run page call the wait: each change's own
    /// name ([`Dependency::one`]), as one list ("TK-1, TK-2 and TK-3").
    pub fn label(&self) -> String {
        let parts = self.parts();
        if parts.len() == 1 {
            return self.one();
        }
        let names: Vec<String> = parts
            .iter()
            .map(|p| {
                if p.ticket.is_empty() {
                    p.one()
                } else {
                    p.ticket.clone()
                }
            })
            .collect();
        and_list(&names)
    }

    /// This change alone: `TK-1 (acme/site#12)`, `TK-1`, or `acme/site#12`.
    fn one(&self) -> String {
        let pr =
            (self.pr > 0 && !self.repo.is_empty()).then(|| format!("{}#{}", self.repo, self.pr));
        match (self.ticket.is_empty(), pr) {
            (false, Some(p)) => format!("{} ({p})", self.ticket),
            (false, None) => self.ticket.clone(),
            (true, Some(p)) => p,
            (true, None) => "the change this ticket builds on".to_string(),
        }
    }

    /// What the pages say after "Waiting for".
    pub fn waiting_for(&self) -> String {
        if !self.waits_for.is_empty() {
            return self.waits_for.clone();
        }
        if !self.rule_id.is_empty() && self.ticket.is_empty() {
            return "the rest of the sprint to be out".into();
        }
        format!("{} to merge", self.label())
    }

    /// The same wait or a part of it: every change of `other` is one of
    /// this wait's (a wait already noted for them is not noted again).
    pub fn same(&self, other: &Dependency) -> bool {
        let mine = self.parts();
        other
            .parts()
            .iter()
            .all(|o| mine.iter().any(|m| m.one_is(o)))
    }

    /// The same single change.
    fn one_is(&self, other: &Dependency) -> bool {
        (!self.ticket.is_empty() && self.ticket.eq_ignore_ascii_case(&other.ticket))
            || (self.pr > 0 && self.pr == other.pr && self.repo.eq_ignore_ascii_case(&other.repo))
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| "{}".into())
    }

    pub fn from_json(s: &str) -> Option<Dependency> {
        serde_json::from_str(s).ok()
    }
}

/// "a", "a and b", "a, b and c".
fn and_list(names: &[String]) -> String {
    match names {
        [] => String::new(),
        [one] => one.clone(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

/// Run attribute: when a waiting run was last sent on its way (unix seconds).
/// Two checks at the same moment (a person's "Start now" and a pull request
/// event) would each send the run on; the one that writes this first does.
pub const RELEASED: &str = "wait_released_at";
/// A run sent on and still waiting after this long is sent again (its message
/// was lost).
pub const RELEASE_SECS: i64 = 600;

/// The one note on the ticket.
pub fn note(dep: &Dependency) -> String {
    if !dep.line.is_empty() {
        return dep.line.clone();
    }
    if !dep.planned.is_empty() {
        return format!(
            "Waiting for {} to merge. The rest is built; this run adds what needs it by itself \
             after that.",
            dep.label()
        );
    }
    format!(
        "Waiting for {} to merge; this run continues by itself after that.",
        dep.label()
    )
}

/// Whether the ticket hears about this wait: once per dependency, never
/// again for a wait already noted (a redelivery, a later step, the sweep).
pub fn should_note(earlier: Option<&Dependency>, dep: &Dependency) -> bool {
    !earlier.is_some_and(|e| e.noted && e.same(dep))
}

/// How a planner says that what the ticket changes isn't there yet, by what
/// the sentence means rather than one fixed wording: something not built,
/// merged or created; not existing yet or not on `main`; only in an open
/// pull request; or to be done once or after another change merges.
fn not_there_yet() -> &'static [regex::Regex] {
    static RES: std::sync::OnceLock<Vec<regex::Regex>> = std::sync::OnceLock::new();
    RES.get_or_init(|| {
        const NO: &str = r"(?:\bnot|n't|\bnever|\bnone of)\b";
        [
            format!(
                r"{NO}(?:\s+\w+){{0,3}}?\s+(?:built|merged?|created|implemented|landed|shipped)\b"
            ),
            format!(r"{NO}(?:\s+\w+){{0,2}}?\s+(?:exist|there|available|present)\b[^.;]{{0,40}}?\b(?:yet|main)\b"),
            format!(r"{NO}(?:\s+yet)?\s+(?:exist\s+)?(?:yet\s+)?(?:on|in)\s+(?:the\s+)?`?main\b"),
            r"\bonly (?:exists? )?(?:in|on) (?:the |an? )?(?:still )?open (?:pr|pull request)\b".to_string(),
            r"\b(?:until|once|after|when)\b[^.;]{0,60}?\b(?:merges?|(?:is|are|has|have|been) merged|lands?)\b"
                .to_string(),
            ON_MAIN.to_string(),
            r"\b(?:still|yet) to be (?:built|merged|created|implemented)\b".to_string(),
        ]
        .iter()
        .map(|p| regex::Regex::new(p).expect("a fixed pattern"))
        .collect()
    })
}

/// "After #12 is on `main`": the same as after it merges.
const ON_MAIN: &str =
    r"\b(?:until|once|after|when)\b[^.;]{0,60}?\b(?:is|are) (?:on|in) (?:the )?`?main\b";

/// Whether the cause says the ticket's target doesn't exist yet.
pub fn target_missing(cause: &str) -> bool {
    let t = cause
        .to_lowercase()
        .replace('\u{2019}', "'")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    not_there_yet().iter().any(|re| re.is_match(&t))
}

/// Whether a planned task left undone waits for another change. A task not
/// done usually says its own file doesn't exist, so that alone is work to
/// build: this one names the merge it needs ("import the hook once it
/// merges"), or the ticket or pull request its missing part comes from.
/// Work for after this same pull request merges waits for nobody else.
pub fn task_waits(item: &str) -> bool {
    static RES: std::sync::OnceLock<[regex::Regex; 3]> = std::sync::OnceLock::new();
    let [merge, own, on_main] = RES.get_or_init(|| {
        [
            r"\b(?:until|once|after|when)\b[^.;]{0,60}?\b(?:merges?|(?:is|are|has|have|been) merged|lands?)\b",
            r"\b(?:until|once|after|when)\s+(?:this|the)\s+(?:same\s+)?(?:pr|pull request|change|branch)\s+(?:merges?|is merged|has merged|lands?|is on `?main)\b",
            ON_MAIN,
        ]
        .map(|p| regex::Regex::new(p).expect("a fixed pattern"))
    });
    let t = item.to_lowercase();
    if own.is_match(&t) {
        return false;
    }
    merge.is_match(&t)
        || on_main.is_match(&t)
        || (target_missing(item)
            && (!ticket_keys(item).is_empty() || !pull_refs(item, "own/repo").is_empty()))
}

/// The part of a wait that planned work `items` needs: the changes the items
/// name, and the ones with a pull request already open. A ticket of the same
/// feature with no pull request may itself wait for this run (the feature's
/// tests and rollout do), so it is waited for only when nothing else is
/// found.
pub fn for_planned(dep: &Dependency, items: &[String]) -> Dependency {
    let named = ticket_keys(&items.join("\n"));
    let parts: Vec<Dependency> = dep
        .parts()
        .into_iter()
        .filter(|p| p.pr > 0 || named.iter().any(|k| k.eq_ignore_ascii_case(&p.ticket)))
        .collect();
    let mut out = Dependency::of_parts(parts).unwrap_or_else(|| dep.clone());
    out.since = dep.since.clone();
    out.noted = dep.noted;
    out.planned = items.to_vec();
    out
}

/// The pull requests `text` names, once each: `owner/repo#12`, a GitHub
/// link, or `PR #12` in the run's own repository `own_repo`.
pub fn pull_refs(text: &str, own_repo: &str) -> Vec<(String, u64)> {
    static RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let re = RE.get_or_init(|| {
        regex::Regex::new(
            r"(?i)github\.com/([\w.-]+/[\w.-]+)/pull/(\d+)|\b([\w.-]+/[\w.-]+)#(\d+)\b|\b(?:prs?|pull requests?)\s+#(\d+)\b",
        )
        .expect("a fixed pattern")
    });
    let mut out: Vec<(String, u64)> = Vec::new();
    for c in re.captures_iter(text) {
        let repo = c.get(1).or(c.get(3)).map_or(own_repo, |m| m.as_str());
        let n = c.get(2).or(c.get(4)).or(c.get(5));
        let Some(n) = n.and_then(|m| m.as_str().parse::<u64>().ok()) else {
            continue;
        };
        let known = |(r, x): &(String, u64)| *x == n && r.eq_ignore_ascii_case(repo);
        if n > 0 && repo.contains('/') && !out.iter().any(known) {
            out.push((repo.to_string(), n));
        }
    }
    out
}

/// The feature a ticket's title files it under: the words before its first
/// colon ("Gift cards: the balance page"), two or more of them. `None` for
/// a title without one, or a commit style prefix ("fix: ...").
pub fn feature_of(title: &str) -> Option<String> {
    let (head, rest) = title.split_once(':')?;
    let head = head.trim();
    (head.split_whitespace().count() >= 2 && head.chars().count() <= 80 && !rest.trim().is_empty())
        .then(|| head.to_string())
}

/// The change folders of a spec (`openspec/changes/<name>`) `text` names.
pub fn spec_changes(text: &str) -> Vec<String> {
    static RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let re = RE.get_or_init(|| {
        regex::Regex::new(r"openspec/changes/([A-Za-z0-9][\w-]*)").expect("a fixed pattern")
    });
    let mut out: Vec<String> = Vec::new();
    for c in re.captures_iter(text) {
        let name = c[1].to_string();
        if name != "archive" && !out.contains(&name) {
            out.push(name);
        }
    }
    out
}

/// Ticket keys (`ABC-123`) in `text`, in order, once each.
pub fn ticket_keys(text: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let b: Vec<char> = text.chars().collect();
    let mut i = 0;
    while i < b.len() {
        let start = i;
        let boundary = start == 0 || !b[start - 1].is_ascii_alphanumeric();
        while i < b.len() && b[i].is_ascii_uppercase() {
            i += 1;
        }
        let letters = i - start;
        if boundary && letters >= 2 && i < b.len() && b[i] == '-' {
            let d0 = i + 1;
            let mut j = d0;
            while j < b.len() && b[j].is_ascii_digit() {
                j += 1;
            }
            let ends = j == b.len() || !b[j].is_ascii_alphanumeric();
            if j > d0 && ends {
                let key: String = b[start..j].iter().collect();
                if !out.contains(&key) {
                    out.push(key);
                }
                i = j;
                continue;
            }
        }
        i = if i == start { i + 1 } else { i };
    }
    out
}

/// One of the team's runs for another ticket, as the record has it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OtherWork {
    pub ticket: String,
    pub run_id: String,
    pub repo: String,
    pub pr: u64,
    pub status: String,
    /// The tickets this work waits for itself.
    pub waits_on: Vec<String>,
}

impl OtherWork {
    /// Whether it still has a change to merge: not merged, closed or
    /// cancelled, and not finished without a pull request.
    pub fn is_open(&self) -> bool {
        match self.status.as_str() {
            "merged" | "closed" | "cancelled" | "no_change" | "needs_outside_change" => false,
            "completed" => self.pr > 0,
            _ => true,
        }
    }

    fn dependency(&self) -> Dependency {
        Dependency {
            ticket: self.ticket.clone(),
            repo: self.repo.clone(),
            pr: self.pr,
            run_id: self.run_id.clone(),
            ..Default::default()
        }
    }
}

/// Where [`find`] looks for the changes a run waits for.
#[derive(Debug, Clone, Default)]
pub struct Sources<'a> {
    /// The planner's cause.
    pub cause: &'a str,
    /// Tickets and pull requests the planner listed as what the run waits
    /// for (`FixDecision::waits_for`), as text. With one, the cause needs no
    /// wording of its own.
    pub listed: &'a str,
    /// The ticket's title and description.
    pub ticket_text: &'a str,
    /// Ticket keys the ticket links.
    pub linked: &'a [String],
    pub own_ticket: &'a str,
    /// The team's newest run for each ticket named.
    pub work: &'a [OtherWork],
    /// The team's newest runs on the same feature or spec.
    pub siblings: &'a [OtherWork],
    /// Open pull requests the cause or the list names.
    pub pulls: &'a [(String, u64)],
}

/// The changes a run waits for, as one wait:
///
/// - every ticket the planner's list or cause names that still has work open
///   (else the first it names that no run of the team builds);
/// - else a ticket the ticket's links or description name with open work;
/// - else every open run on the same feature or spec;
/// - and every open pull request the list or the cause names.
///
/// `None` when nothing says the target is missing, or no other change is
/// found.
pub fn find(from: &Sources<'_>, now: &str) -> Option<Dependency> {
    if from.listed.trim().is_empty() && !target_missing(from.cause) {
        return None;
    }
    let own = from.own_ticket.trim();
    let not_own = |k: &String| !k.eq_ignore_ascii_case(own);
    let held_by_us = |w: &OtherWork| w.waits_on.iter().any(|k| k.eq_ignore_ascii_case(own));
    let runs_of = |k: &str| -> Vec<&OtherWork> {
        from.work
            .iter()
            .filter(|w| w.ticket.eq_ignore_ascii_case(k))
            .collect()
    };
    let open_of = |k: &String| -> Option<Dependency> {
        let mut runs = runs_of(k);
        runs.retain(|w| w.is_open() && !held_by_us(w));
        runs.sort_by_key(|w| std::cmp::Reverse(w.pr > 0));
        runs.first().map(|w| w.dependency())
    };
    let mut named = ticket_keys(from.listed);
    named.extend(ticket_keys(from.cause));
    named.retain(not_own);
    let mut parts: Vec<Dependency> = named.iter().filter_map(open_of).collect();
    if parts.is_empty() {
        let mut others = from.linked.to_vec();
        others.extend(ticket_keys(from.ticket_text));
        others.retain(not_own);
        parts.extend(others.iter().find_map(open_of));
    }
    if parts.is_empty() {
        parts.extend(
            from.siblings
                .iter()
                .filter(|w| not_own(&w.ticket) && w.is_open() && !held_by_us(w))
                .map(OtherWork::dependency),
        );
    }
    parts.extend(from.pulls.iter().map(|(repo, pr)| Dependency {
        repo: repo.clone(),
        pr: *pr,
        ..Default::default()
    }));
    if parts.is_empty() {
        // A ticket no run builds: it is waited for by its key.
        parts.extend(
            named
                .iter()
                .find(|k| runs_of(k).is_empty())
                .map(|k| Dependency {
                    ticket: k.clone(),
                    ..Default::default()
                }),
        );
    }
    let mut dep = Dependency::of_parts(parts)?;
    dep.since = now.to_string();
    Some(dep)
}

/// Where the dependency stands now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Settled {
    /// Merged: the waiting run plans again against the new base and goes on.
    Merged,
    /// Closed without merging: the run stops as "needs you".
    ClosedUnmerged,
    /// Its run failed or is stuck: the run page says so (the self-heal
    /// sweep resumes that run); still waiting.
    DependencyStuck(String),
    /// Still open.
    Waiting,
}

/// The dependency's pull request, when it has one: `(state, merged)` as
/// GitHub gives them; its run's status, when it has one.
pub fn settle(pr: Option<(&str, bool)>, dep_run_status: Option<&str>) -> Settled {
    match pr {
        Some((_, true)) => return Settled::Merged,
        Some(("closed", false)) => return Settled::ClosedUnmerged,
        _ => {}
    }
    match dep_run_status {
        Some("needs_input") => {
            Settled::DependencyStuck("the run building it waits for an answer".into())
        }
        Some("failed") => Settled::DependencyStuck("the run building it stopped".into()),
        Some("cancelled" | "closed") => {
            Settled::DependencyStuck("the run building it was closed".into())
        }
        Some("merged") => Settled::Merged,
        _ => Settled::Waiting,
    }
}

/// Where a wait for several changes stands: each change with how it settled.
/// The changes merged drop out, and what is left is the wait now. The run
/// goes on when all merged; while one is still open it waits, whatever
/// happened to the others; only when the rest merged does one closed
/// without merging stop it.
pub fn settle_all(whole: &Dependency, each: Vec<(Dependency, Settled)>) -> (Dependency, Settled) {
    let kept = |parts: Vec<Dependency>| {
        let mut d = Dependency::of_parts(parts).unwrap_or_default();
        d.since = whole.since.clone();
        d.noted = whole.noted;
        d.planned = whole.planned.clone();
        d
    };
    let pick = |f: &dyn Fn(&Settled) -> bool| -> Vec<Dependency> {
        each.iter()
            .filter(|(_, s)| f(s))
            .map(|(d, _)| d.clone())
            .collect()
    };
    let open = pick(&|s| matches!(s, Settled::Waiting | Settled::DependencyStuck(_)));
    let closed = pick(&|s| *s == Settled::ClosedUnmerged);
    if !open.is_empty() {
        // Said only when nothing else is moving: every open change is stuck.
        let stuck: Vec<&(Dependency, Settled)> = each
            .iter()
            .filter(|(_, s)| matches!(s, Settled::DependencyStuck(_)))
            .collect();
        let settled = match stuck.first() {
            Some((_, why)) if stuck.len() == open.len() => why.clone(),
            _ => Settled::Waiting,
        };
        let mut left = open;
        left.extend(closed);
        return (kept(left), settled);
    }
    if !closed.is_empty() {
        return (kept(closed), Settled::ClosedUnmerged);
    }
    (whole.clone(), Settled::Merged)
}

/// What a run that stopped because its dependency closed does when the
/// dependency's pull request moves again: reopened, it waits for the merge
/// again; merged, it goes on as any merge does. `None` while it stays
/// closed (or can't be read).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AfterClose {
    Reopened,
    Merged,
}

/// [`AfterClose`] for the dependency's pull request as GitHub gives it.
pub fn after_close(pr: Option<(&str, bool)>) -> Option<AfterClose> {
    match pr {
        Some((_, true)) => Some(AfterClose::Merged),
        Some(("open", false)) => Some(AfterClose::Reopened),
        _ => None,
    }
}

/// What the stopped run asks of a person: reopen the change (the run then
/// waits for it again by itself) or change the ticket (a new run starts by
/// itself).
pub fn closed_action(dep: &Dependency) -> String {
    format!(
        "Reopen {} {CLOSED_ASK} the run goes back to waiting for its merge by itself once it is \
         reopened, and a change to the ticket starts a new run by itself",
        dep.label()
    )
}

/// The words of [`closed_action`] after the change's label.
const CLOSED_ASK: &str = "on GitHub, or change this ticket;";

/// Whether a run's wait, by its action, is the stop [`closed_action`]
/// wrote: its change closed without merging. A run keeps the change it
/// waited on after it went on, so a later wait of another kind (a question,
/// an approval, a person's own stop) is never read as the change closing.
pub fn waits_on_close(action: &str) -> bool {
    let a = action.split_whitespace().collect::<Vec<_>>().join(" ");
    a.starts_with("Reopen ") && a.contains(CLOSED_ASK)
}

/// Whether the pull request `pr` of `repo` that moved (a merge, a close, a
/// reopen as GitHub reports it) is the change `dep` waits on. An empty repo
/// or no number (the sweep) reads every dependency.
pub fn moved_is(dep: &Dependency, repo: &str, pr: u64) -> bool {
    repo.is_empty()
        || pr == 0
        || dep
            .parts()
            .iter()
            .any(|d| d.pr == pr && d.repo.eq_ignore_ascii_case(repo))
}

/// Whether a pull request event `action` asks the team's waiting runs to
/// read their change again: a close (merged or not) settles a wait, and a
/// reopen takes a run stopped by that close back to waiting at once.
pub fn event_moves_change(action: &str) -> bool {
    matches!(action, "closed" | "reopened")
}

/// The reason a run stops when its dependency closed without merging.
pub fn closed_reason(dep: &Dependency) -> String {
    format!(
        "{} was closed without merging, so what this ticket changes still doesn't exist.",
        dep.label()
    )
}

/// The line the run page shows while the dependency's run is stuck.
pub fn stuck_line(dep: &Dependency, why: &str) -> String {
    format!("Still waiting for {}: {why}.", dep.label())
}

#[cfg(test)]
mod after_close_tests {
    use super::*;

    #[test]
    fn a_reopened_or_merged_change_takes_the_run_back() {
        assert_eq!(
            after_close(Some(("open", false))),
            Some(AfterClose::Reopened)
        );
        assert_eq!(
            after_close(Some(("closed", true))),
            Some(AfterClose::Merged)
        );
        assert_eq!(after_close(Some(("closed", false))), None);
        assert_eq!(after_close(None), None);
        let a = closed_action(&Dependency::default());
        assert!(!a.contains("press Retry"), "{a}");
        assert_eq!(crate::rendered::person_text(&a), None, "{a}");
    }

    #[test]
    fn a_reopen_or_close_reaches_only_the_runs_of_that_change() {
        assert!(event_moves_change("reopened"));
        assert!(event_moves_change("closed"));
        for other in ["opened", "synchronize", "edited", "labeled", ""] {
            assert!(!event_moves_change(other), "{other}");
        }
        let dep = Dependency {
            ticket: "WEB-7".into(),
            repo: "acme/bookstore-web".into(),
            pr: 12,
            ..Default::default()
        };
        assert!(moved_is(&dep, "Acme/Bookstore-Web", 12));
        assert!(!moved_is(&dep, "acme/bookstore-web", 13));
        assert!(!moved_is(&dep, "acme/other", 12));
        // The sweep names no change: every dependency is read.
        assert!(moved_is(&dep, "", 0));
    }

    #[test]
    fn only_the_closed_change_stop_is_read_as_its_change_closing() {
        let dep = Dependency {
            ticket: "WEB-7".into(),
            repo: "acme/bookstore-web".into(),
            pr: 12,
            ..Default::default()
        };
        assert!(waits_on_close(&closed_action(&dep)));
        assert!(waits_on_close(&closed_action(&Dependency::default())));
        // As the wait stores it: one line, cut to its limit.
        let stored: String = closed_action(&dep).chars().take(200).collect();
        assert!(waits_on_close(&stored), "{stored}");
        for other in [
            "Write the product decision in a comment on the ticket; the run continues by itself \
             when the comment arrives",
            crate::run_wake::APPROVAL_ACTION,
            "Decide whether the run goes on: press Retry on the run in CoderHelm to start it \
             again, or leave it stopped",
            "",
        ] {
            assert!(!waits_on_close(other), "{other}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CAUSE: &str = "The ticket flips dry_run in envs/prod/job.tf, but that file, the job \
        (TK-10) and the table it writes don't exist yet in any environment.";

    #[test]
    fn a_missing_target_names_the_change_that_makes_it() {
        assert!(target_missing(CAUSE));
        assert!(!target_missing(
            "The fix belongs in the vendor's dashboard."
        ));
        assert_eq!(
            ticket_keys("see TK-10, AB-2 and TK-10; not x-1 or A-1"),
            vec!["TK-10", "AB-2"]
        );
        let work = vec![OtherWork {
            ticket: "TK-10".into(),
            run_id: "R10".into(),
            repo: "acme/infra".into(),
            pr: 12,
            status: "awaiting_ci".into(),
            ..Default::default()
        }];
        let from = |cause: &'static str, text: &'static str, work: &[OtherWork]| {
            find(
                &Sources {
                    cause,
                    ticket_text: text,
                    own_ticket: "TK-11",
                    work,
                    ..Default::default()
                },
                "t",
            )
        };
        let d = from(CAUSE, "A follow-up of TK-10", &work).unwrap();
        assert_eq!(d.label(), "TK-10 (acme/infra#12)");
        assert_eq!(
            note(&d),
            "Waiting for TK-10 (acme/infra#12) to merge; this run continues by itself after that."
        );
        // No run for it: the ticket alone.
        let d = from(CAUSE, "", &[]).unwrap();
        assert_eq!(d.label(), "TK-10");
        // Its own key is never its dependency; nothing missing, no wait.
        assert!(from("TK-11 doesn't exist yet", "", &[]).is_none());
        assert!(from("needs a vendor setting", "TK-10", &work).is_none());
    }

    #[test]
    fn the_dependency_settles_the_wait() {
        assert_eq!(settle(Some(("closed", true)), None), Settled::Merged);
        assert_eq!(
            settle(Some(("closed", false)), None),
            Settled::ClosedUnmerged
        );
        assert_eq!(
            settle(Some(("open", false)), Some("running")),
            Settled::Waiting
        );
        assert!(matches!(
            settle(Some(("open", false)), Some("failed")),
            Settled::DependencyStuck(_)
        ));
        assert_eq!(settle(None, None), Settled::Waiting);
        let d = Dependency {
            ticket: "TK-10".into(),
            ..Default::default()
        };
        assert!(d.same(&Dependency {
            ticket: "tk-10".into(),
            pr: 3,
            ..Default::default()
        }));
        assert_eq!(Dependency::from_json(&d.to_json()), Some(d));
    }

    #[test]
    fn a_missing_target_is_read_by_what_the_sentence_means() {
        for says in [
            "The screens and the endpoint haven't been built; the spec is only in the open PR #40.",
            "The feature this ticket tests does not exist on `main` yet.",
            "Nothing can be tested until the balance page is merged.",
            "The hook has not yet been merged.",
            "The table isn\u{2019}t on main yet.",
        ] {
            assert!(target_missing(says), "{says}");
        }
        for other in [
            "The fix belongs in the vendor's dashboard.",
            "The record does not exist in the supplier's system.",
            "The price is wrong because the import job merged two editions.",
            "The certificate expired and only its owner can renew it.",
        ] {
            assert!(!target_missing(other), "{other}");
        }
    }

    #[test]
    fn pull_requests_features_and_specs_are_read_from_the_words() {
        assert_eq!(
            pull_refs(
                "only in the open PR #40, acme/api#7 and https://github.com/acme/web/pull/3; \
                 issue #9; PR #40",
                "acme/app"
            ),
            vec![
                ("acme/app".to_string(), 40),
                ("acme/api".to_string(), 7),
                ("acme/web".to_string(), 3)
            ]
        );
        assert_eq!(
            feature_of("Gift cards: the balance page").as_deref(),
            Some("Gift cards")
        );
        assert_eq!(feature_of("fix: the balance"), None);
        assert_eq!(feature_of("Add the balance page"), None);
        assert_eq!(
            spec_changes("Spec: openspec/changes/gift-cards/ (tasks 5 to 6)"),
            vec!["gift-cards"]
        );
    }

    #[test]
    fn a_wait_for_several_ends_when_all_merged() {
        let part = |t: &str| Dependency {
            ticket: t.into(),
            ..Default::default()
        };
        let mut whole =
            Dependency::of_parts(vec![part("TK-1"), part("TK-2"), part("tk-1")]).unwrap();
        whole.noted = true;
        assert_eq!(whole.label(), "TK-1 and TK-2");
        let (left, now) = settle_all(
            &whole,
            vec![
                (part("TK-1"), Settled::Merged),
                (part("TK-2"), Settled::Waiting),
            ],
        );
        assert_eq!((left.label().as_str(), now), ("TK-2", Settled::Waiting));
        assert!(left.noted && !should_note(Some(&whole), &left));
        let (left, now) = settle_all(
            &whole,
            vec![
                (part("TK-1"), Settled::ClosedUnmerged),
                (part("TK-2"), Settled::Merged),
            ],
        );
        assert_eq!(
            (left.label().as_str(), now),
            ("TK-1", Settled::ClosedUnmerged)
        );
        let all = vec![
            (part("TK-1"), Settled::Merged),
            (part("TK-2"), Settled::Merged),
        ];
        assert_eq!(settle_all(&whole, all).1, Settled::Merged);
        assert_eq!(Dependency::from_json(&whole.to_json()), Some(whole));
    }
}
