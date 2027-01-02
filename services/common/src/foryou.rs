//! The "For you" page: what is one person's, decided in code.
//!
//! Everything here is pure, so each rule is a test:
//!
//! - **Identity.** A Jira account is linked to a dashboard user by the
//!   person's own action, strongest first: a signed one-time code the person
//!   makes on the dashboard and redeems from the Jira app as themselves
//!   ([`issue_code`], [`verify_code`]), or a pick from the site's Jira users.
//!   With no link, an automatic match ([`auto_match`]) by the sign-in email
//!   and then by a display name only one Jira user has is stored with how it
//!   was matched ([`LinkMethod`]). It brings the person's own sprint list and
//!   nothing else, and the person can change it or say "Not me", which is
//!   remembered ([`Prefs::identity_no`]). A manual pick or a code always wins
//!   over an automatic match, and one Jira account is never matched
//!   automatically to two people: both are asked "Is this you?"
//!   ([`identity_suggestion`]) instead.
//! - **Fit bands.** Whether a sprint ticket suits CoderHelm: Good fit, Maybe
//!   (plan first) or Not suggested, with the reasons and what is missing
//!   ([`fit`]). A checklist, never a score or a percentage.
//! - **Needs, grouped by whose turn it is** ([`pr_group`]) and the private
//!   stats: what waits on you, your pull requests waiting on others, and
//!   your median review turnaround ([`review_turnaround`]).
//! - **Suggestions** and their lifecycle ([`reconcile`]): one per row, shown
//!   only on a new or changed item, withdrawn with its reason when its basis
//!   changes, dismissed in one click with optional reasons that each make a
//!   fixed, visible change ([`DISMISS_REASONS`]).
//! - **The person's own settings** ([`Prefs`]): section order and hidden
//!   sections, the landing page, snoozed and done items, dismissals and
//!   muted kinds. Stored per user, read by nobody else.
//!
//! All rows live on the settings table under the team's partition key; the
//! user's id is part of every sort key, and no route takes a user parameter.

use std::collections::{BTreeMap, BTreeSet};

use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

// ── Keys ────────────────────────────────────────────────────────────────────

/// One person's settings and marks: `FORYOU#USER#<user id>`.
pub const USER_PREFIX: &str = "FORYOU#USER#";
/// The Jira account a person linked: `FORYOU#JIRA#<user id>` holds
/// `account_id`. The account's own `JIRAUSER#<accountId>` row holds
/// `linked_user` back.
pub const JIRA_LINK_PREFIX: &str = "FORYOU#JIRA#";
/// A one-time link code, by its hash: `FORYOU#CODE#<sha256>`.
pub const CODE_PREFIX: &str = "FORYOU#CODE#";
/// A ticket given to CoderHelm from For you: `FORYOU#GIVE#<ticket key>`.
pub const GIVE_PREFIX: &str = "FORYOU#GIVE#";
/// The field on `JIRAUSER#<accountId>` naming the dashboard user it is
/// linked to.
pub const FIELD_LINKED_USER: &str = "linked_user";

pub fn user_sk(user: &str) -> String {
    format!("{USER_PREFIX}{user}")
}
pub fn jira_link_sk(user: &str) -> String {
    format!("{JIRA_LINK_PREFIX}{user}")
}
pub fn give_sk(ticket: &str) -> String {
    format!("{GIVE_PREFIX}{ticket}")
}

/// How long a link code works.
pub const CODE_TTL_SECS: i64 = 15 * 60;

// ── Link codes ──────────────────────────────────────────────────────────────

const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

fn b32(bytes: &[u8]) -> String {
    let mut out = String::new();
    let mut acc: u32 = 0;
    let mut bits = 0;
    for b in bytes {
        acc = (acc << 8) | *b as u32;
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            out.push(ALPHABET[((acc >> bits) & 31) as usize] as char);
        }
    }
    if bits > 0 {
        out.push(ALPHABET[((acc << (5 - bits)) & 31) as usize] as char);
    }
    out
}

fn tag(secret: &[u8], team: &str, body: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("any key length");
    mac.update(b"foryou-link\0");
    mac.update(team.as_bytes());
    mac.update(b"\0");
    mac.update(body.as_bytes());
    b32(&mac.finalize().into_bytes()[..5])
}

/// A code as people type it: upper case, no dashes or spaces, `I`/`L` read
/// as `1` and `O` as `0`.
pub fn normalize_code(raw: &str) -> String {
    raw.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| match c.to_ascii_uppercase() {
            'I' | 'L' => '1',
            'O' => '0',
            c => c,
        })
        .collect()
}

/// The row a code is stored under: its hash, bound to the team.
pub fn code_sk(team: &str, code: &str) -> String {
    let h = Sha256::digest(format!("{team}\0{}", normalize_code(code)).as_bytes());
    format!("{CODE_PREFIX}{}", hex::encode(h))
}

/// A new one-time code for the team: 8 random characters and 8 of their
/// signature, shown as `ABCD-EFGH-JKMN-PQRS`. Returns the code shown and the
/// key its row is stored under.
pub fn issue_code(secret: &[u8], team: &str, random: [u8; 5]) -> (String, String) {
    let body = b32(&random);
    let code = format!("{body}{}", tag(secret, team, &body));
    let shown = code
        .as_bytes()
        .chunks(4)
        .map(|c| std::str::from_utf8(c).unwrap_or_default())
        .collect::<Vec<_>>()
        .join("-");
    let sk = code_sk(team, &code);
    (shown, sk)
}

/// A code's signature holds for this team. Checked before any read, so a
/// guessed or another team's code costs nothing.
pub fn verify_code(secret: &[u8], team: &str, raw: &str) -> bool {
    use subtle::ConstantTimeEq;
    let code = normalize_code(raw);
    if code.len() != 16 {
        return false;
    }
    let (body, sig) = code.split_at(8);
    bool::from(tag(secret, team, body).as_bytes().ct_eq(sig.as_bytes()))
}

/// A Jira account id as Atlassian issues them (`557058:...` or a 24-hex id):
/// nothing that could end a JQL string.
pub fn valid_account_id(id: &str) -> bool {
    (8..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b':' || b == b'-')
}

/// A Jira user CoderHelm has seen, for the "Is this you?" suggestion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SeenJiraUser {
    pub account_id: String,
    pub name: String,
    pub email: String,
    /// Already linked to someone.
    pub linked: bool,
    /// Tickets this account was seen on (the first few), so "Is this you?"
    /// shows where the match came from.
    pub seen_on: Vec<String>,
    /// How the account it is linked to someone, when it is (`code`, `manual`,
    /// `email`, `name`); empty when it is nobody's.
    pub linked_method: String,
}

/// How a Jira account came to be linked to a person. Code and a manual pick
/// are the person's own proof and always win; email and name are matches the
/// person can correct.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkMethod {
    Code,
    /// The person signed in to Atlassian and Atlassian said which account
    /// they are (`routes::atlassian_link`): the same proof as a code.
    Atlassian,
    Manual,
    Email,
    Name,
}

impl LinkMethod {
    pub fn as_str(self) -> &'static str {
        match self {
            LinkMethod::Code => "code",
            LinkMethod::Atlassian => "atlassian",
            LinkMethod::Manual => "manual",
            LinkMethod::Email => "email",
            LinkMethod::Name => "name",
        }
    }

    /// A stored word; a link made before methods were kept was made with a code.
    pub fn parse(raw: &str) -> LinkMethod {
        match raw {
            "atlassian" => LinkMethod::Atlassian,
            "manual" => LinkMethod::Manual,
            "email" => LinkMethod::Email,
            "name" => LinkMethod::Name,
            _ => LinkMethod::Code,
        }
    }

    /// A match CoderHelm made, which a person's own link replaces.
    pub fn is_auto(self) -> bool {
        matches!(self, LinkMethod::Email | LinkMethod::Name)
    }

    /// Only a signed one-time code, or Atlassian itself saying who the
    /// signed-in person is, proves the person controls the Jira account. A
    /// match or a pick shows what is theirs and does nothing more: starting
    /// runs and the needs list ask for proof.
    pub fn is_proof(self) -> bool {
        matches!(self, LinkMethod::Code | LinkMethod::Atlassian)
    }

    /// Who wins an account: a code over a pick over a match.
    pub fn rank(self) -> u8 {
        match self {
            LinkMethod::Code | LinkMethod::Atlassian => 3,
            LinkMethod::Manual => 2,
            LinkMethod::Email | LinkMethod::Name => 1,
        }
    }
}

/// Whose a ticket's Jira assignee is, for where its run goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssigneeStanding {
    /// This member (`USER#<id>`).
    Member(String),
    /// Another member links or fits the account, or its own row names
    /// someone else (`identity::JiraState::Contested`): nobody's until one
    /// of them proves it with the code.
    Contested,
    /// The person who confirmed it has another name than Jira shows for it
    /// (`identity::JiraState::NameMismatch`): theirs once they prove it.
    NameMismatch,
    /// Nobody links it, or only a match nobody confirmed.
    Nobody,
}

impl AssigneeStanding {
    pub fn member(&self) -> Option<&str> {
        match self {
            AssigneeStanding::Member(m) => Some(m),
            _ => None,
        }
    }

    /// What the run carries when the account is somebody's but not
    /// settled (`TicketMessage::assignee_link`).
    pub fn problem(&self) -> Option<&'static str> {
        match self {
            AssigneeStanding::Contested => Some(ASSIGNEE_CONTESTED),
            AssigneeStanding::NameMismatch => Some(ASSIGNEE_NAME_MISMATCH),
            _ => None,
        }
    }
}

/// [`AssigneeStanding::Contested`] as a run carries it.
pub const ASSIGNEE_CONTESTED: &str = "contested";
/// [`AssigneeStanding::NameMismatch`] as a run carries it.
pub const ASSIGNEE_NAME_MISMATCH: &str = "name_mismatch";

/// The person being matched, from their own CoderHelm user.
#[derive(Debug, Clone, Copy)]
pub struct Person<'a> {
    pub email: &'a str,
    pub name: &'a str,
}

/// What matching a person to the site's Jira users found.
#[derive(Debug, PartialEq, Eq)]
pub enum AutoMatch<'a> {
    /// Exactly one Jira user fits: link it, with this method.
    Matched(&'a SeenJiraUser, LinkMethod),
    /// A Jira user fits, but another CoderHelm user fits it too: link
    /// nobody; both are asked "Is this you?".
    Conflict(&'a SeenJiraUser),
    Nothing,
}

/// A name folded for comparing: lowercase, accents dropped, letters only
/// per word (`"José  Núñez-Ríos"` is `["jose", "nunez", "rios"]`).
pub fn name_words(name: &str) -> Vec<String> {
    use unicode_normalization::char::is_combining_mark;
    use unicode_normalization::UnicodeNormalization;
    name.nfd()
        .filter(|c| !is_combining_mark(*c))
        .collect::<String>()
        .to_lowercase()
        .split(|c: char| c.is_whitespace() || c == '-' || c == '.' || c == '_')
        .map(|w| {
            w.chars()
                .filter(|c| c.is_alphanumeric())
                .collect::<String>()
        })
        .filter(|w| !w.is_empty())
        .collect()
}

/// Whether a Jira display name is this CoderHelm person's: the same name
/// (case, spaces, hyphens and accents aside), or, with two words or more,
/// the sign-in email's usual forms of it (`dana.ortiz`, `danaortiz`,
/// `dortiz`, `d-ortiz-lopez`). A one-word name is matched only by name.
pub fn names_match(jira_name: &str, name: &str, email: &str) -> bool {
    let jira = name_words(jira_name);
    if jira.is_empty() {
        return false;
    }
    let mine = name_words(name);
    if !mine.is_empty() && mine.concat() == jira.concat() {
        return true;
    }
    if jira.len() < 2 {
        return false;
    }
    let Some((local, _)) = email.trim().split_once('@') else {
        return false;
    };
    let local = name_words(local).concat();
    if local.len() < 3 {
        return false;
    }
    let first = &jira[0];
    let last = &jira[jira.len() - 1];
    let initial: String = first.chars().take(1).collect();
    let rest = jira[1..].concat();
    [
        jira.concat(),
        format!("{initial}{rest}"),
        format!("{first}{last}"),
        format!("{initial}{last}"),
    ]
    .contains(&local)
}

fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.trim(), b.trim());
    !a.is_empty() && a.eq_ignore_ascii_case(b)
}

/// Whether another CoderHelm user fits this Jira user by either rule.
fn others_fit(u: &SeenJiraUser, others: &[Person<'_>]) -> bool {
    others
        .iter()
        .any(|o| same(o.email, &u.email) || same(o.name, &u.name))
}

/// The automatic match for a person with no link, by the rules in order:
///
/// 1. the Jira user whose email is the person's verified email (case
///    ignored), when exactly one has it;
/// 2. else the Jira user whose display name is the person's, when exactly
///    one Jira user on the site has that name.
///
/// A Jira user already linked to someone, or the person said "Not me" to,
/// is never matched. When another CoderHelm user fits the same Jira user,
/// nobody is linked ([`AutoMatch::Conflict`]). The result is a guess that
/// the person can change; what it opens is the person's own sprint list.
pub fn auto_match<'a>(
    seen: &'a [SeenJiraUser],
    me: Person<'_>,
    declined: &BTreeSet<String>,
    others: &[Person<'_>],
) -> AutoMatch<'a> {
    let open = |u: &&SeenJiraUser| {
        u.linked_method.is_empty() && !u.linked && !declined.contains(&u.account_id)
    };
    let by_email: Vec<&SeenJiraUser> = seen.iter().filter(|u| same(&u.email, me.email)).collect();
    if by_email.len() == 1 {
        let u = by_email[0];
        if open(&u) {
            return if others_fit(u, others) {
                AutoMatch::Conflict(u)
            } else {
                AutoMatch::Matched(u, LinkMethod::Email)
            };
        }
    }
    let by_name: Vec<&SeenJiraUser> = seen.iter().filter(|u| same(&u.name, me.name)).collect();
    if by_name.len() == 1 {
        let u = by_name[0];
        if open(&u) {
            return if others_fit(u, others) {
                AutoMatch::Conflict(u)
            } else {
                AutoMatch::Matched(u, LinkMethod::Name)
            };
        }
    }
    AutoMatch::Nothing
}

/// How many tickets a seen Jira account keeps as where it was seen.
pub const SEEN_ON_KEEP: usize = 5;

/// The tickets to show for a match: valid keys only, sorted, at most
/// [`SEEN_ON_KEEP`].
pub fn seen_on_shown(keys: &[String]) -> Vec<String> {
    let mut out: Vec<String> = keys
        .iter()
        .map(|k| k.trim().to_string())
        .filter(|k| is_ticket_key(k))
        .collect();
    out.sort();
    out.dedup();
    out.truncate(SEEN_ON_KEEP);
    out
}

/// A Jira issue key: a project key (a letter, then letters, digits or `_`)
/// and a number.
pub fn is_ticket_key(k: &str) -> bool {
    let Some((p, n)) = k.split_once('-') else {
        return false;
    };
    p.chars().next().is_some_and(|c| c.is_ascii_uppercase())
        && p.chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
        && !n.is_empty()
        && n.chars().all(|c| c.is_ascii_digit())
}

/// The one Jira user that may be offered as "Is this you?": seen with this
/// exact email, linked to nobody, and not already answered "No". Only a
/// suggestion: yes links the person's own account.
pub fn identity_suggestion<'a>(
    seen: &'a [SeenJiraUser],
    email: &str,
    declined: &BTreeSet<String>,
) -> Option<&'a SeenJiraUser> {
    let email = email.trim();
    if email.is_empty() {
        return None;
    }
    let mut hits = seen.iter().filter(|u| {
        !u.linked && u.email.eq_ignore_ascii_case(email) && !declined.contains(&u.account_id)
    });
    let first = hits.next()?;
    // Two accounts with one email: no guess at all.
    hits.next().is_none().then_some(first)
}

// ── Ranked guesses ──────────────────────────────────────────────────────────

/// Everything known about the person that can point at a Jira account.
#[derive(Debug, Clone, Copy, Default)]
pub struct Signals<'a> {
    /// The email they sign in with.
    pub email: &'a str,
    /// The name on their CoderHelm profile or their sign-in provider.
    pub name: &'a str,
    pub github_login: &'a str,
    /// The public name on their GitHub profile, when known.
    pub github_name: &'a str,
}

/// A Jira account the person may be, with a score and the reason in words.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Candidate {
    pub account_id: String,
    pub name: String,
    pub score: u32,
    pub reason: String,
}

/// A score at or above this makes the account the one-click "Are you ...?"
/// card. Below it, an account is only listed.
pub const CONFIDENT: u32 = 60;

/// Lowercase letters only: dots, dashes, spaces, digits and accents of
/// punctuation are dropped, so `doe-smith`, `Doe Smith` and `doe.smith2` agree.
pub fn squash(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_alphabetic())
        .flat_map(char::to_lowercase)
        .collect()
}

/// The first name and the surname of a display name, squashed. One word gives
/// no surname.
fn first_and_surname(name: &str) -> (String, String) {
    let words: Vec<&str> = name.split_whitespace().collect();
    match words.as_slice() {
        [] => (String::new(), String::new()),
        [only] => (squash(only), String::new()),
        [first, .., last] => (squash(first), squash(last)),
    }
}

/// How well a handle (an email's local part, a GitHub login) fits a display
/// name, and why. Only a handle that spells the whole name (`jordandoesmith`),
/// or a first initial plus the surname (`jdoe-smith`), or the surname with
/// the initial after it, counts as a fit; a first name alone, or a surname
/// alone, is too common to decide anything.
fn handle_fit(handle: &str, display: &str) -> Option<u32> {
    let h = squash(handle);
    let (first, surname) = first_and_surname(display);
    if h.len() < 3 || first.is_empty() || surname.is_empty() {
        return None;
    }
    let initial: String = first.chars().take(1).collect();
    if h == format!("{first}{surname}") || h == format!("{surname}{first}") {
        return Some(90);
    }
    if h == format!("{initial}{surname}") || h == format!("{surname}{initial}") {
        return Some(80);
    }
    // Several words in the handle (`jordan.d.doe-smith`): the first word is
    // the first name or its initial and the rest ends in the surname.
    if h.ends_with(&surname)
        && surname.len() >= 4
        && h.starts_with(&initial)
        && h.len() > surname.len()
    {
        return Some(65);
    }
    None
}

/// The ranked candidates for a person: every signal scored, the best first,
/// at most `limit`. Accounts linked to anyone (the person's own link aside)
/// and accounts the person said "Not me" to are never offered. `tickets` is
/// how many of the tickets their pull requests, branches and commits name
/// are assigned to each account.
pub fn rank_candidates(
    seen: &[SeenJiraUser],
    me: &Signals<'_>,
    declined: &BTreeSet<String>,
    tickets: &[(String, usize)],
    own_account: Option<&str>,
    limit: usize,
) -> Vec<Candidate> {
    let local = me.email.trim().split('@').next().unwrap_or("");
    let mut out: Vec<Candidate> = Vec::new();
    for u in seen {
        if declined.contains(&u.account_id) {
            continue;
        }
        if (u.linked || !u.linked_method.is_empty()) && own_account != Some(u.account_id.as_str()) {
            continue;
        }
        let mut best: (u32, String) = (0, "Not linked to anyone yet".to_string());
        let mut offer = |score: u32, why: String| {
            if score > best.0 {
                best = (score, why);
            }
        };
        if same(&u.email, me.email) {
            offer(100, "your sign-in email is this account's email".into());
        }
        if let Some(s) = handle_fit(local, &u.name) {
            offer(s, format!("your email {local} looks like {}", u.name));
        }
        if !me.github_name.trim().is_empty()
            && squash(me.github_name) == squash(&u.name)
            && !squash(&u.name).is_empty()
        {
            offer(85, format!("your GitHub name is {}", u.name));
        }
        if !me.name.trim().is_empty()
            && squash(me.name) == squash(&u.name)
            && !squash(&u.name).is_empty()
        {
            offer(88, format!("your sign-in name is {}", u.name));
        }
        if let Some(s) = handle_fit(me.github_login, &u.name) {
            offer(
                s.min(75),
                format!(
                    "your GitHub login {} looks like {}",
                    me.github_login, u.name
                ),
            );
        }
        if let Some((_, n)) = tickets.iter().find(|(a, n)| a == &u.account_id && *n > 0) {
            let s = (55 + 8 * (*n as u32)).min(85);
            offer(
                s,
                format!(
                    "{n} ticket{} your pull requests point at {} assigned to {}",
                    if *n == 1 { "" } else { "s" },
                    if *n == 1 { "is" } else { "are" },
                    u.name
                ),
            );
        }
        if best.0 == 0 && own_account == Some(u.account_id.as_str()) {
            best = (0, "Your current link".to_string());
        }
        out.push(Candidate {
            account_id: u.account_id.clone(),
            name: u.name.clone(),
            score: best.0,
            reason: best.1,
        });
    }
    out.sort_by(|a, b| {
        b.score
            .cmp(&a.score)
            .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
            .then_with(|| a.account_id.cmp(&b.account_id))
    });
    out.truncate(limit);
    out
}

/// A reason as a sentence: first letter capital.
pub fn sentence(reason: &str) -> String {
    let mut c = reason.chars();
    match c.next() {
        Some(f) => f.to_uppercase().chain(c).collect(),
        None => String::new(),
    }
}

/// The one account to offer as "Are you ...?": the best candidate when it
/// is confident and nobody else comes close (a first name two people share
/// never wins).
pub fn confident(c: &[Candidate]) -> Option<&Candidate> {
    let top = c.first()?;
    if top.score < CONFIDENT {
        return None;
    }
    match c.get(1) {
        Some(next) if next.score + 10 > top.score && next.score >= CONFIDENT => None,
        _ => Some(top),
    }
}

// ── Nudges ──────────────────────────────────────────────────────────────────

/// One nudge per pull request per team at a time: `pk` = team, this + the
/// pull request, with a `ttl` a day out ([`NUDGE_SECS`]).
pub const NUDGE_PREFIX: &str = "FORYOU#NUDGE#";
/// How long a nudge holds the pull request: at most one a day.
pub const NUDGE_SECS: u64 = 86_400;

pub fn nudge_sk(repo: &str, number: u64) -> String {
    format!("{NUDGE_PREFIX}{}#{number}", repo.to_ascii_lowercase())
}

/// A nudge sent, as the page shows it and Undo needs it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Nudged {
    /// The CoderHelm user who asked for it (only they can undo it).
    pub by_user: String,
    /// Their GitHub login, named in the comment.
    pub by_login: String,
    /// Who was reminded.
    pub to: String,
    /// When (unix seconds).
    pub at: i64,
    /// The comment on the pull request.
    pub comment_id: u64,
    pub comment_url: String,
}

/// The reminder's words: polite, names who asked, says what is waiting,
/// and how to stop it.
pub fn nudge_text(to: &str, by: &str, waiting_for: &str) -> String {
    let what = waiting_for.trim().trim_end_matches('.');
    let what = if what.is_empty() {
        "it's waiting on you".to_string()
    } else {
        let mut c = what.chars();
        match c.next() {
            Some(f) => format!("{}{}", f.to_lowercase(), c.as_str()),
            None => String::new(),
        }
    };
    format!(
        "Hi @{to}, a friendly reminder from @{by}: this pull request is waiting on you ({what}). \
         No rush if it's already on your list, and thank you!\n\n\
         <sub>Sent by CoderHelm when @{by} pressed Nudge. One reminder a day at most; @{by} can undo it.</sub>"
    )
}

/// Whether a nudge can go: the pull request is the person's own, waiting on
/// one other person (not a team, CoderHelm or a check).
pub fn nudge_target(turn: &str, next_from: &[String], me: &str) -> Option<String> {
    if turn != "person" {
        return None;
    }
    next_from
        .iter()
        .find_map(|f| f.strip_prefix("person:"))
        .filter(|p| !p.is_empty() && !p.eq_ignore_ascii_case(me))
        .map(str::to_string)
}

// ── The person's own settings ───────────────────────────────────────────────

/// The page's sections, in their default order.
pub const SECTIONS: &[&str] = &["needs", "sprint", "working", "waiting", "later"];
/// The right side's cards.
pub const RAIL: &[&str] = &["stats", "accounts"];
/// Where CoderHelm opens. Empty is the default: a phone opens on For you,
/// a wider screen on Runs.
pub const LANDINGS: &[&str] = &["foryou", "runs", "prs"];

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Layout {
    pub order: Vec<String>,
    pub rail: Vec<String>,
    pub hidden: Vec<String>,
    pub landing: String,
}

impl Layout {
    /// The layout as saved, made whole: every section once, in the saved
    /// order then the rest; only known names; the landing a known page.
    pub fn normalized(&self) -> Layout {
        fn order(saved: &[String], all: &[&str]) -> Vec<String> {
            let mut out: Vec<String> = Vec::new();
            for s in saved {
                if all.contains(&s.as_str()) && !out.contains(s) {
                    out.push(s.clone());
                }
            }
            for s in all {
                if !out.iter().any(|o| o == s) {
                    out.push(s.to_string());
                }
            }
            out
        }
        let known = |s: &String| SECTIONS.contains(&s.as_str()) || RAIL.contains(&s.as_str());
        let mut hidden: Vec<String> = self.hidden.iter().filter(|s| known(s)).cloned().collect();
        hidden.sort();
        hidden.dedup();
        Layout {
            order: order(&self.order, SECTIONS),
            rail: order(&self.rail, RAIL),
            hidden,
            landing: if LANDINGS.contains(&self.landing.as_str()) {
                self.landing.clone()
            } else {
                String::new()
            },
        }
    }

    /// Only names the page knows: an unknown one is refused, never kept.
    pub fn validate(&self) -> Result<(), String> {
        for s in self.order.iter().chain(&self.rail).chain(&self.hidden) {
            if !SECTIONS.contains(&s.as_str()) && !RAIL.contains(&s.as_str()) {
                return Err(format!("unknown section {s:?}"));
            }
        }
        if !self.landing.is_empty() && !LANDINGS.contains(&self.landing.as_str()) {
            return Err(format!("unknown landing page {:?}", self.landing));
        }
        if self.order.len() > 20 || self.rail.len() > 20 || self.hidden.len() > 20 {
            return Err("too many sections".into());
        }
        Ok(())
    }
}

/// What the person did to one item or suggestion.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Mark {
    /// Hidden until then (seconds), and listed under Later.
    pub snoozed_until: i64,
    /// Marked done while it waited since this time; it shows again when it
    /// waits since a later time (it came back).
    pub done_since: String,
    /// A suggestion dismissed with this basis: it shows again only when its
    /// basis changes.
    pub dismissed_basis: String,
    pub reason: String,
    pub at: i64,
}

impl Mark {
    pub fn is_empty(&self) -> bool {
        *self == Mark::default()
    }
}

/// A suggestion as first shown, for its lifecycle.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Shown {
    pub basis: String,
    pub first_at: i64,
    pub text: String,
    /// Why its basis changed, kept from the read that saw it go.
    pub withdrawn: String,
}

/// One person's For you settings, on `FORYOU#USER#<user id>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Prefs {
    pub layout: Layout,
    pub marks: BTreeMap<String, Mark>,
    /// The mark before the last change, per key, for Undo.
    pub undo: BTreeMap<String, Mark>,
    pub shown: BTreeMap<String, Shown>,
    /// Kinds of ticket or suggestion the person asked not to see.
    pub muted_kinds: BTreeSet<String>,
    /// Targets (tickets, pull requests) never suggested again ("Not me").
    pub not_me: BTreeSet<String>,
    /// Jira accounts answered "No" to "Is this you?".
    pub identity_no: BTreeSet<String>,
}

/// Most marks kept: the oldest go first.
pub const MAX_MARKS: usize = 400;

impl Prefs {
    /// Keeps the document small: expired snoozes go, then the oldest marks.
    pub fn tidy(&mut self, now: i64) {
        self.marks.retain(|_, m| {
            !(m.snoozed_until > 0
                && m.snoozed_until <= now
                && m.done_since.is_empty()
                && m.dismissed_basis.is_empty())
        });
        if self.marks.len() > MAX_MARKS {
            let mut by_age: Vec<(i64, String)> =
                self.marks.iter().map(|(k, m)| (m.at, k.clone())).collect();
            by_age.sort();
            for (_, k) in by_age.into_iter().take(self.marks.len() - MAX_MARKS) {
                self.marks.remove(&k);
            }
        }
        self.undo
            .retain(|k, _| self.marks.contains_key(k) || k.len() < 300);
        if self.undo.len() > 50 {
            let keys: Vec<String> = self
                .undo
                .keys()
                .take(self.undo.len() - 50)
                .cloned()
                .collect();
            for k in keys {
                self.undo.remove(&k);
            }
        }
        if self.shown.len() > MAX_MARKS {
            let mut by_age: Vec<(i64, String)> = self
                .shown
                .iter()
                .map(|(k, s)| (s.first_at, k.clone()))
                .collect();
            by_age.sort();
            for (_, k) in by_age.into_iter().take(self.shown.len() - MAX_MARKS) {
                self.shown.remove(&k);
            }
        }
    }

    /// Sets a key's mark and keeps the one before for Undo.
    pub fn set_mark(&mut self, key: &str, mark: Mark) {
        let before = self.marks.get(key).cloned().unwrap_or_default();
        self.undo.insert(key.to_string(), before);
        if mark.is_empty() {
            self.marks.remove(key);
        } else {
            self.marks.insert(key.to_string(), mark);
        }
    }

    /// Puts back the mark before the last change. `false` when there is
    /// nothing to undo.
    pub fn undo(&mut self, key: &str) -> bool {
        let Some(before) = self.undo.remove(key) else {
            return false;
        };
        if before.is_empty() {
            self.marks.remove(key);
        } else {
            self.marks.insert(key.to_string(), before);
        }
        true
    }
}

/// Where an item stands for the person now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Standing {
    Open,
    /// Snoozed: listed under Later until then.
    Snoozed(i64),
    /// Marked done and nothing new since.
    Done,
}

/// An item waiting since `since`, with the person's mark.
pub fn standing(mark: Option<&Mark>, since: &str, now: i64) -> Standing {
    let Some(m) = mark else {
        return Standing::Open;
    };
    if !m.done_since.is_empty() && m.done_since == since {
        return Standing::Done;
    }
    if m.snoozed_until > now {
        return Standing::Snoozed(m.snoozed_until);
    }
    Standing::Open
}

// ── Fit bands ───────────────────────────────────────────────────────────────

/// What the fit checklist reads of one ticket.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TicketFacts {
    pub key: String,
    pub title: String,
    pub description: String,
    pub issue_type: String,
    pub labels: Vec<String>,
    pub components: Vec<String>,
    pub priority: String,
    pub points: Option<f64>,
    /// The repositories it would change, best guess first.
    pub repos: Vec<String>,
    /// How the repositories are known: `label`, `ticket`, `history` or
    /// empty.
    pub repo_source: String,
    /// Whether the (single) repository has tests CoderHelm can run, when
    /// known ([`tests_signal`]).
    pub tests: Option<bool>,
    /// What was found, in words, for the "why" line.
    pub tests_why: String,
}

// ── Tests, read from the repository ─────────────────────────────────────────

/// What a repository holds for tests, read from its default branch: the
/// test step its CI runs and its test files.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RepoTests {
    /// The first test command CI runs (`test_env`), if any.
    pub command: Option<String>,
    /// The workflow and job it is in.
    pub ci: String,
    /// The test files (`setup::facts::is_test_path`), at most [`TEST_PATHS_KEPT`].
    pub test_paths: Vec<String>,
}

pub const TEST_PATHS_KEPT: usize = 5_000;

/// Reads a repository's tests from its workflow files (`(path, text)`) and
/// its file tree.
pub fn repo_tests(workflows: &[(String, String)], tree: &[String]) -> RepoTests {
    let env = crate::test_env::from_workflows(workflows, tree);
    RepoTests {
        command: env
            .as_ref()
            .and_then(|e| e.test.first().cloned())
            .filter(|c| !c.trim().is_empty()),
        ci: env.map(|e| e.source).unwrap_or_default(),
        test_paths: tree
            .iter()
            .filter(|p| crate::setup::facts::is_test_path(p))
            .take(TEST_PATHS_KEPT)
            .cloned()
            .collect(),
    }
}

/// The test files beside the files a ticket names: in the same folder, a
/// `__tests__` or `tests` folder next to it, or named after it.
pub fn tests_near(rt: &RepoTests, named: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for f in named {
        let f = f.trim_start_matches("./");
        let (dir, file) = f.rsplit_once('/').unwrap_or(("", f));
        let stem = file.split('.').next().unwrap_or(file).to_ascii_lowercase();
        for t in &rt.test_paths {
            let (tdir, tfile) = t.rsplit_once('/').unwrap_or(("", t.as_str()));
            let beside = tdir == dir
                || tdir == format!("{dir}/__tests__").trim_start_matches('/')
                || tdir == format!("{dir}/tests").trim_start_matches('/');
            let named_after =
                !stem.is_empty() && tfile.to_ascii_lowercase().starts_with(&format!("{stem}."));
            if (beside || named_after) && !out.contains(t) {
                out.push(t.clone());
            }
        }
    }
    out.sort();
    out.truncate(5);
    out
}

/// Whether a repository has tests CoderHelm can run, and why, from what was
/// read. `None` when the repository wasn't read.
pub fn tests_signal(
    repo: &str,
    rt: Option<&RepoTests>,
    named: &[String],
) -> (Option<bool>, String) {
    let Some(rt) = rt else {
        return (None, String::new());
    };
    let near = tests_near(rt, named);
    let near_words = match near.as_slice() {
        [] => String::new(),
        [one] => format!(", with {one} beside the files the ticket names"),
        [first, rest @ ..] => format!(
            ", with {first} and {} more beside the files the ticket names",
            rest.len()
        ),
    };
    match &rt.command {
        Some(c) => (
            Some(true),
            format!("Tests run in {repo}'s CI (`{c}`){near_words}"),
        ),
        None if !rt.test_paths.is_empty() => (
            Some(true),
            format!(
                "{repo} has {} test file{}{near_words}; CI runs none of them",
                rt.test_paths.len(),
                if rt.test_paths.len() == 1 { "" } else { "s" }
            ),
        ),
        None => (Some(false), String::new()),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Band {
    Good,
    Maybe,
    Not,
}

impl Band {
    pub fn label(self) -> &'static str {
        match self {
            Band::Good => "Good fit",
            Band::Maybe => "Maybe (plan first)",
            Band::Not => "Not suggested",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Fit {
    pub band: Band,
    pub label: &'static str,
    /// What kind of ticket it is, for "Don't suggest <kind>".
    pub kind: String,
    /// What it has.
    pub why: Vec<String>,
    /// What it lacks, each with what would change it.
    pub missing: Vec<String>,
    /// Why it is never suggested, when it is on the exclude list.
    pub excluded: Option<String>,
}

/// The exclude list: work CoderHelm is never suggested for, by its words.
const EXCLUDE: &[(&str, &[&str])] = &[
    (
        "security",
        &[
            "security",
            "vulnerab",
            "cve-",
            "xss",
            "csrf",
            "injection",
            "secret",
            "credential",
            "signing key",
            "encryption",
            "encrypt",
            "certificate",
        ],
    ),
    (
        "auth",
        &[
            "auth",
            "login",
            "log in",
            "sign-in",
            "sign in",
            "signin",
            "password",
            "oauth",
            "sso",
            "saml",
            "2fa",
            "mfa",
            "two-factor",
            "permission",
            "rbac",
            "access control",
        ],
    ),
    (
        "personal data",
        &[
            "pii",
            "personal data",
            "gdpr",
            "ccpa",
            "hipaa",
            "social security",
            "date of birth",
            "home address",
            "redact",
        ],
    ),
    (
        "an incident",
        &[
            "incident",
            "outage",
            "sev1",
            "sev-1",
            "sev 1",
            "sev0",
            "sev-0",
            "postmortem",
            "post-mortem",
            "hotfix",
            "on-call",
            "pager",
        ],
    ),
    (
        "production-critical",
        &[
            "production",
            "prod outage",
            "live traffic",
            "production-critical",
            "data loss",
        ],
    ),
];

fn has_word(hay: &str, needle: &str) -> bool {
    // Whole words, so "author" is not "auth" and "secretary" not "secret".
    let hay = hay.to_ascii_lowercase();
    let mut from = 0;
    while let Some(i) = hay[from..].find(needle) {
        let at = from + i;
        let before = hay[..at].chars().last();
        let after = hay[at + needle.len()..].chars().next();
        let edge = |c: Option<char>| c.is_none_or(|c| !c.is_ascii_alphanumeric());
        // A stem ("vulnerab", "encrypt") may run on into its word.
        let stem = needle.ends_with("ab") || needle == "encrypt" || needle.ends_with('-');
        if edge(before) && (stem || edge(after) || after == Some('s')) {
            return true;
        }
        from = at + needle.len();
    }
    false
}

/// Why the ticket is never suggested, from its title, type, labels,
/// components and priority (the description is not read for this: a
/// ticket may mention a word in passing).
pub fn excluded(t: &TicketFacts) -> Option<String> {
    let text = format!(
        "{} {} {} {}",
        t.title,
        t.issue_type,
        t.labels.join(" "),
        t.components.join(" ")
    );
    for (what, words) in EXCLUDE {
        if words.iter().any(|w| has_word(&text, w)) {
            return Some((*what).to_string());
        }
    }
    if matches!(
        t.priority.trim().to_ascii_lowercase().as_str(),
        "highest" | "blocker" | "critical"
    ) {
        return Some("production-critical".into());
    }
    if t.repos.len() >= 3 {
        return Some(format!(
            "it spans {} repositories with no one named",
            t.repos.len()
        ));
    }
    None
}

/// Why a person should do the ticket, in a few words, or `None` when
/// CoderHelm could take it. It is [`fit`]'s own verdict, so For you and
/// Navigator never judge one ticket two ways.
pub fn for_a_person(t: &TicketFacts) -> Option<String> {
    if fit(t).band != Band::Not {
        return None;
    }
    Some(match (excluded(t), t.points) {
        (Some(ex), _) if ex.starts_with("it spans") => format!("{}.", capitalize(&ex)),
        (Some(ex), _) => format!("{} work is a judgment call.", capitalize(&ex)),
        (None, Some(p)) if p >= 8.0 => format!("{} is large. Split it first.", points_words(p)),
        _ => "It names no repository and has no acceptance criteria.".into(),
    })
}

/// Acceptance criteria written in the description: a heading, an `AC:`
/// line, Given/When/Then, or a checklist.
pub fn has_acceptance(desc: &str) -> bool {
    let d = desc.to_ascii_lowercase();
    d.contains("acceptance criteria")
        || d.contains("definition of done")
        || d.lines().any(|l| {
            let l = l.trim();
            l.starts_with("ac:") || l.starts_with("- [ ]") || l.starts_with("[ ]")
        })
        || (d.contains("given ") && d.contains("when ") && d.contains("then "))
}

/// Products whose names look like files.
const NAMED_LIKE_FILES: [&str; 9] = [
    "next.js",
    "node.js",
    "react.js",
    "vue.js",
    "nuxt.js",
    "express.js",
    "three.js",
    "chart.js",
    "d3.js",
];

/// Paths and code names the description names (`web/src/a.tsx`,
/// `` `SavedCartsList` ``), each once, at most five.
pub fn named_files(desc: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut push = |s: &str| {
        let s = s.trim_matches(|c: char| "`'\"(),.:;".contains(c));
        if !s.is_empty() && s.len() <= 120 && !out.iter().any(|o| o == s) && out.len() < 5 {
            out.push(s.to_string());
        }
    };
    for w in desc.split_whitespace() {
        let w = w
            .trim_matches(|c: char| "`'\"(),;:".contains(c))
            // The end of a sentence is not part of a path.
            .trim_end_matches('.');
        let looks_path = w.contains('/')
            && w.chars().any(|c| c.is_ascii_alphanumeric())
            && !w.starts_with("http")
            && w.rsplit('/')
                .next()
                .is_some_and(|f| f.contains('.') || f.is_empty() || w.ends_with('/'))
            && w.chars()
                .all(|c| c.is_ascii_alphanumeric() || "/._-[]".contains(c));
        let looks_file = !w.contains('/')
            && w.contains('.')
            && !NAMED_LIKE_FILES.contains(&w.to_ascii_lowercase().as_str())
            && [
                ".ts", ".tsx", ".js", ".jsx", ".rs", ".py", ".go", ".rb", ".java", ".kt", ".css",
                ".html", ".sql", ".md", ".json", ".yml", ".yaml",
            ]
            .iter()
            .any(|e| w.ends_with(e));
        if looks_path || looks_file {
            push(w);
        }
    }
    // Code names in backticks.
    for (i, part) in desc.split('`').enumerate() {
        if i % 2 == 1
            && !part.contains(' ')
            && part.chars().any(|c| c.is_ascii_uppercase())
            && part
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "._/-".contains(c))
        {
            push(part);
        }
    }
    out
}

/// What kind of work the ticket is, for "Don't suggest <kind>".
pub fn kind_of(t: &TicketFacts) -> String {
    let title = t.title.to_ascii_lowercase();
    let labels = t.labels.join(" ").to_ascii_lowercase();
    let both = format!("{title} {labels}");
    let any = |ws: &[&str]| ws.iter().any(|w| has_word(&both, w));
    if any(&[
        "copy",
        "typo",
        "wording",
        "text",
        "link",
        "label",
        "translation",
    ]) {
        return "copy fixes".into();
    }
    if any(&["docs", "documentation", "readme", "changelog"]) {
        return "docs changes".into();
    }
    if any(&["test", "tests", "coverage", "flaky"]) {
        return "test work".into();
    }
    if any(&["dependency", "dependencies", "upgrade", "bump"]) {
        return "dependency updates".into();
    }
    if any(&[
        "empty state",
        "button",
        "page",
        "screen",
        "ui",
        "layout",
        "style",
        "css",
        "modal",
    ]) {
        return "UI changes".into();
    }
    if any(&["retry", "backoff", "webhook", "queue", "job", "worker"]) {
        return "background jobs".into();
    }
    match t.issue_type.trim().to_ascii_lowercase().as_str() {
        "bug" => "bug fixes".into(),
        "" => "tickets like this".into(),
        other if other.ends_with('s') => other.into(),
        other => match other.strip_suffix('y') {
            Some(stem) => format!("{stem}ies"),
            None => format!("{other}s"),
        },
    }
}

fn capitalize(s: &str) -> String {
    let mut c = s.chars();
    c.next()
        .map(|f| f.to_ascii_uppercase().to_string() + c.as_str())
        .unwrap_or_default()
}

fn points_words(p: f64) -> String {
    if p.fract() == 0.0 {
        format!("{} pt", p as i64)
    } else {
        format!("{p} pt")
    }
}

/// The fit band of one ticket, with its reasons and what is missing.
///
/// - **Not suggested**: on the exclude list, 8 points or more, or neither a
///   repository nor acceptance criteria.
/// - **Good fit**: acceptance criteria, one repository known, small (3
///   points or less, or a short description with no estimate), files or an
///   area named, and the repository's tests not known to be missing.
/// - **Maybe (plan first)**: everything else.
pub fn fit(t: &TicketFacts) -> Fit {
    let kind = kind_of(t);
    let mut why: Vec<String> = Vec::new();
    let mut missing: Vec<String> = Vec::new();
    if let Some(ex) = excluded(t) {
        return Fit {
            band: Band::Not,
            label: Band::Not.label(),
            kind,
            why,
            missing: vec![if ex.starts_with("it spans") {
                format!("{}: it is a judgment call", capitalize(&ex))
            } else {
                format!("It is {ex} work, which CoderHelm is never suggested for: it is a judgment call")
            }],
            excluded: Some(ex),
        };
    }
    let ac = has_acceptance(&t.description);
    if ac {
        why.push("Acceptance criteria are written".into());
    } else {
        missing.push("No acceptance criteria. Add two lines and it can become a good fit".into());
    }
    let files = named_files(&t.description);
    let area = !files.is_empty() || !t.components.is_empty();
    if !files.is_empty() {
        why.push(format!("Names the files: {}", files.join(", ")));
    } else if !t.components.is_empty() {
        why.push(format!("Names the area: {}", t.components.join(", ")));
    } else {
        missing.push("No files or area named. Name the page or file it changes".into());
    }
    let (small, large) = match t.points {
        Some(p) if p >= 8.0 => {
            missing.push(format!("{} is large. Split it first", points_words(p)));
            (false, true)
        }
        Some(p) if p > 3.0 => {
            missing.push(format!(
                "{} is mid-sized: a plan first keeps it on track",
                points_words(p)
            ));
            (false, false)
        }
        Some(p) => {
            why.push(format!("Small: {}", points_words(p)));
            (true, false)
        }
        None if t.description.trim().len() <= 1500 => {
            missing.push("No estimate".into());
            (true, false)
        }
        None => {
            missing.push("No estimate, and a long description".into());
            (false, false)
        }
    };
    let repo_one = t.repos.len() == 1;
    match t.repos.len() {
        0 => missing
            .push("No repository known. Add the label coderhelm:<owner/repo> to name it".into()),
        1 => why.push(format!(
            "Repository known: {}{}",
            t.repos[0],
            match t.repo_source.as_str() {
                "label" => " (from its label)",
                "ticket" => " (named in the ticket)",
                "history" => " (where this project's tickets went before)",
                _ => "",
            }
        )),
        n => missing.push(format!(
            "Touches {n} repositories: {}. A plan first settles what goes where",
            t.repos.join(" and ")
        )),
    }
    match (t.tests, repo_one) {
        (Some(true), true) => why.push(if t.tests_why.is_empty() {
            format!("Tests exist in {}", t.repos[0])
        } else {
            t.tests_why.clone()
        }),
        (Some(false), true) => missing.push(format!(
            "{} has no tests CoderHelm can run, so the change can't be proven",
            t.repos[0]
        )),
        _ => {}
    }
    let band = if large || (t.repos.is_empty() && !ac) {
        Band::Not
    } else if ac && repo_one && small && area && t.tests != Some(false) {
        Band::Good
    } else {
        Band::Maybe
    };
    Fit {
        band,
        label: band.label(),
        kind,
        why,
        missing,
        excluded: None,
    }
}

// ── Needs, grouped by whose turn it is ──────────────────────────────────────

/// Where one open pull request goes on the page for this person.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PrGroup {
    /// Your review was asked for.
    Reviews,
    /// Your pull request (or CoderHelm's for you) came back to you.
    Returned,
    /// Yours, and someone else has the turn.
    Waiting,
}

/// The states that ask a reviewer, as `common::pr_needs` names them.
pub const REVIEW_STATES: &[&str] = &[
    "needs_review",
    "re_review",
    "needs_reviewer",
    "needs_code_owner",
];

/// Where a row goes for `login`, from the row's own turn (decided by
/// `pr_needs`, the same function the merge gates use).
pub fn pr_group(row: &crate::pr_view::Row, login: &str) -> Option<PrGroup> {
    if login.is_empty() || row.status.is_none() {
        return None;
    }
    let me = |l: &str| l.trim_start_matches('@').eq_ignore_ascii_case(login);
    let mine = me(&row.author.login) || row.for_person.as_deref().is_some_and(me);
    if row.turn == "you" {
        if !mine && REVIEW_STATES.contains(&row.state.as_str()) {
            return Some(PrGroup::Reviews);
        }
        if mine {
            return Some(PrGroup::Returned);
        }
        // Asked of you on someone else's pull request (a decision, a thread).
        return Some(PrGroup::Reviews);
    }
    if mine && row.turn != "done" {
        return Some(PrGroup::Waiting);
    }
    None
}

// ── Private stats ───────────────────────────────────────────────────────────

/// How long the stats look back.
pub const TURNAROUND_DAYS: i64 = 28;

/// The time from each review request of `login` to their first review
/// after it, within the last [`TURNAROUND_DAYS`] days: the median and how
/// many reviews it is over. Requests taken back before a review don't
/// count. `None` when there is none.
pub fn review_turnaround(
    logs: &[(
        Vec<crate::pr_record::RequestEvent>,
        Vec<crate::pr_record::ReviewEvent>,
    )],
    login: &str,
    now: i64,
) -> Option<(i64, usize)> {
    let since = now - TURNAROUND_DAYS * 86_400;
    let me = |w: &str| w.trim_start_matches('@').eq_ignore_ascii_case(login);
    let mut waits: Vec<i64> = Vec::new();
    for (requests, reviews) in logs {
        for r in requests.iter().filter(|r| me(&r.who) && r.at >= since) {
            let first = reviews
                .iter()
                .filter(|v| me(&v.who) && v.at >= r.at)
                .map(|v| v.at)
                .min();
            if let Some(at) = first {
                if r.removed_at == 0 || r.removed_at >= at {
                    waits.push(at - r.at);
                }
            }
        }
    }
    let n = waits.len();
    crate::pr_history::percentile(&waits, 50).map(|m| (m, n))
}

/// The same wait for everyone a review was asked of, as one number with
/// nobody named: the team's median beside your own. `None` under
/// [`TEAM_REVIEWS_MIN`] reviews, which say nothing about a team.
pub fn team_review_time(
    logs: &[(
        Vec<crate::pr_record::RequestEvent>,
        Vec<crate::pr_record::ReviewEvent>,
    )],
    now: i64,
) -> Option<(i64, usize)> {
    let since = now - TURNAROUND_DAYS * 86_400;
    let name = |w: &str| w.trim_start_matches('@').to_ascii_lowercase();
    let mut waits: Vec<i64> = Vec::new();
    for (requests, reviews) in logs {
        for r in requests.iter().filter(|r| r.at >= since) {
            let first = reviews
                .iter()
                .filter(|v| v.human && name(&v.who) == name(&r.who) && v.at >= r.at)
                .map(|v| v.at)
                .min();
            if let Some(at) = first {
                if r.removed_at == 0 || r.removed_at >= at {
                    waits.push(at - r.at);
                }
            }
        }
    }
    let n = waits.len();
    (n >= TEAM_REVIEWS_MIN)
        .then(|| crate::pr_history::percentile(&waits, 50).map(|m| (m, n)))
        .flatten()
}

/// The fewest reviews the team's own time is said from.
pub const TEAM_REVIEWS_MIN: usize = 5;

/// How long a change of this many lines takes to read, about.
pub fn review_minutes(lines: u32) -> u32 {
    (lines / 10).clamp(5, 60)
}

/// [`review_minutes`] in words. The estimate stops at an hour, so a longer
/// change is "over an hour", never "60 min" whatever its size.
pub fn review_effort(lines: u32) -> String {
    let time = match review_minutes(lines) {
        m if m < 60 => format!("about {m} min"),
        _ if lines > 600 => "over an hour".into(),
        _ => "about an hour".into(),
    };
    format!(
        "{lines} {}, {time}",
        if lines == 1 { "line" } else { "lines" }
    )
}

// ── Suggestions ─────────────────────────────────────────────────────────────

/// Why a person may dismiss a suggestion, and the fixed change each makes.
pub const DISMISS_REASONS: &[(&str, &str)] = &[
    (
        "already_handled",
        "Hidden. It comes back only if the ticket or pull request changes.",
    ),
    ("not_now", "Snoozed until tomorrow at 9:00."),
    ("not_me", "Never suggested to you again for this one."),
    (
        "dont_suggest_kind",
        "No more suggestions of this kind. Turn them back on in Customize.",
    ),
];

/// A suggestion's dismiss reason, with its effect in words.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DismissReason {
    pub code: String,
    pub label: String,
    pub effect: String,
}

/// The reasons for one suggestion, worded for it.
pub fn dismiss_reasons(kind_words: &str) -> Vec<DismissReason> {
    DISMISS_REASONS
        .iter()
        .map(|(code, effect)| DismissReason {
            code: (*code).into(),
            label: match *code {
                "already_handled" => "Already handled".into(),
                "not_now" => "Not now".into(),
                "not_me" => "Not me".into(),
                _ => format!("Don't suggest {kind_words}"),
            },
            effect: if *code == "dont_suggest_kind" {
                format!("No more suggestions for {kind_words}. Turn them back on in Customize.")
            } else {
                (*effect).into()
            },
        })
        .collect()
}

/// Evidence behind a suggestion, each line checkable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Evidence {
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub href: Option<String>,
}

/// One suggestion, as the page shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Suggestion {
    /// `give:BOOK-118`, `review:acme/web#482`, `reply:BOOK-115`.
    pub key: String,
    /// `give`, `plan`, `review` or `reply`.
    pub kind: String,
    /// The row it sits under (`ticket:BOOK-118`, `pr:acme/web#482`), or
    /// none: listed in the summary only.
    pub target: Option<String>,
    /// The action, named for its result: "Give BOOK-118 to CoderHelm".
    pub text: String,
    /// The button.
    pub action: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub href: Option<String>,
    /// One signal, shown on the line.
    pub reason: String,
    /// Every signal, for Why?.
    pub evidence: Vec<Evidence>,
    /// What accepting does.
    pub effect: String,
    /// What it costs the person.
    pub effort: String,
    /// A real deadline only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deadline: Option<String>,
    /// When its facts were read (RFC 3339).
    pub as_of: String,
    /// What it is about, for "Don't suggest <kind>".
    pub kind_words: String,
    pub dismiss_reasons: Vec<DismissReason>,
    /// Back after a dismissal because its basis changed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub back_because: Option<String>,
    /// What it rests on: a change to any of it withdraws it. Not sent.
    #[serde(skip)]
    pub basis: String,
    /// The basis in words, for the withdrawal's reason. Not sent.
    #[serde(skip)]
    pub basis_words: String,
}

/// A suggestion taken back since the person last saw it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Withdrawn {
    pub key: String,
    pub text: String,
    pub withdrawn_reason: String,
}

/// How long a suggestion stays when nothing changes: it was offered, and
/// re-showing it on every visit is nagging.
pub const SUGGESTION_DAYS: i64 = 7;
/// Most suggestions in the summary line.
pub const MAX_SUMMARY: usize = 3;

/// The suggestions to show now, and those withdrawn since the last read.
///
/// - A suggestion appears when its item is new or its basis changed
///   (`shown` keeps the basis it was first shown with); unchanged, it stays
///   [`SUGGESTION_DAYS`] days and then rests until something changes.
/// - Withdrawn when its basis changes or it no longer applies, with the
///   reason, once.
/// - Dismissed: gone until its basis changes ("back because"); "Not me"
///   never returns; a muted kind never shows; a snooze hides it until then.
pub fn reconcile(
    computed: Vec<Suggestion>,
    prefs: &mut Prefs,
    gone: &BTreeMap<String, String>,
    now: i64,
) -> (Vec<Suggestion>, Vec<Withdrawn>) {
    let mut out = Vec::new();
    let mut withdrawn = Vec::new();
    let live: BTreeSet<String> = computed.iter().map(|s| s.key.clone()).collect();
    for mut s in computed {
        if prefs.muted_kinds.contains(&s.kind_words) || prefs.muted_kinds.contains(&s.kind) {
            continue;
        }
        if s.target.as_ref().is_some_and(|t| prefs.not_me.contains(t)) {
            continue;
        }
        let mark = prefs.marks.get(&s.key).cloned().unwrap_or_default();
        if !mark.dismissed_basis.is_empty() {
            if mark.dismissed_basis == s.basis {
                continue;
            }
            s.back_because = Some(format!("Back because it changed: {}", s.basis_words));
            prefs.marks.remove(&s.key);
        }
        if mark.snoozed_until > now {
            continue;
        }
        match prefs.shown.get(&s.key).cloned() {
            Some(old) if old.basis == s.basis => {
                if now - old.first_at > SUGGESTION_DAYS * 86_400 {
                    continue;
                }
            }
            Some(old) => {
                withdrawn.push(Withdrawn {
                    key: s.key.clone(),
                    text: old.text.clone(),
                    withdrawn_reason: format!("Its basis changed: {}", s.basis_words),
                });
                prefs.shown.insert(
                    s.key.clone(),
                    Shown {
                        basis: s.basis.clone(),
                        first_at: now,
                        text: s.text.clone(),
                        withdrawn: String::new(),
                    },
                );
            }
            None => {
                prefs.shown.insert(
                    s.key.clone(),
                    Shown {
                        basis: s.basis.clone(),
                        first_at: now,
                        text: s.text.clone(),
                        withdrawn: String::new(),
                    },
                );
            }
        }
        out.push(s);
    }
    // Shown before and no longer computed: withdrawn once, with why.
    let stale: Vec<String> = prefs
        .shown
        .keys()
        .filter(|k| !live.contains(*k))
        .cloned()
        .collect();
    for k in stale {
        let old = prefs.shown.remove(&k).unwrap_or_default();
        let dismissed = prefs
            .marks
            .get(&k)
            .is_some_and(|m| !m.dismissed_basis.is_empty());
        if now - old.first_at <= SUGGESTION_DAYS * 86_400 && !dismissed {
            withdrawn.push(Withdrawn {
                key: k.clone(),
                text: old.text,
                withdrawn_reason: gone
                    .get(&k)
                    .cloned()
                    .unwrap_or_else(|| "It no longer applies".into()),
            });
        }
    }
    (out, withdrawn)
}

/// A dismissal: one click hides it with its basis; a reason then makes its
/// fixed change.
pub fn dismiss(
    prefs: &mut Prefs,
    s_key: &str,
    basis: &str,
    target: Option<&str>,
    kind_words: &str,
    reason: &str,
    now: i64,
) -> Result<String, String> {
    let mut mark = prefs.marks.get(s_key).cloned().unwrap_or_default();
    mark.at = now;
    let effect = match reason {
        "" | "already_handled" => {
            mark.dismissed_basis = basis.to_string();
            mark.reason = reason.to_string();
            if reason.is_empty() {
                "Hidden.".to_string()
            } else {
                DISMISS_REASONS[0].1.to_string()
            }
        }
        "not_now" => {
            mark.dismissed_basis.clear();
            mark.snoozed_until = tomorrow_nine(now);
            mark.reason = reason.into();
            DISMISS_REASONS[1].1.to_string()
        }
        "not_me" => {
            mark.dismissed_basis = basis.to_string();
            mark.reason = reason.into();
            if let Some(t) = target {
                prefs.not_me.insert(t.to_string());
            }
            DISMISS_REASONS[2].1.to_string()
        }
        "dont_suggest_kind" => {
            mark.dismissed_basis = basis.to_string();
            mark.reason = reason.into();
            prefs.muted_kinds.insert(kind_words.to_string());
            format!("No more suggestions for {kind_words}. Turn them back on in Customize.")
        }
        other => return Err(format!("unknown reason {other:?}")),
    };
    prefs.set_mark(s_key, mark);
    Ok(effect)
}

/// The next 9:00 UTC at least eight hours away.
pub fn tomorrow_nine(now: i64) -> i64 {
    let day = now - now.rem_euclid(86_400);
    let nine = day + 9 * 3600;
    if nine - now >= 8 * 3600 {
        nine
    } else {
        nine + 86_400
    }
}

/// A basis: the facts a suggestion rests on, hashed.
pub fn basis_of(parts: &[&str]) -> String {
    let h = Sha256::digest(parts.join("\u{1f}").as_bytes());
    hex::encode(&h[..8])
}

// ── Plan first ──────────────────────────────────────────────────────────────

/// The question a "Draft a plan first" run stops on once its plan is
/// written, and the answer that lets it code.
pub const PLAN_QUESTION: &str =
    "You asked to see the plan first. Shall CoderHelm start coding from this plan?";
pub const PLAN_APPROVE: &str = "Approve the plan and start coding";
pub const PLAN_CHANGE: &str = "Change the plan first (say how)";

/// A ticket given from For you, on `FORYOU#GIVE#<ticket>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Given {
    pub ticket: String,
    /// The dashboard user who gave it: the owner.
    pub owner: String,
    pub owner_name: String,
    /// Their linked Jira account (the requester).
    pub owner_jira: String,
    pub plan_first: bool,
    pub given_at: i64,
    /// The plan was approved (the run codes from here on).
    pub approved_at: i64,
    /// The Jira event that started its run arrived (the owner was credited
    /// once; a later edit by someone else isn't credited to them).
    pub started_at: i64,
    /// What it waited for when it was given, to follow "Waiting for" ("ACME-9
    /// to merge"): the page says it until the run is there to say it.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub waits_for: String,
    /// How CoderHelm would do it, as the person saw it before giving it
    /// (`ticket_approach::markdown`): the run's planner starts from it.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub approach: String,
}

/// How long a give waits for its Jira event to credit the owner.
pub const GIVE_WINDOW_SECS: i64 = 15 * 60;

/// The ticket's give row, if any.
pub async fn read_given(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    ticket: &str,
) -> Option<Given> {
    use aws_sdk_dynamodb::types::AttributeValue;
    let item = dynamo
        .get_item()
        .table_name(table)
        .key("pk", AttributeValue::S(team.into()))
        .key("sk", AttributeValue::S(give_sk(ticket)))
        .consistent_read(true)
        .send()
        .await
        .ok()?
        .item?;
    item.get("doc")
        .and_then(|d| d.as_s().ok())
        .and_then(|d| serde_json::from_str(d).ok())
}

/// Writes a give row.
pub async fn put_given(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    g: &Given,
) -> Result<(), String> {
    use aws_sdk_dynamodb::types::AttributeValue;
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", AttributeValue::S(team.into()))
        .item("sk", AttributeValue::S(give_sk(&g.ticket)))
        .item(
            "doc",
            AttributeValue::S(serde_json::to_string(g).map_err(|e| e.to_string())?),
        )
        .send()
        .await
        .map(|_| ())
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())
}

/// Removes a give row: the ticket is no longer CoderHelm's.
pub async fn delete_given(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    ticket: &str,
) -> Result<(), String> {
    use aws_sdk_dynamodb::types::AttributeValue;
    dynamo
        .delete_item()
        .table_name(table)
        .key("pk", AttributeValue::S(team.into()))
        .key("sk", AttributeValue::S(give_sk(ticket)))
        .send()
        .await
        .map(|_| ())
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())
}

/// Whether a Jira event now is the one a give is waiting for: given in the
/// last [`GIVE_WINDOW_SECS`] and not yet started.
pub fn awaits_event(g: &Given, now: i64) -> bool {
    g.started_at == 0 && g.given_at > 0 && now - g.given_at <= GIVE_WINDOW_SECS
}

/// Said when a plan was approved, but the run that codes it can't find it.
pub const PLAN_GONE: &str = "The plan you approved isn't there any more, so here is a new one.";

/// Said when a person's message changes what an approved plan builds.
pub const PLAN_CHANGED: &str = "Your message changes what gets built, so here is a new plan.";

/// Whether a run stopped on [`PLAN_QUESTION`]: `asked` is what its record
/// says it asked (`run_questions::FIELD_QUESTIONS`).
pub fn waits_for_plan_yes(status: &str, asked: &str) -> bool {
    status == crate::run_wake::WAITING
        && serde_json::from_str::<crate::run_questions::Asked>(asked).is_ok_and(|a| {
            let mut asked = a.questions.iter();
            asked.any(|q| q.question.trim() == PLAN_QUESTION)
        })
}

/// [`waits_for_plan_yes`] of a run whose status is `status`, by its record.
pub async fn run_waits_for_plan_yes(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    (team, run): (&str, &str),
    status: &str,
) -> Result<bool, String> {
    use aws_sdk_dynamodb::types::AttributeValue;
    let read = dynamo
        .get_item()
        .table_name(table)
        .key("team_id", AttributeValue::S(team.into()))
        .key("run_id", AttributeValue::S(run.into()))
        .projection_expression("#q")
        .expression_attribute_names("#q", crate::run_questions::FIELD_QUESTIONS)
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
    let item = read.item.unwrap_or_default();
    let asked = item
        .get(crate::run_questions::FIELD_QUESTIONS)
        .and_then(|v| v.as_s().ok());
    Ok(asked.is_some_and(|a| waits_for_plan_yes(status, a)))
}

/// Whether the answers approve the plan: an answer to [`PLAN_QUESTION`]
/// that starts with "Approve" (the button) or says yes.
pub fn plan_approved(answers: &[crate::run_questions::Answer]) -> bool {
    answers.iter().any(|a| {
        a.question.trim() == PLAN_QUESTION && {
            let t = a.answer.trim().to_ascii_lowercase();
            t.starts_with("approve") || t == "yes" || t.starts_with("yes,") || t.starts_with("yes ")
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn jira(id: &str, name: &str, email: &str, linked: &str) -> SeenJiraUser {
        SeenJiraUser {
            account_id: id.into(),
            name: name.into(),
            email: email.into(),
            linked: !linked.is_empty(),
            seen_on: Vec::new(),
            linked_method: linked.into(),
        }
    }

    fn me(email: &str) -> Signals<'_> {
        Signals {
            email,
            ..Default::default()
        }
    }

    #[test]
    fn an_email_local_part_that_is_initial_plus_surname_ranks_first_with_a_reason() {
        let seen = vec![
            jira("acc-aaa-1111", "Jordan Smith", "", ""),
            jira("acc-bbb-2222", "Jordan Doe-Smith", "", ""),
            jira("acc-ccc-3333", "Pat Jones", "", ""),
        ];
        let got = rank_candidates(
            &seen,
            &me("jdoe-smith@acme.example"),
            &BTreeSet::new(),
            &[],
            None,
            5,
        );
        assert_eq!(got[0].account_id, "acc-bbb-2222");
        assert!(got[0]
            .reason
            .contains("your email jdoe-smith looks like Jordan Doe-Smith"));
        assert!(got[0].score >= CONFIDENT);
        assert_eq!(
            confident(&got).map(|c| c.account_id.as_str()),
            Some("acc-bbb-2222")
        );
        // The others are still listed, unlinked and unscored.
        assert_eq!(got.len(), 3);
    }

    #[test]
    fn a_first_name_alone_never_wins() {
        let seen = vec![
            jira("acc-aaa-1111", "Jordan Smith", "", ""),
            jira("acc-bbb-2222", "Jordan Lee", "", ""),
        ];
        let got = rank_candidates(
            &seen,
            &me("jordan@acme.example"),
            &BTreeSet::new(),
            &[],
            None,
            5,
        );
        assert!(got.iter().all(|c| c.score < CONFIDENT));
        assert!(confident(&got).is_none());
    }

    #[test]
    fn two_people_who_fit_equally_are_not_a_confident_guess() {
        let seen = vec![
            jira("acc-aaa-1111", "Jamie Doe", "", ""),
            jira("acc-bbb-2222", "Jordan Doe", "", ""),
        ];
        let got = rank_candidates(
            &seen,
            &me("jdoe@acme.example"),
            &BTreeSet::new(),
            &[],
            None,
            5,
        );
        assert!(got[0].score >= CONFIDENT);
        assert!(confident(&got).is_none());
    }

    #[test]
    fn an_account_linked_to_someone_else_or_declined_is_never_offered() {
        let seen = vec![
            jira("acc-aaa-1111", "Jordan Doe-Smith", "", "code"),
            jira("acc-bbb-2222", "Jordan Doe-Smith", "", "name"),
            jira("acc-ccc-3333", "Jordan Doe-Smith", "", ""),
            jira("acc-ddd-4444", "Jordan Doe-Smith", "", ""),
        ];
        let declined: BTreeSet<String> = ["acc-ccc-3333".to_string()].into();
        let got = rank_candidates(
            &seen,
            &me("jdoe-smith@acme.example"),
            &declined,
            &[],
            None,
            5,
        );
        let ids: Vec<&str> = got.iter().map(|c| c.account_id.as_str()).collect();
        assert_eq!(ids, vec!["acc-ddd-4444"]);
    }

    #[test]
    fn an_exact_email_beats_every_other_signal_whatever_the_case() {
        let seen = vec![
            jira("acc-aaa-1111", "Jordan Doe-Smith", "", ""),
            jira("acc-bbb-2222", "J. D.", " JDS@Acme.Example ", ""),
        ];
        let got = rank_candidates(
            &seen,
            &me("jds@acme.example"),
            &BTreeSet::new(),
            &[],
            None,
            5,
        );
        assert_eq!(got[0].account_id, "acc-bbb-2222");
        assert_eq!(got[0].score, 100);
    }

    #[test]
    fn tickets_the_persons_pull_requests_name_point_at_the_assignee() {
        let seen = vec![
            jira("acc-aaa-1111", "Sam Roe", "", ""),
            jira("acc-bbb-2222", "Kim Ito", "", ""),
        ];
        let got = rank_candidates(
            &seen,
            &me("x@acme.example"),
            &BTreeSet::new(),
            &[("acc-bbb-2222".into(), 3)],
            None,
            5,
        );
        assert_eq!(got[0].account_id, "acc-bbb-2222");
        assert!(got[0]
            .reason
            .contains("3 tickets your pull requests point at are assigned to Kim Ito"));
    }

    #[test]
    fn the_sign_in_name_and_github_name_match_whole_names() {
        let seen = vec![jira("acc-aaa-1111", "Jordan Doe-Smith", "", "")];
        let s = Signals {
            name: "jordan doe smith",
            ..Default::default()
        };
        let got = rank_candidates(&seen, &s, &BTreeSet::new(), &[], None, 5);
        assert!(got[0].reason.contains("sign-in name"));
        let g = Signals {
            github_name: "Jordan Doe-Smith",
            ..Default::default()
        };
        let got = rank_candidates(&seen, &g, &BTreeSet::new(), &[], None, 5);
        assert!(got[0].reason.contains("GitHub name"));
    }

    #[test]
    fn the_list_is_capped_and_a_persons_own_link_stays_in_it() {
        let seen: Vec<SeenJiraUser> = (0..9)
            .map(|i| jira(&format!("acc-{i:03}-0000"), &format!("Person {i}"), "", ""))
            .chain([jira("acc-own-0000", "Own Person", "", "manual")])
            .collect();
        let got = rank_candidates(
            &seen,
            &me("x@acme.example"),
            &BTreeSet::new(),
            &[],
            Some("acc-own-0000"),
            5,
        );
        assert_eq!(got.len(), 5);
        let all = rank_candidates(
            &seen,
            &me("x@acme.example"),
            &BTreeSet::new(),
            &[],
            Some("acc-own-0000"),
            50,
        );
        assert!(all.iter().any(|c| c.account_id == "acc-own-0000"));
    }

    use crate::pr_record::{RequestEvent, ReviewEvent};

    const SECRET: &[u8] = b"test-secret";
    const NOW: i64 = 1_800_000_000;

    fn t(title: &str, desc: &str) -> TicketFacts {
        TicketFacts {
            key: "BOOK-118".into(),
            title: title.into(),
            description: desc.into(),
            issue_type: "Story".into(),
            points: Some(1.0),
            repos: vec!["acme/web".into()],
            repo_source: "label".into(),
            tests: Some(true),
            ..Default::default()
        }
    }

    const AC: &str = "The refund email links to the help page.\n\nAcceptance criteria\n- [ ] The link opens /help/refunds\n\nChange web/src/emails/refund.tsx";

    #[test]
    fn tests_are_read_from_the_repo_and_found_beside_the_named_files() {
        let tree: Vec<String> = [
            "src/checkout/Note.tsx",
            "src/checkout/Note.test.tsx",
            "src/emails/__tests__/confirmation.test.ts",
            "src/emails/confirmation.html",
            "README.md",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let rt = RepoTests {
            command: Some("npm test".into()),
            ci: "ci.yml test".into(),
            test_paths: tree
                .iter()
                .filter(|p| crate::setup::facts::is_test_path(p))
                .cloned()
                .collect(),
        };
        assert_eq!(
            tests_near(
                &rt,
                &[
                    "src/checkout/Note.tsx".into(),
                    "src/emails/confirmation.html".into()
                ]
            ),
            vec![
                "src/checkout/Note.test.tsx",
                "src/emails/__tests__/confirmation.test.ts"
            ]
        );
        let (has, why) = tests_signal("acme/web", Some(&rt), &["src/checkout/Note.tsx".into()]);
        assert_eq!(has, Some(true));
        assert_eq!(
            why,
            "Tests run in acme/web's CI (`npm test`), with src/checkout/Note.test.tsx beside the files the ticket names"
        );
        let files_only = RepoTests {
            command: None,
            ..rt.clone()
        };
        let (has, why) = tests_signal("acme/web", Some(&files_only), &[]);
        assert_eq!(has, Some(true));
        assert!(why.ends_with("CI runs none of them"), "{why}");
        let (has, _) = tests_signal("acme/web", Some(&RepoTests::default()), &[]);
        assert_eq!(has, Some(false));
        assert_eq!(tests_signal("acme/web", None, &[]).0, None);
    }

    #[test]
    fn a_nudge_names_who_asked_what_waits_and_how_to_undo() {
        let t = nudge_text("mara", "dana-ortiz", "Review requested.");
        assert!(t.starts_with("Hi @mara, a friendly reminder from @dana-ortiz"));
        assert!(t.contains("(review requested)"));
        assert!(t.contains("@dana-ortiz can undo it"));
        assert!(nudge_text("mara", "dana-ortiz", "").contains("(it's waiting on you)"));
        assert_eq!(nudge_sk("Acme/Web", 482), "FORYOU#NUDGE#acme/web#482");
    }

    #[test]
    fn only_one_other_person_can_be_nudged() {
        let from = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(
            nudge_target("person", &from(&["person:mara"]), "dana-ortiz").as_deref(),
            Some("mara")
        );
        assert_eq!(
            nudge_target("person", &from(&["team:acme/web"]), "dana-ortiz"),
            None
        );
        assert_eq!(
            nudge_target("coderhelm", &from(&["person:mara"]), "dana-ortiz"),
            None
        );
        assert_eq!(
            nudge_target("person", &from(&["person:Dana-Ortiz"]), "dana-ortiz"),
            None
        );
    }

    #[test]
    fn where_a_match_was_seen_is_a_few_real_ticket_keys() {
        let keys: Vec<String> = [
            "BOOK-12",
            "BOOK-3",
            "not a key",
            "BOOK-12",
            "B-",
            "-1",
            "BOOK-7",
            "BOOK-8",
            "BOOK-9",
            "BOOK-10",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let shown = seen_on_shown(&keys);
        assert_eq!(shown.len(), SEEN_ON_KEEP);
        assert!(shown.iter().all(|k| is_ticket_key(k)));
        assert!(!is_ticket_key("book-1"));
        assert!(is_ticket_key("WEB2-42"));
    }

    #[test]
    fn a_code_is_signed_for_its_team_and_typed_loosely() {
        let (code, sk) = issue_code(SECRET, "TEAM#a", [1, 2, 3, 4, 5]);
        assert_eq!(code.len(), 19, "{code}");
        assert!(verify_code(SECRET, "TEAM#a", &code));
        assert!(verify_code(
            SECRET,
            "TEAM#a",
            &code.to_lowercase().replace('-', " ")
        ));
        assert_eq!(code_sk("TEAM#a", &code.to_lowercase()), sk);
        // Another team's app can't redeem it, nor a changed character.
        assert!(!verify_code(SECRET, "TEAM#b", &code));
        let mut bad = code.clone().into_bytes();
        bad[0] = if bad[0] == b'A' { b'B' } else { b'A' };
        assert!(!verify_code(
            SECRET,
            "TEAM#a",
            std::str::from_utf8(&bad).unwrap()
        ));
        assert!(!verify_code(b"other", "TEAM#a", &code));
        assert!(!verify_code(SECRET, "TEAM#a", "short"));
    }

    #[test]
    fn account_ids_are_checked_before_they_reach_jql() {
        assert!(valid_account_id(
            "557058:aaaa1111-0000-0000-0000-000000000001"
        ));
        assert!(valid_account_id("5b10ac8d82e05b22cc7d4ef5"));
        assert!(!valid_account_id("x\" OR assignee is not EMPTY"));
        assert!(!valid_account_id("short"));
    }

    fn seen(id: &str, name: &str, email: &str) -> SeenJiraUser {
        SeenJiraUser {
            account_id: id.into(),
            name: name.into(),
            email: email.into(),
            linked: false,
            seen_on: vec![],
            linked_method: String::new(),
        }
    }

    #[test]
    fn a_name_that_is_not_the_whole_name_never_matches() {
        let none = BTreeSet::new();
        let s = vec![
            seen("557058:a1", "Dana Ortiz", ""),
            seen("557058:a2", "Dana Lin", ""),
        ];
        // A first name, a short form, an empty name and the same person's
        // email-style name are not the full name.
        for name in ["Dana", "D. Ortiz", "Ortiz", "dana-ortiz", ""] {
            let me = Person { email: "", name };
            assert_eq!(auto_match(&s, me, &none, &[]), AutoMatch::Nothing, "{name}");
        }
        // The full name matches the one Jira user who holds it, exactly.
        let me = Person {
            email: "",
            name: "dana ortiz",
        };
        assert_eq!(
            auto_match(&s, me, &none, &[]),
            AutoMatch::Matched(&s[0], LinkMethod::Name)
        );
        // Once the empty name is filled with the full one, it matches.
        let nam = vec![seen("712020:x1", "Sam Hart-Lin", "")];
        let me = Person {
            email: "",
            name: "",
        };
        assert_eq!(auto_match(&nam, me, &none, &[]), AutoMatch::Nothing);
        let me = Person {
            email: "",
            name: "Sam Hart-Lin",
        };
        assert_eq!(
            auto_match(&nam, me, &none, &[]),
            AutoMatch::Matched(&nam[0], LinkMethod::Name)
        );
    }

    #[test]
    fn a_person_is_matched_by_email_then_by_a_name_only_one_jira_user_has() {
        let none = BTreeSet::new();
        let me = Person {
            email: "Dana-Ortiz@acme.example",
            name: "Dana Ortiz",
        };
        // Email, case ignored.
        let s = vec![
            seen("557058:a1", "D. Ortiz", "dana-ortiz@acme.example"),
            seen("557058:a2", "Mara Lin", "mara@acme.example"),
        ];
        assert_eq!(
            auto_match(&s, me, &none, &[]),
            AutoMatch::Matched(&s[0], LinkMethod::Email)
        );
        // No email on the Jira user (Atlassian hides it): the name, when it is the only one.
        let s = vec![
            seen("557058:a1", "Dana Ortiz", ""),
            seen("557058:a2", "Mara Lin", ""),
        ];
        assert_eq!(
            auto_match(&s, me, &none, &[]),
            AutoMatch::Matched(&s[0], LinkMethod::Name)
        );
        // Two Jira users with that name: no guess.
        let s = vec![
            seen("557058:a1", "Dana Ortiz", ""),
            seen("557058:a2", "dana ortiz", ""),
        ];
        assert_eq!(auto_match(&s, me, &none, &[]), AutoMatch::Nothing);
        // Two accounts with one email: not by email; the name is still tried.
        let s = vec![
            seen("557058:a1", "Dana Ortiz", "dana-ortiz@acme.example"),
            seen("557058:a2", "Dee", "dana-ortiz@acme.example"),
        ];
        assert_eq!(
            auto_match(&s, me, &none, &[]),
            AutoMatch::Matched(&s[0], LinkMethod::Name)
        );
        // Nothing fits, or the person has no email or name to match.
        let s = vec![seen("557058:a1", "Mara Lin", "mara@acme.example")];
        assert_eq!(auto_match(&s, me, &none, &[]), AutoMatch::Nothing);
        let blank = Person {
            email: "",
            name: "",
        };
        let s = vec![seen("557058:a1", "", "")];
        assert_eq!(auto_match(&s, blank, &none, &[]), AutoMatch::Nothing);
    }

    #[test]
    fn a_jira_account_is_never_matched_twice_or_after_not_me() {
        let me = Person {
            email: "dana-ortiz@acme.example",
            name: "Dana Ortiz",
        };
        let mut s = vec![seen("557058:a1", "Dana Ortiz", "dana-ortiz@acme.example")];
        // "Not me" is remembered.
        let no: BTreeSet<String> = ["557058:a1".to_string()].into();
        assert_eq!(auto_match(&s, me, &no, &[]), AutoMatch::Nothing);
        // Linked to someone, by any method.
        s[0].linked = true;
        s[0].linked_method = "name".into();
        assert_eq!(
            auto_match(&s, me, &BTreeSet::new(), &[]),
            AutoMatch::Nothing
        );
        // Another CoderHelm user fits it too: nobody is linked, both are asked.
        s[0].linked = false;
        s[0].linked_method.clear();
        let other_by_name = Person {
            email: "d.ortiz@other.example",
            name: "Dana Ortiz",
        };
        assert_eq!(
            auto_match(&s, me, &BTreeSet::new(), &[other_by_name]),
            AutoMatch::Conflict(&s[0])
        );
        let other_by_email = Person {
            email: "dana-ortiz@acme.example",
            name: "Someone Else",
        };
        assert_eq!(
            auto_match(&s, me, &BTreeSet::new(), &[other_by_email]),
            AutoMatch::Conflict(&s[0])
        );
        let unrelated = Person {
            email: "mara@acme.example",
            name: "Mara Lin",
        };
        assert_eq!(
            auto_match(&s, me, &BTreeSet::new(), &[unrelated]),
            AutoMatch::Matched(&s[0], LinkMethod::Email)
        );
    }

    #[test]
    fn a_link_method_round_trips_and_only_matches_are_automatic() {
        for m in [
            LinkMethod::Code,
            LinkMethod::Manual,
            LinkMethod::Email,
            LinkMethod::Name,
        ] {
            assert_eq!(LinkMethod::parse(m.as_str()), m);
        }
        assert_eq!(
            LinkMethod::parse(""),
            LinkMethod::Code,
            "a link from before methods was made with a code"
        );
        assert!(LinkMethod::Email.is_auto() && LinkMethod::Name.is_auto());
        assert!(!LinkMethod::Code.is_auto() && !LinkMethod::Manual.is_auto());
    }

    #[test]
    fn email_alone_is_only_a_suggestion_and_never_a_guess() {
        let u = |id: &str, email: &str, linked: bool| SeenJiraUser {
            linked_method: String::new(),
            seen_on: vec![],
            account_id: id.into(),
            name: "Dana Ortiz".into(),
            email: email.into(),
            linked,
        };
        let none = BTreeSet::new();
        let seen = vec![u("557058:a1", "dana@example.com", false)];
        assert_eq!(
            identity_suggestion(&seen, "Dana@Example.com", &none).map(|s| s.account_id.as_str()),
            Some("557058:a1")
        );
        // Linked to someone, answered no, two with one email, or no email.
        assert!(identity_suggestion(
            &[u("557058:a1", "dana@example.com", true)],
            "dana@example.com",
            &none
        )
        .is_none());
        let no: BTreeSet<String> = ["557058:a1".to_string()].into();
        assert!(identity_suggestion(&seen, "dana@example.com", &no).is_none());
        let two = vec![
            u("557058:a1", "dana@example.com", false),
            u("557058:a2", "dana@example.com", false),
        ];
        assert!(identity_suggestion(&two, "dana@example.com", &none).is_none());
        assert!(identity_suggestion(&seen, "", &none).is_none());
    }

    #[test]
    fn a_layout_keeps_every_section_once_and_refuses_unknown_names() {
        let l = Layout {
            order: vec![
                "later".into(),
                "needs".into(),
                "later".into(),
                "bogus".into(),
            ],
            rail: vec![],
            hidden: vec!["accounts".into()],
            landing: "elsewhere".into(),
        };
        let n = l.normalized();
        assert_eq!(
            n.order,
            vec!["later", "needs", "sprint", "working", "waiting"]
        );
        assert_eq!(n.rail, vec!["stats", "accounts"]);
        assert_eq!(n.landing, "", "an unknown page is the default");
        assert!(l.validate().is_err());
        assert!(Layout {
            order: vec!["sprint".into()],
            landing: "prs".into(),
            ..Default::default()
        }
        .validate()
        .is_ok());
    }

    #[test]
    fn snooze_done_and_undo() {
        let mut p = Prefs::default();
        assert_eq!(
            standing(p.marks.get("pr:acme/web#482"), "2030-01-01T00:00:00Z", NOW),
            Standing::Open
        );
        p.set_mark(
            "pr:acme/web#482",
            Mark {
                snoozed_until: NOW + 3600,
                at: NOW,
                ..Default::default()
            },
        );
        assert_eq!(
            standing(p.marks.get("pr:acme/web#482"), "s", NOW),
            Standing::Snoozed(NOW + 3600)
        );
        assert_eq!(
            standing(p.marks.get("pr:acme/web#482"), "s", NOW + 3601),
            Standing::Open
        );
        assert!(p.undo("pr:acme/web#482"));
        assert!(!p.marks.contains_key("pr:acme/web#482"));
        assert!(!p.undo("pr:acme/web#482"), "one undo per change");
        // Done holds while it waits since the same time; a new wait is new.
        p.set_mark(
            "pr:acme/api#479",
            Mark {
                done_since: "t1".into(),
                at: NOW,
                ..Default::default()
            },
        );
        assert_eq!(
            standing(p.marks.get("pr:acme/api#479"), "t1", NOW),
            Standing::Done
        );
        assert_eq!(
            standing(p.marks.get("pr:acme/api#479"), "t2", NOW),
            Standing::Open
        );
    }

    #[test]
    fn tidy_drops_spent_snoozes_and_bounds_the_document() {
        let mut p = Prefs::default();
        p.marks.insert(
            "old".into(),
            Mark {
                snoozed_until: NOW - 1,
                at: 1,
                ..Default::default()
            },
        );
        for i in 0..(MAX_MARKS + 10) {
            p.marks.insert(
                format!("k{i}"),
                Mark {
                    done_since: "x".into(),
                    at: i as i64,
                    ..Default::default()
                },
            );
        }
        p.tidy(NOW);
        assert!(!p.marks.contains_key("old"));
        assert_eq!(p.marks.len(), MAX_MARKS);
        assert!(!p.marks.contains_key("k0"), "the oldest go first");
    }

    #[test]
    fn a_small_well_written_ticket_is_a_good_fit_with_its_reasons() {
        let f = fit(&t("Fix the broken help link in the refund email", AC));
        assert_eq!(f.band, Band::Good, "{f:?}");
        assert_eq!(f.label, "Good fit");
        assert!(f.why.iter().any(|w| w == "Acceptance criteria are written"));
        assert!(f
            .why
            .iter()
            .any(|w| w.contains("web/src/emails/refund.tsx")));
        assert!(f
            .why
            .iter()
            .any(|w| w.contains("acme/web (from its label)")));
        assert!(f.why.iter().any(|w| w == "Tests exist in acme/web"));
        assert!(f.missing.is_empty(), "{:?}", f.missing);
        assert_eq!(f.kind, "copy fixes");
        let json = serde_json::to_string(&f).unwrap();
        assert!(!json.contains('%') && !json.contains("confidence") && !json.contains("score"));
    }

    #[test]
    fn missing_pieces_make_it_a_maybe_and_say_what_would_change_it() {
        let mut x = t(
            "Retry failed webhook deliveries with backoff",
            "Retry them.",
        );
        x.points = Some(3.0);
        x.repos = vec!["acme/api".into(), "acme/billing".into()];
        let f = fit(&x);
        assert_eq!(f.band, Band::Maybe);
        assert!(f
            .missing
            .iter()
            .any(|m| m.starts_with("No acceptance criteria. Add two lines")));
        assert!(f
            .missing
            .iter()
            .any(|m| m.contains("Touches 2 repositories: acme/api and acme/billing")));
        assert_eq!(f.kind, "background jobs");
        // Mid-sized, or tests missing, is also a maybe.
        let mut y = t("Add an empty state to the saved carts list", AC);
        y.points = Some(5.0);
        assert_eq!(fit(&y).band, Band::Maybe);
        let mut z = t("Add an empty state to the saved carts list", AC);
        z.tests = Some(false);
        let fz = fit(&z);
        assert_eq!(fz.band, Band::Maybe);
        assert!(fz.missing.iter().any(|m| m.contains("no tests")));
    }

    #[test]
    fn the_exclude_list_is_never_suggested() {
        for (title, why) in [
            ("Rotate the payment provider signing keys", "security"),
            ("Let people reset their password from the app", "auth"),
            ("Redact personal data in exports", "personal data"),
            ("Follow up the checkout incident", "an incident"),
            ("Raise the production database pool", "production-critical"),
        ] {
            let f = fit(&t(title, AC));
            assert_eq!(f.band, Band::Not, "{title}");
            assert_eq!(f.excluded.as_deref(), Some(why), "{title}");
            assert!(
                f.missing[0].contains("is a judgment call"),
                "{:?}",
                f.missing
            );
        }
        // Words inside other words don't count.
        assert_eq!(
            fit(&t("Show the author on each review", AC)).band,
            Band::Good
        );
        // Highest priority and three repositories are excluded too.
        let mut p = t("Tidy the footer links", AC);
        p.priority = "Highest".into();
        assert_eq!(fit(&p).band, Band::Not);
        let mut r = t("Tidy the footer links", AC);
        r.repos = vec!["acme/a".into(), "acme/b".into(), "acme/c".into()];
        assert!(fit(&r).excluded.unwrap().contains("spans 3 repositories"));
    }

    #[test]
    fn large_or_unplaced_tickets_are_not_suggested() {
        let mut big = t("Rework the export page", AC);
        big.points = Some(8.0);
        assert_eq!(fit(&big).band, Band::Not);
        let mut lost = t("Rework the export page", "Make it better");
        lost.repos.clear();
        assert_eq!(fit(&lost).band, Band::Not);
    }

    #[test]
    fn a_slash_a_route_at_a_sentences_end_or_a_product_name_is_not_a_file() {
        assert!(named_files("Moves yes / no answers to Next.js and Node.js").is_empty());
        assert!(named_files("Drop the old path through /queue/alerts-channel.").is_empty());
        assert_eq!(
            named_files("Edit web/src/cart.ts."),
            vec!["web/src/cart.ts".to_string()]
        );
    }

    #[test]
    fn a_long_review_is_over_an_hour_and_never_60_min() {
        assert_eq!(review_effort(1), "1 line, about 5 min");
        assert_eq!(review_effort(240), "240 lines, about 24 min");
        assert_eq!(review_effort(600), "600 lines, about an hour");
        assert_eq!(review_effort(1200), "1200 lines, over an hour");
    }

    #[test]
    fn kinds_of_ticket_read_as_plurals() {
        for (kind, words) in [
            ("Story", "stories"),
            ("Task", "tasks"),
            ("Sales", "sales"),
            ("Bug", "bug fixes"),
        ] {
            let t = TicketFacts {
                title: "Do the thing".into(),
                issue_type: kind.into(),
                ..Default::default()
            };
            assert_eq!(kind_of(&t), words);
        }
    }

    #[test]
    fn files_and_criteria_are_read_from_the_words() {
        assert_eq!(
            named_files("Change `SavedCartsList` in web/src/carts/SavedCartsList.tsx and README.md, see https://example.com/a/b.html"),
            vec!["web/src/carts/SavedCartsList.tsx", "README.md", "SavedCartsList"]
        );
        assert!(has_acceptance("AC: it works"));
        assert!(has_acceptance(
            "Given a cart\nWhen it is empty\nThen it says so"
        ));
        assert!(!has_acceptance("Make it nicer"));
    }

    fn row(author: &str, for_person: Option<&str>, state: &str, turn: &str) -> crate::pr_view::Row {
        crate::pr_view::Row {
            key: "acme/web#1".into(),
            org: "acme".into(),
            repo: "acme/web".into(),
            number: 1,
            title: "t".into(),
            url: String::new(),
            author: crate::pr_view::Author {
                login: author.into(),
                coderhelm: false,
            },
            for_person: for_person.map(str::to_string),
            draft: false,
            base: "main".into(),
            head: "b".into(),
            created_at: None,
            updated_at: None,
            state: state.into(),
            state_label: String::new(),
            status: Some("review".into()),
            ready_at: None,
            turn: turn.into(),
            next: crate::pr_view::NextOut {
                code: state.into(),
                text: String::new(),
                from: vec![],
                since: None,
                rule: None,
                class: None,
            },
            modifiers: vec![],
            people: vec![],
            checks: Default::default(),
            reviews: Default::default(),
            approval: Default::default(),
            conflict: None,
            open_threads: 0,
            labels: vec![],
            size: None,
            last_action: None,
            coderhelm: None,
            links: vec![],
            waiting_since: None,
            rank: (0, 0, 0),
            involves: vec![],
        }
    }

    #[test]
    fn pull_requests_group_by_whose_turn_it_is() {
        assert_eq!(
            pr_group(&row("theo", None, "needs_review", "you"), "dana"),
            Some(PrGroup::Reviews)
        );
        assert_eq!(
            pr_group(&row("dana", None, "checks_failing", "you"), "dana"),
            Some(PrGroup::Returned)
        );
        assert_eq!(
            pr_group(
                &row("coderhelm[bot]", Some("dana"), "changes_requested", "you"),
                "Dana"
            ),
            Some(PrGroup::Returned)
        );
        assert_eq!(
            pr_group(&row("dana", None, "needs_review", "person"), "dana"),
            Some(PrGroup::Waiting)
        );
        assert_eq!(
            pr_group(
                &row("coderhelm[bot]", Some("dana"), "needs_review", "person"),
                "dana"
            ),
            Some(PrGroup::Waiting)
        );
        assert_eq!(
            pr_group(&row("theo", None, "needs_review", "person"), "dana"),
            None,
            "someone else's, not your turn"
        );
        assert_eq!(pr_group(&row("dana", None, "merged", "done"), "dana"), None);
        assert_eq!(
            pr_group(&row("dana", None, "needs_review", "you"), ""),
            None
        );
    }

    fn req(who: &str, at: i64, removed: i64) -> RequestEvent {
        RequestEvent {
            who: who.into(),
            at,
            removed_at: removed,
        }
    }
    fn rev(who: &str, at: i64) -> ReviewEvent {
        ReviewEvent {
            who: who.into(),
            state: "APPROVED".into(),
            sha: String::new(),
            at,
            human: true,
            has_body: false,
        }
    }

    #[test]
    fn review_turnaround_is_your_own_median_from_request_to_first_review() {
        let day = 86_400;
        let logs = vec![
            (
                vec![req("dana", NOW - 3 * day, 0)],
                vec![rev("dana", NOW - 3 * day + 3600), rev("dana", NOW - day)],
            ),
            (
                vec![req("dana", NOW - 2 * day, 0)],
                vec![
                    rev("mara", NOW - 2 * day + 60),
                    rev("Dana", NOW - 2 * day + 5 * 3600),
                ],
            ),
            (
                vec![req("dana", NOW - 2 * day, 0)],
                vec![rev("dana", NOW - 2 * day + 9 * 3600)],
            ),
            // Taken back before a review; another person's; too old.
            (
                vec![req("dana", NOW - day, NOW - day + 10)],
                vec![rev("dana", NOW - day + 3600)],
            ),
            (
                vec![req("theo", NOW - day, 0)],
                vec![rev("theo", NOW - day + 60)],
            ),
            (
                vec![req("dana", NOW - 40 * day, 0)],
                vec![rev("dana", NOW - 40 * day + 60)],
            ),
        ];
        assert_eq!(review_turnaround(&logs, "dana", NOW), Some((5 * 3600, 3)));
        assert_eq!(review_turnaround(&logs, "jun", NOW), None);
        // The team: everyone asked, never a bot, and only over enough reviews.
        assert_eq!(team_review_time(&logs, NOW), None);
        let mut more = logs;
        more.push((
            vec![req("mara", NOW - day, 0), req("coderhelm", NOW - day, 0)],
            vec![
                rev("mara", NOW - day + 7200),
                crate::pr_record::ReviewEvent {
                    human: false,
                    ..rev("coderhelm", NOW - day + 5)
                },
            ],
        ));
        assert_eq!(team_review_time(&more, NOW), Some((7200, 5)));
    }

    fn sug(key: &str, basis: &str) -> Suggestion {
        Suggestion {
            key: key.into(),
            kind: "give".into(),
            target: Some(format!("ticket:{}", key.trim_start_matches("give:"))),
            text: format!("Give {} to CoderHelm", key.trim_start_matches("give:")),
            action: "Give to CoderHelm".into(),
            href: None,
            reason: "Good fit: small, criteria written".into(),
            evidence: vec![],
            effect: "CoderHelm opens one pull request; you review it".into(),
            effort: "1 pt".into(),
            deadline: None,
            as_of: "2027-01-15T08:00:00Z".into(),
            kind_words: "copy fixes".into(),
            dismiss_reasons: dismiss_reasons("copy fixes"),
            back_because: None,
            basis: basis.into(),
            basis_words: "its description changed".into(),
        }
    }

    #[test]
    fn a_suggestion_shows_on_new_or_changed_items_and_rests_when_unchanged() {
        let mut p = Prefs::default();
        let none = BTreeMap::new();
        let (v, w) = reconcile(vec![sug("give:BOOK-118", "b1")], &mut p, &none, NOW);
        assert_eq!(v.len(), 1);
        assert!(w.is_empty());
        // Unchanged: still shown for a week, then it rests.
        let (v, _) = reconcile(
            vec![sug("give:BOOK-118", "b1")],
            &mut p,
            &none,
            NOW + 86_400,
        );
        assert_eq!(v.len(), 1);
        let (v, _) = reconcile(
            vec![sug("give:BOOK-118", "b1")],
            &mut p,
            &none,
            NOW + 8 * 86_400,
        );
        assert!(v.is_empty(), "not re-shown on every visit");
        // Its basis changed: the old one is withdrawn with why, the new shows.
        let (v, w) = reconcile(
            vec![sug("give:BOOK-118", "b2")],
            &mut p,
            &none,
            NOW + 9 * 86_400,
        );
        assert_eq!(v.len(), 1);
        assert_eq!(w.len(), 1);
        assert_eq!(
            w[0].withdrawn_reason,
            "Its basis changed: its description changed"
        );
    }

    #[test]
    fn a_suggestion_whose_basis_is_gone_is_withdrawn_once_with_its_reason() {
        let mut p = Prefs::default();
        reconcile(
            vec![sug("give:BOOK-118", "b1")],
            &mut p,
            &BTreeMap::new(),
            NOW,
        );
        let gone: BTreeMap<String, String> = [(
            "give:BOOK-118".to_string(),
            "BOOK-118 left your sprint".to_string(),
        )]
        .into();
        let (v, w) = reconcile(vec![], &mut p, &gone, NOW + 60);
        assert!(v.is_empty());
        assert_eq!(w[0].withdrawn_reason, "BOOK-118 left your sprint");
        let (_, w) = reconcile(vec![], &mut p, &gone, NOW + 120);
        assert!(w.is_empty(), "said once");
    }

    #[test]
    fn dismiss_is_one_click_and_each_reason_makes_its_fixed_change() {
        let none = BTreeMap::new();
        // One click: hidden for this basis.
        let mut p = Prefs::default();
        reconcile(vec![sug("give:BOOK-118", "b1")], &mut p, &none, NOW);
        assert_eq!(
            dismiss(
                &mut p,
                "give:BOOK-118",
                "b1",
                Some("ticket:BOOK-118"),
                "copy fixes",
                "",
                NOW
            )
            .unwrap(),
            "Hidden."
        );
        assert!(
            reconcile(vec![sug("give:BOOK-118", "b1")], &mut p, &none, NOW + 1)
                .0
                .is_empty()
        );
        // Back, saying why, once the basis changes.
        let (v, _) = reconcile(vec![sug("give:BOOK-118", "b2")], &mut p, &none, NOW + 2);
        assert_eq!(
            v[0].back_because.as_deref(),
            Some("Back because it changed: its description changed")
        );
        // Undo puts it back at once.
        let mut p = Prefs::default();
        dismiss(
            &mut p,
            "give:BOOK-118",
            "b1",
            Some("ticket:BOOK-118"),
            "copy fixes",
            "",
            NOW,
        )
        .unwrap();
        assert!(p.undo("give:BOOK-118"));
        assert_eq!(
            reconcile(vec![sug("give:BOOK-118", "b1")], &mut p, &none, NOW)
                .0
                .len(),
            1
        );
        // Not now: snoozed to tomorrow 9:00, then back.
        let mut p = Prefs::default();
        let e = dismiss(
            &mut p,
            "give:BOOK-118",
            "b1",
            None,
            "copy fixes",
            "not_now",
            NOW,
        )
        .unwrap();
        assert_eq!(e, "Snoozed until tomorrow at 9:00.");
        assert!(
            reconcile(vec![sug("give:BOOK-118", "b1")], &mut p, &none, NOW + 60)
                .0
                .is_empty()
        );
        assert_eq!(
            reconcile(
                vec![sug("give:BOOK-118", "b1")],
                &mut p,
                &none,
                tomorrow_nine(NOW) + 1
            )
            .0
            .len(),
            1
        );
        // Not me: never again for that target, whatever changes.
        let mut p = Prefs::default();
        dismiss(
            &mut p,
            "give:BOOK-118",
            "b1",
            Some("ticket:BOOK-118"),
            "copy fixes",
            "not_me",
            NOW,
        )
        .unwrap();
        assert!(
            reconcile(vec![sug("give:BOOK-118", "b9")], &mut p, &none, NOW)
                .0
                .is_empty()
        );
        // Don't suggest this kind: the kind is muted, other kinds still show.
        let mut p = Prefs::default();
        let e = dismiss(
            &mut p,
            "give:BOOK-118",
            "b1",
            None,
            "copy fixes",
            "dont_suggest_kind",
            NOW,
        )
        .unwrap();
        assert_eq!(
            e,
            "No more suggestions for copy fixes. Turn them back on in Customize."
        );
        assert!(
            reconcile(vec![sug("give:BOOK-120", "c1")], &mut p, &none, NOW)
                .0
                .is_empty()
        );
        let mut other = sug("give:BOOK-121", "d1");
        other.kind_words = "UI changes".into();
        assert_eq!(reconcile(vec![other], &mut p, &none, NOW).0.len(), 1);
        assert!(dismiss(&mut p, "k", "b", None, "x", "bogus", NOW).is_err());
    }

    #[test]
    fn every_suggestion_carries_its_dismiss_reasons_with_their_effects() {
        let r = dismiss_reasons("copy fixes");
        let codes: Vec<&str> = r.iter().map(|d| d.code.as_str()).collect();
        assert_eq!(
            codes,
            vec!["already_handled", "not_now", "not_me", "dont_suggest_kind"]
        );
        assert_eq!(r[3].label, "Don't suggest copy fixes");
        assert!(r.iter().all(|d| !d.effect.is_empty()));
        let s = serde_json::to_value(sug("give:BOOK-118", "b1")).unwrap();
        for f in [
            "reason",
            "evidence",
            "effect",
            "effort",
            "as_of",
            "dismiss_reasons",
        ] {
            assert!(s.get(f).is_some(), "{f}");
        }
        assert!(s.get("basis").is_none(), "the basis stays on the server");
    }

    #[test]
    fn tomorrow_nine_is_never_minutes_away() {
        let day0 = NOW - NOW.rem_euclid(86_400);
        assert_eq!(tomorrow_nine(day0 + 3600), day0 + 9 * 3600);
        assert_eq!(tomorrow_nine(day0 + 8 * 3600), day0 + 86_400 + 9 * 3600);
    }

    #[test]
    fn a_give_credits_its_owner_once_and_only_soon_after() {
        let g = Given {
            ticket: "BOOK-112".into(),
            owner: "u1".into(),
            given_at: NOW,
            ..Default::default()
        };
        assert!(awaits_event(&g, NOW + 60));
        assert!(!awaits_event(&g, NOW + GIVE_WINDOW_SECS + 1));
        assert!(!awaits_event(
            &Given {
                started_at: NOW + 5,
                ..g.clone()
            },
            NOW + 60
        ));
    }

    #[test]
    fn only_an_approval_lets_a_plan_first_run_code() {
        let a = |q: &str, ans: &str| crate::run_questions::Answer {
            question: q.into(),
            answer: ans.into(),
            ..Default::default()
        };
        assert!(plan_approved(&[a(PLAN_QUESTION, PLAN_APPROVE)]));
        assert!(plan_approved(&[a(PLAN_QUESTION, "Yes, go")]));
        assert!(!plan_approved(&[a(PLAN_QUESTION, PLAN_CHANGE)]));
        assert!(!plan_approved(&[a(
            PLAN_QUESTION,
            "Change step 2: keep the old column"
        )]));
        assert!(!plan_approved(&[a("Which column?", "Approve")]));
        assert!(!plan_approved(&[]));
    }

    #[test]
    fn a_jira_name_matches_the_name_or_the_emails_usual_forms_and_nothing_looser() {
        assert!(names_match("Dana Ortiz", "dana  ORTIZ", ""));
        assert!(names_match("José Núñez", "Jose Nunez", ""));
        assert!(names_match(
            "Dana Ortiz-Lopez",
            "",
            "dortiz-lopez@acme.example"
        ));
        assert!(names_match("Dana Ortiz", "", "dana.ortiz@acme.example"));
        assert!(names_match("Dana Ortiz", "", "danaortiz@acme.example"));
        assert!(names_match("Dana Ortiz", "", "dortiz@acme.example"));
        assert!(names_match("Dana Ortiz", "", "Dana_Ortiz@acme.example"));
        assert!(!names_match("Dana Ortiz", "Mara Lin", "mlin@acme.example"));
        assert!(!names_match("Dana Ortiz", "", "ortiz@acme.example"));
        assert!(!names_match("Dana Ortiz", "", "dana@acme.example"));
        assert!(
            !names_match("Dana", "", "dana@acme.example"),
            "one word: by name only"
        );
        assert!(names_match("Dana", "Dana", ""));
        assert!(!names_match("", "", "dana@acme.example"));
    }
}
