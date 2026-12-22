//! A run's terminal: every command a cloud run runs and what it prints,
//! shown on the run page while it runs and played back afterwards.
//!
//! # Where it is kept
//!
//! The traces table, one record per piece ([`Piece`]): `team_id`, `sk` =
//! `TERM#{run_id}#{id}` ([`sk`]), kept [`KEEP_DAYS`] days. The id is the time
//! it was written, then a counter and a few random characters, so pieces
//! sort in the order they were written and two writers never replace each
//! other's. A reader's cursor is the id of the last piece it has; a write
//! can land a moment after a newer one, so a live reader asks again from a
//! little before its cursor ([`overlap`]) and drops the ids it has shown.
//!
//! # What is kept
//!
//! Output passes [`Cleaner`] before it is stored, never after: credential
//! shapes are replaced ([`crate::log_findings::scrub`]), a private key's
//! lines are dropped, and only control sequences that draw text (colours,
//! cursor moves, erasing) are left. Titles, links, clipboard writes and
//! questions a terminal would answer are removed. A command keeps at most
//! [`MAX_COMMAND_BYTES`] and a run [`MAX_RUN_BYTES`]; what is left out is
//! said in the output.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};

use aws_sdk_dynamodb::types::AttributeValue;
use serde::{Deserialize, Serialize};

/// Sort-key prefix of every piece in the traces table. Not `RUN#`: the
/// analytics page reads every `RUN#` record of a team.
pub const SK_PREFIX: &str = "TERM#";
/// Sort-key prefix of a run's size record.
const SIZE_PREFIX: &str = "TERMSIZE#";
/// How long a run's terminal is kept, as long as its step traces.
pub const KEEP_DAYS: i64 = 30;
/// The most output one command keeps.
pub const MAX_COMMAND_BYTES: usize = 256 * 1024;
/// The most output one run keeps.
pub const MAX_RUN_BYTES: u64 = 8 * 1024 * 1024;
/// The most text one record holds.
pub const MAX_PIECE_BYTES: usize = 64 * 1024;
/// How far before its cursor a live reader asks again, in milliseconds.
pub const OVERLAP_MS: i64 = 5_000;
/// The longest command shown, in characters.
pub const MAX_LABEL: usize = 600;

/// What a piece is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// A command started: `text` is the command.
    Start,
    /// Output, with its colours.
    Out,
    /// The command ended, with `exit` when it gave one.
    End,
    /// A line from CoderHelm (output left out, a build that stopped).
    Note,
    /// What the person holding the run typed: `command` is who.
    Typed,
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Kind::Start => "start",
            Kind::Out => "out",
            Kind::End => "end",
            Kind::Note => "note",
            Kind::Typed => "typed",
        }
    }
    fn parse(s: &str) -> Option<Kind> {
        Some(match s {
            "start" => Kind::Start,
            "out" => Kind::Out,
            "end" => Kind::End,
            "note" => Kind::Note,
            "typed" => Kind::Typed,
            _ => return None,
        })
    }
}

/// One piece of a run's terminal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Piece {
    /// Unique within the run and in the order written: a reader's cursor.
    pub id: String,
    pub kind: Kind,
    /// The command it belongs to.
    pub command: String,
    pub text: String,
    /// The command's exit code, on its `end`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit: Option<i32>,
}

/// The sort key of a piece.
pub fn sk(run_id: &str, id: &str) -> String {
    format!("{SK_PREFIX}{run_id}#{id}")
}

/// A new id at `now_ms`.
pub fn new_id(now_ms: i64) -> String {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed) % 1_000_000;
    let r: u32 = rand::random();
    format!("{:013}-{n:06}-{:04x}", now_ms.max(0), r & 0xffff)
}

/// Whether `id` has the form [`new_id`] gives: anything else from a caller
/// never reaches a key.
pub fn valid_id(id: &str) -> bool {
    let mut p = id.split('-');
    let (Some(a), Some(b), Some(c), None) = (p.next(), p.next(), p.next(), p.next()) else {
        return false;
    };
    a.len() == 13
        && b.len() == 6
        && c.len() == 4
        && a.bytes().chain(b.bytes()).all(|x| x.is_ascii_digit())
        && c.bytes().all(|x| x.is_ascii_hexdigit())
}

/// The id to ask from so a piece written just before `after`, and stored
/// just after it, isn't missed.
pub fn overlap(after: &str) -> String {
    let ms: i64 = after
        .split('-')
        .next()
        .and_then(|m| m.parse().ok())
        .unwrap_or(0);
    format!("{:013}-", (ms - OVERLAP_MS).max(0))
}

// ── Cleaning ──────────────────────────────────────────────────────────

/// Output made safe to keep and show, line by line. Holds whether the
/// output is inside a private key, so its lines are dropped to the end.
#[derive(Debug, Default)]
pub struct Cleaner {
    in_key: bool,
}

impl Cleaner {
    /// One line (without its newline), or `None` when the whole line is
    /// left out. A line that held a secret loses its colours with it: the
    /// secret is looked for in the text as a person would read it, so a
    /// colour code in the middle never hides one.
    pub fn line(&mut self, raw: &str) -> Option<String> {
        let plain = plain(raw);
        if self.in_key {
            if plain.contains("-----END") {
                self.in_key = false;
            }
            return None;
        }
        if is_key_start(&plain) {
            // A key printed on one line ends where it starts.
            self.in_key = !plain.contains("-----END");
            return Some("[PRIVATE_KEY]".to_string());
        }
        let scrubbed = crate::log_findings::scrub(&plain);
        if scrubbed != plain {
            return Some(scrubbed);
        }
        // Nothing found in what is read; a carriage return can still have
        // drawn over part of a secret, which is still in the text.
        let joined: String = plain.chars().filter(|c| !c.is_control()).collect();
        let joined_scrubbed = crate::log_findings::scrub(&joined);
        if joined_scrubbed != joined {
            return Some(joined_scrubbed);
        }
        last_drawn(&drawing_only(raw))
    }
}

/// A line that drew over itself (a progress bar) as it was left: its last
/// state, or nothing when it was wiped at the end.
fn last_drawn(line: &str) -> Option<String> {
    if !line.contains('\r') {
        return Some(line.to_string());
    }
    let mut wiped = false;
    for part in line.rsplit('\r') {
        if !plain(part).trim().is_empty() {
            return (!wiped).then(|| part.to_string());
        }
        wiped |= part.contains("\u{1b}[K") || part.contains("\u{1b}[2K");
    }
    None
}

fn is_key_start(plain: &str) -> bool {
    plain
        .find("-----BEGIN ")
        .is_some_and(|i| plain[i..].contains("PRIVATE KEY"))
}

/// What a control sequence is, read from the character after ESC.
enum Seq {
    /// `ESC [ params final`: its parameters and final character.
    Csi(String, char),
    /// Anything else: never kept.
    Other,
}

/// Reads one escape sequence (after the ESC). A sequence cut short takes
/// the rest of the line with it.
fn read_seq(it: &mut std::iter::Peekable<std::str::Chars<'_>>) -> Seq {
    match it.next() {
        Some('[') => {
            let mut params = String::new();
            for c in it.by_ref() {
                if ('\u{40}'..='\u{7e}').contains(&c) {
                    return Seq::Csi(params, c);
                }
                params.push(c);
            }
            Seq::Other
        }
        // A string sequence (title, link, clipboard, device): dropped to
        // its end, BEL or ESC \.
        Some(']' | 'P' | 'X' | '^' | '_') => {
            while let Some(c) = it.next() {
                if c == '\u{7}' || c == '\u{9c}' {
                    break;
                }
                if c == '\u{1b}' {
                    if it.peek() == Some(&'\\') {
                        it.next();
                    }
                    break;
                }
            }
            Seq::Other
        }
        // A character set or two-character sequence.
        Some('(' | ')' | '*' | '+' | '#' | ' ' | '%') => {
            it.next();
            Seq::Other
        }
        _ => Seq::Other,
    }
}

/// Whether a CSI sequence only draws: colours, cursor moves, erasing, and
/// showing or hiding the cursor. Questions a terminal answers (`n`, `c`)
/// and window or mouse modes never pass.
fn draws(params: &str, last: char) -> bool {
    let plain_params = params
        .bytes()
        .all(|b| b.is_ascii_digit() || b == b';' || b == b':');
    match last {
        'm' | 'A'..='G' | 'K' | 'L' | 'M' | 'P' | 'X' | '@' => plain_params,
        // From the cursor on only. Clearing the screen or going to a place
        // on it would wipe what other commands printed above.
        'J' => params.is_empty() || params == "0",
        'h' | 'l' => params == "?25",
        _ => false,
    }
}

/// The text with only the control characters and sequences that draw.
pub fn drawing_only(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut it = raw.chars().peekable();
    while let Some(c) = it.next() {
        match c {
            '\u{1b}' => {
                if let Seq::Csi(p, last) = read_seq(&mut it) {
                    if draws(&p, last) {
                        out.push('\u{1b}');
                        out.push('[');
                        out.push_str(&p);
                        out.push(last);
                    }
                }
            }
            '\t' | '\r' | '\n' | '\u{8}' => out.push(c),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out
}

/// The text without any control sequence, as a person reads it (tabs and
/// carriage returns stay).
pub fn plain(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut it = raw.chars().peekable();
    while let Some(c) = it.next() {
        match c {
            '\u{1b}' => {
                read_seq(&mut it);
            }
            '\t' | '\r' | '\n' => out.push(c),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out
}

// ── A check build's log ───────────────────────────────────────────────

/// What starts a line the sandbox prints for the terminal only: output of
/// a step whose own log is a file (`agent_policy/quiet_watch.py`). Never
/// part of what a check run's result is read from.
pub const LIVE_MARK: &str = "CODERHELM_LIVE ";

/// Whether a log line is for the terminal only.
pub fn is_live_line(line: &str) -> bool {
    line.starts_with(LIVE_MARK)
}

/// Reads a check build's log as it grows into the lines a person would
/// have seen in a terminal.
#[derive(Debug, Default)]
pub struct BuildLog {
    /// Each step's log file name and the command writing to it.
    steps: Vec<(String, String)>,
    started: bool,
    ended: bool,
    exit: Option<i32>,
    /// The step file whose output is being shown.
    at: String,
    /// A step's own output was shown, so the script's reprint of the
    /// failing ones, and its summary, are left out.
    reprints: bool,
    /// Lines of a script that only reprints its steps, held until a step's
    /// own output shows (then dropped) or the build ends without any.
    held: Vec<String>,
    /// One for each step's file: two steps can print at once, and a private
    /// key of one stays hidden while the other prints.
    cleaners: std::collections::HashMap<String, Cleaner>,
    /// The start of a line the log handed over in parts.
    part: String,
    /// The log ends its lines with a newline, so one without is a part.
    newlines: bool,
    kept: usize,
    cut: bool,
}

/// The most lines held while no step has shown its own output.
const MAX_HELD: usize = 4_000;
const CHECKS_START: &str = "===CODERHELM_CHECKS_START===";
const CHECKS_END: &str = "===CODERHELM_CHECKS_END exit=";
const BLOCKED: &str = "CODERHELM_EGRESS_BLOCKED ";

impl BuildLog {
    /// For the command line the build was given.
    pub fn of(script: &str) -> Self {
        Self {
            steps: step_files(script),
            ..Self::default()
        }
    }

    pub fn ended(&self) -> bool {
        self.ended
    }

    pub fn exit(&self) -> Option<i32> {
        self.exit
    }

    /// The text to show for the next log lines, each ending in a newline.
    pub fn read<'a>(&mut self, lines: impl IntoIterator<Item = &'a str>) -> String {
        let mut out = String::new();
        for l in lines {
            let whole = l.ends_with('\n');
            self.newlines |= whole;
            self.part.push_str(l);
            if self.newlines && !whole && self.part.len() < MAX_COMMAND_BYTES {
                continue;
            }
            let text = std::mem::take(&mut self.part);
            for l in text.trim_end_matches('\n').split('\n') {
                self.line(l, &mut out);
            }
        }
        out
    }

    fn line(&mut self, raw: &str, out: &mut String) {
        let t = raw.trim_end_matches('\r');
        if !self.started {
            self.started = t.trim_end() == CHECKS_START;
            return;
        }
        if self.ended {
            return;
        }
        if let Some(rest) = t.strip_prefix(CHECKS_END) {
            self.ended = true;
            self.exit = rest.trim_end_matches('=').trim().parse().ok();
            for l in std::mem::take(&mut self.held) {
                self.show(&l, out);
            }
            return;
        }
        if let Some(json) = t.strip_prefix(LIVE_MARK) {
            self.live(json, out);
            return;
        }
        if let Some(host) = t.strip_prefix(BLOCKED) {
            let line = format!("The team's network list refused {}.", plain(host.trim()));
            self.show(&line, out);
            return;
        }
        // CoderHelm's own markers and summary are for the worker.
        if t.starts_with("===CODERHELM_")
            || t.starts_with("CODERHELM_")
            || t.trim() == "=== CoderHelm check summary ==="
            || self.reprints
        {
            return;
        }
        if self.steps.iter().any(|(f, _)| !is_setup(f)) {
            if self.held.len() < MAX_HELD {
                self.held.push(t.to_string());
            }
            return;
        }
        self.show(t, out);
    }

    fn live(&mut self, json: &str, out: &mut String) {
        #[derive(Deserialize)]
        struct Live {
            #[serde(default)]
            f: String,
            #[serde(default)]
            t: String,
            #[serde(default)]
            cut: bool,
        }
        let Ok(l) = serde_json::from_str::<Live>(json) else {
            return;
        };
        if l.cut {
            self.cut_here(out);
            return;
        }
        if l.f != self.at {
            self.at.clone_from(&l.f);
            let cmd = self
                .steps
                .iter()
                .find(|(f, _)| *f == l.f)
                .map(|(_, c)| c.clone());
            if let Some(c) = cmd {
                let head = label(c.trim_end().trim_end_matches(';'));
                let head = if is_setup(&l.f) {
                    format!("Installing first: {head}")
                } else {
                    format!("$ {head}")
                };
                self.show_as("", &format!("\u{1b}[1m{head}\u{1b}[0m"), out);
            }
        }
        if !is_setup(&l.f) {
            self.reprints = true;
            self.held.clear();
        }
        self.show_as(&l.f, &l.t, out);
    }

    fn show(&mut self, raw: &str, out: &mut String) {
        self.show_as("command", raw, out);
    }

    fn show_as(&mut self, from: &str, raw: &str, out: &mut String) {
        if self.cut {
            return;
        }
        let cleaner = self.cleaners.entry(from.to_string()).or_default();
        let Some(line) = cleaner.line(raw) else {
            return;
        };
        if self.kept + line.len() + 1 > MAX_COMMAND_BYTES {
            self.cut_here(out);
            return;
        }
        self.kept += line.len() + 1;
        out.push_str(&line);
        out.push('\n');
    }

    fn cut_here(&mut self, out: &mut String) {
        if !self.cut {
            self.cut = true;
            out.push_str("The rest of this command's output is not shown here: it printed more than the terminal keeps.\n");
        }
    }
}

/// An install a command runs after; its output is not the command's own.
fn is_setup(file: &str) -> bool {
    file.contains("setup") || file.contains("install")
}

/// Each `( command ) > /tmp/name.log` of a check script: the log's name
/// without its folder and ending, and the command.
fn step_files(script: &str) -> Vec<(String, String)> {
    use regex::Regex;
    use std::sync::LazyLock;
    static TO: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?:\)|\}|;)?\s*> /tmp/((?:coderhelm|ch)[-_][A-Za-z0-9_-]+)\.log 2>&1")
            .expect("valid pattern")
    });
    let mut out = Vec::new();
    let mut from = 0;
    for m in TO.captures_iter(script) {
        let (Some(all), Some(name)) = (m.get(0), m.get(1)) else {
            continue;
        };
        let before = &script[from..all.start()];
        // The command opened by the last "( " or "{ " that starts a step.
        let line = before.rsplit('\n').find(|l| !l.trim().is_empty());
        let open = before
            .find("( ")
            .map(|i| i + 2)
            .or_else(|| before.find("{ ").map(|i| i + 2));
        let cmd = open.map(|i| &before[i..]).or(line).unwrap_or("").trim();
        from = all.end();
        if !cmd.is_empty() {
            out.push((name.as_str().to_string(), cmd.to_string()));
        }
    }
    out
}

/// A command as shown: one line, scrubbed and clipped.
pub fn label(cmd: &str) -> String {
    let one = plain(cmd).split_whitespace().collect::<Vec<_>>().join(" ");
    let s = crate::log_findings::scrub(&one);
    let mut it = s.char_indices();
    match it.nth(MAX_LABEL) {
        Some((i, _)) => format!("{}...", &s[..i]),
        None => s,
    }
}

/// What a check build is called when nobody named its command: empty for a
/// script of steps (each step says its own command as it runs), the command
/// itself when a person could have typed it, else plain words.
pub fn title_of(script: &str) -> String {
    if step_files(script).iter().any(|(f, _)| !is_setup(f)) {
        return String::new();
    }
    let one = script.trim();
    if one.lines().count() == 1 && one.len() <= 300 && !one.contains("base64 -d") {
        return label(one);
    }
    "a check script of CoderHelm's".to_string()
}

tokio::task_local! {
    static SHOWN_AS: String;
}

/// Runs `fut` with `command` as the name its sandbox command has on the
/// run's terminal: the command as it was asked for, without the wrapping
/// the sandbox adds.
pub async fn shown_as<F: std::future::Future>(command: &str, fut: F) -> F::Output {
    SHOWN_AS.scope(label(command), fut).await
}

/// The name given with [`shown_as`], or [`title_of`] the script.
pub fn shown(script: &str) -> String {
    SHOWN_AS
        .try_with(Clone::clone)
        .unwrap_or_else(|_| title_of(script))
}

/// What a person typed, safe to keep: secrets masked, keys that draw
/// nothing left out.
pub fn typed(text: &str) -> String {
    let mut cleaner = Cleaner::default();
    text.split_inclusive(['\n', '\r'])
        .filter_map(|l| {
            let end = if l.ends_with(['\n', '\r']) { "\n" } else { "" };
            let line = plain(l.trim_end_matches(['\n', '\r']));
            cleaner.line(&line).map(|l| l + end)
        })
        .collect()
}

// ── The store ─────────────────────────────────────────────────────────

/// A run's terminal in the traces table.
#[derive(Clone)]
pub struct Store {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub table: String,
    pub team: String,
    pub run: String,
}

/// A page of a run's terminal.
#[derive(Debug, Clone, Default)]
pub struct Page {
    pub pieces: Vec<Piece>,
    /// There is more after the last piece now.
    pub more: bool,
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}
fn n(v: impl ToString) -> AttributeValue {
    AttributeValue::N(v.to_string())
}

impl Store {
    fn ttl(now_ms: i64) -> i64 {
        now_ms / 1000 + KEEP_DAYS * 86_400
    }

    /// Keeps a piece, its text cleaned by the caller. Output over the run's
    /// limit is left out, and said once.
    pub async fn add(
        &self,
        command: &str,
        kind: Kind,
        text: &str,
        exit: Option<i32>,
    ) -> Result<(), String> {
        let now = chrono::Utc::now().timestamp_millis();
        if kind == Kind::Out && !text.is_empty() {
            let (before, after) = self.grow(text.len() as u64, now).await?;
            if after > MAX_RUN_BYTES {
                if before <= MAX_RUN_BYTES {
                    self.put(
                        command,
                        Kind::Note,
                        "This run printed more than the terminal keeps. Later output is not shown here.",
                        None,
                        now,
                    )
                    .await?;
                }
                return Ok(());
            }
        }
        for part in parts(text) {
            self.put(command, kind, part, exit, now).await?;
        }
        Ok(())
    }

    /// Adds to the run's size: what it was and is.
    async fn grow(&self, by: u64, now: i64) -> Result<(u64, u64), String> {
        let out = self
            .dynamo
            .update_item()
            .table_name(&self.table)
            .key("team_id", s(&self.team))
            .key("sk", s(&format!("{SIZE_PREFIX}{}", self.run)))
            .update_expression("SET #x = :x ADD #b :b")
            .expression_attribute_names("#x", "ttl")
            .expression_attribute_names("#b", "terminal_bytes")
            .expression_attribute_values(":x", n(Self::ttl(now)))
            .expression_attribute_values(":b", n(by))
            .return_values(aws_sdk_dynamodb::types::ReturnValue::UpdatedNew)
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string())?;
        let after = out
            .attributes()
            .and_then(|a| a.get("terminal_bytes"))
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(by);
        Ok((after.saturating_sub(by), after))
    }

    async fn put(
        &self,
        command: &str,
        kind: Kind,
        text: &str,
        exit: Option<i32>,
        now: i64,
    ) -> Result<(), String> {
        self.dynamo
            .put_item()
            .table_name(&self.table)
            .item("team_id", s(&self.team))
            .item("sk", s(&sk(&self.run, &new_id(now))))
            .item("kind", s(kind.as_str()))
            .item("command", s(command))
            .item("text", s(text))
            .set_item_exit(exit)
            .item("ttl", n(Self::ttl(now)))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string())
    }

    /// Up to `limit` pieces after `after` (from the start when empty),
    /// oldest first. `after` is an id, or [`overlap`] of one.
    pub async fn after(&self, after: &str, limit: i32) -> Result<Page, String> {
        let first = sk(&self.run, after);
        // "$" sorts right after "#": every id of this run and no other's.
        let last = format!("{SK_PREFIX}{}$", self.run);
        let out = self
            .dynamo
            .query()
            .table_name(&self.table)
            .key_condition_expression("team_id = :t AND sk BETWEEN :a AND :z")
            .expression_attribute_values(":t", s(&self.team))
            .expression_attribute_values(":a", s(&first))
            .expression_attribute_values(":z", s(&last))
            .limit(limit + 1)
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string())?;
        let more_read = out.last_evaluated_key().is_some();
        // BETWEEN includes its ends: the cursor's own piece is not news.
        let mut pieces: Vec<Piece> = out
            .items()
            .iter()
            .filter_map(|i| piece(&self.run, i))
            .filter(|p| p.id != after)
            .collect();
        let over = pieces.len() > limit as usize;
        pieces.truncate(limit as usize);
        Ok(Page {
            pieces,
            more: more_read || over,
        })
    }
}

impl Store {
    /// What a reader at `after` hasn't seen, with the last seconds before it
    /// again: a piece can be kept a moment after one with a later id. The
    /// reader keeps each id once. Always moves on while there is more.
    pub async fn follow(&self, after: &str, limit: i32) -> Result<Page, String> {
        let page = self.after(&overlap(after), limit).await?;
        if page.more && page.pieces.last().is_none_or(|p| p.id.as_str() <= after) {
            return self.after(after, limit).await;
        }
        Ok(page)
    }
}

/// Lets `exit` be left off a record that has none.
trait ExitItem {
    fn set_item_exit(self, exit: Option<i32>) -> Self;
}
impl ExitItem for aws_sdk_dynamodb::operation::put_item::builders::PutItemFluentBuilder {
    fn set_item_exit(self, exit: Option<i32>) -> Self {
        match exit {
            Some(e) => self.item("exit", n(e)),
            None => self,
        }
    }
}

/// `text` in parts of at most [`MAX_PIECE_BYTES`], cut after a line where
/// one ends (one empty part for no text: a start or end still counts).
fn parts(text: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut rest = text;
    while rest.len() > MAX_PIECE_BYTES {
        let mut at = MAX_PIECE_BYTES;
        while !rest.is_char_boundary(at) {
            at -= 1;
        }
        let at = rest[..at].rfind('\n').map(|i| i + 1).unwrap_or(at);
        out.push(&rest[..at]);
        rest = &rest[at..];
    }
    if !rest.is_empty() || out.is_empty() {
        out.push(rest);
    }
    out
}

/// A record of the traces table as a piece of `run`.
fn piece(run: &str, item: &HashMap<String, AttributeValue>) -> Option<Piece> {
    let g = |k: &str| item.get(k).and_then(|v| v.as_s().ok());
    let id = g("sk")?.strip_prefix(&format!("{SK_PREFIX}{run}#"))?;
    Some(Piece {
        id: id.to_string(),
        kind: Kind::parse(g("kind")?)?,
        command: g("command").cloned().unwrap_or_default(),
        text: g("text").cloned().unwrap_or_default(),
        exit: item
            .get("exit")
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse().ok()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clean(l: &str) -> Option<String> {
        Cleaner::default().line(l)
    }

    #[test]
    fn colours_stay() {
        let l = "\u{1b}[32m PASS \u{1b}[0m cart";
        assert_eq!(clean(l).as_deref(), Some(l));
    }

    #[test]
    fn sequences_that_do_more_than_draw_are_removed() {
        // A title, a link, a clipboard write, a question the terminal would
        // answer (which would type into it), a mouse mode, a reset.
        for bad in [
            "\u{1b}]0;title\u{7}",
            "\u{1b}]8;;https://evil.example\u{1b}\\",
            "\u{1b}]52;c;aGk=\u{7}",
            "\u{1b}[6n",
            "\u{1b}[c",
            "\u{1b}[?1003h",
            "\u{1b}[?1049h",
            "\u{1b}c",
            "\u{1b}P+q544e\u{1b}\\",
        ] {
            assert_eq!(clean(&format!("a{bad}b")).as_deref(), Some("ab"), "{bad:?}");
        }
        // Cut short: nothing of it is left.
        assert_eq!(clean("a\u{1b}]0;half").as_deref(), Some("a"));
        assert_eq!(clean("a\u{1b}[12").as_deref(), Some("a"));
    }

    fn token() -> String {
        format!("gh{}_{}", "p", "a1B2c3D4e5".repeat(4))
    }

    #[test]
    fn a_secret_is_replaced_even_with_colours_inside_it() {
        let t = token();
        let split = format!("token {}\u{1b}[31m{}", &t[..12], &t[12..]);
        for l in [
            format!("token {t}"),
            split,
            format!("{}\r{}", &t[..9], &t[9..]),
        ] {
            let got = clean(&l).unwrap();
            assert!(!plain(&got).replace('\r', "").contains(&t[4..]), "{got}");
        }
    }

    #[test]
    fn a_private_key_leaves_no_line_behind() {
        let mut c = Cleaner::default();
        let lines = [
            "before",
            concat!("-----BEGIN RSA PRIVATE ", "KEY-----"),
            "MIIEpAIBAAKCAQEA",
            "short",
            concat!("-----END RSA PRIVATE ", "KEY-----"),
            "after",
        ];
        let got: Vec<String> = lines.iter().filter_map(|l| c.line(l)).collect();
        assert_eq!(got, ["before", "[PRIVATE_KEY]", "after"]);
    }

    fn live(f: &str, t: &str) -> String {
        format!("{LIVE_MARK}{}", serde_json::json!({"f": f, "t": t}))
    }

    #[test]
    fn a_check_script_shows_each_step_as_it_runs_and_not_the_reprint() {
        let script = "( npm ci && npm run build ) > /tmp/coderhelm-step-1.log 2>&1; ch_s1=$?\n\
                      ( npm test ) > /tmp/coderhelm-step-2.log 2>&1; ch_s2=$?\n";
        let mut b = BuildLog::of(script);
        let log = [
            "[Container] Running command set +e".to_string(),
            CHECKS_START.to_string(),
            live("coderhelm-step-1", "added 12 packages"),
            live("coderhelm-step-2", "1 failed"),
            "--- Tests failed (exit 1), last output ---".into(),
            "1 failed".into(),
            "CODERHELM_STEP 1 0".into(),
            format!("{CHECKS_END}1==="),
            "[Container] Phase complete".into(),
        ];
        let out = b.read(log.iter().map(String::as_str));
        assert_eq!(
            plain(&out),
            "$ npm ci && npm run build\nadded 12 packages\n$ npm test\n1 failed\n"
        );
        assert!(b.ended());
        assert_eq!(b.exit(), Some(1));
    }

    #[test]
    fn a_step_too_quick_to_follow_is_never_shown_twice_nor_lost() {
        let script = "( npm test ) > /tmp/coderhelm-step-1.log 2>&1; ch_s1=$?\n";
        // The reprint came first.
        let mut b = BuildLog::of(script);
        let l = live("coderhelm-step-1", "1 failed");
        let out = b.read([
            CHECKS_START,
            "1 failed",
            &l,
            "===CODERHELM_CHECKS_END exit=1===",
        ]);
        assert_eq!(plain(&out), "$ npm test\n1 failed\n");
        // No live line at all: what the script printed stands.
        let mut b = BuildLog::of(script);
        let out = b.read([
            CHECKS_START,
            "1 failed",
            "===CODERHELM_CHECKS_END exit=1===",
        ]);
        assert_eq!(out, "1 failed\n");
    }

    #[test]
    fn a_command_after_an_install_shows_both() {
        let script = "timeout 480 bash -c '{ npm ci ; } > /tmp/coderhelm-setup.log 2>&1 || { exit 1; }; npm run lint'";
        let mut b = BuildLog::of(script);
        let out = b.read([
            CHECKS_START,
            &live("coderhelm-setup", "added 12 packages"),
            "no problems",
            "CODERHELM_EGRESS_BLOCKED api.pay.example",
        ]);
        assert_eq!(
            plain(&out),
            "Installing first: npm ci\nadded 12 packages\nno problems\nThe team's network list refused api.pay.example.\n"
        );
        assert!(!b.ended());
    }

    #[tokio::test]
    async fn a_command_has_the_name_it_was_asked_by() {
        assert_eq!(shown("npm test"), "npm test");
        assert_eq!(title_of("( a ) > /tmp/coderhelm-step-1.log 2>&1; x=$?"), "");
        assert_eq!(
            title_of("printf x | base64 -d > /tmp/a.sh"),
            "a check script of CoderHelm's"
        );
        let got = shown_as("npm run lint", async { shown("timeout 480 bash -c '...'") }).await;
        assert_eq!(got, "npm run lint");
    }

    #[test]
    fn what_a_person_types_is_kept_without_its_secrets() {
        let t = token();
        let got = typed(&format!("export KEY={t}\rls\u{1b}[A\r"));
        assert!(!got.contains(&t[4..]), "{got}");
        assert!(got.ends_with("ls\n"), "{got}");
        assert_eq!(typed("npm te"), "npm te");
    }

    #[test]
    fn a_progress_line_keeps_its_last_state_or_goes_when_wiped() {
        let mut c = Cleaner::default();
        assert_eq!(c.line(" 10%\r 60%\r100% done").unwrap(), "100% done");
        assert_eq!(c.line(" 10%\r 60%\r").unwrap(), " 60%");
        assert_eq!(c.line(" 10%\r 60%\r\u{1b}[K"), None);
        // Drawn over is still in the text: hidden all the same.
        let over = c.line(&format!("{}\rok", token())).unwrap();
        assert!(!over.contains("a1B2"), "{over}");
    }

    #[test]
    fn a_secret_split_across_two_parts_of_the_log_is_hidden() {
        let t = token();
        let (a, b) = t.split_at(14);
        let mut log = BuildLog::of("npm test");
        let mut out = log.read(
            [format!("{CHECKS_START}\n"), format!("key {a}")]
                .iter()
                .map(String::as_str),
        );
        // The other half comes with a later read.
        out.push_str(
            &log.read(
                [format!("{b} end\n"), "next\n".into()]
                    .iter()
                    .map(String::as_str),
            ),
        );
        assert!(!out.contains(a) && !out.contains(b), "{out}");
        assert!(out.contains("end\nnext\n"), "{out}");
    }

    #[test]
    fn a_private_key_stays_hidden_while_another_step_prints() {
        let live =
            |f: &str, t: &str| format!("{LIVE_MARK}{}\n", serde_json::json!({ "f": f, "t": t }));
        let begin = ["-----BEGIN RSA PRIV", "ATE KEY-----"].concat();
        let end = ["-----END RSA PRIV", "ATE KEY-----"].concat();
        let lines = [
            format!("{CHECKS_START}\n"),
            live("coderhelm-step-1", &begin),
            live("coderhelm-step-1", "FERNWAYKEYBODYONE"),
            live("coderhelm-step-2", "lint ok"),
            live("coderhelm-step-1", "FERNWAYKEYBODYTWO"),
            live("coderhelm-step-1", &end),
            live("coderhelm-step-1", "after"),
        ];
        let out = BuildLog::of("x").read(lines.iter().map(String::as_str));
        assert!(!out.contains("FERNWAYKEYBODY"), "{out}");
        assert!(out.contains("lint ok") && out.contains("after"), "{out}");
    }

    /// The watch itself, with a step that writes a secret in two halves.
    #[test]
    fn the_watch_hands_over_whole_lines_only() {
        let dir = std::env::temp_dir().join(format!("ch-live-{}", new_id(1)));
        std::fs::create_dir_all(&dir).unwrap();
        let t = token();
        let (a, b) = t.split_at(14);
        let log = dir.join("coderhelm-step-1.log");
        let ran = std::process::Command::new("python3")
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/src/agent_policy/quiet_watch.py"
            ))
            .env("CODERHELM_LIVE_LOGS", dir.join("coderhelm*.log"))
            .env(
                "CHECKS_CMD",
                format!(
                    "printf 'key {a}' > '{0}'; sleep 3; printf '{b} end\\n' >> '{0}'",
                    log.display()
                ),
            )
            .output()
            .expect("python3 runs");
        let _ = std::fs::remove_dir_all(&dir);
        let printed = format!("{CHECKS_START}\n{}", String::from_utf8_lossy(&ran.stdout));
        assert_eq!(printed.matches(LIVE_MARK).count(), 1, "{printed}");
        let shown = BuildLog::of("x").read(printed.split_inclusive('\n'));
        assert!(shown.contains(" end"), "{shown}");
        assert!(!shown.contains(a) && !shown.contains(b), "{shown}");
    }

    #[test]
    fn a_command_never_clears_what_others_printed() {
        let dev_server = "\u{1b}[2J\u{1b}[3J\u{1b}[H\u{1b}[32mready\u{1b}[0m\u{1b}[J";
        assert_eq!(drawing_only(dev_server), "\u{1b}[32mready\u{1b}[0m\u{1b}[J");
    }

    #[test]
    fn nothing_before_the_command_is_shown() {
        // The build prints its own script first, links and all.
        let mut b = BuildLog::of("npm test");
        assert_eq!(
            b.read(["curl https://bucket.example/?X-Amz-Signature=abc"]),
            ""
        );
    }

    #[test]
    fn output_past_the_limit_is_said_once() {
        let mut b = BuildLog::of("npm test");
        b.read([CHECKS_START]);
        let long = "x".repeat(1000);
        let out = b.read(std::iter::repeat_n(long.as_str(), 400));
        assert!(out.len() < MAX_COMMAND_BYTES + 200);
        assert_eq!(out.matches("is not shown here").count(), 1);
    }

    #[test]
    fn ids_sort_by_time_and_only_ids_are_taken() {
        let (a, b) = (new_id(1_000), new_id(2_000));
        assert!(a < b && valid_id(&a) && valid_id(&b));
        assert!(!valid_id("") && !valid_id("1-2-3") && !valid_id(&format!("{a}#")));
        assert!(overlap(&new_id(1_800_000_000_000)) < new_id(1_800_000_000_000 - 4_000));
        assert!(overlap(&new_id(1_800_000_000_000)) > new_id(1_800_000_000_000 - 6_000));
    }

    #[test]
    fn long_text_is_cut_at_lines() {
        let line = format!("{}\n", "é".repeat(100));
        let text = line.repeat(1000);
        let p = parts(&text);
        assert!(p.len() > 1 && p.iter().all(|x| x.len() <= MAX_PIECE_BYTES));
        assert!(p.iter().all(|x| x.ends_with('\n')));
        assert_eq!(p.concat(), text);
        assert_eq!(parts(""), [""]);
    }
}
