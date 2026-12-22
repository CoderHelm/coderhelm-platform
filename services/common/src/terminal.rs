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
//! shapes are replaced ([`hide`], also inside base64 and hex), every secret
//! the command was given is replaced by its value ([`Given`]), a private
//! key's lines are dropped, and only control sequences that draw text
//! (colours, cursor moves, erasing) are left. Titles, links, clipboard writes and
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
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Kind::Start => "start",
            Kind::Out => "out",
            Kind::End => "end",
            Kind::Note => "note",
        }
    }
    fn parse(s: &str) -> Option<Kind> {
        Some(match s {
            "start" => Kind::Start,
            "out" => Kind::Out,
            "end" => Kind::End,
            "note" => Kind::Note,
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

/// `text` with every credential shape CoderHelm knows replaced, in plain
/// text, base64 or hex. A value of no known shape isn't found.
pub fn hide(text: &str) -> String {
    hide_encoded(&hide_plain(text))
}

fn hide_plain(text: &str) -> String {
    use regex::Regex;
    use std::sync::LazyLock;
    // The shapes the two shared scrubbers don't have.
    static MORE: LazyLock<Vec<(Regex, &'static str)>> = LazyLock::new(|| {
        [
            (r"npm_[A-Za-z0-9]{30,}", "[redacted]"),
            (r"(?:sk|rk)_(?:live|test)_[A-Za-z0-9]{16,}", "[redacted]"),
            (r"sk-[a-z]+-[A-Za-z0-9_-]{16,}", "[redacted]"),
            (r"xapp-[A-Za-z0-9-]{10,}", "[redacted]"),
            (
                r"hooks\.slack\.com/(?:services|workflows)/[A-Za-z0-9/_-]+",
                "[redacted]",
            ),
            (r"SG\.[A-Za-z0-9_-]{16,}\.[A-Za-z0-9_-]{16,}", "[redacted]"),
            (
                r"(?i)(x-amz-(?:signature|credential|security-token)=)[^&\s]+",
                "${1}[redacted]",
            ),
            (r"(?i)(\b_auth\s*=\s*)\S+", "${1}[redacted]"),
            // A token in place of the user in an address.
            (r"(://)[^/\s:@\[]{16,}@", "${1}[redacted]@"),
        ]
        .into_iter()
        .map(|(p, with)| (Regex::new(p).expect("valid pattern"), with))
        .collect()
    });
    let mut out = crate::agent_log::redact_text(text);
    for (re, with) in MORE.iter() {
        out = re.replace_all(&out, *with).into_owned();
    }
    crate::log_findings::scrub(&out)
}

/// The secrets a command was given, hidden by their exact value whatever
/// they look like: as they are, and in base64, hex, JSON and a web address.
/// Lives where the command is started, never in what serves the terminal.
#[derive(Clone, Default)]
pub struct Given {
    /// Longest first, so one inside another leaves nothing of it.
    forms: std::sync::Arc<Vec<String>>,
}

/// Never the values: this can end up in a log.
impl std::fmt::Debug for Given {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Given({} forms)", self.forms.len())
    }
}

/// The shortest value hidden: a shorter one would take ordinary words with
/// it.
const MIN_GIVEN: usize = 8;

impl Given {
    pub fn of<'a>(values: impl IntoIterator<Item = &'a str>) -> Self {
        let mut forms = std::collections::BTreeSet::new();
        for v in values {
            let v = v.trim();
            add_forms(v, &mut forms);
            v.lines().for_each(|l| add_forms(l.trim(), &mut forms));
            // An address with a secret in it: that part by itself too.
            let Ok(u) = url::Url::parse(v) else { continue };
            if let Some(p) = u.password() {
                add_forms(p, &mut forms);
                add_forms(&urlencoding::decode(p).unwrap_or_default(), &mut forms);
            }
            // Long enough to be a signature or a key, not a setting.
            for (_, q) in u.query_pairs().filter(|(_, q)| q.len() >= 20) {
                add_forms(&q, &mut forms);
            }
        }
        let mut forms: Vec<String> = forms.into_iter().collect();
        forms.sort_by_key(|f| std::cmp::Reverse(f.len()));
        Self {
            forms: std::sync::Arc::new(forms),
        }
    }

    pub fn hide(&self, text: &str) -> String {
        let mut out = text.to_string();
        for f in self.forms.iter() {
            if out.contains(f.as_str()) {
                out = out.replace(f.as_str(), "[redacted]");
            }
        }
        out
    }
}

/// Every form of one value that is looked for.
fn add_forms(value: &str, out: &mut std::collections::BTreeSet<String>) {
    use base64::engine::general_purpose::STANDARD;
    use base64::Engine;
    if value.chars().count() < MIN_GIVEN {
        return;
    }
    out.insert(value.to_string());
    let json = serde_json::Value::from(value).to_string();
    out.insert(json[1..json.len() - 1].to_string());
    let web = urlencoding::encode(value).into_owned();
    // The same with small letters in its codes ("%2f").
    let mut small = String::with_capacity(web.len());
    let mut code = 0;
    for c in web.chars() {
        small.push(if code > 0 { c.to_ascii_lowercase() } else { c });
        code = if c == '%' { 2 } else { code.max(1) - 1 };
    }
    out.insert(web);
    out.insert(small);
    let hex: String = value.bytes().map(|b| format!("{b:02x}")).collect();
    out.insert(hex.to_uppercase());
    out.insert(hex);
    // Base64 reads three bytes at a time: for each place the value can
    // start at, the part that doesn't depend on what stands around it.
    for before in 0..3 {
        let mut bytes = vec![0; before];
        bytes.extend_from_slice(value.as_bytes());
        let whole = bytes.len() / 3 * 3;
        let text = STANDARD.encode(&bytes[..whole]);
        let own = &text[if before == 0 { 0 } else { 4 }..];
        if own.len() >= MIN_GIVEN {
            out.insert(own.replace('+', "-").replace('/', "_"));
            out.insert(own.to_string());
        }
    }
}

/// The shortest run of letters looked into: a token of 18 characters.
const MIN_ENCODED: usize = 24;

/// Every run of base64 or hex that reads as text with a secret in it,
/// replaced whole.
fn hide_encoded(text: &str) -> String {
    let in_run = |c: char| c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '-' | '_');
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(in_run) {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        let end = rest.find(|c: char| !in_run(c)).unwrap_or(rest.len());
        let (run, after) = rest.split_at(end);
        if run.len() >= MIN_ENCODED && encodes_secret(run) {
            out.push_str("[encoded secret]");
            rest = after.trim_start_matches('=');
        } else {
            out.push_str(run);
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

fn encodes_secret(run: &str) -> bool {
    let hex: Option<Vec<u8>> = run
        .bytes()
        .map(|b| (b as char).to_digit(16).map(|d| d as u8))
        .collect();
    if let Some(d) = hex {
        // Printed from the first digit of a byte, or from its second.
        let read =
            |d: &[u8]| -> Vec<u8> { d.chunks_exact(2).map(|p| (p[0] << 4) | p[1]).collect() };
        return reads_as_secret(&read(&d)) || reads_as_secret(&read(&d[1..]));
    }
    // What stands right before the encoded text can be part of the run.
    (0..4).any(|from| reads_as_secret(&from_base64(&run.as_bytes()[from..])))
}

/// Base64 in either alphabet, to its last whole byte.
fn from_base64(run: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(run.len() * 3 / 4);
    let (mut held, mut bits) = (0u32, 0);
    for b in run {
        let six = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' | b'-' => 62,
            _ => 63,
        };
        held = ((held << 6) | u32::from(six)) & 0xffff;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((held >> bits) as u8);
        }
    }
    out
}

/// Whether the readable parts of `bytes` hold a secret.
fn reads_as_secret(bytes: &[u8]) -> bool {
    bytes
        .split(|b| !matches!(b, b' '..=b'~' | b'\t'))
        .filter(|part| part.len() >= 16)
        .filter_map(|part| std::str::from_utf8(part).ok())
        .any(|part| is_key_start(part) || hide_plain(part) != part)
}

/// A full row of base64 as the usual tools wrap it. A secret can go over from
/// one row to the next, so none of such a text is shown.
fn encoded_row(line: &str) -> bool {
    matches!(line.len(), 64 | 76)
        && line
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'))
        && line.bytes().any(|b| b.is_ascii_lowercase())
        && line.bytes().any(|b| b.is_ascii_uppercase())
}

/// Whether a line can belong to a private key's body: its letters, with or
/// without a line number or a time before them, or one of the two headers
/// an encrypted key has.
fn key_line(line: &str) -> bool {
    let of_key = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'=');
    let plain = plain(line);
    let p = plain
        .trim()
        .trim_start_matches(|c: char| c.is_ascii_digit() || " \t:|>+-".contains(c));
    p.starts_with("Proc-Type:")
        || p.starts_with("DEK-Info:")
        || p.bytes().all(of_key)
        || p.as_bytes()
            .split(|b| !of_key(*b))
            .any(|run| run.len() >= 40)
}

/// Output made safe to keep and show, line by line. Holds whether the
/// output is inside a private key or a wrapped text in base64, so its lines
/// are dropped to the end.
#[derive(Debug, Default)]
pub struct Cleaner {
    in_key: bool,
    /// The width of the rows of the encoded text the output is inside.
    rows: Option<usize>,
    given: Given,
}

impl Cleaner {
    /// One that also hides the secrets the command was given.
    pub fn hiding(given: Given) -> Self {
        Self {
            given,
            ..Self::default()
        }
    }

    fn hide(&self, text: &str) -> String {
        hide(&self.given.hide(text))
    }

    /// One line (without its newline), or `None` when the whole line is
    /// left out. A line that held a secret loses its colours with it: the
    /// secret is looked for in the text as a person would read it, so a
    /// colour code in the middle never hides one.
    pub fn line(&mut self, raw: &str) -> Option<String> {
        let plain = plain(raw);
        if self.in_key {
            if plain.contains("-----END") {
                self.in_key = false;
                return None;
            }
            // Only the header was printed, or the key was cut short.
            self.in_key = key_line(&plain);
            if self.in_key {
                return None;
            }
        }
        if is_key_start(&plain) {
            // A key printed on one line ends where it starts.
            self.in_key = !plain.contains("-----END");
            return Some("[PRIVATE_KEY]".to_string());
        }
        let row = plain.trim_end();
        if let Some(width) = self.rows {
            let letters = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'=');
            let goes_on = !row.is_empty() && row.len() <= width && row.bytes().all(letters);
            // A shorter row is its last one.
            self.rows = (goes_on && row.len() == width).then_some(width);
            if goes_on {
                return None;
            }
        }
        if encoded_row(row) {
            self.rows = Some(row.len());
            return Some("[encoded text, not shown]".to_string());
        }
        let hidden = self.hide(&plain);
        if hidden != plain {
            return Some(hidden);
        }
        // Nothing found in what is read; a carriage return or a backspace can
        // still have drawn over part of a secret, which is still in the text.
        let joined: String = plain.chars().filter(|c| !c.is_control()).collect();
        for other in [joined, rubbed_out(raw)] {
            if other == plain {
                continue;
            }
            let hidden = self.hide(&other);
            if hidden != other {
                return Some(hidden);
            }
        }
        last_drawn(&drawing_only(raw))
    }
}

/// The text as backspaces leave it on the screen.
fn rubbed_out(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for c in drawn(raw, true).chars() {
        if c == '\u{8}' {
            out.pop();
        } else if !c.is_control() {
            out.push(c);
        }
    }
    out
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
    drawn(raw, false)
}

fn drawn(raw: &str, backspaces: bool) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut it = raw.chars().peekable();
    while let Some(c) = it.next() {
        match c {
            '\u{1b}' => {
                read_seq(&mut it);
            }
            '\t' | '\r' | '\n' => out.push(c),
            '\u{8}' if backspaces => out.push(c),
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
    given: Given,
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

    /// The secrets the build was given, once they are known: before the
    /// first line is read.
    pub fn hiding(&mut self, given: Given) {
        self.cleaners.clear();
        self.given = given;
    }

    /// What CoderHelm itself says about the build, on one line.
    pub fn said(&self, text: &str) -> String {
        label(&self.given.hide(text))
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
        let cleaner = self
            .cleaners
            .entry(from.to_string())
            .or_insert_with(|| Cleaner::hiding(self.given.clone()));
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
    let s = hide(&one);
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

    fn base64(text: &str) -> String {
        use base64::Engine;
        base64::engine::general_purpose::STANDARD.encode(text)
    }

    #[test]
    fn known_shapes_are_hidden_wherever_they_stand() {
        let body = "a1B2c3D4e5".repeat(4);
        for (before, after) in [
            ("github_pat_", ""),
            ("ghs_", ""),
            ("npm_", ""),
            ("sk_live_", ""),
            ("sk-proj-", ""),
            ("sk-ant-", ""),
            ("xapp-1-", ""),
            ("https://hooks.slack.com/services/T0/B0/", ""),
            ("https://", "@git.fernway.example/shop"),
            ("https://dana:", "@git.fernway.example/shop"),
            ("https://files.example/x?X-Amz-Signature=", "&x=1"),
            ("//registry.example/:_auth=", ""),
            ("DATABASE_PASSWORD=", ""),
        ] {
            let l = format!("got {before}{body}{after} ok");
            let got = clean(&l).unwrap();
            assert!(!got.contains(&body[..20]), "{l}: {got}");
            assert!(got.starts_with("got ") && got.ends_with(" ok"), "{got}");
            assert_eq!(hide(&got), got, "hiding twice changes nothing");
        }
        for fine in [
            "added 12 packages in 3s",
            "src/app/checkout/BasketSummaryPanel/index.test.ts",
            "integrity sha512-RkMzuJvCF5wOWXlVN3p2aPPMSmZlVpvS0dGkLzkBxSnNpOqVXrRm8d1XQe7tYd5kQ==",
            "https://github.com/fernway/shop/pull/42",
        ] {
            assert_eq!(clean(fine).as_deref(), Some(fine));
        }
    }

    #[test]
    fn a_secret_in_base64_or_hex_is_hidden() {
        let t = token();
        let hex: String = t.bytes().map(|b| format!("{b:02x}")).collect();
        let cut = base64(&format!("user:{t}\n"));
        let coloured = format!("{}\u{1b}[31m{}", &cut[..30], &cut[30..]);
        for l in [
            base64(&t),
            format!("B64={}", base64(&t)),
            format!("abc{}", base64(&t)),
            cut,
            coloured,
            base64(&format!("{{\"note\":\"\u{1}\",\"key\":\"{t}\"}}")),
            hex.clone(),
            hex.to_uppercase(),
            format!("0{hex}"),
        ] {
            let got = clean(&l).unwrap();
            assert!(got.contains("[encoded secret]"), "{l}: {got}");
            assert!(got.len() < 60, "{got}");
        }
        let fine = base64("Fernway sells ferns, baskets and pots.");
        assert_eq!(clean(&fine), Some(fine.clone()));
    }

    #[test]
    fn a_wrapped_text_in_base64_shows_none_of_its_rows() {
        let text = format!("{}{}{}", "x".repeat(40), token(), "y".repeat(60));
        let all = base64(&text);
        for width in [64, 76] {
            let mut c = Cleaner::default();
            let mut got: Vec<String> = Vec::new();
            for row in all.as_bytes().chunks(width) {
                got.extend(c.line(std::str::from_utf8(row).unwrap()));
            }
            got.extend(c.line("3 passed"));
            assert_eq!(got, ["[encoded text, not shown]", "3 passed"]);
        }
    }

    #[test]
    fn a_secret_the_command_was_given_is_hidden_in_any_form() {
        // No shape anybody knows, an accent, and signs each form changes.
        let v = "fern\u{e9} basket/7+\"q";
        let small = urlencoding::encode(v)
            .replace("%C3%A9", "%c3%a9")
            .replace("%2F", "%2f")
            .replace("%2B", "%2b");
        let hex: String = v.bytes().map(|b| format!("{b:02x}")).collect();
        let mut c = Cleaner::hiding(Given::of([v]));
        for form in [
            v.to_string(),
            v.replace('"', "\\\""),
            urlencoding::encode(v).into_owned(),
            small,
            hex.to_uppercase(),
            hex,
            format!("{}\u{1b}[31m{}", &v[..4], &v[4..]),
            format!("{}\r{}", &v[..4], &v[4..]),
        ] {
            let got = c.line(&format!("a {form} b")).unwrap();
            assert_eq!(got, "a [redacted] b", "{form}");
        }
        // In base64, wherever it starts in what was encoded.
        for before in ["", "x", "xy", "xyz"] {
            let all = base64(&format!("{before}{v}"));
            let got = c.line(&all).unwrap();
            assert!(got.contains("[redacted]"), "{before}: {got}");
            assert!(got.len() < "[redacted]".len() + 10, "{before}: {got}");
        }
        assert!(!format!("{c:?}").contains("basket"), "{c:?}");
    }

    #[test]
    fn the_secret_part_of_an_address_is_hidden_by_itself() {
        let g = Given::of([
            "postgres://shop:fern%2Fbasket@db.fernway.example/shop",
            "https://files.fernway.example/x?part=1&sign=fernsignature0123456789",
        ]);
        for part in ["fern/basket", "fern%2Fbasket", "fernsignature0123456789"] {
            assert_eq!(g.hide(&format!("is {part}.")), "is [redacted].");
        }
        let fine = "part 1 of the shop at files.fernway.example";
        assert_eq!(g.hide(fine), fine);
        // Too short to be told from a word.
        assert_eq!(Given::of(["shop", " ", ""]).hide("the shop"), "the shop");
    }

    #[test]
    fn a_build_hides_what_it_was_given_in_every_step() {
        let mut log = BuildLog::of("npm test");
        log.hiding(Given::of(["fern basket seven"]));
        let one = live("coderhelm-step-1", "one fern basket seven");
        let out = log.read([
            format!("{CHECKS_START}\n").as_str(),
            "two fern bas",
            "ket seven\n",
            &format!("{one}\n"),
        ]);
        assert_eq!(out, "two [redacted]\none [redacted]\n");
        assert_eq!(log.said("no fern basket seven"), "no [redacted]");
    }

    #[test]
    fn a_secret_typed_over_with_backspaces_is_hidden() {
        let t = token();
        let l = format!("ghX\u{8}{} ok", &t[2..]);
        let got = clean(&l).unwrap();
        assert!(!got.contains(&t[6..]) && got.ends_with(" ok"), "{got}");
    }

    #[test]
    fn a_numbered_key_stays_hidden_and_a_lone_header_hides_nothing_else() {
        let begin = concat!("-----BEGIN RSA PRIVATE ", "KEY-----");
        let row = "FERNWAYkeyBODY0123456789abcdefFERNWAY0123456789+/abcdefFERNWAY01";
        let mut c = Cleaner::default();
        let lines = [
            format!("     1\t{begin}"),
            format!("     2\t{row}"),
            format!("config.ts:3:{row}"),
            format!("2026-01-02T10:00:00Z {row}"),
            "     5\tFERNWAYend==".into(),
            "3 tests passed".into(),
        ];
        let got: Vec<String> = lines.iter().filter_map(|l| c.line(l)).collect();
        assert_eq!(got, ["[PRIVATE_KEY]", "3 tests passed"]);
    }

    #[test]
    fn a_commands_own_name_shows_no_secret() {
        let begin = concat!("-----BEGIN RSA PRIVATE ", "KEY-----");
        let end = concat!("-----END RSA PRIVATE ", "KEY-----");
        let t = token();
        for cmd in [
            format!("curl -H 'Authorization: Bearer {t}' https://api.fernway.example"),
            format!("echo {} | base64 -d", base64(&t)),
            format!("cat > k <<E\n{begin}\nFERNWAYBODY\nFERNWAYBODY\n{end}\nE"),
            format!("echo '{begin}\nFERNWAYBODY"),
        ] {
            let got = label(&cmd);
            assert!(
                !got.contains("a1B2c3D4") && !got.contains("FERNWAY"),
                "{got}"
            );
            assert!(!got.contains(&base64(&t)[..20]), "{got}");
        }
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
