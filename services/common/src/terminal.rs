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

/// Whether `row` belongs to a wrapped text in base64: its first row, or one
/// that goes on. `rows` is the width of the rows the output is inside.
fn next_row(rows: &mut Option<usize>, row: &str) -> Option<RowOf> {
    if let Some(width) = *rows {
        let goes_on = !row.is_empty() && row.len() <= width && row.bytes().all(in_base64);
        // A shorter row is its last one.
        *rows = (goes_on && row.len() == width).then_some(width);
        if goes_on {
            return Some(RowOf::GoesOn);
        }
    }
    if encoded_row(row) {
        *rows = Some(row.len());
        return Some(RowOf::First);
    }
    None
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowOf {
    First,
    GoesOn,
}

/// What stands for such a text.
const ENCODED: &str = "[encoded text, not shown]";

/// Whether a line can belong to a private key's body: its letters, with or
/// without a line number or a time before them, or one of the two headers
/// an encrypted key has.
fn key_line(line: &str) -> bool {
    let plain = plain(line);
    let p = plain
        .trim()
        .trim_start_matches(|c: char| c.is_ascii_digit() || " \t:|>+-".contains(c));
    p.starts_with("Proc-Type:")
        || p.starts_with("DEK-Info:")
        || p.bytes().all(in_base64)
        || p.as_bytes()
            .split(|b| !in_base64(*b))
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
        match next_row(&mut self.rows, plain.trim_end()) {
            Some(RowOf::First) => return Some(ENCODED.to_string()),
            Some(RowOf::GoesOn) => return None,
            None => {}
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

/// The screen of a machine a person holds, safe to send on as it is printed:
/// the bytes of its terminal in, text for the page's terminal out.
///
/// A line is looked through whole when it ends, before any of what is new in
/// it is sent. A line still being written (a prompt, what is typed, a program
/// that draws the whole screen) is sent once nothing more came for a moment
/// ([`LiveScreen::quiet`]). So a secret printed in one go never leaves, and
/// one that comes slowly, key by key, is taken off the line once it can be
/// known, with the rest of it never sent.
#[derive(Debug, Default)]
pub struct LiveScreen {
    /// The end of a character cut in two.
    half: Vec<u8>,
    /// The line being written, and how much of it was sent.
    line: String,
    sent: usize,
    /// Where the line starts in all the terminal printed.
    start: u64,
    /// The last thing was a secret: what goes on without a break is part of
    /// it.
    masked: bool,
    /// Inside a private key printed line by line.
    in_key: bool,
    /// A key started in this line, which a program draws row by row.
    drawn_key: bool,
    /// What is read starts in the middle of a line.
    cut: bool,
    /// The width of the rows of the encoded text the output is inside.
    rows: Option<usize>,
}

/// The longest line looked through in one piece. A program that draws the
/// whole screen never ends its line.
const MAX_LIVE_LINE: usize = 64 * 1024;
/// How much of such a line is kept to look through with what comes next.
const LINE_BEFORE: usize = 4 * 1024;

impl LiveScreen {
    /// A screen read from byte `at` on, the first one the machine still has.
    /// Whatever it is in the middle of there (a line, a key) isn't sent.
    pub fn from(at: u64) -> Self {
        Self {
            start: at,
            cut: at > 0,
            in_key: at > 0,
            ..Self::default()
        }
    }

    /// Where a page that connects again reads on from: the start of the
    /// line being written, which it draws again.
    pub fn place(&self) -> u64 {
        self.start
    }

    /// Goes past what a page already has. It is still looked through, so a
    /// place in the middle of a secret or a key shows nothing of it.
    pub fn skip(&mut self, bytes: &[u8]) {
        self.read(bytes);
        self.sent = self.line.len();
    }

    /// What can be sent of what was just printed: the lines that ended.
    pub fn read(&mut self, bytes: &[u8]) -> String {
        self.half.extend_from_slice(bytes);
        let mut out = String::new();
        for part in self.decode().split_inclusive('\n') {
            let part = self.after_secret(part);
            self.line.push_str(part);
            if part.ends_with('\n') {
                self.end(&mut out);
            } else if self.line.len() > MAX_LIVE_LINE {
                out.push_str(&self.quiet());
                self.shorten();
            }
        }
        out
    }

    /// Nothing more came for a moment: the line so far.
    pub fn quiet(&mut self) -> String {
        if self.cut || self.sent >= self.line.len() {
            return String::new();
        }
        if self.in_key {
            if key_line(&self.line) {
                return String::new();
            }
            self.in_key = false;
        }
        if self.rows.is_some() && plain(&self.line).trim_end().bytes().all(in_base64) {
            return String::new();
        }
        let to = whole_sequences(&self.line);
        if to <= self.sent {
            return String::new();
        }
        let (out, hid) = self.shown(to);
        self.sent = to;
        if hid {
            // Only what goes on without a break belongs to the secret.
            self.masked = true;
            self.start += to as u64;
            self.line.drain(..to);
            self.sent = 0;
        }
        out
    }

    /// The whole characters read so far. A byte that is no character becomes
    /// one of the same length, so places in the text are places in the bytes.
    fn decode(&mut self) -> String {
        let bytes = std::mem::take(&mut self.half);
        let mut text = String::with_capacity(bytes.len());
        let mut rest = &bytes[..];
        loop {
            match std::str::from_utf8(rest) {
                Ok(t) => {
                    text.push_str(t);
                    return text;
                }
                Err(e) => {
                    let (good, bad) = rest.split_at(e.valid_up_to());
                    text.push_str(&String::from_utf8_lossy(good));
                    let Some(n) = e.error_len() else {
                        // Cut in two at the end: the rest is still to come.
                        self.half = bad.to_vec();
                        return text;
                    };
                    text.extend(std::iter::repeat_n('?', n));
                    rest = &bad[n..];
                }
            }
        }
    }

    /// `part` without what still belongs to a secret taken off the line.
    fn after_secret<'a>(&mut self, part: &'a str) -> &'a str {
        if !self.masked {
            return part;
        }
        let end = part.find(|c: char| c.is_whitespace() || c.is_control());
        let at = end.unwrap_or(part.len());
        self.masked = end.is_none();
        self.start += at as u64;
        &part[at..]
    }

    /// What to send of the line from `sent` to `to`, and whether a secret
    /// was left out of it.
    fn shown(&mut self, to: usize) -> (String, bool) {
        let line = &self.line[..to];
        let read = as_read(line);
        let begins = read.rfind("-----BEGIN ").filter(|_| is_key_start(&read));
        let key = self.drawn_key || begins.is_some();
        self.drawn_key = key && read.rfind("-----END").is_none_or(|e| Some(e) < begins);
        let fresh = &line[self.sent..];
        if !key && !holds_secret(line) {
            return (screen_only(fresh), false);
        }
        // Its own place on the screen stays, when the secret is all in here.
        let masked = mask_runs(fresh, key);
        let whole = format!("{}{masked}", &line[..self.sent]);
        if !holds_secret(&whole) {
            let hid = masked != fresh;
            return (screen_only(&masked), hid);
        }
        let safe = plain(&mask_runs(line, key)).replace(['\r', '\n'], "");
        let safe = hide(&safe);
        (format!("\r\u{1b}[2K{safe}"), true)
    }

    fn end(&mut self, out: &mut String) {
        let len = self.line.len();
        let text = self.line.trim_end_matches(['\r', '\n']).len();
        if self.cut {
            self.cut = false;
        } else if self.in_key && key_line(&self.line[..text]) {
            // Nothing of a key's lines is sent.
        } else if let Some(row) = next_row(&mut self.rows, plain(&self.line[..text]).trim_end()) {
            if self.sent > 0 {
                out.push_str("\r\u{1b}[2K");
            }
            if row == RowOf::First {
                out.push_str(ENCODED);
                out.push_str(&self.line[text..]);
            }
        } else {
            if self.sent < text {
                out.push_str(&self.shown(text).0);
            }
            out.push_str(&self.line[self.sent.max(text)..]);
            // A key that started in this line goes on in the next ones.
            let read = plain(&self.line[..text]);
            self.in_key = if is_key_start(&read) {
                !read.contains("-----END")
            } else {
                self.drawn_key
            };
        }
        self.start += len as u64;
        self.line.clear();
        self.sent = 0;
        self.drawn_key = false;
    }

    fn shorten(&mut self) {
        let mut from = self.line.len().saturating_sub(LINE_BEFORE);
        while !self.line.is_char_boundary(from) {
            from += 1;
        }
        // What wasn't sent (a sequence never finished) is given up with it.
        self.line.drain(..from);
        self.start += from as u64;
        self.sent = self.line.len();
    }
}

/// How far a held machine's output was kept, and what it was inside of.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct Kept {
    pub at: u64,
    in_key: bool,
    rows: Option<usize>,
    /// A program that uses the whole screen (an editor) is open.
    full: bool,
}

/// What to keep of a held machine's output `bytes`, printed from byte `from`
/// on, for a person who reads the run later: its whole lines without
/// secrets, and one line in place of a program that drew the whole screen.
/// `last` takes the line still being written too.
pub fn keep_screen(kept: &mut Kept, from: u64, bytes: &[u8], last: bool) -> String {
    let whole = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
    // An editor may never end its line.
    let all = last || bytes.len() - whole > MAX_LIVE_LINE;
    let to = if all { bytes.len() } else { whole };
    // Some was printed and gone before it was read: in the middle of a line.
    let cut = from > kept.at;
    if cut {
        kept.in_key = true;
    }
    kept.at = from + to as u64;
    let mut out = String::new();
    for raw in String::from_utf8_lossy(&bytes[..to])
        .split_inclusive('\n')
        .skip(usize::from(cut))
    {
        let closes = raw.rfind("\u{1b}[?1049l");
        if let Some(opens) = raw.rfind("\u{1b}[?1049h") {
            if !kept.full {
                out.push_str("(a program that used the whole screen)\n");
            }
            kept.full = closes.is_none_or(|c| c < opens);
            continue;
        }
        if kept.full {
            kept.full = closes.is_none();
            continue;
        }
        let text = raw.trim_end_matches(['\r', '\n']);
        let mut cleaner = Cleaner {
            in_key: kept.in_key && key_line(text),
            rows: kept.rows,
            // A held machine is given no secret (`machine::Start`).
            given: Given::default(),
        };
        if let Some(l) = cleaner.line(text) {
            out.push_str(&l);
            out.push('\n');
        }
        kept.in_key = cleaner.in_key;
        kept.rows = cleaner.rows;
    }
    out
}

fn in_base64(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'=')
}

/// The text as a person reads it on the screen: going somewhere else on it
/// is a break, a colour in the middle of a word isn't.
fn as_read(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut it = raw.chars().peekable();
    while let Some(c) = it.next() {
        match c {
            '\u{1b}' => {
                if let Seq::Csi(_, 'A'..='H' | 'd' | 'e' | 'f' | '`' | 'J') = read_seq(&mut it) {
                    out.push('\n');
                }
            }
            '\t' | '\r' | '\n' => out.push(c),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out
}

/// Whether the line holds something never shown, also when it goes on past
/// the edge of the screen (the shell returns there and goes on).
fn holds_secret(raw: &str) -> bool {
    let read = as_read(raw);
    if hide(&read) != read {
        return true;
    }
    let joined = read.replace(" \r", "").replace('\r', "");
    joined != read && hide(&joined) != joined
}

/// `raw` with its secrets masked where they stand, each run of text between
/// two sequences by itself. In a private key, every long run of its letters.
fn mask_runs(raw: &str, key: bool) -> String {
    let mask = |run: &str, out: &mut String| {
        let run = hide(run);
        if key {
            for word in run.split_inclusive(|c: char| !c.is_ascii() || !in_base64(c as u8)) {
                if word.len() > 16 {
                    out.push_str("[PRIVATE_KEY]");
                    out.extend(word.chars().last().filter(|c| !c.is_ascii_alphanumeric()));
                } else {
                    out.push_str(word);
                }
            }
        } else {
            out.push_str(&run);
        }
    };
    let mut out = String::with_capacity(raw.len());
    let mut run = String::new();
    let mut it = raw.chars().peekable();
    while let Some(c) = it.next() {
        if c != '\u{1b}' {
            run.push(c);
            continue;
        }
        mask(&std::mem::take(&mut run), &mut out);
        // The keypad and cursor keys' two-character sequences pass as they
        // are; `screen_only` decides about them.
        if let Some(k @ ('7' | '8' | '=' | '>' | 'M')) = it.peek().copied() {
            it.next();
            out.extend(['\u{1b}', k]);
        } else if let Seq::Csi(p, last) = read_seq(&mut it) {
            out.push_str(&format!("\u{1b}[{p}{last}"));
        }
    }
    mask(&run, &mut out);
    out
}

/// How far `text` goes without an escape sequence cut short at its end.
fn whole_sequences(text: &str) -> usize {
    let Some(at) = text.rfind('\u{1b}') else {
        return text.len();
    };
    let rest = &text[at + 1..];
    let ended = match rest.chars().next() {
        None => false,
        Some('[') => rest[1..]
            .chars()
            .any(|c| ('\u{40}'..='\u{7e}').contains(&c)),
        Some(']' | 'P' | 'X' | '^' | '_') => rest.contains(['\u{7}', '\u{9c}']),
        Some('(' | ')' | '*' | '+' | '#' | ' ' | '%') => rest.chars().nth(1).is_some(),
        Some(_) => true,
    };
    if ended {
        text.len()
    } else {
        at
    }
}

/// What a person's own terminal may draw: unlike [`drawing_only`], going
/// anywhere on the screen and clearing it (an editor does), but still no
/// title, link, clipboard write, or question the page's terminal would
/// answer into the machine.
fn screen_only(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut it = raw.chars().peekable();
    while let Some(c) = it.next() {
        match c {
            '\u{1b}' => {
                // Save and restore the cursor; the keypad's two modes.
                if let Some(k @ ('7' | '8' | '=' | '>' | 'M')) = it.peek().copied() {
                    it.next();
                    out.push('\u{1b}');
                    out.push(k);
                    continue;
                }
                if let Seq::Csi(p, last) = read_seq(&mut it) {
                    let private = p.starts_with(['?', '>', '=', '<']);
                    let fine = match last {
                        'h' | 'l' => p.starts_with('?') || !private,
                        'A'..='H'
                        | 'J'..='M'
                        | 'P'
                        | 'S'
                        | 'T'
                        | 'X'
                        | '@'
                        | 'd'
                        | 'e'
                        | 'f'
                        | '`'
                        | 'm'
                        | 'r'
                        | 's'
                        | 'u' => !private,
                        _ => false,
                    };
                    if fine {
                        out.push_str("\u{1b}[");
                        out.push_str(&p);
                        out.push(last);
                    }
                }
            }
            '\t' | '\r' | '\n' | '\u{8}' | '\u{7}' => out.push(c),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out
}

/// The lines a person typed, safe to keep.
pub fn typed(lines: &[String]) -> String {
    let mut cleaner = Cleaner::default();
    lines
        .iter()
        .filter_map(|l| cleaner.line(&plain(l)))
        .collect::<Vec<_>>()
        .join("\n")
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
    fn a_held_screen_never_sends_a_secret_that_comes_in_two_parts() {
        let t = token();
        let (a, b) = t.split_at(14);
        let mut s = LiveScreen::default();
        let mut out = s.read(format!("ok\r\nkey {a}").as_bytes());
        assert_eq!(out, "ok\r\n", "the unfinished line waits");
        out.push_str(&s.read(format!("{b} end\r\nnext\r\n").as_bytes()));
        assert!(!out.contains(a) && !out.contains(b), "{out}");
        assert!(
            out.contains(" end\r\n") && out.ends_with("next\r\n"),
            "{out}"
        );
    }

    #[test]
    fn a_secret_known_only_late_is_taken_off_the_line() {
        let t = token();
        let (a, b) = t.split_at(14);
        let mut s = LiveScreen::default();
        s.read(a.as_bytes());
        assert_eq!(s.quiet(), a);
        s.read(b.as_bytes());
        let again = s.quiet();
        assert!(again.starts_with("\r\u{1b}[2K"), "{again:?}");
        assert!(!again.contains(b), "{again:?}");
        assert_eq!(s.quiet(), "");
        // The rest of it never shows; what comes after a break does.
        assert_eq!(s.read(b"more"), "");
        assert_eq!(s.quiet(), "");
        s.read(b" and");
        assert_eq!(s.quiet(), " and");
        assert_eq!(s.read(b"\r\nls\r\n"), "\r\nls\r\n");
    }

    #[test]
    fn a_secret_an_editor_draws_is_masked_where_it_stands() {
        let t = token();
        let mut s = LiveScreen::default();
        s.read(format!("\u{1b}[2;1Hit is {t}\u{1b}[3;1Hnext row").as_bytes());
        let out = s.quiet();
        assert!(!out.contains(&t[4..]), "{out:?}");
        assert!(
            out.contains("\u{1b}[2;1Hit is [") && out.ends_with("\u{1b}[3;1Hnext row"),
            "{out:?}"
        );
        s.read(b"\x1b[4;1Hmore");
        assert_eq!(s.quiet(), "\u{1b}[4;1Hmore", "it goes on");
        // A search result coloured in the middle of it.
        let (a, b) = t.split_at(9);
        let out = LiveScreen::default().read(format!("{a}\u{1b}[31m{b}\u{1b}[m\r\n").as_bytes());
        assert!(!out.contains(b), "{out:?}");
    }

    #[test]
    fn a_secret_in_base64_never_shows_on_a_held_screen() {
        let t = token();
        let one = base64(&t);
        let out = LiveScreen::default().read(format!("$ x\r\n{one}\r\n$ ls\r\n").as_bytes());
        assert!(
            !out.contains(&one[..20]) && out.ends_with("$ ls\r\n"),
            "{out}"
        );
        assert!(out.contains("[encoded secret]"), "{out}");
        // Wrapped, with the secret going over from one row to the next.
        let all = base64(&format!("{}{t}{}", "x".repeat(40), "y".repeat(60)));
        let rows: Vec<&str> = all
            .as_bytes()
            .chunks(76)
            .map(|r| std::str::from_utf8(r).unwrap())
            .collect();
        let bytes = format!("{}\r\n$ ls\r\n", rows.join("\r\n"));
        let mut s = LiveScreen::default();
        assert_eq!(
            s.read(bytes.as_bytes()),
            "[encoded text, not shown]\r\n$ ls\r\n"
        );
        let mut k = Kept::default();
        let (a, b) = bytes.split_at(100);
        let mut kept = keep_screen(&mut k, 0, a.as_bytes(), false);
        let at = k.at as usize;
        kept.push_str(&keep_screen(
            &mut k,
            at as u64,
            &bytes.as_bytes()[at..],
            false,
        ));
        assert!(!b.is_empty());
        assert_eq!(kept, "[encoded text, not shown]\n$ ls\n");
        assert_eq!(typed(&[format!("echo {one}")]), "echo [encoded secret]");
    }

    #[test]
    fn a_key_an_editor_draws_row_by_row_is_masked() {
        let begin = ["-----BEGIN RSA PRIV", "ATE KEY-----"].concat();
        let row = "FERNWAYkeyBODY0123456789abcdefFERNWAY+/";
        let mut s = LiveScreen::default();
        s.read(format!("\u{1b}[1;1H{begin}\u{1b}[2;1H{row}").as_bytes());
        let mut out = s.quiet();
        s.read(format!("\u{1b}[3;1H{row}").as_bytes());
        out.push_str(&s.quiet());
        assert!(!out.contains("FERNWAY"), "{out:?}");
        // Left without its end on the screen: the shell still shows.
        s.read(b"\x1b[?1049l\r\n$ ls\r\n$ ");
        assert_eq!(s.quiet(), "$ ");
    }

    #[test]
    fn a_page_that_connects_again_sees_nothing_it_should_not() {
        let t = token();
        let begin = ["-----BEGIN RSA PRIV", "ATE KEY-----"].concat();
        let all = format!("one\r\nK={t}\r\n{begin}\r\nFERNWAYBODY\r\nFERNWAYBODY\r\n$ two");
        for at in 0..=all.len() {
            let mut s = LiveScreen::default();
            s.skip(&all.as_bytes()[..at]);
            let mut out = s.read(&all.as_bytes()[at..]);
            out.push_str(&s.quiet());
            assert!(!out.contains("FERNWAY"), "{at}: {out:?}");
            for part in t.as_bytes().chunks(10).filter(|c| c.len() == 10) {
                let part = std::str::from_utf8(part).unwrap();
                assert!(!out.contains(part), "{at}: {out:?}");
            }
        }
        // The machine no longer has the start: the first line, and the rest
        // of a key it may be in, are left out.
        let mut s = LiveScreen::from(900);
        let out = s.read(b"7890abc\r\nFERNWAYBODY\r\nhello there\r\nabc\r\n");
        assert_eq!(out, "hello there\r\nabc\r\n");
    }

    #[test]
    fn a_held_screen_is_kept_line_by_line_without_editors_or_secrets() {
        let t = token();
        let mut k = Kept::default();
        let one = format!("$ ls\r\nK={t}\r\nhalf {}", &t[..12]);
        let got = keep_screen(&mut k, 0, one.as_bytes(), false);
        assert!(got.starts_with("$ ls\n") && !got.contains(&t[4..]), "{got}");
        assert!(!got.contains("half"), "{got}");
        // Read again from where whole lines ended.
        let at = k.at;
        let two = format!("half {t}\r\n\u{1b}[?1049hrows\r\nrows");
        let got = keep_screen(&mut k, at, two.as_bytes(), false);
        assert!(got.contains("half [") && !got.contains("rows"), "{got}");
        let at = k.at;
        let got = keep_screen(&mut k, at, b"rows\x1b[?1049l\r\n$ exit", true);
        assert_eq!(got, "$ exit\n");
        // Some of it was gone: the cut line isn't kept.
        let at = k.at + 50;
        assert_eq!(
            keep_screen(&mut k, at, b"cut\nnext one\n", false),
            "next one\n"
        );
    }

    #[test]
    fn the_place_is_where_the_line_starts_in_bytes() {
        let mut s = LiveScreen::default();
        s.read(b"ab\xff\r\n\xc3\xa9x");
        assert_eq!(s.place(), 5);
        s.quiet();
        assert_eq!(s.place(), 5);
        s.read(b"\n");
        assert_eq!(s.place(), 9);
    }

    #[test]
    fn a_private_key_leaves_nothing_on_a_held_screen() {
        let begin = ["-----BEGIN RSA PRIV", "ATE KEY-----"].concat();
        let end = ["-----END RSA PRIV", "ATE KEY-----"].concat();
        let mut s = LiveScreen::default();
        let mut out = s.read(format!("{begin}\r\nFERNWAYKEYBODY").as_bytes());
        out.push_str(&s.quiet());
        out.push_str(&s.read(format!("ONE\r\n{end}\r\nafter\r\n").as_bytes()));
        assert!(!out.contains("FERNWAY") && !out.contains("ONE"), "{out}");
        assert!(out.ends_with("after\r\n"), "{out}");
    }

    #[test]
    fn a_held_screen_draws_an_editor_and_answers_no_question() {
        let mut s = LiveScreen::default();
        // A prompt shows after a moment, a character cut in two once whole.
        s.read(b"$ caf\xc3");
        assert_eq!(s.quiet(), "$ caf");
        s.read(b"\xa9\x1b[2");
        assert_eq!(s.quiet(), "\u{e9}");
        s.read(b"J\x1b[?1049h\x1b[5;1Hx");
        assert_eq!(s.quiet(), "\u{1b}[2J\u{1b}[?1049h\u{1b}[5;1Hx");
        s.read(b"\x1b[6n\x1b[c\x1b[>c\x1b]0;t\x07\x1b]52;c;aGk=\x07y");
        assert_eq!(s.quiet(), "y");
    }

    #[test]
    fn a_line_that_never_ends_keeps_going() {
        let mut s = LiveScreen::default();
        let mut got = 0;
        for _ in 0..40 {
            got += s.read(&[b'x'; 8 * 1024]).len();
            got += s.quiet().len();
        }
        assert_eq!(got, 40 * 8 * 1024);
        assert!(s.line.len() <= MAX_LIVE_LINE + 8 * 1024);
    }

    #[test]
    fn what_a_person_types_is_kept_without_its_secrets() {
        let t = token();
        let got = typed(&[format!("export KEY={t}"), "ls".into()]);
        assert!(!got.contains(&t[4..]), "{got}");
        assert!(got.ends_with("\nls"), "{got}");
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
