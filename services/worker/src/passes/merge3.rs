//! The three way merge of one text file, for a conflicted merge of the base
//! into a branch (`pr::resolve_conflicts`) and a rebuilt stack (`restack`).
//!
//! The merge is mechanical first: each side's changes against the common
//! ancestor are found line by line, and every change only one side made, or
//! both made the same way, is applied as it is, with no model involved.
//! Only a hunk both sides changed differently goes to the model, alone: it
//! sees that hunk's ancestor, ours and theirs (and a few unchanged lines
//! around it), never the whole file, and its reply must be the lines that
//! replace the hunk. Prose, markdown fences and conflict markers are
//! stripped where they wrap the reply and refused inside it.
//!
//! The merged file is checked before anything is committed
//! ([`check_merged`]): no conflict markers or prose, a size within both
//! sides' changes together, every identifier either side added still there,
//! and the file parsing for its language as well as the two sides did. A
//! merge that fails is tried once more with smaller hunks; failing again,
//! it is refused with the reason, and nothing is pushed.

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

use super::syntax_check;

/// Lines of unchanged context shown around a hunk on the first try.
const CONTEXT: usize = 6;
/// The largest region the exact line matcher compares (lines times lines);
/// past it the region is one change, which is never wrong, only coarser.
const DP_CELLS: usize = 4_000_000;

/// A merge CoderHelm refused to commit, with why. The branch is left as it
/// was.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    pub why: String,
    /// The hunk both sides changed with incompatible intent, when the
    /// model's merge of it was refused on both tries (`None` for any other
    /// failure, which is CoderHelm's own).
    pub contested: Option<Contested>,
}

impl Refused {
    /// A refusal that is CoderHelm's own, with no contested hunk.
    pub fn own(why: impl Into<String>) -> Refused {
        Refused {
            why: why.into(),
            contested: None,
        }
    }
}

/// The two competing versions of one hunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Contested {
    pub path: String,
    /// The branch's lines.
    pub ours: String,
    /// The other side's lines.
    pub theirs: String,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.why)
    }
}

impl std::error::Error for Refused {}

/// One stretch of the merged file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Piece<'a> {
    /// Lines the merge settled without a model.
    Clean(Vec<&'a str>),
    /// Lines both sides changed differently.
    Conflict(Hunk<'a>),
}

/// A conflicting hunk: the ancestor's lines and each side's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hunk<'a> {
    pub base: Vec<&'a str>,
    pub ours: Vec<&'a str>,
    pub theirs: Vec<&'a str>,
}

/// What the model is asked about one hunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HunkAsk {
    pub path: String,
    /// What the other side is ("main branch").
    pub their_label: String,
    pub base: String,
    pub ours: String,
    pub theirs: String,
    /// Unchanged lines just before and after the hunk (empty on a retry).
    pub before: String,
    pub after: String,
}

/// Resolves one conflicting hunk: the model's raw reply, or why there is
/// none.
#[async_trait::async_trait]
pub trait HunkModel: Send {
    async fn resolve(&mut self, ask: &HunkAsk) -> Result<String, String>;
}

/// A merged file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Merged {
    pub text: String,
    /// Hunks the model resolved (0: the merge was mechanical).
    pub by_model: usize,
}

/// How much of the file one model call sees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scope {
    /// Each conflicting hunk with a few lines around it.
    Hunk,
    /// Each hunk cut where both sides agree, each piece alone.
    Split,
}

impl Scope {
    fn words(self) -> &'static str {
        match self {
            Scope::Hunk => "merging each conflicting hunk",
            Scope::Split => "merging the hunks in smaller pieces",
        }
    }
}

/// The lines of `s`, each with its line ending.
pub fn lines(s: &str) -> Vec<&str> {
    s.split_inclusive('\n').collect()
}

// ─── Line matching ──────────────────────────────────────────────────

/// Pairs of equal lines `(i in a, j in b)`, both increasing: a common
/// subsequence of the two (patience anchors, then exact matching between
/// them).
fn matches(a: &[&str], b: &[&str]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    match_range(a, b, (0, a.len()), (0, b.len()), &mut out);
    out
}

fn match_range(
    a: &[&str],
    b: &[&str],
    (mut a0, mut a1): (usize, usize),
    (mut b0, mut b1): (usize, usize),
    out: &mut Vec<(usize, usize)>,
) {
    while a0 < a1 && b0 < b1 && a[a0] == b[b0] {
        out.push((a0, b0));
        a0 += 1;
        b0 += 1;
    }
    let mut tail = Vec::new();
    while a1 > a0 && b1 > b0 && a[a1 - 1] == b[b1 - 1] {
        a1 -= 1;
        b1 -= 1;
        tail.push((a1, b1));
    }
    if a0 < a1 && b0 < b1 {
        let anchors = unique_anchors(a, b, (a0, a1), (b0, b1));
        if anchors.is_empty() {
            exact(a, b, (a0, a1), (b0, b1), out);
        } else {
            let (mut pa, mut pb) = (a0, b0);
            for (i, j) in anchors {
                match_range(a, b, (pa, i), (pb, j), out);
                out.push((i, j));
                pa = i + 1;
                pb = j + 1;
            }
            match_range(a, b, (pa, a1), (pb, b1), out);
        }
    }
    out.extend(tail.into_iter().rev());
}

/// Lines found exactly once on each side of the region, the longest run of
/// them in the same order on both.
fn unique_anchors(
    a: &[&str],
    b: &[&str],
    (a0, a1): (usize, usize),
    (b0, b1): (usize, usize),
) -> Vec<(usize, usize)> {
    let mut seen: HashMap<&str, (u32, u32, usize, usize)> = HashMap::new();
    for (i, l) in a.iter().enumerate().take(a1).skip(a0) {
        let e = seen.entry(*l).or_insert((0, 0, 0, 0));
        e.0 += 1;
        e.2 = i;
    }
    for (j, l) in b.iter().enumerate().take(b1).skip(b0) {
        if let Some(e) = seen.get_mut(*l) {
            e.1 += 1;
            e.3 = j;
        }
    }
    let mut pairs: Vec<(usize, usize)> = seen
        .values()
        .filter(|e| e.0 == 1 && e.1 == 1)
        .map(|e| (e.2, e.3))
        .collect();
    pairs.sort_unstable();
    // Longest increasing run by `j` (patience sorting).
    let mut tops: Vec<usize> = Vec::new();
    let mut back: Vec<Option<usize>> = vec![None; pairs.len()];
    for k in 0..pairs.len() {
        let j = pairs[k].1;
        let pos = tops.partition_point(|&t| pairs[t].1 < j);
        if pos > 0 {
            back[k] = Some(tops[pos - 1]);
        }
        if pos == tops.len() {
            tops.push(k);
        } else {
            tops[pos] = k;
        }
    }
    let mut run = Vec::new();
    let mut at = tops.last().copied();
    while let Some(k) = at {
        run.push(pairs[k]);
        at = back[k];
    }
    run.reverse();
    run
}

/// The longest common subsequence of a small region; a region too large is
/// left as one change.
fn exact(
    a: &[&str],
    b: &[&str],
    (a0, a1): (usize, usize),
    (b0, b1): (usize, usize),
    out: &mut Vec<(usize, usize)>,
) {
    let (n, m) = (a1 - a0, b1 - b0);
    if n.saturating_mul(m) > DP_CELLS {
        return;
    }
    let w = m + 1;
    let mut t = vec![0u32; (n + 1) * w];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            t[i * w + j] = if a[a0 + i] == b[b0 + j] {
                t[(i + 1) * w + j + 1] + 1
            } else {
                t[(i + 1) * w + j].max(t[i * w + j + 1])
            };
        }
    }
    let (mut i, mut j) = (0, 0);
    while i < n && j < m {
        if a[a0 + i] == b[b0 + j] {
            out.push((a0 + i, b0 + j));
            i += 1;
            j += 1;
        } else if t[(i + 1) * w + j] >= t[i * w + j + 1] {
            i += 1;
        } else {
            j += 1;
        }
    }
}

/// A side's change: base lines `b0..b1` became side lines `s0..s1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Change {
    b0: usize,
    b1: usize,
    s0: usize,
    s1: usize,
}

fn changes(base: &[&str], side: &[&str]) -> Vec<Change> {
    let mut out = Vec::new();
    let (mut pb, mut ps) = (0, 0);
    for (i, j) in matches(base, side)
        .into_iter()
        .chain(std::iter::once((base.len(), side.len())))
    {
        if i > pb || j > ps {
            out.push(Change {
                b0: pb,
                b1: i,
                s0: ps,
                s1: j,
            });
        }
        pb = i + 1;
        ps = j + 1;
    }
    out
}

/// Lines added and removed by a side against the base.
fn added_removed(base: &[&str], side: &[&str]) -> (usize, usize) {
    changes(base, side)
        .iter()
        .fold((0, 0), |(a, r), c| (a + (c.s1 - c.s0), r + (c.b1 - c.b0)))
}

/// The lines both versions share, in order: the ancestor of two versions
/// that have none (both added the path).
pub fn shared_lines(ours: &str, theirs: &str) -> String {
    let (o, t) = (lines(ours), lines(theirs));
    matches(&o, &t).into_iter().map(|(i, _)| o[i]).collect()
}

// ─── The mechanical merge ───────────────────────────────────────────

/// The three way merge of line lists: every change one side made applied,
/// the same change on both sides applied once, and a hunk both sides
/// changed differently left as a [`Piece::Conflict`] (with the lines both
/// sides agree on at its edges taken out of it).
pub fn merge3<'a>(base: &[&'a str], ours: &[&'a str], theirs: &[&'a str]) -> Vec<Piece<'a>> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Side {
        Ours,
        Theirs,
    }
    let mut all: Vec<(Side, Change)> = changes(base, ours)
        .into_iter()
        .map(|c| (Side::Ours, c))
        .chain(changes(base, theirs).into_iter().map(|c| (Side::Theirs, c)))
        .collect();
    all.sort_by_key(|(s, c)| (c.b0, *s == Side::Theirs));

    let mut out: Vec<Piece<'a>> = Vec::new();
    let (mut at, mut off_o, mut off_t) = (0usize, 0isize, 0isize);
    let mut i = 0;
    while i < all.len() {
        let rs = all[i].1.b0;
        let mut re = all[i].1.b1;
        let mut j = i + 1;
        while j < all.len() && all[j].1.b0 <= re {
            re = re.max(all[j].1.b1);
            j += 1;
        }
        push_clean(&mut out, &base[at..rs]);
        let region = &all[i..j];
        // A side's lines for base lines rs..re: equal to the base, shifted
        // by what its earlier changes added, outside its own changes.
        let span = |side: Side, off: isize| -> (usize, usize, isize, bool) {
            let last = region.iter().rev().find(|(s, _)| *s == side);
            let start = (rs as isize + off) as usize;
            match last {
                Some((_, c)) => {
                    let noff = c.s1 as isize - c.b1 as isize;
                    (start, (re as isize + noff) as usize, noff, true)
                }
                None => (start, (re as isize + off) as usize, off, false),
            }
        };
        let (o0, o1, noff_o, has_o) = span(Side::Ours, off_o);
        let (t0, t1, noff_t, has_t) = span(Side::Theirs, off_t);
        let (os, ts) = (&ours[o0..o1], &theirs[t0..t1]);
        if !has_t || os == ts {
            push_clean(&mut out, os);
        } else if !has_o {
            push_clean(&mut out, ts);
        } else {
            let p = os.iter().zip(ts).take_while(|(x, y)| x == y).count();
            let room = os.len().min(ts.len()) - p;
            let s = os
                .iter()
                .rev()
                .zip(ts.iter().rev())
                .take(room)
                .take_while(|(x, y)| x == y)
                .count();
            push_clean(&mut out, &os[..p]);
            out.push(Piece::Conflict(Hunk {
                base: base[rs..re].to_vec(),
                ours: os[p..os.len() - s].to_vec(),
                theirs: ts[p..ts.len() - s].to_vec(),
            }));
            push_clean(&mut out, &os[os.len() - s..]);
        }
        off_o = noff_o;
        off_t = noff_t;
        at = re;
        i = j;
    }
    push_clean(&mut out, &base[at..]);
    out
}

/// Appends clean lines, joined to the clean stretch before them.
fn push_clean<'a>(out: &mut Vec<Piece<'a>>, ls: &[&'a str]) {
    if ls.is_empty() {
        return;
    }
    if let Some(Piece::Clean(prev)) = out.last_mut() {
        prev.extend_from_slice(ls);
    } else {
        out.push(Piece::Clean(ls.to_vec()));
    }
}

/// A hunk cut where its two sides agree: the agreed lines clean, each
/// stretch between them its own smaller conflict (the whole hunk's
/// ancestor kept for reference).
fn split<'a>(h: &Hunk<'a>) -> Vec<Piece<'a>> {
    let mut out = Vec::new();
    let (mut po, mut pt) = (0, 0);
    let ms = matches(&h.ours, &h.theirs);
    let mut agreed: Vec<&'a str> = Vec::new();
    for (i, j) in ms
        .into_iter()
        .chain(std::iter::once((h.ours.len(), h.theirs.len())))
    {
        if i > po || j > pt {
            if !agreed.is_empty() {
                out.push(Piece::Clean(std::mem::take(&mut agreed)));
            }
            out.push(Piece::Conflict(Hunk {
                base: h.base.clone(),
                ours: h.ours[po..i].to_vec(),
                theirs: h.theirs[pt..j].to_vec(),
            }));
        }
        if i < h.ours.len() {
            agreed.push(h.ours[i]);
        }
        po = i + 1;
        pt = j + 1;
    }
    if !agreed.is_empty() {
        out.push(Piece::Clean(agreed));
    }
    out
}

// ─── The model's reply for one hunk ─────────────────────────────────

/// The system prompt for one hunk.
pub fn hunk_system(path: &str, their_label: &str) -> String {
    format!(
        "You resolve one merge conflict in `{path}`. You get only the lines both sides \
         changed: the common ancestor's lines, the {their_label}'s lines and the feature \
         branch's lines, with a few unchanged lines around them for orientation. Write the \
         lines that replace the conflict so the file keeps both sides' changes; where both \
         changed the same thing differently, keep the feature branch's intent and fold the \
         other side's change into it. Your reply is pasted into the file in place of the \
         conflict, so put exactly those lines between <resolved> and </resolved>: no \
         explanation, no markdown fences, no conflict markers, and never the surrounding \
         lines."
    )
}

/// The user message for one hunk.
pub fn hunk_prompt(ask: &HunkAsk) -> String {
    let block = |tag: &str, body: &str| format!("<{tag}>\n{body}</{tag}>\n\n");
    let mut p = String::new();
    if !ask.before.is_empty() {
        p.push_str(&block("unchanged_before", &ask.before));
    }
    p.push_str(&block("ancestor", &ask.base));
    p.push_str(&block("theirs", &ask.theirs));
    p.push_str(&block("ours", &ask.ours));
    if !ask.after.is_empty() {
        p.push_str(&block("unchanged_after", &ask.after));
    }
    p.push_str(&format!(
        "`theirs` is the {}; `ours` is the feature branch. Reply with the merged lines \
         between <resolved> and </resolved>.",
        ask.their_label
    ));
    p
}

/// The reply's code: what is between `<resolved>` tags when they are there
/// (prose around them dropped), without a wrapping markdown fence.
fn reply_body(raw: &str) -> String {
    let mut body = raw;
    if let Some(start) = raw.find("<resolved>") {
        let rest = &raw[start + "<resolved>".len()..];
        if let Some(end) = rest.rfind("</resolved>") {
            body = &rest[..end];
        }
        body = body.strip_prefix("\r\n").unwrap_or(body);
        body = body.strip_prefix('\n').unwrap_or(body);
    }
    let t = body.trim();
    if let Some(rest) = t.strip_prefix("```") {
        if let Some(inner) = rest.strip_suffix("```") {
            let after_lang = inner.find('\n').map(|i| i + 1).unwrap_or(inner.len());
            return inner[after_lang..].to_string();
        }
    }
    body.to_string()
}

/// The model's reply for `h`, checked: the lines that replace the hunk, or
/// why the reply can't be used.
pub fn hunk_reply(path: &str, raw: &str, h: &Hunk<'_>) -> Result<String, String> {
    let mut out = reply_body(raw);
    let ends_nl = h
        .ours
        .last()
        .or(h.theirs.last())
        .is_none_or(|l| l.ends_with('\n'));
    if !out.is_empty() && ends_nl && !out.ends_with('\n') {
        out.push('\n');
    }
    if out.trim().is_empty() {
        if !h.ours.is_empty() && !h.theirs.is_empty() {
            return Err("the reply was empty, dropping both sides' lines".into());
        }
        out.clear();
    }
    let got = lines(&out);
    let cap = h.ours.len() + h.theirs.len();
    if got.len() > cap {
        return Err(format!(
            "the reply has {} lines where both sides together have {cap}: it rewrote more \
             than the conflict",
            got.len()
        ));
    }
    let inputs: Vec<&[&str]> = vec![&h.base, &h.ours, &h.theirs];
    foreign_lines(path, &got, &inputs, "the reply")?;
    for (side, ls) in [("feature branch", &h.ours), ("other side", &h.theirs)] {
        let missing = lost_symbols(&join(&h.base), &join(ls), &out);
        if !missing.is_empty() {
            return Err(format!(
                "the reply drops what the {side} added: {}",
                missing.join(", ")
            ));
        }
    }
    Ok(out)
}

// ─── Checks of the merged file ──────────────────────────────────────

fn join(ls: &[&str]) -> String {
    ls.concat()
}

const MARKERS: [&str; 4] = ["<<<<<<< ", "||||||| ", "=======", ">>>>>>> "];

fn marker_kind(line: &str) -> Option<usize> {
    let t = line.trim_end_matches(['\n', '\r']);
    MARKERS.iter().position(|m| {
        if *m == "=======" {
            t == *m
        } else {
            t.starts_with(m) || t == m.trim_end()
        }
    })
}

fn marker_counts(ls: &[&str]) -> [usize; 4] {
    let mut c = [0; 4];
    for l in ls {
        if let Some(k) = marker_kind(l) {
            c[k] += 1;
        }
    }
    c
}

/// Words a model uses about the merge itself, never code.
const MODEL_TALK: &[&str] = &[
    "i'll ",
    "i will ",
    "i've ",
    "let me ",
    "here is the",
    "here's the",
    "here are the",
    "the merged",
    "merged file",
    "merged version",
    "merged result",
    "resolved version",
    "resolved file",
    "three versions",
    "both versions",
    "both sides",
    "main branch changes",
    "feature branch changes",
    "conflict resolution",
];

/// Files whose lines are text people read (prose there is content).
fn prose_file(path: &str) -> bool {
    let ext = path.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    matches!(
        ext.as_str(),
        "md" | "mdx"
            | "markdown"
            | "txt"
            | "rst"
            | "adoc"
            | "html"
            | "htm"
            | "vue"
            | "svelte"
            | "tsx"
            | "jsx"
            | "po"
            | "csv"
    ) || !path.contains('.')
}

/// A line that reads as the model talking: its words about the merge, a
/// markdown list of bold labels, and in a code file a plain sentence.
fn model_prose(path: &str, line: &str) -> bool {
    let t = line.trim();
    if t.is_empty() {
        return false;
    }
    let l = t.to_ascii_lowercase();
    if MODEL_TALK.iter().any(|w| l.starts_with(w)) {
        return true;
    }
    let unlisted = t.trim_start_matches(|c: char| {
        c.is_ascii_digit() || matches!(c, '.' | '-' | '*' | ')' | ' ')
    });
    if t.starts_with("**") || (unlisted.len() < t.len() && unlisted.starts_with("**")) {
        return true;
    }
    if prose_file(path) {
        return false;
    }
    let code = t.chars().any(|c| {
        matches!(
            c,
            ';' | '{'
                | '}'
                | '('
                | ')'
                | '='
                | '<'
                | '>'
                | '['
                | ']'
                | '"'
                | '`'
                | '/'
                | '#'
                | '\''
        )
    });
    !code && t.split_whitespace().count() >= 6 && (t.ends_with('.') || t.ends_with(':'))
}

/// Refuses lines none of `inputs` has that are prose, a markdown fence or a
/// conflict marker.
fn foreign_lines(path: &str, got: &[&str], inputs: &[&[&str]], what: &str) -> Result<(), String> {
    let known: HashSet<&str> = inputs
        .iter()
        .flat_map(|ls| ls.iter().map(|l| l.trim()))
        .collect();
    let most = inputs
        .iter()
        .map(|ls| marker_counts(ls))
        .fold([0; 4], |a, c| std::array::from_fn(|k| a[k] + c[k]));
    let have = marker_counts(got);
    if (0..4).any(|k| have[k] > most[k]) {
        return Err(format!("{what} has conflict markers"));
    }
    let first = got.iter().position(|l| !l.trim().is_empty());
    for (n, l) in got.iter().enumerate() {
        let t = l.trim();
        if t.is_empty() || known.contains(t) {
            continue;
        }
        if t.starts_with("```") {
            return Err(format!("{what} has a markdown fence"));
        }
        if model_prose(path, l) {
            let lead = if Some(n) == first {
                "starts with"
            } else {
                "has"
            };
            return Err(format!(
                "{what} {lead} prose, not code: \"{}\"",
                common::truncate_str(t, 80)
            ));
        }
    }
    Ok(())
}

fn ident_re() -> &'static regex::Regex {
    static RE: OnceLock<regex::Regex> = OnceLock::new();
    RE.get_or_init(|| regex::Regex::new(r"[A-Za-z_$][A-Za-z0-9_$]+").expect("identifier pattern"))
}

fn idents(s: &str) -> HashSet<&str> {
    ident_re().find_iter(s).map(|m| m.as_str()).collect()
}

/// Identifiers `side` added against `base` that `merged` no longer has.
fn lost_symbols(base: &str, side: &str, merged: &str) -> Vec<String> {
    let (b, m) = (idents(base), idents(merged));
    let mut lost: Vec<String> = idents(side)
        .into_iter()
        .filter(|w| !b.contains(w) && !m.contains(w))
        .map(String::from)
        .collect();
    lost.sort();
    lost.truncate(8);
    lost
}

/// The grammar that parses `path`, when CoderHelm carries one.
fn grammar(path: &str) -> Option<tree_sitter::Language> {
    let ext = path.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    match ext.as_str() {
        "ts" | "mts" | "cts" => Some(tree_sitter_typescript::LANGUAGE_TYPESCRIPT.into()),
        "tsx" => Some(tree_sitter_typescript::LANGUAGE_TSX.into()),
        "js" | "mjs" | "cjs" | "jsx" => Some(tree_sitter_javascript::LANGUAGE.into()),
        "py" => Some(tree_sitter_python::LANGUAGE.into()),
        "rs" => Some(tree_sitter_rust::LANGUAGE.into()),
        _ => None,
    }
}

/// Syntax errors the language's parser finds in `text` (`None`: no parser
/// for it).
pub fn parse_errors(path: &str, text: &str) -> Option<usize> {
    let lang = grammar(path)?;
    let mut parser = tree_sitter::Parser::new();
    parser.set_language(&lang).ok()?;
    let tree = parser.parse(text, None)?;
    let mut cursor = tree.walk();
    let mut errors = 0;
    loop {
        let node = cursor.node();
        let bad = node.is_error() || node.is_missing();
        if bad {
            errors += 1;
        }
        if !bad && node.has_error() && cursor.goto_first_child() {
            continue;
        }
        loop {
            if cursor.goto_next_sibling() {
                break;
            }
            if !cursor.goto_parent() {
                return Some(errors);
            }
        }
    }
}

/// Does `merged` parse for its language at least as well as one of the
/// sides does? Data files must parse; code is read by its parser, or by the
/// bracket scan where CoderHelm has none.
fn parses(path: &str, ours: &str, theirs: &str, merged: &str) -> Result<(), String> {
    if let Some(errors) = parse_errors(path, merged) {
        let sides = parse_errors(path, ours)
            .unwrap_or(0)
            .max(parse_errors(path, theirs).unwrap_or(0));
        if errors > sides {
            return Err(format!(
                "the merged file doesn't parse ({errors} syntax errors where the sides have {sides})"
            ));
        }
        return Ok(());
    }
    match (
        syntax_check::validate_change(path, Some(ours), merged),
        syntax_check::validate_change(path, Some(theirs), merged),
    ) {
        (Err(e), Err(_)) => Err(format!("the merged file doesn't parse ({e})")),
        _ => Ok(()),
    }
}

/// The checks a merged file passes before it is committed: no conflict
/// markers, prose or markdown fences either side didn't have; a line count
/// within the base's plus both sides' changes; every identifier either side
/// added still there; and it parses for its language as well as a side
/// does.
pub fn check_merged(
    path: &str,
    base: &str,
    ours: &str,
    theirs: &str,
    merged: &str,
) -> Result<(), String> {
    let (b, o, t, m) = (lines(base), lines(ours), lines(theirs), lines(merged));
    foreign_lines(path, &m, &[&b[..], &o[..], &t[..]], "the merged file")?;
    let (add_o, del_o) = added_removed(&b, &o);
    let (add_t, del_t) = added_removed(&b, &t);
    let low = b.len().saturating_sub(del_o + del_t);
    let high = b.len() + add_o + add_t;
    if m.len() < low || m.len() > high {
        return Err(format!(
            "the merged file has {} lines; both sides' changes together allow {low} to {high}",
            m.len()
        ));
    }
    for (side, text) in [("feature branch", ours), ("other side", theirs)] {
        let lost = lost_symbols(base, text, merged);
        if !lost.is_empty() {
            return Err(format!(
                "the merged file drops what the {side} added: {}",
                lost.join(", ")
            ));
        }
    }
    parses(path, ours, theirs, merged)
}

// ─── The merge ──────────────────────────────────────────────────────

fn context_before(pieces: &[Piece<'_>], k: usize) -> String {
    match k.checked_sub(1).map(|p| &pieces[p]) {
        Some(Piece::Clean(ls)) => join(&ls[ls.len().saturating_sub(CONTEXT)..]),
        _ => String::new(),
    }
}

fn context_after(pieces: &[Piece<'_>], k: usize) -> String {
    match pieces.get(k + 1) {
        Some(Piece::Clean(ls)) => join(&ls[..ls.len().min(CONTEXT)]),
        _ => String::new(),
    }
}

/// Why one try at the conflicts failed: the whole hunk whose reply was
/// refused (its ours and theirs), when the model replied and the reply was
/// refused.
struct Failed {
    why: String,
    refused_hunk: Option<(String, String)>,
}

impl From<String> for Failed {
    fn from(why: String) -> Failed {
        Failed {
            why,
            refused_hunk: None,
        }
    }
}

/// Every conflict of `pieces` resolved by the model at `scope`.
async fn resolve_all<M: HunkModel + ?Sized>(
    path: &str,
    their_label: &str,
    pieces: &[Piece<'_>],
    scope: Scope,
    model: &mut M,
) -> Result<(String, usize), Failed> {
    let mut text = String::new();
    let mut asked = 0;
    for (k, piece) in pieces.iter().enumerate() {
        let h = match piece {
            Piece::Clean(ls) => {
                text.push_str(&join(ls));
                continue;
            }
            Piece::Conflict(h) => h,
        };
        let parts = match scope {
            Scope::Hunk => vec![Piece::Conflict(h.clone())],
            Scope::Split => split(h),
        };
        for part in &parts {
            let small = match part {
                Piece::Clean(ls) => {
                    text.push_str(&join(ls));
                    continue;
                }
                Piece::Conflict(s) => s,
            };
            let (before, after) = match scope {
                Scope::Hunk => (context_before(pieces, k), context_after(pieces, k)),
                Scope::Split => (String::new(), String::new()),
            };
            let ask = HunkAsk {
                path: path.to_string(),
                their_label: their_label.to_string(),
                base: join(&small.base),
                ours: join(&small.ours),
                theirs: join(&small.theirs),
                before: before.clone(),
                after: after.clone(),
            };
            asked += 1;
            let raw = model
                .resolve(&ask)
                .await
                .map_err(|e| format!("the model couldn't merge a hunk ({e})"))?;
            let checked = hunk_reply(path, &raw, small)
                .and_then(|out| echoed(&out, &before, &after, small).map(|()| out));
            match checked {
                Ok(out) => text.push_str(&out),
                // The whole hunk is what a person would be asked about.
                Err(why) => {
                    return Err(Failed {
                        why,
                        refused_hunk: Some((join(&h.ours), join(&h.theirs))),
                    })
                }
            }
        }
    }
    Ok((text, asked))
}

/// Refuses a reply that repeats the unchanged line just before or after
/// the hunk (it would be in the file twice).
fn echoed(out: &str, before: &str, after: &str, h: &Hunk<'_>) -> Result<(), String> {
    let got = lines(out);
    let side_has = |l: &str| h.ours.iter().chain(&h.theirs).any(|x| x.trim() == l.trim());
    let (first, last) = (got.first(), got.last());
    if let (Some(f), Some(b)) = (first, lines(before).last()) {
        if !b.trim().is_empty() && f.trim() == b.trim() && !side_has(f) {
            return Err("the reply repeats the line before the conflict".into());
        }
    }
    if let (Some(l), Some(a)) = (last, lines(after).first()) {
        if !a.trim().is_empty() && l.trim() == a.trim() && !side_has(l) {
            return Err("the reply repeats the line after the conflict".into());
        }
    }
    Ok(())
}

/// Merges `ours` (the branch's version of `path`) with `theirs` (the
/// `their_label` version) from their common `ancestor` (`None` when both
/// added the path: the lines they share stand in for it). Mechanical where
/// the sides don't overlap; the model resolves only overlapping hunks, and
/// the result passes [`check_merged`] or the merge is refused.
pub async fn merge_text<M: HunkModel + ?Sized>(
    path: &str,
    ancestor: Option<&str>,
    theirs: &str,
    ours: &str,
    their_label: &str,
    model: &mut M,
) -> Result<Merged, Refused> {
    let base = match ancestor {
        Some(a) => a.to_string(),
        None => shared_lines(ours, theirs),
    };
    let (b, o, t) = (lines(&base), lines(ours), lines(theirs));
    let pieces = merge3(&b, &o, &t);
    if !pieces.iter().any(|p| matches!(p, Piece::Conflict(_))) {
        let text: String = pieces
            .iter()
            .map(|p| match p {
                Piece::Clean(ls) => join(ls),
                Piece::Conflict(_) => String::new(),
            })
            .collect();
        return check_merged(path, &base, ours, theirs, &text)
            .map(|()| Merged { text, by_model: 0 })
            .map_err(|e| Refused::own(format!("the mechanical merge failed its checks: {e}")));
    }
    let mut why = Vec::new();
    // The hunk each try's reply was refused on (`None`: the try failed some
    // other way, which is CoderHelm's own).
    let mut refused_on = Vec::new();
    for scope in [Scope::Hunk, Scope::Split] {
        let tried = match resolve_all(path, their_label, &pieces, scope, model).await {
            Ok((text, by_model)) => check_merged(path, &base, ours, theirs, &text)
                .map(|()| Merged { text, by_model })
                .map_err(Failed::from),
            Err(e) => Err(e),
        };
        match tried {
            Ok(m) => return Ok(m),
            Err(f) => {
                why.push(format!("{}: {}", scope.words(), f.why));
                refused_on.push(f.refused_hunk);
            }
        }
    }
    // Both tries had the model's reply refused, on the same hunk: its two
    // sides changed the same lines with incompatible intent.
    let contested = match (&refused_on[0], &refused_on[1]) {
        (Some(a), Some(b)) if a == b => Some(Contested {
            path: path.to_string(),
            ours: a.0.clone(),
            theirs: a.1.clone(),
        }),
        _ => None,
    };
    Err(Refused {
        why: why.join("; then "),
        contested,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A model that answers from a list and counts what it was asked.
    pub(crate) struct Scripted {
        pub replies: Vec<String>,
        pub asked: Vec<HunkAsk>,
    }

    #[async_trait::async_trait]
    impl HunkModel for Scripted {
        async fn resolve(&mut self, ask: &HunkAsk) -> Result<String, String> {
            self.asked.push(ask.clone());
            if self.replies.is_empty() {
                return Err("no reply left".into());
            }
            Ok(self.replies.remove(0))
        }
    }

    fn scripted(replies: &[&str]) -> Scripted {
        Scripted {
            replies: replies.iter().map(|s| s.to_string()).collect(),
            asked: Vec::new(),
        }
    }

    fn run<F: std::future::Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(f)
    }

    #[test]
    fn changes_on_both_sides_apart_merge_without_a_model() {
        let base = "a\nb\nc\nd\ne\nf\n";
        let ours = "a\nB\nc\nd\ne\nf\n";
        let theirs = "a\nb\nc\nd\nE\nf\ng\n";
        let mut m = scripted(&[]);
        let got = run(merge_text(
            "x.txt",
            Some(base),
            theirs,
            ours,
            "main branch",
            &mut m,
        ))
        .unwrap();
        assert_eq!(got.text, "a\nB\nc\nd\nE\nf\ng\n");
        assert_eq!(got.by_model, 0);
        assert!(m.asked.is_empty());
    }

    #[test]
    fn the_same_change_on_both_sides_is_applied_once() {
        let pieces = merge3(&lines("a\nb\n"), &lines("a\nX\n"), &lines("a\nX\n"));
        assert_eq!(pieces, vec![Piece::Clean(vec!["a\n", "X\n"])]);
    }

    #[test]
    fn an_overlap_is_one_small_hunk_with_agreed_edges_taken_out() {
        let base = lines("a\nb\nc\nd\n");
        let ours = lines("a\nk\nb1\nm\nd\n");
        let theirs = lines("a\nk\nb2\nm\nd\n");
        let p = merge3(&base, &ours, &theirs);
        assert_eq!(
            p,
            vec![
                Piece::Clean(vec!["a\n", "k\n"]),
                Piece::Conflict(Hunk {
                    base: vec!["b\n", "c\n"],
                    ours: vec!["b1\n"],
                    theirs: vec!["b2\n"],
                }),
                Piece::Clean(vec!["m\n", "d\n"]),
            ]
        );
    }

    #[test]
    fn only_the_hunk_reaches_the_model_and_its_reply_lands_in_place() {
        let base = "fn a() {}\nlet x = 1;\nfn z() {}\n";
        let ours = "fn a() {}\nlet x = one();\nfn z() {}\n";
        let theirs = "fn a() {}\nlet x = 2;\nfn z() {}\n";
        let mut m = scripted(&["Sure.\n<resolved>\nlet x = one() + 2;\n</resolved>\nDone."]);
        let got = run(merge_text(
            "x.rs",
            Some(base),
            theirs,
            ours,
            "main branch",
            &mut m,
        ))
        .unwrap();
        assert_eq!(got.text, "fn a() {}\nlet x = one() + 2;\nfn z() {}\n");
        assert_eq!(m.asked.len(), 1);
        assert_eq!(m.asked[0].ours, "let x = one();\n");
        assert_eq!(m.asked[0].theirs, "let x = 2;\n");
        assert_eq!(m.asked[0].base, "let x = 1;\n");
    }

    #[test]
    fn a_reply_with_prose_markers_or_lost_lines_is_refused() {
        let h = Hunk {
            base: vec!["let x = 1;\n"],
            ours: vec!["let x = alpha;\n"],
            theirs: vec!["let x = beta;\n"],
        };
        let path = "x.ts";
        assert!(
            hunk_reply(path, "I'll merge these.\nlet x = alpha + beta;\n", &h)
                .unwrap_err()
                .contains("prose")
        );
        assert!(hunk_reply(
            path,
            "<<<<<<< ours\nlet x = alpha;\n=======\nlet x = beta;\n>>>>>>> theirs\n",
            &h
        )
        .unwrap_err()
        .contains("rewrote more"));
        assert!(hunk_reply(path, "let x = alpha;\n", &h)
            .unwrap_err()
            .contains("beta"));
        assert!(hunk_reply(path, "```ts\nlet x = alpha ?? beta;\n```", &h).is_ok());
        let two = Hunk {
            base: vec![],
            ours: vec!["let a = 1;\n", "let b = 2;\n"],
            theirs: vec!["let c = 3;\n", "let d = 4;\n"],
        };
        assert!(
            hunk_reply(path, "<<<<<<< a\nlet a = 1;\nlet c = 3;\n", &two)
                .unwrap_err()
                .contains("markers")
        );
    }

    #[test]
    fn a_failed_hunk_is_tried_again_in_smaller_pieces_then_refused() {
        let base = "a\nb\nc\n";
        let ours = "a\nb1\nkeep\nc1\n";
        let theirs = "a\nb2\nkeep\nc2\n";
        // First try: prose. Retry in pieces: two clean answers.
        let mut m = scripted(&["Here is the merged file:\nb1b2\n", "b1\nb2\n", "c1\nc2\n"]);
        let got = run(merge_text(
            "x.txt",
            Some(base),
            theirs,
            ours,
            "main branch",
            &mut m,
        ))
        .unwrap();
        assert_eq!(got.text, "a\nb1\nb2\nkeep\nc1\nc2\n");
        assert_eq!(m.asked.len(), 3);
        assert!(m.asked[1].before.is_empty());
        // Every try failing: refused, with both reasons.
        let mut m = scripted(&["I'll merge it.\n", "I'll merge it.\n"]);
        let err = run(merge_text(
            "x.txt",
            Some(base),
            theirs,
            ours,
            "main branch",
            &mut m,
        ))
        .unwrap_err();
        assert!(err.why.contains("merging each conflicting hunk"));
        assert!(err.why.contains("smaller pieces"));
        // Both replies were refused on the same hunk: its two sides are
        // contested.
        let c = err.contested.expect("contested");
        assert_eq!(c.ours, "b1\nkeep\nc1\n");
        assert_eq!(c.theirs, "b2\nkeep\nc2\n");
        // A model that never answered is CoderHelm's own problem.
        let mut m = scripted(&[]);
        let err = run(merge_text(
            "x.txt",
            Some(base),
            theirs,
            ours,
            "main branch",
            &mut m,
        ))
        .unwrap_err();
        assert_eq!(err.contested, None);
    }

    #[test]
    fn two_added_files_merge_from_the_lines_they_share() {
        let ours = "one\ntwo\nmine\nthree\n";
        let theirs = "one\ntwo\nthree\nyours\n";
        let mut m = scripted(&[]);
        let got = run(merge_text(
            "x.txt",
            None,
            theirs,
            ours,
            "main branch",
            &mut m,
        ))
        .unwrap();
        assert_eq!(got.text, "one\ntwo\nmine\nthree\nyours\n");
    }

    #[test]
    fn the_parser_reads_code_and_compares_with_the_sides() {
        assert_eq!(
            parse_errors("a.tsx", "export const A = () => <div>hi</div>;\n"),
            Some(0)
        );
        assert!(
            parse_errors(
                "a.tsx",
                "I'll analyze the differences:\nexport const A = 1;\n"
            )
            .unwrap()
                > 0
        );
        assert!(parse_errors("a.py", "def f(:\n  pass\n").unwrap() > 0);
        assert_eq!(parse_errors("a.rs", "fn main() {}\n"), Some(0));
        assert_eq!(parse_errors("a.go", "package x"), None);
        assert!(parses("a.json", "{}", "{}", "{").is_err());
        assert!(parses("a.rs", "fn a() {}\n", "fn b() {}\n", "fn a() {\n").is_err());
    }

    #[test]
    fn the_size_must_stay_within_both_sides_changes() {
        let base = "a\nb\nc\nd\n";
        let ours = "a\nb\nc\nd\ne\n";
        let theirs = "A\nb\nc\nd\n";
        assert!(check_merged("x.txt", base, ours, theirs, "A\nb\nc\nd\ne\n").is_ok());
        let err = check_merged("x.txt", base, ours, theirs, "A\ne\n").unwrap_err();
        assert!(err.contains("allow"), "{err}");
    }

    #[test]
    fn markers_already_in_a_side_are_not_conflict_markers() {
        // A markdown underline both sides already have.
        let base = "Title\n=======\nbody\n";
        let ours = "Title\n=======\nbody\nmore\n";
        let theirs = "Title\n=======\nBody\n";
        // The changed line and the line added after it touch: one hunk.
        let mut m = scripted(&["Body\nmore\n"]);
        let got = run(merge_text(
            "x.md",
            Some(base),
            theirs,
            ours,
            "main branch",
            &mut m,
        ))
        .unwrap();
        assert_eq!(got.text, "Title\n=======\nBody\nmore\n");
        assert_eq!(m.asked.len(), 1);
        assert!(check_merged("x.md", base, ours, theirs, "Title\n=======\nBody\nmore\n").is_ok());
        assert!(check_merged(
            "x.md",
            base,
            ours,
            theirs,
            "Title\n=======\n<<<<<<< ours\nbody\n"
        )
        .is_err());
    }
}
