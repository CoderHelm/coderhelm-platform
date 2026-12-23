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
//!
//! An ask has a size, measured before it is sent ([`measure`], [`Room`]). A
//! hunk whose two sides can't fit the reply is never sent whole: it is cut
//! where its sides agree, and a part that still can't fit is refused as too
//! large, with no call made. That part is the one contested hunk a person
//! is asked about. A reply that stops at the output limit is refused at
//! once, its end missing, and nothing that size is asked again. All the
//! asks about one file draw on one allowance ([`FILE_ROOM`]).
//!
//! A refusal the model had its say in is kept with the three versions it
//! was about ([`Refusals`]): the same three versions are never put to a
//! model again, however often the base moves.
//!
//! A file a tool writes (a lockfile, a generated file) where no tool can
//! write it again takes only the merge git makes on its own
//! ([`merge_clean`]): no model is asked about it.

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

use super::syntax_check;

/// Lines of unchanged context shown around a hunk on the first try.
const CONTEXT: usize = 6;
/// The largest region the exact line matcher compares (lines times lines);
/// past it the region is one change, which is never wrong, only coarser.
const DP_CELLS: usize = 4_000_000;

/// The most tokens the model may write for one hunk (the call's
/// `max_tokens`).
pub const REPLY_MAX_TOKENS: usize = 8192;
/// What of a reply is left for the merged lines: the model's thinking
/// counts against the same limit, and the lines come between tags.
pub const REPLY_ROOM: usize = REPLY_MAX_TOKENS / 2;
/// The most tokens the asks about one file may send, every hunk and both
/// tries together.
pub const FILE_ROOM: usize = 8 * REPLY_MAX_TOKENS;
// A reply always has room for the model's thinking beside the merged lines.
const _: () = assert!(REPLY_ROOM < REPLY_MAX_TOKENS);

/// The lines of a contested side a person is shown.
const SHOWN_LINES: usize = 40;
/// The bytes of a contested side a person is shown.
const SHOWN_BYTES: usize = 3000;

/// A merge CoderHelm refused to commit, with why. The branch is left as it
/// was.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    pub why: String,
    /// The hunk both sides changed with incompatible intent, when the
    /// model's merge of it was refused on both tries, or the hunk too
    /// large to ask about (`None` for any other failure, which is
    /// CoderHelm's own).
    pub contested: Option<Contested>,
    /// Whether another try with the same three versions could end
    /// differently.
    pub again: Again,
}

/// Whether another try at a refused merge, with the same three versions of
/// the file, could end differently.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Again {
    /// It could: the model was never reached, or a check of CoderHelm's own
    /// failed before any model had its say.
    #[default]
    MayPass,
    /// It can't: the model's merge was refused, its reply stopped at the
    /// output limit, or a hunk is too large to ask about. Kept for these
    /// three versions ([`Refusals`]).
    Settled,
    /// It was settled on an earlier try with these same three versions:
    /// nothing was asked this time, and nothing is said twice.
    Known,
}

impl Refused {
    /// A refusal that is CoderHelm's own, with no contested hunk.
    pub fn own(why: impl Into<String>) -> Refused {
        Refused {
            why: why.into(),
            contested: None,
            again: Again::MayPass,
        }
    }

    /// Whether no other try with the same three versions can change it.
    pub fn settled(&self) -> bool {
        self.again != Again::MayPass
    }
}

/// The two competing versions of one hunk, as a person is shown them.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Contested {
    pub path: String,
    /// The branch's lines (the first of them, when there are many).
    pub ours: String,
    /// The other side's lines, shown the same way.
    pub theirs: String,
    /// How many lines the branch's side has in all.
    #[serde(default)]
    pub ours_lines: usize,
    /// How many lines the other side has in all.
    #[serde(default)]
    pub theirs_lines: usize,
    /// The hunk was never put to a model, for its size: its two sides can't
    /// fit a reply, or the file's asks had no room left for it.
    #[serde(default)]
    pub too_large: bool,
}

impl Contested {
    /// The contested hunk of `path`, each side cut to what a person is
    /// shown with its whole length counted.
    pub fn of(path: &str, ours: &str, theirs: &str, too_large: bool) -> Contested {
        Contested {
            path: path.to_string(),
            ours: shown(ours),
            theirs: shown(theirs),
            ours_lines: lines(ours).len(),
            theirs_lines: lines(theirs).len(),
            too_large,
        }
    }
}

/// The start of `text` a person is shown: whole lines, within
/// [`SHOWN_LINES`] and [`SHOWN_BYTES`].
fn shown(text: &str) -> String {
    let mut out = String::new();
    for (n, l) in lines(text).into_iter().enumerate() {
        if n >= SHOWN_LINES || out.len() + l.len() > SHOWN_BYTES {
            break;
        }
        out.push_str(l);
    }
    if out.is_empty() {
        // One line longer than the limit: its start.
        out = common::truncate_str(text.lines().next().unwrap_or(""), SHOWN_BYTES).to_string();
    }
    out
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

/// The model's raw reply for one hunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HunkReply {
    pub text: String,
    /// The reply stopped at the output limit: its end is missing, and it is
    /// refused without a look at what there is of it.
    pub cut: bool,
}

#[cfg(test)]
impl HunkReply {
    /// A reply the model finished.
    pub fn whole(text: impl Into<String>) -> HunkReply {
        HunkReply {
            text: text.into(),
            cut: false,
        }
    }
}

/// Resolves one conflicting hunk: the model's raw reply, or why there is
/// none.
#[async_trait::async_trait]
pub trait HunkModel: Send {
    async fn resolve(&mut self, ask: &HunkAsk) -> Result<HunkReply, String>;
}

// ─── What an ask may take ───────────────────────────────────────────

/// An upper estimate of the tokens `text` takes: a token for every three
/// bytes, where prose runs at about four (code, symbols and long names take
/// more). A size measured before a call errs high: a hunk said to fit must
/// fit, and one said too large is split or refused, never sent.
pub fn tokens_of(text: &str) -> usize {
    text.len().div_ceil(3)
}

/// What asking the model about one hunk takes, measured before it is asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Measure {
    /// Tokens the reply may need: the lines of both sides (a reply may keep
    /// every one of them, and never more).
    pub reply: usize,
    /// Tokens the ask sends: the ancestor's lines, both sides, and the
    /// unchanged lines around them.
    pub ask: usize,
}

/// The size of asking about `h` with `before` and `after` around it.
pub fn measure(h: &Hunk<'_>, before: &str, after: &str) -> Measure {
    let size = |ls: &[&str]| ls.iter().map(|l| l.len()).sum::<usize>().div_ceil(3);
    let reply = size(&h.ours) + size(&h.theirs);
    Measure {
        reply,
        ask: reply + size(&h.base) + tokens_of(before) + tokens_of(after),
    }
}

/// What the asks about one file may still take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Room {
    /// The largest reply one ask may need.
    pub reply: usize,
    /// What the file's asks may still send, all together.
    pub left: usize,
    /// The smallest ask (by the reply it may need) whose reply stopped at
    /// the output limit: nothing that size is asked again.
    pub cut: Option<usize>,
}

impl Default for Room {
    fn default() -> Room {
        Room {
            reply: REPLY_ROOM,
            left: FILE_ROOM,
            cut: None,
        }
    }
}

impl Room {
    /// Whether a hunk of this size may be asked about: its two sides fit
    /// the reply, the file has room left for the ask, and no reply to an
    /// ask that size was cut before.
    pub fn fits(&self, m: &Measure) -> bool {
        m.reply <= self.reply && m.ask <= self.left && !self.was_cut(m)
    }

    /// Whether a reply to an ask this size (or smaller) stopped at the
    /// output limit before.
    fn was_cut(&self, m: &Measure) -> bool {
        self.cut.is_some_and(|size| m.reply >= size)
    }

    /// An ask of this size was sent.
    fn spend(&mut self, m: &Measure) {
        self.left = self.left.saturating_sub(m.ask);
    }

    /// The reply to an ask of this size stopped at the output limit.
    fn cut_at(&mut self, m: &Measure) {
        self.cut = Some(self.cut.map_or(m.reply, |size| size.min(m.reply)));
    }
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

/// `ours` with some of its changes taken back to the `ancestor`, so the
/// merge takes the other side's there: each change `gives_way` says yes to,
/// asked with the ancestor's lines, ours, and what stands there on the other
/// side. Only places the other side changed too are asked about. An added
/// line is asked about with the lines around it.
pub fn step_back(
    ancestor: &str,
    ours: &str,
    theirs: &str,
    mut gives_way: impl FnMut(&[&str], &[&str], &[&str]) -> bool,
) -> String {
    let (b, o, t) = (lines(ancestor), lines(ours), lines(theirs));
    let same = matches(&b, &t);
    let there = |from: usize, to: usize| {
        let lo = same.iter().rev().find(|(i, _)| *i < from);
        let hi = same.iter().find(|(i, _)| *i >= to);
        &t[lo.map_or(0, |(_, j)| j + 1)..hi.map_or(t.len(), |(_, j)| *j)]
    };
    let mut out = String::new();
    let mut at = 0;
    for c in changes(&b, &o) {
        out.push_str(&join(&o[at..c.s0]));
        at = c.s1;
        // Lines changed one for one are each a change of their own.
        let parts: Vec<Change> = if c.b1 - c.b0 == c.s1 - c.s0 {
            (0..c.b1 - c.b0)
                .map(|k| Change {
                    b0: c.b0 + k,
                    b1: c.b0 + k + 1,
                    s0: c.s0 + k,
                    s1: c.s0 + k + 1,
                })
                .collect()
        } else {
            vec![c]
        };
        for p in parts {
            let (from, to) = if p.b0 == p.b1 {
                (p.b0.saturating_sub(1), (p.b1 + 1).min(b.len()))
            } else {
                (p.b0, p.b1)
            };
            let (was, mine, now) = (&b[from..to], &o[p.s0..p.s1], there(from, to));
            if now != was && gives_way(was, mine, now) {
                out.push_str(&join(&b[p.b0..p.b1]));
            } else {
                out.push_str(&join(mine));
            }
        }
    }
    out.push_str(&join(&o[at..]));
    out
}

/// `merged` with the `lost` lines of `ours` in it again, each at its place
/// and nothing else changed: where the merge has the ancestor's line in
/// another form, only the words `ours` changed in it. `None` when a line has
/// no such place any more.
pub fn put_back(ancestor: &str, ours: &str, merged: &str, lost: &[&str]) -> Option<String> {
    let (b, o) = (lines(ancestor), lines(ours));
    let mut was: HashMap<usize, usize> = HashMap::new();
    for c in changes(&b, &o) {
        if c.b1 - c.b0 == c.s1 - c.s0 {
            was.extend((c.s0..c.s1).zip(c.b0..c.b1));
        }
    }
    let mut out: Vec<String> = lines(merged).into_iter().map(String::from).collect();
    for (i, line) in o.iter().enumerate() {
        if !lost.iter().any(|l| l.trim() == line.trim()) {
            continue;
        }
        let now: Vec<&str> = out.iter().map(String::as_str).collect();
        let same = matches(&o, &now);
        if same.iter().any(|(k, _)| *k == i) {
            continue;
        }
        let before = same.iter().rev().find(|(k, _)| *k < i);
        let after = same.iter().find(|(k, _)| *k > i);
        let from = before.map_or(0, |(_, j)| j + 1);
        let to = after.map_or(now.len(), |(_, j)| *j);
        if let Some(k) = was.get(&i) {
            let (old, new) = reworded(b[*k], line);
            let has_old = |l: &str| l == b[*k] || (!old.trim().is_empty() && l.contains(&old));
            let mut at = (from..to).filter(|j| has_old(now[*j]));
            let j = at.next().filter(|_| at.next().is_none())?;
            let text = if now[j] == b[*k] {
                line.to_string()
            } else if now[j].matches(&old).count() == 1 {
                now[j].replacen(&old, &new, 1)
            } else {
                return None;
            };
            out[j] = text;
        } else {
            let at = if before.is_some_and(|(k, _)| k + 1 == i) {
                from
            } else if after.is_some_and(|(k, _)| *k == i + 1) {
                to
            } else {
                return None;
            };
            let end = if line.ends_with('\n') { "" } else { "\n" };
            out.insert(at, format!("{line}{end}"));
        }
    }
    Some(out.concat())
}

/// What differs between two forms of a line, in whole words: the words of
/// the old one and those that stand there in the new one.
fn reworded(old: &str, new: &str) -> (String, String) {
    let (x, y): (Vec<char>, Vec<char>) = (old.chars().collect(), new.chars().collect());
    let word = |c: char| c.is_alphanumeric() || "%._-#".contains(c);
    let mut p = x.iter().zip(&y).take_while(|(a, b)| a == b).count();
    while p > 0 && word(x[p - 1]) {
        p -= 1;
    }
    let room = x.len().min(y.len()) - p;
    let ends = x.iter().rev().zip(y.iter().rev()).take(room);
    let mut s = ends.take_while(|(a, b)| a == b).count();
    while s > 0 && word(x[x.len() - s]) {
        s -= 1;
    }
    let mid = |v: &[char]| v[p..v.len() - s].iter().collect();
    (mid(&x), mid(&y))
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
pub(crate) fn lost_symbols(base: &str, side: &str, merged: &str) -> Vec<String> {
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

/// Why one try at the conflicts failed.
struct Failed {
    why: String,
    /// The whole hunk whose reply was refused (its ours and theirs), when
    /// the model replied and the reply was refused.
    refused_hunk: Option<(String, String)>,
    /// The part not asked about (its ours and theirs), and whether that is
    /// for its size (its two sides can't fit a reply, or the file's asks
    /// have no room for it) or because a reply to an ask that size was cut
    /// before. No call was made for it, and no other try can change it.
    not_asked: Option<(String, String, bool)>,
    /// The model had its say: its reply was refused or stopped at the
    /// output limit, or the file its replies made failed the checks.
    answered: bool,
}

impl Failed {
    /// The model was never reached.
    fn unanswered(why: String) -> Failed {
        Failed {
            why,
            refused_hunk: None,
            not_asked: None,
            answered: false,
        }
    }

    /// Every reply passed, and the file they made failed its checks.
    fn checks(why: String) -> Failed {
        Failed {
            why,
            refused_hunk: None,
            not_asked: None,
            answered: true,
        }
    }

    /// The model's reply for a part of `h` was refused: the whole hunk is
    /// what a person would be asked about.
    fn reply(why: String, h: &Hunk<'_>) -> Failed {
        Failed {
            why,
            refused_hunk: Some((join(&h.ours), join(&h.theirs))),
            not_asked: None,
            answered: true,
        }
    }

    /// `part` is not asked about: its two sides can't fit a reply, the
    /// file's asks have no room left for it, or a reply to an ask its size
    /// stopped at the output limit before.
    fn not_asked(part: &Hunk<'_>, size: &Measure, room: &Room) -> Failed {
        let lines = format!(
            "{} lines on the branch, {} on the other side",
            part.ours.len(),
            part.theirs.len()
        );
        let (why, too_large) = if size.reply > room.reply {
            (
                format!(
                    "a hunk both sides changed ({lines}) is too large for a model to merge: \
                     its two sides take about {} tokens and a reply holds {}",
                    size.reply, room.reply
                ),
                true,
            )
        } else if room.was_cut(size) {
            (
                format!(
                    "a hunk both sides changed ({lines}) is not asked about again: the reply \
                     to an ask its size stopped at the output limit"
                ),
                false,
            )
        } else {
            (
                format!(
                    "a hunk both sides changed ({lines}) takes about {} tokens to ask about, \
                     and the asks about this file have {} left",
                    size.ask, room.left
                ),
                true,
            )
        };
        Failed {
            why,
            refused_hunk: None,
            not_asked: Some((join(&part.ours), join(&part.theirs), too_large)),
            // A reply cut before was the model's say.
            answered: !too_large,
        }
    }
}

/// Every conflict of `pieces` resolved by the model at `scope`, within
/// `room`. Each ask is measured before it is sent: a hunk that doesn't fit
/// is cut where its sides agree whatever the scope, and a part that still
/// doesn't fit is not asked about at all.
async fn resolve_all<M: HunkModel + ?Sized>(
    path: &str,
    their_label: &str,
    pieces: &[Piece<'_>],
    scope: Scope,
    room: &mut Room,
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
        let around = match scope {
            Scope::Hunk => (context_before(pieces, k), context_after(pieces, k)),
            Scope::Split => (String::new(), String::new()),
        };
        let whole = scope == Scope::Hunk && room.fits(&measure(h, &around.0, &around.1));
        let parts = if whole {
            vec![Piece::Conflict(h.clone())]
        } else {
            split(h)
        };
        // A part of a hunk stands alone: the lines around the hunk are not
        // around it.
        let (before, after) = if whole {
            (around.0.as_str(), around.1.as_str())
        } else {
            ("", "")
        };
        for part in &parts {
            let small = match part {
                Piece::Clean(ls) => {
                    text.push_str(&join(ls));
                    continue;
                }
                Piece::Conflict(s) => s,
            };
            let size = measure(small, before, after);
            if !room.fits(&size) {
                return Err(Failed::not_asked(small, &size, room));
            }
            let ask = HunkAsk {
                path: path.to_string(),
                their_label: their_label.to_string(),
                base: join(&small.base),
                ours: join(&small.ours),
                theirs: join(&small.theirs),
                before: before.to_string(),
                after: after.to_string(),
            };
            asked += 1;
            room.spend(&size);
            let reply = model.resolve(&ask).await.map_err(|e| {
                Failed::unanswered(format!("the model couldn't merge a hunk ({e})"))
            })?;
            if reply.cut {
                // Refused at once, its end missing; nothing this size is
                // asked again.
                room.cut_at(&size);
                return Err(Failed::reply(
                    format!(
                        "the reply for a hunk of {} and {} lines stopped at the output limit",
                        small.ours.len(),
                        small.theirs.len()
                    ),
                    h,
                ));
            }
            let checked = hunk_reply(path, &reply.text, small)
                .and_then(|out| echoed(&out, before, after, small).map(|()| out));
            match checked {
                Ok(out) => text.push_str(&out),
                Err(why) => return Err(Failed::reply(why, h)),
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
#[cfg(test)]
pub async fn merge_text<M: HunkModel + ?Sized>(
    path: &str,
    ancestor: Option<&str>,
    theirs: &str,
    ours: &str,
    their_label: &str,
    model: &mut M,
) -> Result<Merged, Refused> {
    merge_text_keeping(path, ancestor, theirs, ours, their_label, &Nothing, model).await
}

/// What a merged file must keep.
pub trait Keeps: Sync {
    /// Why `merged` may not be committed, if so.
    fn check(&self, _merged: &str) -> Result<(), String> {
        Ok(())
    }

    /// `merged` with what it lacks at its place again, when that is clear.
    fn put_back(&self, _merged: &str) -> Option<String> {
        None
    }
}

/// Nothing beyond what every merge keeps.
pub struct Nothing;

impl Keeps for Nothing {}

/// [`merge_text`], where the merged file must also pass `keeps`: one that
/// doesn't is asked about again like any other that fails its checks. When
/// no try passes, what the last merge lacks is put back without a model.
pub async fn merge_text_keeping<M: HunkModel + ?Sized>(
    path: &str,
    ancestor: Option<&str>,
    theirs: &str,
    ours: &str,
    their_label: &str,
    keeps: &dyn Keeps,
    model: &mut M,
) -> Result<Merged, Refused> {
    let sides = (ancestor, theirs, ours);
    merge_with(path, sides, their_label, Room::default(), keeps, model).await
}

/// [`merge_text`] with the room its asks may take. A hunk that can't be
/// asked about within it is refused as too large, with no call made for it:
/// its two sides are the contested hunk, and the refusal is settled.
#[cfg(test)]
pub async fn merge_text_in<M: HunkModel + ?Sized>(
    path: &str,
    ancestor: Option<&str>,
    theirs: &str,
    ours: &str,
    their_label: &str,
    room: Room,
    model: &mut M,
) -> Result<Merged, Refused> {
    let sides = (ancestor, theirs, ours);
    merge_with(path, sides, their_label, room, &Nothing, model).await
}

async fn merge_with<M: HunkModel + ?Sized>(
    path: &str,
    (ancestor, theirs, ours): (Option<&str>, &str, &str),
    their_label: &str,
    mut room: Room,
    keeps: &dyn Keeps,
    model: &mut M,
) -> Result<Merged, Refused> {
    let base = match ancestor {
        Some(a) => a.to_string(),
        None => shared_lines(ours, theirs),
    };
    let (b, o, t) = (lines(&base), lines(ours), lines(theirs));
    let pieces = merge3(&b, &o, &t);
    if !pieces.iter().any(|p| matches!(p, Piece::Conflict(_))) {
        return merged_clean(path, &base, ours, theirs, &pieces)
            .and_then(|m| keeps.check(&m.text).map(|()| m))
            .map_err(Refused::own);
    }
    let mut why = Vec::new();
    // Each try as it failed: the hunk its reply was refused on (`None`: the
    // try failed some other way, which is CoderHelm's own), and whether the
    // model had its say.
    let mut tries: Vec<Failed> = Vec::new();
    // The last merge that only lacked what it must keep.
    let mut lacking: Option<Merged> = None;
    let put_back = |lacking: Option<Merged>| {
        let m = lacking?;
        let text = keeps.put_back(&m.text)?;
        let ok = check_merged(path, &base, ours, theirs, &text).is_ok();
        (ok && keeps.check(&text).is_ok()).then_some(Merged { text, ..m })
    };
    for scope in [Scope::Hunk, Scope::Split] {
        let tried = match resolve_all(path, their_label, &pieces, scope, &mut room, model).await {
            Ok((text, by_model)) => check_merged(path, &base, ours, theirs, &text)
                .and_then(|()| {
                    keeps.check(&text).inspect_err(|_| {
                        lacking = Some(Merged {
                            text: text.clone(),
                            by_model,
                        });
                    })
                })
                .map(|()| Merged { text, by_model })
                .map_err(Failed::checks),
            Err(e) => Err(e),
        };
        match tried {
            Ok(m) => return Ok(m),
            Err(f) => {
                why.push(format!("{}: {}", scope.words(), f.why));
                // A hunk that is not asked about: the same on any try, so
                // there is no other, and it is what a person is asked.
                if let Some((o, t, too_large)) = &f.not_asked {
                    if let Some(m) = put_back(lacking) {
                        return Ok(m);
                    }
                    return Err(Refused {
                        why: why.join("; then "),
                        contested: Some(Contested::of(path, o, t, *too_large)),
                        again: Again::Settled,
                    });
                }
                tries.push(f);
            }
        }
    }
    if let Some(m) = put_back(lacking) {
        return Ok(m);
    }
    // Both tries had the model's reply refused, on the same hunk: its two
    // sides changed the same lines with incompatible intent.
    let contested = match (&tries[0].refused_hunk, &tries[1].refused_hunk) {
        (Some(a), Some(b)) if a == b => Some(Contested::of(path, &a.0, &a.1, false)),
        _ => None,
    };
    // The model had its say on both tries: the same three versions end the
    // same way, and are never put to it again.
    let again = if tries.iter().all(|f| f.answered) {
        Again::Settled
    } else {
        Again::MayPass
    };
    Err(Refused {
        why: why.join("; then "),
        contested,
        again,
    })
}

/// The merge git makes on its own: every change only one side made, and
/// nothing where both sides changed the same lines. For a file a tool
/// writes (a lockfile, a generated file) where no tool can write it again:
/// it is never put to a model, and a hunk both sides changed refuses it
/// (the reason; the caller says whose file it is).
pub fn merge_clean(
    path: &str,
    ancestor: Option<&str>,
    theirs: &str,
    ours: &str,
) -> Result<Merged, String> {
    let base = match ancestor {
        Some(a) => a.to_string(),
        None => shared_lines(ours, theirs),
    };
    let (b, o, t) = (lines(&base), lines(ours), lines(theirs));
    let pieces = merge3(&b, &o, &t);
    let overlaps = pieces
        .iter()
        .filter(|p| matches!(p, Piece::Conflict(_)))
        .count();
    if overlaps > 0 {
        return Err(format!(
            "both sides changed the same lines in {overlaps} {}",
            if overlaps == 1 { "place" } else { "places" }
        ));
    }
    merged_clean(path, &base, ours, theirs, &pieces)
}

/// The file `pieces` make when none of them is a conflict, checked like
/// any merge before it is returned.
fn merged_clean(
    path: &str,
    base: &str,
    ours: &str,
    theirs: &str,
    pieces: &[Piece<'_>],
) -> Result<Merged, String> {
    let text: String = pieces
        .iter()
        .map(|p| match p {
            Piece::Clean(ls) => join(ls),
            Piece::Conflict(_) => String::new(),
        })
        .collect();
    check_merged(path, base, ours, theirs, &text)
        .map(|()| Merged { text, by_model: 0 })
        .map_err(|e| format!("the mechanical merge failed its checks: {e}"))
}

// ─── Refusals remembered ────────────────────────────────────────────

/// The run record field that keeps the merges of the run's pull request
/// CoderHelm refused ([`Refusals`], as JSON).
pub const REFUSED_FIELD: &str = "merge_refused";

/// One file's three versions by their blobs: what a merge of it is a
/// function of.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Versions {
    /// The common ancestor's blob ("" when both sides added the path).
    #[serde(default)]
    pub ancestor: String,
    /// The branch's blob.
    pub ours: String,
    /// The base's blob.
    pub theirs: String,
}

/// A merge CoderHelm refused for good ([`Again::Settled`]), kept with the
/// three versions it was about.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RefusedMerge {
    pub path: String,
    pub versions: Versions,
    /// The branch's head when it was refused.
    #[serde(default)]
    pub head: String,
    /// The commit the branch and its base parted at.
    #[serde(default)]
    pub merge_base: String,
    /// Why, as the run page said it.
    pub why: String,
    /// The hunk a person was asked about, when one was.
    #[serde(default)]
    pub contested: Option<Contested>,
}

impl RefusedMerge {
    /// The refusal as it is given again for the same three versions: no
    /// model was asked this time.
    pub fn again(&self) -> Refused {
        Refused {
            why: self.why.clone(),
            contested: self.contested.clone(),
            again: Again::Known,
        }
    }
}

/// The merges of one pull request that were refused for good, the newest
/// of each path. The same three versions of a file are never put to a
/// model twice: a base that moves without changing them changes nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Refusals {
    #[serde(default)]
    pub files: Vec<RefusedMerge>,
}

impl Refusals {
    /// The most paths kept (the newest). Each holds its contested hunk as a
    /// person is shown it, a few kilobytes on the run record; a merge stops
    /// at its first refused file, so a pull request rarely has more than
    /// one or two.
    pub const MAX_FILES: usize = 8;
    /// The most of a refusal's reason kept.
    const WHY_BYTES: usize = 400;

    /// What the run record holds ("" and anything unreadable: none).
    pub fn parse(json: &str) -> Refusals {
        serde_json::from_str(json).unwrap_or_default()
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    /// The refusal of `path` with exactly these three versions.
    pub fn same(&self, path: &str, versions: &Versions) -> Option<&RefusedMerge> {
        self.files
            .iter()
            .find(|f| f.path == path && f.versions == *versions)
    }

    /// Keeps a settled refusal of `path`, in place of an older one of the
    /// same path. Any other refusal is not kept: another try may pass.
    pub fn remember(
        &mut self,
        path: &str,
        versions: Versions,
        (head, merge_base): (&str, &str),
        refused: &Refused,
    ) {
        if refused.again != Again::Settled {
            return;
        }
        self.files.retain(|f| f.path != path);
        self.files.push(RefusedMerge {
            path: path.to_string(),
            versions,
            head: head.to_string(),
            merge_base: merge_base.to_string(),
            why: common::truncate_str(&refused.why, Self::WHY_BYTES).to_string(),
            contested: refused.contested.clone(),
        });
        let over = self.files.len().saturating_sub(Self::MAX_FILES);
        self.files.drain(..over);
    }

    /// Whether a refusal was made with the branch at `head`: no other can
    /// still stand, since the branch's versions changed.
    pub fn any_at(&self, head: &str) -> bool {
        !head.is_empty() && self.files.iter().any(|f| f.head == head)
    }

    /// The refusals made with the branch at `head`, parted from its base at
    /// `merge_base`, newest first: the branch's and the ancestor's versions
    /// are then the ones refused, and only the base's can have changed.
    pub fn made_at(&self, head: &str, merge_base: &str) -> Vec<&RefusedMerge> {
        self.files
            .iter()
            .rev()
            .filter(|f| !head.is_empty() && f.head == head && f.merge_base == merge_base)
            .collect()
    }

    /// Whether a refusal made at `head` and `merge_base` still stands on a
    /// base that now holds `theirs` (a path's blob there): the same three
    /// versions, so a merge would be refused again with no model asked.
    pub fn stands(&self, head: &str, merge_base: &str, theirs: &HashMap<String, String>) -> bool {
        self.made_at(head, merge_base)
            .iter()
            .any(|f| theirs.get(&f.path) == Some(&f.versions.theirs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A model that answers from a list and counts what it was asked.
    pub(crate) struct Scripted {
        pub replies: Vec<String>,
        pub asked: Vec<HunkAsk>,
    }

    /// A scripted reply that stopped at the output limit.
    const CUT: &str = "\u{0}cut";

    #[async_trait::async_trait]
    impl HunkModel for Scripted {
        async fn resolve(&mut self, ask: &HunkAsk) -> Result<HunkReply, String> {
            self.asked.push(ask.clone());
            if self.replies.is_empty() {
                return Err("no reply left".into());
            }
            let text = self.replies.remove(0);
            Ok(match text.strip_suffix(CUT) {
                Some(start) => HunkReply {
                    text: start.to_string(),
                    cut: true,
                },
                None => HunkReply::whole(text),
            })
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

    #[test]
    fn an_ask_is_measured_before_it_is_sent() {
        // Three bytes a token, rounded up: an estimate that errs high.
        assert_eq!(tokens_of(""), 0);
        assert_eq!(tokens_of("ab"), 1);
        assert_eq!(tokens_of("abcd"), 2);
        let h = Hunk {
            base: vec!["let x = 1;\n"],
            ours: vec!["let x = one();\n", "let y = 2;\n"],
            theirs: vec!["let x = 2;\n"],
        };
        let m = measure(&h, "fn a() {\n", "}\n");
        // The reply may keep every line of both sides, and never more.
        assert_eq!(m.reply, 26usize.div_ceil(3) + 11usize.div_ceil(3));
        // The ask sends the ancestor's lines and the lines around them too.
        assert_eq!(m.ask, m.reply + 4 + 3 + 1);
        let mut room = Room::default();
        assert_eq!((room.reply, room.left), (REPLY_ROOM, FILE_ROOM));
        assert!(room.fits(&m));
        // After a reply to an ask this size was cut: not that size again,
        // nor a larger one; a smaller one still.
        room.cut_at(&m);
        assert!(!room.fits(&m));
        let smaller = Measure {
            reply: m.reply - 1,
            ask: m.ask - 1,
        };
        assert!(room.fits(&smaller));
        let room = Room::default();
        // Two sides that can't fit a reply: not asked, whatever is left.
        let long = "x".repeat(3 * REPLY_ROOM);
        let wide = Hunk {
            base: vec![],
            ours: vec![long.as_str()],
            theirs: vec!["y\n"],
        };
        assert!(!room.fits(&measure(&wide, "", "")));
    }

    #[test]
    fn a_hunk_that_cannot_fit_the_reply_is_split_and_never_asked_whole() {
        let base = "a\nb\nc\n";
        let ours = "a\nb1\nkeep\nc1\n";
        let theirs = "a\nb2\nkeep\nc2\n";
        // The whole hunk needs 8 tokens of reply; each part between the
        // lines the sides agree on needs 2.
        let room = Room {
            reply: 5,
            left: 1000,
            cut: None,
        };
        let mut m = scripted(&["b1\nb2\n", "c1\nc2\n"]);
        let got = run(merge_text_in(
            "x.txt",
            Some(base),
            theirs,
            ours,
            "main branch",
            room,
            &mut m,
        ))
        .unwrap();
        assert_eq!(got.text, "a\nb1\nb2\nkeep\nc1\nc2\n");
        assert_eq!(m.asked.len(), 2, "the whole hunk was never sent");
        for ask in &m.asked {
            assert!(ask.ours.lines().count() == 1 && ask.before.is_empty());
        }
    }

    #[test]
    fn a_part_still_too_large_is_refused_with_no_call_and_is_the_contested_hunk() {
        let base = "a\nb\nc\n";
        let ours = format!("a\n{}\nc\n", "ours ".repeat(40));
        let theirs = format!("a\n{}\nc\n", "theirs ".repeat(40));
        let room = Room {
            reply: 20,
            left: 1000,
            cut: None,
        };
        let mut m = scripted(&["never read"]);
        let err = run(merge_text_in(
            "x.txt",
            Some(base),
            &theirs,
            &ours,
            "main branch",
            room,
            &mut m,
        ))
        .unwrap_err();
        assert!(m.asked.is_empty(), "a hunk that can't fit was sent");
        assert!(err.why.contains("too large for a model to merge"), "{err}");
        // No second try: it would measure the same.
        assert!(!err.why.contains("smaller pieces"), "{err}");
        assert_eq!(err.again, Again::Settled);
        let c = err.contested.expect("the hunk a person is asked about");
        assert!(c.too_large);
        assert!(c.ours.starts_with("ours ours") && c.theirs.starts_with("theirs theirs"));
        assert_eq!((c.ours_lines, c.theirs_lines), (1, 1));
    }

    #[test]
    fn a_long_contested_side_is_shown_by_its_start_with_its_length() {
        let ours: String = (0..500).map(|n| format!("line {n} of ours\n")).collect();
        let c = Contested::of("x.txt", &ours, "one\n", true);
        assert_eq!(c.ours_lines, 500);
        assert!(c.ours.lines().count() <= SHOWN_LINES && c.ours.len() <= SHOWN_BYTES);
        assert!(c.ours.starts_with("line 0 of ours\n") && c.ours.ends_with('\n'));
        assert_eq!((c.theirs.as_str(), c.theirs_lines), ("one\n", 1));
        // One line longer than the whole limit: its start, never nothing.
        let c = Contested::of("x.txt", &"z".repeat(2 * SHOWN_BYTES), "", false);
        assert_eq!(c.ours.len(), SHOWN_BYTES);
        assert_eq!((c.theirs.as_str(), c.theirs_lines), ("", 0));
    }

    #[test]
    fn a_reply_cut_at_the_output_limit_is_refused_at_once_and_not_asked_again_at_that_size() {
        let base = "a\nb\nc\n";
        let ours = "a\nb1\nc\n";
        let theirs = "a\nb2\nc\n";
        // What there is of the cut reply would pass every check: it is
        // refused without a look, its end missing.
        let mut m = scripted(&[&format!("b1\nb2\n{CUT}"), "b1\nb2\n"]);
        let err = run(merge_text(
            "x.txt",
            Some(base),
            theirs,
            ours,
            "main branch",
            &mut m,
        ))
        .unwrap_err();
        assert_eq!(m.asked.len(), 1, "asked again at the size that was cut");
        assert!(err.why.contains("stopped at the output limit"), "{err}");
        assert!(err.why.contains("is not asked about again"), "{err}");
        assert_eq!(err.again, Again::Settled);
        // It is the contested hunk, and not for its size: two lines.
        let c = err.contested.expect("contested");
        assert!(!c.too_large);
        assert_eq!((c.ours.as_str(), c.theirs.as_str()), ("b1\n", "b2\n"));

        // Smaller parts of a hunk whose reply was cut are still asked.
        let ours = "a\nb1\nkeep\nc1\n";
        let theirs = "a\nb2\nkeep\nc2\n";
        let mut m = scripted(&[&format!("b1\nb2\n{CUT}"), "b1\nb2\n", "c1\nc2\n"]);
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
    }

    #[test]
    fn the_asks_about_one_file_draw_on_one_allowance() {
        let base = "a\nb\nc\nd\ne\n";
        let ours = "a\nb1\nc\nd1\ne\n";
        let theirs = "a\nb2\nc\nd2\ne\n";
        // Room for the first hunk's ask, not for the second's.
        let first = measure(
            &Hunk {
                base: vec!["b\n"],
                ours: vec!["b1\n"],
                theirs: vec!["b2\n"],
            },
            "a\n",
            "c\n",
        );
        let room = Room {
            reply: 1000,
            left: first.ask + 1,
            cut: None,
        };
        let mut m = scripted(&["b1\nb2\n", "d1\nd2\n"]);
        let err = run(merge_text_in(
            "x.txt",
            Some(base),
            theirs,
            ours,
            "main branch",
            room,
            &mut m,
        ))
        .unwrap_err();
        assert_eq!(m.asked.len(), 1, "an ask past the file's allowance");
        assert!(err.why.contains("left"), "{err}");
        let c = err.contested.expect("contested");
        assert_eq!((c.ours.as_str(), c.theirs.as_str()), ("d1\n", "d2\n"));
    }

    #[test]
    fn a_refusal_is_settled_only_when_the_model_had_its_say() {
        let base = "a\nb\nc\n";
        let ours = "a\nb1\nc\n";
        let theirs = "a\nb2\nc\n";
        // The model's replies refused on both tries: settled.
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
        assert_eq!(err.again, Again::Settled);
        assert!(err.settled());
        // The model never reached: another try may pass, nothing is kept.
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
        assert_eq!(err.again, Again::MayPass);
        // Reached on the first try only: the second may still pass.
        let mut m = scripted(&["I'll merge it.\n"]);
        let err = run(merge_text(
            "x.txt",
            Some(base),
            theirs,
            ours,
            "main branch",
            &mut m,
        ))
        .unwrap_err();
        assert_eq!(err.again, Again::MayPass);
        assert!(!Refused::own("the merged file doesn't parse").settled());
    }

    #[test]
    fn a_settled_refusal_is_kept_for_its_three_versions_and_no_other() {
        let versions = Versions {
            ancestor: "a0".into(),
            ours: "o1".into(),
            theirs: "t1".into(),
        };
        let settled = Refused {
            why: "merging each conflicting hunk: the reply has prose".into(),
            contested: Some(Contested::of("src/cart.ts", "ours\n", "theirs\n", false)),
            again: Again::Settled,
        };
        let mut kept = Refusals::default();
        // A failure another try may pass is not kept.
        kept.remember(
            "src/cart.ts",
            versions.clone(),
            ("head1", "fork1"),
            &Refused::own("the model couldn't merge a hunk"),
        );
        assert!(kept.is_empty());
        kept.remember(
            "src/cart.ts",
            versions.clone(),
            ("head1", "fork1"),
            &settled,
        );
        let again = kept.same("src/cart.ts", &versions).expect("kept").again();
        assert_eq!(again.again, Again::Known);
        assert_eq!(again.why, settled.why);
        assert_eq!(again.contested, settled.contested);
        // Another file, or any of the three versions changed: not the same.
        assert!(kept.same("src/order.ts", &versions).is_none());
        for changed in [
            Versions {
                theirs: "t2".into(),
                ..versions.clone()
            },
            Versions {
                ours: "o2".into(),
                ..versions.clone()
            },
            Versions {
                ancestor: "a1".into(),
                ..versions.clone()
            },
        ] {
            assert!(kept.same("src/cart.ts", &changed).is_none(), "{changed:?}");
        }
        // It round trips through the run record.
        assert_eq!(Refusals::parse(&kept.to_json()), kept);
        assert!(Refusals::parse("").is_empty() && Refusals::parse("{").is_empty());

        // A base that moved: the refusal stands while the base still holds
        // the version refused, with the branch and the fork where they were.
        let at = |sha: &str| HashMap::from([("src/cart.ts".to_string(), sha.to_string())]);
        assert!(kept.any_at("head1") && !kept.any_at("head2") && !kept.any_at(""));
        assert!(kept.stands("head1", "fork1", &at("t1")));
        assert!(!kept.stands("head1", "fork1", &at("t2")));
        assert!(!kept.stands("head2", "fork1", &at("t1")));
        assert!(!kept.stands("head1", "fork2", &at("t1")));
        assert!(!kept.stands("head1", "fork1", &HashMap::new()));
        assert!(!kept.stands("", "", &at("t1")));

        // The newest refusal of a path replaces the older, and the list is
        // bounded.
        let newer = Versions {
            theirs: "t2".into(),
            ..versions.clone()
        };
        kept.remember("src/cart.ts", newer.clone(), ("head1", "fork1"), &settled);
        assert_eq!(kept.files.len(), 1);
        assert!(kept.same("src/cart.ts", &versions).is_none());
        assert!(kept.same("src/cart.ts", &newer).is_some());
        for n in 0..(Refusals::MAX_FILES + 5) {
            kept.remember(&format!("src/f{n}.ts"), newer.clone(), ("h", "f"), &settled);
        }
        assert_eq!(kept.files.len(), Refusals::MAX_FILES);
        let newest = format!("src/f{}.ts", Refusals::MAX_FILES + 4);
        assert!(kept.same(&newest, &newer).is_some());
        assert!(kept.same("src/cart.ts", &newer).is_none());
    }

    /// A file a tool writes, where no tool can write it again: what git
    /// merges on its own is merged and checked; where both sides changed
    /// the same lines it is refused. No model is in it at all.
    #[test]
    fn a_clean_merge_takes_only_what_does_not_overlap() {
        let base = "a@1.0.0\nm@1.0.0\nz@1.0.0\n";
        let ours = "a@1.0.0\nb@2.0.0\nm@1.0.0\nz@1.0.0\n";
        let theirs = "a@1.0.0\nm@1.0.0\nz@1.1.0\n";
        let got = merge_clean("pnpm-lock.yaml", Some(base), theirs, ours).unwrap();
        assert_eq!(got.text, "a@1.0.0\nb@2.0.0\nm@1.0.0\nz@1.1.0\n");
        assert_eq!(got.by_model, 0);
        // Both raised the same line: refused with the reason, and no hunk to
        // put to anyone (the file is its tool's to write).
        let ours = "a@1.0.0\nm@1.0.0\nz@1.2.0\n";
        let err = merge_clean("pnpm-lock.yaml", Some(base), theirs, ours).unwrap_err();
        assert_eq!(err, "both sides changed the same lines in 1 place");
    }
}
