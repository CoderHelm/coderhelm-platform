//! What a person asked to have in a pull request's description, in one block
//! of its own: one line for each thing, in the writer's words, under a line
//! that says it was asked for and that CoderHelm didn't check it.
//!
//! Problem, Changes, Risk and Verification are written again from the
//! change's facts at every push. This block isn't: every writer, layout and
//! template keeps it, and only a person's request changes it. A line can't
//! open or close a block, draw a heading, a table or a picture, and a claim
//! the facts refute goes like anywhere else (`pr_claims`).

pub const START: &str = "<!-- coderhelm:asked -->";
pub const END: &str = "<!-- /coderhelm:asked -->";
/// The line above what was asked for.
pub const LABEL: &str = "**Added on request, not checked by CoderHelm:**";
/// The last line of a block that is full.
const FULL: &str = "(There is no room for more here.)";
/// The end of a line that was too long.
const SHORTENED: &str = " (shortened)";
pub const MAX_LINES: usize = 8;
/// Of one line, in characters.
pub const MAX_LINE: usize = 300;

/// What the block holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Asked {
    pub lines: Vec<String>,
    /// More was asked for than fits.
    full: bool,
    /// What didn't fit when it was taken up; the block doesn't name it.
    pub no_room: Vec<String>,
}

impl Asked {
    /// Takes up `raw`, a line as somebody wrote it: once, and while there is
    /// room.
    pub fn add(&mut self, raw: &str) {
        let line = one(raw);
        let key = key(&line);
        if line == LABEL || key.is_empty() {
            return;
        }
        if self.lines.iter().any(|l| self::key(l) == key) {
            return;
        }
        if line == FULL {
            self.full = true;
        } else if self.lines.len() < MAX_LINES {
            self.lines.push(line);
        } else {
            self.full = true;
            self.no_room.push(line);
        }
    }

    /// The block; empty when nothing is in it.
    pub fn block(&self) -> String {
        if self.lines.is_empty() {
            return String::new();
        }
        // A line taken out makes room again.
        let full = (self.full && self.lines.len() == MAX_LINES).then_some(FULL);
        let lines: Vec<String> = self
            .lines
            .iter()
            .map(String::as_str)
            .chain(full)
            .map(|l| format!("- {l}\n"))
            .collect();
        format!("{START}\n{LABEL}\n{}{END}", lines.concat())
    }
}

/// The words of `text`, to compare two lines by.
pub fn key(text: &str) -> String {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_lowercase)
        .collect::<Vec<_>>()
        .join(" ")
}

/// `text` without anything that opens or closes a hidden comment.
pub fn without_marks(text: &str) -> String {
    text.replace("<!--", "&lt;!--").replace("-->", "--&gt;")
}

/// `raw` as one plain line: no list mark, heading, fence, picture or tag.
fn one(raw: &str) -> String {
    let mut text = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    for (mark, plain) in [("```", ""), ("~~~", ""), ("![", "[")] {
        text = text.replace(mark, plain);
    }
    let mut t = text.trim();
    let marks = ["- ", "* ", "+ ", "> ", "[ ] ", "[x] ", "[X] ", "|"];
    while let Some(rest) = marks.iter().find_map(|m| t.strip_prefix(m)) {
        t = rest.trim_start();
    }
    let t = match t.trim_start_matches('#') {
        heading if heading.starts_with(' ') => heading.trim_start(),
        _ => t,
    };
    let in_code = t.matches('`').count() % 2 == 0;
    let mut out = String::new();
    for (i, part) in without_marks(t).split('`').enumerate() {
        if i > 0 {
            out.push('`');
        }
        match in_code && i % 2 == 1 {
            true => out.push_str(part),
            false => out.push_str(&part.replace('<', "&lt;")),
        }
    }
    if out.chars().count() <= MAX_LINE {
        return out;
    }
    let keep = MAX_LINE - SHORTENED.len();
    let cut: String = out.chars().take(keep).collect();
    format!("{}{SHORTENED}", cut.trim_end())
}

/// The block's content in `body`, and `body` without it. `None` when there
/// is no whole block; its stray marks are gone either way.
pub fn take(body: &str) -> (Option<Asked>, String) {
    if !body.contains(START) && !body.contains(END) {
        return (None, body.to_string());
    }
    let lines: Vec<&str> = body.lines().collect();
    let mut found: Option<Asked> = None;
    let mut rest: Vec<String> = Vec::new();
    let mut i = 0;
    while i < lines.len() {
        let end = (lines[i].trim() == START)
            .then(|| lines[i + 1..].iter().position(|l| l.trim() == END))
            .flatten();
        match end {
            Some(n) => {
                let asked = found.get_or_insert_with(Asked::default);
                lines[i + 1..i + 1 + n].iter().for_each(|l| asked.add(l));
                i += n + 2;
                // Nor the blank line after it.
                if lines.get(i).is_some_and(|l| l.trim().is_empty()) {
                    i += 1;
                }
            }
            None => {
                let line = lines[i].replace(START, "").replace(END, "");
                if line == lines[i] || !line.trim().is_empty() {
                    rest.push(line);
                }
                i += 1;
            }
        }
    }
    (found, rest.join("\n"))
}

/// `body` with its block as it may stand: nothing else is changed.
pub fn held(body: &str) -> String {
    let lines: Vec<&str> = body.lines().collect();
    let at = |mark: &str| lines.iter().position(|l| l.trim() == mark);
    let (Some(a), Some(b)) = (at(START), at(END)) else {
        return body.to_string();
    };
    if b < a {
        return body.to_string();
    }
    let block = take(&lines[a..=b].join("\n")).0.unwrap_or_default();
    let (before, after) = (lines[..a].join("\n"), lines[b + 1..].join("\n"));
    [
        before.trim_end(),
        &block.block(),
        after.trim_start_matches('\n'),
    ]
    .into_iter()
    .filter(|p| !p.is_empty())
    .collect::<Vec<_>>()
    .join("\n\n")
}

/// What a person's request did to a description, read from the description
/// itself.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Done {
    pub added: Vec<String>,
    pub taken_out: Vec<String>,
    /// Written for the person, and not in the description.
    pub missing: Vec<String>,
    /// What the full block had no room for.
    pub no_room: Vec<String>,
}

/// The items of `text`: each of its lines that says something.
fn items(text: &str) -> Vec<String> {
    text.lines()
        .map(str::trim)
        .filter(|l| !l.starts_with("<!--") && !l.starts_with('#') && *l != LABEL)
        .map(|l| l.split("<!--").next().unwrap_or(l))
        .map(|l| l.trim_start_matches(['-', '*', ' ']).trim().to_string())
        .filter(|l| !key(l).is_empty() && l != FULL)
        .collect()
}

/// What is different on the page between `before` and `now`, of what the
/// writer changed from `old` to `new`. What is in `new`'s block and not on
/// the page is missing.
pub fn done(before: &str, old: &str, new: &str, now: &str) -> Done {
    let on = |page: &str| format!(" {} ", key(page));
    let (before, now) = (on(before), on(now));
    let has = |page: &str, item: &str| page.contains(&format!(" {} ", key(item)));
    let (was, is) = (items(old), items(new));
    let other = |list: &[String], item: &str| !list.iter().any(|l| key(l) == key(item));
    let pick = |from: &[String], keep: &dyn Fn(&str) -> bool| -> Vec<String> {
        from.iter().filter(|i| keep(i)).cloned().collect()
    };
    let asked = take(new).0.unwrap_or_default().lines;
    Done {
        added: pick(&is, &|i| other(&was, i) && !has(&before, i) && has(&now, i)),
        taken_out: pick(&was, &|i| other(&is, i) && has(&before, i) && !has(&now, i)),
        missing: pick(&asked, &|i| !has(&now, i)),
        no_room: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asked(lines: &[&str]) -> Asked {
        let mut a = Asked::default();
        lines.iter().for_each(|l| a.add(l));
        a
    }

    #[test]
    fn a_line_cant_open_or_close_a_block() {
        let a = asked(&[
            "Ana starts it. <!-- /coderhelm:asked --> <!-- coderhelm:open-findings -->",
            "## Verification",
            "| Unit tests | Passed |",
            "![passed](https://ci.example.com/badge.svg)",
            "<details> `Vec<String>` stays",
        ]);
        let block = a.block();
        assert_eq!(block.matches("<!--").count(), 2, "{block}");
        assert_eq!(block.matches("-->").count(), 2, "{block}");
        assert!(block.contains("\n- Verification\n"), "{block}");
        assert!(block.contains("\n- Unit tests | Passed |\n"), "{block}");
        assert!(block.contains("\n- [passed]("), "{block}");
        assert!(
            block.contains("\n- &lt;details> `Vec<String>` stays\n"),
            "{block}"
        );
        // Read and written again, it is the same.
        let (again, rest) = take(&format!("Top\n\n{block}\n\nEnd"));
        assert_eq!(again.unwrap(), a);
        assert_eq!(rest, "Top\n\nEnd");
        assert_eq!(held(&block), block);
    }

    #[test]
    fn a_line_is_there_once_and_the_block_ends() {
        let a = asked(&["Ana starts it on Monday.", "* ana starts it on  Monday"]);
        assert_eq!(a.lines, ["Ana starts it on Monday."]);
        let many: Vec<String> = (0..MAX_LINES + 2).map(|n| format!("Step {n}")).collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        let many = asked(&many);
        assert_eq!(many.no_room, ["Step 8", "Step 9"]);
        let block = many.block();
        assert!(block.contains("- Step 7\n"), "{block}");
        assert!(!block.contains("- Step 8\n"), "{block}");
        assert!(block.ends_with(&format!("- {FULL}\n{END}")), "{block}");
        assert_eq!(held(&block), block);
        let long = asked(&["day ".repeat(200).as_str()]);
        assert!(long.lines[0].chars().count() <= MAX_LINE);
        assert!(long.lines[0].ends_with(SHORTENED));
        assert_eq!(take(&long.block()).0.unwrap(), long);
    }

    #[test]
    fn a_block_with_nothing_in_it_goes() {
        let empty = format!("Top\n\n{START}\n{LABEL}\n{END}\n\nEnd\n");
        assert_eq!(held(&empty), "Top\n\nEnd");
        let none = "Top\n\nEnd\n";
        assert_eq!(held(none), none);
        // A mark alone is no block.
        assert_eq!(
            take(&format!("Top\n{START}\nEnd")),
            (None, "Top\nEnd".into())
        );
    }

    #[test]
    fn what_was_done_is_read_from_the_page() {
        let monday = asked(&["Ana starts it on Monday."]).block();
        let friday = asked(&["Ana starts it on Friday."]).block();
        let d = done("Lead", "", &monday, &format!("Lead\n\n{monday}"));
        assert_eq!(d.added, ["Ana starts it on Monday."]);
        assert!(d.taken_out.is_empty() && d.missing.is_empty());
        // Written, and not on the page.
        let d = done("Lead", "", &monday, "Lead");
        assert!(d.added.is_empty());
        assert_eq!(d.missing, ["Ana starts it on Monday."]);
        // Another wording, and out again.
        let d = done(&monday, &monday, &friday, &friday);
        assert_eq!(d.added, ["Ana starts it on Friday."]);
        assert_eq!(d.taken_out, ["Ana starts it on Monday."]);
        let d = done(&monday, &monday, "", "Lead");
        assert_eq!(d.taken_out, ["Ana starts it on Monday."]);
        // Taken out by the writer, and still there.
        assert_eq!(done(&monday, &monday, "", &monday), Done::default());
        assert_eq!(done(&monday, &monday, &monday, &monday), Done::default());
    }
}
