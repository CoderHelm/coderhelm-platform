//! What a person told CoderHelm to do on a pull request stays told.
//!
//! A person gave CoderHelm instructions on a pull request: leave this code
//! as it is, and why; the ticket is narrowed, so the data fixes outside the
//! code belong to another team; a website check that runs after a release is
//! no reason to hold the review; add no more test cases; add no logging, sets
//! or caches. Later reviews raised the same findings again, as blocks, and the
//! open threads asking for the narrowed work stayed open.
//!
//! The instructions are in what people wrote (the pull request's
//! description, its comments, the replies under CoderHelm's findings), and
//! every review, re-review, fix round and reply on that pull request reads
//! them: [`DIRECTIVES_RULE`] for the reviewer and the reply, [`FIX_ROUND_RULE`]
//! for the coder. A finding the reviewer says falls under one carries its
//! `directive` (the kind, then the person's own words), and [`enforce`] makes
//! it a note that cannot hold the merge, a required rule's finding included:
//! a person's words outrank a model-side step, and only a person's later
//! words change them. The reviewer may still disagree, once, in one short
//! evidenced line, never as a block. A thread asking for work a directive
//! puts outside the pull request settles as `withdrawn`.

use super::review_agent::Finding;

/// The reviewer's, and the reply's, instructions for what people told it.
pub const DIRECTIVES_RULE: &str = "PEOPLE'S DIRECTIVES: an instruction a person gave on this pull \
     request (in its description, a comment, or a reply under your finding) binds every review \
     of it until a person's later words change it. It is not a suggestion to weigh. The kinds: \
     `narrowed` (the ticket's scope was narrowed, in the description as a \"Narrowed:\" line or \
     in words: work outside it, such as data fixes another team owns, is not this pull \
     request's); `keep` (leave this code as it is, with the person's reason); `post-release` \
     (a check that can only run after release or a cache purge is a note for after release, \
     never a reason to hold the merge); `dont-add` (add no more test cases, logging, sets or \
     caches). A finding that falls under one gets `directive`: the kind, a colon, then the \
     person's own words copied (\"narrowed: data fixes outside the code belong to another \
     team\"); it never blocks, a required rule's finding included. An earlier thread of yours \
     asking for work a directive puts out of scope gets prior status `withdrawn`. You may \
     disagree once, in one short line that cites the evidence, in your summary; never as a \
     block, and never again on later reviews. ";

/// The coder's instruction, in a fix round, for what people told it.
pub const FIX_ROUND_RULE: &str = "\n\nPEOPLE'S DIRECTIVES: what a person wrote on this pull \
     request (its description, comments and replies) binds this round. Where they said to leave \
     code as it is, do not change it back. Where the ticket was narrowed (a \"Narrowed:\" line), \
     do not do the narrowed work, and do not fix findings that ask for it. Where they said a \
     check belongs after release, it is no work for this round. Where they said not to add test \
     cases, logging, sets or caches, add none, even if a finding asks. Only a person's later \
     words change this. If you disagree, say so once in one short line with the evidence and \
     carry on.";

/// The kind of a directive, from a finding's `directive` tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Narrowed,
    Keep,
    PostRelease,
    DontAdd,
}

impl Kind {
    fn parse(word: &str) -> Option<Kind> {
        match word
            .trim()
            .to_ascii_lowercase()
            .replace(['_', ' '], "-")
            .as_str()
        {
            "narrowed" | "narrow" | "out-of-scope" => Some(Kind::Narrowed),
            "keep" | "keep-as-is" | "leave" => Some(Kind::Keep),
            "post-release" | "after-release" | "postrelease" => Some(Kind::PostRelease),
            "dont-add" | "don't-add" | "do-not-add" | "no-add" => Some(Kind::DontAdd),
            _ => None,
        }
    }

    /// What the finding says about itself once a directive covers it.
    fn why(self, words: &str) -> String {
        let said = format!("\"{}\"", words.trim().trim_end_matches('.'));
        match self {
            Kind::Narrowed => {
                format!("A note, not a block: a person narrowed this pull request ({said}), so this work is outside it.")
            }
            Kind::PostRelease => {
                format!("A note for after release, not a block: a person said this check belongs after release ({said}).")
            }
            Kind::Keep => {
                format!("A note, not a block: a person said to leave this as it is ({said}).")
            }
            Kind::DontAdd => {
                format!("A note, not a block: a person said not to add this ({said}).")
            }
        }
    }
}

/// A tag split into its kind and the person's words. None when it names no
/// kind or quotes no words: a tag with nothing from a person behind it is
/// not a directive.
pub fn parse_tag(tag: &str) -> Option<(Kind, String)> {
    let (kind, words) = tag.split_once(':')?;
    let words = words.trim();
    (words.len() >= 6).then_some(())?;
    Some((Kind::parse(kind)?, words.to_string()))
}

/// The lines of a description that narrow the ticket: a `Narrowed: ...`
/// line, and the lines of a section headed "Narrowed" or "Not in this
/// ticket" (a heading, then its list, up to the next heading or the end).
pub fn narrowed_lines(description: &str) -> Vec<String> {
    let clean = |l: &str| {
        l.trim()
            .trim_start_matches(['-', '*', '>', '#', ' '])
            .trim()
            .trim_start_matches("**")
            .trim()
            .to_string()
    };
    let is_heading = |l: &str| {
        let l = l.trim();
        l.starts_with('#') || (l.starts_with("**") && l.trim_end_matches(':').ends_with("**"))
    };
    let names_scope = |l: &str| {
        let l = clean(l).to_ascii_lowercase();
        l.starts_with("narrowed") || l.starts_with("not in this ticket")
    };
    let mut out = Vec::new();
    let mut inside = false;
    let mut got_item = false;
    for raw in description.lines() {
        let l = raw.trim();
        if l.is_empty() {
            // A blank line after the section's first item ends it.
            if got_item {
                inside = false;
            }
            continue;
        }
        if is_heading(l) {
            inside = names_scope(l) && clean(l).trim_end_matches([':', '*']).len() < 40;
            got_item = false;
            if inside {
                continue;
            }
        }
        let c = clean(l);
        if c.get(..9)
            .is_some_and(|p| p.eq_ignore_ascii_case("narrowed:"))
        {
            let rest = c[9..].trim().trim_start_matches("**").trim().to_string();
            if !rest.is_empty() {
                out.push(rest);
            }
        } else if inside && !c.is_empty() {
            got_item = true;
            out.push(c);
        }
    }
    out
}

const STOPWORDS: &[&str] = &[
    "that", "this", "with", "from", "have", "will", "when", "than", "then", "they", "their",
    "there", "into", "each", "every", "must", "should", "only", "also", "does", "been", "were",
    "what", "your", "about", "belong", "belongs",
];

/// The words of `text` that say something: four letters or more, lower
/// case, no stopwords.
pub fn significant(text: &str) -> Vec<String> {
    let mut w: Vec<String> = text
        .to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() >= 4 && !STOPWORDS.contains(w))
        .map(str::to_string)
        .collect();
    w.sort();
    w.dedup();
    w
}

/// Whether `words` (a directive's quoted words) are in what people wrote
/// (`said`: the description, the conversation and the replies): most of
/// the quote's significant words, and at least two of them.
pub fn said_by_people(words: &str, said: &str) -> bool {
    let q = significant(words);
    let s = significant(said);
    let shared = q.iter().filter(|w| s.contains(w)).count();
    shared >= 2.min(q.len()) && shared * 100 >= q.len() * 70
}

/// Makes each finding that falls under a person's directive a note that
/// can't hold the merge, whatever rule or step raised it. The directive
/// counts only when its quoted words are in what people wrote (`said`), and
/// never for a security or data finding. Returns how many.
pub fn enforce(findings: &mut [Finding], said: &str) -> usize {
    let mut n = 0;
    for f in findings.iter_mut() {
        let Some((kind, words)) = f.directive.as_deref().and_then(parse_tag) else {
            continue;
        };
        let risky = ["security", "data"]
            .iter()
            .any(|c| f.category.eq_ignore_ascii_case(c));
        if risky || !said_by_people(&words, said) {
            continue;
        }
        f.exempt = Some("a person's directive on this pull request".to_string());
        f.required = None;
        f.premise = None;
        super::review_policy::demote(f, &kind.why(&words));
        n += 1;
    }
    n
}

#[cfg(test)]
mod tests {
    use super::*;

    fn finding(title: &str, directive: Option<&str>) -> Finding {
        Finding {
            file: "api/src/units.py".into(),
            line: 3,
            severity: "blocking".into(),
            category: "correctness".into(),
            title: title.into(),
            body: "b".into(),
            evidence: Some("verified-defect".into()),
            caused_by_diff: Some(true),
            directive: directive.map(str::to_string),
            ..Default::default()
        }
    }

    #[test]
    fn a_tag_needs_a_kind_and_a_persons_words() {
        assert!(parse_tag("narrowed: data fixes belong to another team").is_some());
        assert!(parse_tag("post-release: the site check runs after the purge").is_some());
        assert!(parse_tag("narrowed:").is_none());
        assert!(parse_tag("because: a reason of my own").is_none());
        assert!(parse_tag("no colon here").is_none());
    }

    #[test]
    fn the_description_narrows_the_ticket() {
        let body = "Fixes the units.\n\n**Narrowed:** data fixes outside the code belong to another team.\n- Narrowed: no backfill";
        assert_eq!(
            narrowed_lines(body),
            vec![
                "data fixes outside the code belong to another team.".to_string(),
                "no backfill".to_string()
            ]
        );
        assert!(narrowed_lines("Nothing narrowed here").is_empty());
    }

    #[test]
    fn a_covered_finding_is_a_note_even_under_a_required_rule() {
        let mut held = finding(
            "A data fix is missing",
            Some("narrowed: data fixes belong to another team"),
        );
        held.required = Some("a rule".into());
        held.premise = Some("a premise".into());
        let mut open = finding("A real defect", None);
        let mut bare = finding("Tagged with nothing behind it", Some("narrowed:"));
        let said = "Narrowed: data fixes outside the code belong to another team.";
        let n = enforce(std::slice::from_mut(&mut held), said);
        assert_eq!(n, 1);
        assert!(!held.holds_merge());
        assert!(held.body.contains("narrowed this pull request"));
        assert_eq!(enforce(std::slice::from_mut(&mut open), said), 0);
        assert!(open.holds_merge());
        assert_eq!(enforce(std::slice::from_mut(&mut bare), said), 0);
        assert!(bare.holds_merge());
        // Words nobody wrote, and a security finding, are never a directive.
        let mut invented = finding(
            "A real defect",
            Some("keep: leave this code exactly as it is"),
        );
        assert_eq!(enforce(std::slice::from_mut(&mut invented), said), 0);
        assert!(invented.holds_merge());
        let mut secret = finding(
            "A key is logged",
            Some("narrowed: data fixes belong to another team"),
        );
        secret.category = "security".into();
        assert_eq!(enforce(std::slice::from_mut(&mut secret), said), 0);
        assert!(secret.holds_merge());
    }
}

#[cfg(test)]
mod section_tests {
    use super::*;

    #[test]
    fn a_line_of_multibyte_characters_is_read_not_a_panic() {
        let body = "🚀🚀🚀 shipped\nÀÀÀÀÀ accents here\nNarrowed: no backfill\n日本語日本語日本語";
        assert_eq!(narrowed_lines(body), vec!["no backfill".to_string()]);
    }

    #[test]
    fn a_narrowed_or_not_in_this_ticket_section_is_read() {
        let body = "Does the thing.\n\n## Not in this ticket\n- Old rows in the table\n- The index resync\n\n## Testing\n- ran the suite";
        assert_eq!(
            narrowed_lines(body),
            vec![
                "Old rows in the table".to_string(),
                "The index resync".to_string()
            ]
        );
        let body = "**Narrowed**\n- data fixes\n\nSummary\nmore";
        assert_eq!(narrowed_lines(body), vec!["data fixes".to_string()]);
    }
}
