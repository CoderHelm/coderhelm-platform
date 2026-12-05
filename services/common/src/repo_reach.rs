//! Every agent reads every repository of the team's installation, and no
//! text CoderHelm posts says it can't.
//!
//! A person asked on a pull request why a card read "Ages 1 - 4 years" for
//! data of 3 months to 4 years. The answer named the website's age
//! formatter as the cause and said it couldn't open that formatter from
//! this repository, so the rounding wasn't confirmed. The website was
//! another repository the same team had connected, and CoderHelm's GitHub
//! app could read it. The round that answered had only the tools of the
//! repository it worked in.
//!
//! Two invariants, enforced in code:
//!
//! - **Every agent has the installation.** [`defs`] are the read-only
//!   cross-repository tools ([`LIST_REPOS`], [`READ_REPO_FILE`],
//!   [`SEARCH_REPO`]) over every repository the team's GitHub installation
//!   can read, and [`prompt`] tells the model so. The worker offers them in
//!   its one model loop (`agent::provider`), so the coder, every fix round,
//!   the reviewer, ticket replies and triage all have them; Chat and team
//!   agents read the same repositories through their own code tools.
//! - **No claim of blindness without a refusal.** Person-facing text that
//!   says CoderHelm can't see, open, access, read or confirm something
//!   ([`claim`]) is rejected ([`allowed`]) unless a tool call in the same
//!   turn returned a refusal ([`Refusal`]), and then the sentence must name
//!   that repository or path and the refusal. A loop's answer that fails is
//!   sent back once to look first, and what still fails is taken out
//!   ([`strip`]) before anyone reads it.

use std::sync::LazyLock;

use regex::Regex;
use serde_json::{json, Value};

use crate::repo_read::{CodeReader, ReadError};

/// Lists the installation's repositories.
pub const LIST_REPOS: &str = "list_repos";
/// Reads a file of any of them, by lines.
pub const READ_REPO_FILE: &str = "read_repo_file";
/// Searches code in one or all of them.
pub const SEARCH_REPO: &str = "search_repo";
/// The cross-repository tools, in the order they are offered.
pub const TOOLS: [&str; 3] = [LIST_REPOS, READ_REPO_FILE, SEARCH_REPO];

/// Most repositories listed for one loop.
pub const MAX_REPOS: usize = 500;
/// Most search hits returned for one call.
const MAX_HITS: usize = 20;

/// The words every agent's system prompt carries, naming its own tools to
/// list repositories, read a file and search code.
pub fn prompt_for(list: &str, read: &str, search: &str) -> String {
    format!(
        "Every repository in the team's GitHub installation is readable to you, not only the \
         one this work is in: list them with {list}, read any file with {read}, and search \
         code with {search}. When an answer or a cause lies in another repository (a website, \
         an app, a shared library), read it there and cite the exact file and line. Look \
         before answering: never write that you can't open, see, access or confirm something \
         you haven't tried to read. Only when a read was refused, name the repository or path \
         and the refusal it returned."
    )
}

/// [`prompt_for`] with this module's tools.
pub fn prompt() -> String {
    prompt_for(LIST_REPOS, READ_REPO_FILE, SEARCH_REPO)
}

/// True for one of the cross-repository tools.
pub fn is_reach_tool(name: &str) -> bool {
    TOOLS.contains(&name)
}

/// The tools' definitions (`name`, `description`, `input_schema`).
pub fn defs() -> Vec<Value> {
    let repo = json!({
        "type": "string",
        "description": "The repository, as owner/name or its name alone (list_repos names them)"
    });
    vec![
        json!({
            "name": LIST_REPOS,
            "description": "List every repository the team's GitHub installation can read, with its default branch and description. Use it to find where code lives when it isn't in the repository this work is in.",
            "input_schema": {"type": "object", "properties": {}}
        }),
        json!({
            "name": READ_REPO_FILE,
            "description": "Read a file of any repository in the team's installation (read only), by line range, at its default branch. The reply numbers the lines and gives the link to cite them.",
            "input_schema": {"type": "object", "properties": {
                "repo": repo,
                "path": {"type": "string", "description": "The file's path in that repository"},
                "start_line": {"type": "integer", "description": "First line (1-based); leave out for the top"},
                "end_line": {"type": "integer", "description": "Last line; leave out for a page"}
            }, "required": ["repo", "path"]}
        }),
        json!({
            "name": SEARCH_REPO,
            "description": "Search code in one repository of the team's installation, or in all of them when `repo` is left out (read only). Returns files with matching lines.",
            "input_schema": {"type": "object", "properties": {
                "query": {"type": "string", "description": "Words, a name or a string to find"},
                "repo": repo
            }, "required": ["query"]}
        }),
    ]
}

/// A read a tool call was refused: the repository, the path (empty for a
/// listing or a search), the status and the host's words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub repo: String,
    pub path: String,
    pub status: u16,
    pub said: String,
}

/// What one cross-repository call came to: the model's reply, and the
/// refusal when the read was refused.
#[derive(Debug, Clone, PartialEq)]
pub struct Outcome {
    pub text: String,
    pub refusal: Option<Refusal>,
}

/// The status a read error stands for: 404 for what isn't there, the
/// host's own status when it named one, 503 otherwise.
pub fn status_of(e: &ReadError) -> u16 {
    static STATUS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"status (\d{3})").expect("regex"));
    match e {
        ReadError::NotFound(_) => 404,
        ReadError::Unavailable(m) => STATUS
            .captures(m)
            .and_then(|c| c[1].parse().ok())
            .unwrap_or(503),
    }
}

fn refused(repo: &str, path: &str, e: &ReadError) -> Outcome {
    let status = status_of(e);
    Outcome {
        text: format!("Refused ({status}): {e}"),
        refusal: Some(Refusal {
            repo: repo.to_string(),
            path: path.to_string(),
            status,
            said: e.to_string(),
        }),
    }
}

/// The outcome of a call when the team has no installation to read: a
/// refusal, said as it is.
pub fn without_access(name: &str, why: &str) -> Outcome {
    Outcome {
        text: format!("Refused (403): {why}"),
        refusal: Some(Refusal {
            repo: String::new(),
            path: String::new(),
            status: 403,
            said: format!("{name}: {why}"),
        }),
    }
}

fn line_of(input: &Value, key: &str) -> Option<usize> {
    input[key]
        .as_u64()
        .or_else(|| input[key].as_str().and_then(|s| s.trim().parse().ok()))
        .map(|n| n as usize)
        .filter(|n| *n > 0)
}

/// Runs one cross-repository call over `reader`.
pub async fn call(reader: &CodeReader<'_>, name: &str, input: &Value) -> Outcome {
    let repo = input["repo"].as_str().unwrap_or("").trim();
    match name {
        LIST_REPOS => {
            let mut text = format!(
                "{} repositories in the team's installation:\n",
                reader.repos().len()
            );
            for r in reader.repos() {
                text.push_str(&format!("- {} (default branch {})", r.name, r.branch));
                if let Some(role) = &r.role {
                    text.push_str(&format!(", {role}"));
                }
                if let Some(d) = &r.description {
                    text.push_str(&format!(": {d}"));
                }
                text.push('\n');
            }
            Outcome {
                text,
                refusal: None,
            }
        }
        READ_REPO_FILE => {
            let path = input["path"].as_str().unwrap_or("").trim();
            match reader
                .read(
                    repo,
                    path,
                    line_of(input, "start_line"),
                    line_of(input, "end_line"),
                )
                .await
            {
                Ok(slice) => Outcome {
                    text: format!(
                        "{}\nCite as {}/{}:{}-{} ({})",
                        slice.numbered(),
                        slice.repo,
                        slice.path,
                        slice.start,
                        slice.end,
                        slice.url()
                    ),
                    refusal: None,
                },
                Err(e) => refused(repo, path, &e),
            }
        }
        SEARCH_REPO => {
            let query = input["query"].as_str().unwrap_or("");
            let repos: Vec<String> = if repo.is_empty() {
                Vec::new()
            } else {
                vec![repo.to_string()]
            };
            match reader.search(&repos, query).await {
                Ok(hits) if hits.is_empty() => Outcome {
                    text: format!("Nothing matched `{query}`."),
                    refusal: None,
                },
                Ok(hits) => {
                    let mut text = String::new();
                    for h in hits.iter().take(MAX_HITS) {
                        text.push_str(&format!("{} {}\n", h.repo, h.path));
                        for f in h.fragments.iter().take(3) {
                            text.push_str(&format!("    {}\n", f.trim()));
                        }
                    }
                    Outcome {
                        text,
                        refusal: None,
                    }
                }
                Err(e) => refused(repo, "", &e),
            }
        }
        _ => Outcome {
            text: format!("{name} isn't a cross-repository tool."),
            refusal: None,
        },
    }
}

/// A refusal another read tool's error stands for: a 401, 403, 404 or 410
/// it names, with the repository and path of its call.
pub fn refusal_in(name: &str, input: &Value, error: &str) -> Option<Refusal> {
    static CODE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\b(401|403|404|410)\b").expect("regex"));
    static GONE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)\b(?:wasn't found|was not found|not found|there is no)\b").expect("regex")
    });
    let status = match CODE.captures(error) {
        Some(c) => c[1].parse().ok()?,
        None if GONE.is_match(error) => 404,
        None => return None,
    };
    Some(Refusal {
        repo: input["repo"].as_str().unwrap_or_default().to_string(),
        path: input["path"].as_str().unwrap_or_default().to_string(),
        status,
        said: format!("{name}: {}", crate::truncate_str(error, 300)),
    })
}

// ── The guard on what people read ──────────────────────────────────────────

/// A sentence in which CoderHelm says, in the first person, that it can't
/// see, open, access, read or confirm something: every alternative has its
/// subject (I, we, CoderHelm, the agent). A sentence about the code or the
/// product ("the function can't access the cache", "users cannot open the
/// page", "anonymous users have no access to /admin") is never one.
static CLAIM: LazyLock<Regex> = LazyLock::new(|| {
    let not = r"(?:can['’]?t|cannot|can not|couldn['’]?t|could not|am unable to|was unable to|were unable to|unable to|am not able to|wasn['’]?t able to|weren['’]?t able to|not able to|have no way to|had no way to)";
    let lack = r"(?:don['’]?t|do not|doesn['’]?t|does not|didn['’]?t|did not)\s+have";
    let who = r"(?:I|we|CoderHelm|the agent)";
    let alternatives = [
        format!(
            r"\b{who}\s+{not}\s+(?:\w+\s+){{0,2}}?(?:open|see|access|read|view|reach|inspect|look at|look into|check|confirm|verify)\b"
        ),
        format!(r"\b{who}\s+{lack}\s+(?:\w+\s+){{0,2}}?(?:access|visibility|permission)\b"),
        format!(r"\b{who}\s+(?:have|has|had)\s+no\s+(?:access|visibility)\b"),
        format!(
            r"\boutside\s+(?:of\s+)?(?:this|the current)\s+(?:repo|repository),?\s+so\s+{who}\b"
        ),
        format!(
            r"\bso\s+{who}\s+(?:haven['’]?t|have not|hasn['’]?t|has not)\s+(?:confirmed|verified)\b"
        ),
    ];
    Regex::new(&format!("(?i){}", alternatives.join("|"))).expect("regex")
});

/// Words that name a refusal in a sentence.
const REFUSAL_WORDS: &[&str] = &[
    "not found",
    "forbidden",
    "refused",
    "denied",
    "wasn't found",
    "was not found",
];

/// The first sentence of `text` that claims CoderHelm can't see something,
/// or `None`.
pub fn claim(text: &str) -> Option<String> {
    sentences(text)
        .into_iter()
        .find(|s| CLAIM.is_match(s))
        .map(|s| s.trim().to_string())
}

/// Whether `sentence` names one of `refusals` the way an honest line does:
/// the repository (its full or short name) or the path, and the refusal
/// (its status, or a word for it).
fn names_refusal(sentence: &str, refusals: &[Refusal]) -> bool {
    let low = sentence.to_lowercase();
    refusals.iter().any(|r| {
        let short = r.repo.rsplit('/').next().unwrap_or(&r.repo);
        let place = (!r.path.is_empty() && low.contains(&r.path.to_lowercase()))
            || (!r.repo.is_empty() && low.contains(&r.repo.to_lowercase()))
            || (short.len() > 2 && low.contains(&short.to_lowercase()));
        let how =
            low.contains(&r.status.to_string()) || REFUSAL_WORDS.iter().any(|w| low.contains(w));
        place && how
    })
}

/// `Ok` when every claim in `text` of not seeing something is backed by a
/// refusal a tool returned in the same turn (`refusals`) and names it;
/// `Err` with the first sentence that isn't.
pub fn allowed(text: &str, refusals: &[Refusal]) -> Result<(), String> {
    for s in sentences(text) {
        if CLAIM.is_match(&s) && !names_refusal(&s, refusals) {
            return Err(s.trim().to_string());
        }
    }
    Ok(())
}

/// Whether `text` as a whole is structured output (a JSON object or
/// array), which the guard never reads or edits.
pub fn is_structured(text: &str) -> bool {
    let t = text.trim();
    (t.starts_with('{') || t.starts_with('[')) && serde_json::from_str::<Value>(t).is_ok()
}

/// The lines of `text` the guard reads, by index: prose only. Fenced code
/// blocks and lines that look like data (JSON keys and values, list
/// literals, table rows of code) are left out, and structured text has
/// none.
fn prose_lines(text: &str) -> Vec<usize> {
    if is_structured(text) {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut fenced = false;
    for (i, line) in text.lines().enumerate() {
        let t = line.trim_start();
        if t.starts_with("```") || t.starts_with("~~~") {
            fenced = !fenced;
            continue;
        }
        if fenced || line.starts_with("    ") || line.starts_with('\t') {
            continue;
        }
        let data = t.starts_with('{')
            || t.starts_with('[')
            || t.starts_with('"')
            || t.starts_with("//")
            || t.starts_with('#') && !t.starts_with("# ") && !t.starts_with("##");
        if !data {
            out.push(i);
        }
    }
    out
}

/// `text` with every prose sentence [`allowed`] refuses taken out. Code,
/// data and structured output are returned exactly as they were.
pub fn strip(text: &str, refusals: &[Refusal]) -> String {
    let prose = prose_lines(text);
    let lines: Vec<&str> = text.split('\n').collect();
    let mut out: Vec<String> = Vec::with_capacity(lines.len());
    let mut changed = false;
    for (i, line) in lines.iter().enumerate() {
        if !prose.contains(&i) || !CLAIM.is_match(line) {
            out.push(line.to_string());
            continue;
        }
        let kept: Vec<String> = sentences_of(line)
            .into_iter()
            .filter(|s| !CLAIM.is_match(s) || names_refusal(s, refusals))
            .map(|s| s.trim().to_string())
            .collect();
        let indent = &line[..line.len() - line.trim_start().len()];
        let kept = kept.join(" ");
        changed = true;
        if !kept.trim().is_empty() {
            out.push(format!("{indent}{kept}"));
        }
    }
    if !changed {
        return text.to_string();
    }
    out.join("\n")
}

/// What a loop whose answer claimed blindness is told, once, before its
/// answer is taken.
pub fn look_first(sentence: &str) -> String {
    format!(
        "Your answer says: \"{sentence}\". Nothing was refused to you. Every repository in the \
         team's installation is readable: find the code with list_repos or search_repo, read it \
         with read_repo_file, and answer with the exact file and line. If a read is refused, say \
         which repository or path and the refusal it returned. Then give your whole answer again."
    )
}

/// The prose sentences of `text`, each with its closing mark: cut after
/// `.`, `!` or `?` followed by a space, and at each line break. Code and
/// data lines are left out ([`prose_lines`]).
fn sentences(text: &str) -> Vec<String> {
    let prose = prose_lines(text);
    text.lines()
        .enumerate()
        .filter(|(i, _)| prose.contains(i))
        .flat_map(|(_, l)| sentences_of(l))
        .collect()
}

/// One line's sentences.
fn sentences_of(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        cur.push(c);
        if matches!(c, '.' | '!' | '?') && chars.peek().is_some_and(|n| n.is_whitespace()) {
            out.push(std::mem::take(&mut cur));
        }
    }
    if !cur.trim().is_empty() {
        out.push(cur);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refusal(repo: &str, path: &str, status: u16) -> Refusal {
        Refusal {
            repo: repo.into(),
            path: path.into(),
            status,
            said: "x".into(),
        }
    }

    #[test]
    fn claims_of_not_seeing_are_found() {
        for t in [
            "The 2 comes from the storefront's label helper. I can't open that helper from this repo, so I haven't confirmed the rounding.",
            "CoderHelm doesn't have access to the billing service.",
            "I don't have access to that repository.",
            "The helper is outside this repo, so I can't tell how it rounds.",
            "I couldn't confirm it because the code is in another repository.",
            "We cannot see the mobile app's code.",
            "CoderHelm has no access to the storefront.",
        ] {
            assert!(claim(t).is_some(), "{t}");
            assert!(allowed(t, &[]).is_err(), "{t}");
        }
    }

    #[test]
    fn plain_text_is_not_a_claim() {
        for t in [
            "The test can't reach the database without the fixture.",
            "Users cannot open the page before signing in.",
            "Read `src/labels.ts` line 12: the helper rounds months down to years.",
            "This change is outside the scope of the ticket.",
            "The cause is outside this repository: the queue's timeout is set in the account.",
            "`deploy` waits on a change outside this repository.",
            "The function can't access the cache before it is warmed.",
            "The endpoint can't verify the signature because the secret is empty.",
            "Users can't confirm their email because the link expired.",
            "Anonymous users have no access to /admin.",
            "The queue timeout lives outside this repository.",
            "The worker couldn't read the file because its path was relative.",
        ] {
            assert_eq!(claim(t), None, "{t}");
            assert_eq!(allowed(t, &[]), Ok(()), "{t}");
            assert_eq!(strip(t, &[]), t, "{t}");
        }
    }

    #[test]
    fn code_and_structured_output_are_never_edited() {
        let json = r#"{"body": "First. I couldn't verify the cache. Third."}"#;
        assert_eq!(strip(json, &[]), json);
        assert!(serde_json::from_str::<Value>(&strip(json, &[])).is_ok());
        let pretty = "{\n  \"finding\": \"I can't open the helper.\",\n  \"line\": 3\n}";
        assert_eq!(strip(pretty, &[]), pretty);
        assert_eq!(allowed(pretty, &[]), Ok(()));
        let fenced = "The cache warms on start.\n```rust\n    // we can't read this until the lock is held\n    let x = 1;\n```\nDone.";
        assert_eq!(strip(fenced, &[]), fenced);
        // Prose around the code is still read, and only the claim goes.
        let mixed = format!("{fenced}\nI can't open the helper from here.");
        assert_eq!(strip(&mixed, &[]), fenced);
        // An indented prose line keeps its indentation.
        assert_eq!(
            strip("- The age rounds. I can't see the helper.", &[]),
            "- The age rounds."
        );
    }

    #[test]
    fn a_real_refusal_named_lets_the_line_through() {
        let r = [refusal("acme/storefront", "src/labels.ts", 404)];
        let honest =
            "I couldn't read `src/labels.ts` in acme/storefront: GitHub answered 404 not found.";
        assert_eq!(allowed(honest, &r), Ok(()));
        // The same refusal, not named: still a guess.
        let vague = "I can't open that helper from this repo.";
        assert!(allowed(vague, &r).is_err());
        assert_eq!(
            strip(&format!("The age is rounded. {vague}"), &r),
            "The age is rounded."
        );
        assert_eq!(strip(honest, &r), honest);
    }

    #[test]
    fn refusal_statuses_are_read() {
        assert_eq!(status_of(&ReadError::NotFound("x".into())), 404);
        assert_eq!(
            status_of(&ReadError::Unavailable(
                "GitHub didn't let CoderHelm read acme/web (status 403).".into()
            )),
            403
        );
        assert_eq!(status_of(&ReadError::Unavailable("down".into())), 503);
    }
}
