//! CoderHelm's own documentation as a built-in source: how CoderHelm works,
//! what a setting does, how a run restarts, what a ticket's text is read
//! from. Chat and the MCP server (`coderhelm_docs`) both search it and cite
//! the page.
//!
//! The source is the published docs site itself (`llms-full.txt`, the whole
//! site as one text file, rebuilt with every docs deploy). Nothing is copied
//! or synced here, so the source can't go stale on its own and spends no
//! model budget: the file is read again when [`REFRESH`] has passed, with the
//! last copy's ETag so an unchanged site costs nothing, and the last good
//! copy is kept when the site can't be reached. Self-hosted installs may
//! point `CODERHELM_DOCS_URL` at their own copy.
//!
//! A page starts at a `# Title` line followed by `Source: <address>`; its
//! sections start at `## ` headings. A search ranks sections by the words
//! they share with the question (title and heading words count more) and
//! returns the best few with their page's address and heading anchor.

use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use common::knowledge::answer::{Registry, SourceRef};
use common::mcp_remote::http::{Http, HttpRequest, Limit};
use serde_json::{json, Value};

pub const TOOL: &str = "coderhelm_docs";
pub const DEFAULT_URL: &str = "https://docs.coderhelm.com/llms-full.txt";
/// How long a copy is used before the site is asked again.
pub const REFRESH: Duration = Duration::from_secs(30 * 60);
/// Most sections one search returns.
pub const MAX_HITS: usize = 5;
/// Most characters of one section returned.
const SECTION_CHARS: usize = 2_400;

pub fn def() -> Value {
    json!({
        "name": TOOL,
        "description": "Search CoderHelm's own documentation (docs.coderhelm.com) for how CoderHelm works: runs and how they restart or resume, tickets and what CoderHelm reads from them, plans and their open items, the reviewer, skills, agents, memories, the app map, Chat, knowledge bases, roles, token limits, settings, self-hosting and the API. Returns the best matching sections with their page address, which you cite. Use it for any question about CoderHelm itself (\"how does CoderHelm ...\", \"does CoderHelm use ...\", \"what happens when I ...\"), before saying you don't know; the team's own code and data are elsewhere.",
        "input_schema": {"type": "object", "properties": {
            "query": {"type": "string", "description": "What to look up, in the docs' words (a feature, a setting, a concept)"}
        }, "required": ["query"]}
    })
}

pub fn label(input: &Value) -> String {
    format!(
        "Searched CoderHelm's docs for \u{201c}{}\u{201d}",
        common::truncate_str(input["query"].as_str().unwrap_or("").trim(), 60)
    )
}

/// One section of a page.
#[derive(Debug, Clone, PartialEq)]
pub struct Section {
    pub page_title: String,
    pub page_url: String,
    /// The `##` heading, empty for the page's opening.
    pub heading: String,
    pub text: String,
}

impl Section {
    /// The section's address: the page, at its heading.
    pub fn url(&self) -> String {
        if self.heading.is_empty() {
            self.page_url.clone()
        } else {
            format!("{}#{}", self.page_url, slug(&self.heading))
        }
    }
}

/// A heading's anchor as the docs site makes it.
pub fn slug(h: &str) -> String {
    let mut out = String::new();
    for c in h.to_lowercase().chars() {
        if c.is_alphanumeric() {
            out.push(c);
        } else if (c == ' ' || c == '-') && !out.ends_with('-') {
            out.push('-');
        }
    }
    out.trim_matches('-').to_string()
}

/// The sections of the whole-site text.
pub fn parse(full: &str) -> Vec<Section> {
    let lines: Vec<&str> = full.lines().collect();
    let mut sections: Vec<Section> = Vec::new();
    let mut title = String::new();
    let mut url = String::new();
    let mut heading = String::new();
    let mut buf: Vec<&str> = Vec::new();
    let mut in_code = false;
    let flush = |sections: &mut Vec<Section>,
                 title: &str,
                 url: &str,
                 heading: &str,
                 buf: &mut Vec<&str>| {
        let text = buf.join("\n").trim().to_string();
        buf.clear();
        if !url.is_empty() && !text.is_empty() {
            sections.push(Section {
                page_title: title.to_string(),
                page_url: url.to_string(),
                heading: heading.to_string(),
                text,
            });
        }
    };
    let mut i = 0;
    while i < lines.len() {
        let l = lines[i];
        if l.starts_with("```") {
            in_code = !in_code;
        }
        // A page: "# Title", a blank line, "Source: <address>".
        let page_start = !in_code
            && l.starts_with("# ")
            && lines
                .iter()
                .skip(i + 1)
                .find(|n| !n.trim().is_empty())
                .is_some_and(|n| n.starts_with("Source: http"));
        if page_start {
            flush(&mut sections, &title, &url, &heading, &mut buf);
            title = l.trim_start_matches("# ").trim().to_string();
            heading.clear();
            url.clear();
            i += 1;
            while i < lines.len() && lines[i].trim().is_empty() {
                i += 1;
            }
            url = lines[i].trim_start_matches("Source: ").trim().to_string();
            i += 1;
            continue;
        }
        if !in_code && l.starts_with("## ") {
            flush(&mut sections, &title, &url, &heading, &mut buf);
            // "## Heading [#anchor]" keeps the docs' own anchor out of the words.
            heading = l
                .trim_start_matches("## ")
                .split(" [#")
                .next()
                .unwrap_or("")
                .trim()
                .to_string();
            i += 1;
            continue;
        }
        buf.push(l);
        i += 1;
    }
    flush(&mut sections, &title, &url, &heading, &mut buf);
    sections
}

fn words(s: &str) -> Vec<String> {
    const SMALL: &[&str] = &[
        "the",
        "and",
        "for",
        "how",
        "does",
        "can",
        "what",
        "with",
        "from",
        "that",
        "this",
        "are",
        "was",
        "you",
        "your",
        "its",
        "when",
        "will",
        "not",
        "use",
        "uses",
        "coderhelm",
        "do",
        "is",
        "it",
        "to",
        "of",
        "in",
        "a",
        "an",
        "on",
        "or",
        "if",
        "my",
        "i",
    ];
    let mut out: Vec<String> = Vec::new();
    for w in s
        .to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() >= 2 && !SMALL.contains(w))
    {
        // A crude stem, so "restarts" meets "restart" and "cached" meets "cache".
        let w = w
            .trim_end_matches("ing")
            .trim_end_matches("ed")
            .trim_end_matches('s')
            .to_string();
        if w.len() >= 2 && !out.contains(&w) {
            out.push(w);
        }
    }
    out
}

/// The best sections for a question, best first.
pub fn search<'a>(sections: &'a [Section], query: &str, k: usize) -> Vec<&'a Section> {
    let q = words(query);
    if q.is_empty() {
        return Vec::new();
    }
    let mut scored: Vec<(f64, &Section)> = sections
        .iter()
        .filter_map(|s| {
            let title = words(&s.page_title);
            let head = words(&s.heading);
            let body = s.text.to_lowercase();
            let mut score = 0.0;
            let mut hit_words = 0;
            for w in &q {
                let mut w_score = 0.0;
                if title.contains(w) {
                    w_score += 3.0;
                }
                if head.contains(w) {
                    w_score += 4.0;
                }
                let n = body.matches(w.as_str()).count();
                if n > 0 {
                    w_score += 1.0 + (n as f64).ln();
                }
                if w_score > 0.0 {
                    hit_words += 1;
                }
                score += w_score;
            }
            // Sections that meet more of the question's words win over one
            // that repeats a single word.
            let coverage = hit_words as f64 / q.len() as f64;
            (hit_words > 0).then_some((score * (0.5 + coverage), s))
        })
        .collect();
    scored.sort_by(|a, b| b.0.total_cmp(&a.0));
    // One section per heading of a page.
    let mut out: Vec<&Section> = Vec::new();
    for (_, s) in scored {
        if !out
            .iter()
            .any(|o| o.page_url == s.page_url && o.heading == s.heading)
        {
            out.push(s);
        }
        if out.len() >= k {
            break;
        }
    }
    out
}

struct Cached {
    at: Instant,
    etag: Option<String>,
    sections: Arc<Vec<Section>>,
}

static CACHE: LazyLock<Mutex<Option<Cached>>> = LazyLock::new(|| Mutex::new(None));

/// The docs address this install reads.
pub fn docs_url() -> String {
    std::env::var("CODERHELM_DOCS_URL")
        .ok()
        .filter(|u| u.starts_with("https://"))
        .unwrap_or_else(|| DEFAULT_URL.to_string())
}

/// The docs' sections: the kept copy while it is fresh, else read again
/// (conditionally). The last good copy stands when the site can't be read.
pub async fn load(http: &dyn Http) -> Result<Arc<Vec<Section>>, String> {
    let (kept, etag) = {
        let c = CACHE.lock().map_err(|_| "docs cache".to_string())?;
        match c.as_ref() {
            Some(c) if c.at.elapsed() < REFRESH => return Ok(c.sections.clone()),
            Some(c) => (Some(c.sections.clone()), c.etag.clone()),
            None => (None, None),
        }
    };
    let mut req = HttpRequest::get(&docs_url());
    req.headers = vec![("Accept".into(), "text/plain".into())];
    req.limit = Limit::Mcp;
    if let (Some(e), true) = (&etag, kept.is_some()) {
        req = req.header("If-None-Match", e);
    }
    let failed = |why: String| match &kept {
        Some(k) => Ok(k.clone()),
        None => Err(why),
    };
    let r = match http.send(req).await {
        Ok(r) => r,
        Err(e) => return failed(format!("CoderHelm's docs couldn't be reached: {e}")),
    };
    let fresh = |sections: Arc<Vec<Section>>, etag: Option<String>| {
        if let Ok(mut c) = CACHE.lock() {
            *c = Some(Cached {
                at: Instant::now(),
                etag,
                sections: sections.clone(),
            });
        }
        sections
    };
    match r.status {
        304 => match kept {
            Some(k) => Ok(fresh(k, etag)),
            None => Err("CoderHelm's docs answered with nothing new and none is kept".into()),
        },
        200 => {
            let text = String::from_utf8_lossy(&r.body);
            let sections = parse(&text);
            if sections.is_empty() {
                return failed("CoderHelm's docs weren't in the expected form".into());
            }
            Ok(fresh(
                Arc::new(sections),
                r.header("etag").map(str::to_string),
            ))
        }
        s => failed(format!("CoderHelm's docs answered {s}")),
    }
}

/// The best sections for a query, read from the docs site (or its kept copy).
pub async fn find(http: &dyn Http, query: &str) -> Result<Vec<Section>, String> {
    let sections = load(http).await?;
    Ok(search(&sections, query, MAX_HITS)
        .into_iter()
        .cloned()
        .collect())
}

/// The search for Chat: each section a citable source that links to its
/// page. `(text, summary, is_error)`.
pub async fn lookup(http: &dyn Http, reg: &mut Registry, input: &Value) -> (String, String, bool) {
    let query = input["query"].as_str().unwrap_or("").trim();
    if query.is_empty() {
        return (
            "Error: give the words to look up.".into(),
            "Couldn't read".into(),
            true,
        );
    }
    match load(http).await {
        Ok(sections) => lookup_in(&sections, reg, query),
        Err(e) => (format!("Error: {e}."), "Couldn't read".into(), true),
    }
}

/// [`lookup`] over sections already read.
pub fn lookup_in(sections: &[Section], reg: &mut Registry, query: &str) -> (String, String, bool) {
    let hits = search(sections, query, MAX_HITS);
    if hits.is_empty() {
        return (
            "Nothing in CoderHelm's docs matched. Try other words for the feature.".into(),
            "No docs matched".into(),
            false,
        );
    }
    let ids: Vec<String> = hits
        .iter()
        .map(|h| {
            reg.add(SourceRef {
                kind: "docs".into(),
                title: if h.heading.is_empty() {
                    format!("CoderHelm docs: {}", h.page_title)
                } else {
                    format!("CoderHelm docs: {} / {}", h.page_title, h.heading)
                },
                loc: h.url(),
                as_of: String::new(),
                passage: common::truncate_str(&h.text, SECTION_CHARS).to_string(),
                url: common::knowledge::answer::original_url(&h.url()),
                authoritative: true,
                ..Default::default()
            })
        })
        .collect();
    (
        reg.render(&ids),
        format!("{} docs sections", ids.len()),
        false,
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use common::mcp_remote::http::{HttpError, HttpResponse};

    pub const SAMPLE: &str = "# CoderHelm documentation\n\nSource: https://docs.coderhelm.com/\n\nIntro.\n\n# Runs\n\nSource: https://docs.coderhelm.com/concepts/runs\n\nA run is one piece of work.\n\n## Restarting a run [#restarting-a-run]\n\nOpen the run and choose Retry from scratch. The run starts again from triage, and reads the ticket's current title and description again.\n\n```sh\n# a comment, not a page\n```\n\n## Tickets are read fresh\n\nThe ticket's text is read from Jira each time a run starts or restarts; nothing is cached between runs.\n\n# Skills\n\nSource: https://docs.coderhelm.com/concepts/skills\n\nYour team's instructions in Markdown.\n";

    pub struct Site {
        pub status: u16,
        pub body: String,
        pub hits: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Http for Site {
        async fn send(&self, _req: HttpRequest) -> Result<HttpResponse, HttpError> {
            self.hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(HttpResponse {
                status: self.status,
                headers: vec![("etag".into(), "\"v1\"".into())],
                body: self.body.clone().into_bytes(),
            })
        }
    }

    #[test]
    fn pages_and_sections_parse_and_keep_code_comments_out_of_the_page_list() {
        let s = parse(SAMPLE);
        let pages: std::collections::BTreeSet<_> = s.iter().map(|x| x.page_title.clone()).collect();
        assert_eq!(pages.len(), 3, "{pages:?}");
        let r = s.iter().find(|x| x.heading == "Restarting a run").unwrap();
        assert_eq!(
            r.url(),
            "https://docs.coderhelm.com/concepts/runs#restarting-a-run"
        );
        assert!(r.text.contains("# a comment, not a page"));
    }

    #[test]
    fn a_question_in_other_words_finds_its_section_and_page() {
        let s = parse(SAMPLE);
        let hit = search(&s, "if I update the ticket will the agent pick up the new description on restart or is it cached", 3);
        assert_eq!(hit[0].heading, "Tickets are read fresh");
        let hit = search(&s, "how do I start the run from scratch", 3);
        assert_eq!(hit[0].heading, "Restarting a run");
        assert!(search(&s, "zzzz qqqq", 3).is_empty());
    }

    #[tokio::test]
    async fn chat_gets_cited_sections_and_the_site_is_read_once_while_fresh() {
        *CACHE.lock().unwrap() = None;
        let site = Site {
            status: 200,
            body: SAMPLE.into(),
            hits: Default::default(),
        };
        let mut reg = Registry::default();
        let (text, summary, err) = lookup(
            &site,
            &mut reg,
            &json!({"query": "restart a run from scratch"}),
        )
        .await;
        assert!(!err, "{text}");
        assert!(text.contains("Retry from scratch") && text.contains("kind=\"docs\""));
        assert!(summary.contains("docs sections"));
        assert!(reg
            .get("S1")
            .unwrap()
            .url
            .as_deref()
            .unwrap()
            .starts_with("https://docs.coderhelm.com/"));
        let found = find(&site, "restart a run").await.unwrap();
        assert_eq!(
            found[0].url(),
            "https://docs.coderhelm.com/concepts/runs#restarting-a-run"
        );
        assert_eq!(site.hits.load(std::sync::atomic::Ordering::SeqCst), 1);
        // The last good copy stands when the site goes down after the refresh.
        CACHE.lock().unwrap().as_mut().unwrap().at =
            Instant::now() - REFRESH - Duration::from_secs(1);
        let down = Site {
            status: 503,
            body: String::new(),
            hits: Default::default(),
        };
        let kept = find(&down, "skills").await.unwrap();
        assert!(kept.iter().any(|s| s.page_title == "Skills"), "{kept:?}");
        *CACHE.lock().unwrap() = None;
    }
}
