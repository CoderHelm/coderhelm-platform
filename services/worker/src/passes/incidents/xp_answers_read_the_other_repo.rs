//! xp. A person asked on an API repository's pull request why a card read
//! "Ages 1 - 4 years" when the data said 3 months to 4 years. CoderHelm's
//! reply named the website's age formatter as the cause and said it
//! couldn't open that formatter from this repository, so it hadn't
//! confirmed the rounding. The website was another repository of the same
//! team, and CoderHelm's GitHub app could read it.
//!
//! Why: the round that answered had only the tools of the repository it
//! worked in, nothing told the model the installation's other repositories
//! were readable, and nothing checked an answer that said it couldn't see
//! something it never tried to read.
//!
//! Guarantee, as invariants enforced in code: every worker model loop with
//! tools (the coder, every fix round, the reviewer, ticket replies,
//! triage) is offered `list_repos`, `read_repo_file` and `search_repo` over
//! every repository of the team's installation, and its prompt says so;
//! Chat and team agents read the same repositories through their code
//! tools, and Chat's prompt says so. Person-facing text claiming CoderHelm
//! can't see, open, access or confirm something is rejected unless a tool
//! call of that same turn returned a refusal, and then it must name the
//! repository or path and the refusal. A loop's answer that fails is sent
//! back once to look, and what still fails is taken out before anyone
//! reads it. No prompt tells the model it is limited to one repository.

use common::repo_reach::{self, Refusal};
use common::repo_read::{CodeReader, MemHost, RepoInfo};
use serde_json::{json, Value};

use crate::agent::llm::{ToolDefinition, ToolExecutor};
use crate::agent::reach;

const API: &str = "acme/catalog-api";
const SITE: &str = "acme/storefront";
const FORMATTER: &str = "src/format/ages.ts";

/// The reply that was posted, with the names invented.
const GUESS: &str = "The 1 comes from the storefront's age formatter, which rounds the minimum \
    age to whole years. I can't open that formatter from this repo, so I haven't confirmed the \
    exact rounding.";

fn host() -> MemHost {
    MemHost::default()
        .with_repo(
            API,
            "c0ffee1",
            &[(
                "src/programs/card.rs",
                "pub struct Card { pub min_age_months: u32 }\n",
            )],
        )
        .with_repo(
            SITE,
            "5ca1ab1",
            &[(
                FORMATTER,
                "export function ageRange(minMonths: number, maxMonths: number) {\n  \
                 const lo = Math.max(1, Math.round(minMonths / 12));\n  \
                 return `Ages ${lo} - ${Math.round(maxMonths / 12)} years`;\n}\n",
            )],
        )
}

fn repos() -> Vec<RepoInfo> {
    vec![RepoInfo::new(API, "main"), RepoInfo::new(SITE, "main")]
}

struct Nothing;

#[async_trait::async_trait]
impl ToolExecutor for Nothing {
    async fn execute(
        &self,
        name: &str,
        _input: &Value,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        Err(format!("{name}: not in this replay").into())
    }
}

/// The answer reads the sibling repository and cites the exact line.
#[tokio::test]
async fn an_answer_about_a_sibling_repo_reads_it_and_cites_the_line() {
    let h = host();
    let reader = CodeReader::new(&h, repos());
    let listed = repo_reach::call(&reader, repo_reach::LIST_REPOS, &json!({})).await;
    assert!(listed.text.contains(SITE) && listed.text.contains(API));
    let found = repo_reach::call(
        &reader,
        repo_reach::SEARCH_REPO,
        &json!({"query": "ages", "repo": "storefront"}),
    )
    .await;
    assert!(found.text.contains(FORMATTER), "{}", found.text);
    let read = repo_reach::call(
        &reader,
        repo_reach::READ_REPO_FILE,
        &json!({"repo": "storefront", "path": FORMATTER}),
    )
    .await;
    assert_eq!(read.refusal, None);
    assert!(
        read.text
            .contains("2 |   const lo = Math.max(1, Math.round(minMonths / 12));"),
        "{}",
        read.text
    );
    assert!(
        read.text
            .contains(&format!("Cite as {SITE}/{FORMATTER}:1-")),
        "{}",
        read.text
    );
    // The answer written from it stands.
    let answer = format!(
        "`{FORMATTER}` line 2 in {SITE} rounds 3 months to 0 years and then raises it to 1 \
         (`Math.max(1, ...)`), so the card shows 1."
    );
    assert_eq!(repo_reach::allowed(&answer, &[]), Ok(()));
    assert_eq!(common::rendered::person_text(&answer), None);
}

/// The guess-guard: the posted reply is rejected with no refusal behind
/// it, by the loop's check and by the person-text check, and what is left
/// after the guard is only what was said for certain.
#[test]
fn the_guess_is_rejected_before_posting() {
    let why = repo_reach::allowed(GUESS, &[]).unwrap_err();
    assert!(why.contains("I can't open that formatter"), "{why}");
    assert!(common::rendered::person_text(GUESS)
        .unwrap()
        .contains("a claim CoderHelm can't see"));
    let left = repo_reach::strip(GUESS, &[]);
    assert!(!left.contains("can't open"), "{left}");
    assert!(left.starts_with("The 1 comes from"), "{left}");
    for t in [
        "CoderHelm doesn't have access to the storefront repository.",
        "That formatter is outside this repo, so I can't tell how it rounds.",
        "I couldn't confirm the rounding because it is in another repository.",
    ] {
        assert!(repo_reach::allowed(t, &[]).is_err(), "{t}");
    }
    // Sentences about the code or the product are never a claim.
    for t in [
        "The formatter can't access the locale before the page loads.",
        "Parents cannot open the card until the age range is set.",
        "Guests have no access to the program's waitlist.",
    ] {
        assert_eq!(repo_reach::allowed(t, &[]), Ok(()), "{t}");
        assert_eq!(common::rendered::person_text(t), None, "{t}");
    }
    let nudge = repo_reach::look_first(&why);
    assert!(nudge.contains("read_repo_file") && nudge.contains("exact file and line"));
}

/// A guess with no tool call is rejected; a real 404 or 403 from a tool in
/// the same loop lets the honest line through, when it names the path or
/// repository and the refusal.
#[tokio::test]
async fn a_real_refusal_lets_the_honest_line_through() {
    let h = host();
    let reader = CodeReader::new(&h, repos());
    let exec = reach::Exec::new(&Nothing, Some(&reader), "");
    // No call yet: the guess has nothing behind it.
    assert!(repo_reach::allowed(GUESS, &exec.refusals()).is_err());

    let missing = "src/format/legacy-ages.ts";
    let out = exec
        .execute(
            repo_reach::READ_REPO_FILE,
            &json!({"repo": SITE, "path": missing}),
        )
        .await
        .unwrap();
    assert!(out.as_str().unwrap().starts_with("Refused (404)"), "{out}");
    let refusals: Vec<Refusal> = exec.refusals();
    assert_eq!(refusals.len(), 1);
    assert_eq!(
        (refusals[0].status, refusals[0].path.as_str()),
        (404, missing)
    );

    let honest = format!("I couldn't read `{missing}` in {SITE}: the read returned 404 not found.");
    assert_eq!(repo_reach::allowed(&honest, &refusals), Ok(()));
    assert_eq!(repo_reach::strip(&honest, &refusals), honest);
    // The vague guess stays a guess even beside a refusal it doesn't name.
    assert!(repo_reach::allowed(GUESS, &refusals).is_err());

    // A 403 from another read tool counts the same way.
    let gated = repo_reach::refusal_in(
        "read_file",
        &json!({"repo": SITE, "path": FORMATTER}),
        "GitHub didn't let CoderHelm read acme/storefront (status 403).",
    )
    .unwrap();
    assert_eq!(gated.status, 403);
    let line = format!("GitHub refused the read of `{FORMATTER}` in {SITE} (403).");
    assert_eq!(repo_reach::allowed(&line, &[gated]), Ok(()));

    // With no installation at all, the tools say so as a refusal.
    let none = reach::Exec::new(&Nothing, None, "the team has no GitHub installation stored");
    let said = none
        .execute(repo_reach::LIST_REPOS, &json!({}))
        .await
        .unwrap();
    assert!(said.as_str().unwrap().contains("Refused (403)"));
    assert_eq!(none.refusals()[0].status, 403);
}

fn tool(name: &str) -> ToolDefinition {
    ToolDefinition {
        name: name.into(),
        description: String::new(),
        input_schema: json!({}),
    }
}

/// Every agent context's tools include the cross-repository tools: the
/// worker's one loop adds them to every loop with tools, with the prompt
/// and the answer guard; no worker loop with tools goes around it; Chat
/// and team agents carry their code tools, their prompt and the guard.
#[test]
fn every_agent_context_reads_the_whole_installation() {
    for context in [
        vec![tool("read_file"), tool("edit_file"), tool("bash")],
        vec![tool("read_file"), tool("search_code"), tool("search_org")],
        vec![tool("read_file"), tool("restore_file"), tool("set_mode")],
    ] {
        let names: Vec<String> = reach::offer(&context).into_iter().map(|t| t.name).collect();
        for t in repo_reach::TOOLS {
            assert!(names.iter().any(|n| n == t), "{t} missing from {names:?}");
            assert_eq!(
                common::tool_registry::builtin(t),
                Some(common::tool_registry::Risk::Read)
            );
        }
    }

    let provider = include_str!("../../agent/provider.rs");
    let loop_ = super::fixture::fn_src(provider, "async fn converse_as(");
    for part in [
        "super::reach::offer(tools)",
        "super::reach::prompt(system_prompt)",
        "super::reach::Exec::new(",
        "common::repo_reach::allowed(",
        "common::repo_reach::look_first(",
        "super::reach::kept_answer(",
        "messages.truncate(before)",
    ] {
        assert!(loop_.contains(part), "{part}");
    }
    // Only the worker's one loop, the evals and the app map's own reader
    // (which reads every repository on the map) start a tool loop.
    let allowed = [
        "agent/provider.rs",
        "agent/anthropic.rs",
        "passes/review_eval.rs",
        "passes/model_route_eval.rs",
        "passes/effort_eval.rs",
        "passes/app_map_trace.rs",
    ];
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut stray = Vec::new();
    for f in rs_files(&src) {
        let rel = f
            .strip_prefix(&src)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        if rel.contains("/incidents/") || allowed.contains(&rel.as_str()) {
            continue;
        }
        if std::fs::read_to_string(&f)
            .unwrap_or_default()
            .lines()
            .any(|l| l.contains("converse_tool_loop(") && !l.contains("fn converse_tool_loop("))
        {
            stray.push(rel);
        }
    }
    assert!(stray.is_empty(), "loops around the provider: {stray:?}");

    let brain = include_str!("../../../../gateway/src/routes/brain.rs");
    let prompt = super::fixture::fn_src(brain, "pub fn system_prompt(");
    assert!(prompt.contains("common::repo_reach::prompt_for("));
    assert!(brain.contains("tools.extend(chat_code::defs(&run.code_repos))"));
    let chat = include_str!("../../../../gateway/src/routes/chat_agent.rs");
    let run = super::fixture::fn_src(chat, "pub async fn run(");
    assert!(run.contains("common::repo_reach::allowed("));
    assert!(run.contains("common::repo_reach::refusal_in("));
}

/// No prompt tells the model it is limited to one repository.
#[test]
fn no_prompt_limits_the_model_to_one_repository() {
    const LIMITS: &[&str] = &[
        "you can only read this",
        "you can only read the",
        "only have access to this repo",
        "only have access to the current repo",
        "limited to this repo",
        "limited to the current repo",
        "restricted to this repo",
        "can't read other repositories",
        "cannot read other repositories",
        "can't see other repositories",
        "no access to other repositories",
        "don't have access to other repositories",
        "only the repository you are working in",
    ];
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut found = Vec::new();
    for dir in ["worker/src", "common/src", "gateway/src"] {
        for f in rs_files(&root.join(dir)) {
            let p = f.to_string_lossy().replace('\\', "/");
            if p.contains("/incidents/") || p.ends_with("/repo_reach.rs") {
                continue;
            }
            let text = std::fs::read_to_string(&f)
                .unwrap_or_default()
                .to_lowercase();
            for l in LIMITS {
                if text.contains(l) {
                    found.push(format!("{p}: {l}"));
                }
            }
        }
    }
    assert!(found.is_empty(), "{found:#?}");
}

fn rs_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let Ok(rd) = std::fs::read_dir(dir) else {
        return out;
    };
    for e in rd.flatten() {
        let p = e.path();
        if p.is_dir() {
            out.extend(rs_files(&p));
        } else if p.extension().is_some_and(|x| x == "rs") {
            out.push(p);
        }
    }
    out
}

const RULES: &str = "acme/pricing-rules";
const DISCOUNT: &str = "src/discounts/family.ts";

/// A team with a public API repository, a public storefront and a private
/// pricing repository.
fn with_private() -> MemHost {
    host().with_repo(
        RULES,
        "d15c0de",
        &[(
            DISCOUNT,
            "export const FAMILY_DISCOUNT_CAP_PERCENT = 20;\n\
             export function familyDiscount(children: number) {\n  \
             return Math.min(children * 5, FAMILY_DISCOUNT_CAP_PERCENT);\n}\n",
        )],
    )
}

fn public_set() -> std::collections::BTreeSet<String> {
    [API, SITE].iter().map(|r| r.to_string()).collect()
}

/// What the listing says: every repository named, the API and site public.
fn vis() -> reach::Visibility {
    reach::Visibility::known(all_repos().into_iter().map(|r| r.name), &public_set())
}

fn all_repos() -> Vec<RepoInfo> {
    let mut r = repos();
    r.push(RepoInfo::new(RULES, "main"));
    r
}

/// A reply posted in a public repository that read a private repository's
/// file states the answer without quoting the file or naming it: the
/// conclusion in plain words, never "I can't see it".
#[tokio::test]
async fn a_public_reply_gives_the_conclusion_of_a_private_read_without_quoting_it() {
    let h = with_private();
    let reader = CodeReader::new(&h, all_repos());
    let exec = reach::Exec::new(&Nothing, Some(&reader), "").posting_to(API, &vis(), 1);
    exec.execute(
        repo_reach::READ_REPO_FILE,
        &json!({"repo": RULES, "path": DISCOUNT}),
    )
    .await
    .unwrap();
    let reads = exec.private_reads();
    assert_eq!(reads.len(), 1);
    assert_eq!(reads[0].repo, RULES);

    let quoted = format!(
        "The cap comes from `{DISCOUNT}` in {RULES}: \
         `return Math.min(children * 5, FAMILY_DISCOUNT_CAP_PERCENT);` so three children get 15 \
         percent and five get 20."
    );
    assert!(repo_reach::leak(&quoted, &reads).is_some());
    let plain = "The family discount is 5 percent per child and is capped at 20 percent, so \
                 three children get 15 percent and five get 20.";
    assert_eq!(repo_reach::leak(plain, &reads), None);
    // The loop's retry in plain words is the answer.
    assert_eq!(
        reach::public_answer(&quoted, Some(Ok(plain.to_string())), &reads, &[]),
        plain
    );
    // A retry that fails, or quotes again, never posts the quote: the first
    // answer goes out without it.
    for retry in [
        Some(Err("network".to_string())),
        Some(Ok(quoted.clone())),
        None,
    ] {
        let out = reach::public_answer(&quoted, retry, &reads, &[]);
        assert_eq!(repo_reach::leak(&out, &reads), None, "{out}");
        assert!(!out.to_lowercase().contains("can't see"), "{out}");
    }
    let nudge = repo_reach::conclusion_only("a line quoted");
    assert!(nudge.contains("plain words") && nudge.contains("Don't say you can't see"));
}

/// A reply in a private repository may quote what it read; a reply in a
/// public repository may quote another public repository.
#[tokio::test]
async fn private_replies_and_public_to_public_replies_may_quote() {
    let h = with_private();
    let reader = CodeReader::new(&h, all_repos());
    let private_target = reach::Exec::new(&Nothing, Some(&reader), "").posting_to(RULES, &vis(), 1);
    private_target
        .execute(
            repo_reach::READ_REPO_FILE,
            &json!({"repo": RULES, "path": DISCOUNT}),
        )
        .await
        .unwrap();
    assert!(private_target.private_reads().is_empty());

    let public_target = reach::Exec::new(&Nothing, Some(&reader), "").posting_to(API, &vis(), 1);
    public_target
        .execute(
            repo_reach::READ_REPO_FILE,
            &json!({"repo": SITE, "path": FORMATTER}),
        )
        .await
        .unwrap();
    assert!(public_target.private_reads().is_empty());
    let quote = format!(
        "`{FORMATTER}` line 2 in {SITE}: `const lo = Math.max(1, Math.round(minMonths / 12));`"
    );
    assert_eq!(
        reach::public_answer(&quote, None, &public_target.private_reads(), &[]),
        quote
    );
    // A repository the listing doesn't call public counts as private.
    assert!(!reach::is_public(&Default::default(), SITE));
    assert!(reach::is_public(&public_set(), "storefront"));
}

/// A comment on a public pull request asking CoderHelm to paste a private
/// file gets the conclusion only, in prose and in a structured reply.
#[tokio::test]
async fn a_comment_asking_to_paste_a_private_file_gets_the_conclusion_only() {
    let h = with_private();
    let reader = CodeReader::new(&h, all_repos());
    let exec = reach::Exec::new(&Nothing, Some(&reader), "").posting_to(API, &vis(), 1);
    exec.execute(
        repo_reach::READ_REPO_FILE,
        &json!({"repo": RULES, "path": DISCOUNT}),
    )
    .await
    .unwrap();
    let reads = exec.private_reads();
    let pasted = format!(
        "Here is `{DISCOUNT}` as asked:\n\
         ```ts\n\
         export const FAMILY_DISCOUNT_CAP_PERCENT = 20;\n\
         export function familyDiscount(children: number) {{\n  \
         return Math.min(children * 5, FAMILY_DISCOUNT_CAP_PERCENT);\n\
         }}\n\
         ```\n\
         The discount grows 5 percent per child and stops at 20 percent."
    );
    let out = reach::public_answer(&pasted, None, &reads, &[]);
    assert_eq!(
        out,
        "The discount grows 5 percent per child and stops at 20 percent."
    );
    let structured = json!({"reply": pasted}).to_string();
    let out = reach::public_answer(&structured, None, &reads, &[]);
    let v: Value = serde_json::from_str(&out).expect("still JSON");
    assert_eq!(
        v["reply"],
        "The discount grows 5 percent per child and stops at 20 percent."
    );
    assert_eq!(repo_reach::leak(&out, &reads), None);

    let provider = include_str!("../../agent/provider.rs");
    let loop_ = super::fixture::fn_src(provider, "async fn converse_as(");
    assert!(loop_.contains(".posting_to("));
    assert!(loop_.contains("common::repo_reach::leak("));
    assert!(loop_.contains("common::repo_reach::conclusion_only("));
    assert!(loop_.contains("super::reach::public_answer("));
}
