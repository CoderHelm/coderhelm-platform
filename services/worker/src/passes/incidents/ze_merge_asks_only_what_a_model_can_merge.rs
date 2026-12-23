//! ze. The base of an open pull request moved, and two files both sides had
//! changed conflicted: a component a person wrote, and the types a
//! generator writes from it. CoderHelm merged the component line by line.
//! The generated file it sent to a model, whole: the generator's next
//! release had laid every line out anew, the three versions shared none,
//! and the "hunk" both sides changed was the file. The reply stopped at the
//! output limit with most of the file unwritten, failed the checks, and
//! nothing was committed. The merge tried again in "smaller pieces" (the
//! same file: there was no line to cut it at), the round tried again in a
//! fresh step, and all of it again each time the base moved, for every open
//! pull request with that conflict. A lockfile went the same way. The
//! merges could never pass, and they used far more tokens than the real
//! work.
//!
//! Why: the conflicted merge (`pr::resolve_conflicts`) sent every text file
//! both sides changed through the three way merge, a file its own tool
//! writes included. An ask had no size: the hunk was sent however large,
//! through a reply that could not hold it. The model client kept the stop
//! reason for its log, so a reply cut at the output limit was checked like
//! any other and asked for again. And a refused merge was remembered
//! against the base's commit only, so every new commit on the base started
//! the same merge over.
//!
//! Guarantee: a conflict round asks a model only what a model can merge.
//! A file a tool writes (a lockfile, a file the repository's own generator
//! names in its config) is never sent to one: the merge takes the base's
//! version and the tool writes it again at the merged head
//! (`pr::merge_plan`, `generators::rewrite_after_merge`); a merge outside
//! any run, with no sandbox to run the tool in, takes only the merge git
//! makes on its own (`merge3::merge_clean`). A folder a generator writes
//! into never makes a person's file in it the tool's. Every ask is measured
//! before it is sent (`merge3::measure`): a hunk whose two sides can't fit
//! the reply is cut where they agree, and a part that still can't fit is
//! refused with no call made, as the one contested hunk a person is asked
//! about. A reply that stops at the output limit is a refusal at once, by
//! the typed stop reason the model client returns
//! (`anthropic::StopReason`), and nothing that size is asked again. A
//! refusal the model had its say in is kept with the file's three versions
//! (`merge3::Refusals`): the same three are never put to a model again,
//! however often the base moves, and the watch starts no round for them.

use std::collections::{BTreeMap, HashMap};

use super::fixture::*;
use crate::clients::git_mode::FILE;
use crate::clients::github::GitEntry;
use crate::clients::sandbox;
use crate::passes::generators::{self, Read, Rewritten};
use crate::passes::merge3::{self, Again, HunkAsk, HunkModel, HunkReply, Refusals};
use crate::passes::pr::{merge_plan, Known, MergePlan, Regenerate};
use crate::passes::resume::{after_refused, AfterRefused};
use common::run_round;

/// The hand-written file both sides changed.
const HERO: &str = "apps/web/src/blocks/hero.tsx";
/// A page a person wrote, long, that both sides rewrote.
const PAGE: &str = "apps/web/src/app/events/page.tsx";
const LOCK: &str = "pnpm-lock.yaml";
/// A file only the base changes, when it moves a second time.
const SPEC: &str = "e2e/events.spec.ts";
/// The commit the branch and its base parted at.
const FORK: &str = "f0f0f0f";
/// The most new tokens (sent and read back) one conflict round may use for
/// this change: one small hunk of the hand-written file.
const ROUND_TOKENS: usize = 1500;
/// The block types in the generated file.
const BLOCKS: usize = 240;

const OLD: &str = "stopped at the output limit";

const HERO_ANCESTOR: &str = r#"import { Picture } from "../lib/picture";

export function Hero({ title, image }: { title: string; image: string }) {
  return (
    <section className="hero">
      <Picture src={image} alt="" />
      <h1>{title}</h1>
    </section>
  );
}
"#;

/// The base: a stylesheet, a wider section, a class on the heading.
const HERO_MAIN: &str = r#"import { Picture } from "../lib/picture";
import "./hero.css";

export function Hero({ title, image }: { title: string; image: string }) {
  return (
    <section className="hero hero-wide">
      <Picture src={image} alt="" />
      <h1 className="hero-title">{title}</h1>
    </section>
  );
}
"#;

/// The branch: a kicker, shown in the heading, which gets an id.
const HERO_BRANCH: &str = r#"import { Picture } from "../lib/picture";

export function Hero({ title, image, kicker }: { title: string; image: string; kicker?: string }) {
  return (
    <section className="hero">
      <Picture src={image} alt="" />
      <h1 id="hero-heading">{kicker ?? title}</h1>
    </section>
  );
}
"#;

/// The one line both sides changed, merged.
const HERO_HEADING: &str =
    "      <h1 id=\"hero-heading\" className=\"hero-title\">{kicker ?? title}</h1>\n";

/// What the merge must be: the base's file with the branch's kicker.
fn hero_merged() -> String {
    HERO_MAIN
        .replace(
            "export function Hero({ title, image }: { title: string; image: string }) {",
            "export function Hero({ title, image, kicker }: { title: string; image: string; kicker?: string }) {",
        )
        .replace(
            "      <h1 className=\"hero-title\">{title}</h1>\n",
            HERO_HEADING,
        )
}

/// The site's generated types, one declaration per block type with the
/// `fields` the schema gives each: in the layout the generator wrote when
/// the branch was cut, or the one its next release writes. The two layouts
/// share no line.
fn types(fields: &[&str], next_release: bool) -> String {
    let mut out = String::new();
    if next_release {
        out.push_str("// Generated by typegen 2. Do not edit.\n");
    } else {
        out.push_str("/** Generated by typegen. Do not edit. */\n\n");
    }
    for n in 1..=BLOCKS {
        if next_release {
            out.push_str(&format!(
                "export interface CardBlock{n:03} {{\n    _type: 'cardBlock{n:03}'\n    title?: string\n    body?: string\n"
            ));
            for f in fields {
                out.push_str(&format!("    {f}?: string\n"));
            }
            out.push_str("}\n");
        } else {
            out.push_str(&format!(
                "export type CardBlock{n:03} = {{\n  _type: \"cardBlock{n:03}\";\n  title?: string;\n  body?: string;\n"
            ));
            for f in fields {
                out.push_str(&format!("  {f}?: string;\n"));
            }
            out.push_str("};\n\n");
        }
    }
    out
}

const LOCK_ANCESTOR: &str = "lockfileVersion: '9.0'\n\nimporters:\n\n  .:\n    dependencies:\n      next:\n        specifier: ^15.0.0\n        version: 15.0.3\n\npackages:\n\n  next@15.0.3:\n    resolution: {integrity: sha512-aaaa}\n";

/// The base raised a dependency.
const LOCK_MAIN: &str = "lockfileVersion: '9.0'\n\nimporters:\n\n  .:\n    dependencies:\n      next:\n        specifier: ^15.1.0\n        version: 15.1.0\n\npackages:\n\n  next@15.1.0:\n    resolution: {integrity: sha512-bbbb}\n";

/// The branch added one.
const LOCK_BRANCH: &str = "lockfileVersion: '9.0'\n\nimporters:\n\n  .:\n    dependencies:\n      clsx:\n        specifier: ^2.1.1\n        version: 2.1.1\n      next:\n        specifier: ^15.0.0\n        version: 15.0.3\n\npackages:\n\n  clsx@2.1.1:\n    resolution: {integrity: sha512-cccc}\n\n  next@15.0.3:\n    resolution: {integrity: sha512-aaaa}\n";

/// What the package manager writes for the merged manifests.
const LOCK_WRITTEN: &str = "lockfileVersion: '9.0'\n\nimporters:\n\n  .:\n    dependencies:\n      clsx:\n        specifier: ^2.1.1\n        version: 2.1.1\n      next:\n        specifier: ^15.1.0\n        version: 15.1.0\n\npackages:\n\n  clsx@2.1.1:\n    resolution: {integrity: sha512-cccc}\n\n  next@15.1.0:\n    resolution: {integrity: sha512-bbbb}\n";

type Tree = BTreeMap<String, String>;

/// The three trees of a pull request whose base moved: where they parted,
/// the base now, and the branch.
struct Repo {
    ancestor: Tree,
    base: Tree,
    branch: Tree,
}

impl Repo {
    /// The fixture monorepo, nothing changed on either side yet.
    fn parted() -> Repo {
        let ancestor: Tree = monorepo()
            .tree
            .iter()
            .map(|p| (p.clone(), format!("// {p}\n")))
            .collect();
        Repo {
            base: ancestor.clone(),
            branch: ancestor.clone(),
            ancestor,
        }
    }

    /// Both sides changed `path`, from `ancestor` to `base` and to `branch`.
    fn both_changed(mut self, path: &str, ancestor: &str, base: &str, branch: &str) -> Repo {
        self.ancestor.insert(path.into(), ancestor.into());
        self.base.insert(path.into(), base.into());
        self.branch.insert(path.into(), branch.into());
        self
    }

    /// The base and the branch both changed the hand-written component,
    /// the generated types and the lockfile; each changed a manifest of
    /// its own.
    fn conflicted() -> Repo {
        let mut repo = Repo::parted()
            .both_changed(HERO, HERO_ANCESTOR, HERO_MAIN, HERO_BRANCH)
            .both_changed(
                TYPES,
                &types(&[], false),
                &types(&["badge"], true),
                &types(&["kicker"], false),
            )
            .both_changed(LOCK, LOCK_ANCESTOR, LOCK_MAIN, LOCK_BRANCH);
        repo.base.insert(
            "apps/web/package.json".into(),
            "{\"dependencies\":{\"next\":\"^15.1.0\"}}\n".into(),
        );
        repo.branch.insert(
            "package.json".into(),
            "{\"dependencies\":{\"clsx\":\"^2.1.1\"}}\n".into(),
        );
        repo
    }

    /// Only the hand-written component conflicts.
    fn component_conflicts() -> Repo {
        Repo::parted().both_changed(HERO, HERO_ANCESTOR, HERO_MAIN, HERO_BRANCH)
    }

    fn head(&self) -> String {
        commit(&self.branch)
    }

    fn base_head(&self) -> String {
        commit(&self.base)
    }
}

/// A blob's id: the same content, the same id.
fn blob(content: &str) -> String {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    content.hash(&mut h);
    format!("{:016x}", h.finish())
}

/// A commit's id: the same tree, the same id.
fn commit(tree: &Tree) -> String {
    blob(
        &tree
            .iter()
            .map(|(p, c)| format!("{p}\n{c}"))
            .collect::<String>(),
    )
}

fn entries(tree: &Tree) -> HashMap<String, GitEntry> {
    tree.iter()
        .map(|(p, c)| {
            (
                p.clone(),
                GitEntry {
                    mode: FILE.to_string(),
                    kind: "blob".to_string(),
                    sha: blob(c),
                },
            )
        })
        .collect()
}

/// The tokens of a text as the merge itself counts them before an ask:
/// three bytes a token.
fn tokens(text: &str) -> usize {
    text.len().div_ceil(3)
}

/// A model that counts what it is asked, by file, and the tokens it is sent
/// and writes back.
struct Counting {
    calls: BTreeMap<String, usize>,
    tokens: usize,
    reply: fn(&HunkAsk) -> String,
    /// Every reply stops at the output limit.
    cut: bool,
}

impl Counting {
    fn new(reply: fn(&HunkAsk) -> String) -> Counting {
        Counting {
            calls: BTreeMap::new(),
            tokens: 0,
            reply,
            cut: false,
        }
    }

    fn total(&self) -> usize {
        self.calls.values().sum()
    }
}

#[async_trait::async_trait]
impl HunkModel for Counting {
    async fn resolve(&mut self, ask: &HunkAsk) -> Result<HunkReply, String> {
        *self.calls.entry(ask.path.clone()).or_default() += 1;
        let text = (self.reply)(ask);
        self.tokens += tokens(&merge3::hunk_system(&ask.path, &ask.their_label))
            + tokens(&merge3::hunk_prompt(ask))
            + tokens(&text);
        Ok(HunkReply {
            text,
            cut: self.cut,
        })
    }
}

/// The heading merged; anything else gets no usable reply.
fn merges_the_heading(ask: &HunkAsk) -> String {
    if ask.path == HERO {
        format!("<resolved>\n{HERO_HEADING}</resolved>")
    } else {
        "I'll merge these.\n".to_string()
    }
}

/// Words about the merge, never its lines.
fn only_prose(_: &HunkAsk) -> String {
    "I'll merge these.\n".to_string()
}

fn run<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(f)
}

/// What one round's merge laid over the branch.
#[derive(Debug)]
struct Merged {
    /// The files merged three ways.
    files: Tree,
    /// The files a tool writes: the base's version taken, the tool to run.
    regenerate: Vec<Regenerate>,
}

/// One conflict round's merge, in a run.
async fn round(
    repo: &Repo,
    kept: &mut Refusals,
    model: &mut Counting,
) -> Result<Merged, merge3::Refused> {
    merge(repo, true, kept, model).await
}

/// A merge of the base as `pr::resolve_conflicts` makes it, with GitHub
/// replaced by the three trees: the plan, from what the repository's tools
/// write and what was refused before (`kept`, the run record's); a refusal
/// known from before given again with nothing asked; then each file left,
/// through the three way merge with `model`. In a run (`in_run`), the files
/// a tool writes are left to their tools; outside any run, each takes only
/// the merge git makes on its own. A refusal is offered to `kept` as
/// `refuse_merge` offers it.
async fn merge(
    repo: &Repo,
    in_run: bool,
    kept: &mut Refusals,
    model: &mut Counting,
) -> Result<Merged, merge3::Refused> {
    let plan = plan(repo, &generators::tools_in(&monorepo()), kept);
    if let Some(known) = plan.refused.first() {
        return Err(known.again());
    }
    let (regenerate, unrun) = if in_run {
        (plan.regenerate, Vec::new())
    } else {
        (Vec::new(), plan.regenerate)
    };
    let mut files = Tree::new();
    let ancestor = |p: &str| repo.ancestor.get(p).map(String::as_str);
    for m in &plan.to_merge {
        let merged = merge3::merge_text(
            &m.path,
            ancestor(&m.path),
            &repo.base[&m.path],
            &repo.branch[&m.path],
            "main branch",
            model,
        )
        .await;
        match merged {
            Ok(text) => {
                files.insert(m.path.clone(), text.text);
            }
            Err(why) => {
                if in_run {
                    kept.remember(&m.path, m.versions(), (&repo.head(), FORK), &why);
                }
                return Err(why);
            }
        }
    }
    for r in &unrun {
        let p = &r.file.path;
        let text = merge3::merge_clean(p, ancestor(p), &repo.base[p], &repo.branch[p])
            .map_err(merge3::Refused::own)?;
        files.insert(p.clone(), text.text);
    }
    Ok(Merged { files, regenerate })
}

/// The plan of a merge of the base, from the three trees, what `tools`
/// write, and what was refused before (`kept`).
fn plan(repo: &Repo, tools: &[generators::Generator], kept: &Refusals) -> MergePlan {
    let changed = |side: &Tree, p: &str| side.get(p) != repo.ancestor.get(p);
    let paths: Vec<&str> = repo.base.keys().map(String::as_str).collect();
    let base_only: Vec<&str> = paths
        .iter()
        .copied()
        .filter(|p| changed(&repo.base, p) && !changed(&repo.branch, p))
        .collect();
    let both: Vec<&str> = paths
        .iter()
        .copied()
        .filter(|p| changed(&repo.base, p) && changed(&repo.branch, p))
        .collect();
    let (anc, ours, theirs) = (
        entries(&repo.ancestor),
        entries(&repo.branch),
        entries(&repo.base),
    );
    merge_plan(
        &base_only,
        &theirs,
        &both,
        &anc,
        &ours,
        &theirs,
        &Known {
            tools,
            refused: Some(kept),
        },
    )
}

/// A conflict round on its first step.
fn conflict_round() -> run_round::Round {
    run_round::Round::start(
        run_round::Kind::Conflict,
        1,
        "",
        "Merge the base branch.",
        true,
        chrono::Utc::now(),
    )
}

/// A sandbox build that ended well, as the real reader reads it: the files
/// it changed and what it printed.
async fn build(changed: &[(&str, &str)], printed: &[&str]) -> sandbox::CodegenOutcome {
    let archive = tarball(
        &changed
            .iter()
            .map(|(p, c)| (*p, c.as_bytes().to_vec()))
            .collect::<Vec<_>>(),
    );
    let mut lines = printed.to_vec();
    lines.extend([
        "CODERHELM_CODEGEN_END exit=0",
        "===CODERHELM_CODEGEN_UPLOADED===",
    ]);
    sandbox::codegen_outcome(
        &FakeSandbox::new(vec![archive], codebuild_log(&lines)),
        "/aws/codebuild/sandbox",
        "s1",
        "out.tgz",
        true,
    )
    .await
}

#[tokio::test]
async fn a_file_a_tool_writes_is_never_sent_to_a_model() {
    let repo = Repo::conflicted();
    let mut kept = Refusals::default();
    let mut model = Counting::new(merges_the_heading);
    let end = round(&repo, &mut kept, &mut model).await;
    assert_eq!(
        model.calls.get(TYPES),
        None,
        "the generated types went to a model ({} tokens in the round)",
        model.tokens
    );
    assert_eq!(model.calls.get(LOCK), None, "the lockfile went to a model");
    assert!(
        model.tokens <= ROUND_TOKENS,
        "the round used {} tokens",
        model.tokens
    );
    // The hand-written file merges as it always did: one small hunk.
    let merged = end.expect("the round merged");
    assert_eq!(model.calls.get(HERO), Some(&1));
    assert_eq!(model.total(), 1);
    assert_eq!(merged.files[HERO], hero_merged());
    assert!(kept.is_empty());

    // The two files a tool writes took the base's version, each with the
    // tool that writes it again.
    let theirs = entries(&repo.base);
    let taken: Vec<(String, String)> = merged
        .regenerate
        .iter()
        .map(|r| (r.file.path.clone(), r.entry().sha))
        .collect();
    assert_eq!(
        taken,
        vec![
            (TYPES.to_string(), theirs[TYPES].sha.clone()),
            (LOCK.to_string(), theirs[LOCK].sha.clone())
        ]
    );
    assert!(merged.regenerate[0].by.contains("typegen"));
    assert!(merged.regenerate[1].by.contains("pnpm"));
    let mut gh = FakeGitHub::new();
    gh.commit(
        "the merge",
        BRANCH,
        &[
            (HERO, merged.files[HERO].as_str()),
            (TYPES, repo.base[TYPES].as_str()),
            (LOCK, repo.base[LOCK].as_str()),
        ],
    );

    // At the merged head each is written again by its tool, read by the
    // real readers of a sandbox build, and committed.
    let asked: Vec<String> = merged
        .regenerate
        .iter()
        .map(|r| r.file.path.clone())
        .collect();
    let mut done = Rewritten::default();
    let locks: Vec<_> = common::upgrade_notes::lock_tools(&monorepo().tree)
        .into_iter()
        .filter(|t| asked.contains(&t.lockfile))
        .collect();
    assert_eq!(locks.len(), 1);
    let cmd = common::lockfile_sync::repair_command(&locks);
    assert!(cmd.contains("pnpm install --lockfile-only"), "{cmd}");
    let o = build(&[(LOCK, LOCK_WRITTEN)], &["CODERHELM_LOCKFILE 0 0"]).await;
    let (files, repair) = generators::read_lock_repair(&locks, &o);
    done.locks(&[LOCK.to_string()], &repair);
    gh.commit(
        "pnpm",
        BRANCH,
        &files
            .iter()
            .map(|(p, c)| (p.as_str(), c.as_str()))
            .collect::<Vec<_>>(),
    );
    // The types, by the generator the base now has, from both sides' schema.
    let written = types(&["badge", "kicker"], true);
    let o = build(&[(TYPES, written.as_str())], &[]).await;
    let changed = match generators::read_outcome(o, "pnpm run typegen", || true) {
        Read::Commit {
            changed,
            dropped: None,
        } => changed,
        other => panic!("the types come back: {other:?}"),
    };
    let paths: Vec<String> = changed.iter().map(|(p, _)| p.clone()).collect();
    done.ran(&[TYPES.to_string()], &paths);
    gh.commit(
        "typegen",
        BRANCH,
        &changed
            .iter()
            .map(|(p, c)| (p.as_str(), c.as_str()))
            .collect::<Vec<_>>(),
    );
    assert_eq!(done.written, vec![LOCK.to_string(), TYPES.to_string()]);
    assert!(
        done.unchanged.is_empty() && done.left.is_empty(),
        "{done:?}"
    );
    assert_eq!(gh.branches[BRANCH][TYPES], written);
    assert_eq!(gh.branches[BRANCH][LOCK], LOCK_WRITTEN);
    assert_eq!(gh.branches[BRANCH][HERO], hero_merged());

    // The run page says what was done; no model's merge of them is there.
    let mut end = Ending::default();
    end.said(done.note(BASE));
    end.status = common::run_status::AWAITING_CI.into();
    assert!(
        end.says("written again by their own tools and committed"),
        "{:?}",
        end.words
    );
    assert!(end.says("never a model's merge of them"));
    end.never_says(OLD);

    // A tool that could not run leaves the base's version, said with why.
    let mut not_run = Rewritten::default();
    not_run.not_written(&asked, "no sandbox is set up");
    let left = not_run.note(BASE);
    assert!(
        left.contains("no sandbox is set up") && left.contains("checks show whether it fits"),
        "{left}"
    );
    for phrase in crate::passes::ownership::HAND_OFF_PHRASES {
        assert!(!left.to_lowercase().contains(phrase), "a hand-off phrase");
    }
}

#[test]
fn the_same_refused_conflict_is_not_asked_about_twice() {
    let mut repo = Repo::component_conflicts();
    let mut kept = Refusals::default();
    let mut model = Counting::new(only_prose);
    let refused = run(round(&repo, &mut kept, &mut model)).expect_err("a refused merge");
    // The model had its say, on the hunk and on its smaller pieces.
    let asked = model.total();
    assert_eq!(asked, 2);
    assert_eq!(refused.again, Again::Settled);
    assert_eq!(kept.files.len(), 1);

    // The round ends at once with one question to a person, the two
    // versions shown: no fresh step asks the model again.
    let mut end = Ending::default();
    let AfterRefused::Ask { question, comment } =
        after_refused(&conflict_round(), &refused, &repo.base_head(), BASE)
    else {
        panic!("expected one question")
    };
    assert_eq!(question.code(), "product_decision");
    assert!(comment.contains("<h1 id=\"hero-heading\">{kicker ?? title}</h1>"));
    assert!(comment.contains("<h1 className=\"hero-title\">{title}</h1>"));
    end.said(comment.clone());
    end.status = common::run_status::COMPLETED.into();

    // The base moves again, in a file the branch never touched. The watch
    // finds the branch where it was, parted where it did, and the refused
    // file as the base still has it: it starts no round.
    let head = repo.head();
    repo.base.insert(SPEC.into(), "// a new spec\n".into());
    assert_eq!(repo.head(), head);
    let on_base = |repo: &Repo| HashMap::from([(HERO.to_string(), blob(&repo.base[HERO]))]);
    assert!(kept.stands(&head, FORK, &on_base(&repo)));

    // A round started all the same asks nothing: the plan knows the three
    // versions, and the merge is refused as it was.
    let again = run(round(&repo, &mut kept, &mut model)).expect_err("refused as before");
    assert_eq!(
        model.total(),
        asked,
        "the same three versions were put to a model again"
    );
    assert_eq!(again.again, Again::Known);
    // It ends on the same question in the same words (the comment is one
    // status, edited in place): never a second one.
    let AfterRefused::Ask {
        comment: second, ..
    } = after_refused(&conflict_round(), &again, &repo.base_head(), BASE)
    else {
        panic!("expected the same question")
    };
    assert_eq!(second, comment);
    assert_eq!(end.words.len(), 1);

    // A base that changes the refused file itself is a new conflict: the
    // watch starts a round, and the model is asked about the new versions.
    repo.base
        .insert(HERO.into(), HERO_MAIN.replace("hero-wide", "hero-wider"));
    assert!(!kept.stands(&head, FORK, &on_base(&repo)));
    let _ = run(round(&repo, &mut kept, &mut model));
    assert_eq!(model.total(), asked + 2);
    // A branch that moved is one too.
    assert!(!kept.stands("another-head", FORK, &on_base(&repo)));
}

#[test]
fn a_reply_cut_at_the_output_limit_is_refused_at_once() {
    let repo = Repo::component_conflicts();
    let mut kept = Refusals::default();
    // What there is of the reply is the right merge: it is cut, so it is
    // refused without a look.
    let mut model = Counting::new(merges_the_heading);
    model.cut = true;
    let refused = run(round(&repo, &mut kept, &mut model)).expect_err("a cut reply");
    assert_eq!(model.total(), 1, "asked again at the size that was cut");
    assert!(refused.why.contains(OLD), "{refused}");
    assert_eq!(refused.again, Again::Settled);
    // Kept: the next round asks nothing.
    let asked = model.total();
    let again = run(round(&repo, &mut kept, &mut model)).expect_err("refused as before");
    assert_eq!((model.total(), again.again), (asked, Again::Known));
}

#[test]
fn a_hunk_whose_two_sides_cannot_fit_a_reply_is_never_sent() {
    // A long page a person wrote; both sides rewrote all of it. No tool
    // writes it, so it is the merge's to make.
    let repo = Repo::parted().both_changed(
        PAGE,
        &types(&[], false),
        &types(&["badge"], true),
        &types(&["kicker"], false),
    );
    let mut kept = Refusals::default();
    let mut model = Counting::new(only_prose);
    let refused = run(round(&repo, &mut kept, &mut model)).expect_err("too large to merge");
    assert_eq!((model.total(), model.tokens), (0, 0));
    assert!(refused.why.contains("too large for a model to merge"));
    assert_eq!(refused.again, Again::Settled);
    let c = refused.contested.as_ref().expect("the contested hunk");
    assert!(c.too_large && c.path == PAGE);
    assert!(c.ours_lines > 1000 && c.theirs_lines > 1000);

    // One question, at once, that says why and fits a comment: each side
    // by its first lines, with how many there are.
    let AfterRefused::Ask { question, comment } =
        after_refused(&conflict_round(), &refused, &repo.base_head(), BASE)
    else {
        panic!("expected one question")
    };
    assert!(question.line().contains(PAGE));
    assert!(comment.contains("too many for CoderHelm to merge safely"));
    assert!(comment.contains(&format!("of {} lines)", c.ours_lines)));
    assert!(comment.len() < 10_000, "{} bytes", comment.len());
    // Kept like any settled refusal: a moved base asks nothing.
    assert_eq!(kept.files.len(), 1);
    let again = run(round(&repo, &mut kept, &mut model)).expect_err("refused as before");
    assert_eq!((model.total(), again.again), (0, Again::Known));
}

/// The branch's lockfile with a setting added at its top, apart from the
/// lines the base changed.
const LOCK_BRANCH_APART: &str = "lockfileVersion: '9.0'\n\nsettings:\n  autoInstallPeers: true\n\nimporters:\n\n  .:\n    dependencies:\n      next:\n        specifier: ^15.0.0\n        version: 15.0.3\n\npackages:\n\n  next@15.0.3:\n    resolution: {integrity: sha512-aaaa}\n";

#[test]
fn outside_a_run_a_file_a_tool_writes_takes_only_what_git_merges() {
    // A merge that is not part of a run (an update of the branch before an
    // auto-merge) has no sandbox to run a tool in. The generated types, laid
    // out anew on one side, overlap everywhere: refused, and no model is
    // asked. The hand-written file is merged as it is in a run.
    let repo = Repo::conflicted();
    let mut model = Counting::new(merges_the_heading);
    let mut kept = Refusals::default();
    let refused = run(merge(&repo, false, &mut kept, &mut model)).expect_err("the types overlap");
    assert_eq!(
        (model.calls.get(TYPES), model.calls.get(LOCK)),
        (None, None)
    );
    assert_eq!(model.total(), 1, "only the hand-written hunk is asked");
    assert!(
        refused.why.contains("both sides changed the same lines"),
        "{refused}"
    );
    // No hunk of a generated file is put to a person, and outside a run
    // nothing is kept.
    assert!(refused.contested.is_none() && !refused.settled());
    assert!(kept.is_empty());

    // A lockfile both sides changed apart merges as git merges it.
    let repo = Repo::parted().both_changed(LOCK, LOCK_ANCESTOR, LOCK_MAIN, LOCK_BRANCH_APART);
    let mut model = Counting::new(only_prose);
    let merged = run(merge(&repo, false, &mut kept, &mut model)).expect("merged as git merges it");
    assert_eq!(model.total(), 0);
    assert!(merged.regenerate.is_empty());
    assert_eq!(
        merged.files[LOCK],
        LOCK_MAIN.replace(
            "importers:",
            "settings:\n  autoInstallPeers: true\n\nimporters:"
        )
    );
}

#[test]
fn a_folder_a_generator_writes_into_never_claims_a_persons_file() {
    // graphql-codegen's near-operation-file preset writes beside the
    // operations, so its config names a folder. The component in that
    // folder is a person's: it is merged, never taken from the base for a
    // tool that would not write the branch's work back.
    let mut tools = generators::tools_in(&monorepo());
    tools.push(generators::Generator {
        kind: generators::GenKind::GraphqlCodegen,
        name: "graphql-codegen".into(),
        command: "npx graphql-codegen --config codegen.yml".into(),
        inputs: vec!["apps/web/src/**/*.graphql".into()],
        outputs: vec!["apps/web/src/".into()],
    });
    let plan = plan(&Repo::conflicted(), &tools, &Refusals::default());
    let merged: Vec<&str> = plan.to_merge.iter().map(|m| m.path.as_str()).collect();
    assert_eq!(merged, vec![HERO]);
    // The types are still the typegen's: its config names the file.
    let tooled: Vec<(&str, bool)> = plan
        .regenerate
        .iter()
        .map(|r| (r.file.path.as_str(), r.by.contains("typegen")))
        .collect();
    assert_eq!(tooled, vec![(TYPES, true), (LOCK, false)]);
}

/// The wiring: the merge knows the tools and the refusals before it plans,
/// a known refusal ends it before a blob is read, the tools run after the
/// merge is committed, one request is made for one hunk, and the watch
/// asks whether a refusal stands before it starts a round.
#[test]
fn the_merge_the_model_call_and_the_watch_are_wired_to_it() {
    let pr = include_str!("../pr.rs");
    let resolve = fn_src(pr, "pub async fn resolve_conflicts(");
    let at = |needle: &str| {
        resolve
            .find(needle)
            .unwrap_or_else(|| panic!("{needle} is gone"))
    };
    assert!(at("load_refusals(state, &msg.team_id, run_id)") < at("let planned = merge_plan("));
    assert!(
        at("super::generators::tools(github, owner, repo, branch)")
            < at("let planned = merge_plan(")
    );
    assert!(at("let planned = merge_plan(") < at("planned.refused.first()"));
    assert!(at("planned.refused.first()") < at("github.blob_bytes("));
    // In a run, the base's version is laid over the branch and its tool
    // writes it again after the merge commit.
    assert!(at("Some(r.entry())") < at(".create_merge_commit("));
    assert!(at("merge_file_keeping(") < at(".create_merge_commit("));
    assert!(at(".create_merge_commit(") < at("super::generators::rewrite_after_merge("));
    // Outside a run no tool can write it again: it takes only the merge git
    // makes on its own, never a model's.
    assert!(at("None => (Vec::new(), planned.regenerate)") < at("github.blob_bytes("));
    assert!(at("github.blob_bytes(") < at("merge3::merge_clean(path"));
    assert!(at("merge3::merge_clean(path") < at(".create_merge_commit("));
    let refuse = fn_src(pr, "async fn refuse_merge(");
    assert!(refuse.contains("refused.settled()") && refuse.contains(".remember("));
    // A lockfile that reaches the merge by another path (a rebuilt stack)
    // takes only the merge git makes on its own there too.
    let file = fn_src(pr, "async fn merge_file_keeping(");
    let clean = file
        .find("merge3::merge_clean(path")
        .expect("a lockfile's merge");
    assert!(
        file.find("common::lockfile_sync::lock_manager(path)")
            .unwrap()
            < clean
    );
    assert!(clean < file.find("merge3::merge_text_keeping(").unwrap());

    // One request for one hunk, and its stop reason read.
    let hunk = fn_src(pr, "impl merge3::HunkModel for HunkByModel<'_> {");
    assert!(hunk.contains("provider::converse_whole("));
    assert!(hunk.contains("max_tokens: merge3::REPLY_MAX_TOKENS as i32,"));
    assert!(hunk.contains("cut: answer.stop.cut(),"));
    let provider = include_str!("../../agent/provider.rs");
    let whole = fn_src(provider, "pub async fn converse_whole(");
    assert!(whole.contains("max_turns: 1,") && whole.contains("AnswerForm::Whole"));
    let anthropic = include_str!("../../agent/anthropic.rs");
    let lp = fn_src(anthropic, "pub async fn converse_tool_loop(");
    assert!(
        lp.find("AnswerForm::Whole && response.stop().cut()")
            .expect("a cut whole answer ends the loop")
            < lp.find("cut_before_acting(").unwrap()
    );

    // The watch: a refusal that stands is found after the claim and before
    // anything is started.
    let look = fn_src(include_str!("../pr_watch.rs"), "pub async fn look(");
    let claimed = look.find("claim(state, c, field, &value)").unwrap();
    let stands = look
        .find("refusal_stands(github, c, &seen)")
        .expect("the watch asks whether the refusal stands");
    assert!(claimed < stands);
    assert!(look[stands..].contains("perform(state, github, c, &seen, &act)"));
    // The round: a settled refusal is never tried again.
    let after = fn_src(include_str!("../resume.rs"), "pub(crate) fn after_refused(");
    assert!(after.contains("!refused.settled() && next.may_continue()"));
}
