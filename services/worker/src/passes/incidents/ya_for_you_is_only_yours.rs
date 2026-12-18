//! ya. The For you page shows one person their own reviews, pull requests,
//! sprint tickets and private numbers. Three ways it could have gone wrong
//! were found in its design:
//!
//! - a route taking a user (`?user=`) would let anyone read anyone's page;
//! - the private numbers (what waits on you, your median review turnaround)
//!   read for another person would turn a private rail into a ranking;
//! - Chat's "what needs me" matched a dashboard user to a Jira account by
//!   email, and the page was to reuse it: an email can be hidden in
//!   Atlassian or differ from the sign-in email, so the wrong person's sprint
//!   could show, or another person's account could be taken over by anyone
//!   whose email matched.
//!
//! Guarantees:
//! - every For you route reads only the session's team and user; none takes
//!   a user, an email or a login from the request, and the short cache is
//!   keyed by the installation, the team and the session user;
//! - the stats are computed for the session's own GitHub login only, and
//!   nothing outside the For you page computes them;
//! - a Jira account is linked by the person's own proof, strongest first: a
//!   one-time code the person makes on the dashboard (signed for their team,
//!   used up once) redeemed from the Jira app as that account, or a pick from
//!   the site's Jira users. With no link, an email or a unique-name match
//!   (`foryou::auto_match`) is a suggestion the person can correct: it is
//!   stored with its method, shown with Change and Not me, replaced by a
//!   pick or code (a code over a pick), never made to two people (both are asked "Is this you?"),
//!   and never made again after "Not me". A wrong match shows its person only
//!   the sprint list that Jira account has, and only the code opens actions
//!   (starting runs, the needs list); the matching never reads or writes
//!   the team's Jira connection. Chat reads only the stored link.

use std::path::{Path, PathBuf};

use common::foryou;
use common::pr_record::{RequestEvent, ReviewEvent};

fn services() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("services dir")
        .to_path_buf()
}

fn read(rel: &str) -> String {
    std::fs::read_to_string(services().join(rel)).unwrap_or_else(|e| panic!("{rel}: {e}"))
}

const FILES: &[&str] = &[
    "gateway/src/routes/foryou.rs",
    "gateway/src/routes/foryou_give.rs",
    "gateway/src/routes/foryou_link.rs",
    "gateway/src/routes/foryou_nudge.rs",
    "gateway/src/routes/foryou_plan.rs",
    "gateway/src/routes/foryou_signals.rs",
    "gateway/src/routes/foryou_tests.rs",
];

/// Every struct that derives `Deserialize`, from its derive to its closing
/// brace: the shapes a request can fill.
fn request_shapes(src: &str) -> String {
    let mut out = String::new();
    let mut rest = src;
    while let Some(i) = rest.find("#[derive(") {
        let tail = &rest[i..];
        let derive_end = tail.find(")]").map(|e| e + 2).unwrap_or(tail.len());
        let deserialized = tail[..derive_end].contains("Deserialize");
        let item_end = tail.find("\n}").map(|e| e + 2).unwrap_or(tail.len());
        if deserialized {
            out.push_str(&tail[..item_end]);
            out.push('\n');
        }
        rest = &tail[derive_end..];
    }
    out
}

#[test]
fn a_request_shape_is_found_and_an_internal_one_is_not() {
    let src = "#[derive(Debug, Deserialize)]\npub struct Q {\n    pub user: String,\n}\n#[derive(Debug, Clone)]\npub struct Viewer {\n    pub login: String,\n}\n";
    let shapes = request_shapes(src);
    assert!(shapes.contains("pub user:"));
    assert!(!shapes.contains("pub login:"));
}

/// The source without its test module.
fn code(rel: &str) -> String {
    let src = read(rel);
    match src.find("#[cfg(test)]") {
        Some(i) => src[..i].to_string(),
        None => src,
    }
}

#[test]
fn every_for_you_route_is_the_sessions_and_takes_no_user() {
    let main = read("gateway/src/main.rs");
    let routes: Vec<&str> = main.lines().filter(|l| l.contains("\"/foryou")).collect();
    assert!(routes.len() >= 6, "{routes:?}");
    for r in &routes {
        // The path literal alone: `:name` or `{name}` would take a person.
        let path = r.split('"').nth(1).unwrap_or_default();
        assert!(
            !path.contains(':') && !path.contains('{'),
            "a For you path takes no parameter: {r}"
        );
    }
    for f in FILES {
        let src = code(f);
        // No request shape (a struct read from a query or a body) names a
        // person. Internal structs, like the page's own viewer, are filled
        // from the session and are not read here.
        let shapes = request_shapes(&src);
        for field in [
            "pub user:",
            "pub user_id:",
            "pub email:",
            "pub login:",
            "pub person:",
            "pub sub:",
        ] {
            assert!(
                !shapes.contains(field),
                "{f} reads a person from the request ({field})"
            );
        }
        for q in [
            "q.user",
            "body.user",
            "q.email",
            "body.email",
            "q.login",
            "body.login",
        ] {
            assert!(
                !src.contains(q),
                "{f} reads a person from the request ({q})"
            );
        }
    }
    // Every person's settings and links are keyed by the session's user.
    let page = code("gateway/src/routes/foryou.rs");
    assert!(page.contains(
        "let key = read_key(installation, &format!(\"foryou#{}#{user}\", claims.team_id));"
    ));
    // The page takes the session and one flag (`fresh`), never a person.
    assert!(page.contains("pub async fn get_for_you(\n    State(state): State<Arc<AppState>>,\n    Extension(claims): Extension<Claims>,\n    axum::extract::Query(q): axum::extract::Query<ForYouQuery>,\n) -> Result<axum::response::Response, StatusCode> {"),
        "GET /api/foryou takes only the session, the fresh flag and the version it shows");
    assert!(page.contains("pub struct ForYouQuery {\n    /// The page asks for a read that doesn't lean on kept answers (after it\n    /// showed kept ones with their age).\n    #[serde(default)]\n    pub fresh: Option<String>,\n    /// The version of the page the caller already shows: when nothing changed\n    /// since, the answer is `304` with no body.\n    #[serde(default)]\n    pub since: Option<String>,\n}"),
        "the page's query names no person");
    assert!(page.contains("pub async fn get_stuck(\n    State(state): State<Arc<AppState>>,\n    Extension(claims): Extension<Claims>,\n    axum::extract::Query(q): axum::extract::Query<ForYouQuery>,\n) -> Json<Value> {"),
        "GET /api/foryou/stuck is the session's own too");
    let link = code("gateway/src/routes/foryou_link.rs");
    assert!(link.contains(".strip_prefix(\"USER#\")"));
    assert_ne!(foryou::user_sk("dana"), foryou::user_sk("mara"));
    assert_ne!(foryou::jira_link_sk("dana"), foryou::jira_link_sk("mara"));
}

#[test]
fn stats_are_never_computed_for_another_person() {
    // The numbers are one login's: another reviewer's reviews never count.
    let logs = vec![(
        vec![
            RequestEvent {
                who: "dana".into(),
                at: 1_000,
                removed_at: 0,
            },
            RequestEvent {
                who: "mara".into(),
                at: 1_000,
                removed_at: 0,
            },
        ],
        vec![
            ReviewEvent {
                who: "mara".into(),
                state: "APPROVED".into(),
                sha: String::new(),
                at: 1_060,
                human: true,
                has_body: false,
            },
            ReviewEvent {
                who: "dana".into(),
                state: "APPROVED".into(),
                sha: String::new(),
                at: 4_600,
                human: true,
                has_body: false,
            },
        ],
    )];
    assert_eq!(
        foryou::review_turnaround(&logs, "dana", 10_000),
        Some((3_600, 1))
    );
    // Only the For you page computes them, and only for the session's login.
    for dir in ["gateway/src", "worker/src"] {
        for e in walk(&services().join(dir)) {
            let rel = e
                .strip_prefix(services())
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let src = std::fs::read_to_string(&e).unwrap_or_default();
            if src.contains("review_turnaround(")
                && !rel.ends_with("incidents/ya_for_you_is_only_yours.rs")
            {
                assert_eq!(
                    rel, "gateway/src/routes/foryou.rs",
                    "{rel} computes a person's review turnaround"
                );
            }
        }
    }
    let page = code("gateway/src/routes/foryou.rs");
    assert!(page.contains("foryou::review_turnaround(&logs, &login, now)"));
    assert!(page.contains("let login = v.github.clone().unwrap_or_default();"));
    assert!(page.contains("github: claims.github_login.clone().filter(|g| !g.trim().is_empty()),"));
}

fn walk(p: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Ok(rd) = std::fs::read_dir(p) {
        for e in rd.flatten() {
            let path = e.path();
            if path.is_dir() {
                out.extend(walk(&path));
            } else if path.extension().is_some_and(|x| x == "rs") {
                out.push(path);
            }
        }
    }
    out
}

#[test]
fn email_alone_never_links_an_identity() {
    // The suggestion is all an email can make, and only for one unlinked
    // account seen with exactly that email.
    let seen = vec![foryou::SeenJiraUser {
        account_id: "557058:dana0001".into(),
        name: "Dana Ortiz".into(),
        email: "dana@example.com".into(),
        linked: false,
        seen_on: vec!["BOOK-112".into()],
        linked_method: String::new(),
    }];
    assert!(foryou::identity_suggestion(&seen, "dana@example.com", &Default::default()).is_some());
    // The automatic match: by email, else a name only one Jira user has; a
    // second person who fits means nobody is linked; "Not me" is final.
    let me = foryou::Person {
        email: "dana@example.com",
        name: "Dana Ortiz",
    };
    assert!(matches!(
        foryou::auto_match(&seen, me, &Default::default(), &[]),
        foryou::AutoMatch::Matched(_, foryou::LinkMethod::Email)
    ));
    let rival = foryou::Person {
        email: "d@other.example",
        name: "Dana Ortiz",
    };
    assert!(matches!(
        foryou::auto_match(&seen, me, &Default::default(), &[rival]),
        foryou::AutoMatch::Conflict(_)
    ));
    let declined: std::collections::BTreeSet<String> = ["557058:dana0001".to_string()].into();
    assert_eq!(
        foryou::auto_match(&seen, me, &declined, &[]),
        foryou::AutoMatch::Nothing
    );
    // A link needs a code signed for the team: no email in it, and another
    // team's code or a changed one is refused before any read.
    let (made, _) = foryou::issue_code(b"k", "TEAM#a", [9, 9, 9, 9, 9]);
    assert!(foryou::verify_code(b"k", "TEAM#a", &made));
    assert!(!foryou::verify_code(b"k", "TEAM#b", &made));
    // Only the link route writes a link, and only after the code is
    // checked and used up.
    for dir in ["gateway/src", "worker/src", "common/src"] {
        for e in walk(&services().join(dir)) {
            let rel = e
                .strip_prefix(services())
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            if rel.contains("/incidents/") || rel.ends_with("common/src/foryou.rs") {
                continue;
            }
            let src = std::fs::read_to_string(&e).unwrap_or_default();
            if src.contains("foryou::jira_link_sk(") && src.contains(".put_item()") {
                assert_eq!(
                    rel, "gateway/src/routes/foryou_link.rs",
                    "{rel} writes a Jira link"
                );
            }
            assert!(
                !src.contains("fn jira_accounts("),
                "{rel} finds Jira accounts by email"
            );
        }
    }
    let link = code("gateway/src/routes/foryou_link.rs");
    let verify = link.find("foryou::verify_code(").unwrap();
    // Used up only while unexpired, in the same conditional delete.
    let used_up = link
        .find("condition_expression(\"attribute_exists(sk) AND expires_at > :now\")")
        .unwrap();
    let write = link
        .find("match link(state, &team, &user, &account, foryou::LinkMethod::Code)")
        .unwrap();
    assert!(verify < used_up && used_up < write);
    // An email or name match is made in one place, by the pure rule, with its
    // method kept; a person's own link displaces a match, never the reverse.
    assert!(link.contains("foryou::auto_match("));
    assert!(link.contains("async fn displace_weaker("));
    assert!(link.contains("displace_weaker(state, team, account, user, method).await;"));
    // Only the signed code is proof: the actions read that link, never a
    // match or a pick.
    let identity = code("gateway/src/identity.rs");
    assert!(identity.contains("pub async fn proven_jira("));
    // Whose runs and questions a person owns is read from the proven account
    // too, never from a match or a pick.
    let page = read("gateway/src/routes/foryou.rs");
    assert!(page.contains("v.proven_jira()"));
    assert!(!page.contains("jira_id: v.jira.clone()"));
    for rel in [
        "gateway/src/routes/foryou_give.rs",
        "gateway/src/routes/chat_work_needs.rs",
    ] {
        let src = read(rel);
        assert!(
            src.contains("identity::proven_jira(") || src.contains("identity::jira_proof("),
            "{rel} needs proof"
        );
        assert!(
            !src.contains("foryou_link::linked_jira("),
            "{rel} acts on a match"
        );
    }
    assert!(
        link.contains("p.identity_no.insert(account.clone())"),
        "Not me is remembered"
    );
    // The personal Jira link never reads or writes the team's Jira connection
    // or installation (only the webhook that proves a team by its own secret
    // does).
    for name in [
        "pub async fn linked_or_matched(",
        "async fn other_people(",
        "pub async fn search(",
        "pub async fn pick(",
        "pub async fn not_me(",
        "async fn link(",
        "async fn displace_weaker(",
    ] {
        let at = link.find(name).unwrap_or_else(|| panic!("{name}"));
        let body = &link[at..];
        let body = &body[..body.find("\n}\n").unwrap()];
        for forbidden in [
            "jira_config_table_name",
            "teams_table_name",
            "github_install",
            "forge_secret",
        ] {
            assert!(
                !body.contains(forbidden),
                "{name} touches the team's connection ({forbidden})"
            );
        }
    }
    // Chat's "what needs me" reads only the link, never an email match.
    let needs = code("gateway/src/routes/chat_work_needs.rs");
    assert!(needs.contains("src.store.jira_link(src.team, &me.user)"));
    assert!(
        !needs.contains("requester_email\").eq_ignore_ascii_case"),
        "no Jira id from runs by email"
    );
    // A Jira event refreshing a user's name never erases who linked it.
    let hook = code("gateway/src/routes/jira_webhook.rs");
    let remember = &hook[hook.find("async fn remember_jira_users").unwrap()..];
    let remember = &remember[..remember.find("\n}\n").unwrap()];
    assert!(remember.contains(".update_item()") && !remember.contains(".put_item()"));
}
