//! What looks like a secret never stands in a text CoderHelm writes.
//!
//! A file with a secret is stopped before the push (`push_gate::outgoing`).
//! A title, a description, a comment, a review, a ticket or a commit message
//! can't be stopped for one: the rest of it is needed. So the secret is taken
//! out and [`LEFT_OUT`] stands in its place, and the run says that something
//! was left out (`run_stop::Stop::text_left_out`), never what.
//!
//! What counts as a secret are the kinds of the files' own check, read the
//! way people write them ([`text_scan`]).
//!
//! Every text for GitHub passes [`without_secrets`] in
//! `outbound_text::scrub`; everything sent to a tracker's app passes
//! [`clean`] where it is sent. A comment's hidden marker holds the comment's
//! text once more, written as JSON: `conversation::with_marker` cleans it
//! before it is written so.

use serde_json::Value;

mod text_scan;

/// What stands where a secret was.
pub const LEFT_OUT: &str = "[removed: looks like a secret]";

/// The run page's line.
pub const PAGE_LINE: &str = "Something was left out of a text for GitHub or the ticket, because \
                             it looked like a secret.";

/// The key a tracker's app knows CoderHelm by: no text, sent as it is.
const APP_KEY: &str = "forge_secret";

/// `text` with every secret in it replaced by [`LEFT_OUT`]. A text without
/// one comes back as it was.
pub fn without_secrets(text: &str) -> String {
    without_secrets_on(text, None)
}

/// [`without_secrets`] for a review comment on the file `path`: a suggestion
/// in it is that file's code, so a test's made up keys stay in one.
///
/// CoderHelm's own marker at its end stays as it is: its texts are clean, and
/// it is JSON, which a line of text cleaned in it would break.
pub fn without_secrets_on(text: &str, path: Option<&str>) -> String {
    let (text, marker) = crate::conversation::split_own_marker(text);
    cleaned(text, path) + marker
}

/// Whether nothing in `text` looks like a secret.
pub(crate) fn is_clean(text: &str) -> bool {
    taken_out(text, None).is_none()
}

fn cleaned(text: &str, path: Option<&str>) -> String {
    let Some(out) = taken_out(text, path) else {
        return text.to_string();
    };
    if let Some(run) = crate::run_stop::current() {
        run.text_left_out();
    }
    tracing::warn!("A text for GitHub or a ticket held what looks like a secret: it was left out");
    out
}

/// `items` as a log line may hold them. No text was sent, so the run's page
/// says nothing.
pub fn for_log(items: &[String]) -> Vec<String> {
    let clean = |t: &String| taken_out(t, None).unwrap_or_else(|| t.clone());
    items.iter().map(clean).collect()
}

/// [`without_secrets`] on every string of what a tracker's app is sent.
pub fn clean(v: &Value) -> Value {
    match v {
        Value::String(s) => Value::String(without_secrets(s)),
        Value::Array(a) => Value::Array(a.iter().map(clean).collect()),
        Value::Object(o) => Value::Object(
            o.iter()
                .map(|(k, v)| {
                    let v = if k == APP_KEY { v.clone() } else { clean(v) };
                    (k.clone(), v)
                })
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Whether the run's page has yet to say that something was left out: kept on
/// the run, so it is said once. `false` too when there is no such run.
pub async fn first_time(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    run: &str,
) -> bool {
    use aws_sdk_dynamodb::types::AttributeValue as A;
    if run.is_empty() {
        return false;
    }
    let kept = dynamo
        .update_item()
        .table_name(table)
        .key("team_id", A::S(team.to_string()))
        .key("run_id", A::S(run.to_string()))
        .update_expression("SET left_out_at = :now")
        .condition_expression("attribute_exists(run_id) AND attribute_not_exists(left_out_at)")
        .expression_attribute_values(":now", A::S(chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
    match kept {
        Ok(_) => true,
        Err(e) => {
            let e = format!("{e:?}");
            if !e.contains("ConditionalCheckFailed") {
                tracing::warn!(run_id = run, error = %e, "The run's page can't say what was left out");
            }
            false
        }
    }
}

/// `text` without its secrets, or `None` when it has none.
fn taken_out(text: &str, path: Option<&str>) -> Option<String> {
    let found = text_scan::spans(text, path);
    if found.is_empty() {
        return None;
    }
    let (mut out, mut at) = (String::with_capacity(text.len()), 0);
    for r in found {
        out.push_str(&text[at..r.start]);
        out.push_str(LEFT_OUT);
        at = r.end;
    }
    out.push_str(&text[at..]);
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outbound_text::{scrub_payload, texts};
    use crate::push_gate::outgoing::{samples, secret_hits};
    use serde_json::json;

    #[test]
    fn a_secret_is_taken_out_and_the_rest_stands() {
        let (aws, gh, slack, any) = (
            samples::aws_key(),
            samples::github_token(),
            samples::slack_token(),
            samples::random40(),
        );
        let hook = format!(
            "https://hooks.slack.com/services/T0AB12CD/B0AB12CD/{}",
            &any[..24]
        );
        let slashed = format!("{}/{}+{}==", &any[..14], &any[14..28], &any[28..]);
        let x = LEFT_OUT;
        for (text, want) in [
            (
                format!("Uses {aws} to sign in."),
                format!("Uses {x} to sign in."),
            ),
            (
                format!("curl -H 'token: {gh}' x"),
                format!("curl -H 'token: {x}' x"),
            ),
            (
                format!("(see {gh}), then {slack}."),
                format!("(see {x}), then {x}."),
            ),
            (
                format!("Posts to {hook} at noon"),
                format!("Posts to {x} at noon"),
            ),
            (
                format!("Reads it.\n```suggestion\n  const apiKey = \"{any}\"; // é\n```\nThanks"),
                format!("Reads it.\n```suggestion\n  const apiKey = \"{x}\"; // é\n```\nThanks"),
            ),
            (format!("DB_PASSWORD={slashed}"), format!("DB_PASSWORD={x}")),
            (
                format!("export API_TOKEN={any}\r\nok"),
                format!("export API_TOKEN={x}\r\nok"),
            ),
            (
                format!("  \"db_password\": \"{slashed}\","),
                format!("  \"db_password\": \"{x}\","),
            ),
            (
                format!("a_token = '{any}' and b_token = '{slashed}'"),
                format!("a_token = '{x}' and b_token = '{x}'"),
            ),
            (
                format!("Before\n{}\nAfter", samples::private_key()),
                format!("Before\n{x}\nAfter"),
            ),
            (
                format!("k = \"{}\";\nAfter", samples::private_key()),
                format!("k = \"{x}\";\nAfter"),
            ),
            (
                format!("{}\n\n{}", samples::private_key(), samples::private_key()),
                format!("{x}\n\n{x}"),
            ),
        ] {
            let got = without_secrets(&text);
            assert_eq!(got, want);
            // The files' check finds nothing in it either.
            assert!(secret_hits("text.env", &got).is_empty(), "{got}");
            // Once more changes nothing.
            assert_eq!(without_secrets(&got), got);
        }
        // Cut off before its end, a key's lines still go.
        let cut = samples::private_key();
        let cut = cut.split("\n-----END").next().unwrap();
        assert_eq!(
            without_secrets(&format!("{cut}\n\nAfter")),
            format!("{x}\n\nAfter")
        );
    }

    #[test]
    fn hashes_ids_examples_and_pictures_stay() {
        let sha = "5140682c224b0d3a22bfd597aa11bb22cc33dd44";
        let sha256 = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";
        let uuid = "550e8400-e29b-41d4-a716-446655440000";
        let any = samples::random40();
        // The address Slack's own documentation shows.
        let zeros = "0".repeat(8);
        let slack_example = format!(
            "https://hooks.slack.com/services/T{zeros}/B{zeros}/{}",
            "X".repeat(24)
        );
        let mut stays = vec![
            format!("Reverts commit {sha} (see {})", &sha[..8]),
            format!("https://github.com/acme/web/commit/{sha}"),
            format!("Image sha256:{sha256}"),
            format!("The session's id is {uuid}; token use fell."),
            format!("\"integrity\": \"sha512-{any}{any}==\""),
            format!("![The page](data:image/png;base64,iVBORw0KGgo{any}/{any}+{any}==)"),
            format!("<img src=\"data:image/png;base64,iVBORw0KGgo{any}/{any}\" alt=\"password\">"),
            "Set `GITHUB_TOKEN` and `API_KEY=your_api_key_here_please` first.".to_string(),
            "The password is checked before the token is made.".to_string(),
            slack_example,
        ];
        // What the files' own check lets through.
        stays.extend(samples::no_secrets().into_iter().map(|(_, line)| line));
        for text in stays {
            assert_eq!(without_secrets(&text), text);
        }
    }

    /// A test's made up key in a suggestion is that test's code; a provider's
    /// token counts there too, and so does the comment around it.
    #[test]
    fn a_suggestion_is_read_as_the_file_it_is_for() {
        let (any, gh) = (samples::random40(), samples::github_token());
        let code = format!("  const apiKey = \"{any}\";");
        let body = format!("Uses `API_KEY={any}`.\n```suggestion\n{code}\n```\n");
        let sent = |path: &str, body: &str| {
            let sent = scrub_payload(&json!({"comments": [{"path": path, "body": body}]}));
            sent["comments"][0]["body"].as_str().unwrap().to_string()
        };
        let around = body.replacen(&any, LEFT_OUT, 1);
        assert_eq!(sent("src/cart.test.ts", &body), around);
        assert_eq!(sent("src/cart.ts", &body), body.replace(&any, LEFT_OUT));
        let token = body.replace(&any, &gh);
        let without = token.replace(&gh, LEFT_OUT);
        assert_eq!(sent("src/cart.test.ts", &token), without);
    }

    #[test]
    fn a_log_line_holds_no_secret() {
        let (any, gh) = (samples::random40(), samples::github_token());
        let items = [format!("Set API_KEY={any}"), gh, "Nothing".to_string()];
        let x = LEFT_OUT;
        assert_eq!(
            for_log(&items),
            [format!("Set API_KEY={x}"), x.to_string(), "Nothing".into()]
        );
    }

    /// Every text GitHub shows, wherever it stands in what is sent; a file's
    /// content has its own check and is not touched.
    #[test]
    fn every_text_for_github_passes_the_check() {
        let gh = samples::github_token();
        let held = format!("Uses {gh}");
        let sent = scrub_payload(&json!({
            "title": held, "body": held, "message": held, "commit_message": held,
            "content": held, "sha": "abc",
            "comments": [{ "path": "a.ts", "body": held }],
            "output": { "summary": held },
            "variables": { "input": { "body": held } },
        }));
        let all = texts(&sent);
        assert_eq!(all.len(), 7);
        for t in all {
            assert_eq!(t, format!("Uses {LEFT_OUT}"));
        }
        assert_eq!(sent["content"], json!(held));
    }

    #[test]
    fn a_trackers_app_keeps_its_key() {
        let gh = samples::github_token();
        let sent = clean(&json!({
            "forge_secret": gh,
            "summary": format!("Rotate {gh}"),
            "voyage": { "fields": [{ "text": gh }], "n": 3 },
        }));
        assert_eq!(
            sent,
            json!({
                "forge_secret": gh,
                "summary": format!("Rotate {LEFT_OUT}"),
                "voyage": { "fields": [{ "text": LEFT_OUT }], "n": 3 },
            })
        );
    }

    #[tokio::test]
    async fn the_run_knows_that_something_was_left_out() {
        let stop = crate::run_stop::Stop::new("run-1", 0);
        crate::run_stop::scope(stop.clone(), async {
            without_secrets("Nothing here.");
            assert!(!crate::run_stop::current().unwrap().left_out());
            without_secrets(&samples::aws_key());
        })
        .await;
        assert!(stop.left_out());
    }

    /// Whatever goes to a tracker's app with a text in it is cleaned where it
    /// is sent.
    #[test]
    fn no_ticket_writer_goes_past_the_check() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let read = |f: &str| {
            let src = std::fs::read_to_string(root.join(f)).unwrap();
            src.split("\n#[cfg(test)]\nmod ")
                .next()
                .unwrap()
                .to_string()
        };
        let (mut stack, mut seen) = (vec![], 0);
        for krate in ["common/src", "worker/src", "gateway/src"] {
            stack.push(root.join(krate));
        }
        while let Some(p) = stack.pop() {
            if p.is_dir() {
                stack.extend(std::fs::read_dir(&p).unwrap().flatten().map(|e| e.path()));
                continue;
            }
            let name = p.file_name().unwrap().to_string_lossy().to_string();
            if !name.ends_with(".rs") || name.contains("test") || name.contains("replay") {
                continue;
            }
            let src = read(p.strip_prefix(&root).unwrap().to_str().unwrap());
            for (i, _) in src.match_indices("\"projectKey\":") {
                seen += 1;
                let before: String = src[..i].chars().rev().take(120).collect();
                let before: String = before.chars().rev().collect();
                let before = before.replace("serde_json::json!", "json!");
                assert!(
                    before.contains("left_out::clean(&json!({"),
                    "{name}: {before}"
                );
            }
        }
        assert!(seen >= 3, "the scan found the writers ({seen})");
        for (file, at) in [
            ("common/src/conversation_io.rs", "left_out::clean(&payload)"),
            ("common/src/voyage_sync/jira.rs", "left_out::clean(op)"),
            ("common/src/voyage_sync/github.rs", "left_out::clean)"),
        ] {
            assert!(read(file).contains(at), "{file} sends past the check");
        }
    }
}
