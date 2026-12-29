//! What looks like a secret never stands in a text CoderHelm writes.
//!
//! A file with a secret is stopped before the push (`push_gate::outgoing`).
//! A title, a description, a comment, a review, a ticket or a commit message
//! can't be stopped for one: the rest of it is needed. So the secret is taken
//! out and [`LEFT_OUT`] stands in its place, and the run says that something
//! was left out (`run_stop::Stop::text_left_out`), never what.
//!
//! What counts as a secret is the files' own check ([`secret_hits`]) and
//! nothing else: this module only finds which part of a line it is.
//!
//! Every text for GitHub passes [`without_secrets`] in
//! `outbound_text::scrub`; everything sent to a tracker's app passes
//! [`clean`] where it is sent.

use serde_json::Value;

use crate::push_gate::outgoing::secret_hits;

/// What stands where a secret was.
pub const LEFT_OUT: &str = "[removed: looks like a secret]";

/// The run page's line.
pub const PAGE_LINE: &str = "Something was left out of a text for GitHub or the ticket, because \
                             it looked like a secret.";

/// The name a text is read under: no test's file, whose made up keys are let
/// through, and `NAME=value` counts without quotes, as in an env file.
const READ_AS: &str = "text.env";

/// The key a tracker's app knows CoderHelm by: no text, sent as it is.
const APP_KEY: &str = "forge_secret";

/// `text` with every secret in it replaced by [`LEFT_OUT`]. A text without
/// one comes back as it was.
pub fn without_secrets(text: &str) -> String {
    let Some(out) = taken_out(text) else {
        return text.to_string();
    };
    if let Some(run) = crate::run_stop::current() {
        run.text_left_out();
    }
    tracing::warn!("A text for GitHub or a ticket held what looks like a secret: it was left out");
    out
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

fn is_hit(text: &str) -> bool {
    !secret_hits(READ_AS, text).is_empty()
}

fn taken_out(text: &str) -> Option<String> {
    if !is_hit(text) {
        return None;
    }
    let mut lines: Vec<String> = text.split('\n').map(str::to_string).collect();
    // Each turn takes one secret out. A line that still holds one after many
    // turns goes as a whole.
    let mut turns = 0;
    while let Some(hit) = secret_hits(READ_AS, &lines.join("\n")).into_iter().next() {
        let at = hit.line - 1;
        turns += 1;
        if turns > 200 {
            lines[at] = LEFT_OUT.to_string();
        } else if hit.kind == "a private key" {
            take_key(&mut lines, at);
        } else {
            lines[at] = take_from(&lines[at]);
        }
    }
    Some(lines.join("\n"))
}

/// A private key, from its first line to its last.
fn take_key(lines: &mut Vec<String>, at: usize) {
    const END: &str = "-----END ";
    let start = lines[at].find("-----BEGIN ").unwrap_or(0);
    let of_key = |l: &String| {
        let l = l.trim();
        !l.is_empty()
            && l.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '='))
    };
    let body = lines[at + 1..].iter().take_while(|l| of_key(l)).count();
    let end = lines[at + 1..]
        .iter()
        // No further than the next key's first line.
        .take_while(|l| !l.contains("-----BEGIN "))
        .position(|l| l.contains(END));
    let mut line = lines[at][..start].to_string();
    line.push_str(LEFT_OUT);
    let last = match end {
        Some(i) => {
            let l = &lines[at + 1 + i];
            let after = l.find(END).map_or(0, |s| s + END.len());
            if let Some(j) = l[after..].find("-----") {
                line.push_str(&l[after + j + "-----".len()..]);
            }
            at + 1 + i
        }
        None => at + body,
    };
    lines.splice(at..=last, [line]);
}

/// `line` without its first secret: the word with which the check first says
/// there is one.
fn take_from(line: &str) -> String {
    let word = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
    let mut from = 0;
    while let Some(start) = line[from..].find(word).map(|i| from + i) {
        let end = line[start..]
            .find(|c| !word(c))
            .map_or(line.len(), |i| start + i);
        let next = line[end..].find(word).map_or(line.len(), |i| end + i);
        // Up to the next word: a value counts once its closing quote is there.
        if let Some(hit) = secret_hits(READ_AS, &line[..next]).into_iter().next() {
            let (s, e) = if hit.kind.starts_with("a secret value") {
                whole_value(line, start, end)
            } else {
                (start, end)
            };
            return format!("{}{LEFT_OUT}{}", &line[..s], &line[e..]);
        }
        from = end;
    }
    LEFT_OUT.to_string()
}

/// The value the word at `start..end` is a part of: up to a quote or a space
/// on both sides, and without its name where the line is `NAME=value`.
fn whole_value(line: &str, start: usize, end: usize) -> (usize, usize) {
    let edge = |c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '`');
    let s = line[..start].rfind(edge).map_or(0, |i| {
        i + line[i..].chars().next().map_or(1, char::len_utf8)
    });
    let e = line[end..].find(edge).map_or(line.len(), |i| end + i);
    let before = line[..s].trim();
    if before.is_empty() || before == "export" {
        if let Some(i) = line[s..start].find(['=', ':']) {
            return (s + i + 1, e);
        }
    }
    (s, e)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outbound_text::{scrub_payload, texts};
    use crate::push_gate::outgoing::samples;
    use serde_json::json;

    fn key_block() -> String {
        format!(
            "-----BEGIN {k} KEY-----\n{}{}\n{}\n-----END {k} KEY-----",
            "MIIEowIBAAKCAQEAq7Rk2ZxV9mWb4Lt8Nc3Yf6Hd1Ps5Jg0Ae7Uo",
            "2Kz4Q9wErTyUiOpAsDfGhJkL",
            "q7Rk2ZxV9mWb==",
            k = "RSA PRIVATE",
        )
    }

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
                format!("Posts to https://hooks.slack.com/services/T0AB12CD/B0AB12CD/{x} at noon"),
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
                format!("Before\n{}\nAfter", key_block()),
                format!("Before\n{x}\nAfter"),
            ),
            (
                format!("k = \"{}\";\nAfter", key_block()),
                format!("k = \"{x}\";\nAfter"),
            ),
            (
                format!("{}\n\n{}", key_block(), key_block()),
                format!("{x}\n\n{x}"),
            ),
        ] {
            let got = without_secrets(&text);
            assert_eq!(got, want);
            assert!(!is_hit(&got), "{got}");
            // Once more changes nothing.
            assert_eq!(without_secrets(&got), got);
        }
        // Cut off before its end, a key's lines still go.
        let cut = key_block();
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
