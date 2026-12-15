//! `POST /api/runner/runs/{run_id}/evidence`: typed evidence a machine
//! sends back about its round (`runner_api::evidence`).
//!
//! Multipart: a JSON part named `meta` ([`EvidencePost`]) and up to four
//! file parts. File parts are refused for now (screenshots and traces need
//! a private store local runs don't have yet); a post may also be plain
//! JSON. The post is bound to the round exactly as an upload is: the
//! lease's `round` and `epoch` (an old epoch gets `epoch_moved`), the
//! brief's `base_sha`, and the round's last posted `diff` hash. Each item
//! is checked and scanned again here; a hit refuses that item and names
//! the field, never the value. At most ten posts a minute per run, forty
//! items and the team's limit in bytes (20 MB by default) per round.
//!
//! Evidence is a note for people, never a pass: this route writes the
//! round's evidence record and a digest on the run, and nothing else (no
//! check, no merge state, no flaky ledger, no Learning).

use aws_sdk_dynamodb::types::AttributeValue;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use common::local_runs::evidence::{self as ev, Record};
use common::local_runs::store::{action, Tables, Write};
use runner_api::evidence::{
    EvidenceAnswer, EvidencePost, Refusal, FILES_NOT_TAKEN, FILE_PARTS, MAX_ITEMS,
};
use runner_api::run::Brief;
use runner_api::{ErrorBody, ErrorCode};

use super::runner::caller;
use super::{fail, now, ok, rfc, tables, unavailable, Shared};

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}
fn n(v: impl ToString) -> AttributeValue {
    AttributeValue::N(v.to_string())
}

/// One part of a multipart body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Part {
    pub name: String,
    pub filename: Option<String>,
    pub body: Vec<u8>,
}

/// The boundary of a `multipart/form-data` content type.
pub fn boundary(content_type: &str) -> Option<String> {
    let (kind, rest) = content_type.split_once(';')?;
    if !kind.trim().eq_ignore_ascii_case("multipart/form-data") {
        return None;
    }
    rest.split(';').find_map(|p| {
        let (k, v) = p.trim().split_once('=')?;
        k.trim()
            .eq_ignore_ascii_case("boundary")
            .then(|| v.trim().trim_matches('"').to_string())
            .filter(|b| !b.is_empty() && b.len() <= 200)
    })
}

fn find(hay: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    if needle.is_empty() || hay.len() < needle.len() {
        return None;
    }
    (from..=hay.len() - needle.len()).find(|&i| &hay[i..i + needle.len()] == needle)
}

/// The parts of a multipart body (RFC 7578), at most `max` of them.
pub fn parts(body: &[u8], boundary: &str, max: usize) -> Result<Vec<Part>, &'static str> {
    let delim = format!("--{boundary}").into_bytes();
    let mut out = Vec::new();
    let Some(mut at) = find(body, &delim, 0) else {
        return Err("The body has no parts.");
    };
    loop {
        at += delim.len();
        if body.get(at..at + 2) == Some(b"--") {
            return Ok(out);
        }
        // Past the line break after the delimiter.
        if body.get(at..at + 2) == Some(b"\r\n") {
            at += 2;
        }
        let Some(head_end) = find(body, b"\r\n\r\n", at) else {
            return Err("A part has no headers.");
        };
        let head = String::from_utf8_lossy(&body[at..head_end]).to_string();
        let start = head_end + 4;
        let Some(next) = find(body, &[b"\r\n".as_slice(), &delim].concat(), start) else {
            return Err("A part isn't closed.");
        };
        let mut name = String::new();
        let mut filename = None;
        for line in head.lines() {
            let Some((k, v)) = line.split_once(':') else {
                continue;
            };
            if !k.trim().eq_ignore_ascii_case("content-disposition") {
                continue;
            }
            for p in v.split(';') {
                if let Some((pk, pv)) = p.trim().split_once('=') {
                    let pv = pv.trim().trim_matches('"').to_string();
                    match pk.trim() {
                        "name" => name = pv,
                        "filename" => filename = Some(pv),
                        _ => {}
                    }
                }
            }
        }
        out.push(Part {
            name,
            filename,
            body: body[start..next].to_vec(),
        });
        if out.len() > max {
            return Err("Too many parts.");
        }
        at = next + 2;
    }
}

/// The post and the number of file parts it came with.
pub fn read_post(headers: &HeaderMap, body: &[u8]) -> Result<(EvidencePost, usize), String> {
    let ct = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if let Some(b) = boundary(ct) {
        let ps = parts(body, &b, 1 + FILE_PARTS).map_err(str::to_string)?;
        let meta = ps
            .iter()
            .find(|p| p.name == "meta" && p.filename.is_none())
            .ok_or("The post has no `meta` part.")?;
        let post: EvidencePost = serde_json::from_slice(&meta.body)
            .map_err(|e| format!("The `meta` part doesn't match the schema: {e}"))?;
        let files = ps.iter().filter(|p| p.name != "meta").count();
        return Ok((post, files));
    }
    let post: EvidencePost = serde_json::from_slice(body)
        .map_err(|e| format!("The post doesn't match the schema: {e}"))?;
    Ok((post, 0))
}

fn invalid(msg: &str) -> Response {
    fail(StatusCode::BAD_REQUEST, ErrorCode::Invalid, msg)
}

fn moved() -> Response {
    fail(
        StatusCode::CONFLICT,
        ErrorCode::EpochMoved,
        "This run moved on.",
    )
}

/// Typed evidence for a round: checked, scanned, bound to the lease, kept
/// as a note for people (never a pass).
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/evidence", tag = "Runner",
    request_body(content = EvidencePost, description = "multipart/form-data: a `meta` part with this JSON, and up to 4 file parts (refused for now); or this JSON alone"),
    params(("run_id" = String, Path)),
    responses((status = 200, body = EvidenceAnswer), (status = 400, body = ErrorBody),
        (status = 403, body = ErrorBody), (status = 409, body = ErrorBody, description = "epoch_moved"),
        (status = 429, body = ErrorBody, description = "rate_limited")))]
pub async fn evidence(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    body: Bytes,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let (post, files) = match read_post(&headers, &body) {
        Ok(p) => p,
        Err(why) => return invalid(&why),
    };
    let team_id = c.device.team_id.clone();
    let team = match super::team(&state, &team_id).await {
        Ok(t) => t,
        Err(e) => return unavailable("Team policy not read for evidence", e),
    };
    if !team.on() || team.paused() {
        return fail(
            StatusCode::FORBIDDEN,
            ErrorCode::Paused,
            "Runs on people's machines are paused for your team; the evidence wasn't taken.",
        );
    }
    let actor = format!("runner:{}", c.device.device_id);
    match keep(
        &state,
        &team_id,
        &c.holder(),
        &actor,
        &run_id,
        &post,
        files,
        team.policy.local_runs.evidence_max_mb,
    )
    .await
    {
        Ok(a) => ok(a),
        Err(r) => r,
    }
}

/// The round the holder holds at `epoch`, or `epoch_moved`.
async fn held(
    state: &crate::AppState,
    team: &str,
    holder: &str,
    run_id: &str,
    round: u32,
    epoch: u64,
) -> Result<common::local_runs::store::RunRecord, Response> {
    match tables(state).run_local(team, run_id).await {
        Ok(Some(r)) if r.lease.is(holder, epoch) && r.round == round => Ok(r),
        Ok(_) => Err(moved()),
        Err(e) => Err(unavailable("Run not read", e)),
    }
}

/// Keeps one evidence post for a round: the one function every producer
/// of evidence calls (the runner's route, and any other that holds the
/// round's lease as `holder`). Bound to the lease, the brief's `base_sha`
/// and the round's posted `diff` hash; each item checked and scanned
/// (`runner_api::evidence::check_item` through `common::local_runs::
/// evidence::admit`); rate limited and capped at `evidence_max_mb`. Never a
/// pass: it writes the round's evidence record and the run's digest only.
#[allow(clippy::too_many_arguments)]
pub async fn keep(
    state: &crate::AppState,
    team_id: &str,
    holder: &str,
    actor: &str,
    run_id: &str,
    post: &EvidencePost,
    files: usize,
    evidence_max_mb: u32,
) -> Result<EvidenceAnswer, Response> {
    if post.items.len() > MAX_ITEMS {
        return Err(invalid("A post has at most 40 items."));
    }
    let mut rec = held(state, team_id, holder, run_id, post.round, post.epoch).await?;
    let t = tables(state);
    let brief: Option<Brief> = t
        .blob(&Tables::blob_key(team_id, run_id, post.round, "brief"))
        .await
        .unwrap_or(None);
    let Some(brief) = brief else {
        return Err(unavailable("Run brief not read for evidence", "missing"));
    };
    if post.base_sha != brief.base_sha {
        return Err(invalid(
            "The evidence names a different commit than the round was given.",
        ));
    }
    if post.diff_hash != rec.diff_hash {
        return Err(invalid(
            "The evidence names a different change than the run reported while working.",
        ));
    }
    let max_bytes = u64::from(evidence_max_mb.min(20)) * 1024 * 1024;
    let key = Tables::blob_key(team_id, run_id, post.round, ev::BLOB);
    let at = now();
    let mut answer = EvidenceAnswer::default();
    // An optimistic write: the run record's `local_ev_n` must still be
    // the number the record read had, under the lease's fence.
    for attempt in 0..3 {
        let record: Record = match t.blob(&key).await {
            Ok(Some(r)) => r,
            Ok(None) => Record {
                round: post.round,
                ..Default::default()
            },
            Err(e) => return Err(unavailable("Evidence record not read", e)),
        };
        if !ev::rate_ok(&record, at) {
            return Err(fail(
                StatusCode::TOO_MANY_REQUESTS,
                ErrorCode::RateLimited,
                "At most 10 evidence posts a minute for a run.",
            ));
        }
        let (kept, mut refused) = ev::admit(&record, post, max_bytes, &rfc(at));
        if files > 0 {
            refused.push(Refusal {
                id: String::new(),
                code: "files_not_taken".into(),
                field: "file".into(),
                message: FILES_NOT_TAKEN.into(),
            });
        }
        let ids: Vec<String> = kept.iter().map(|k| k.item.id.clone()).collect();
        let prev = record.n;
        let next = ev::add(record, kept, at);
        let digest = ev::digest(post.round, &next.items);
        let digests = ev::with_digest(rec.evidence.clone(), digest.clone());
        let mut sets: Vec<(&str, AttributeValue)> = vec![
            ("local_ev_n", n(next.n)),
            (
                "local_evidence",
                s(&serde_json::to_string(&digests).unwrap_or_default()),
            ),
        ];
        // A failure that didn't reproduce here is rerun on the server,
        // never fixed (and never written to the flaky ledger by this).
        let rerun = brief
            .fix
            .as_ref()
            .and_then(|f| ev::rerun_reason(&digest, f.repro.as_ref()));
        if let Some(why) = &rerun {
            sets.push(("local_repro_rerun", s(why)));
        }
        let cond = if prev == 0 {
            "(attribute_not_exists(local_ev_n) OR local_ev_n = :evp)"
        } else {
            "local_ev_n = :evp"
        };
        match t
            .fenced(
                team_id,
                run_id,
                holder,
                post.epoch,
                &sets,
                Some((cond, vec![(":evp", n(prev))])),
            )
            .await
        {
            Ok(Write::Done) => {}
            Ok(Write::Refused) => {
                // The lease moved, or another post won the race: read again.
                match held(state, team_id, holder, run_id, post.round, post.epoch).await {
                    Ok(fresh) if attempt < 2 => {
                        rec = fresh;
                        continue;
                    }
                    Ok(_) => return Err(unavailable("Evidence not written", "busy")),
                    Err(_) => return Err(moved()),
                }
            }
            Err(e) => return Err(unavailable("Evidence state not written", e)),
        }
        if let Err(e) = t.put_blob(&key, &next).await {
            return Err(unavailable("Evidence not kept", e));
        }
        answer = EvidenceAnswer {
            accepted: ids,
            refused,
        };
        break;
    }
    if !answer.refused.is_empty() {
        let detail = answer
            .refused
            .iter()
            .map(|r| format!("{}:{}", r.code, r.field))
            .collect::<Vec<_>>()
            .join(", ");
        t.audit(team_id, actor, action::EVIDENCE_REFUSED, run_id, &detail)
            .await;
    }
    Ok(answer)
}

/// The evidence of a run's rounds for the run page, newest round first
/// (the last five that sent any).
pub async fn rounds_of(
    t: &Tables,
    team: &str,
    run_id: &str,
    digests: &[ev::Digest],
) -> Vec<runner_api::evidence::EvidenceRound> {
    let mut out = Vec::new();
    for d in digests.iter().rev().filter(|d| d.items > 0).take(5) {
        let key = Tables::blob_key(team, run_id, d.round, ev::BLOB);
        if let Ok(Some(r)) = t.blob::<Record>(&key).await {
            out.push(runner_api::evidence::EvidenceRound {
                round: d.round,
                commit: String::new(),
                items: r.items,
            });
        }
    }
    out
}

/// The viewer can read the run's repository on GitHub now (evidence and
/// the repro brief are shown only then). A run with nothing to show asks
/// GitHub nothing.
pub async fn sees_repo(
    state: &crate::AppState,
    claims: &crate::models::Claims,
    item: &std::collections::HashMap<String, AttributeValue>,
    repo: &str,
) -> bool {
    let has_any = item.contains_key("local_evidence")
        || item
            .get("local_round_kind")
            .and_then(|v| v.as_s().ok())
            .is_some_and(|k| k == "ci_fix");
    if !has_any || repo.is_empty() {
        return false;
    }
    let installation = item
        .get("installation_id")
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    let login = claims.github_login.clone().unwrap_or_default();
    matches!(
        super::github_permission(state, installation, repo, &login).await,
        Ok(p) if super::can_read(&p)
    )
}

/// The current round's repro brief, for the run page (CI fix rounds).
pub async fn repro_of(
    t: &Tables,
    team: &str,
    run_id: &str,
    round: u32,
) -> Option<runner_api::repro::ReproBrief> {
    if round == 0 {
        return None;
    }
    let brief: Brief = t
        .blob(&Tables::blob_key(team, run_id, round, "brief"))
        .await
        .ok()
        .flatten()?;
    brief.fix.and_then(|f| f.repro)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multipart_parts_are_read() {
        let b = "XyZ";
        let body = format!(
            "--{b}\r\nContent-Disposition: form-data; name=\"meta\"\r\nContent-Type: application/json\r\n\r\n{{\"round\":2,\"epoch\":41,\"base_sha\":\"9c1e\",\"items\":[]}}\r\n--{b}\r\nContent-Disposition: form-data; name=\"shot\"; filename=\"a.png\"\r\n\r\nPNG\r\n--{b}--\r\n"
        );
        let ps = parts(body.as_bytes(), b, 5).unwrap();
        assert_eq!(ps.len(), 2);
        assert_eq!(ps[0].name, "meta");
        assert_eq!(ps[1].filename.as_deref(), Some("a.png"));
        assert_eq!(ps[1].body, b"PNG");
        let mut h = HeaderMap::new();
        h.insert(
            axum::http::header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={b}")
                .parse()
                .unwrap(),
        );
        let (post, files) = read_post(&h, body.as_bytes()).unwrap();
        assert_eq!((post.round, post.epoch, files), (2, 41, 1));
        assert!(parts(body.as_bytes(), b, 1).is_err());
        assert_eq!(boundary("application/json"), None);
    }
}
