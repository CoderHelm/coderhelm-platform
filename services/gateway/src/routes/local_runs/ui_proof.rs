//! `POST /api/runner/runs/{run_id}/ui-proof`: a native app's UI proof, run
//! by the runner on the person's Mac (`runner_api::native`).
//!
//! Multipart: a `meta` part ([`ProofPost`]) and the media as file parts
//! named by their paths in the results (`s0/head/a0.png`). Bound to the
//! round as evidence is: the lease's `round` and `epoch`, the brief's
//! `base_sha` and the round's last posted `diff` hash. Every frame and
//! video was redacted on the Mac before it was sent; here each file's path
//! must be one the results name, of a known kind and size, and the PNG,
//! MP4, WebM or GIF it says it is. The media is kept in the install's own
//! bucket, and the last part writes the proof on the run
//! (`ui_proof_mac`); the worker presents it on the pull request
//! (`passes::ui_proof`) as it does a cloud proof.

use aws_sdk_dynamodb::types::AttributeValue;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use common::local_runs::store::{Tables, Write};
use runner_api::native::{self, ProofPost};
use runner_api::run::Brief;
use runner_api::{ErrorBody, ErrorCode};

use super::evidence::{boundary, parts};
use super::runner::caller;
use super::{fail, now, ok, rfc, tables, unavailable, Shared};

/// The run attribute holding the Mac's proof (`native::KeptProof` as JSON).
pub const FIELD: &str = "ui_proof_mac";
/// File parts one post may carry.
pub const FILE_PARTS: usize = 40;

/// The bucket key of one media file.
pub fn media_key(team: &str, run: &str, diff: &str, path: &str) -> String {
    let team = team.trim_start_matches("TEAM#");
    let diff: String = diff
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(64)
        .collect();
    format!("local-runs/{team}/{run}/ui-proof/{diff}/{path}")
}

/// Whether `bytes` is the kind its path says.
pub fn kind_ok(path: &str, bytes: &[u8]) -> bool {
    if path.ends_with(".png") {
        bytes.starts_with(b"\x89PNG\r\n\x1a\n")
    } else if path.ends_with(".gif") {
        bytes.starts_with(b"GIF8")
    } else if path.ends_with(".webm") {
        bytes.starts_with(&[0x1a, 0x45, 0xdf, 0xa3])
    } else if path.ends_with(".mp4") {
        bytes.get(4..8) == Some(b"ftyp")
    } else if path.ends_with(".zip") {
        bytes.starts_with(b"PK\x03\x04")
    } else {
        false
    }
}

/// A post's media: `(path, bytes)` each.
pub type Files = Vec<(String, Vec<u8>)>;

/// The post's meta and files, checked: each file's path is one the
/// results name and passes [`native::media_path_ok`], within the size
/// limits, and the kind it says.
pub fn read_post(content_type: &str, body: &[u8]) -> Result<(ProofPost, Files), String> {
    let b = boundary(content_type)
        .ok_or("A UI proof post is multipart/form-data with a `meta` part.")?;
    let ps = parts(body, &b, 1 + FILE_PARTS).map_err(str::to_string)?;
    let meta = ps
        .iter()
        .find(|p| p.name == "meta" && p.filename.is_none())
        .ok_or("The post has no `meta` part.")?;
    let post: ProofPost = serde_json::from_slice(&meta.body)
        .map_err(|e| format!("The `meta` part doesn't match the schema: {e}"))?;
    if post.part == 0 || post.part > post.parts || post.parts > 64 {
        return Err("The post's part isn't one of its parts.".into());
    }
    let named = native::media_paths(&post.results);
    let mut files = Vec::new();
    for p in ps.iter().filter(|p| p.name != "meta") {
        let path = p.filename.clone().unwrap_or_default();
        if !native::media_path_ok(&path) || !named.contains(&path) {
            return Err(format!("`{path}` isn't a frame or video the results name."));
        }
        if p.body.len() > native::MEDIA_FILE_MAX {
            return Err(format!("`{path}` is larger than the limit."));
        }
        if !kind_ok(&path, &p.body) {
            return Err(format!("`{path}` isn't the kind of file its name says."));
        }
        files.push((path, p.body.clone()));
    }
    Ok((post, files))
}

fn invalid(msg: &str) -> Response {
    fail(StatusCode::BAD_REQUEST, ErrorCode::Invalid, msg)
}

/// One post of a native UI proof, bound to the round.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/ui-proof", tag = "Runner",
    request_body(content = ProofPost, description = "multipart/form-data: a `meta` part with this JSON, and the redacted media as file parts named by their paths"),
    params(("run_id" = String, Path)),
    responses((status = 200, body = Object), (status = 400, body = ErrorBody),
        (status = 403, body = ErrorBody), (status = 409, body = ErrorBody, description = "epoch_moved")))]
pub async fn ui_proof(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    body: Bytes,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let ct = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let (post, files) = match read_post(ct, &body) {
        Ok(p) => p,
        Err(why) => return invalid(&why),
    };
    let team_id = c.device.team_id.clone();
    let t = tables(&state);
    let rec = match t.run_local(&team_id, &run_id).await {
        Ok(Some(r)) if r.lease.is(&c.holder(), post.epoch) && r.round == post.round => r,
        Ok(_) => {
            return fail(
                StatusCode::CONFLICT,
                ErrorCode::EpochMoved,
                "This run moved on.",
            )
        }
        Err(e) => return unavailable("Run not read", e),
    };
    let brief: Option<Brief> = t
        .blob(&Tables::blob_key(&team_id, &run_id, post.round, "brief"))
        .await
        .unwrap_or(None);
    match brief {
        Some(b) if b.base_sha == post.base_sha => {}
        Some(_) => return invalid("The proof names a different commit than the round was given."),
        None => return unavailable("Run brief not read for the UI proof", "missing"),
    }
    if post.diff_hash != rec.diff_hash {
        return invalid("The proof names a different change than the run reported while working.");
    }
    let mut keys = Vec::new();
    for (path, bytes) in files {
        let key = media_key(&team_id, &run_id, &post.diff_hash, &path);
        let kind = if path.ends_with(".zip") {
            "application/zip"
        } else if path.ends_with(".png") {
            "image/png"
        } else if path.ends_with(".gif") {
            "image/gif"
        } else if path.ends_with(".webm") {
            "video/webm"
        } else {
            "video/mp4"
        };
        if let Err(e) =
            t.s3.put_object()
                .bucket(&t.bucket)
                .key(&key)
                .content_type(kind)
                .server_side_encryption(aws_sdk_s3::types::ServerSideEncryption::Aes256)
                .body(bytes.into())
                .send()
                .await
        {
            return unavailable(
                "UI proof media not kept",
                aws_sdk_s3::error::DisplayErrorContext(&e),
            );
        }
        keys.push((path, key));
    }
    // Each part's keys, kept until the last part writes the proof.
    let parts_key = Tables::blob_key(&team_id, &run_id, post.round, "ui-proof-parts");
    let mut so_far: Vec<(String, String)> = if post.part == 1 {
        Vec::new()
    } else {
        t.blob(&parts_key).await.unwrap_or(None).unwrap_or_default()
    };
    so_far.extend(keys);
    if post.part < post.parts {
        if let Err(e) = t.put_blob(&parts_key, &so_far).await {
            return unavailable("UI proof parts not kept", e);
        }
        return ok(serde_json::json!({"part": post.part, "parts": post.parts}));
    }
    t.delete_blob(&parts_key).await;
    let kept = native::KeptProof {
        diff_hash: post.diff_hash.clone(),
        round: post.round,
        platform: Some(post.platform),
        app: post.app.clone(),
        results: post.results.clone(),
        media: so_far,
        at: rfc(now()),
    };
    let json = serde_json::to_string(&kept).unwrap_or_default();
    match t
        .fenced(
            &team_id,
            &run_id,
            &c.holder(),
            post.epoch,
            &[(FIELD, AttributeValue::S(json))],
            None,
        )
        .await
    {
        Ok(Write::Done) => {
            ok(serde_json::json!({"part": post.part, "parts": post.parts, "kept": true}))
        }
        Ok(Write::Refused) => fail(
            StatusCode::CONFLICT,
            ErrorCode::EpochMoved,
            "This run moved on.",
        ),
        Err(e) => unavailable("UI proof not written", e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(meta: &serde_json::Value, files: &[(&str, &[u8])]) -> (String, Vec<u8>) {
        let b = "coderhelm-test";
        let mut out =
            format!("--{b}\r\nContent-Disposition: form-data; name=\"meta\"\r\n\r\n{meta}")
                .into_bytes();
        for (p, bytes) in files {
            out.extend_from_slice(format!("\r\n--{b}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{p}\"\r\n\r\n").as_bytes());
            out.extend_from_slice(bytes);
        }
        out.extend_from_slice(format!("\r\n--{b}--\r\n").as_bytes());
        (format!("multipart/form-data; boundary={b}"), out)
    }

    fn meta() -> serde_json::Value {
        serde_json::json!({
            "round": 1, "epoch": 3, "base_sha": "b", "diff_hash": "d", "platform": "ios",
            "app": {"stack": "expo", "dir": "", "platforms": ["ios"]},
            "results": {"scenarios": [{"sides": {"head": {"assertions": [{"phone": "s0/head/a0.png"}], "video": "s0/head/video.mp4"}}}]},
            "part": 1, "parts": 1
        })
    }

    const PNG: &[u8] = b"\x89PNG\r\n\x1a\nrest";

    #[test]
    fn only_the_frames_the_results_name_are_taken() {
        let (ct, b) = body(&meta(), &[("s0/head/a0.png", PNG)]);
        let (post, files) = read_post(&ct, &b).unwrap();
        assert_eq!(post.platform, native::Platform::Ios);
        assert_eq!(files.len(), 1);
        let (ct, b) = body(&meta(), &[("s0/head/a1.png", PNG)]);
        assert!(read_post(&ct, &b).unwrap_err().contains("isn't a frame"));
        let (ct, b) = body(&meta(), &[("../../x.png", PNG)]);
        assert!(read_post(&ct, &b).is_err());
        let (ct, b) = body(&meta(), &[("s0/head/a0.png", b"<html>")]);
        assert!(read_post(&ct, &b).unwrap_err().contains("kind"));
        let (ct, b) = body(&meta(), &[("s0/head/video.mp4", b"\0\0\0\x18ftypmp42")]);
        assert!(read_post(&ct, &b).is_ok());
        let mut m = meta();
        m["part"] = serde_json::json!(2);
        let (ct, b) = body(&m, &[]);
        assert!(read_post(&ct, &b).is_err());
    }

    #[test]
    fn media_keys_stay_under_the_run() {
        assert_eq!(
            media_key("TEAM#t1", "run_1", "ab/../cd", "s0/head/a0.png"),
            "local-runs/t1/run_1/ui-proof/abcd/s0/head/a0.png"
        );
    }

    /// The run page's view of a native proof's state, for its pictures:
    /// `NATIVE_SHOTS_OUT` holds `<name>.state.json`; `<name>.view.json` is
    /// written beside it.
    #[test]
    #[ignore]
    fn the_run_pages_view_of_a_native_proof() {
        let Ok(out) = std::env::var("NATIVE_SHOTS_OUT") else {
            return;
        };
        for name in ["desktop", "ios"] {
            let st = common::ui_proof::State::from_json(
                &std::fs::read_to_string(format!("{out}/{name}.state.json")).unwrap(),
            )
            .unwrap();
            let v = crate::routes::run_ui_proof::view(&st);
            std::fs::write(
                format!("{out}/{name}.view.json"),
                serde_json::to_string_pretty(&v).unwrap(),
            )
            .unwrap();
        }
    }
}
