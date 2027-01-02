//! Where a UI proof's frames, videos and traces are kept: the install's own
//! data bucket, under [`ROOT`], which a lifecycle rule empties after
//! [`super::KEEP_DAYS`] days. They are opened only through the run
//! (`GET /api/runs/{run_id}/ui-proof/media`, the same check as the run page),
//! each with an address signed for a short time.

/// The folder of every team's proofs. Its own top folder, since a lifecycle
/// rule goes by the start of the key.
pub const ROOT: &str = "ui-proof/";
/// How long a signed address opens, in seconds: long enough to watch the
/// video and go back to it.
pub const SIGNED_SECS: u64 = 3600;

fn safe(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') {
                c
            } else {
                '-'
            }
        })
        .collect()
}

/// What the names of one proof's media start with, from how many proofs the
/// pull request has had: another proof, or another look, of the same commit
/// never writes over what an earlier one kept.
pub fn take(made: u32) -> String {
    format!("m{made}-")
}

/// A medium's name as the driver gives it: `m2-s0/head/video.mp4` for a
/// scenario, `m2-look/head/video.mp4` for a look at the page; one kept from
/// before has no `m2-`. Anything else (an address an older proof kept, a path
/// that climbs) isn't one.
pub fn name_ok(name: &str) -> bool {
    let number = |n: &str| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit());
    let mut p = name.split('/');
    let (Some(s), Some(side), Some(file), None) = (p.next(), p.next(), p.next(), p.next()) else {
        return false;
    };
    let what = match s.strip_prefix('m').map(|t| t.split_once('-')) {
        Some(Some((n, what))) if number(n) => what,
        Some(_) => return false,
        None => s,
    };
    (what == "look" || what.strip_prefix('s').is_some_and(number))
        && matches!(side, "head" | "base")
        && content_type(file).is_some()
        && file
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
        && !file.contains("..")
}

/// What a medium is served as, by its ending; `None` for anything the
/// driver doesn't make.
pub fn content_type(file: &str) -> Option<&'static str> {
    match file.rsplit_once('.')?.1 {
        "png" => Some("image/png"),
        "mp4" => Some("video/mp4"),
        "zip" => Some("application/zip"),
        _ => None,
    }
}

/// The key of one medium of a head's proof; `None` for a name that isn't
/// one.
pub fn key(team_id: &str, run_id: &str, head: &str, name: &str) -> Option<String> {
    name_ok(name).then(|| {
        format!(
            "{ROOT}{}/{}/{}/{name}",
            safe(team_id),
            safe(run_id),
            safe(head.get(..12).unwrap_or(head))
        )
    })
}

/// The day the media made now are deleted.
pub fn kept_until(now: chrono::DateTime<chrono::Utc>) -> String {
    (now + chrono::Duration::days(super::KEEP_DAYS))
        .format("%Y-%m-%d")
        .to_string()
}

/// The media are still there on the day `now`; a proof that kept none has
/// nothing to lose.
pub fn kept(until: &str) -> bool {
    until.is_empty() || until > chrono::Utc::now().format("%Y-%m-%d").to_string().as_str()
}
