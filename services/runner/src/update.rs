//! Self-update, verified as the self-host installer verifies a release
//! (installer/lib/release.mjs, sigstore.mjs, source-tag.mjs;
//! docs/self-host/updates-security.md), from this repository's GitHub
//! releases only, never from the team's CoderHelm server:
//!
//! 1. The newest `runner-vX.Y.Z` release on GitHub, above the install's
//!    version and never below the newest version this machine ever ran
//!    (never downgrade; an install left behind that version gets it again,
//!    checked as any update).
//! 2. The tag: fetched with git (no user config) into a private bare repo;
//!    an annotated tag named exactly so, on a commit on main, signed with
//!    one of the maintainer SSH keys pinned in this binary
//!    (selfhost/maintainers.json), checked with `git verify-tag` and
//!    ssh-keygen. Its commit is what the signature must name.
//! 3. The signature bundle's certificate: issued by GitHub Actions to
//!    exactly `.github/workflows/runner-release.yml@refs/tags/<tag>` of this
//!    repository, from that commit, with a Rekor entry (checked here).
//! 4. `cosign verify-blob` over SHA256SUMS with the exact identity, issuer,
//!    repository, ref and commit. No cosign: no update.
//! 5. The archive's sha256 must be SHA256SUMS' line for it.
//!
//! Applied only between runs, always into the install's runner
//! (`~/.coderhelm/bin/coderhelm`, the one the service runs), whichever copy
//! ran the update; the previous binary is kept for one rollback.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use base64::Engine;
use sha2::{Digest, Sha256};

use crate::{home, log};

pub const REPO: &str = "CoderHelm/coderhelm-platform";
pub const TAG_PREFIX: &str = "runner-v";
pub const SIGNER_WORKFLOW: &str = ".github/workflows/runner-release.yml";
pub const ISSUER: &str = "https://token.actions.githubusercontent.com";
pub const SUMS: &str = "SHA256SUMS";
pub const BUNDLE: &str = "SHA256SUMS.sigstore.json";
const MAINTAINERS: &str = include_str!("../../../selfhost/maintainers.json");

/// `runner-vX.Y.Z` (an optional `-pre` suffix is never taken by auto-update).
pub fn tag_version(tag: &str) -> Option<String> {
    let v = tag.strip_prefix(TAG_PREFIX)?;
    let ok = v.split('.').count() == 3
        && v.split('.')
            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
    ok.then(|| v.to_string())
}

pub fn signer_identity(tag: &str) -> String {
    format!("https://github.com/{REPO}/{SIGNER_WORKFLOW}@refs/tags/{tag}")
}

/// The asset for this machine.
pub fn asset_name() -> String {
    let os = if cfg!(target_os = "macos") {
        "macos"
    } else {
        "linux"
    };
    let arch = if cfg!(target_arch = "aarch64") {
        if cfg!(target_os = "macos") {
            "arm64"
        } else {
            "aarch64"
        }
    } else {
        "x86_64"
    };
    format!("coderhelm-{os}-{arch}.tar.gz")
}

/// cosign's arguments, as the installer's `cosignArgs`.
pub fn cosign_args(tag: &str, bundle: &Path, file: &Path, commit: &str) -> Vec<String> {
    vec![
        "verify-blob".into(),
        "--bundle".into(),
        bundle.to_string_lossy().into(),
        "--certificate-identity".into(),
        signer_identity(tag),
        "--certificate-oidc-issuer".into(),
        ISSUER.into(),
        "--certificate-github-workflow-repository".into(),
        REPO.into(),
        "--certificate-github-workflow-ref".into(),
        format!("refs/tags/{tag}"),
        "--certificate-github-workflow-sha".into(),
        commit.into(),
        file.to_string_lossy().into(),
    ]
}

// ---- DER reading for the bundle pre-check (as sigstore.mjs) ----

fn der_len(b: &[u8], i: usize) -> Option<(usize, usize)> {
    let first = *b.get(i)?;
    if first < 0x80 {
        return Some((first as usize, i + 1));
    }
    let n = (first & 0x7f) as usize;
    if n == 0 || n > 4 || i + 1 + n > b.len() {
        return None;
    }
    let mut len = 0usize;
    for k in 0..n {
        len = len * 256 + b[i + 1 + k] as usize;
    }
    Some((len, i + 1 + n))
}

fn encode_oid(oid: &str) -> Vec<u8> {
    let parts: Vec<u64> = oid.split('.').filter_map(|p| p.parse().ok()).collect();
    let mut out = vec![(40 * parts[0] + parts[1]) as u8];
    for &n in &parts[2..] {
        let mut bytes = vec![(n & 0x7f) as u8];
        let mut v = n >> 7;
        while v > 0 {
            bytes.insert(0, ((v & 0x7f) as u8) | 0x80);
            v >>= 7;
        }
        out.extend(bytes);
    }
    out
}

fn find(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

/// The OCTET STRING value of an extension.
fn extension_octets<'a>(der: &'a [u8], oid: &str) -> Option<&'a [u8]> {
    let enc = encode_oid(oid);
    let mut needle = vec![0x06, enc.len() as u8];
    needle.extend(&enc);
    let at = find(der, &needle)?;
    let mut i = at + needle.len();
    if der.get(i) == Some(&0x01) {
        let (len, next) = der_len(der, i + 1)?;
        i = next + len;
    }
    if der.get(i) != Some(&0x04) {
        return None;
    }
    let (len, start) = der_len(der, i + 1)?;
    der.get(start..start + len)
}

/// A Fulcio extension's text (a DER UTF8String inside, or raw text for the
/// first issuer extension).
pub fn extension_text(der: &[u8], oid: &str) -> Option<String> {
    let inner = extension_octets(der, oid)?;
    if inner.first() == Some(&0x0c) {
        let (l, s) = der_len(inner, 1)?;
        return inner
            .get(s..s + l)
            .map(|b| String::from_utf8_lossy(b).to_string());
    }
    Some(String::from_utf8_lossy(inner).to_string())
}

/// The URI subjectAltNames of a certificate.
pub fn san_uris(der: &[u8]) -> Vec<String> {
    let Some(seq) = extension_octets(der, "2.5.29.17") else {
        return Vec::new();
    };
    let mut out = Vec::new();
    if seq.first() != Some(&0x30) {
        return out;
    }
    let Some((len, mut i)) = der_len(seq, 1) else {
        return out;
    };
    let end = (i + len).min(seq.len());
    while i < end {
        let tag = seq[i];
        let Some((l, s)) = der_len(seq, i + 1) else {
            break;
        };
        if tag == 0x86 {
            if let Some(b) = seq.get(s..s + l) {
                out.push(String::from_utf8_lossy(b).to_string());
            }
        }
        i = s + l;
    }
    out
}

fn pem_to_der(pem: &str) -> Option<Vec<u8>> {
    let b64: String = pem
        .lines()
        .filter(|l| !l.starts_with("-----"))
        .collect::<Vec<_>>()
        .join("");
    base64::engine::general_purpose::STANDARD
        .decode(b64.trim())
        .ok()
}

/// The signing certificate (DER) and whether a Rekor entry is present.
pub fn read_bundle(text: &str) -> Result<(Vec<u8>, bool), String> {
    let b: serde_json::Value =
        serde_json::from_str(text).map_err(|_| "the signature bundle is not valid JSON")?;
    let std = base64::engine::general_purpose::STANDARD;
    let mut der = None;
    if let Some(c) = b["cert"].as_str() {
        let raw = std.decode(c).map_err(|_| "bad certificate")?;
        let s = String::from_utf8_lossy(&raw).to_string();
        der = if s.contains("BEGIN CERTIFICATE") {
            pem_to_der(&s)
        } else {
            Some(raw)
        };
    }
    let vm = &b["verificationMaterial"];
    if der.is_none() {
        let raw = vm["certificate"]["rawBytes"]
            .as_str()
            .or(vm["x509CertificateChain"]["certificates"][0]["rawBytes"].as_str());
        if let Some(r) = raw {
            der = std.decode(r).ok();
        }
    }
    let der = der.ok_or("the signature bundle has no signing certificate")?;
    let tlog = !b["rekorBundle"]["SignedEntryTimestamp"].is_null()
        || !b["rekorBundle"]["Payload"]["logIndex"].is_null()
        || vm["tlogEntries"].as_array().is_some_and(|a| {
            a.iter().any(|e| {
                !e["logIndex"].is_null()
                    && (!e["inclusionPromise"].is_null() || !e["inclusionProof"].is_null())
            })
        });
    Ok((der, tlog))
}

/// The installer's `checkBundleIdentity`, for this repository's runner
/// release workflow on `tag` at `commit`.
pub fn check_bundle_identity(text: &str, tag: &str, commit: &str) -> Result<(), String> {
    if commit.len() != 40 || !commit.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("no source commit to check the certificate against".into());
    }
    let (der, tlog) = read_bundle(text)?;
    let identity = signer_identity(tag);
    let repo_uri = format!("https://github.com/{REPO}");
    let r#ref = format!("refs/tags/{tag}");
    let mut problems = Vec::new();
    let ids = san_uris(&der);
    if ids.len() != 1 || ids[0] != identity {
        problems.push(format!(
            "it was signed by {}, not {identity}",
            ids.join(", ")
        ));
    }
    let issuer = extension_text(&der, "1.3.6.1.4.1.57264.1.8")
        .or_else(|| extension_text(&der, "1.3.6.1.4.1.57264.1.1"));
    if issuer.as_deref() != Some(ISSUER) {
        problems.push("its certificate was not issued for GitHub Actions".into());
    }
    if let Some(r) = extension_text(&der, "1.3.6.1.4.1.57264.1.12") {
        if r != repo_uri {
            problems.push(format!("it was built from {r}"));
        }
    }
    if let Some(r) = extension_text(&der, "1.3.6.1.4.1.57264.1.14") {
        if r != r#ref {
            problems.push(format!("it was built from {r}"));
        }
    }
    if let Some(s) = extension_text(&der, "1.3.6.1.4.1.57264.1.9") {
        if s != identity {
            problems.push(format!("its build signer is {s}"));
        }
    }
    if extension_text(&der, "1.3.6.1.4.1.57264.1.13").as_deref() != Some(commit) {
        problems.push(format!("it was not built from commit {commit}"));
    }
    for oid in ["1.3.6.1.4.1.57264.1.10", "1.3.6.1.4.1.57264.1.3"] {
        if let Some(d) = extension_text(&der, oid) {
            if d != commit {
                problems.push(format!("its workflow is from commit {d}"));
            }
        }
    }
    if !tlog {
        problems.push("it has no transparency log (Rekor) entry".into());
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join("; "))
    }
}

/// `"<hex>  <file>"` lines.
pub fn parse_sums(text: &str) -> Vec<(String, String)> {
    text.lines()
        .filter_map(|l| {
            let mut it = l.split_whitespace();
            let h = it.next()?;
            let f = it.next()?.trim_start_matches('*');
            (h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()))
                .then(|| (h.to_ascii_lowercase(), f.to_string()))
        })
        .collect()
}

/// The pinned maintainer keys as an ssh allowed-signers file.
pub fn allowed_signers() -> Result<String, String> {
    let v: serde_json::Value =
        serde_json::from_str(MAINTAINERS).map_err(|_| "maintainers.json is not valid JSON")?;
    let keys = v["keys"]
        .as_array()
        .ok_or("maintainers.json lists no keys")?;
    let mut out = String::new();
    for k in keys {
        let login = k["login"].as_str().unwrap_or("");
        let key = k["key"].as_str().unwrap_or("");
        if login.is_empty()
            || !login.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
            || key.split_whitespace().count() != 2
        {
            return Err("maintainers.json has a bad entry".into());
        }
        out.push_str(&format!("{login} namespaces=\"git\" {key}\n"));
    }
    if out.is_empty() {
        return Err("maintainers.json lists no keys".into());
    }
    Ok(out)
}

fn git_plain(dir: &Path) -> Command {
    let mut c = Command::new("git");
    c.arg("-C")
        .arg(dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("HOME", dir)
        .stdin(Stdio::null());
    c
}

fn ok_out(mut c: Command) -> Result<String, String> {
    let o = c.output().map_err(|e| e.to_string())?;
    if o.status.success() {
        Ok(String::from_utf8_lossy(&o.stdout).to_string())
    } else {
        Err(String::from_utf8_lossy(&o.stderr)
            .lines()
            .last()
            .unwrap_or("failed")
            .to_string())
    }
}

/// Checks the tag in git and returns its commit (installer's
/// `verifySourceTag`, maintainer path: a runner tag is always signed by
/// hand).
pub fn verify_tag(tag: &str, work: &Path) -> Result<String, String> {
    let dir = work.join("tag.git");
    home::remove(&dir);
    home::private_dir(&dir).map_err(|e| e.to_string())?;
    let mut init = git_plain(&dir);
    init.args(["init", "-q", "--bare"]);
    ok_out(init).map_err(|e| format!("git is needed to check the tag: {e}"))?;
    let mut f = git_plain(&dir);
    f.args([
        "fetch",
        "-q",
        "--no-tags",
        "--filter=tree:0",
        &format!("https://github.com/{REPO}.git"),
        &format!("+refs/tags/{tag}:refs/tags/{tag}"),
        "+refs/heads/main:refs/heads/main",
    ]);
    ok_out(f).map_err(|e| format!("could not fetch {tag}: {e}"))?;
    let t = |args: &[&str]| {
        let mut c = git_plain(&dir);
        c.args(args);
        ok_out(c)
    };
    if t(&["cat-file", "-t", &format!("refs/tags/{tag}")])?.trim() != "tag" {
        return Err(format!(
            "{tag} is a lightweight tag, not an annotated, signed one"
        ));
    }
    let body = t(&["cat-file", "tag", &format!("refs/tags/{tag}")])?;
    let head = body.split("\n\n").next().unwrap_or("");
    let field = |k: &str| {
        head.lines()
            .find_map(|l| l.strip_prefix(&format!("{k} ")).map(str::to_string))
    };
    if field("tag").as_deref() != Some(tag) {
        return Err(format!(
            "the tag object under {tag} is named for another version"
        ));
    }
    if field("type").as_deref() != Some("commit") {
        return Err(format!("{tag} doesn't point to a commit"));
    }
    let commit = t(&[
        "rev-parse",
        "--verify",
        &format!("refs/tags/{tag}^{{commit}}"),
    ])?
    .trim()
    .to_string();
    if commit.len() != 40 {
        return Err("could not read the tag's commit".into());
    }
    let mut m = git_plain(&dir);
    m.args(["merge-base", "--is-ancestor", &commit, "refs/heads/main"]);
    if !m.status().is_ok_and(|s| s.success()) {
        return Err(format!("{tag} ({commit}) is not on main"));
    }
    if !body.contains("\n-----BEGIN SSH SIGNATURE-----\n") {
        return Err(format!("{tag} has no maintainer SSH signature"));
    }
    let signers = work.join("allowed_signers");
    home::write_private(&signers, allowed_signers()?.as_bytes()).map_err(|e| e.to_string())?;
    let mut v = git_plain(&dir);
    v.args([
        "-c",
        "gpg.format=ssh",
        "-c",
        &format!("gpg.ssh.allowedSignersFile={}", signers.to_string_lossy()),
        "-c",
        "gpg.ssh.program=ssh-keygen",
        "verify-tag",
        "--raw",
        tag,
    ]);
    ok_out(v).map_err(|e| format!("{tag} is not signed by a CoderHelm maintainer key: {e}"))?;
    Ok(commit)
}

fn http() -> Result<reqwest::blocking::Client, String> {
    crate::api::http_client(&home::Config::load(), Duration::from_secs(300))
}

/// The newest runner release among one page of GitHub's releases list:
/// `runner-vX.Y.Z` tags only, drafts left out. GitHub's pre-release label
/// is not read: those before 0.1.36 carry it, later ones are full releases
/// (never GitHub's "latest", which stays the self-hosted product's), and
/// what makes a release trusted is the signed tag and the signature checked
/// after, never GitHub's labels. A `-rc` suffix is never a runner release
/// ([`tag_version`]).
pub fn newest_runner_tag(releases: &serde_json::Value) -> Option<String> {
    let mut best: Option<(String, (u64, u64, u64))> = None;
    for rel in releases.as_array().into_iter().flatten() {
        if rel["draft"] == true {
            continue;
        }
        let tag = rel["tag_name"].as_str().unwrap_or("");
        let Some(ver) = tag_version(tag) else {
            continue;
        };
        let Some(t) = runner_api::version_tuple(&ver) else {
            continue;
        };
        if best.as_ref().is_none_or(|(_, b)| t > *b) {
            best = Some((tag.to_string(), t));
        }
    }
    best.map(|(t, _)| t)
}

/// The newer of two runner tags.
fn newer_tag(a: Option<String>, b: Option<String>) -> Option<String> {
    match (a, b) {
        (Some(a), Some(b)) => {
            let va = tag_version(&a).and_then(|v| runner_api::version_tuple(&v));
            let vb = tag_version(&b).and_then(|v| runner_api::version_tuple(&v));
            Some(if vb > va { b } else { a })
        }
        (a, b) => a.or(b),
    }
}

/// How many pages of 100 releases are read: the repository publishes
/// several self-hosted releases a day, so the newest runner release can be
/// far down the list.
const RELEASE_PAGES: u32 = 5;

/// The newest runner release tag on GitHub.
pub fn latest_tag() -> Result<Option<String>, String> {
    let client = http()?;
    let mut best = None;
    for page in 1..=RELEASE_PAGES {
        let r = client
            .get(format!(
                "https://api.github.com/repos/{REPO}/releases?per_page=100&page={page}"
            ))
            .header("Accept", "application/vnd.github+json")
            .timeout(Duration::from_secs(30))
            .send()
            .map_err(|e| e.without_url().to_string())?;
        if !r.status().is_success() {
            return Err(format!("GitHub answered {}", r.status().as_u16()));
        }
        let v: serde_json::Value = r.json().map_err(|e| e.to_string())?;
        let n = v.as_array().map_or(0, Vec::len);
        best = newer_tag(best, newest_runner_tag(&v));
        // Newest first: a page with a runner release ends the search.
        if best.is_some() || n < 100 {
            break;
        }
    }
    Ok(best)
}

/// The runner an install keeps and its background service runs: the
/// installer's `~/.coderhelm/bin/coderhelm`.
pub fn install_bin() -> PathBuf {
    home::bin_dir().join("coderhelm")
}

/// The binary an update replaces: the install's own when there is one,
/// whichever copy ran `coderhelm update` (a second copy on PATH, a download
/// run by hand), so the service always gets the new version; otherwise (a
/// Homebrew install, a binary run where it lies) the running one.
pub fn target_bin() -> Result<PathBuf, String> {
    let ours = install_bin();
    if std::fs::metadata(&ours).is_ok_and(|m| m.is_file()) {
        return Ok(ours);
    }
    std::env::current_exe().map_err(|e| e.to_string())
}

/// The version in `coderhelm --version`'s answer: a release's, or an early
/// build's with what follows its number (`0.2.0-early.7`).
pub fn parse_version(out: &str) -> Option<String> {
    let v = out.trim().strip_prefix("coderhelm ")?.trim();
    let (number, early) = v.split_once('-').unwrap_or((v, ""));
    let plain = |b: u8| b.is_ascii_alphanumeric() || b == b'.' || b == b'-';
    let ok = tag_version(&format!("{TAG_PREFIX}{number}")).is_some() && early.bytes().all(plain);
    ok.then(|| v.to_string())
}

/// Whether `installed` is a build made before the release of its number.
fn is_early(installed: &str) -> bool {
    installed.contains('-')
}

fn same_file(a: &Path, b: &Path) -> bool {
    let canon = |p: &Path| std::fs::canonicalize(p).ok();
    canon(a).is_some() && canon(a) == canon(b)
}

/// The version the runner at `p` says it is.
fn said_version(p: &Path) -> Option<String> {
    Command::new(p)
        .arg("--version")
        .env("CODERHELM_NO_UNIT", "1")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()
        .and_then(|o| parse_version(&String::from_utf8_lossy(&o.stdout)))
}

/// The version of the runner at `p`, as it says itself (the file may have
/// changed under this running process); this process's own when it can't
/// say and is this binary. Empty when unknown.
pub fn version_of(p: &Path) -> String {
    match said_version(p) {
        Some(v) => v,
        None if std::env::current_exe().is_ok_and(|me| same_file(&me, p)) => {
            home::VERSION.to_string()
        }
        None => String::new(),
    }
}

/// The release to install over a runner at version `installed` (empty:
/// unknown): the newest on GitHub (`latest`), or, when the install is older
/// than the newest version this machine ever ran (`highest`), that version
/// again, fetched and checked as any update (a repair: an update made
/// through another copy recorded it, or the install was put back by hand).
/// Never older than `highest`. An early build is behind the release of its
/// own number, and ahead of the ones before. None: up to date.
pub fn pick(latest: Option<&str>, installed: &str, highest: &str) -> Option<String> {
    let highest_tag = tag_version(&format!("{TAG_PREFIX}{}", highest.trim_start_matches('v')))
        .map(|v| format!("{TAG_PREFIX}{v}"));
    let latest = latest
        .filter(|t| tag_version(t).is_some())
        .map(str::to_string);
    let best = newer_tag(latest, highest_tag)?;
    let v = tag_version(&best)?;
    let behind = runner_api::version_tuple(installed).is_none_or(|have| {
        runner_api::version_tuple(&v)
            .is_some_and(|want| want > have || (want == have && is_early(installed)))
    });
    behind.then_some(best)
}

/// Who asks for an update.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum By {
    /// The background service.
    Service,
    /// Somebody who typed `coderhelm update`.
    Person,
}

fn left_file() -> PathBuf {
    home::state_dir().join("rolled_back_from")
}

/// The version the last rollback left. None when there is none, or when the
/// file doesn't name a version: it never holds back an update then.
pub fn left_behind() -> Option<String> {
    let said = std::fs::read_to_string(left_file()).ok()?;
    tag_version(&format!("{TAG_PREFIX}{}", said.trim()))
}

/// What [`pick`] picks for `by`: the service never installs again the very
/// version a rollback left, until something newer is out. A person may.
fn due(latest: Option<&str>, installed: &str, highest: &str, by: By) -> Option<String> {
    let tag = pick(latest, installed, highest)?;
    let left = by == By::Service && left_behind().is_some_and(|v| tag_version(&tag) == Some(v));
    (!left).then_some(tag)
}

fn download(
    client: &reqwest::blocking::Client,
    tag: &str,
    name: &str,
    to: &Path,
) -> Result<(), String> {
    let url = format!("https://github.com/{REPO}/releases/download/{tag}/{name}");
    let r = client
        .get(url)
        .send()
        .map_err(|e| e.without_url().to_string())?;
    if !r.status().is_success() {
        return Err(format!(
            "could not download {name} ({})",
            r.status().as_u16()
        ));
    }
    let b = r.bytes().map_err(|e| e.to_string())?;
    home::write_private(to, &b).map_err(|e| e.to_string())
}

/// Downloads and verifies `tag`; returns the path of the new binary.
pub fn fetch_verified(tag: &str) -> Result<PathBuf, String> {
    if tag_version(tag).is_none() {
        return Err(format!("{tag} is not a runner release"));
    }
    let cosign = crate::keystore::which("cosign").ok_or("cosign is needed to check a runner update; install it (https://docs.sigstore.dev/cosign/system_config/installation/). Nothing was updated.")?;
    let work = home::state_dir().join("update").join(tag);
    home::remove(&work);
    home::private_dir(&work).map_err(|e| e.to_string())?;
    let commit = verify_tag(tag, &work)?;
    let client = http()?;
    let asset = asset_name();
    for n in [SUMS, BUNDLE, asset.as_str()] {
        download(&client, tag, n, &work.join(n))?;
    }
    let bundle = std::fs::read_to_string(work.join(BUNDLE)).map_err(|e| e.to_string())?;
    check_bundle_identity(&bundle, tag, &commit).map_err(|e| {
        format!("the release's signature is not CoderHelm's runner release workflow for {tag}: {e}")
    })?;
    let out = Command::new(cosign)
        .args(cosign_args(
            tag,
            &work.join(BUNDLE),
            &work.join(SUMS),
            &commit,
        ))
        .stdin(Stdio::null())
        .output()
        .map_err(|e| e.to_string())?;
    if !out.status.success() {
        return Err("the release's signature does not verify: not updating".into());
    }
    let sums = parse_sums(&std::fs::read_to_string(work.join(SUMS)).map_err(|e| e.to_string())?);
    let want = sums
        .iter()
        .find(|(_, f)| *f == asset)
        .map(|(h, _)| h.clone())
        .ok_or_else(|| format!("SHA256SUMS has no entry for {asset}"))?;
    let have = hex::encode(Sha256::digest(
        std::fs::read(work.join(&asset)).map_err(|e| e.to_string())?,
    ));
    if have != want {
        return Err(format!("{asset} doesn't match SHA256SUMS"));
    }
    let x = work.join("x");
    home::private_dir(&x).map_err(|e| e.to_string())?;
    let st = Command::new("tar")
        .arg("-xzf")
        .arg(work.join(&asset))
        .arg("-C")
        .arg(&x)
        .arg("coderhelm")
        .status()
        .map_err(|e| e.to_string())?;
    let bin = x.join("coderhelm");
    let meta = std::fs::symlink_metadata(&bin)
        .map_err(|_| "the archive has no coderhelm binary".to_string())?;
    if !st.success() || !meta.is_file() {
        return Err("the archive has no coderhelm binary".into());
    }
    if cfg!(target_os = "macos") {
        // The notification helper, when the release carries it.
        let _ = Command::new("tar")
            .arg("-xzf")
            .arg(work.join(&asset))
            .arg("-C")
            .arg(&x)
            .arg(crate::notify::HELPER_APP)
            .stderr(std::process::Stdio::null())
            .status();
    }
    log::event("update_verified", &[("tag", tag), ("commit", &commit)]);
    Ok(bin)
}

fn sha256_of(p: &Path) -> Option<String> {
    std::fs::read(p)
        .ok()
        .map(|b| hex::encode(Sha256::digest(b)))
}

/// Said when a second update, or a rollback, starts beside a running one.
pub const BUSY: &str = "CoderHelm is already checking for or installing an update on this machine, so nothing was changed. Try again in a few minutes.";

/// One update or rollback at a time: the service's own and a typed one use
/// the same folder and the same files.
fn turn() -> Result<crate::signin::Turn, String> {
    home::ensure().map_err(|e| e.to_string())?;
    crate::signin::take_at(&home::state_dir().join("update.lock"), Duration::ZERO)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| BUSY.to_string())
}

/// The file an update of `target` replaces. Homebrew runs its copy through
/// a link, which macOS gives as the running program: the link stays, and
/// what it leads to is replaced. Not for the install's own runner, which is
/// always a file of its own.
fn behind_link(target: &Path) -> PathBuf {
    if target == install_bin() {
        return target.to_path_buf();
    }
    std::fs::canonicalize(target).unwrap_or_else(|_| target.to_path_buf())
}

fn on_disk(p: &Path) -> std::io::Result<()> {
    std::fs::File::open(p)?.sync_all()
}

/// A whole copy of the program `from` at `to`, on disk before anything is
/// renamed to it. One left there by an update that was cut off goes first.
fn copy_whole(from: &Path, to: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    home::remove(to);
    std::fs::copy(from, to)?;
    std::fs::set_permissions(to, std::fs::Permissions::from_mode(0o755))?;
    on_disk(to)
}

/// `staged` becomes `to`, whatever was there, and the folder is written to
/// disk so that it stays so. A folder that can't be is only logged: `to` is
/// the new file by then.
fn swap_in(staged: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::rename(staged, to)?;
    if let Some((dir, Err(e))) = to.parent().map(|d| (d, on_disk(d))) {
        log::event(
            "update_folder_not_flushed",
            &[("folder", &dir.to_string_lossy()), ("why", &e.to_string())],
        );
    }
    Ok(())
}

/// Puts `new_bin` in place of `target` (the install's runner, see
/// [`target_bin`]); the one it replaces is kept as `bin/coderhelm.previous`.
/// Cut off at any moment, the program and the one kept before are each
/// whole: both are written beside their place first, and nothing kept is
/// replaced before the new one is ready to go in.
/// The newest version this machine ran is written only once `target` is the
/// new binary, byte for byte.
pub fn apply(new_bin: &Path, tag: &str, target: &Path) -> Result<(), String> {
    home::private_dir(&home::bin_dir()).map_err(|e| e.to_string())?;
    let file = behind_link(target);
    let staged = file.with_extension("new");
    let prev = home::bin_dir().join("coderhelm.previous");
    let kept = prev.with_extension("keep");
    let put = || -> std::io::Result<()> {
        copy_whole(new_bin, &staged)?;
        if file.is_file() {
            copy_whole(&file, &kept)?;
            swap_in(&kept, &prev)?;
        }
        swap_in(&staged, &file)
    };
    if let Err(e) = put() {
        home::remove(&staged);
        home::remove(&kept);
        return Err(format!(
            "couldn't put the new version in place at {}: {e}",
            target.display()
        ));
    }
    let want = sha256_of(new_bin);
    if want.is_none() || sha256_of(target) != want {
        return Err(format!(
            "{} isn't the new version after the update; nothing was recorded",
            target.display()
        ));
    }
    if let Some(app) = new_bin
        .parent()
        .map(|d| d.join(crate::notify::HELPER_APP))
        .filter(|a| a.join("Contents/MacOS/coderhelm-notifier").is_file())
    {
        let dest = home::root().join(crate::notify::HELPER_APP);
        let _ = std::fs::remove_dir_all(&dest);
        let _ = Command::new("/bin/cp")
            .arg("-R")
            .arg(&app)
            .arg(&dest)
            .status();
        crate::notify::register_helper(&dest);
        // The same bundle id and signing identity, so macOS keeps the
        // person's choice; read it again from the new helper all the same
        // (the next heartbeat says it).
        let p = crate::permission::check();
        log::event(
            "update_notify_permission",
            &[("is", p.map_or("unknown", |p| p.code()))],
        );
    }
    let mut cfg = home::Config::load();
    if let Some(v) = tag_version(tag) {
        cfg.highest_version = v;
    }
    cfg.save().map_err(|e| e.to_string())?;
    let _ = home::write_private(&home::state_dir().join("updated"), tag.as_bytes());
    home::remove(&left_file());
    home::remove(&home::state_dir().join("update"));
    log::event(
        "update_applied",
        &[("tag", tag), ("to", &target.to_string_lossy())],
    );
    // The update keeps `coderhelm` on PATH (the new binary also checks
    // when it starts).
    crate::onpath::heal("update");
    Ok(())
}

/// Restores the previous binary (once), into the install's runner.
pub fn rollback() -> Result<(), String> {
    let _turn = turn()?;
    let prev = home::bin_dir().join("coderhelm.previous");
    if !prev.is_file() {
        return Err("there is no previous version to go back to".into());
    }
    let file = behind_link(&target_bin()?);
    // The version it leaves, before anything changes. One too broken to say
    // it is the one installed last.
    let left = Some(version_of(&file))
        .filter(|v| !v.is_empty())
        .or_else(|| {
            let tag = std::fs::read_to_string(home::state_dir().join("updated")).ok()?;
            tag_version(tag.trim())
        })
        .unwrap_or_else(|| home::Config::load().highest_version);
    if let Err(e) = home::write_private(&left_file(), left.as_bytes()) {
        log::event("rollback_not_noted", &[("why", &e.to_string())]);
    }
    let staged = file.with_extension("new");
    if let Err(e) = copy_whole(&prev, &staged).and_then(|()| swap_in(&staged, &file)) {
        home::remove(&staged);
        return Err(e.to_string());
    }
    home::remove(&prev);
    home::remove(&home::state_dir().join("updated"));
    log::event("update_rolled_back", &[("from", &left)]);
    Ok(())
}

/// What comes next after a rollback, by the version now in place: 0.1.36 is
/// the first that heeds the note of the one it left. None when it can't say
/// its version.
pub fn after_rollback() -> Option<String> {
    let now = said_version(&target_bin().ok()?)?;
    if runner_api::version_tuple(&now)? < (0, 1, 36) {
        return Some(format!(
            "This older version ({now}) updates itself again soon."
        ));
    }
    let left = left_behind()?;
    Some(format!("CoderHelm doesn't install {left} again by itself; it waits for a newer version. To install it all the same: coderhelm update"))
}

/// Checks and applies an update now, into the install's runner whichever
/// copy runs this; `Ok(Some(tag))` when one was applied.
pub fn update_now(by: By) -> Result<Option<String>, String> {
    let _turn = turn()?;
    let cfg = home::Config::load();
    let target = target_bin()?;
    let installed = version_of(&target);
    let latest = latest_tag()?;
    let Some(tag) = due(latest.as_deref(), &installed, &cfg.highest_version, by) else {
        return Ok(None);
    };
    let bin = fetch_verified(&tag)?;
    apply(&bin, &tag, &target)?;
    Ok(Some(tag))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tags_and_identity() {
        assert_eq!(tag_version("runner-v0.2.0").as_deref(), Some("0.2.0"));
        assert_eq!(tag_version("v0.2.0"), None);
        assert_eq!(tag_version("runner-v0.2.0-rc1"), None);
        assert_eq!(
            signer_identity("runner-v0.2.0"),
            "https://github.com/CoderHelm/coderhelm-platform/.github/workflows/runner-release.yml@refs/tags/runner-v0.2.0"
        );
        let a = cosign_args(
            "runner-v0.2.0",
            Path::new("/b"),
            Path::new("/s"),
            &"a".repeat(40),
        );
        let j = a.join(" ");
        assert!(j.contains("--certificate-github-workflow-ref refs/tags/runner-v0.2.0"));
        assert!(j.contains("--certificate-oidc-issuer https://token.actions.githubusercontent.com"));
        assert!(j.contains("--certificate-github-workflow-repository CoderHelm/coderhelm-platform"));
        assert!(asset_name().starts_with("coderhelm-") && asset_name().ends_with(".tar.gz"));
    }

    #[test]
    fn never_downgrade() {
        let v = home::VERSION;
        assert_eq!(
            pick(Some("runner-v99.0.0"), v, "").as_deref(),
            Some("runner-v99.0.0")
        );
        assert_eq!(pick(Some(&format!("runner-v{v}")), v, ""), None);
        assert_eq!(pick(Some("runner-v0.0.1"), v, ""), None);
        assert_eq!(pick(Some("runner-v0.0.1"), v, "0.0.1"), None);
        // A newer version this machine ran is never left for an older one.
        assert_eq!(
            pick(Some("runner-v99.0.0"), "99.1.0", "99.1.0"),
            None,
            "an install at the newest version ran stays"
        );
        assert_eq!(pick(None, v, ""), None);
        assert_eq!(pick(Some("v0.8.1"), "0.1.0", ""), None);
    }

    #[test]
    fn an_install_older_than_the_version_recorded_is_repaired_not_refused() {
        // An update made through a second copy recorded 0.1.10 while the
        // install the service runs stayed at 0.1.9: the newest on GitHub is
        // 0.1.10, which the install gets (once checked as any update).
        assert_eq!(
            pick(Some("runner-v0.1.10"), "0.1.9", "0.1.10").as_deref(),
            Some("runner-v0.1.10")
        );
        // GitHub's list without it (a page limit, a pulled release): the
        // recorded version is fetched again, never an older one.
        assert_eq!(
            pick(Some("runner-v0.1.9"), "0.1.9", "0.1.10").as_deref(),
            Some("runner-v0.1.10")
        );
        assert_eq!(
            pick(None, "0.1.9", "0.1.10").as_deref(),
            Some("runner-v0.1.10")
        );
        // Newer still on GitHub: the newest.
        assert_eq!(
            pick(Some("runner-v0.1.11"), "0.1.9", "0.1.10").as_deref(),
            Some("runner-v0.1.11")
        );
        // An install whose version can't be read is put right.
        assert_eq!(
            pick(Some("runner-v0.1.10"), "", "0.1.10").as_deref(),
            Some("runner-v0.1.10")
        );
        assert_eq!(pick(Some("runner-v0.1.10"), "0.1.10", "0.1.10"), None);
        assert_eq!(parse_version("coderhelm 0.1.9\n").as_deref(), Some("0.1.9"));
        assert_eq!(parse_version("zsh: command not found"), None);
    }

    #[test]
    fn an_early_build_moves_to_the_release_of_its_number() {
        let h = home::testenv::home("early");
        home::ensure().unwrap();
        home::private_dir(&home::bin_dir()).unwrap();
        let runner = |at: &Path, version: &str| {
            use std::os::unix::fs::PermissionsExt;
            std::fs::write(at, format!("#!/bin/sh\necho 'coderhelm {version}'\n")).unwrap();
            std::fs::set_permissions(at, std::fs::Permissions::from_mode(0o755)).unwrap();
        };
        // A script just written can't start for a moment (ETXTBSY).
        let says = |at: &Path| {
            (0..50)
                .map(|_| version_of(at))
                .find(|v| !v.is_empty())
                .unwrap_or_default()
        };
        let install = install_bin();
        runner(&install, "0.2.0-early.7");
        let early = says(&install);
        assert_eq!(early, "0.2.0-early.7");
        // The releases before it, one of them recorded here, leave it alone.
        assert_eq!(pick(Some("runner-v0.1.9"), &early, "0.1.9"), None);
        // Its own release replaces it, and then it is up to date.
        let tag = pick(Some("runner-v0.2.0"), &early, "0.1.9").unwrap();
        assert_eq!(tag, "runner-v0.2.0");
        let new = h.dir.join("x/coderhelm");
        std::fs::create_dir_all(new.parent().unwrap()).unwrap();
        runner(&new, "0.2.0");
        apply(&new, &tag, &install).unwrap();
        let now = says(&install);
        assert_eq!(now, "0.2.0");
        assert_eq!(pick(Some(&tag), &now, "0.2.0"), None);
        // A later release does as well, and the server gives an early build
        // what the release of its number gets.
        assert!(pick(Some("runner-v0.2.1"), &early, "").is_some());
        assert!(runner_api::at_least(&early, "0.2.0"));
        assert_eq!(parse_version("coderhelm 0.2.0-$(x)"), None);
    }

    #[test]
    fn an_update_goes_into_the_install_and_records_its_version_only_then() {
        let h = home::testenv::home("apply");
        home::ensure().unwrap();
        let install = install_bin();
        home::private_dir(&home::bin_dir()).unwrap();
        std::fs::write(&install, b"runner 0.1.9").unwrap();
        // The install, not the running test binary, is what an update
        // replaces.
        assert_eq!(target_bin().unwrap(), install);
        let new = h.dir.join("x/coderhelm");
        std::fs::create_dir_all(new.parent().unwrap()).unwrap();
        std::fs::write(&new, b"runner 0.1.10").unwrap();
        apply(&new, "runner-v0.1.10", &install).unwrap();
        assert_eq!(std::fs::read(&install).unwrap(), b"runner 0.1.10");
        assert_eq!(
            std::fs::read(home::bin_dir().join("coderhelm.previous")).unwrap(),
            b"runner 0.1.9"
        );
        assert_eq!(home::Config::load().highest_version, "0.1.10");
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&install).unwrap().permissions().mode() & 0o777,
            0o755
        );

        // Homebrew makes what it installs read-only: such a one is updated,
        // and so is the version after it.
        let cellar = h.dir.join("cellar/coderhelm");
        std::fs::create_dir_all(cellar.parent().unwrap()).unwrap();
        std::fs::write(&cellar, b"runner 0.1.2").unwrap();
        std::fs::set_permissions(&cellar, std::fs::Permissions::from_mode(0o555)).unwrap();
        for _ in 0..2 {
            apply(&new, "runner-v0.1.10", &cellar).unwrap();
        }
        assert_eq!(std::fs::read(&cellar).unwrap(), b"runner 0.1.10");
        let prev = home::bin_dir().join("coderhelm.previous");
        assert_eq!(std::fs::read(&prev).unwrap(), b"runner 0.1.10");

        // A place it can't be written to: an error, and nothing recorded.
        let locked = h.dir.join("locked");
        std::fs::create_dir_all(&locked).unwrap();
        let there = locked.join("coderhelm");
        std::fs::write(&there, b"runner 0.1.9 there").unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o500)).unwrap();
        std::fs::write(&new, b"runner 0.1.11").unwrap();
        let e = apply(&new, "runner-v0.1.11", &there).unwrap_err();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(e.contains("couldn't put the new version in place"), "{e}");
        assert_eq!(home::Config::load().highest_version, "0.1.10");
        assert_eq!(std::fs::read(&there).unwrap(), b"runner 0.1.9 there");
        assert_eq!(
            std::fs::read(&prev).unwrap(),
            b"runner 0.1.10",
            "the version kept before stays"
        );
    }

    #[test]
    fn a_version_that_cant_be_kept_leaves_everything_as_it_was() {
        use std::os::unix::fs::PermissionsExt;
        let h = home::testenv::home("applykeep");
        home::ensure().unwrap();
        home::private_dir(&home::bin_dir()).unwrap();
        let (install, prev) = (install_bin(), home::bin_dir().join("coderhelm.previous"));
        std::fs::write(&install, b"runner 0.1.9").unwrap();
        std::fs::write(&prev, b"runner 0.1.8").unwrap();
        let new = h.dir.join("x/coderhelm");
        std::fs::create_dir_all(new.parent().unwrap()).unwrap();
        std::fs::write(&new, b"runner 0.1.10").unwrap();
        // It can't be read, so no whole copy of it can be kept.
        std::fs::set_permissions(&install, std::fs::Permissions::from_mode(0o000)).unwrap();
        assert!(apply(&new, "runner-v0.1.10", &install).is_err());
        std::fs::set_permissions(&install, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(std::fs::read(&install).unwrap(), b"runner 0.1.9");
        assert_eq!(std::fs::read(&prev).unwrap(), b"runner 0.1.8");
        let mut there: Vec<_> = std::fs::read_dir(home::bin_dir())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        there.sort();
        assert_eq!(there, ["coderhelm", "coderhelm.previous"]);
        // What an update that was cut off left there is no hindrance.
        for left in ["coderhelm.new", "coderhelm.keep"] {
            let left = home::bin_dir().join(left);
            std::fs::write(&left, b"runn").unwrap();
            std::fs::set_permissions(&left, std::fs::Permissions::from_mode(0o444)).unwrap();
        }
        apply(&new, "runner-v0.1.10", &install).unwrap();
        assert_eq!(std::fs::read(&install).unwrap(), b"runner 0.1.10");
        assert_eq!(std::fs::read(&prev).unwrap(), b"runner 0.1.9");
        // And back again.
        rollback().unwrap();
        assert_eq!(std::fs::read(&install).unwrap(), b"runner 0.1.9");
        assert!(!prev.exists());
    }

    #[test]
    fn homebrews_link_stays_a_link() {
        let h = home::testenv::home("applylink");
        home::ensure().unwrap();
        // As Homebrew lays it out: bin/coderhelm leads into the version's folder.
        let cellar = h.dir.join("brew/Cellar/coderhelm/0.1.2/bin/coderhelm");
        let link = h.dir.join("brew/bin/coderhelm");
        for f in [&cellar, &link] {
            std::fs::create_dir_all(f.parent().unwrap()).unwrap();
        }
        std::fs::write(&cellar, b"runner 0.1.2").unwrap();
        let to = "../Cellar/coderhelm/0.1.2/bin/coderhelm";
        std::os::unix::fs::symlink(to, &link).unwrap();
        let new = h.dir.join("x/coderhelm");
        std::fs::create_dir_all(new.parent().unwrap()).unwrap();
        std::fs::write(&new, b"runner 0.1.10").unwrap();
        apply(&new, "runner-v0.1.10", &link).unwrap();
        assert_eq!(std::fs::read_link(&link).unwrap(), Path::new(to));
        assert_eq!(std::fs::read(&cellar).unwrap(), b"runner 0.1.10");
        let prev = home::bin_dir().join("coderhelm.previous");
        assert_eq!(std::fs::read(prev).unwrap(), b"runner 0.1.2");
        // The install's own place becomes a file, whatever it was.
        std::os::unix::fs::symlink(&cellar, install_bin()).unwrap();
        std::fs::write(&new, b"runner 0.1.11").unwrap();
        apply(&new, "runner-v0.1.11", &install_bin()).unwrap();
        assert!(std::fs::read_link(install_bin()).is_err());
        assert_eq!(std::fs::read(install_bin()).unwrap(), b"runner 0.1.11");
        assert_eq!(std::fs::read(&cellar).unwrap(), b"runner 0.1.10");
    }

    /// A program that says it is version `v`.
    fn says(p: &Path, v: &str) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, format!("#!/bin/sh\necho coderhelm {v}\n")).unwrap();
        std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn a_version_gone_back_from_isnt_installed_again_by_itself() {
        let h = home::testenv::home("goback");
        home::ensure().unwrap();
        let (install, new) = (install_bin(), h.dir.join("x/coderhelm"));
        let at = |latest: Option<&str>, by| {
            let highest = home::Config::load().highest_version;
            due(latest, "0.1.9", &highest, by)
        };
        let ten = Some("runner-v0.1.10".to_string());
        says(&install, "0.1.9");
        says(&new, "0.1.10");
        apply(&new, "runner-v0.1.10", &install).unwrap();
        rollback().unwrap();
        let back = std::fs::read_to_string(&install).unwrap();
        assert!(back.contains("coderhelm 0.1.9"), "{back}");
        for latest in [Some("runner-v0.1.10"), Some("runner-v0.1.9"), None] {
            assert_eq!(at(latest, By::Service), None, "{latest:?}");
            assert_eq!(at(latest, By::Person), ten, "{latest:?}");
        }
        // Something newer is out.
        assert_eq!(
            at(Some("runner-v0.1.11"), By::Service).as_deref(),
            Some("runner-v0.1.11")
        );
        // A note that says no version, an old one or one that can't be read
        // holds nothing back.
        for said in ["", "runner", "0.1.10.1", "0.1.8"] {
            std::fs::write(left_file(), said).unwrap();
            assert_eq!(at(Some("runner-v0.1.10"), By::Service), ten, "{said}");
        }
        std::fs::remove_file(left_file()).unwrap();
        std::fs::create_dir(left_file()).unwrap();
        assert_eq!(at(Some("runner-v0.1.10"), By::Service), ten);
        std::fs::remove_dir(left_file()).unwrap();

        // Installed again: forgotten. This one is too broken to say its version.
        std::fs::write(&new, "#!/bin/sh\nexit 1\n").unwrap();
        std::fs::write(left_file(), "0.1.10").unwrap();
        apply(&new, "runner-v0.1.10", &install).unwrap();
        assert_eq!(left_behind(), None);
        rollback().unwrap();
        assert_eq!(left_behind().as_deref(), Some("0.1.10"));
        assert_eq!(at(Some("runner-v0.1.10"), By::Service), None);
    }

    #[test]
    fn a_folder_that_cant_be_flushed_is_logged_and_the_update_stands() {
        use std::os::unix::fs::PermissionsExt;
        let h = home::testenv::home("noflush");
        home::ensure().unwrap();
        let (there, new) = (h.dir.join("open/coderhelm"), h.dir.join("x/coderhelm"));
        says(&there, "0.1.9");
        says(&new, "0.1.10");
        // Files can be put there, but the folder can't be opened.
        let folder = there.parent().unwrap();
        std::fs::set_permissions(folder, std::fs::Permissions::from_mode(0o300)).unwrap();
        let done = apply(&new, "runner-v0.1.10", &there);
        std::fs::set_permissions(folder, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(done, Ok(()));
        assert_eq!(std::fs::read(&there).unwrap(), std::fs::read(&new).unwrap());
        assert_eq!(home::Config::load().highest_version, "0.1.10");
        // SAFETY: geteuid has no preconditions.
        if unsafe { libc::geteuid() } != 0 {
            let logs: String = std::fs::read_dir(home::logs_dir())
                .unwrap()
                .filter_map(|e| std::fs::read_to_string(e.ok()?.path()).ok())
                .collect();
            assert!(logs.contains("update_folder_not_flushed"), "{logs}");
        }
    }

    #[test]
    fn a_second_update_says_that_one_is_running() {
        let _h = home::testenv::home("updturn");
        let first = turn().unwrap();
        assert_eq!(update_now(By::Service).unwrap_err(), BUSY);
        assert_eq!(rollback().unwrap_err(), BUSY);
        drop(first);
        assert_ne!(rollback().unwrap_err(), BUSY);
        assert!(turn().is_ok());
    }

    #[test]
    fn der_extensions_and_sans() {
        // A minimal extension list: SAN with one URI, and the issuer
        // extension holding a UTF8String.
        let uri = b"https://github.com/CoderHelm/coderhelm-platform/.github/workflows/runner-release.yml@refs/tags/runner-v0.2.0";
        let mut gn = vec![0x86, uri.len() as u8];
        gn.extend(uri);
        let mut seq = vec![0x30, gn.len() as u8];
        seq.extend(&gn);
        let mut der = vec![0x06, 0x03, 0x55, 0x1d, 0x11, 0x04, seq.len() as u8];
        der.extend(&seq);
        let oid = encode_oid("1.3.6.1.4.1.57264.1.8");
        der.extend([0x06, oid.len() as u8]);
        der.extend(&oid);
        let issuer = ISSUER.as_bytes();
        der.extend([0x04, (issuer.len() + 2) as u8, 0x0c, issuer.len() as u8]);
        der.extend(issuer);
        assert_eq!(
            san_uris(&der),
            vec![String::from_utf8(uri.to_vec()).unwrap()]
        );
        assert_eq!(
            extension_text(&der, "1.3.6.1.4.1.57264.1.8").as_deref(),
            Some(ISSUER)
        );
        assert_eq!(encode_oid("2.5.29.17"), vec![0x55, 0x1d, 0x11]);
    }

    #[test]
    fn a_bundle_without_a_certificate_or_rekor_is_refused() {
        assert!(check_bundle_identity("{}", "runner-v0.2.0", &"a".repeat(40)).is_err());
        assert!(check_bundle_identity("not json", "runner-v0.2.0", &"a".repeat(40)).is_err());
        assert!(check_bundle_identity("{}", "runner-v0.2.0", "short").is_err());
    }

    #[test]
    fn sums_and_pinned_keys() {
        let s = parse_sums(&format!(
            "{}  coderhelm-macos-arm64.tar.gz\nbad line\n",
            "ab".repeat(32)
        ));
        assert_eq!(s.len(), 1);
        assert_eq!(s[0].1, "coderhelm-macos-arm64.tar.gz");
        let signers = allowed_signers().unwrap();
        assert!(signers.contains("namespaces=\"git\""));
    }

    #[test]
    fn the_newest_runner_release_is_found_when_every_one_is_a_prerelease() {
        // As GitHub lists them on Dec 16: self-hosted betas in between,
        // every runner release a pre-release, none of them "latest".
        let page = serde_json::json!([
            {"tag_name": "v0.8.243-beta.20261216", "prerelease": true, "draft": false},
            {"tag_name": "runner-v0.1.2", "prerelease": true, "draft": false},
            {"tag_name": "v0.8.241-beta.20261216", "prerelease": true, "draft": false},
            {"tag_name": "runner-v0.1.10-rc1", "prerelease": true, "draft": false},
            {"tag_name": "runner-v0.1.9", "prerelease": false, "draft": true},
            {"tag_name": "runner-v0.1.1", "prerelease": true, "draft": false},
            {"tag_name": "runner-v0.1.0", "prerelease": true, "draft": false},
            {"tag_name": "v0.8.180", "prerelease": false, "draft": false}
        ]);
        assert_eq!(newest_runner_tag(&page).as_deref(), Some("runner-v0.1.2"));
        // Numbers, not text: 0.1.10 is newer than 0.1.9.
        let page = serde_json::json!([
            {"tag_name": "runner-v0.1.9", "prerelease": true},
            {"tag_name": "runner-v0.1.10", "prerelease": true}
        ]);
        assert_eq!(newest_runner_tag(&page).as_deref(), Some("runner-v0.1.10"));
        assert_eq!(newest_runner_tag(&serde_json::json!([])), None);
        assert_eq!(
            newest_runner_tag(&serde_json::json!({"message": "rate limited"})),
            None
        );
        assert_eq!(
            newer_tag(Some("runner-v0.1.2".into()), Some("runner-v0.1.3".into())).as_deref(),
            Some("runner-v0.1.3")
        );
        // And a 0.1.1 install wants it.
        assert_eq!(
            pick(Some("runner-v99.0.0"), "0.1.1", "0.1.1").as_deref(),
            Some("runner-v99.0.0")
        );
    }
}
