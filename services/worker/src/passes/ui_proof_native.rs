//! UI proof of a native app (`common::local_runs::api::native` has the rules), on the
//! same check and in the same pull request block as the web's
//! (`passes::ui_proof`).
//!
//! - **From a Mac** ([`from_mac`]): a local run's runner proved the change
//!   on a simulator, an emulator or a desktop window and sent the results
//!   and the redacted media with its round (the run's `ui_proof_mac`, kept
//!   by the gateway). They are read the way the sandbox driver's are
//!   (`common::ui_proof::driver::read`) and the media is kept on the same
//!   screenshots ref. Only a proof of the change that was uploaded counts:
//!   its diff hash must be the round's.
//! - **In the cloud** ([`cloud`]), where no simulator runs: the app's web
//!   build, labelled as the web version and not the native app (the web
//!   driver runs it as any web app); else the repository's own screenshot
//!   test pictures at the base and at the head; else the team's own mobile
//!   CI job, read from the head's checks; else "not verified", naming each
//!   path that was looked for and missing, with the way to a ready Mac.

use std::collections::HashMap;

use common::local_runs::api::native::{self, App, Cloud, KeptProof, Platform};
use common::ui_proof::driver::{self as drv, Config, DriverSide};
use common::ui_proof::scenario::Scenario;
use common::ui_proof::{self as ui, Assertion, CriterionProof, How, Leg, Side, State};
use tracing::warn;

use super::attr_s;
use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// The run attribute the gateway keeps a Mac's proof in.
pub const MAC_FIELD: &str = "ui_proof_mac";

/// The Mac's proof kept on the run, with the round's posted diff hash.
pub(crate) async fn load_mac(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Option<(KeptProof, String)> {
    if run_id.is_empty() {
        return None;
    }
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#f, local_diff_hash")
        .expression_attribute_names("#f", MAC_FIELD)
        .send()
        .await
        .ok()?
        .item?;
    let kept: KeptProof = serde_json::from_str(item.get(MAC_FIELD)?.as_s().ok()?).ok()?;
    let diff = item
        .get("local_diff_hash")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    Some((kept, diff))
}

/// What a side ran on, for a platform.
pub fn how_of(p: Option<Platform>) -> How {
    match p {
        Some(Platform::Ios) => How::Simulator,
        Some(Platform::Android) => How::Emulator,
        Some(Platform::Desktop) => How::DesktopApp,
        None => How::None,
    }
}

/// The scenarios the Mac ran, as it sent them beside their results.
pub fn scenarios_of(results: &serde_json::Value) -> Vec<Scenario> {
    results["scenarios"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|s| Scenario {
            criterion: s["criterion"].as_str().unwrap_or("").to_string(),
            page: s["page"].as_str().unwrap_or("").to_string(),
            steps: serde_json::from_value(s["steps"].clone()).unwrap_or_default(),
        })
        .collect()
}

/// The proof's state from the Mac's results (media still named by their
/// paths; [`keep_mac_media`] links them).
pub fn state_from_mac(kept: &KeptProof, head: &str, base_ref: &str, required: bool) -> State {
    let scenarios = scenarios_of(&kept.results);
    let how = how_of(kept.platform);
    let side = |name: &str| DriverSide {
        name: name.into(),
        url: String::new(),
        how,
        access: false,
        why: String::new(),
        local: None,
    };
    let cfg = Config::new(
        scenarios.clone(),
        vec![side("head"), side("base")],
        &[],
        common::preview_access::Kind::None,
    );
    let r = drv::read(&kept.results, &cfg);
    let mut st = State {
        head: head.to_string(),
        base_ref: base_ref.to_string(),
        at: kept.at.clone(),
        screen: true,
        required,
        reader: ui::READER,
        head_side: r.head.clone(),
        base_side: r.base.clone(),
        cut: r.cut.clone(),
        dropped: r.dropped.clone(),
        secs: r.secs,
        ..Default::default()
    };
    for s in [&mut st.head_side, &mut st.base_side] {
        s.local = kept.app.stack().words().to_string();
    }
    if !r.error.is_empty() {
        st.why = format!("the proof on the Mac stopped: {}", r.error);
    }
    st.criteria = drv::proofs(&scenarios, &r, &[]);
    st
}

/// Keeps the Mac's media on the screenshots ref and links it in `st`;
/// what couldn't be kept is named in `st.cut`.
pub(crate) async fn keep_mac_media(
    state: &WorkerState,
    github: &GitHubClient,
    (owner, repo, number): (&str, &str, u64),
    kept: &KeptProof,
    st: &mut State,
) {
    let wanted = drv::media_paths(&st.criteria);
    let keys: HashMap<&str, &str> = kept
        .media
        .iter()
        .map(|(p, k)| (p.as_str(), k.as_str()))
        .collect();
    let short = st.head.get(..12).unwrap_or(&st.head).to_string();
    let mut files: Vec<(String, Vec<u8>)> = Vec::new();
    for path in &wanted {
        let Some(key) = keys.get(path.as_str()) else {
            continue;
        };
        match state
            .s3
            .get_object()
            .bucket(&state.config.bucket_name)
            .key(*key)
            .send()
            .await
        {
            Ok(o) => match o.body.collect().await {
                Ok(b) => files.push((
                    format!("pr-{number}/{short}/ui-proof/{path}"),
                    b.into_bytes().to_vec(),
                )),
                Err(e) => warn!(%e, "UI proof: a Mac frame couldn't be read"),
            },
            Err(e) => {
                warn!(error = %aws_sdk_s3::error::DisplayErrorContext(&e), "UI proof: a Mac frame couldn't be read")
            }
        }
    }
    let mut linked: HashMap<String, String> = HashMap::new();
    if !files.is_empty() {
        match super::preview::keep_on_ref(
            github,
            owner,
            repo,
            &format!("UI proof of #{number} at {short}, from a Mac"),
            &files,
        )
        .await
        {
            Ok(commit) => {
                for (path, _) in &files {
                    if let Some((_, rel)) = path.split_once("/ui-proof/") {
                        linked.insert(
                            rel.to_string(),
                            super::preview::image_url(owner, repo, &commit, path),
                        );
                    }
                }
            }
            Err(e) => st.cut.push(format!(
                "the frames and videos couldn't be kept on the repository ({})",
                common::truncate_str(&e.to_string(), 120)
            )),
        }
    }
    drv::link(&mut st.criteria, &|p| linked.get(p).cloned());
}

/// The Mac's proof for `head`, when the run has one of the change it
/// uploaded: the state, its media kept and linked.
pub(crate) async fn from_mac(
    state: &WorkerState,
    github: &GitHubClient,
    p: super::preview::Pr<'_>,
    head: &str,
    base_ref: &str,
    required: bool,
) -> Option<State> {
    let (kept, diff) = load_mac(state, p.team_id, p.run_id).await?;
    if kept.diff_hash.is_empty() || kept.diff_hash != diff {
        return None;
    }
    let mut st = state_from_mac(&kept, head, base_ref, required);
    keep_mac_media(state, github, (p.owner, p.repo, p.number), &kept, &mut st).await;
    Some(st)
}

// ── a desktop app in the sandbox ─────────────────────────────────────────

/// The desktop driver: the runner's own (`runner/native/electron.mjs`),
/// which also runs in CoderHelm's sandbox under xvfb.
pub const DESKTOP_DRIVER: &str = include_str!("../../../runner/native/electron.mjs");

/// The packages the desktop driver installs in the sandbox, pinned.
pub const DESKTOP_PACKAGES: &[&str] = &[
    "tesseract.js@7.0.0",
    "@tesseract.js-data/eng@1.0.0",
    "@ffmpeg-installer/ffmpeg@1.1.0",
];

/// What an Electron window needs on the sandbox's Linux, beyond a browser's.
pub const DESKTOP_APT: &str = "xvfb xauth unzip libgtk-3-0 libnss3 libxss1 libasound2 libgbm1";

/// The hosts the desktop proof reaches beyond the web's: the system
/// packages, and Electron's own download (GitHub releases).
pub const DESKTOP_HOSTS: &[&str] = &[
    "archive.ubuntu.com",
    "security.ubuntu.com",
    "ports.ubuntu.com",
    "deb.debian.org",
    "github.com",
    "objects.githubusercontent.com",
    "registry.yarnpkg.com",
];

/// The command that runs the desktop driver in the sandbox (saved as
/// `electron.mjs`, its config as `config.json`).
pub fn desktop_command() -> String {
    format!(
        "export DEBIAN_FRONTEND=noninteractive; S=; [ \"$(id -u)\" = 0 ] || S=sudo; $S apt-get update -qq >/dev/null 2>&1; $S apt-get install -y -qq {DESKTOP_APT} >/dev/null 2>&1; \
         echo '{{\"type\":\"module\"}}' > package.json; npm i --no-save --no-audit --no-fund playwright@{} {} >/dev/null 2>&1 && npx --no-install playwright install ffmpeg >/dev/null 2>&1; \
         xvfb-run -a -s \"-screen 0 1280x800x24\" node electron.mjs",
        common::local_runs::api::native::PLAYWRIGHT,
        DESKTOP_PACKAGES.join(" ")
    )
}

/// The desktop driver's config: each side fetched from its source archive
/// (`app_dir`: the app's folder in it).
pub fn desktop_config(scenarios: &[Scenario], app: &App, masks: &[String]) -> serde_json::Value {
    let side = |name: &str| serde_json::json!({"name": name, "dir": "", "entry": "", "why": "", "app_dir": app.dir});
    serde_json::json!({
        "scenarios": scenarios,
        "sides": [side("head"), side("base")],
        "masks": masks,
        "budget": {"side_ms": ui::BUDGET.side_ms, "total_ms": ui::BUDGET.total_ms, "step_ms": ui::BUDGET.step_ms},
        "size": [common::preview::DESKTOP.0, common::preview::DESKTOP.1],
        "part_chars": drv::PART_CHARS,
    })
}

/// The sides as the results are read back: the desktop app on both.
pub fn desktop_sides() -> Vec<DriverSide> {
    ["head", "base"]
        .iter()
        .map(|n| DriverSide {
            name: n.to_string(),
            url: String::new(),
            how: How::DesktopApp,
            access: false,
            why: String::new(),
            local: None,
        })
        .collect()
}

// ── the cloud ────────────────────────────────────────────────────────────

/// The native app in the head's tree, its `package.json` and the
/// workflows (GitHub Actions and EAS) with their text.
pub(crate) async fn app_of(
    github: &GitHubClient,
    (owner, repo, sha): (&str, &str, &str),
    tree: &[String],
) -> Option<(App, Option<serde_json::Value>, Vec<(String, String)>)> {
    let wanted = |p: &str| {
        let name = p.rsplit('/').next().unwrap_or(p);
        let depth = p.matches('/').count();
        depth <= 3
            && matches!(
                name,
                "package.json"
                    | "app.json"
                    | "eas.json"
                    | "pubspec.yaml"
                    | "build.gradle"
                    | "build.gradle.kts"
            )
            || p.ends_with(".xcodeproj/project.pbxproj") && depth <= 3
    };
    let mut texts: HashMap<String, String> = HashMap::new();
    for path in tree.iter().filter(|p| wanted(p)).take(24) {
        if let Ok(t) = github.read_file(owner, repo, path, sha).await {
            texts.insert(path.clone(), t);
        }
    }
    let app = native::detect(tree, &|p| texts.get(p).cloned())?;
    let pkg = texts
        .get(&if app.dir.is_empty() {
            "package.json".to_string()
        } else {
            format!("{}/package.json", app.dir)
        })
        .and_then(|t| serde_json::from_str(t).ok());
    let mut workflows = Vec::new();
    for path in tree
        .iter()
        .filter(|p| {
            (p.starts_with(".github/workflows/") || p.starts_with(".eas/workflows/"))
                && (p.ends_with(".yml") || p.ends_with(".yaml"))
        })
        .take(30)
    {
        if let Ok(t) = github.read_file(owner, repo, path, sha).await {
            workflows.push((path.clone(), t));
        }
    }
    Some((app, pkg, workflows))
}

/// The head's run of the team's mobile CI job, in a few words, with its
/// address.
async fn mobile_ci_result(
    github: &GitHubClient,
    (owner, repo, sha): (&str, &str, &str),
    workflow: &str,
) -> Option<(String, String)> {
    let runs = github
        .list_workflow_runs_for_sha(owner, repo, sha)
        .await
        .ok()?;
    let r = runs.iter().find(|r| {
        r["path"]
            .as_str()
            .is_some_and(|p| p.ends_with(workflow) || workflow.ends_with(p))
    })?;
    let how = r["conclusion"]
        .as_str()
        .filter(|c| !c.is_empty())
        .or(r["status"].as_str())
        .unwrap_or("not started")
        .replace('_', " ");
    Some((how, r["html_url"].as_str().unwrap_or("").to_string()))
}

/// A side no simulator ran, and why, for every criterion.
fn unverified(criteria: &[(String, String)], why: &str) -> Vec<CriterionProof> {
    criteria
        .iter()
        .map(|(c, page)| CriterionProof {
            criterion: c.clone(),
            page: page.clone(),
            why: why.to_string(),
            ..Default::default()
        })
        .collect()
}

/// A native change in a cloud run: what the cloud shows of it, with `st`
/// filled in for everything but a web build (which the web driver runs,
/// labelled [`native::WEB_NOT_NATIVE`]). `criteria` are the criteria and
/// their pages; `changed` the change's paths.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn cloud(
    github: &GitHubClient,
    (owner, repo, head, base_sha): (&str, &str, &str, &str),
    (app, pkg, workflows): (&App, Option<&serde_json::Value>, &[(String, String)]),
    tree: &[String],
    changed: &[String],
    criteria: &[(String, String)],
    st: &mut State,
    device_farm_on: bool,
) -> Cloud {
    st.screen = true;
    if app.stack() == native::Stack::MacApp {
        st.criteria = unverified(criteria, native::MAC_APP);
        return Cloud::NotVerified {
            why: native::MAC_APP.into(),
        };
    }
    let plan = native::cloud(app, tree, changed, workflows, pkg);
    let mac = "move the run to a Mac that's ready to prove it";
    match &plan {
        Cloud::WebBuild { .. } => return plan,
        Cloud::ScreenshotTests { tool, pictures } => {
            st.head_side = Side {
                how: How::ScreenshotTests,
                why: format!(
                    "{} has no simulator in the cloud; the pictures {tool} keeps are shown instead",
                    app.line()
                ),
                ..Default::default()
            };
            st.base_side = Side {
                how: How::ScreenshotTests,
                ..Default::default()
            };
            st.criteria = pictures
                .iter()
                .take(ui::MAX_SCENARIOS)
                .map(|pic| {
                    let name = pic
                        .rsplit('/')
                        .next()
                        .unwrap_or(pic)
                        .trim_end_matches(".png");
                    let leg = |side: &str, passed: bool| Leg {
                        ran: true,
                        assertions: vec![Assertion {
                            says: format!("The {tool} picture of {name}"),
                            passed: Some(passed),
                            error: if passed {
                                String::new()
                            } else {
                                "the picture was different before the change".into()
                            },
                            phone: format!("{side}:{pic}"),
                            ..Default::default()
                        }],
                        ..Default::default()
                    };
                    CriterionProof {
                        criterion: format!("{tool}: {name}"),
                        page: pic.clone(),
                        head: leg(head, true),
                        base: leg(base_sha, false),
                        ..Default::default()
                    }
                })
                .collect();
            st.criteria.extend(unverified(
                criteria,
                &format!("not verified on a device: only the {tool} pictures were compared; {mac}"),
            ));
        }
        Cloud::TeamCi {
            workflow,
            job,
            tool,
        } => {
            let ran = if workflow.starts_with(".eas/") {
                None
            } else {
                mobile_ci_result(github, (owner, repo, head), workflow).await
            };
            let line = match &ran {
                Some((how, url)) if url.is_empty() => format!("{job} ({tool}), {how}"),
                Some((how, url)) => format!("[{job}]({url}) ({tool}), {how}"),
                None if workflow.starts_with(".eas/") => format!(
                    "{job} ({tool}) runs on Expo's servers; its recordings show there once the team's EAS project is connected"
                ),
                None => format!("{job} ({tool}) hasn't run on this head"),
            };
            st.head_side = Side {
                how: How::Ci,
                ci: line.clone(),
                ..Default::default()
            };
            st.criteria = unverified(
                criteria,
                &format!("not clicked through here: only the team's mobile CI job checked the head ({line}); {mac}"),
            );
        }
        Cloud::NotVerified { .. } => {
            let why = native::cloud_not_verified(device_farm_on);
            st.why = format!("{}: {why}", app.line());
            st.criteria = unverified(criteria, &format!("{why}; {mac}"));
        }
    }
    plan
}

/// Brings each screenshot test picture named `side:path` from the
/// repository at that side and keeps it on the screenshots ref.
pub(crate) async fn keep_pictures(
    github: &GitHubClient,
    (owner, repo, number): (&str, &str, u64),
    st: &mut State,
) {
    let short = st.head.get(..12).unwrap_or(&st.head).to_string();
    let mut files: Vec<(String, Vec<u8>)> = Vec::new();
    let mut names: Vec<String> = Vec::new();
    for c in &st.criteria {
        for leg in [&c.head, &c.base] {
            for a in &leg.assertions {
                let Some((sha, path)) = a.phone.split_once(':') else {
                    continue;
                };
                if names.contains(&a.phone) {
                    continue;
                }
                let got = match github.get_file_sha(owner, repo, path, sha).await {
                    Ok(blob) => github.blob_bytes(owner, repo, &blob).await.ok(),
                    Err(_) => None,
                };
                if let Some(bytes) = got {
                    let side = if sha == st.head { "head" } else { "base" };
                    files.push((
                        format!(
                            "pr-{number}/{short}/ui-proof/pictures/{side}/{}",
                            path.replace('/', "_")
                        ),
                        bytes,
                    ));
                    names.push(a.phone.clone());
                }
            }
        }
    }
    let mut linked: HashMap<String, String> = HashMap::new();
    if !files.is_empty() {
        if let Ok(commit) = super::preview::keep_on_ref(
            github,
            owner,
            repo,
            &format!("Screenshot test pictures of #{number} at {short}"),
            &files,
        )
        .await
        {
            for (n, (path, _)) in names.iter().zip(files.iter()) {
                linked.insert(
                    n.clone(),
                    super::preview::image_url(owner, repo, &commit, path),
                );
            }
        }
    }
    drv::link(&mut st.criteria, &|p| linked.get(p).cloned());
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn kept() -> KeptProof {
        KeptProof {
            diff_hash: "d1".into(),
            round: 1,
            platform: Some(Platform::Ios),
            app: App {
                stack: Some(native::Stack::Expo),
                platforms: vec![Platform::Ios, Platform::Android],
                ..Default::default()
            },
            results: json!({
                "sides": {"head": {"how": "simulator", "why": ""}, "base": {"how": "simulator", "why": ""}},
                "scenarios": [{
                    "criterion": "The cart shows one total line",
                    "page": "/cart",
                    "steps": [
                        {"do": "goto", "path": "/cart"},
                        {"do": "click", "target": {"by": "role", "role": "button", "name": "Add Trail mug"}},
                        {"do": "expect", "target": {"by": "text", "text": "Subtotal"}, "state": "hidden", "says": "No second total line"}
                    ],
                    "sides": {
                        "head": {"ran": true, "assertions": [{"says": "No second total line", "passed": true, "phone": "s0/head/a0.png"}], "video": "s0/head/video.mp4"},
                        "base": {"ran": true, "assertions": [{"says": "No second total line", "passed": false, "error": "it is still visible", "phone": "s0/base/a0-failed.png"}]}
                    }
                }],
                "cut": [], "dropped": ["s0/head/a1.png: an email address showed"], "secs": 40.5
            }),
            media: vec![("s0/head/a0.png".into(), "k0".into())],
            at: "2026-12-21T16:00:00Z".into(),
        }
    }

    #[test]
    fn a_desktop_app_runs_in_the_sandbox_under_xvfb_with_pinned_packages() {
        let cmd = desktop_command();
        assert!(cmd.contains("xvfb-run -a"));
        assert!(cmd.contains("libgtk-3-0"));
        assert!(cmd.contains(&format!(
            "playwright@{}",
            common::local_runs::api::native::PLAYWRIGHT
        )));
        assert!(cmd.contains("playwright install ffmpeg"));
        assert!(DESKTOP_DRIVER.contains("CODERHELM_OUT"));
        assert_eq!(
            common::local_runs::api::native::PLAYWRIGHT,
            common::preview::PLAYWRIGHT
        );
        let app = App {
            stack: Some(native::Stack::Electron),
            dir: "desktop".into(),
            ..Default::default()
        };
        let cfg = desktop_config(&[], &app, &["[data-private]".into()]);
        assert_eq!(cfg["sides"][1]["app_dir"], "desktop");
        assert_eq!(cfg["size"], serde_json::json!([1280, 800]));
        assert!(desktop_sides().iter().all(|s| s.how == How::DesktopApp));
    }

    #[test]
    fn a_macs_proof_reads_as_the_drivers_on_a_simulator() {
        let st = state_from_mac(&kept(), "abc123", "main", false);
        assert_eq!(st.head_side.how, How::Simulator);
        assert_eq!(st.head_side.local, "Expo");
        assert_eq!(st.head_side.label(), "an iOS simulator on a Mac (Expo)");
        assert_eq!(st.criteria.len(), 1);
        let c = &st.criteria[0];
        assert_eq!(c.steps[1], "Click the button \"Add Trail mug\"");
        assert_eq!(c.head.assertions[0].phone, "s0/head/a0.png");
        assert_eq!(c.verdict(), ui::Verdict::Shown);
        assert_eq!(st.dropped, vec!["s0/head/a1.png: an email address showed"]);
        assert_eq!(how_of(Some(Platform::Android)), How::Emulator);
    }

    /// The pictures of the pull request block and the run page for a real
    /// proof: `NATIVE_SHOTS_IN` holds `desktop/` (a desktop proof's
    /// `results.json` and `media/`, as the runner left them) and
    /// `ios/results.json` (a Mac without Xcode); `NATIVE_SHOTS_OUT` gets each
    /// state's JSON and its block, the media linked as GitHub would.
    #[test]
    #[ignore]
    fn the_shots_of_a_real_native_proof() {
        let (Ok(input), Ok(out)) = (
            std::env::var("NATIVE_SHOTS_IN"),
            std::env::var("NATIVE_SHOTS_OUT"),
        ) else {
            return;
        };
        let read = |p: &str| -> serde_json::Value {
            serde_json::from_str(&std::fs::read_to_string(format!("{input}/{p}")).unwrap()).unwrap()
        };
        let link = |st: &mut State| {
            drv::link(&mut st.criteria, &|p| {
                Some(format!("https://github.com/your-team/web/blob/c0ffee1/pr-101/abc1234def56/ui-proof/{p}?raw=true"))
            })
        };
        let desktop = KeptProof {
            diff_hash: "d".into(),
            platform: Some(Platform::Desktop),
            app: App {
                stack: Some(native::Stack::Electron),
                platforms: vec![Platform::Desktop],
                entry: "main.js".into(),
                ..Default::default()
            },
            results: read("desktop/results.json"),
            at: "2026-12-21T17:40:00Z".into(),
            ..Default::default()
        };
        let mut st = state_from_mac(&desktop, "abc1234def56", "main", false);
        link(&mut st);
        let ios = KeptProof {
            platform: Some(Platform::Ios),
            app: App {
                stack: Some(native::Stack::Expo),
                platforms: vec![Platform::Ios, Platform::Android],
                ..Default::default()
            },
            results: read("ios/results.json"),
            at: "2026-12-21T17:41:00Z".into(),
            ..Default::default()
        };
        let mut st_ios = state_from_mac(&ios, "abc1234def56", "main", false);
        st_ios.criteria.iter_mut().for_each(|c| {
            c.page = String::new();
        });
        link(&mut st_ios);
        for (name, st) in [("desktop", &st), ("ios", &st_ios)] {
            std::fs::write(format!("{out}/{name}.state.json"), st.to_json()).unwrap();
            let block = ui::present::block(
                st,
                "https://app.coderhelm.example/runs/detail?id=01RUNDONE000000000000000A",
            )
            .unwrap();
            std::fs::write(format!("{out}/{name}.block.md"), block).unwrap();
        }
    }
}
