//! UI proof of a native app on this Mac: the runner's own tools
//! `ios_proof`, `android_proof` and `desktop_proof` (`runner_api::native`
//! has the rules).
//!
//! Claude calls them through the run's MCP socket with the criteria's
//! scenarios (the web's JSON form); the runner, never Claude's `Bash`, does
//! the rest, outside Claude's sandbox (a simulator can't run inside it):
//!
//! - **Both sides.** The change is the round's worktree; the base is a
//!   detached worktree of the brief's `base_sha`, removed afterwards.
//! - **Built with the repository's own tools.** Expo (`expo run:ios` /
//!   `expo run:android`, a release build with no bundler), React Native
//!   (`react-native run-ios` / `run-android`), Flutter (`flutter build`),
//!   Xcode (`xcodebuild`), Gradle (`./gradlew assembleDebug`), Electron
//!   (the app's own `electron`, its `build` script first when it has one).
//!   Node packages are installed from the lockfile when missing.
//! - **A throwaway device.** iOS: a new simulator made with `simctl create`
//!   and deleted afterwards. Android: a new emulator made with `avdmanager`
//!   in the round's own folder (`ANDROID_AVD_HOME`), stopped and deleted
//!   afterwards. The person's own simulators and emulators are never booted,
//!   changed or deleted.
//! - **Clicked through with Maestro** (iOS, Android): each scenario becomes
//!   a flow ([`native::maestro_flow`]) that takes a frame after every
//!   assertion; the screen is recorded (`simctl io recordVideo`,
//!   `adb shell screenrecord`) and a frame is taken where it stopped.
//!   Desktop: Playwright's Electron support (`native/electron.mjs`).
//! - **Redaction before anything leaves the Mac.** Every frame is read with
//!   the Mac's own text recognition (`native/redact.swift`, built here with
//!   the Mac's Swift): a line that shows a value CoderHelm holds, an email
//!   address off the example domains or a phone number is painted over,
//!   and the frame is read again; one that still shows it is dropped and
//!   named. Each video is read a frame a second; one with such a frame is
//!   dropped whole. A frame that couldn't be read is dropped: nothing
//!   unread leaves.
//! - **Honest.** What this Mac lacks is said with how to get it (the proof
//!   is "not verified", never a pass), and so is anything that didn't
//!   build, boot or run.
//!
//! The last proof is kept for the round and sent with its evidence
//! ([`send`]), before the upload.

use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use runner_api::native::{self, App, Flow, Platform, ProofPost, Stack, Toolchain};
use serde_json::{json, Value};

use crate::{git, home, keystore, unknown};

/// The redaction helper's source, built on the Mac.
pub const REDACT_SWIFT: &str = include_str!("../native/redact.swift");
/// The desktop driver.
pub const ELECTRON_DRIVER: &str = include_str!("../native/electron.mjs");

/// Proofs a round may run.
pub const RUNS_MAX: u32 = 4;
/// Scenarios one proof runs at most (`common::ui_proof::MAX_SCENARIOS`).
pub const SCENARIOS_MAX: usize = 6;
/// One build at most.
const BUILD_LIMIT: Duration = Duration::from_secs(25 * 60);
/// Installing a side's packages at most.
const INSTALL_LIMIT: Duration = Duration::from_secs(10 * 60);
/// A device booting at most.
const BOOT_LIMIT: Duration = Duration::from_secs(5 * 60);
/// One scenario on one side at most (`common::ui_proof::BUDGET.side_ms`).
const SIDE_LIMIT: Duration = Duration::from_secs(90);
/// The desktop driver, every scenario on both sides.
const DESKTOP_LIMIT: Duration = Duration::from_secs(8 * 60);
/// A video is read this often, in seconds.
const VIDEO_EVERY: f64 = 1.0;

// ── what this Mac has ────────────────────────────────────────────────────

/// The Android SDK's folder: `ANDROID_HOME`, `ANDROID_SDK_ROOT`, or the
/// default under the home folder, when it holds `platform-tools`.
pub fn sdk_root() -> Option<PathBuf> {
    let mut c: Vec<PathBuf> = Vec::new();
    for k in ["ANDROID_HOME", "ANDROID_SDK_ROOT"] {
        if let Some(v) = std::env::var_os(k) {
            c.push(PathBuf::from(v));
        }
    }
    c.push(home::user_home().join("Library/Android/sdk"));
    c.into_iter().find(|p| p.join("platform-tools").is_dir())
}

fn sdk_tool(sdk: &Path, rel: &str) -> Option<PathBuf> {
    let p = sdk.join(rel);
    p.is_file().then_some(p)
}

/// `avdmanager`, from the newest command line tools.
fn avdmanager(sdk: &Path) -> Option<PathBuf> {
    let latest = sdk.join("cmdline-tools/latest/bin/avdmanager");
    if latest.is_file() {
        return Some(latest);
    }
    let mut v: Vec<PathBuf> = std::fs::read_dir(sdk.join("cmdline-tools"))
        .ok()?
        .flatten()
        .map(|e| e.path().join("bin/avdmanager"))
        .filter(|p| p.is_file())
        .collect();
    v.sort();
    v.pop()
}

fn answer(cmd: &str, args: &[&str]) -> Option<String> {
    let a = unknown::probe_args(cmd, args).ok()?;
    a.ok().then_some(a.stdout)
}

/// Everything `java -version` prints (it writes to stderr).
fn java_version() -> Option<String> {
    keystore::which("java")?;
    let out = Command::new("java")
        .arg("-version")
        .stdin(Stdio::null())
        .output()
        .ok()?;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stderr),
        String::from_utf8_lossy(&out.stdout)
    );
    out.status.success().then_some(text)
}

/// What this Mac has for native proof, read from the tools themselves.
/// Elsewhere than macOS: only what the desktop proof needs.
pub fn probe() -> Toolchain {
    let mut t = Toolchain {
        node: answer("node", &["--version"])
            .map(|v| v.trim().trim_start_matches('v').to_string())
            .unwrap_or_default(),
        ..Default::default()
    };
    if cfg!(target_os = "macos") {
        // The Command Line Tools alone answer `xcodebuild` with an error.
        t.xcode = answer("xcodebuild", &["-version"])
            .map(|o| native::parse_xcode_version(&o))
            .unwrap_or_default();
        if !t.xcode.is_empty() {
            t.ios_runtimes = answer("xcrun", &["simctl", "list", "runtimes", "-j"])
                .map(|o| native::parse_simctl_runtimes(&o))
                .unwrap_or_default();
        }
    }
    if let Some(sdk) = sdk_root() {
        t.android_sdk = sdk_tool(&sdk, "platform-tools/adb").is_some()
            && sdk_tool(&sdk, "emulator/emulator").is_some();
        t.avdmanager = avdmanager(&sdk).is_some();
        let mut imgs: Vec<String> = Vec::new();
        if let Ok(apis) = std::fs::read_dir(sdk.join("system-images")) {
            for api in apis.flatten() {
                for tag in std::fs::read_dir(api.path())
                    .into_iter()
                    .flatten()
                    .flatten()
                {
                    for abi in std::fs::read_dir(tag.path())
                        .into_iter()
                        .flatten()
                        .flatten()
                    {
                        if abi.path().join("system.img").is_file() {
                            imgs.push(abi.path().join("system.img").to_string_lossy().to_string());
                        }
                    }
                }
            }
        }
        t.android_images = native::parse_system_images(&imgs);
    }
    t.maestro = maestro_bin()
        .and_then(|m| answer(&m.to_string_lossy(), &["--version"]))
        .map(|o| native::parse_maestro_version(&o))
        .unwrap_or_default();
    t.java = java_version()
        .map(|o| native::parse_java_major(&o))
        .unwrap_or_default();
    t.eas = answer("eas", &["--version"])
        .and_then(|o| {
            o.split_whitespace()
                .find_map(|w| w.strip_prefix("eas-cli/").map(str::to_string))
        })
        .unwrap_or_default();
    t.flutter = answer("flutter", &["--version", "--machine"])
        .and_then(|o| serde_json::from_str::<Value>(&o).ok())
        .and_then(|v| v["frameworkVersion"].as_str().map(str::to_string))
        .unwrap_or_default();
    t
}

/// [`probe`], asked again at most every 10 minutes (Maestro and Flutter
/// are slow to answer, and preflight runs before every claim).
pub fn probe_cached() -> Toolchain {
    static CACHE: std::sync::Mutex<Option<(Instant, Toolchain)>> = std::sync::Mutex::new(None);
    let mut g = CACHE.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((at, t)) = g.as_ref() {
        if at.elapsed() < Duration::from_secs(600) {
            return t.clone();
        }
    }
    let t = probe();
    *g = Some((Instant::now(), t.clone()));
    t
}

/// Maestro: on the PATH, or where its installer puts it.
fn maestro_bin() -> Option<PathBuf> {
    keystore::which("maestro").or_else(|| {
        let p = home::user_home().join(".maestro/bin/maestro");
        p.is_file().then_some(p)
    })
}

/// What `coderhelm setup` says about app proof for the picked repos that
/// hold an app: each platform ready, or what to install. Nothing when no
/// repo holds one.
pub fn setup_lines(t: &Toolchain, apps: &[(String, App)]) -> Vec<String> {
    let mut out = Vec::new();
    for (repo, app) in apps {
        if app.stack() == Stack::MacApp {
            out.push(format!("App proof for {repo}: {}, not clicked through yet.", app.line()));
            continue;
        }
        for p in &app.platforms {
            let miss = t.missing(*p, app.stack());
            if miss.is_empty() {
                out.push(format!("App proof for {repo}: {} ready.", p.words()));
            } else {
                let what: Vec<&str> = miss.iter().map(|m| m.what.as_str()).collect();
                out.push(format!(
                    "App proof for {repo}: {} needs {}. To add it: {}",
                    p.words(),
                    what.join(", "),
                    miss[0].how
                ));
            }
        }
    }
    out
}

// ── commands ─────────────────────────────────────────────────────────────

/// The environment every command of a proof gets: the PATH and the tool
/// folders the builds need, the locale, `CI=1`; never a token or the
/// runner's own variables.
pub fn env_for(all: &[(String, String)], avd_home: &Path) -> Vec<(String, String)> {
    const KEEP: &[&str] = &[
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "SHELL",
        "TMPDIR",
        "LANG",
        "ANDROID_HOME",
        "ANDROID_SDK_ROOT",
        "JAVA_HOME",
        "DEVELOPER_DIR",
        "NVM_DIR",
        "GRADLE_USER_HOME",
        "FLUTTER_ROOT",
    ];
    let mut out: Vec<(String, String)> = all
        .iter()
        .filter(|(k, _)| KEEP.contains(&k.as_str()) || k.starts_with("LC_"))
        .cloned()
        .collect();
    out.push(("CI".into(), "1".into()));
    out.push(("EXPO_NO_TELEMETRY".into(), "1".into()));
    out.push((
        "ANDROID_AVD_HOME".into(),
        avd_home.to_string_lossy().to_string(),
    ));
    out
}

struct Runner {
    env: Vec<(String, String)>,
    log: PathBuf,
}

impl Runner {
    fn command(&self, prog: &str, args: &[&str], dir: &Path) -> Command {
        let mut c = Command::new(prog);
        c.args(args).current_dir(dir).env_clear();
        for (k, v) in &self.env {
            c.env(k, v);
        }
        c
    }

    /// Runs to the end within `limit`; Ok with the output's tail, or Err
    /// with one line saying why.
    fn run(&self, mut c: Command, limit: Duration, what: &str) -> Result<String, String> {
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log)
            .map_err(|e| format!("{what}: its log couldn't be written ({e})"))?;
        let err = log
            .try_clone()
            .map_err(|e| format!("{what}: its log couldn't be written ({e})"))?;
        let mut child = c
            .stdin(Stdio::null())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err))
            .spawn()
            .map_err(|e| format!("{what} didn't start ({e})"))?;
        let until = Instant::now() + limit;
        let status = loop {
            match child.try_wait() {
                Ok(Some(s)) => break s,
                Ok(None) if Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(250))
                }
                _ => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(format!(
                        "{what} took longer than {} minutes",
                        limit.as_secs() / 60
                    ));
                }
            }
        };
        let tail = tail_of(&self.log, 4000);
        if status.success() {
            Ok(tail)
        } else {
            Err(format!("{what} failed: {}", last_line(&tail)))
        }
    }

    fn spawn(&self, mut c: Command) -> Option<Child> {
        c.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .ok()
    }
}

fn tail_of(p: &Path, n: usize) -> String {
    let mut s = String::new();
    if let Ok(mut f) = std::fs::File::open(p) {
        let _ = f.read_to_string(&mut s);
    }
    let start = s.len().saturating_sub(n);
    let start = (start..s.len())
        .find(|i| s.is_char_boundary(*i))
        .unwrap_or(s.len());
    s[start..].to_string()
}

/// The last line worth showing, cut short, secrets scrubbed.
pub fn last_line(out: &str) -> String {
    let l = out
        .lines()
        .rev()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("no output");
    crate::secrets::scrub_text(&l.chars().take(200).collect::<String>())
}

// ── devices ──────────────────────────────────────────────────────────────

/// A throwaway device for one proof, removed when dropped.
enum Device {
    Ios {
        udid: String,
    },
    Android {
        serial: String,
        name: String,
        emulator: Option<Child>,
        adb: PathBuf,
    },
}

impl Device {
    fn ios(r: &Runner, scratch: &Path) -> Result<Device, String> {
        let list = Command::new("xcrun")
            .args(["simctl", "list", "-j", "runtimes", "devicetypes"])
            .stdin(Stdio::null())
            .output()
            .map_err(|e| format!("listing the simulators failed ({e})"))?;
        let (runtime, devtype) = native::pick_simulator(&String::from_utf8_lossy(&list.stdout))
            .ok_or("no iOS simulator runtime with an iPhone is available")?;
        let name = format!("coderhelm-proof-{}", hex::encode(rand::random::<[u8; 4]>()));
        let out = Command::new("xcrun")
            .args(["simctl", "create", &name, &devtype, &runtime])
            .output()
            .map_err(|e| format!("the simulator couldn't be made ({e})"))?;
        if !out.status.success() {
            return Err(format!(
                "the simulator couldn't be made: {}",
                last_line(&String::from_utf8_lossy(&out.stderr))
            ));
        }
        let udid = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let d = Device::Ios { udid: udid.clone() };
        r.run(
            r.command("xcrun", &["simctl", "boot", &udid], scratch),
            Duration::from_secs(120),
            "booting the simulator",
        )?;
        r.run(
            r.command("xcrun", &["simctl", "bootstatus", &udid, "-b"], scratch),
            BOOT_LIMIT,
            "waiting for the simulator",
        )?;
        Ok(d)
    }

    fn android(r: &Runner, scratch: &Path, sdk: &Path, image: &str) -> Result<Device, String> {
        let avd = avdmanager(sdk).ok_or("avdmanager isn't installed")?;
        let name = format!("coderhelm-proof-{}", hex::encode(rand::random::<[u8; 4]>()));
        let mut c = r.command(
            &avd.to_string_lossy(),
            &[
                "create", "avd", "-n", &name, "-k", image, "-d", "pixel_7", "--force",
            ],
            scratch,
        );
        c.stdin(Stdio::piped());
        let mut child = c
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| format!("the emulator couldn't be made ({e})"))?;
        if let Some(mut i) = child.stdin.take() {
            use std::io::Write;
            let _ = i.write_all(b"no\n");
        }
        let ok = child.wait().map(|s| s.success()).unwrap_or(false);
        if !ok {
            return Err(format!("the emulator couldn't be made from {image}"));
        }
        let port = 5560 + 2 * (rand::random::<u16>() % 40);
        let serial = format!("emulator-{port}");
        let emu = sdk.join("emulator/emulator");
        let child = r.spawn(r.command(
            &emu.to_string_lossy(),
            &[
                "-avd",
                &name,
                "-port",
                &port.to_string(),
                "-no-window",
                "-no-audio",
                "-no-boot-anim",
                "-no-snapshot",
                "-gpu",
                "swiftshader_indirect",
            ],
            scratch,
        ));
        let adb = sdk.join("platform-tools/adb");
        let d = Device::Android {
            serial: serial.clone(),
            name,
            emulator: child,
            adb: adb.clone(),
        };
        let until = Instant::now() + BOOT_LIMIT;
        loop {
            let booted = Command::new(&adb)
                .args(["-s", &serial, "shell", "getprop", "sys.boot_completed"])
                .stderr(Stdio::null())
                .output()
                .map(|o| String::from_utf8_lossy(&o.stdout).trim() == "1")
                .unwrap_or(false);
            if booted {
                break;
            }
            if Instant::now() > until {
                return Err("the emulator didn't finish booting in 5 minutes".into());
            }
            std::thread::sleep(Duration::from_secs(2));
        }
        Ok(d)
    }

    fn id(&self) -> &str {
        match self {
            Device::Ios { udid } => udid,
            Device::Android { serial, .. } => serial,
        }
    }

    /// A frame of the screen as it is now.
    fn screenshot(&self, to: &Path) -> bool {
        match self {
            Device::Ios { udid } => Command::new("xcrun")
                .args(["simctl", "io", udid, "screenshot", &to.to_string_lossy()])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .map(|s| s.success())
                .unwrap_or(false),
            Device::Android { serial, adb, .. } => Command::new(adb)
                .args(["-s", serial, "exec-out", "screencap", "-p"])
                .output()
                .ok()
                .filter(|o| o.status.success() && !o.stdout.is_empty())
                .map(|o| std::fs::write(to, o.stdout).is_ok())
                .unwrap_or(false),
        }
    }

    /// Starts recording the screen.
    fn record(&self, to: &Path) -> Option<Child> {
        match self {
            Device::Ios { udid } => Command::new("xcrun")
                .args([
                    "simctl",
                    "io",
                    udid,
                    "recordVideo",
                    "--codec=h264",
                    "--force",
                    &to.to_string_lossy(),
                ])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .ok(),
            Device::Android { serial, adb, .. } => Command::new(adb)
                .args([
                    "-s",
                    serial,
                    "shell",
                    "screenrecord",
                    "--time-limit",
                    "120",
                    "/sdcard/coderhelm-proof.mp4",
                ])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .ok(),
        }
    }

    /// Stops a recording and brings the video to `to`.
    fn stop(&self, mut child: Child, to: &Path) -> bool {
        // SAFETY: kill sends a signal to a child this process started.
        unsafe {
            libc::kill(child.id() as i32, libc::SIGINT);
        }
        let until = Instant::now() + Duration::from_secs(15);
        while Instant::now() < until {
            if let Ok(Some(_)) = child.try_wait() {
                break;
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        let _ = child.kill();
        let _ = child.wait();
        match self {
            Device::Ios { .. } => to.is_file(),
            Device::Android { serial, adb, .. } => {
                std::thread::sleep(Duration::from_secs(1));
                let pulled = Command::new(adb)
                    .args([
                        "-s",
                        serial,
                        "pull",
                        "/sdcard/coderhelm-proof.mp4",
                        &to.to_string_lossy(),
                    ])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .map(|s| s.success())
                    .unwrap_or(false);
                let _ = Command::new(adb)
                    .args([
                        "-s",
                        serial,
                        "shell",
                        "rm",
                        "-f",
                        "/sdcard/coderhelm-proof.mp4",
                    ])
                    .status();
                pulled && to.is_file()
            }
        }
    }

    /// Lets the emulator reach Metro on the Mac.
    fn reverse(&self, port: u16) {
        if let Device::Android { serial, adb, .. } = self {
            let p = format!("tcp:{port}");
            let _ = Command::new(adb)
                .args(["-s", serial, "reverse", &p, &p])
                .stderr(Stdio::null())
                .status();
        }
    }

    /// Keeps the installed app under `dir` (`App.app`, `app.apk`), so the
    /// next proof with the same native files installs it without a build.
    fn keep_installed(&self, id: &str, dir: &Path) {
        if id.is_empty() {
            return;
        }
        let _ = std::fs::create_dir_all(dir);
        match self {
            Device::Ios { udid } => {
                let Ok(o) = Command::new("xcrun")
                    .args(["simctl", "get_app_container", udid, id, "app"])
                    .output()
                else {
                    return;
                };
                let from = String::from_utf8_lossy(&o.stdout).trim().to_string();
                if o.status.success() && !from.is_empty() {
                    let _ = Command::new("cp")
                        .arg("-R")
                        .arg(&from)
                        .arg(dir.join("App.app"))
                        .status();
                }
            }
            Device::Android { serial, adb, .. } => {
                let Ok(o) = Command::new(adb)
                    .args(["-s", serial, "shell", "pm", "path", id])
                    .output()
                else {
                    return;
                };
                let path = String::from_utf8_lossy(&o.stdout)
                    .lines()
                    .next()
                    .unwrap_or("")
                    .trim_start_matches("package:")
                    .trim()
                    .to_string();
                if !path.is_empty() {
                    let _ = Command::new(adb)
                        .args(["-s", serial, "pull", &path])
                        .arg(dir.join("app.apk"))
                        .stdout(Stdio::null())
                        .status();
                }
            }
        }
    }

    /// Installs a built app (`.app` folder or `.apk`).
    fn install(&self, r: &Runner, artifact: &Path, dir: &Path) -> Result<(), String> {
        let a = artifact.to_string_lossy().to_string();
        match self {
            Device::Ios { udid } => r
                .run(
                    r.command("xcrun", &["simctl", "install", udid, &a], dir),
                    Duration::from_secs(180),
                    "installing the app",
                )
                .map(|_| ()),
            Device::Android { serial, adb, .. } => r
                .run(
                    r.command(
                        &adb.to_string_lossy(),
                        &["-s", serial, "install", "-r", "-t", &a],
                        dir,
                    ),
                    Duration::from_secs(180),
                    "installing the app",
                )
                .map(|_| ()),
        }
    }
}

impl Drop for Device {
    fn drop(&mut self) {
        match self {
            Device::Ios { udid } => {
                let _ = Command::new("xcrun")
                    .args(["simctl", "shutdown", udid])
                    .stderr(Stdio::null())
                    .status();
                let _ = Command::new("xcrun")
                    .args(["simctl", "delete", udid])
                    .stderr(Stdio::null())
                    .status();
            }
            Device::Android {
                serial,
                name,
                emulator,
                adb,
            } => {
                let _ = Command::new(&*adb)
                    .args(["-s", serial, "emu", "kill"])
                    .stderr(Stdio::null())
                    .status();
                if let Some(c) = emulator.as_mut() {
                    let until = Instant::now() + Duration::from_secs(20);
                    while Instant::now() < until {
                        if let Ok(Some(_)) = c.try_wait() {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(250));
                    }
                    let _ = c.kill();
                    let _ = c.wait();
                }
                let _ = name;
            }
        }
    }
}

// ── building ─────────────────────────────────────────────────────────────

/// The lockfile install for a Node app, when its packages aren't there.
pub fn install_command(dir: &Path) -> Option<Vec<&'static str>> {
    if !dir.join("package.json").is_file() || dir.join("node_modules").is_dir() {
        return None;
    }
    Some(if dir.join("pnpm-lock.yaml").is_file() {
        vec!["pnpm", "install", "--frozen-lockfile"]
    } else if dir.join("yarn.lock").is_file() {
        vec!["yarn", "install", "--frozen-lockfile"]
    } else if dir.join("bun.lockb").is_file() || dir.join("bun.lock").is_file() {
        vec!["bun", "install", "--frozen-lockfile"]
    } else if dir.join("package-lock.json").is_file() {
        vec!["npm", "ci", "--no-audit", "--no-fund"]
    } else {
        vec!["npm", "install", "--no-audit", "--no-fund"]
    })
}

/// The base uses the change's installed packages when both sides ask for
/// the same ones (the same `package.json` and lockfile): no second install.
/// Answers whether it does.
pub fn share_packages(head: &Path, side: &Path) -> bool {
    if head == side || side.join("node_modules").exists() || !head.join("node_modules").is_dir() {
        return false;
    }
    let same = |f: &str| std::fs::read(head.join(f)).ok() == std::fs::read(side.join(f)).ok();
    let files = [
        "package.json",
        "package-lock.json",
        "yarn.lock",
        "pnpm-lock.yaml",
        "bun.lock",
        "bun.lockb",
    ];
    if !files.iter().all(|f| same(f)) {
        return false;
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(head.join("node_modules"), side.join("node_modules")).is_ok()
    }
    #[cfg(not(unix))]
    {
        false
    }
}

/// How `stack` is built and put on the device for `p`: either a command
/// that builds, installs and opens it itself, or a build command and where
/// its app ends up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Build {
    /// Builds, installs and opens the app on the device itself.
    Installs(Vec<String>),
    /// Builds; the app is the first match of `found` under the folder.
    Then { cmd: Vec<String>, found: String },
}

/// The build for `app` on `p`, for the device `device` (a simulator's
/// UDID, an emulator's serial).
pub fn build_for(app: &App, p: Platform, device: &str, derived: &Path, eas: bool) -> Option<Build> {
    let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
    Some(match (app.stack(), p) {
        // A debug build: its JavaScript comes from Metro, started for each
        // side, so a change to the JavaScript alone needs no new build.
        (Stack::Expo, Platform::Ios) if !app.eas_profile.is_empty() && eas => Build::Then {
            cmd: s(&[
                "npx",
                "eas-cli",
                "build",
                "--local",
                "--non-interactive",
                "--platform",
                "ios",
                "--profile",
                &app.eas_profile,
                "--output",
                &derived.join("build.tar.gz").to_string_lossy(),
            ]),
            found: format!("{}/*.app", derived.to_string_lossy()),
        },
        (Stack::Expo, Platform::Android) if !app.eas_profile.is_empty() && eas => Build::Then {
            cmd: s(&[
                "npx",
                "eas-cli",
                "build",
                "--local",
                "--non-interactive",
                "--platform",
                "android",
                "--profile",
                &app.eas_profile,
                "--output",
                &derived.join("app.apk").to_string_lossy(),
            ]),
            found: format!("{}/app.apk", derived.to_string_lossy()),
        },
        (Stack::Expo, Platform::Ios) => Build::Installs(s(&[
            "npx",
            "expo",
            "run:ios",
            "--configuration",
            "Debug",
            "--no-bundler",
            "--device",
            device,
        ])),
        (Stack::Expo, Platform::Android) => Build::Installs(s(&[
            "npx",
            "expo",
            "run:android",
            "--variant",
            "debug",
            "--no-bundler",
            "--device",
            device,
        ])),
        (Stack::ReactNative, Platform::Ios) => Build::Installs(s(&[
            "npx",
            "react-native",
            "run-ios",
            "--mode",
            "Release",
            "--udid",
            device,
            "--no-packager",
        ])),
        (Stack::ReactNative, Platform::Android) => Build::Installs(s(&[
            "npx",
            "react-native",
            "run-android",
            "--mode",
            "release",
            "--deviceId",
            device,
            "--no-packager",
        ])),
        (Stack::Flutter, Platform::Ios) => Build::Then {
            cmd: s(&["flutter", "build", "ios", "--simulator", "--debug"]),
            found: "build/ios/iphonesimulator/*.app".into(),
        },
        (Stack::Flutter, Platform::Android) => Build::Then {
            cmd: s(&["flutter", "build", "apk", "--debug"]),
            found: "build/app/outputs/flutter-apk/app-debug.apk".into(),
        },
        (Stack::Xcode, Platform::Ios) => {
            let proj = Path::new(&app.xcode);
            let scheme = proj.file_stem()?.to_string_lossy().to_string();
            let rel = proj
                .strip_prefix(&app.dir)
                .unwrap_or(proj)
                .to_string_lossy()
                .to_string();
            let flag = if app.xcode.ends_with(".xcworkspace") {
                "-workspace"
            } else {
                "-project"
            };
            let dd = derived.to_string_lossy().to_string();
            Build::Then {
                cmd: vec![
                    "xcodebuild".into(),
                    flag.into(),
                    rel,
                    "-scheme".into(),
                    scheme,
                    "-sdk".into(),
                    "iphonesimulator".into(),
                    "-configuration".into(),
                    "Debug".into(),
                    "-destination".into(),
                    format!("id={device}"),
                    "-derivedDataPath".into(),
                    dd.clone(),
                    "CODE_SIGNING_ALLOWED=NO".into(),
                    "build".into(),
                ],
                found: format!("{dd}/Build/Products/Debug-iphonesimulator/*.app"),
            }
        }
        (Stack::Gradle, Platform::Android) => Build::Then {
            cmd: s(&["./gradlew", "assembleDebug", "--console=plain"]),
            found: "app/build/outputs/apk/debug/*.apk".into(),
        },
        _ => return None,
    })
}

/// Metro's port on the Mac (the debug build's default).
pub const METRO_PORT: u16 = 8081;

/// A hash of the side's native inputs (`native::native_inputs`): the same
/// hash, the same native build. "" when they can't be read.
pub fn native_key(side_dir: &Path) -> String {
    use sha2::{Digest, Sha256};
    let Ok(list) = git::out(side_dir, &["ls-files", "--", "."]) else {
        return String::new();
    };
    let files: Vec<String> = list.lines().map(str::to_string).collect();
    let mut h = Sha256::new();
    for f in native::native_inputs(&files) {
        h.update(f.as_bytes());
        h.update(std::fs::read(side_dir.join(&f)).unwrap_or_default());
    }
    hex::encode(h.finalize())[..16].to_string()
}

/// A build kept under `dir`: `App.app` or `app.apk`.
fn kept_artifact(dir: &Path) -> Option<PathBuf> {
    ["App.app", "app.apk"]
        .iter()
        .map(|n| dir.join(n))
        .find(|p| p.exists())
}

/// Whether Metro answers on `port` within `limit`.
fn wait_metro(port: u16, limit: Duration) -> bool {
    use std::io::Write;
    let until = Instant::now() + limit;
    while Instant::now() < until {
        if let Ok(mut s) = std::net::TcpStream::connect(("127.0.0.1", port)) {
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            let _ = s.write_all(b"GET /status HTTP/1.0\r\nHost: localhost\r\n\r\n");
            let mut buf = String::new();
            let _ = s.read_to_string(&mut buf);
            if buf.contains("packager-status:running") {
                return true;
            }
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    false
}

/// Stops a server the proof started, and what it started.
fn stop_group(c: &mut Child) {
    // SAFETY: signals to a child this process started.
    unsafe {
        libc::kill(c.id() as i32, libc::SIGINT);
    }
    std::thread::sleep(Duration::from_millis(800));
    let _ = c.kill();
    let _ = c.wait();
}

/// The first path matching `pattern` (one `*` in its last part at most),
/// relative to `dir` unless absolute.
pub fn find_artifact(dir: &Path, pattern: &str) -> Option<PathBuf> {
    let full = if Path::new(pattern).is_absolute() {
        PathBuf::from(pattern)
    } else {
        dir.join(pattern)
    };
    let parent = full.parent()?;
    let name = full.file_name()?.to_string_lossy().to_string();
    match name.split_once('*') {
        None => full.exists().then_some(full),
        Some((pre, post)) => {
            let mut v: Vec<PathBuf> = std::fs::read_dir(parent)
                .ok()?
                .flatten()
                .map(|e| e.path())
                .filter(|p| {
                    let n = p
                        .file_name()
                        .map(|n| n.to_string_lossy().to_string())
                        .unwrap_or_default();
                    n.starts_with(pre) && n.ends_with(post)
                })
                .collect();
            v.sort();
            v.into_iter().next()
        }
    }
}

// ── the session ──────────────────────────────────────────────────────────

/// A proof the round ran: its folder (`results.json`, `media/`) and what
/// it was of.
#[derive(Debug, Clone)]
pub struct Proof {
    pub platform: Platform,
    pub dir: PathBuf,
    pub results: Value,
}

/// The round's native proof.
pub struct Session {
    worktree: PathBuf,
    scratch: PathBuf,
    base_sha: String,
    pub app: App,
    pub tools: Toolchain,
    /// Values CoderHelm holds for the repository, looked for in every frame.
    held: Vec<String>,
    runs: u32,
    last: Option<Proof>,
}

/// The repository's tracked files and a reader for them, for [`native::detect`].
pub fn detect_in(worktree: &Path) -> Option<App> {
    let files: Vec<String> = git::out(worktree, &["ls-files"])
        .ok()?
        .lines()
        .map(str::to_string)
        .collect();
    let read = |p: &str| -> Option<String> {
        let path = worktree.join(p);
        let meta = std::fs::metadata(&path).ok()?;
        (meta.len() <= 2 * 1024 * 1024)
            .then(|| std::fs::read_to_string(&path).ok())
            .flatten()
    };
    native::detect(&files, &read)
}

impl Session {
    /// The round's native proof, when its repository holds a native app.
    pub fn new(
        worktree: &Path,
        scratch: &Path,
        base_sha: &str,
        held: Vec<String>,
    ) -> Option<Session> {
        let app = detect_in(worktree)?;
        Some(Session {
            worktree: worktree.to_path_buf(),
            scratch: scratch.to_path_buf(),
            base_sha: base_sha.to_string(),
            app,
            tools: probe_cached(),
            held,
            runs: 0,
            last: None,
        })
    }

    /// For tests: a session with a given app and tools.
    pub fn with(
        worktree: &Path,
        scratch: &Path,
        base_sha: &str,
        app: App,
        tools: Toolchain,
    ) -> Session {
        Session {
            worktree: worktree.to_path_buf(),
            scratch: scratch.to_path_buf(),
            base_sha: base_sha.to_string(),
            app,
            tools,
            held: Vec::new(),
            runs: 0,
            last: None,
        }
    }

    /// The last proof the round ran.
    pub fn last(&self) -> Option<&Proof> {
        self.last.as_ref()
    }

    /// What the round's prompt says about the proof.
    pub fn prompt(&self) -> String {
        let tools: Vec<String> = self
            .tool_list()
            .iter()
            .filter_map(|t| t["name"].as_str().map(|n| format!("`{n}`")))
            .collect();
        let mut p = format!(
            "\nThis repository holds {}. Once the change works, show each acceptance criterion a person can see with {} (the coderhelm server's tools): give one scenario per criterion, and fix what fails on the head before you finish. The runner builds both sides, runs them on this Mac and keeps the frames; you never drive the simulator yourself.\n",
            self.app.line(),
            tools.join(" or ")
        );
        for p_ in self.app.platforms.iter() {
            let miss = self.tools.missing(*p_, self.app.stack());
            if !miss.is_empty() {
                let what: Vec<String> = miss.into_iter().map(|m| m.what).collect();
                p.push_str(&format!(
                    "- This Mac lacks {} for {}: that proof will say \"not verified\"; don't try to install it.\n",
                    what.join(", "),
                    p_.words()
                ));
            }
        }
        p
    }

    /// The tools, one per platform the app has.
    pub fn tool_list(&self) -> Vec<Value> {
        let platforms: Vec<Platform> = if self.app.stack() == Stack::MacApp {
            vec![Platform::Desktop]
        } else {
            self.app.platforms.clone()
        };
        platforms
            .into_iter()
            .map(|p| {
                let on = match p {
                    Platform::Ios => "a new iOS simulator",
                    Platform::Android => "a new Android emulator",
                    Platform::Desktop => "the app's own window",
                };
                json!({
                    "name": p.tool(),
                    "description": format!(
                        "Show each acceptance criterion working in the {} app: the runner builds the change and the base with the repository's own tools, clicks through each scenario on {on}, and keeps a frame after every assertion and a video, redacted on this Mac. Give one scenario per criterion a person can see (3 to 12 steps; the first opens a screen with `goto` and a path; elements found only by their accessible name, label, text or placeholder). It answers what passed and failed on each side. At most {RUNS_MAX} runs a round.",
                        p.words()
                    ),
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "scenarios": {
                                "type": "array",
                                "maxItems": SCENARIOS_MAX,
                                "items": {
                                    "type": "object",
                                    "properties": {
                                        "criterion": {"type": "string"},
                                        "page": {"type": "string"},
                                        "steps": {"type": "array", "items": {"type": "object"}}
                                    },
                                    "required": ["criterion", "steps"]
                                }
                            }
                        },
                        "required": ["scenarios"]
                    }
                })
            })
            .collect()
    }

    /// Answers one of the tools: `(text, is_error)`.
    pub fn call(&mut self, name: &str, args: &Value) -> (String, bool) {
        let Some(p) = Platform::from_tool(name) else {
            return ("That tool isn't available to this run.".into(), true);
        };
        if self.runs >= RUNS_MAX {
            return (
                format!("This round has run the proof {RUNS_MAX} times already."),
                true,
            );
        }
        let scenarios: Vec<Value> = args["scenarios"].as_array().cloned().unwrap_or_default();
        if scenarios.is_empty() {
            return ("Give at least one scenario.".into(), true);
        }
        self.runs += 1;
        let proof = self.prove(p, &scenarios);
        let text = summary(&proof.results, p);
        self.last = Some(proof);
        (text, false)
    }

    fn proof_dir(&self) -> PathBuf {
        self.scratch.join(format!("proof-{}", self.runs))
    }

    /// Runs the proof of `scenarios` on `p` on both sides.
    pub fn prove(&mut self, p: Platform, scenarios: &[Value]) -> Proof {
        let dir = self.proof_dir();
        home::remove(&dir);
        let _ = std::fs::create_dir_all(dir.join("media"));
        let scenarios: Vec<Value> = scenarios.iter().take(SCENARIOS_MAX).cloned().collect();
        let started = Instant::now();
        let not_run = |why: &str| -> Value {
            let legs: Vec<Value> = scenarios
                .iter()
                .map(|s| {
                    json!({"criterion": s["criterion"], "sides": {
                        "head": {"ran": false, "why": why, "assertions": []},
                        "base": {"ran": false, "why": why, "assertions": []}
                    }})
                })
                .collect();
            json!({
                "sides": {
                    "head": {"how": "none", "why": why, "local": ""},
                    "base": {"how": "none", "why": why, "local": ""}
                },
                "scenarios": legs, "cut": [], "dropped": [], "secs": 0, "error": ""
            })
        };
        let finish = |results: Value| -> Proof {
            let _ = home::write_private(
                &dir.join("results.json"),
                serde_json::to_string_pretty(&results)
                    .unwrap_or_default()
                    .as_bytes(),
            );
            Proof {
                platform: p,
                dir: dir.clone(),
                results,
            }
        };
        if self.app.stack() == Stack::MacApp {
            return finish(not_run(native::MAC_APP));
        }
        if !self.app.platforms.contains(&p) {
            return finish(not_run(&format!(
                "{} has no {} app",
                self.app.line(),
                p.words()
            )));
        }
        let missing = self.tools.missing(p, self.app.stack());
        if !missing.is_empty() {
            let what: Vec<String> = missing.iter().map(|m| m.what.clone()).collect();
            return finish(not_run(&format!(
                "this Mac doesn't have {} for the {} proof",
                what.join(", "),
                p.words()
            )));
        }
        // The base, beside the change.
        let base_dir = self.scratch.join("base");
        let _ = git::out(
            &self.worktree,
            &["worktree", "remove", "--force", &base_dir.to_string_lossy()],
        );
        home::remove(&base_dir);
        let base_ok = git::out(
            &self.worktree,
            &[
                "worktree",
                "add",
                "--detach",
                "--force",
                &base_dir.to_string_lossy(),
                &self.base_sha,
            ],
        )
        .is_ok();
        let sides: Vec<(&str, PathBuf, String)> = vec![
            ("head", self.worktree.join(&self.app.dir), String::new()),
            (
                "base",
                base_dir.join(&self.app.dir),
                if base_ok {
                    String::new()
                } else {
                    "the base couldn't be checked out".into()
                },
            ),
        ];
        let avd_home = self.scratch.join("avd");
        let _ = std::fs::create_dir_all(&avd_home);
        let env: Vec<(String, String)> = std::env::vars().collect();
        let r = Runner {
            env: env_for(&env, &avd_home),
            log: dir.join("build.log"),
        };
        let mut results = match p {
            Platform::Desktop => self.desktop(&r, &dir, &sides, &scenarios),
            _ => self.mobile(&r, p, &dir, &sides, &scenarios),
        };
        let _ = git::out(
            &self.worktree,
            &["worktree", "remove", "--force", &base_dir.to_string_lossy()],
        );
        home::remove(&base_dir);
        home::remove(&avd_home);
        // The scenarios as given, beside their results, so the server reads
        // the steps in words.
        if let Some(scs) = results["scenarios"].as_array_mut() {
            for (r, given) in scs.iter_mut().zip(scenarios.iter()) {
                r["page"] = given["page"].clone();
                r["steps"] = given["steps"].clone();
            }
        }
        // Redaction, before anything is kept.
        let dropped = redact(&mut results, &dir.join("media"), &self.held);
        if let Some(d) = results["dropped"].as_array_mut() {
            d.extend(dropped.into_iter().map(Value::String));
        } else {
            results["dropped"] = json!(dropped);
        }
        results["secs"] = json!(started.elapsed().as_secs_f32());
        finish(results)
    }

    fn mobile(
        &self,
        r: &Runner,
        p: Platform,
        dir: &Path,
        sides: &[(&str, PathBuf, String)],
        scenarios: &[Value],
    ) -> Value {
        let mut out =
            json!({"sides": {}, "scenarios": [], "cut": [], "dropped": [], "secs": 0, "error": ""});
        // The flows, the same for both sides.
        let id = self.app.id_for(p).to_string();
        // A development client opens Metro's bundle by its link first.
        let first = if self.app.dev_client && !self.app.scheme.is_empty() {
            native::dev_client_link(&self.app.scheme, METRO_PORT)
        } else {
            String::new()
        };
        let flows: Vec<Result<Flow, String>> = scenarios
            .iter()
            .map(|s| native::maestro_flow_with(s, &id, &self.app.scheme, p, &first))
            .collect();
        let device = match p {
            Platform::Ios => Device::ios(r, &self.scratch),
            _ => match sdk_root().zip(native::pick_image(
                &self.tools.android_images,
                cfg!(target_arch = "aarch64"),
            )) {
                Some((sdk, image)) => Device::android(r, &self.scratch, &sdk, &image),
                None => Err("no Android system image for this Mac's processor".into()),
            },
        };
        let device = match device {
            Ok(d) => d,
            Err(why) => {
                let why = why.to_string();
                for (name, _, _) in sides {
                    out["sides"][*name] = json!({"how": "none", "why": why, "local": ""});
                }
                out["scenarios"] = json!(scenarios
                    .iter()
                    .map(|s| json!({"criterion": s["criterion"], "sides": {
                        "head": {"ran": false, "why": why, "assertions": []},
                        "base": {"ran": false, "why": why, "assertions": []}}}))
                    .collect::<Vec<_>>());
                return out;
            }
        };
        let mut legs: Vec<serde_json::Map<String, Value>> =
            vec![serde_json::Map::new(); scenarios.len()];
        for (name, side_dir, why0) in sides {
            let built = if !why0.is_empty() {
                Err(why0.clone())
            } else {
                self.build_and_install(r, p, side_dir, &device)
            };
            let (built, mut metro) = match built {
                Ok(m) => (Ok(()), m),
                Err(e) => (Err(e), None),
            };
            let how = if built.is_ok() { p.how() } else { "none" };
            let why = built.as_ref().err().cloned().unwrap_or_default();
            out["sides"][*name] =
                json!({"how": how, "why": why, "local": self.app.stack().words()});
            for (i, flow) in flows.iter().enumerate() {
                let prefix = format!("s{i}/{name}");
                let leg_dir = dir.join("media").join(&prefix);
                let _ = std::fs::create_dir_all(&leg_dir);
                let leg = match (flow, &built) {
                    (Err(e), _) => {
                        json!({"ran": false, "why": format!("the scenario can't run in an app: {e}"), "assertions": []})
                    }
                    (_, Err(w)) => json!({"ran": false, "why": w, "assertions": []}),
                    (Ok(f), Ok(())) => run_flow(&device, f, &leg_dir, &prefix),
                };
                legs[i].insert(name.to_string(), leg);
            }
            if let Some(m) = metro.as_mut() {
                stop_group(m);
            }
        }
        drop(device);
        out["scenarios"] = json!(scenarios
            .iter()
            .zip(legs)
            .map(|(s, l)| json!({"criterion": s["criterion"], "sides": l}))
            .collect::<Vec<_>>());
        out
    }

    /// Builds (or takes the build kept for the same native files) and
    /// installs the side's app; for Expo and React Native, starts Metro on
    /// the side's JavaScript. Answers Metro, to stop after the side.
    fn build_and_install(
        &self,
        r: &Runner,
        p: Platform,
        side_dir: &Path,
        device: &Device,
    ) -> Result<Option<Child>, String> {
        if let Some(cmd) = install_command(side_dir) {
            r.run(
                r.command(cmd[0], &cmd[1..], side_dir),
                INSTALL_LIMIT,
                "installing the app's packages",
            )?;
        }
        let js = matches!(self.app.stack(), Stack::Expo | Stack::ReactNative);
        let key = native_key(side_dir);
        let kept = home::root()
            .join("cache")
            .join("native")
            .join(p.how())
            .join(&key);
        let kept_app = kept_artifact(&kept);
        match kept_app.filter(|_| js && !key.is_empty()) {
            // Only the JavaScript changed since this build: install it again.
            Some(a) => device.install(r, &a, side_dir)?,
            None => {
                let derived = self.scratch.join(format!("derived-{key}"));
                let _ = std::fs::create_dir_all(&derived);
                match build_for(
                    &self.app,
                    p,
                    device.id(),
                    &derived,
                    !self.tools.eas.is_empty(),
                ) {
                    None => {
                        return Err(format!(
                            "{} apps aren't built for {} yet",
                            self.app.stack().words(),
                            p.words()
                        ))
                    }
                    Some(Build::Installs(cmd)) => {
                        let args: Vec<&str> = cmd[1..].iter().map(String::as_str).collect();
                        r.run(
                            r.command(&cmd[0], &args, side_dir),
                            BUILD_LIMIT,
                            "building the app",
                        )?;
                    }
                    Some(Build::Then { cmd, found }) => {
                        let args: Vec<&str> = cmd[1..].iter().map(String::as_str).collect();
                        r.run(
                            r.command(&cmd[0], &args, side_dir),
                            BUILD_LIMIT,
                            "building the app",
                        )?;
                        let tgz = derived.join("build.tar.gz");
                        if tgz.is_file() {
                            let _ = Command::new("tar")
                                .arg("-xzf")
                                .arg(&tgz)
                                .arg("-C")
                                .arg(&derived)
                                .status();
                        }
                        let artifact = find_artifact(side_dir, &found)
                            .ok_or_else(|| format!("the build left no app at {found}"))?;
                        device.install(r, &artifact, side_dir)?;
                    }
                }
                if js && !key.is_empty() {
                    device.keep_installed(self.app.id_for(p), &kept);
                }
            }
        }
        if !js {
            return Ok(None);
        }
        device.reverse(METRO_PORT);
        let metro = if self.app.stack() == Stack::Expo {
            r.spawn(r.command(
                "npx",
                &["expo", "start", "--port", &METRO_PORT.to_string()],
                side_dir,
            ))
        } else {
            r.spawn(r.command(
                "npx",
                &["react-native", "start", "--port", &METRO_PORT.to_string()],
                side_dir,
            ))
        };
        if !wait_metro(METRO_PORT, Duration::from_secs(120)) {
            if let Some(mut m) = metro {
                let _ = m.kill();
                let _ = m.wait();
            }
            return Err("Metro didn't start for the app's JavaScript".into());
        }
        Ok(metro)
    }

    fn desktop(
        &self,
        r: &Runner,
        dir: &Path,
        sides: &[(&str, PathBuf, String)],
        scenarios: &[Value],
    ) -> Value {
        let tools = home::root().join("tools").join("desktop-proof");
        let mut why_all = String::new();
        if let Err(e) = ensure_driver(r, &tools) {
            why_all = format!("the desktop driver couldn't be set up ({e})");
        }
        let mut cfg_sides = Vec::new();
        for (name, side_dir, why0) in sides {
            let mut why = why0.clone();
            if why.is_empty() && why_all.is_empty() {
                share_packages(&self.worktree.join(&self.app.dir), side_dir);
                if let Some(cmd) = install_command(side_dir) {
                    if let Err(e) = r.run(
                        r.command(cmd[0], &cmd[1..], side_dir),
                        INSTALL_LIMIT,
                        "installing the app's packages",
                    ) {
                        why = e;
                    }
                }
            }
            if why.is_empty() && why_all.is_empty() {
                let pkg: Value = std::fs::read_to_string(side_dir.join("package.json"))
                    .ok()
                    .and_then(|t| serde_json::from_str(&t).ok())
                    .unwrap_or(Value::Null);
                if pkg["scripts"]["build"].is_string() {
                    if let Err(e) = r.run(
                        r.command("npm", &["run", "build"], side_dir),
                        BUILD_LIMIT,
                        "building the app",
                    ) {
                        why = e;
                    }
                }
            }
            let entry = if why.is_empty() && why_all.is_empty() {
                let pkg: Value = std::fs::read_to_string(side_dir.join("package.json"))
                    .ok()
                    .and_then(|t| serde_json::from_str(&t).ok())
                    .unwrap_or(Value::Null);
                let main = pkg["main"].as_str().unwrap_or(".").to_string();
                side_dir.join(main).to_string_lossy().to_string()
            } else {
                String::new()
            };
            cfg_sides.push(json!({
                "name": name, "dir": side_dir.to_string_lossy(), "entry": entry,
                "why": if why_all.is_empty() { why } else { why_all.clone() },
            }));
        }
        let cfg = json!({
            "scenarios": scenarios,
            "sides": cfg_sides,
            "masks": ["input[type=\"password\" i]", "[data-private]"],
            "budget": {"side_ms": SIDE_LIMIT.as_millis() as u64, "total_ms": DESKTOP_LIMIT.as_millis() as u64, "step_ms": 10_000},
            "size": [1280, 800],
        });
        let work = dir.join("driver");
        let _ = std::fs::create_dir_all(&work);
        let _ = std::fs::write(work.join("config.json"), cfg.to_string());
        let _ = std::fs::write(work.join("electron.mjs"), ELECTRON_DRIVER);
        let _ = std::fs::write(work.join("package.json"), "{\"type\":\"module\"}");
        #[cfg(unix)]
        {
            let _ =
                std::os::unix::fs::symlink(tools.join("node_modules"), work.join("node_modules"));
        }
        // Playwright's own video encoder, kept beside the driver's packages.
        let mut driver = r.command("node", &["electron.mjs"], &work);
        driver.env("PLAYWRIGHT_BROWSERS_PATH", tools.join("browsers"));
        let ran = r.run(
            driver,
            DESKTOP_LIMIT + Duration::from_secs(60),
            "the desktop driver",
        );
        let mut results: Value = std::fs::read_to_string(work.join("results.json"))
            .ok()
            .and_then(|t| serde_json::from_str(&t).ok())
            .unwrap_or_else(|| json!({"error": ran.err().unwrap_or_else(|| "the driver wrote no results".into()), "scenarios": [], "sides": {}}));
        // The media, beside the results.
        let from = work.join("media");
        if from.is_dir() {
            let to = dir.join("media");
            home::remove(&to);
            let _ = std::fs::rename(&from, &to);
        }
        if results["cut"].is_null() {
            results["cut"] = json!([]);
        }
        results
    }
}

/// Installs CoderHelm's pinned Playwright and video encoder for the
/// desktop driver, once per version.
fn ensure_driver(r: &Runner, tools: &Path) -> Result<(), String> {
    let marker = tools.join(format!(".ready-{}-ffmpeg", native::PLAYWRIGHT));
    if marker.is_file() {
        return Ok(());
    }
    std::fs::create_dir_all(tools).map_err(|e| e.to_string())?;
    let _ = std::fs::write(tools.join("package.json"), "{\"private\":true}");
    let pw = format!("playwright@{}", native::PLAYWRIGHT);
    r.run(
        r.command(
            "npm",
            &[
                "i",
                "--no-save",
                "--no-audit",
                "--no-fund",
                &pw,
                native::FFMPEG,
            ],
            tools,
        ),
        INSTALL_LIMIT,
        "installing the desktop driver",
    )?;
    // Playwright records a window's video with its own encoder: without it
    // the Electron launch never reports a window.
    let mut ff = r.command("npx", &["playwright", "install", "ffmpeg"], tools);
    ff.env("PLAYWRIGHT_BROWSERS_PATH", tools.join("browsers"));
    r.run(ff, INSTALL_LIMIT, "installing the video recorder")?;
    let _ = std::fs::write(marker, b"");
    Ok(())
}

/// One flow on the device: recorded, a frame after each assertion, and a
/// frame where it stopped.
fn run_flow(device: &Device, f: &Flow, leg_dir: &Path, prefix: &str) -> Value {
    let started = Instant::now();
    let Some(maestro) = maestro_bin() else {
        return json!({"ran": false, "why": "Maestro isn't installed", "assertions": []});
    };
    let flow_file = leg_dir.join("flow.yaml");
    if std::fs::write(&flow_file, &f.yaml).is_err() {
        return json!({"ran": false, "why": "the flow couldn't be written", "assertions": []});
    }
    let video = leg_dir.join("video.mp4");
    let rec = device.record(&video);
    let mut c = Command::new(&maestro);
    c.args(["--device", device.id(), "test", "--no-ansi"])
        .arg(&flow_file)
        .current_dir(leg_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let (ok, output) = match c.spawn() {
        Err(e) => (false, format!("Maestro didn't start ({e})")),
        Ok(mut child) => {
            let mut so = child.stdout.take();
            let mut se = child.stderr.take();
            let t = std::thread::spawn(move || {
                let mut s = String::new();
                if let Some(o) = so.as_mut() {
                    let _ = o.read_to_string(&mut s);
                }
                if let Some(e) = se.as_mut() {
                    let _ = e.read_to_string(&mut s);
                }
                s
            });
            let until = Instant::now() + SIDE_LIMIT;
            let st = loop {
                match child.try_wait() {
                    Ok(Some(s)) => break Some(s),
                    Ok(None) if Instant::now() < until => {
                        std::thread::sleep(Duration::from_millis(250))
                    }
                    _ => {
                        let _ = child.kill();
                        let _ = child.wait();
                        break None;
                    }
                }
            };
            let out = t.join().unwrap_or_default();
            match st {
                Some(s) => (s.success(), out),
                None => (
                    false,
                    format!(
                        "{out}\nthe scenario took longer than {} seconds",
                        SIDE_LIMIT.as_secs()
                    ),
                ),
            }
        }
    };
    let mut frames: Vec<String> = std::fs::read_dir(leg_dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| e.file_name().to_str().map(str::to_string))
        .filter(|n| n.ends_with(".png"))
        .collect();
    let error = if ok {
        String::new()
    } else {
        crate::secrets::scrub_text(&native::maestro_error(&output))
    };
    if !ok {
        // The frame where it stopped, for the first assertion without one.
        if let Some(i) = (0..f.assertions.len()).find(|i| {
            !f.skipped.iter().any(|(k, _)| k == i)
                && !frames.iter().any(|n| n == &format!("a{i}.png"))
        }) {
            let name = format!("a{i}-failed.png");
            if device.screenshot(&leg_dir.join(&name)) {
                frames.push(name);
            }
        }
    }
    let has_video = rec.map(|c| device.stop(c, &video)).unwrap_or(false);
    let video = if has_video {
        format!("{prefix}/video.mp4")
    } else {
        String::new()
    };
    let leg = native::read_leg(
        f,
        prefix,
        &native::LegRun {
            ran: true,
            why: &f.notes.join("; "),
            exit_ok: ok,
            frames: &frames,
            error: &error,
            video: &video,
            secs: started.elapsed().as_secs_f32(),
        },
    );
    let _ = std::fs::remove_file(&flow_file);
    leg
}

// ── redaction ────────────────────────────────────────────────────────────

/// The redaction helper, built from [`REDACT_SWIFT`] with the Mac's Swift
/// once per source (kept under the runner's tools folder).
pub fn redact_helper() -> Result<PathBuf, String> {
    if !cfg!(target_os = "macos") {
        return Err("the frames are read with macOS's own text recognition".into());
    }
    use sha2::{Digest, Sha256};
    let h = hex::encode(Sha256::digest(REDACT_SWIFT.as_bytes()));
    let dir = home::root().join("tools");
    let bin = dir.join(format!("redact-{}", &h[..12]));
    if bin.is_file() {
        return Ok(bin);
    }
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let src = dir.join(format!("redact-{}.swift", &h[..12]));
    std::fs::write(&src, REDACT_SWIFT).map_err(|e| e.to_string())?;
    let tmp = dir.join(format!("redact-{}.tmp", &h[..12]));
    let out = Command::new("swiftc")
        .args(["-O", "-o"])
        .arg(&tmp)
        .arg(&src)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| format!("Swift isn't there to build the redaction ({e})"))?;
    if !out.status.success() {
        return Err(format!(
            "the redaction couldn't be built: {}",
            last_line(&String::from_utf8_lossy(&out.stderr))
        ));
    }
    std::fs::rename(&tmp, &bin).map_err(|e| e.to_string())?;
    let _ = std::fs::remove_file(&src);
    Ok(bin)
}

/// The text lines of a frame, with their boxes.
fn ocr(helper: &Path, frame: &Path) -> Result<Vec<Value>, String> {
    let out = Command::new(helper)
        .arg("ocr")
        .arg(frame)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| format!("the text couldn't be read ({e})"))?;
    if !out.status.success() {
        return Err("the text couldn't be read".into());
    }
    serde_json::from_slice::<Vec<Value>>(&out.stdout)
        .map_err(|_| "the text couldn't be read".into())
}

/// The boxes of `lines` that hit, and the first reason.
pub fn hits(lines: &[Value], held: &[String]) -> (Vec<Value>, Option<String>) {
    let mut boxes = Vec::new();
    let mut why = None;
    for l in lines {
        if let Some(w) = native::hit(l["text"].as_str().unwrap_or(""), held) {
            boxes.push(json!({"x": l["x"], "y": l["y"], "w": l["w"], "h": l["h"]}));
            why.get_or_insert(w);
        }
    }
    (boxes, why)
}

/// Masks one frame where it shows what must not leave: `Err(why)` when
/// it must be dropped.
fn redact_frame(helper: &Path, frame: &Path, held: &[String]) -> Result<(), String> {
    let lines = ocr(helper, frame)?;
    let (boxes, why) = hits(&lines, held);
    let Some(why) = why else { return Ok(()) };
    let ok = Command::new(helper)
        .arg("mask")
        .arg(frame)
        .arg(frame)
        .arg(Value::Array(boxes).to_string())
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    if !ok {
        return Err(format!("{why} and couldn't be painted over"));
    }
    let again = ocr(helper, frame)?;
    match hits(&again, held).1 {
        None => Ok(()),
        Some(_) => Err(format!("{why} and still showed after painting over")),
    }
}

/// Reads a video a frame a second: `Err(why)` when one shows what must not
/// leave.
fn redact_video(helper: &Path, video: &Path, held: &[String], tmp: &Path) -> Result<(), String> {
    home::remove(tmp);
    std::fs::create_dir_all(tmp).map_err(|e| e.to_string())?;
    let ok = Command::new(helper)
        .arg("frames")
        .arg(video)
        .arg(VIDEO_EVERY.to_string())
        .arg(tmp)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    if !ok {
        home::remove(tmp);
        return Err("its frames couldn't be read".into());
    }
    let mut frames: Vec<PathBuf> = std::fs::read_dir(tmp)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .collect();
    frames.sort();
    let mut res = Ok(());
    for f in frames {
        match ocr(helper, &f) {
            Ok(lines) => {
                if let Some(why) = hits(&lines, held).1 {
                    res = Err(why);
                    break;
                }
            }
            Err(e) => {
                res = Err(e);
                break;
            }
        }
    }
    home::remove(tmp);
    res
}

/// Why a trace must not leave, or `None`: its text (every entry,
/// unzipped) shows a held value, an email address off the example domains
/// or a phone number. A trace that can't be read is dropped too.
fn trace_hit(trace: &Path, held: &[String]) -> Option<String> {
    let out = Command::new("unzip")
        .arg("-p")
        .arg(trace)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output();
    match out {
        Ok(o) if o.status.success() => {
            let text = String::from_utf8_lossy(&o.stdout);
            // Pictures inside are base64 or binary: read the lines that are text.
            text.lines()
                .filter(|l| l.len() < 20_000)
                .find_map(|l| native::hit(l, held))
        }
        _ => Some("it couldn't be read".into()),
    }
}

/// Redacts every frame and video the results name, in `media`; clears what
/// is dropped and returns a line for each.
pub fn redact(results: &mut Value, media: &Path, held: &[String]) -> Vec<String> {
    let mut dropped = Vec::new();
    let helper = redact_helper();
    let tmp = media.join(".frames");
    let Some(scs) = results["scenarios"].as_array_mut() else {
        return dropped;
    };
    for sc in scs.iter_mut() {
        let criterion = sc["criterion"].as_str().unwrap_or("").to_string();
        for side in ["head", "base"] {
            // Named the way a person reads it, never by its file.
            let where_ = format!("\"{criterion}\" on the {side}");
            let leg = &mut sc["sides"][side];
            if let Some(asserts) = leg["assertions"].as_array_mut() {
                for a in asserts.iter_mut() {
                    let says = a["says"].as_str().unwrap_or("").to_string();
                    for k in ["phone", "desktop", "desktop_full"] {
                        let Some(p) = a[k].as_str().filter(|p| !p.is_empty()).map(str::to_string)
                        else {
                            continue;
                        };
                        let file = media.join(&p);
                        let r = match &helper {
                            Err(e) => Err(format!("it couldn't be read ({e})")),
                            Ok(h) if !native::media_path_ok(&p) || !file.is_file() => {
                                let _ = h;
                                Err("it wasn't written".into())
                            }
                            Ok(h) => redact_frame(h, &file, held),
                        };
                        if let Err(why) = r {
                            let _ = std::fs::remove_file(&file);
                            a[k] = json!("");
                            dropped.push(format!("the frame of \"{says}\" ({where_}): {why}"));
                        }
                    }
                }
            }
            if let Some(p) = leg["trace"]
                .as_str()
                .filter(|p| !p.is_empty())
                .map(str::to_string)
            {
                if let Some(why) = trace_hit(&media.join(&p), held) {
                    let _ = std::fs::remove_file(media.join(&p));
                    leg["trace"] = json!("");
                    dropped.push(format!("the trace of {where_}: {why}"));
                }
            }
            if let Some(p) = leg["video"]
                .as_str()
                .filter(|p| !p.is_empty())
                .map(str::to_string)
            {
                let file = media.join(&p);
                let r = match &helper {
                    Err(e) => Err(format!("it couldn't be read ({e})")),
                    Ok(h) => redact_video(h, &file, held, &tmp),
                };
                if let Err(why) = r {
                    let _ = std::fs::remove_file(&file);
                    leg["video"] = json!("");
                    dropped.push(format!("the video of {where_}: {why}"));
                }
            }
        }
    }
    home::remove(&tmp);
    dropped
}

// ── what the tool answers ────────────────────────────────────────────────

/// What a proof came to, for Claude: each criterion on each side.
pub fn summary(results: &Value, p: Platform) -> String {
    let mut out = format!("{} proof:\n", p.words());
    let side_line = |name: &str| {
        let s = &results["sides"][name];
        let why = s["why"].as_str().unwrap_or("");
        if why.is_empty() {
            String::new()
        } else {
            format!("  {name}: {why}\n")
        }
    };
    if let Some(e) = results["error"].as_str().filter(|e| !e.is_empty()) {
        out.push_str(&format!("The driver stopped: {e}\n"));
    }
    out.push_str(&side_line("head"));
    out.push_str(&side_line("base"));
    for sc in results["scenarios"].as_array().into_iter().flatten() {
        out.push_str(&format!("- {}\n", sc["criterion"].as_str().unwrap_or("")));
        for side in ["head", "base"] {
            let leg = &sc["sides"][side];
            if !leg["ran"].as_bool().unwrap_or(false) {
                out.push_str(&format!(
                    "  {side}: not run ({})\n",
                    leg["why"].as_str().unwrap_or("")
                ));
                continue;
            }
            for a in leg["assertions"].as_array().into_iter().flatten() {
                let mark = match a["passed"].as_bool() {
                    Some(true) => "passed",
                    Some(false) => "FAILED",
                    None => "not run",
                };
                let err = a["error"].as_str().unwrap_or("");
                out.push_str(&format!(
                    "  {side}: {mark}: {}{}\n",
                    a["says"].as_str().unwrap_or(""),
                    if err.is_empty() {
                        String::new()
                    } else {
                        format!(" ({err})")
                    }
                ));
            }
        }
    }
    for d in results["dropped"].as_array().into_iter().flatten() {
        out.push_str(&format!(
            "Dropped by the redaction: {}\n",
            d.as_str().unwrap_or("")
        ));
    }
    out.push_str("The head should pass; where the base fails, the change shows. The runner keeps the frames and video and sends them with the round.\n");
    out
}

// ── sending ──────────────────────────────────────────────────────────────

/// The media of a proof, in posts of at most [`native::POST_MAX`]:
/// `(path, bytes)` each, the files over [`native::MEDIA_FILE_MAX`] left out
/// and named.
/// One post's media: `(path, bytes)` each.
pub type Batch = Vec<(String, Vec<u8>)>;

pub fn media_batches(proof: &Proof) -> (Vec<Batch>, Vec<String>) {
    let mut left_out = Vec::new();
    let mut batches: Vec<Batch> = vec![Vec::new()];
    let mut size = 0usize;
    let mut total = 0usize;
    for (n, p) in native::media_paths(&proof.results).into_iter().enumerate() {
        if !native::media_path_ok(&p) {
            continue;
        }
        let Ok(bytes) = std::fs::read(proof.dir.join("media").join(&p)) else {
            continue;
        };
        if bytes.len() > native::MEDIA_FILE_MAX {
            left_out.push(format!(
                "{p}: larger than {} MB",
                native::MEDIA_FILE_MAX / (1024 * 1024)
            ));
            continue;
        }
        if n >= native::ROUND_FILES_MAX || total + bytes.len() > native::ROUND_MEDIA_MAX {
            left_out.push(format!("{p}: the round's media was full"));
            continue;
        }
        if size + bytes.len() > native::POST_MAX && !batches.last().is_some_and(|b| b.is_empty()) {
            batches.push(Vec::new());
            size = 0;
        }
        size += bytes.len();
        total += bytes.len();
        if let Some(b) = batches.last_mut() {
            b.push((p, bytes));
        }
    }
    (batches, left_out)
}

/// The multipart body of one post: `meta` and the files.
pub fn post_body(meta: &ProofPost, files: &[(String, Vec<u8>)]) -> (String, Vec<u8>) {
    let boundary = format!("coderhelm-{}", hex::encode(rand::random::<[u8; 12]>()));
    let mut body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"meta\"\r\nContent-Type: application/json\r\n\r\n"
    )
    .into_bytes();
    body.extend_from_slice(&serde_json::to_vec(meta).unwrap_or_default());
    for (path, bytes) in files {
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
        body.extend_from_slice(
            format!("\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{path}\"\r\nContent-Type: {kind}\r\n\r\n").as_bytes(),
        );
        body.extend_from_slice(bytes);
    }
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    (format!("multipart/form-data; boundary={boundary}"), body)
}

/// Sends the round's last proof, bound to the round. Answers how many
/// posts went, or why none did.
#[allow(clippy::too_many_arguments)]
pub fn send(
    api: &crate::api::Api,
    dev: &str,
    run_id: &str,
    round: u32,
    epoch: u64,
    base_sha: &str,
    diff_hash: &str,
    app: &App,
    proof: &Proof,
) -> Result<u32, String> {
    let (batches, left_out) = media_batches(proof);
    let mut results = proof.results.clone();
    if !left_out.is_empty() {
        // Named, never dropped silently.
        let cut = results["cut"].as_array().cloned().unwrap_or_default();
        let mut cut = cut;
        cut.extend(
            left_out
                .into_iter()
                .map(|l| Value::String(format!("not sent: {l}"))),
        );
        results["cut"] = Value::Array(cut);
    }
    let parts = batches.len() as u32;
    for (i, files) in batches.iter().enumerate() {
        let meta = ProofPost {
            round,
            epoch,
            base_sha: base_sha.to_string(),
            diff_hash: diff_hash.to_string(),
            platform: proof.platform,
            app: app.clone(),
            results: results.clone(),
            part: i as u32 + 1,
            parts,
        };
        let (ct, body) = post_body(&meta, files);
        api.ui_proof(dev, run_id, &ct, body).map_err(|e| e.code())?;
    }
    Ok(parts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_proof_gets_no_token_and_its_own_emulator_folder() {
        let all = vec![
            ("PATH".to_string(), "/usr/bin".to_string()),
            ("HOME".into(), "/Users/fern".into()),
            ("GITHUB_TOKEN".into(), "ghp_secret".into()),
            ("CODERHELM_TOKEN".into(), "x".into()),
            ("ANDROID_HOME".into(), "/sdk".into()),
            ("LC_ALL".into(), "en_US.UTF-8".into()),
        ];
        let env = env_for(&all, Path::new("/tmp/round/avd"));
        let keys: Vec<&str> = env.iter().map(|(k, _)| k.as_str()).collect();
        assert!(
            keys.contains(&"PATH") && keys.contains(&"ANDROID_HOME") && keys.contains(&"LC_ALL")
        );
        assert!(!keys.contains(&"GITHUB_TOKEN") && !keys.contains(&"CODERHELM_TOKEN"));
        assert!(env.contains(&("ANDROID_AVD_HOME".into(), "/tmp/round/avd".into())));
        assert!(env.contains(&("CI".into(), "1".into())));
    }

    #[test]
    fn each_stack_builds_with_its_own_tools() {
        let expo = App {
            stack: Some(Stack::Expo),
            platforms: vec![Platform::Ios, Platform::Android],
            ..Default::default()
        };
        assert_eq!(
            build_for(&expo, Platform::Ios, "UDID-1", Path::new("/dd"), false),
            Some(Build::Installs(
                [
                    "npx",
                    "expo",
                    "run:ios",
                    "--configuration",
                    "Debug",
                    "--no-bundler",
                    "--device",
                    "UDID-1"
                ]
                .iter()
                .map(|s| s.to_string())
                .collect()
            ))
        );
        let x = App {
            stack: Some(Stack::Xcode),
            platforms: vec![Platform::Ios],
            xcode: "Fernway.xcodeproj".into(),
            ..Default::default()
        };
        match build_for(&x, Platform::Ios, "UDID-1", Path::new("/dd"), false).unwrap() {
            Build::Then { cmd, found } => {
                assert!(
                    cmd.contains(&"-project".to_string()) && cmd.contains(&"Fernway".to_string())
                );
                assert!(cmd.contains(&"id=UDID-1".to_string()));
                assert_eq!(found, "/dd/Build/Products/Debug-iphonesimulator/*.app");
            }
            other => panic!("{other:?}"),
        }
        // With a simulator profile and the EAS CLI: `eas build --local`.
        let eas = App {
            eas_profile: "sim".into(),
            ..expo.clone()
        };
        match build_for(&eas, Platform::Ios, "UDID-1", Path::new("/dd"), true).unwrap() {
            Build::Then { cmd, found } => {
                assert_eq!(cmd[..4], ["npx", "eas-cli", "build", "--local"]);
                assert!(cmd.contains(&"sim".to_string()));
                assert_eq!(found, "/dd/*.app");
            }
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            build_for(&eas, Platform::Ios, "U", Path::new("/dd"), false),
            Some(Build::Installs(_))
        ));
        let g = App {
            stack: Some(Stack::Gradle),
            platforms: vec![Platform::Android],
            ..Default::default()
        };
        assert!(matches!(
            build_for(
                &g,
                Platform::Android,
                "emulator-5560",
                Path::new("/dd"),
                false
            ),
            Some(Build::Then { .. })
        ));
        assert_eq!(
            build_for(&g, Platform::Ios, "x", Path::new("/dd"), false),
            None
        );
    }

    #[test]
    fn packages_install_from_the_lockfile_only_when_missing() {
        let d = std::env::temp_dir().join(format!("np-install-{}", rand::random::<u32>()));
        std::fs::create_dir_all(&d).unwrap();
        assert_eq!(install_command(&d), None);
        std::fs::write(d.join("package.json"), "{}").unwrap();
        std::fs::write(d.join("package-lock.json"), "{}").unwrap();
        assert_eq!(install_command(&d).unwrap()[..2], ["npm", "ci"]);
        std::fs::write(d.join("yarn.lock"), "").unwrap();
        assert_eq!(install_command(&d).unwrap()[0], "yarn");
        std::fs::create_dir_all(d.join("node_modules")).unwrap();
        assert_eq!(install_command(&d), None);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn the_base_shares_the_changes_packages_only_when_they_are_the_same() {
        let d = std::env::temp_dir().join(format!("np-share-{}", rand::random::<u32>()));
        let (head, base) = (d.join("head"), d.join("base"));
        std::fs::create_dir_all(head.join("node_modules/electron")).unwrap();
        std::fs::create_dir_all(&base).unwrap();
        std::fs::write(head.join("package.json"), "{\"a\":1}").unwrap();
        std::fs::write(base.join("package.json"), "{\"a\":2}").unwrap();
        assert!(!share_packages(&head, &base));
        std::fs::write(base.join("package.json"), "{\"a\":1}").unwrap();
        assert!(share_packages(&head, &base));
        assert!(base.join("node_modules/electron").is_dir());
        assert!(!share_packages(&head, &base));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn an_artifact_is_found_by_its_pattern() {
        let d = std::env::temp_dir().join(format!("np-art-{}", rand::random::<u32>()));
        std::fs::create_dir_all(d.join("app/build/outputs/apk/debug")).unwrap();
        std::fs::write(d.join("app/build/outputs/apk/debug/app-debug.apk"), "x").unwrap();
        assert_eq!(
            find_artifact(&d, "app/build/outputs/apk/debug/*.apk"),
            Some(d.join("app/build/outputs/apk/debug/app-debug.apk"))
        );
        assert_eq!(find_artifact(&d, "build/*.app"), None);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_mac_without_the_tools_says_what_is_missing_and_runs_nothing() {
        let d = std::env::temp_dir().join(format!("np-miss-{}", rand::random::<u32>()));
        std::fs::create_dir_all(&d).unwrap();
        let app = App {
            stack: Some(Stack::Expo),
            platforms: vec![Platform::Ios, Platform::Android],
            ios_id: "com.fernway.shop".into(),
            ..Default::default()
        };
        let mut s = Session::with(&d, &d.join("scratch"), "abc", app, Toolchain::default());
        let tools: Vec<String> = s
            .tool_list()
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(tools, vec!["ios_proof", "android_proof"]);
        let sc =
            json!({"scenarios": [{"criterion": "The cart shows one total line", "steps": []}]});
        let (text, err) = s.call("ios_proof", &sc);
        assert!(!err);
        assert!(text.contains("this Mac doesn't have Xcode"), "{text}");
        let p = s.last().unwrap();
        assert_eq!(p.results["scenarios"][0]["sides"]["head"]["ran"], false);
        assert!(p.dir.join("results.json").is_file());
        let (_, err) = s.call("desktop_proof", &sc);
        assert!(!err);
        assert!(s.last().unwrap().results["sides"]["head"]["why"]
            .as_str()
            .unwrap()
            .contains("has no desktop app"));
        let (text, err) = s.call("nothing", &sc);
        assert!(err && text.contains("isn't available"));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn setup_says_what_each_apps_proof_needs() {
        let expo = App {
            stack: Some(Stack::Expo),
            platforms: vec![Platform::Ios, Platform::Android],
            ..Default::default()
        };
        let electron = App {
            stack: Some(Stack::Electron),
            platforms: vec![Platform::Desktop],
            ..Default::default()
        };
        let t = Toolchain {
            node: "22.1.0".into(),
            ..Default::default()
        };
        let lines = setup_lines(&t, &[("fernway/mobile".into(), expo), ("fernway/desktop".into(), electron)]);
        assert!(lines[0].starts_with("App proof for fernway/mobile: iOS needs Xcode, an iOS simulator runtime, Maestro. To add it: Install Xcode"), "{lines:?}");
        assert!(lines[1].starts_with("App proof for fernway/mobile: Android needs the Android SDK"));
        assert_eq!(lines[2], "App proof for fernway/desktop: desktop ready.");
        assert!(setup_lines(&t, &[]).is_empty());
    }

    #[test]
    fn hits_name_the_boxes_to_paint_over() {
        let lines = vec![
            json!({"text": "Fernway", "x": 1, "y": 2, "w": 3, "h": 4}),
            json!({"text": "ana@fernway.shop", "x": 10, "y": 20, "w": 30, "h": 8}),
            json!({"text": "buyer@example.com", "x": 10, "y": 40, "w": 30, "h": 8}),
        ];
        let (boxes, why) = hits(&lines, &[]);
        assert_eq!(boxes, vec![json!({"x": 10, "y": 20, "w": 30, "h": 8})]);
        assert_eq!(why.as_deref(), Some("an email address showed"));
    }

    #[test]
    fn media_goes_in_posts_under_the_limit() {
        let d = std::env::temp_dir().join(format!("np-media-{}", rand::random::<u32>()));
        let m = d.join("media/s0/head");
        std::fs::create_dir_all(&m).unwrap();
        std::fs::write(m.join("a0.png"), vec![1u8; 3 * 1024 * 1024]).unwrap();
        std::fs::write(m.join("a1.png"), vec![1u8; 3 * 1024 * 1024]).unwrap();
        std::fs::write(m.join("a2.png"), vec![1u8; 3 * 1024 * 1024]).unwrap();
        std::fs::write(m.join("video.mp4"), vec![1u8; 6 * 1024 * 1024]).unwrap();
        let results = json!({"scenarios": [{"sides": {"head": {"assertions": [
            {"phone": "s0/head/a0.png"}, {"phone": "s0/head/a1.png"}, {"phone": "s0/head/a2.png"}],
            "video": "s0/head/video.mp4"}}}]});
        let proof = Proof {
            platform: Platform::Ios,
            dir: d.clone(),
            results,
        };
        let (batches, left) = media_batches(&proof);
        assert_eq!(
            batches.iter().map(|b| b.len()).collect::<Vec<_>>(),
            vec![1, 1, 1]
        );
        assert_eq!(left, vec!["s0/head/video.mp4: larger than 4 MB"]);
        let (ct, body) = post_body(
            &ProofPost {
                round: 1,
                epoch: 2,
                base_sha: "b".into(),
                diff_hash: "d".into(),
                platform: Platform::Ios,
                app: App::default(),
                results: json!({}),
                part: 1,
                parts: 1,
            },
            &batches[2],
        );
        assert!(ct.starts_with("multipart/form-data; boundary=coderhelm-"));
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("name=\"meta\""));
        assert!(text.contains("filename=\"s0/head/a2.png\""));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// The whole desktop proof on a fixture app, for a person to run on a
    /// Mac: `NATIVE_FIXTURE=<repo> NATIVE_BASE=<sha> NATIVE_OUT=<folder>
    /// cargo test -p coderhelm-runner --lib native_proof -- --ignored`
    /// under a temp `HOME` and `CODERHELM_HOME`.
    #[test]
    #[ignore]
    fn the_desktop_proof_runs_on_a_fixture() {
        let (Ok(repo), Ok(base), Ok(out)) = (
            std::env::var("NATIVE_FIXTURE"),
            std::env::var("NATIVE_BASE"),
            std::env::var("NATIVE_OUT"),
        ) else {
            return;
        };
        let repo = PathBuf::from(repo);
        let app = detect_in(&repo).expect("a native app in the fixture");
        let mut s =
            Session::new(&repo, Path::new(&out), &base, vec!["fw_live_8c1d2e".into()]).unwrap();
        assert_eq!(s.app, app);
        let scenarios: Value =
            serde_json::from_str(&std::env::var("NATIVE_SCENARIOS").unwrap()).unwrap();
        let tool = app.platforms[0].tool();
        let (text, err) = s.call(tool, &json!({ "scenarios": scenarios }));
        println!("{text}");
        assert!(!err);
        let p = s.last().unwrap();
        println!("{}", p.dir.display());
    }
}
