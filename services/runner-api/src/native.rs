//! UI proof for native apps: the same promise as the web's
//! (`common::ui_proof`), on an iOS simulator, an Android emulator or a
//! desktop (Electron) window.
//!
//! Each acceptance criterion's scenario (the same JSON form the web uses: a
//! page to open and 3 to 12 steps found through the accessibility tree) is
//! clicked through on the change and on the base, with a frame at the
//! device's size after each assertion, a short video, the same redaction,
//! and an honest "not verified" naming what is missing.
//!
//! This module is pure (no I/O) and shared by the runner, which runs the
//! proof on a person's Mac, and the server, which reads what came back:
//!
//! - [`detect`]: which native app a repository holds (Expo, React Native,
//!   Flutter, an Xcode project, a Gradle Android app, Electron, a macOS
//!   app), where, and for which platforms.
//! - [`Toolchain`]: what a Mac has (Xcode and a simulator runtime, the
//!   Android SDK with an emulator and a system image, Maestro, Node), read
//!   from the tools' own answers ([`parse_simctl_runtimes`],
//!   [`parse_system_images`], ...), and what is [`Toolchain::missing`] for a
//!   platform, in words a person can act on.
//! - [`maestro_flow`]: a scenario as a Maestro flow (the portable format
//!   the simulator and the emulator both run), with a frame taken after
//!   every assertion; [`read_leg`] reads what the run left.
//! - [`hit`]: the OCR rules a frame is masked or dropped by, the same as
//!   the web driver's.
//! - [`cloud`]: what a cloud run can use instead of a simulator: the
//!   repository's own screenshot tests, the team's own mobile CI job, or
//!   "not verified" with the way to a ready Mac.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// Where a native app runs for its proof.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Platform {
    /// An iOS simulator.
    Ios,
    /// An Android emulator.
    Android,
    /// A desktop window (Electron).
    Desktop,
}

impl Platform {
    pub fn words(self) -> &'static str {
        match self {
            Platform::Ios => "iOS",
            Platform::Android => "Android",
            Platform::Desktop => "desktop",
        }
    }

    /// The runner's tool that proves it.
    pub fn tool(self) -> &'static str {
        match self {
            Platform::Ios => "ios_proof",
            Platform::Android => "android_proof",
            Platform::Desktop => "desktop_proof",
        }
    }

    pub fn from_tool(name: &str) -> Option<Platform> {
        [Platform::Ios, Platform::Android, Platform::Desktop]
            .into_iter()
            .find(|p| p.tool() == name)
    }

    /// What the side is said to run on (`common::ui_proof::How`'s name).
    pub fn how(self) -> &'static str {
        match self {
            Platform::Ios => "simulator",
            Platform::Android => "emulator",
            Platform::Desktop => "desktop_app",
        }
    }
}

/// How the app is built.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Stack {
    Expo,
    ReactNative,
    Flutter,
    /// An Xcode project or workspace (Swift, SwiftUI, UIKit).
    Xcode,
    /// A Gradle Android app (Kotlin, Java, Compose).
    Gradle,
    Electron,
    /// A macOS app that isn't Electron: not proven yet.
    MacApp,
}

impl Stack {
    pub fn words(self) -> &'static str {
        match self {
            Stack::Expo => "Expo",
            Stack::ReactNative => "React Native",
            Stack::Flutter => "Flutter",
            Stack::Xcode => "Xcode",
            Stack::Gradle => "Gradle",
            Stack::Electron => "Electron",
            Stack::MacApp => "a macOS app",
        }
    }
}

/// A native app found in a repository.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct App {
    pub stack: Option<Stack>,
    /// Its folder in the repository ("" for the root).
    pub dir: String,
    pub platforms: Vec<Platform>,
    /// The iOS bundle id, when the project says it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ios_id: String,
    /// The Android application id, when the project says it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub android_id: String,
    /// The app's link scheme (`fernway`), for opening a screen by its path.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub scheme: String,
    /// The Xcode project or workspace (`ios/Fernway.xcworkspace`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub xcode: String,
    /// The Electron entry (`main.js`), from `package.json`'s `main`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub entry: String,
    /// Expo: the `eas.json` build profile that makes a simulator build
    /// (`ios.simulator`, or a development client), built locally with
    /// `eas build --local` when the Mac has the EAS CLI.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub eas_profile: String,
    /// Expo: the app has `expo-dev-client` (it opens Metro's bundle by a
    /// link, `<scheme>://expo-development-client/?url=...`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dev_client: bool,
    /// Expo: no native code of its own (no `ios`/`android` folders, no
    /// config plugins, no development client), so Expo Go can open it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub expo_go: bool,
}

impl App {
    pub fn stack(&self) -> Stack {
        self.stack.unwrap_or(Stack::MacApp)
    }

    /// The app id the proof launches on `p`.
    pub fn id_for(&self, p: Platform) -> &str {
        match p {
            Platform::Ios => &self.ios_id,
            Platform::Android => &self.android_id,
            Platform::Desktop => &self.entry,
        }
    }

    /// One line for the run page: "an Expo app (iOS and Android) in `mobile`".
    pub fn line(&self) -> String {
        let ps: Vec<&str> = self.platforms.iter().map(|p| p.words()).collect();
        let on = if ps.is_empty() {
            String::new()
        } else {
            format!(" ({})", ps.join(" and "))
        };
        let at = if self.dir.is_empty() {
            String::new()
        } else {
            format!(" in `{}`", self.dir)
        };
        let a = match self.stack() {
            Stack::Expo | Stack::Electron => "an",
            _ => "a",
        };
        match self.stack() {
            Stack::MacApp => format!("a macOS app{at}"),
            s => format!("{a} {} app{on}{at}", s.words()),
        }
    }
}

/// Folders an app is looked for in, besides the root.
pub const APP_DIRS: &[&str] = &[
    "mobile",
    "app",
    "apps/mobile",
    "apps/ios",
    "apps/android",
    "apps/desktop",
    "desktop",
    "ios",
    "android",
];

fn dir_of(path: &str) -> &str {
    path.rsplit_once('/').map(|(d, _)| d).unwrap_or("")
}

fn join(dir: &str, file: &str) -> String {
    if dir.is_empty() {
        file.to_string()
    } else {
        format!("{dir}/{file}")
    }
}

fn has_dep(pkg: &Value, name: &str) -> bool {
    ["dependencies", "devDependencies"]
        .iter()
        .any(|k| pkg[k].get(name).is_some())
}

/// The value of `key = "..."` or `key "..."` in a Gradle file.
fn gradle_value(text: &str, key: &str) -> String {
    for line in text.lines() {
        let l = line.trim();
        if l.starts_with("//") {
            continue;
        }
        if let Some(rest) = l.find(key).map(|i| &l[i + key.len()..]) {
            let rest = rest.trim_start_matches([' ', '=', '\t']);
            if let Some(v) = rest.strip_prefix('"').and_then(|r| r.split('"').next()) {
                return v.to_string();
            }
            if let Some(v) = rest.strip_prefix('\'').and_then(|r| r.split('\'').next()) {
                return v.to_string();
            }
        }
    }
    String::new()
}

/// `PRODUCT_BUNDLE_IDENTIFIER = x;` in a project.pbxproj (the first that
/// isn't a test target's).
fn pbx_bundle_id(text: &str) -> String {
    text.lines()
        .filter_map(|l| {
            let l = l.trim();
            let v = l.strip_prefix("PRODUCT_BUNDLE_IDENTIFIER = ")?;
            Some(v.trim_end_matches(';').trim_matches('"').to_string())
        })
        .find(|v| !v.contains("Tests") && !v.contains("$(") && !v.is_empty())
        .unwrap_or_default()
}

/// The native app in a repository: its tracked `files` (repository paths)
/// and `read`, which gives a file's text when it is small enough to read.
/// The root is looked at first, then [`APP_DIRS`].
pub fn detect(files: &[String], read: &dyn Fn(&str) -> Option<String>) -> Option<App> {
    let has = |p: &str| files.iter().any(|f| f == p);
    let under = |dir: &str, pred: &dyn Fn(&str) -> bool| {
        files.iter().any(|f| {
            let rel = if dir.is_empty() {
                Some(f.as_str())
            } else {
                f.strip_prefix(dir).and_then(|r| r.strip_prefix('/'))
            };
            rel.is_some_and(pred)
        })
    };
    let mut dirs: Vec<&str> = vec![""];
    dirs.extend(APP_DIRS.iter().copied());
    for dir in dirs {
        let pkg: Option<Value> = has(&join(dir, "package.json"))
            .then(|| read(&join(dir, "package.json")))
            .flatten()
            .and_then(|t| serde_json::from_str(&t).ok());
        let ios_dir = under(dir, &|r| {
            r.starts_with("ios/") && r.ends_with("project.pbxproj")
        });
        let android_dir = under(dir, &|r| {
            r == "android/app/build.gradle" || r == "android/app/build.gradle.kts"
        });
        if let Some(pkg) = &pkg {
            if has_dep(pkg, "expo") {
                let conf: Value = read(&join(dir, "app.json"))
                    .and_then(|t| serde_json::from_str(&t).ok())
                    .unwrap_or(Value::Null);
                let e = if conf["expo"].is_object() {
                    &conf["expo"]
                } else {
                    &conf
                };
                let mut platforms = vec![Platform::Ios, Platform::Android];
                if let Some(ps) = e["platforms"].as_array() {
                    platforms.retain(|p| {
                        ps.iter().any(|x| {
                            x.as_str()
                                == Some(if *p == Platform::Ios {
                                    "ios"
                                } else {
                                    "android"
                                })
                        })
                    });
                }
                let eas: Value = read(&join(dir, "eas.json"))
                    .and_then(|t| serde_json::from_str(&t).ok())
                    .unwrap_or(Value::Null);
                let dev_client = has_dep(pkg, "expo-dev-client");
                let native_dirs =
                    under(dir, &|r| r.starts_with("ios/") || r.starts_with("android/"));
                let plugins = e["plugins"].as_array().is_some_and(|a| !a.is_empty());
                return Some(App {
                    stack: Some(Stack::Expo),
                    dir: dir.to_string(),
                    eas_profile: eas_simulator_profile(&eas),
                    dev_client,
                    expo_go: !dev_client && !native_dirs && !plugins,
                    platforms,
                    ios_id: e["ios"]["bundleIdentifier"]
                        .as_str()
                        .unwrap_or("")
                        .to_string(),
                    android_id: e["android"]["package"].as_str().unwrap_or("").to_string(),
                    scheme: match &e["scheme"] {
                        Value::String(s) => s.clone(),
                        Value::Array(a) => {
                            a.first().and_then(|s| s.as_str()).unwrap_or("").to_string()
                        }
                        _ => String::new(),
                    },
                    ..Default::default()
                });
            }
            if has_dep(pkg, "react-native") {
                return Some(native_folders(
                    Stack::ReactNative,
                    dir,
                    files,
                    read,
                    ios_dir,
                    android_dir,
                ));
            }
            if [
                "electron",
                "electron-builder",
                "@electron-forge/cli",
                "electron-forge",
            ]
            .iter()
            .any(|d| has_dep(pkg, d))
            {
                return Some(App {
                    stack: Some(Stack::Electron),
                    dir: dir.to_string(),
                    platforms: vec![Platform::Desktop],
                    entry: pkg["main"].as_str().unwrap_or("").to_string(),
                    ..Default::default()
                });
            }
        }
        if has(&join(dir, "pubspec.yaml"))
            && read(&join(dir, "pubspec.yaml")).is_some_and(|t| t.contains("flutter:"))
        {
            return Some(native_folders(
                Stack::Flutter,
                dir,
                files,
                read,
                ios_dir,
                android_dir,
            ));
        }
        // A plain Xcode project at this level.
        let pbx: Option<&String> = files
            .iter()
            .find(|f| f.ends_with(".xcodeproj/project.pbxproj") && dir_of(dir_of(f)) == dir);
        if let Some(pbx) = pbx {
            let text = read(pbx).unwrap_or_default();
            let ios =
                text.contains("SDKROOT = iphoneos") || text.contains("IPHONEOS_DEPLOYMENT_TARGET");
            let project = dir_of(pbx).to_string();
            return Some(App {
                stack: Some(if ios { Stack::Xcode } else { Stack::MacApp }),
                dir: dir.to_string(),
                platforms: if ios { vec![Platform::Ios] } else { Vec::new() },
                ios_id: if ios {
                    pbx_bundle_id(&text)
                } else {
                    String::new()
                },
                xcode: project,
                ..Default::default()
            });
        }
        for g in ["app/build.gradle", "app/build.gradle.kts"] {
            let p = join(dir, g);
            if has(&p) {
                let text = read(&p).unwrap_or_default();
                if text.contains("com.android.application") || text.contains("applicationId") {
                    return Some(App {
                        stack: Some(Stack::Gradle),
                        dir: dir.to_string(),
                        platforms: vec![Platform::Android],
                        android_id: gradle_value(&text, "applicationId"),
                        ..Default::default()
                    });
                }
            }
        }
    }
    None
}

/// The `eas.json` build profile made for a simulator: one with
/// `ios.simulator: true`, else one with `developmentClient: true`, the
/// first by name.
pub fn eas_simulator_profile(eas: &Value) -> String {
    let Some(builds) = eas["build"].as_object() else {
        return String::new();
    };
    let mut names: Vec<&String> = builds.keys().collect();
    names.sort();
    names
        .iter()
        .find(|n| builds[n.as_str()]["ios"]["simulator"].as_bool() == Some(true))
        .or_else(|| {
            names
                .iter()
                .find(|n| builds[n.as_str()]["developmentClient"].as_bool() == Some(true))
        })
        .map(|n| n.to_string())
        .unwrap_or_default()
}

/// The files whose change needs a new native build of an Expo or React
/// Native app; a change to anything else (the JavaScript) only reloads the
/// bundle, so the build of the same files is used again. Relative to the
/// app's folder.
pub fn native_inputs(files: &[String]) -> Vec<String> {
    let mut out: Vec<String> = files
        .iter()
        .filter(|f| {
            matches!(
                f.as_str(),
                "package.json"
                    | "app.json"
                    | "app.config.js"
                    | "app.config.ts"
                    | "eas.json"
                    | "package-lock.json"
                    | "yarn.lock"
                    | "pnpm-lock.yaml"
                    | "bun.lockb"
                    | "bun.lock"
            ) || f.starts_with("ios/")
                || f.starts_with("android/")
                || f.starts_with("plugins/")
                || f.starts_with("modules/")
        })
        .cloned()
        .collect();
    out.sort();
    out
}

/// The link that opens a development client on Metro's bundle.
pub fn dev_client_link(scheme: &str, port: u16) -> String {
    format!("{scheme}://expo-development-client/?url=http%3A%2F%2Flocalhost%3A{port}")
}

fn native_folders(
    stack: Stack,
    dir: &str,
    files: &[String],
    read: &dyn Fn(&str) -> Option<String>,
    ios: bool,
    android: bool,
) -> App {
    let mut app = App {
        stack: Some(stack),
        dir: dir.to_string(),
        ..Default::default()
    };
    if ios {
        app.platforms.push(Platform::Ios);
        let prefix = join(dir, "ios/");
        if let Some(pbx) = files
            .iter()
            .find(|f| f.starts_with(&prefix) && f.ends_with(".xcodeproj/project.pbxproj"))
        {
            app.ios_id = pbx_bundle_id(&read(pbx).unwrap_or_default());
            let proj = dir_of(pbx);
            let ws = proj.replace(".xcodeproj", ".xcworkspace");
            app.xcode = if files.iter().any(|f| f.starts_with(&format!("{ws}/"))) {
                ws
            } else {
                proj.to_string()
            };
        }
    }
    if android {
        app.platforms.push(Platform::Android);
        for g in ["android/app/build.gradle", "android/app/build.gradle.kts"] {
            if let Some(t) = read(&join(dir, g)) {
                app.android_id = gradle_value(&t, "applicationId");
                break;
            }
        }
    }
    app
}

// ── what a Mac has ───────────────────────────────────────────────────────

/// The native tools a Mac has, as its runner found them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(default)]
pub struct Toolchain {
    /// Xcode's version ("" without Xcode; the Command Line Tools alone
    /// don't build or simulate an app).
    pub xcode: String,
    /// iOS simulator runtimes installed and available (`iOS 18.2`).
    pub ios_runtimes: Vec<String>,
    /// The Android SDK's folder was found, with `adb` and `emulator`.
    pub android_sdk: bool,
    /// `avdmanager` is there (a throwaway emulator is made with it).
    pub avdmanager: bool,
    /// System images installed (`android-35;google_apis;arm64-v8a`).
    pub android_images: Vec<String>,
    /// Maestro's version.
    pub maestro: String,
    /// Java's major version (Maestro and Gradle need one).
    pub java: String,
    /// Node's version (Expo, React Native and Electron build with it).
    pub node: String,
    /// Flutter's version.
    pub flutter: String,
    /// The EAS CLI's version (Expo's `eas build --local`).
    pub eas: String,
}

/// What a platform's proof needs that a Mac lacks, each with how to get it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Missing {
    pub what: String,
    pub how: String,
}

impl Toolchain {
    /// What `p` needs for `stack` that this Mac lacks. Empty: ready.
    pub fn missing(&self, p: Platform, stack: Stack) -> Vec<Missing> {
        let mut out = Vec::new();
        let mut need = |ok: bool, what: &str, how: &str| {
            if !ok {
                out.push(Missing {
                    what: what.into(),
                    how: how.into(),
                });
            }
        };
        match p {
            Platform::Ios => {
                need(
                    !self.xcode.is_empty(),
                    "Xcode",
                    "Install Xcode from the App Store, open it once, then run: sudo xcode-select -s /Applications/Xcode.app",
                );
                need(
                    !self.ios_runtimes.is_empty(),
                    "an iOS simulator runtime",
                    "xcodebuild -downloadPlatform iOS",
                );
            }
            Platform::Android => {
                need(
                    self.android_sdk,
                    "the Android SDK with the emulator",
                    "Install Android Studio, or the command line tools, then: sdkmanager \"platform-tools\" \"emulator\"",
                );
                need(
                    self.avdmanager,
                    "avdmanager (the Android command line tools)",
                    "sdkmanager \"cmdline-tools;latest\"",
                );
                need(
                    !self.android_images.is_empty(),
                    "an Android system image",
                    "sdkmanager \"system-images;android-35;google_apis;arm64-v8a\"",
                );
                need(
                    !self.java.is_empty(),
                    "Java 17 or newer",
                    "brew install --cask temurin",
                );
            }
            Platform::Desktop => {}
        }
        if p != Platform::Desktop {
            need(
                !self.maestro.is_empty(),
                "Maestro",
                "curl -fsSL \"https://get.maestro.mobile.dev\" | bash",
            );
        }
        match stack {
            Stack::Expo | Stack::ReactNative | Stack::Electron => {
                need(
                    !self.node.is_empty(),
                    "Node",
                    "Install Node from nodejs.org",
                );
            }
            Stack::Flutter => need(
                !self.flutter.is_empty(),
                "Flutter",
                "Install Flutter from flutter.dev",
            ),
            _ => {}
        }
        out
    }

    /// The platforms of `app` this Mac can prove.
    pub fn proves(&self, app: &App) -> Vec<Platform> {
        if app.stack() == Stack::MacApp {
            return Vec::new();
        }
        app.platforms
            .iter()
            .copied()
            .filter(|p| self.missing(*p, app.stack()).is_empty())
            .collect()
    }

    /// The tools as `(tool, version)` lines, for the machine's toolchain
    /// list ("Your Mac").
    pub fn lines(&self) -> Vec<(String, String)> {
        let mut v = Vec::new();
        if !self.xcode.is_empty() {
            v.push(("xcode".into(), self.xcode.clone()));
        }
        if let Some(r) = self.ios_runtimes.last() {
            v.push((
                "ios-simulator".into(),
                r.trim_start_matches("iOS ").to_string(),
            ));
        }
        if self.android_sdk && self.avdmanager && !self.android_images.is_empty() {
            let api = self
                .android_images
                .iter()
                .filter_map(|i| {
                    i.strip_prefix("android-")?
                        .split(';')
                        .next()?
                        .parse::<u32>()
                        .ok()
                })
                .max()
                .map(|n| n.to_string())
                .unwrap_or_default();
            v.push(("android-emulator".into(), api));
        }
        if !self.maestro.is_empty() {
            v.push(("maestro".into(), self.maestro.clone()));
        }
        if !self.flutter.is_empty() {
            v.push(("flutter".into(), self.flutter.clone()));
        }
        if !self.eas.is_empty() {
            v.push(("eas-cli".into(), self.eas.clone()));
        }
        v
    }

    /// Back from [`Toolchain::lines`], as the server reads a heartbeat.
    pub fn from_lines(lines: &[(String, String)]) -> Toolchain {
        let get = |k: &str| lines.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
        Toolchain {
            xcode: get("xcode").unwrap_or_default(),
            ios_runtimes: get("ios-simulator")
                .map(|v| vec![format!("iOS {v}")])
                .unwrap_or_default(),
            android_sdk: get("android-emulator").is_some(),
            avdmanager: get("android-emulator").is_some(),
            android_images: get("android-emulator")
                .map(|v| vec![format!("android-{v}")])
                .unwrap_or_default(),
            maestro: get("maestro").unwrap_or_default(),
            java: get("android-emulator")
                .map(|_| "17".into())
                .unwrap_or_default(),
            node: get("node").unwrap_or_default(),
            flutter: get("flutter").unwrap_or_default(),
            eas: get("eas-cli").unwrap_or_default(),
        }
    }

    /// The platforms the tool lines say this Mac can prove (any stack that
    /// builds with what it has).
    pub fn ready_platforms(&self) -> Vec<Platform> {
        let mut out = Vec::new();
        if !self.xcode.is_empty() && !self.ios_runtimes.is_empty() && !self.maestro.is_empty() {
            out.push(Platform::Ios);
        }
        if self.android_sdk && !self.android_images.is_empty() && !self.maestro.is_empty() {
            out.push(Platform::Android);
        }
        out
    }
}

/// One thing native UI proof needs, as "Your Mac" shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ToolCheck {
    /// `ios`, `android`, `maestro` or `eas`.
    pub key: String,
    /// "Xcode and an iOS simulator".
    pub name: String,
    pub ok: bool,
    /// The versions found ("Xcode 16.2, iOS 18.2"), or what is missing.
    pub detail: String,
    /// What to run to get it; empty when it's there.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub fix: String,
    /// What it is for, in one line.
    pub for_what: String,
}

/// The four things native UI proof needs, for "Your Mac": Xcode with a
/// simulator, the Android emulator, Maestro, the EAS CLI.
pub fn checks(t: &Toolchain) -> Vec<ToolCheck> {
    let ios = t.missing(Platform::Ios, Stack::Xcode);
    let ios_miss: Vec<&Missing> = ios.iter().filter(|m| m.what != "Maestro").collect();
    let android = t.missing(Platform::Android, Stack::Gradle);
    let android_miss: Vec<&Missing> = android.iter().filter(|m| m.what != "Maestro").collect();
    let words = |v: &[&Missing]| {
        v.iter()
            .map(|m| m.what.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    vec![
        ToolCheck {
            key: "ios".into(),
            name: "Xcode and an iOS simulator".into(),
            ok: ios_miss.is_empty(),
            detail: if ios_miss.is_empty() {
                format!("Xcode {}, {}", t.xcode, t.ios_runtimes.last().cloned().unwrap_or_default())
            } else {
                format!("Missing: {}", words(&ios_miss))
            },
            fix: ios_miss.first().map(|m| m.how.clone()).unwrap_or_default(),
            for_what: "iOS apps, on a new simulator deleted afterwards".into(),
        },
        ToolCheck {
            key: "android".into(),
            name: "Android emulator".into(),
            ok: android_miss.is_empty(),
            detail: if android_miss.is_empty() {
                format!(
                    "{} (Java {})",
                    pick_image(&t.android_images, true)
                        .or_else(|| t.android_images.last().cloned())
                        .unwrap_or_default(),
                    t.java
                )
            } else {
                format!("Missing: {}", words(&android_miss))
            },
            fix: android_miss.first().map(|m| m.how.clone()).unwrap_or_default(),
            for_what: "Android apps, on a new emulator deleted afterwards".into(),
        },
        ToolCheck {
            key: "maestro".into(),
            name: "Maestro".into(),
            ok: !t.maestro.is_empty(),
            detail: if t.maestro.is_empty() { "Missing".into() } else { t.maestro.clone() },
            fix: if t.maestro.is_empty() {
                "curl -fsSL \"https://get.maestro.mobile.dev\" | bash".into()
            } else {
                String::new()
            },
            for_what: "Taps through each scenario on the simulator or emulator".into(),
        },
        ToolCheck {
            key: "eas".into(),
            name: "EAS CLI".into(),
            ok: !t.eas.is_empty(),
            detail: if t.eas.is_empty() { "Not installed (optional)".into() } else { t.eas.clone() },
            fix: if t.eas.is_empty() { "npm i -g eas-cli".into() } else { String::new() },
            for_what: "Expo apps with a simulator build profile build with eas build --local; without it, expo run".into(),
        },
    ]
}

/// `xcodebuild -version`'s first line: "Xcode 16.2" gives "16.2".
pub fn parse_xcode_version(out: &str) -> String {
    out.lines()
        .next()
        .and_then(|l| l.trim().strip_prefix("Xcode "))
        .unwrap_or("")
        .trim()
        .to_string()
}

/// `xcrun simctl list runtimes -j`: the available iOS runtimes' names.
pub fn parse_simctl_runtimes(json_text: &str) -> Vec<String> {
    let v: Value = serde_json::from_str(json_text).unwrap_or(Value::Null);
    v["runtimes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|r| r["isAvailable"].as_bool().unwrap_or(false))
        .filter_map(|r| r["name"].as_str())
        .filter(|n| n.starts_with("iOS "))
        .map(str::to_string)
        .collect()
}

/// The newest available iOS runtime's identifier and an iPhone device type
/// it supports, from `xcrun simctl list -j` (runtimes and device types).
pub fn pick_simulator(json_text: &str) -> Option<(String, String)> {
    let v: Value = serde_json::from_str(json_text).ok()?;
    let runtime = v["runtimes"]
        .as_array()?
        .iter()
        .filter(|r| {
            r["isAvailable"].as_bool().unwrap_or(false)
                && r["name"].as_str().is_some_and(|n| n.starts_with("iOS "))
        })
        .max_by(|a, b| {
            version_key(a["version"].as_str().unwrap_or(""))
                .cmp(&version_key(b["version"].as_str().unwrap_or("")))
        })?;
    let supported: Vec<&str> = runtime["supportedDeviceTypes"]
        .as_array()
        .map(|a| a.iter().filter_map(|d| d["identifier"].as_str()).collect())
        .unwrap_or_default();
    let types: Vec<&str> = if supported.is_empty() {
        v["devicetypes"]
            .as_array()
            .map(|a| a.iter().filter_map(|d| d["identifier"].as_str()).collect())
            .unwrap_or_default()
    } else {
        supported
    };
    // A plain iPhone: the newest numbered one, not a Pro Max or an SE.
    let device = types
        .iter()
        .filter(|t| {
            t.contains(".iPhone-") && !t.contains("SE") && !t.contains("Max") && !t.contains("Plus")
        })
        .max_by_key(|t| version_key(t.rsplit("iPhone-").next().unwrap_or("")))
        .or_else(|| types.iter().find(|t| t.contains("iPhone")))?;
    Some((
        runtime["identifier"].as_str()?.to_string(),
        device.to_string(),
    ))
}

fn version_key(v: &str) -> Vec<u32> {
    v.split(['.', '-'])
        .map(|p| {
            p.chars()
                .take_while(|c| c.is_ascii_digit())
                .collect::<String>()
        })
        .filter(|p| !p.is_empty())
        .filter_map(|p| p.parse().ok())
        .collect()
}

/// The system images under an SDK, from the folders
/// `system-images/<api>/<tag>/<abi>` that hold a `system.img`.
pub fn parse_system_images(paths: &[String]) -> Vec<String> {
    let mut out: Vec<String> = paths
        .iter()
        .filter_map(|p| {
            let rest = p.split("system-images/").nth(1)?;
            let parts: Vec<&str> = rest.split('/').collect();
            (parts.len() >= 3).then(|| format!("{};{};{}", parts[0], parts[1], parts[2]))
        })
        .collect();
    out.sort();
    out.dedup();
    out
}

/// The image a throwaway emulator is made from: this Mac's own
/// architecture first, Google APIs before plain, the newest API.
pub fn pick_image(images: &[String], arm: bool) -> Option<String> {
    let abi = if arm { "arm64-v8a" } else { "x86_64" };
    images
        .iter()
        .filter(|i| i.ends_with(abi))
        .max_by_key(|i| {
            let api = i
                .strip_prefix("android-")
                .and_then(|r| r.split(';').next())
                .and_then(|n| n.parse::<u32>().ok())
                .unwrap_or(0);
            (i.contains(";google_apis"), api)
        })
        .cloned()
}

/// `maestro --version`'s version.
pub fn parse_maestro_version(out: &str) -> String {
    out.lines()
        .map(str::trim)
        .find(|l| l.chars().next().is_some_and(|c| c.is_ascii_digit()) && l.contains('.'))
        .unwrap_or("")
        .to_string()
}

/// `java -version`'s major version (it prints on stderr): "17".
pub fn parse_java_major(out: &str) -> String {
    let q = out.split('"').nth(1).unwrap_or("");
    let major = if let Some(rest) = q.strip_prefix("1.") {
        rest.split('.').next().unwrap_or("")
    } else {
        q.split('.').next().unwrap_or("")
    };
    major.to_string()
}

// ── the scenario as a Maestro flow ───────────────────────────────────────

/// A scenario turned into a Maestro flow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Flow {
    pub yaml: String,
    /// Each assertion's words, in order; assertion `i` leaves `a{i}.png`.
    pub assertions: Vec<String>,
    /// Assertions that can't be checked in an app (an address), by index,
    /// with why.
    pub skipped: Vec<(usize, String)>,
    /// What was left out or changed, one line each.
    pub notes: Vec<String>,
}

fn yaml_str(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".into())
}

/// A regex that holds `text` anywhere (Maestro matches a whole label).
fn contains_re(text: &str) -> String {
    let mut out = String::from(".*");
    for c in text.chars() {
        if "\\.^$|?*+()[]{}".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out.push_str(".*");
    out
}

/// The text an element is found by in an app: its accessible name, label,
/// visible text, placeholder or alternative text.
fn target_text(t: &Value) -> Result<String, String> {
    let by = t["by"].as_str().unwrap_or("");
    let text = match by {
        "role" => t["name"].as_str().unwrap_or(""),
        "label" | "text" | "placeholder" | "alt_text" | "title" => t["text"].as_str().unwrap_or(""),
        _ => return Err(format!("`{by}` isn't a way to find an element")),
    };
    if text.trim().is_empty() {
        return Err("an app element is found by its name or text; this one has none".into());
    }
    text_ok(text)?;
    Ok(text.to_string())
}

fn text_ok(t: &str) -> Result<(), String> {
    if t.chars().count() > 200 {
        return Err("a step's text is longer than 200 characters".into());
    }
    if t.chars().any(|c| c.is_control()) {
        return Err("a step's text holds a control character".into());
    }
    Ok(())
}

fn path_ok(p: &str) -> Result<(), String> {
    if !p.starts_with('/') || p.starts_with("//") || p.contains("://") || p.contains('\\') {
        return Err(format!("`{p}` isn't a path in the app"));
    }
    text_ok(p)
}

/// The scenario (the web's JSON form) as a Maestro flow for the app
/// `app_id` on `p`, opening paths with `scheme` when the app has one.
/// Refuses a scenario that isn't one (no steps, a step of no known kind,
/// no assertion). Each assertion is followed by `takeScreenshot: a{i}`.
pub fn maestro_flow(
    scenario: &Value,
    app_id: &str,
    scheme: &str,
    p: Platform,
) -> Result<Flow, String> {
    maestro_flow_with(scenario, app_id, scheme, p, "")
}

/// [`maestro_flow`], opening `first_link` right after the launch (a
/// development client's link to Metro's bundle).
pub fn maestro_flow_with(
    scenario: &Value,
    app_id: &str,
    scheme: &str,
    p: Platform,
    first_link: &str,
) -> Result<Flow, String> {
    if app_id.trim().is_empty() || app_id.contains(char::is_whitespace) {
        return Err("the app's id isn't known (bundle id or application id)".into());
    }
    let steps = scenario["steps"]
        .as_array()
        .ok_or("the scenario has no steps")?;
    if steps.len() < 3 {
        return Err(format!(
            "the scenario has {} steps; a scenario has 3 to 12",
            steps.len()
        ));
    }
    let mut notes = Vec::new();
    let steps: Vec<&Value> = steps.iter().take(12).collect();
    if scenario["steps"].as_array().map(|a| a.len()).unwrap_or(0) > 12 {
        notes.push("the steps after the 12th were left out".to_string());
    }
    let mut y =
        format!("appId: {app_id}\n---\n- launchApp:\n    appId: {app_id}\n    clearState: true\n");
    if !first_link.is_empty() {
        y.push_str(&format!(
            "- openLink: {}\n- waitForAnimationToEnd:\n    timeout: 15000\n",
            yaml_str(first_link)
        ));
    }
    let mut assertions = Vec::new();
    let mut skipped = Vec::new();
    for (i, st) in steps.iter().enumerate() {
        let at = |e: String| format!("step {}: {e}", i + 1);
        match st["do"].as_str().unwrap_or("") {
            "goto" => {
                let path = st["path"].as_str().unwrap_or("");
                path_ok(path).map_err(at)?;
                if path != "/" {
                    if scheme.is_empty() {
                        notes.push(format!("the app has no link scheme, so `{path}` was reached from its first screen"));
                    } else {
                        y.push_str(&format!(
                            "- openLink: {}\n",
                            yaml_str(&format!("{scheme}:/{path}"))
                        ));
                    }
                }
            }
            "click" | "check" => {
                let t = target_text(&st["target"]).map_err(at)?;
                y.push_str(&format!("- tapOn: {}\n", yaml_str(&t)));
            }
            "fill" => {
                let t = target_text(&st["target"]).map_err(at)?;
                let v = st["value"].as_str().unwrap_or("");
                text_ok(v).map_err(at)?;
                y.push_str(&format!(
                    "- tapOn: {}\n- inputText: {}\n",
                    yaml_str(&t),
                    yaml_str(v)
                ));
            }
            "select" => {
                let t = target_text(&st["target"]).map_err(at)?;
                let o = st["option"].as_str().unwrap_or("");
                text_ok(o).map_err(at)?;
                y.push_str(&format!(
                    "- tapOn: {}\n- tapOn: {}\n",
                    yaml_str(&t),
                    yaml_str(o)
                ));
            }
            "press" => match (st["key"].as_str().unwrap_or(""), p) {
                ("Enter", _) => y.push_str("- pressKey: Enter\n"),
                ("Backspace", _) => y.push_str("- pressKey: Backspace\n"),
                ("Home", _) => y.push_str("- pressKey: Home\n"),
                ("Escape", Platform::Android) => y.push_str("- back\n"),
                (k, _) => notes.push(format!(
                    "step {}: the key {k} has no meaning in the app; left out",
                    i + 1
                )),
            },
            "expect" => {
                let says = st["says"].as_str().unwrap_or("").trim().to_string();
                if says.is_empty() {
                    return Err(at("an assertion doesn't say what a person sees".into()));
                }
                text_ok(&says).map_err(at)?;
                let t = target_text(&st["target"]).map_err(at)?;
                let text = st["text"].as_str().unwrap_or("");
                text_ok(text).map_err(at)?;
                let hidden = st["state"].as_str() == Some("hidden");
                let what = if text.is_empty() { t } else { text.to_string() };
                let cmd = if hidden {
                    "assertNotVisible"
                } else {
                    "assertVisible"
                };
                y.push_str(&format!(
                    "- {cmd}:\n    text: {}\n- takeScreenshot: a{}\n",
                    yaml_str(&contains_re(&what)),
                    assertions.len()
                ));
                assertions.push(says);
            }
            "expect_url" => {
                let says = st["says"].as_str().unwrap_or("").trim().to_string();
                if says.is_empty() {
                    return Err(at("an assertion doesn't say what a person sees".into()));
                }
                skipped.push((
                    assertions.len(),
                    "an app has no address to check".to_string(),
                ));
                assertions.push(says);
            }
            other => return Err(at(format!("`{other}` isn't a step a scenario may take"))),
        }
    }
    if assertions.is_empty() {
        return Err("the scenario asserts nothing a person sees".into());
    }
    match steps.first().and_then(|s| s["do"].as_str()) {
        Some("goto") => {}
        _ => return Err("the scenario's first step doesn't open a screen".into()),
    }
    Ok(Flow {
        yaml: y,
        assertions,
        skipped,
        notes,
    })
}

/// One leg as the driver's `results.json` writes it
/// (`common::ui_proof::driver::read` reads it back): `frames` holds the
/// frames left after the run (`a0.png`, ...), `failed` the failing
/// assertion's frame, taken when the flow stopped. Media paths are given
/// relative to the media root, under `prefix` (`s0/head`).
/// What one run of a flow left, for [`read_leg`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct LegRun<'a> {
    pub ran: bool,
    /// Why it didn't run, or what was changed in it.
    pub why: &'a str,
    /// The flow ran to its end.
    pub exit_ok: bool,
    /// The frames it left (`a0.png`, `a1-failed.png`).
    pub frames: &'a [String],
    /// Where it stopped, one line.
    pub error: &'a str,
    /// The video's media path, "" for none.
    pub video: &'a str,
    pub secs: f32,
}

pub fn read_leg(flow: &Flow, prefix: &str, run: &LegRun<'_>) -> Value {
    let LegRun {
        ran,
        why,
        exit_ok,
        frames,
        error,
        video,
        secs,
    } = *run;
    if !ran {
        return json!({"ran": false, "why": why, "assertions": [], "secs": secs});
    }
    let mut stopped = false;
    let mut out = Vec::new();
    for (i, says) in flow.assertions.iter().enumerate() {
        if let Some((_, w)) = flow.skipped.iter().find(|(k, _)| *k == i) {
            out.push(json!({"says": says, "passed": null, "error": w, "phone": "", "desktop": ""}));
            continue;
        }
        let name = format!("a{i}.png");
        let frame = |n: &str| {
            if frames.iter().any(|f| f == n) {
                format!("{prefix}/{n}")
            } else {
                String::new()
            }
        };
        if stopped {
            out.push(json!({"says": says, "passed": null, "error": "an earlier step failed", "phone": "", "desktop": ""}));
        } else if frames.iter().any(|f| f == &name) {
            out.push(json!({"says": says, "passed": true, "error": "", "phone": frame(&name), "desktop": "", "phone_passed": true}));
        } else if exit_ok {
            out.push(json!({"says": says, "passed": null, "error": "the run left no frame for it", "phone": "", "desktop": ""}));
        } else {
            stopped = true;
            out.push(json!({"says": says, "passed": false, "error": error, "phone": frame(&format!("a{i}-failed.png")), "desktop": "", "phone_passed": false}));
        }
    }
    json!({
        "ran": true,
        "why": why,
        "assertions": out,
        "video": video,
        "gif": "",
        "trace": "",
        "console_errors": [],
        "failed_requests": [],
        "secs": secs,
    })
}

/// The line Maestro's output says a step failed on, cut short.
pub fn maestro_error(output: &str) -> String {
    let line = output
        .lines()
        .rev()
        .map(str::trim)
        .find(|l| {
            let low = l.to_ascii_lowercase();
            !l.is_empty()
                && (low.contains("is false")
                    || low.contains("not found")
                    || low.contains("failed")
                    || low.contains("assertion")
                    || low.contains("error"))
        })
        .unwrap_or("the flow stopped");
    line.chars().take(200).collect()
}

// ── redaction ────────────────────────────────────────────────────────────

/// An email address (the same as `common::ui_proof::redact::EMAIL`).
pub const EMAIL: &str = r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}";
/// A phone number (the same as `common::ui_proof::redact::PHONE`).
pub const PHONE: &str = r"(?:\+\d{1,3}[ .-]?(?:\(?\d{1,4}\)?[ .-]?){2,5}\d{2,4})|(?:\(\d{3}\)[ .-]?\d{3}[ .-]\d{4})|(?:\b\d{3}[.-]\d{3}[.-]\d{4}\b)";
/// Domains reserved for examples (`common::ui_proof::redact::RESERVED_DOMAINS`).
pub const RESERVED_DOMAINS: &[&str] = &[
    "example.com",
    "example.org",
    "example.net",
    ".example",
    ".test",
    ".invalid",
    ".localhost",
];

fn reserved_email(email: &str) -> bool {
    let domain = email.rsplit('@').next().unwrap_or("").to_ascii_lowercase();
    RESERVED_DOMAINS.iter().any(|r| {
        if let Some(suffix) = r.strip_prefix('.') {
            domain == suffix || domain.ends_with(r)
        } else {
            domain == *r || domain.ends_with(&format!(".{r}"))
        }
    })
}

/// Why a line of a frame's text must not leave the Mac, or `None`: a value
/// CoderHelm holds for the repository, an email address off the example
/// domains, a phone number. The same rules as the web driver's.
pub fn hit(text: &str, held: &[String]) -> Option<String> {
    let squeezed: String = text.chars().filter(|c| !c.is_whitespace()).collect();
    if held.iter().any(|h| {
        h.chars().count() >= 6 && (text.contains(h.as_str()) || squeezed.contains(h.as_str()))
    }) {
        return Some("a secret CoderHelm holds for the repository showed".into());
    }
    let email = regex::Regex::new(EMAIL).ok()?;
    if email.find_iter(text).any(|m| !reserved_email(m.as_str())) {
        return Some("an email address showed".into());
    }
    let phone = regex::Regex::new(PHONE).ok()?;
    if phone.is_match(text) {
        return Some("a phone number showed".into());
    }
    None
}

// ── cloud runs ───────────────────────────────────────────────────────────

/// What a cloud run uses to show a native change, best first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Cloud {
    /// The app's web build (react-native-web, `expo start --web`), run by
    /// the web driver and labelled [`WEB_NOT_NATIVE`].
    WebBuild { script: String },
    /// The repository's own screenshot tests (Roborazzi, Paparazzi, ...):
    /// the pictures they keep, at the base and at the head.
    ScreenshotTests { tool: String, pictures: Vec<String> },
    /// The team's own mobile CI job: its result, and its recordings.
    TeamCi {
        workflow: String,
        job: String,
        tool: String,
    },
    /// Nothing in the cloud can show it.
    NotVerified { why: String },
}

/// The workflow file's mobile job: a Maestro run (EAS or the CLI), the
/// Android emulator runner, or an iOS simulator test on a macOS runner.
pub fn mobile_ci_job(path: &str, text: &str) -> Option<(String, String)> {
    let low = text.to_ascii_lowercase();
    let tool = if low.contains("android-emulator-runner") {
        "the Android emulator runner"
    } else if low.contains("maestro") {
        "Maestro"
    } else if low.contains("runs-on: macos")
        && (low.contains("xcodebuild test")
            || low.contains("-destination")
            || low.contains("simctl"))
    {
        "an iOS simulator test"
    } else if low.contains("detox test") {
        "Detox"
    } else {
        return None;
    };
    let _ = path;
    // The job's name: the first `name:` line, else the file's name.
    let job = text
        .lines()
        .find_map(|l| {
            l.strip_prefix("name:")
                .map(|n| n.trim().trim_matches('"').trim_matches('\'').to_string())
        })
        .filter(|n| !n.is_empty())
        .unwrap_or_else(|| path.rsplit('/').next().unwrap_or(path).to_string());
    Some((job, tool.to_string()))
}

/// Screenshot test pictures a change touches: the images kept beside the
/// repository's screenshot tests.
pub fn screenshot_pictures(changed: &[String]) -> Vec<String> {
    changed
        .iter()
        .filter(|p| {
            let low = p.to_ascii_lowercase();
            low.ends_with(".png")
                && (low.contains("/snapshots/")
                    || low.contains("/screenshots/")
                    || low.contains("roborazzi")
                    || low.contains("paparazzi")
                    || low.contains("__snapshots__")
                    || low.contains("/goldens/"))
        })
        .cloned()
        .collect()
}

/// What a cloud run uses for `app`: `files` are the repository's paths,
/// `changed` the change's, `workflows` each workflow file's path and text,
/// `pkg` the app's `package.json`.
pub fn cloud(
    app: &App,
    files: &[String],
    changed: &[String],
    workflows: &[(String, String)],
    pkg: Option<&Value>,
) -> Cloud {
    if let Some(pkg) = pkg {
        if has_dep(pkg, "react-native-web") {
            if let Some(scripts) = pkg["scripts"].as_object() {
                for name in ["web", "start:web", "dev:web"] {
                    if scripts.contains_key(name) {
                        return Cloud::WebBuild {
                            script: name.to_string(),
                        };
                    }
                }
            }
            if app.stack() == Stack::Expo {
                return Cloud::WebBuild {
                    script: "expo start --web".into(),
                };
            }
        }
    }
    let pictures = screenshot_pictures(changed);
    let tool = if files
        .iter()
        .any(|f| f.ends_with(".gradle") || f.ends_with(".gradle.kts"))
        && workflows
            .iter()
            .any(|(_, t)| t.contains("Roborazzi") || t.contains("roborazzi"))
    {
        "Roborazzi"
    } else if workflows
        .iter()
        .any(|(_, t)| t.contains("paparazzi") || t.contains("Paparazzi"))
    {
        "Paparazzi"
    } else if app.stack() == Stack::Flutter {
        "Flutter golden tests"
    } else {
        "screenshot tests"
    };
    if !pictures.is_empty() {
        return Cloud::ScreenshotTests {
            tool: tool.to_string(),
            pictures,
        };
    }
    // EAS Workflows with a Maestro job (`.eas/workflows/*.yml`) first.
    for (path, text) in workflows {
        if path.starts_with(".eas/workflows/") && text.contains("type: maestro") {
            let job = text
                .lines()
                .find_map(|l| {
                    l.strip_prefix("name:")
                        .map(|n| n.trim().trim_matches('"').to_string())
                })
                .filter(|n| !n.is_empty())
                .unwrap_or_else(|| path.rsplit('/').next().unwrap_or(path).to_string());
            return Cloud::TeamCi {
                workflow: path.clone(),
                job,
                tool: "EAS Workflows with Maestro".into(),
            };
        }
    }
    for (path, text) in workflows {
        if path.starts_with(".eas/") {
            continue;
        }
        if let Some((job, tool)) = mobile_ci_job(path, text) {
            return Cloud::TeamCi {
                workflow: path.clone(),
                job,
                tool,
            };
        }
    }
    Cloud::NotVerified {
        why: NEEDS_MAC.to_string(),
    }
}

/// The "not verified" line of a cloud run, naming each path that was
/// looked for and missing, and what would show it.
pub fn cloud_not_verified(device_farm_on: bool) -> String {
    let farm = if device_farm_on {
        "AWS Device Farm couldn't run it"
    } else {
        "AWS Device Farm is off"
    };
    format!("no web build, no screenshot tests, no mobile CI job and {farm}; {NEEDS_MAC}")
}

/// How a proof on the app's web build is labelled, everywhere it shows.
pub const WEB_NOT_NATIVE: &str = "the web version of the app, not the native app";

/// The "not verified" reason of a native change the cloud can't show.
pub const NEEDS_MAC: &str = "needs a Mac with Xcode or the Android tools, or the team's mobile CI";

/// The "not verified" reason for a macOS app that isn't Electron.
pub const MAC_APP: &str = "native macOS apps aren't clicked through yet";

// ── AWS Device Farm (Android, real devices) ──────────────────────────────

/// A team's AWS Device Farm choice (Settings): off unless the team turns it
/// on, never turned on by an upgrade, with its caps.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(default)]
pub struct DeviceFarm {
    pub on: bool,
    /// Device minutes one run may use at most.
    pub run_minutes: u32,
    /// Dollars a month at most, across the team's runs.
    pub month_dollars: u32,
}

impl Default for DeviceFarm {
    fn default() -> Self {
        DeviceFarm {
            on: false,
            run_minutes: 10,
            month_dollars: 25,
        }
    }
}

/// Device Farm's metered price per device minute, in cents (us-west-2).
pub const DEVICE_FARM_CENTS_PER_MINUTE: u32 = 17;

impl DeviceFarm {
    /// The cost line shown before it is turned on.
    pub fn cost_line(&self) -> String {
        let run = self.run_minutes * DEVICE_FARM_CENTS_PER_MINUTE;
        format!(
            "Billed by AWS to your account at $0.17 a device minute: at most {} minutes (${}.{:02}) a run and ${} a month.",
            self.run_minutes,
            run / 100,
            run % 100,
            self.month_dollars
        )
    }

    /// Whether a run of `minutes` fits, with `spent_cents` spent this month.
    pub fn fits(&self, minutes: u32, spent_cents: u32) -> Result<(), String> {
        if !self.on {
            return Err("AWS Device Farm is off".into());
        }
        if minutes > self.run_minutes {
            return Err(format!(
                "the run would need {minutes} device minutes; the cap is {}",
                self.run_minutes
            ));
        }
        let cents = minutes * DEVICE_FARM_CENTS_PER_MINUTE;
        if spent_cents + cents > self.month_dollars * 100 {
            return Err(format!(
                "this month's cap of ${} would be passed",
                self.month_dollars
            ));
        }
        Ok(())
    }
}

fn py_str(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".into())
}

/// A scenario as an Appium test (Python, the test package Device Farm runs
/// on a real Android device): the same steps, found by accessibility label
/// or text, a frame after each assertion (`a{i}.png` in Device Farm's
/// screenshot folder) and a line per assertion in the log
/// (`CODERHELM {i} passed|failed <why>`), which [`read_device_farm_log`]
/// reads back.
pub fn appium_test(scenario: &Value, app_id: &str) -> Result<String, String> {
    let flow = maestro_flow(scenario, app_id, "", Platform::Android)?;
    let steps = scenario["steps"]
        .as_array()
        .ok_or("the scenario has no steps")?;
    let mut body = String::new();
    let mut a = 0usize;
    for st in steps.iter().take(12) {
        match st["do"].as_str().unwrap_or("") {
            "goto" => {}
            "click" | "check" => {
                body.push_str(&format!(
                    "    find({}).click()\n",
                    py_str(&target_text(&st["target"])?)
                ));
            }
            "fill" => {
                body.push_str(&format!(
                    "    el = find({})\n    el.click()\n    el.send_keys({})\n",
                    py_str(&target_text(&st["target"])?),
                    py_str(st["value"].as_str().unwrap_or(""))
                ));
            }
            "select" => {
                body.push_str(&format!(
                    "    find({}).click()\n    find({}).click()\n",
                    py_str(&target_text(&st["target"])?),
                    py_str(st["option"].as_str().unwrap_or(""))
                ));
            }
            "press" => {
                if st["key"].as_str() == Some("Escape") {
                    body.push_str("    driver.back()\n");
                }
            }
            "expect" => {
                let what = match st["text"].as_str().filter(|t| !t.is_empty()) {
                    Some(t) => t.to_string(),
                    None => target_text(&st["target"])?,
                };
                let hidden = st["state"].as_str() == Some("hidden");
                body.push_str(&format!(
                    "    check({a}, {}, {})\n",
                    py_str(&what),
                    if hidden { "False" } else { "True" }
                ));
                a += 1;
            }
            "expect_url" => {
                body.push_str(&format!("    print('CODERHELM {a} skipped an app has no address to check', flush=True)\n"));
                a += 1;
            }
            _ => {}
        }
    }
    let _ = flow;
    Ok(format!(
        r#"# Written by CoderHelm from one scenario: each step finds an element the way
# a person does (its accessibility label or its text), never by an id.
import os, sys, time
from appium import webdriver
from appium.options.android import UiAutomator2Options
from appium.webdriver.common.appiumby import AppiumBy

SHOTS = os.environ.get("DEVICEFARM_SCREENSHOT_PATH", ".")
opts = UiAutomator2Options()
opts.app_package = {pkg}
opts.auto_grant_permissions = True
driver = webdriver.Remote("http://127.0.0.1:4723/wd/hub", options=opts)
driver.implicitly_wait(0)

def find(text, wait=10):
    end = time.time() + wait
    q = 'new UiSelector().textContains({{0}})'.format(repr(text).replace("'", '"'))
    while True:
        for how, what in ((AppiumBy.ACCESSIBILITY_ID, text), (AppiumBy.ANDROID_UIAUTOMATOR, q)):
            els = driver.find_elements(how, what)
            if els:
                return els[0]
        if time.time() > end:
            raise AssertionError('"{{}}" is not on the screen'.format(text))
        time.sleep(0.4)

def check(i, text, visible):
    try:
        if visible:
            find(text)
        else:
            end = time.time() + 10
            while find_any(text):
                if time.time() > end:
                    raise AssertionError('"{{}}" is still on the screen'.format(text))
                time.sleep(0.4)
        driver.save_screenshot(os.path.join(SHOTS, "a{{}}.png".format(i)))
        print("CODERHELM {{}} passed".format(i), flush=True)
    except Exception as e:
        driver.save_screenshot(os.path.join(SHOTS, "a{{}}-failed.png".format(i)))
        print("CODERHELM {{}} failed {{}}".format(i, str(e).splitlines()[0][:200]), flush=True)
        raise

def find_any(text):
    try:
        find(text, wait=0)
        return True
    except AssertionError:
        return False

def scenario():
{body}
try:
    driver.activate_app({pkg})
    scenario()
finally:
    driver.quit()
"#,
        pkg = py_str(app_id),
        body = if body.is_empty() {
            "    pass\n".to_string()
        } else {
            body
        }
    ))
}

/// Each assertion's result from a Device Farm run's log: `(index, passed,
/// why)`; an assertion the log doesn't name didn't run.
pub fn read_device_farm_log(log: &str) -> Vec<(usize, Option<bool>, String)> {
    log.lines()
        .filter_map(|l| {
            let rest = l.split("CODERHELM ").nth(1)?;
            let mut it = rest.splitn(3, ' ');
            let i: usize = it.next()?.parse().ok()?;
            let word = it.next()?;
            let why = it.next().unwrap_or("").trim().to_string();
            let passed = match word {
                "passed" => Some(true),
                "failed" => Some(false),
                _ => None,
            };
            Some((i, passed, why))
        })
        .collect()
}

// ── what a Mac sends back ────────────────────────────────────────────────

/// CoderHelm's own Playwright for the desktop proof, pinned (the same as
/// `common::preview::PLAYWRIGHT`, the web driver's).
pub const PLAYWRIGHT: &str = "1.49.1";
/// The video encoder the desktop proof turns its recording into MP4 with
/// (`common::ui_proof::PACKAGES`' own).
pub const FFMPEG: &str = "@ffmpeg-installer/ffmpeg@1.1.0";

/// One media file a post may carry at most, in bytes.
pub const MEDIA_FILE_MAX: usize = 4 * 1024 * 1024;
/// One post's media at most, in bytes (under the server's 6 MB request
/// limit, with room for the results).
pub const POST_MAX: usize = 4 * 1024 * 1024 + 512 * 1024;
/// A round's media at most, in bytes.
pub const ROUND_MEDIA_MAX: usize = 120 * 1024 * 1024;
/// A round's media files at most.
pub const ROUND_FILES_MAX: usize = 200;

/// `POST /api/runner/runs/{run_id}/ui-proof`: multipart, one `meta` JSON
/// part (this) and the media as file parts named by their paths in the
/// results (`s0/head/a0.png`). A proof comes in one or more posts, `part`
/// of `parts`; the last carries everything the earlier ones didn't. It is
/// bound to the round as evidence is (`round`, `epoch`, `base_sha`, the
/// last posted `diff_hash`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ProofPost {
    pub round: u32,
    pub epoch: u64,
    pub base_sha: String,
    pub diff_hash: String,
    pub platform: Platform,
    /// The app, as the Mac found it.
    pub app: App,
    /// `results.json`, in the web driver's shape, every frame and video
    /// already through the redaction.
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub results: Value,
    /// 1-based.
    pub part: u32,
    pub parts: u32,
}

/// The Mac's proof as the run keeps it (the run's `ui_proof_mac`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct KeptProof {
    pub diff_hash: String,
    pub round: u32,
    pub platform: Option<Platform>,
    pub app: App,
    pub results: Value,
    /// The bucket key each media path was kept under.
    pub media: Vec<(String, String)>,
    pub at: String,
}

/// A media path a post may name: `s<n>/<head|base>/<file>` with a known
/// kind (PNG, MP4, WebM, GIF, a Playwright trace's zip), nothing else.
pub fn media_path_ok(p: &str) -> bool {
    let parts: Vec<&str> = p.split('/').collect();
    if parts.len() != 3 {
        return false;
    }
    let scen = parts[0]
        .strip_prefix('s')
        .is_some_and(|n| !n.is_empty() && n.len() <= 2 && n.chars().all(|c| c.is_ascii_digit()));
    let side = matches!(parts[1], "head" | "base");
    let file = parts[2];
    let name_ok = !file.is_empty()
        && file.len() <= 40
        && file
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
        && !file.starts_with('.');
    let kind_ok = [".png", ".mp4", ".webm", ".gif"]
        .iter()
        .any(|e| file.ends_with(e));
    scen && side && name_ok && kind_ok
}

/// Every media path the results name.
pub fn media_paths(results: &Value) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for sc in results["scenarios"].as_array().into_iter().flatten() {
        for side in ["head", "base"] {
            let leg = &sc["sides"][side];
            let mut add = |v: &Value| {
                if let Some(p) = v.as_str().filter(|p| !p.is_empty()) {
                    if !out.iter().any(|x| x == p) {
                        out.push(p.to_string());
                    }
                }
            };
            for a in leg["assertions"].as_array().into_iter().flatten() {
                add(&a["desktop"]);
                add(&a["desktop_full"]);
                add(&a["phone"]);
            }
            add(&leg["video"]);
            add(&leg["gif"]);
            add(&leg["trace"]);
        }
    }
    out
}

#[cfg(test)]
mod tests;
