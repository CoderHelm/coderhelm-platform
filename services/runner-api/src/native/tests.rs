use super::*;
use std::collections::HashMap;

fn repo(files: &[(&str, &str)]) -> (Vec<String>, HashMap<String, String>) {
    let list = files.iter().map(|(p, _)| p.to_string()).collect();
    let map = files
        .iter()
        .map(|(p, t)| (p.to_string(), t.to_string()))
        .collect();
    (list, map)
}

fn detect_in(files: &[(&str, &str)]) -> Option<App> {
    let (list, map) = repo(files);
    detect(&list, &|p| map.get(p).cloned())
}

#[test]
fn an_expo_app_is_found_with_its_ids_and_scheme() {
    let app = detect_in(&[
        ("mobile/package.json", r#"{"dependencies":{"expo":"~52.0.0","react-native":"0.76.0"}}"#),
        (
            "mobile/app.json",
            r#"{"expo":{"name":"Fernway","scheme":"fernway","ios":{"bundleIdentifier":"com.fernway.shop"},"android":{"package":"com.fernway.shop"}}}"#,
        ),
        ("README.md", ""),
    ])
    .unwrap();
    assert_eq!(app.stack, Some(Stack::Expo));
    assert_eq!(app.dir, "mobile");
    assert_eq!(app.platforms, vec![Platform::Ios, Platform::Android]);
    assert_eq!(app.ios_id, "com.fernway.shop");
    assert_eq!(app.android_id, "com.fernway.shop");
    assert_eq!(app.scheme, "fernway");
    assert_eq!(app.line(), "an Expo app (iOS and Android) in `mobile`");
    // No native code, no plugins, no development client: Expo Go opens it.
    assert!(app.expo_go && !app.dev_client);
}

#[test]
fn an_expo_app_with_a_development_client_and_a_simulator_profile() {
    let app = detect_in(&[
        ("package.json", r#"{"dependencies":{"expo":"~52.0.0","expo-dev-client":"~5.0.0"}}"#),
        ("app.json", r#"{"expo":{"scheme":"fernway","plugins":["expo-camera"],"ios":{"bundleIdentifier":"com.fernway.shop"}}}"#),
        ("eas.json", r#"{"build":{"production":{},"development":{"developmentClient":true},"sim":{"ios":{"simulator":true}}}}"#),
    ])
    .unwrap();
    assert_eq!(app.eas_profile, "sim");
    assert!(app.dev_client && !app.expo_go);
    assert_eq!(
        dev_client_link("fernway", 8081),
        "fernway://expo-development-client/?url=http%3A%2F%2Flocalhost%3A8081"
    );
    let f = maestro_flow_with(
        &fernway_scenario(),
        "com.fernway.shop",
        "fernway",
        Platform::Ios,
        &dev_client_link("fernway", 8081),
    )
    .unwrap();
    assert!(
        f.yaml
            .contains("clearState: true\n- openLink: \"fernway://expo-development-client/"),
        "{}",
        f.yaml
    );
    assert_eq!(
        native_inputs(&[
            "App.tsx".into(),
            "src/Cart.tsx".into(),
            "package.json".into(),
            "app.json".into(),
            "ios/Podfile".into(),
            "eas.json".into()
        ]),
        vec!["app.json", "eas.json", "ios/Podfile", "package.json"]
    );
}

#[test]
fn a_bare_react_native_app_reads_its_native_folders() {
    let app = detect_in(&[
        ("package.json", r#"{"dependencies":{"react-native":"0.76.0"}}"#),
        ("ios/Fernway.xcodeproj/project.pbxproj", "PRODUCT_BUNDLE_IDENTIFIER = com.fernway.shopTests;\nPRODUCT_BUNDLE_IDENTIFIER = com.fernway.shop;\n"),
        ("ios/Fernway.xcworkspace/contents.xcworkspacedata", ""),
        ("android/app/build.gradle", "android {\n  defaultConfig {\n    applicationId \"com.fernway.shop\"\n  }\n}\n"),
    ])
    .unwrap();
    assert_eq!(app.stack, Some(Stack::ReactNative));
    assert_eq!(app.platforms, vec![Platform::Ios, Platform::Android]);
    assert_eq!(app.ios_id, "com.fernway.shop");
    assert_eq!(app.android_id, "com.fernway.shop");
    assert_eq!(app.xcode, "ios/Fernway.xcworkspace");
}

#[test]
fn flutter_xcode_gradle_electron_and_a_mac_app_are_told_apart() {
    let f = detect_in(&[
        (
            "pubspec.yaml",
            "name: fernway\nflutter:\n  uses-material-design: true\n",
        ),
        (
            "android/app/build.gradle.kts",
            "applicationId = \"com.fernway.shop\"\n",
        ),
    ])
    .unwrap();
    assert_eq!(f.stack, Some(Stack::Flutter));
    assert_eq!(f.platforms, vec![Platform::Android]);
    assert_eq!(f.android_id, "com.fernway.shop");

    let x = detect_in(&[(
        "Fernway.xcodeproj/project.pbxproj",
        "SDKROOT = iphoneos;\nPRODUCT_BUNDLE_IDENTIFIER = com.fernway.shop;\n",
    )])
    .unwrap();
    assert_eq!(x.stack, Some(Stack::Xcode));
    assert_eq!(x.platforms, vec![Platform::Ios]);
    assert_eq!(x.xcode, "Fernway.xcodeproj");

    let g = detect_in(&[(
        "app/build.gradle.kts",
        "plugins { id(\"com.android.application\") }\nandroid { defaultConfig { applicationId = \"com.fernway.shop\" } }\n",
    )])
    .unwrap();
    assert_eq!(g.stack, Some(Stack::Gradle));
    assert_eq!(g.android_id, "com.fernway.shop");
    let g2 = detect_in(&[(
        "app/build.gradle",
        "apply plugin: 'com.android.application'\n    applicationId 'com.fernway.shop'\n",
    )])
    .unwrap();
    assert_eq!(g2.android_id, "com.fernway.shop");

    let e = detect_in(&[(
        "package.json",
        r#"{"main":"main.js","devDependencies":{"electron":"33.0.0"}}"#,
    )])
    .unwrap();
    assert_eq!(e.stack, Some(Stack::Electron));
    assert_eq!(e.platforms, vec![Platform::Desktop]);
    assert_eq!(e.entry, "main.js");
    let forge = detect_in(&[(
        "desktop/package.json",
        r#"{"main":".vite/build/main.js","devDependencies":{"@electron-forge/cli":"7.5.0"}}"#,
    )])
    .unwrap();
    assert_eq!(forge.stack, Some(Stack::Electron));
    assert_eq!(forge.dir, "desktop");

    let m = detect_in(&[(
        "Fernway.xcodeproj/project.pbxproj",
        "SDKROOT = macosx;\nMACOSX_DEPLOYMENT_TARGET = 14.0;\n",
    )])
    .unwrap();
    assert_eq!(m.stack, Some(Stack::MacApp));
    assert!(m.platforms.is_empty());
    assert!(Toolchain::default().proves(&m).is_empty());

    assert!(detect_in(&[("package.json", r#"{"dependencies":{"next":"15"}}"#)]).is_none());
}

#[test]
fn a_mac_without_xcode_is_told_what_to_install() {
    let t = Toolchain {
        node: "24.1.0".into(),
        ..Default::default()
    };
    let miss: Vec<String> = t
        .missing(Platform::Ios, Stack::Expo)
        .into_iter()
        .map(|m| m.what)
        .collect();
    assert_eq!(miss, vec!["Xcode", "an iOS simulator runtime", "Maestro"]);
    let android: Vec<String> = t
        .missing(Platform::Android, Stack::Gradle)
        .into_iter()
        .map(|m| m.what)
        .collect();
    assert!(android.contains(&"the Android SDK with the emulator".to_string()));
    assert!(t.missing(Platform::Desktop, Stack::Electron).is_empty());
    assert!(!t
        .missing(Platform::Desktop, Stack::Electron)
        .iter()
        .any(|m| m.what == "Maestro"));
}

#[test]
fn the_tool_lines_go_to_the_server_and_back() {
    let t = Toolchain {
        xcode: "16.2".into(),
        ios_runtimes: vec!["iOS 17.5".into(), "iOS 18.2".into()],
        android_sdk: true,
        avdmanager: true,
        android_images: vec![
            "android-34;google_apis;arm64-v8a".into(),
            "android-35;google_apis;arm64-v8a".into(),
        ],
        maestro: "1.39.13".into(),
        java: "17".into(),
        node: "22.1.0".into(),
        flutter: String::new(),
        eas: "16.3.0".into(),
    };
    let lines = t.lines();
    assert_eq!(
        lines,
        vec![
            ("xcode".to_string(), "16.2".to_string()),
            ("ios-simulator".into(), "18.2".into()),
            ("android-emulator".into(), "35".into()),
            ("maestro".into(), "1.39.13".into()),
            ("eas-cli".into(), "16.3.0".into()),
        ]
    );
    let back = Toolchain::from_lines(&lines);
    assert_eq!(
        back.ready_platforms(),
        vec![Platform::Ios, Platform::Android]
    );
    assert!(Toolchain::from_lines(&[("node".into(), "22".into())])
        .ready_platforms()
        .is_empty());
}

#[test]
fn the_tools_answers_are_read() {
    assert_eq!(
        parse_xcode_version("Xcode 16.2\nBuild version 16C5032a\n"),
        "16.2"
    );
    assert_eq!(
        parse_xcode_version("xcode-select: error: tool 'xcodebuild' requires Xcode"),
        ""
    );
    let rt = r#"{"runtimes":[
        {"name":"iOS 17.5","version":"17.5","identifier":"com.apple.CoreSimulator.SimRuntime.iOS-17-5","isAvailable":true,
         "supportedDeviceTypes":[{"identifier":"com.apple.CoreSimulator.SimDeviceType.iPhone-15"}]},
        {"name":"iOS 18.2","version":"18.2","identifier":"com.apple.CoreSimulator.SimRuntime.iOS-18-2","isAvailable":true,
         "supportedDeviceTypes":[
            {"identifier":"com.apple.CoreSimulator.SimDeviceType.iPhone-SE-3rd-generation"},
            {"identifier":"com.apple.CoreSimulator.SimDeviceType.iPhone-16-Pro-Max"},
            {"identifier":"com.apple.CoreSimulator.SimDeviceType.iPhone-16"},
            {"identifier":"com.apple.CoreSimulator.SimDeviceType.iPhone-15"}]},
        {"name":"watchOS 11.2","version":"11.2","identifier":"w","isAvailable":true},
        {"name":"iOS 16.4","version":"16.4","identifier":"old","isAvailable":false}]}"#;
    assert_eq!(parse_simctl_runtimes(rt), vec!["iOS 17.5", "iOS 18.2"]);
    assert_eq!(
        pick_simulator(rt),
        Some((
            "com.apple.CoreSimulator.SimRuntime.iOS-18-2".into(),
            "com.apple.CoreSimulator.SimDeviceType.iPhone-16".into()
        ))
    );
    assert_eq!(pick_simulator(r#"{"runtimes":[]}"#), None);
    let imgs = parse_system_images(&[
        "/sdk/system-images/android-34/default/arm64-v8a/system.img".into(),
        "/sdk/system-images/android-35/google_apis/arm64-v8a/system.img".into(),
        "/sdk/system-images/android-35/google_apis/x86_64/system.img".into(),
    ]);
    assert_eq!(
        pick_image(&imgs, true).as_deref(),
        Some("android-35;google_apis;arm64-v8a")
    );
    assert_eq!(
        pick_image(&imgs, false).as_deref(),
        Some("android-35;google_apis;x86_64")
    );
    assert_eq!(parse_maestro_version("\n1.39.13\n"), "1.39.13");
    assert_eq!(
        parse_java_major("openjdk version \"17.0.12\" 2024-07-16"),
        "17"
    );
    assert_eq!(parse_java_major("java version \"1.8.0_401\""), "8");
}

fn fernway_scenario() -> Value {
    json!({
        "criterion": "The cart shows one total line",
        "page": "/cart",
        "steps": [
            {"do": "goto", "path": "/cart"},
            {"do": "click", "target": {"by": "role", "role": "button", "name": "Add Trail mug"}},
            {"do": "fill", "target": {"by": "label", "text": "Promo code"}, "value": "FERN10"},
            {"do": "expect", "target": {"by": "text", "text": "Total"}, "says": "The cart shows a total"},
            {"do": "expect_url", "contains": "/cart", "says": "The address stays on the cart"},
            {"do": "expect", "target": {"by": "text", "text": "Subtotal"}, "state": "hidden", "says": "No second total line"}
        ]
    })
}

#[test]
fn a_scenario_becomes_a_maestro_flow_with_a_frame_after_each_assertion() {
    let f = maestro_flow(
        &fernway_scenario(),
        "com.fernway.shop",
        "fernway",
        Platform::Ios,
    )
    .unwrap();
    assert!(f
        .yaml
        .starts_with("appId: com.fernway.shop\n---\n- launchApp:"));
    assert!(f.yaml.contains("clearState: true"));
    assert!(f.yaml.contains("- openLink: \"fernway://cart\""));
    assert!(f.yaml.contains("- tapOn: \"Add Trail mug\""));
    assert!(f
        .yaml
        .contains("- tapOn: \"Promo code\"\n- inputText: \"FERN10\""));
    assert!(f
        .yaml
        .contains("- assertVisible:\n    text: \".*Total.*\"\n- takeScreenshot: a0"));
    assert!(f
        .yaml
        .contains("- assertNotVisible:\n    text: \".*Subtotal.*\"\n- takeScreenshot: a2"));
    assert_eq!(f.assertions.len(), 3);
    assert_eq!(
        f.skipped,
        vec![(1, "an app has no address to check".to_string())]
    );
    // Without a link scheme the app is opened on its first screen, and said.
    let g = maestro_flow(
        &fernway_scenario(),
        "com.fernway.shop",
        "",
        Platform::Android,
    )
    .unwrap();
    assert!(!g.yaml.contains("openLink"));
    assert!(g.notes[0].contains("no link scheme"));
}

#[test]
fn a_scenario_that_isnt_one_is_refused() {
    let mut s = fernway_scenario();
    s["steps"][1] = json!({"do": "eval", "script": "x"});
    assert!(maestro_flow(&s, "com.fernway.shop", "", Platform::Ios)
        .unwrap_err()
        .contains("step 2"));
    let mut s = fernway_scenario();
    s["steps"][1]["target"] = json!({"by": "css", "selector": "#x"});
    assert!(maestro_flow(&s, "com.fernway.shop", "", Platform::Ios).is_err());
    let mut s = fernway_scenario();
    s["steps"][0] = json!({"do": "goto", "path": "https://elsewhere.example/x"});
    assert!(maestro_flow(&s, "com.fernway.shop", "", Platform::Ios).is_err());
    assert!(maestro_flow(&fernway_scenario(), "", "", Platform::Ios).is_err());
    assert!(maestro_flow(&fernway_scenario(), "com.x; rm -rf /", "", Platform::Ios).is_err());
    // Quotes and regex signs in a text stay text.
    let mut s = fernway_scenario();
    s["steps"][3]["target"]["text"] = json!("Total (2 items) \"now\"");
    let f = maestro_flow(&s, "com.fernway.shop", "", Platform::Ios).unwrap();
    assert!(
        f.yaml
            .contains(r#"text: ".*Total \\(2 items\\) \"now\".*""#),
        "{}",
        f.yaml
    );
}

#[test]
fn a_leg_is_read_from_the_frames_the_run_left() {
    let f = maestro_flow(
        &fernway_scenario(),
        "com.fernway.shop",
        "fernway",
        Platform::Ios,
    )
    .unwrap();
    // The head: every frame there.
    let head = read_leg(
        &f,
        "s0/head",
        &LegRun {
            ran: true,
            why: "",
            exit_ok: true,
            frames: &["a0.png".into(), "a2.png".into()],
            error: "",
            video: "s0/head/video.mp4",
            secs: 12.0,
        },
    );
    let a = head["assertions"].as_array().unwrap();
    assert_eq!(a[0]["passed"], true);
    assert_eq!(a[0]["phone"], "s0/head/a0.png");
    assert!(a[1]["passed"].is_null());
    assert_eq!(a[2]["passed"], true);
    // The base: the first assertion failed and the rest didn't run.
    let base = read_leg(
        &f,
        "s0/base",
        &LegRun {
            ran: true,
            why: "",
            exit_ok: false,
            frames: &["a0-failed.png".into()],
            error: "Assertion is false: \".*Total.*\" is visible",
            video: "",
            secs: 9.0,
        },
    );
    let a = base["assertions"].as_array().unwrap();
    assert_eq!(a[0]["passed"], false);
    assert_eq!(a[0]["phone"], "s0/base/a0-failed.png");
    assert!(a[2]["passed"].is_null());
    assert_eq!(a[2]["error"], "an earlier step failed");
    let none = read_leg(
        &f,
        "s0/base",
        &LegRun {
            ran: false,
            why: "the base didn't build",
            exit_ok: false,
            frames: &[],
            error: "",
            video: "",
            secs: 0.0,
        },
    );
    assert_eq!(none["ran"], false);
    assert_eq!(
        maestro_error("Running flow\n> Assert that \".*Total.*\" is visible... FAILED\nAssertion is false: \".*Total.*\" is visible\n\n"),
        "Assertion is false: \".*Total.*\" is visible"
    );
}

#[test]
fn a_frame_with_a_real_address_or_a_held_value_is_caught() {
    let held = vec!["fw_live_8c1d2e".to_string()];
    assert!(hit("Signed in as buyer@example.com", &held).is_none());
    assert!(hit("Signed in as ana@fernway.shop", &held).is_some());
    assert!(hit("Call (555) 010-0199", &held).is_some());
    assert!(hit("Total $42.00 on 12/21", &held).is_none());
    assert!(hit("key fw_live_8c1d2e", &held).is_some());
    assert!(hit("key fw_live 8c1d2e", &["fw_live8c1d2e".into()]).is_some());
}

#[test]
fn the_cloud_uses_a_web_build_then_screenshot_tests_then_the_teams_ci() {
    let app = App {
        stack: Some(Stack::Expo),
        platforms: vec![Platform::Ios, Platform::Android],
        ..Default::default()
    };
    let web = json!({"dependencies":{"expo":"52","react-native-web":"0.19"},"scripts":{"web":"expo start --web"}});
    assert_eq!(
        cloud(&app, &[], &[], &[], Some(&web)),
        Cloud::WebBuild {
            script: "web".into()
        }
    );
    let web2 = json!({"dependencies":{"expo":"52","react-native-web":"0.19"}});
    assert_eq!(
        cloud(&app, &[], &[], &[], Some(&web2)),
        Cloud::WebBuild {
            script: "expo start --web".into()
        }
    );
    let eas = vec![(
        ".eas/workflows/e2e.yml".to_string(),
        "name: Fernway end to end\njobs:\n  build:\n    type: build\n  maestro:\n    type: maestro\n    needs: [build]\n".to_string(),
    )];
    assert_eq!(
        cloud(&app, &[], &[], &eas, None),
        Cloud::TeamCi {
            workflow: ".eas/workflows/e2e.yml".into(),
            job: "Fernway end to end".into(),
            tool: "EAS Workflows with Maestro".into()
        }
    );
    let changed = vec![
        "app/src/test/snapshots/images/CartScreen.png".to_string(),
        "app/src/main/java/Cart.kt".to_string(),
    ];
    let files = vec!["app/build.gradle.kts".to_string()];
    let wf = vec![(
        ".github/workflows/android.yml".to_string(),
        "name: Android\njobs:\n  shots:\n    steps:\n      - run: ./gradlew verifyRoborazziDebug\n"
            .to_string(),
    )];
    assert_eq!(
        cloud(&app, &files, &changed, &wf, None),
        Cloud::ScreenshotTests {
            tool: "Roborazzi".into(),
            pictures: vec!["app/src/test/snapshots/images/CartScreen.png".into()]
        }
    );
    let wf = vec![(
        ".github/workflows/e2e.yml".to_string(),
        "name: Mobile end to end\njobs:\n  e2e:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: reactivecircus/android-emulator-runner@v2\n        with:\n          script: maestro test .maestro\n".to_string(),
    )];
    assert_eq!(
        cloud(
            &app,
            &files,
            &["app/src/main/java/Cart.kt".into()],
            &wf,
            None
        ),
        Cloud::TeamCi {
            workflow: ".github/workflows/e2e.yml".into(),
            job: "Mobile end to end".into(),
            tool: "the Android emulator runner".into()
        }
    );
    match cloud(&app, &files, &[], &[], None) {
        Cloud::NotVerified { why } => assert_eq!(why, NEEDS_MAC),
        other => panic!("{other:?}"),
    }
}

#[test]
fn only_media_paths_of_the_results_shape_are_taken() {
    assert!(media_path_ok("s0/head/a0.png"));
    assert!(media_path_ok("s5/base/video.mp4"));
    assert!(media_path_ok("s1/head/a2-failed.png"));
    assert!(!media_path_ok("../etc/passwd"));
    assert!(!media_path_ok("s0/head/../../x.png"));
    assert!(!media_path_ok("s0/middle/a0.png"));
    assert!(!media_path_ok("s0/head/a0.sh"));
    assert!(!media_path_ok("s0/head/.png"));
    assert!(!media_path_ok("s100/head/a0.png"));
    let f = maestro_flow(&fernway_scenario(), "com.fernway.shop", "", Platform::Ios).unwrap();
    let leg = read_leg(
        &f,
        "s0/head",
        &LegRun {
            ran: true,
            why: "",
            exit_ok: true,
            frames: &["a0.png".into()],
            error: "",
            video: "s0/head/video.mp4",
            secs: 1.0,
        },
    );
    let results = json!({"scenarios": [{"sides": {"head": leg, "base": {"ran": false}}}]});
    assert_eq!(
        media_paths(&results),
        vec!["s0/head/a0.png", "s0/head/video.mp4"]
    );
}

#[test]
fn your_mac_shows_four_checks_with_what_to_run() {
    let c = checks(&Toolchain {
        node: "24.1.0".into(),
        ..Default::default()
    });
    let keys: Vec<&str> = c.iter().map(|x| x.key.as_str()).collect();
    assert_eq!(keys, vec!["ios", "android", "maestro", "eas"]);
    assert!(c.iter().all(|x| !x.ok));
    assert_eq!(c[0].detail, "Missing: Xcode, an iOS simulator runtime");
    assert!(c[0].fix.contains("App Store"));
    assert!(c[2].fix.contains("get.maestro.mobile.dev"));
    let ready = checks(&Toolchain {
        xcode: "16.2".into(),
        ios_runtimes: vec!["iOS 18.2".into()],
        maestro: "1.39.13".into(),
        eas: "16.3.0".into(),
        ..Default::default()
    });
    assert!(ready[0].ok && ready[2].ok && ready[3].ok && !ready[1].ok);
    assert_eq!(ready[0].detail, "Xcode 16.2, iOS 18.2");
    assert!(ready[0].fix.is_empty());
}

#[test]
fn device_farm_is_off_until_a_team_turns_it_on_and_keeps_its_caps() {
    let d = DeviceFarm::default();
    assert!(!d.on);
    assert_eq!(d.fits(3, 0).unwrap_err(), "AWS Device Farm is off");
    let on = DeviceFarm { on: true, ..d };
    assert!(on.fits(3, 0).is_ok());
    assert!(on.fits(11, 0).unwrap_err().contains("cap is 10"));
    assert!(on.fits(5, 2_450).unwrap_err().contains("$25"));
    assert_eq!(
        on.cost_line(),
        "Billed by AWS to your account at $0.17 a device minute: at most 10 minutes ($1.70) a run and $25 a month."
    );
}

#[test]
fn a_scenario_becomes_an_appium_test_that_reports_each_assertion() {
    let t = appium_test(&fernway_scenario(), "com.fernway.shop").unwrap();
    assert!(t.contains("opts.app_package = \"com.fernway.shop\""));
    assert!(t.contains("    find(\"Add Trail mug\").click()"));
    assert!(t.contains("el.send_keys(\"FERN10\")"));
    assert!(t.contains("    check(0, \"Total\", True)"));
    assert!(t.contains("CODERHELM 1 skipped"));
    assert!(t.contains("    check(2, \"Subtotal\", False)"));
    assert!(appium_test(&fernway_scenario(), "com.x\"; import os").is_err());
    let log = "noise\n[out] CODERHELM 0 passed\n[out] CODERHELM 1 skipped an app has no address to check\nCODERHELM 2 failed \"Subtotal\" is still on the screen\n";
    assert_eq!(
        read_device_farm_log(log),
        vec![
            (0, Some(true), String::new()),
            (1, None, "an app has no address to check".to_string()),
            (
                2,
                Some(false),
                "\"Subtotal\" is still on the screen".to_string()
            )
        ]
    );
}
