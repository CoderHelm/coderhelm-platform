//! zq. An app's repository had a workflow for tests on real phones, a
//! reusable one no pull request starts by itself, beside its unit test and
//! type check workflows. CoderHelm took its test environment from the first
//! job that seemed to run tests, which was the phone one: it named a folder
//! `test/` in a zip command and installed one Python tool. So a Node
//! repository was set up as Python. After a cache restore the environment
//! counted as complete, `npm ci` was skipped, and every test "failed" for a
//! missing test runner.
//!
//! Guarantee: the environment is the one of the job that runs the unit
//! tests on a pull request, its composite actions' steps included. The
//! language is the one its tests run in. A Node restore always installs, and
//! an install that left no packages is a failed install, never a claim
//! about the tests.

use common::test_env::{self, Kind};

const DEVICES: &str = r#"
name: Devices
on:
  workflow_call:
jobs:
  devices:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      # Package the test folder for the device farm.
      - run: pip install device-uploader
      - run: |
          npm ci
          zip -r bundle.zip test/ package.json
          python scripts/upload.py bundle.zip
"#;

const UNIT: &str = r#"
name: Unit tests
on:
  pull_request:
jobs:
  unit:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: ./.github/actions/setup
      - run: npm test -- --ci
"#;

const SETUP: &str = r#"
name: Setup
runs:
  using: composite
  steps:
    - uses: actions/setup-node@v4
      with:
        node-version-file: .nvmrc
    - run: npm ci --legacy-peer-deps
      shell: bash
"#;

fn env() -> test_env::TestEnv {
    let files = [
        (".github/workflows/devices.yml", DEVICES),
        (".github/workflows/unit.yml", UNIT),
        (".github/actions/setup/action.yml", SETUP),
    ]
    .map(|(p, t)| (p.to_string(), t.to_string()));
    let tree = ["package.json", "package-lock.json", ".nvmrc", "src/a.ts"].map(str::to_string);
    test_env::from_workflows(&files, &tree).expect("the unit test job")
}

#[test]
fn the_environment_is_the_unit_test_jobs() {
    let e = env();
    assert!(e.source.contains("unit"), "{}", e.source);
    assert_eq!(e.kind, Kind::Node);
    assert_eq!(e.test, vec!["npm test -- --ci"]);
    assert!(
        e.install.iter().any(|l| l == "npm ci --legacy-peer-deps"),
        "the composite action's install: {:?}",
        e.install
    );
    assert!(e.manifests.iter().any(|m| m == "package-lock.json"));
}

#[test]
fn a_restore_still_installs_and_no_packages_is_a_failed_install() {
    let e = env();
    assert!(!e.restore_is_complete());
    let script = e.wrap("npx jest");
    let install = script.find("npm ci --legacy-peer-deps").unwrap();
    let proof = script.find("the install left no packages").unwrap();
    let ran = script.find("npx jest").unwrap();
    assert!(install < proof && proof < ran, "{script}");
    assert!(!script.contains("venv"), "{script}");
}

/// The script itself, run by a shell with a package manager that installs
/// nothing: the install is reported failed.
#[test]
fn the_script_says_the_install_failed_when_it_left_nothing() {
    let dir = std::env::temp_dir().join(format!("coderhelm-zq-{}", std::process::id()));
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::write(
        dir.join("package.json"),
        r#"{"dependencies": {"left": "1"}}"#,
    )
    .unwrap();
    for tool in ["npm", "n"] {
        let f = bin.join(tool);
        std::fs::write(&f, "#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
    let run = |script: &str| {
        let path = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let out = std::process::Command::new("bash")
            .arg("-c")
            .arg(script)
            .current_dir(&dir)
            .env("PATH", path)
            .env("CODERHELM_ENV", dir.join("env"))
            .output()
            .expect("bash runs");
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    let script = env().wrap("true");
    assert!(run(&script).contains(test_env::INSTALL_FAILED));
    std::fs::create_dir_all(dir.join("node_modules")).unwrap();
    let said = run(&script);
    assert!(!said.contains(test_env::INSTALL_FAILED), "{said}");
    let _ = std::fs::remove_dir_all(&dir);
}
