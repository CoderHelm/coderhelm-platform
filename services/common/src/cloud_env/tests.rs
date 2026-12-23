use super::*;

fn step(name: &str, run: &str) -> Step {
    Step {
        name: name.into(),
        run: run.into(),
        ..Default::default()
    }
}

fn pg(version: &str) -> Service {
    Service {
        version: version.into(),
        user: "shop".into(),
        password: "shop".into(),
        database: "shop_test".into(),
        ..Service::new(ServiceKind::Postgres)
    }
}

fn none() -> BTreeSet<String> {
    BTreeSet::new()
}

/// The program that runs in the sandbox, tested as a program.
#[test]
fn the_runner_passes_its_own_tests() {
    let at = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/cloud_env/runner_test.py");
    let out = std::process::Command::new("python3")
        .arg("-B")
        .arg(at)
        .output()
        .expect("python3 runs");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn a_plan_travels_whole_whatever_its_text_holds() {
    let mut e = CloudEnv {
        steps: vec![step(
            "Quotes",
            "echo \"it's\" '''three''' \\n $HOME\nsecond line \u{e9}",
        )],
        ..Default::default()
    };
    e.env.insert("GREETING".into(), "a \"b\" ''' \\".into());
    let p = program(
        &e,
        &Plan::Run {
            command: "echo ''' && exit 3",
            locks: &[("yarn.lock".into(), "ab".into())],
            sha: "",
        },
    );
    let line = p.lines().rev().nth(1).unwrap();
    let b64 = line
        .strip_prefix("PLAN = json.loads(base64.b64decode(\"")
        .unwrap()
        .strip_suffix("\"))")
        .unwrap();
    use base64::Engine;
    let v: serde_json::Value = serde_json::from_slice(
        &base64::engine::general_purpose::STANDARD
            .decode(b64)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(v["command"], "echo ''' && exit 3");
    assert_eq!(v["steps"][0]["run"], e.steps[0].run);
    assert_eq!(v["env"]["GREETING"], "a \"b\" ''' \\");
    assert_eq!(
        (v["mode"].as_str(), v["locks"][0][1].as_str()),
        (Some("run"), Some("ab"))
    );
}

#[test]
fn no_two_teams_share_a_prepared_environment() {
    // Ids that turn into the same text once odd characters are replaced.
    let ids = [
        "TEAM#a",
        "TEAM_a",
        "TEAM/a",
        "team#a",
        "TEAM#a ",
        "TEAM#a/../b",
    ];
    let keys: BTreeSet<String> = ids
        .iter()
        .map(|t| archive_key(t, "fernway/shop", "abc"))
        .collect();
    assert_eq!(keys.len(), ids.len());
    let k = archive_key("TEAM#a", "fernway/shop", "../../abc");
    assert!(!k.contains("..") && k.ends_with("/abc.tgz"), "{k}");
    // A repository keeps its own, however it is written.
    assert_eq!(
        archive_key("T", "Fernway/Shop", "abc"),
        archive_key("T", "fernway/shop", "abc")
    );
    assert_ne!(
        archive_key("T", "fernway/shop-a", "abc"),
        archive_key("T", "fernway/shop_a", "abc")
    );
}

#[test]
fn a_repositorys_list_goes_over_the_teams() {
    let team = CloudEnv {
        tools: BTreeMap::from([
            ("node".into(), "20".into()),
            ("python".into(), "3.12".into()),
        ]),
        packages: vec!["libpq-dev".into()],
        services: vec![pg("14")],
        steps: vec![step("Team", "true")],
        env: BTreeMap::from([("TZ".into(), "UTC".into()), ("LANG".into(), "C".into())]),
        size: Some(Size::Small),
        checks: vec!["make test".into()],
    };
    let repo = CloudEnv {
        tools: BTreeMap::from([("node".into(), "22".into())]),
        packages: vec!["libpq-dev".into(), "ffmpeg".into()],
        services: vec![pg("16")],
        steps: vec![step("Repo", "npm ci")],
        env: BTreeMap::from([("TZ".into(), "America/New_York".into())]),
        size: None,
        checks: vec![],
    };
    let e = repo.over(&team);
    assert_eq!(
        (e.tools["node"].as_str(), e.tools["python"].as_str()),
        ("22", "3.12")
    );
    assert_eq!(e.packages, ["libpq-dev", "ffmpeg"]);
    assert_eq!(e.services, [pg("16")]);
    assert_eq!(
        e.steps.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
        ["Team", "Repo"]
    );
    assert_eq!(
        (e.env["TZ"].as_str(), e.env["LANG"].as_str()),
        ("America/New_York", "C")
    );
    assert_eq!((e.size, e.checks.len()), (Some(Size::Small), 1));
    assert_eq!(CloudEnv::default().over(&team), team);
}

#[test]
fn what_a_person_enters_is_checked_in_their_words() {
    let with = |f: &dyn Fn(&mut CloudEnv)| {
        let mut e = CloudEnv::default();
        f(&mut e);
        e.validate(&BTreeSet::from(["PACKAGES_TOKEN".to_string()]))
    };
    assert!(with(&|_| ()).is_ok());
    assert!(with(&|e| {
        e.tools.insert("node".into(), "22".into());
        e.packages.push("libstdc++6".into());
        e.services.push(pg("16"));
        e.steps.push(Step {
            secrets: vec!["PACKAGES_TOKEN".into()],
            dir: "apps/web".into(),
            ..step("Install", "npm ci")
        });
        e.env.insert(
            "DATABASE_URL".into(),
            "postgres://shop:shop@localhost/shop_test".into(),
        );
    })
    .is_ok());
    let bad: Vec<(&dyn Fn(&mut CloudEnv), &str)> = vec![
        (
            &|e| {
                e.tools.insert("cobol".into(), "1".into());
            },
            "isn't a language",
        ),
        (
            &|e| {
                e.tools.insert("node".into(), "20; curl x".into());
            },
            "isn't a version",
        ),
        (
            &|e| {
                e.tools.insert("node".into(), "-v".into());
            },
            "isn't a version",
        ),
        (&|e| e.packages.push("-o APT::x".into()), "package name"),
        (&|e| e.packages.push("a;reboot".into()), "package name"),
        (&|e| e.services = vec![pg("16"), pg("15")], "listed twice"),
        (&|e| e.services = vec![pg("16.2")], "main number"),
        (
            &|e| {
                e.services = vec![Service {
                    user: "a'b".into(),
                    ..pg("")
                }]
            },
            "letters, digits",
        ),
        (&|e| e.steps.push(step("", "true")), "Step 1 needs a name"),
        (
            &|e| {
                e.steps.push(Step {
                    dir: "../other".into(),
                    ..step("S", "true")
                })
            },
            "folder",
        ),
        (
            &|e| {
                e.steps.push(Step {
                    dir: "/etc".into(),
                    ..step("S", "true")
                })
            },
            "folder",
        ),
        (
            &|e| {
                e.steps.push(Step {
                    secrets: vec!["NOPE".into()],
                    ..step("S", "true")
                })
            },
            "isn't saved",
        ),
        (
            &|e| {
                e.steps.push(step(
                    "S",
                    &format!("curl -H \"Authorization: Bearer {}{}\"", "gh", "p_abcdefgh"),
                ))
            },
            "Save it as a secret",
        ),
        (
            &|e| {
                e.env.insert("PACKAGES_TOKEN".into(), "x".into());
            },
            "Keep one",
        ),
        (
            &|e| {
                e.env.insert("LD_PRELOAD".into(), "x".into());
            },
            "Use another name",
        ),
        (
            &|e| {
                e.env.insert("https_proxy".into(), "x".into());
            },
            "Use another name",
        ),
        (
            &|e| {
                e.env.insert("A".into(), "x\ny".into());
            },
            "one line",
        ),
    ];
    for (f, want) in bad {
        let got = with(f).unwrap_err();
        assert!(got.contains(want), "{got} (wanted {want})");
    }
}

#[test]
fn a_secret_long_enough_to_hide_is_taken_and_never_repeated() {
    assert!(check_secret("fixture-value-1").is_ok());
    for bad in ["short", "       x       ", "with\0zero-byte"] {
        let e = check_secret(bad).unwrap_err();
        assert!(!e.contains(bad), "{e}");
    }
    assert!(check_secret(&"x".repeat(MAX_SECRET_CHARS + 1)).is_err());
    for name in [
        "PATH",
        "AWS_SECRET_ACCESS_KEY",
        "GITHUB_TOKEN",
        "coderhelm_x",
        "1A",
        "A-B",
        "",
    ] {
        assert!(check_name(name).is_err(), "{name}");
    }
    assert!(check_name("NPM_TOKEN").is_ok());
}

#[test]
fn a_new_lock_file_or_step_asks_for_a_new_environment_and_a_new_check_does_not() {
    let tree = |sha: &str| {
        vec![
            ("apps/web/package-lock.json".to_string(), sha.to_string()),
            ("node_modules/x/yarn.lock".to_string(), "z".to_string()),
            ("api/requirements-dev.txt".to_string(), "r".to_string()),
            ("README.md".to_string(), sha.to_string()),
        ]
    };
    let locks = locks_of(&tree("1"));
    assert_eq!(
        locks.iter().map(|l| l.0.as_str()).collect::<Vec<_>>(),
        ["api/requirements-dev.txt", "apps/web/package-lock.json"]
    );
    let e = CloudEnv {
        steps: vec![step("Install", "npm ci")],
        ..Default::default()
    };
    let was = e.fingerprint(&locks);
    assert_ne!(was, e.fingerprint(&locks_of(&tree("2"))));
    let checked = CloudEnv {
        checks: vec!["npm test".into()],
        size: Some(Size::Large),
        ..e.clone()
    };
    assert_eq!(was, checked.fingerprint(&locks));
    let other = CloudEnv {
        steps: vec![step("Install", "npm ci --force")],
        ..e
    };
    assert_ne!(was, other.fingerprint(&locks));
}

#[test]
fn reports_are_read_and_anything_else_is_output() {
    let log = "npm notice\n===CODERHELM_ENV {\"event\": \"step\", \"name\": \"Install\", \"seconds\": 4}===\n===CODERHELM_ENV {\"event\": \"failed\", \"step\": \"Seed\", \"code\": 2, \"last\": [\"no table\"]}===\n===CODERHELM_ENV nonsense===\n";
    assert_eq!(
        events(log),
        [
            Event::Step {
                name: "Install".into(),
                seconds: 4
            },
            Event::Failed {
                step: "Seed".into(),
                code: 2,
                last: vec!["no table".into()]
            },
        ]
    );
    assert_eq!(without_events(log), "npm notice");
    assert!(none().is_empty());
}

#[test]
fn an_image_is_a_service_only_when_it_is_that_service() {
    use ServiceKind::*;
    for (image, want) in [
        ("postgres:16-alpine", Some(Postgres)),
        ("docker.io/library/postgres", Some(Postgres)),
        ("registry.example.com:5000/mirror/redis:7", Some(Redis)),
        ("mysql@sha256:abc", Some(Mysql)),
        ("postgis/postgis:16", None),
        ("rabbitmq:3", None),
        ("", None),
    ] {
        assert_eq!(ServiceKind::of_image(image), want, "{image}");
    }
}
