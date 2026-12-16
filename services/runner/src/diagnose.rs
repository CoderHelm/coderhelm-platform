//! `coderhelm diagnose`: a problem report built locally and shown in full
//! before anything is sent. No code, diffs, ticket text, sessions,
//! environment, commands with arguments or paths inside repos; usernames
//! become "user" and the hostname is hashed. Sent only on an explicit yes;
//! `--save-only` keeps it in `~/.coderhelm/reports/<id>/`.

use std::io::{BufRead, Write};

use runner_api::poll::TeamState;
use sha2::{Digest, Sha256};

use crate::{claude, home, log, preflight};

/// The report's text.
pub fn bundle() -> String {
    let cfg = home::Config::load();
    let p = preflight::check(&TeamState::default(), &cfg.repos);
    let user = std::env::var("USER").unwrap_or_default();
    let host = std::process::Command::new("hostname")
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default();
    let host_hash = hex::encode(&Sha256::digest(host.as_bytes())[..6]);
    let os_version = if cfg!(target_os = "macos") {
        std::process::Command::new("/usr/bin/sw_vers")
            .arg("-productVersion")
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .unwrap_or_default()
    } else {
        std::fs::read_to_string("/etc/os-release")
            .unwrap_or_default()
            .lines()
            .find_map(|l| {
                l.strip_prefix("PRETTY_NAME=")
                    .map(|s| s.trim_matches('"').to_string())
            })
            .unwrap_or_default()
    };
    let auth_kind = claude::bin()
        .map(|b| {
            format!(
                "{:?}",
                claude::auth_status(&b, Some(&home::claude_dir())).kind
            )
        })
        .unwrap_or_else(|| "missing".into());
    let mut out = String::new();
    out.push_str("CoderHelm runner problem report\n\n");
    out.push_str(&format!("runner_version: {}\n", home::VERSION));
    out.push_str(&format!(
        "os: {:?} {} {}\n",
        preflight::os(),
        os_version,
        preflight::arch()
    ));
    out.push_str(&format!("host: {host_hash} (hashed)\n"));
    out.push_str(&format!("claude_version: {}\n", p.claude.version));
    out.push_str(&format!("claude_auth: {auth_kind}\n"));
    out.push_str(&format!("readiness: {:?}\n", p.readiness));
    for r in &p.repos {
        out.push_str(&format!("repo: {} ready={} {}\n", r.repo, r.ready, r.tool));
    }
    out.push_str(&format!("disk_free_mb: {}\n", p.disk_free_mb));
    if let Some(place) = crate::onpath::Place::here() {
        out.push_str(&format!(
            "coderhelm_on_path: {}\n",
            crate::onpath::ensure(&place).summary()
        ));
    }
    out.push_str(&format!("toolchain: {:?}\n", p.toolchain));
    out.push_str("\nlog (last 24 hours):\n");
    for l in log::recent(24) {
        let l = if user.len() > 1 {
            l.replace(&user, "user")
        } else {
            l
        };
        let l = if host.len() > 1 {
            l.replace(&host, &host_hash)
        } else {
            l
        };
        out.push_str(&l);
        out.push('\n');
    }
    // A last pass of the secret scan over every line.
    out.lines()
        .map(|l| {
            if runner_api::scan::text_hit(l).is_some() {
                "[hidden: looked like a secret]"
            } else {
                l
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn run(save_only: bool) -> i32 {
    // Fixed first, so the report shows how it stands now.
    let fixed = crate::onpath::heal("diagnose");
    if let Some((place, r)) = &fixed {
        for l in r.lines(place) {
            println!("{l}");
        }
    }
    let text = bundle();
    let id = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let dir = home::reports_dir().join(&id);
    let file = dir.join("report.txt");
    if home::write_private(&file, text.as_bytes()).is_err() {
        eprintln!("Couldn't save the report.");
        return 1;
    }
    println!("Send a problem report?");
    println!("This is everything that will be sent. It holds no code, no ticket text and no Claude session.\n");
    println!("{text}\n");
    println!("Saved to {}", file.display());
    if save_only {
        return 0;
    }
    print!("Send this to your CoderHelm admins and CoderHelm support? [y/N] ");
    let _ = std::io::stdout().flush();
    let mut a = String::new();
    let _ = std::io::stdin().lock().read_line(&mut a);
    if !a.trim().eq_ignore_ascii_case("y") {
        println!("Not sent. The report stays at {}", file.display());
        return 0;
    }
    let cfg = home::Config::load();
    let Ok(api) = crate::api::Api::new(&cfg) else {
        return 1;
    };
    let body = serde_json::json!({"report": text, "forward_to_coderhelm": true});
    match api.call::<_, serde_json::Value>(&cfg.device_id, "/api/runner/report", &body) {
        Ok(_) => {
            println!("Sent. Your admins can see it under Support.");
            0
        }
        Err(e) => {
            eprintln!(
                "Couldn't send it ({}). The report stays at {}",
                e.code(),
                file.display()
            );
            1
        }
    }
}
