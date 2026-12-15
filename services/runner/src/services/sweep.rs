//! Cleanup by label (section 4.5): what a crash, a sleep or a lost lease
//! left behind. The sweep runs at daemon start, on wake and every hour,
//! and touches only containers, volumes and networks carrying
//! `com.coderhelm.run` whose compose project is one the runner names
//! (`ch-<run8>-<round>`), and never a round still held. Images the runner
//! pulled are kept 7 days after their last use, then removed one by one
//! (a removal an image in use refuses is fine). It never prunes the whole
//! system: the person's own containers, volumes and images are theirs.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::Value;

use super::compose::{down_args, is_ours, LABEL_RUN};
use super::docker::{args, json_rows, DockerCli};

/// The labels of a `ps`/`volume ls` row ("a=b,c=d" or a map).
pub fn labels_of(row: &Value) -> BTreeMap<String, String> {
    match &row["Labels"] {
        Value::String(s) => s
            .split(',')
            .filter_map(|kv| kv.split_once('='))
            .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
            .collect(),
        Value::Object(m) => m
            .iter()
            .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string()))
            .collect(),
        _ => BTreeMap::new(),
    }
}

/// What a sweep removed.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Swept {
    pub projects: Vec<String>,
    pub containers: u32,
    pub volumes: u32,
}

/// Removes what rounds left, except the `live` projects and runs.
pub fn sweep(
    cli: &dyn DockerCli,
    live_projects: &BTreeSet<String>,
    live_runs: &BTreeSet<String>,
) -> Swept {
    let t = Duration::from_secs(60);
    let mut out = Swept::default();
    let filter = format!("label={LABEL_RUN}");
    let ps = cli.run(
        &args(&["ps", "-a", "--filter", &filter, "--format", "json"]),
        t,
    );
    if !ps.ok() {
        return out;
    }
    let mut projects: BTreeSet<String> = BTreeSet::new();
    let mut loose: Vec<String> = Vec::new();
    for row in json_rows(&ps.stdout) {
        let l = labels_of(&row);
        let run = l.get(LABEL_RUN).cloned().unwrap_or_default();
        if live_runs.contains(&run) {
            continue;
        }
        match l.get("com.docker.compose.project") {
            Some(p) if is_ours(p) && !live_projects.contains(p) => {
                projects.insert(p.clone());
            }
            Some(_) => {}
            None => {
                // A step container (`docker run`, step 17) or a dev container.
                if let Some(id) = row["ID"].as_str() {
                    loose.push(id.to_string());
                }
            }
        }
    }
    let vols = cli.run(
        &args(&["volume", "ls", "--filter", &filter, "--format", "json"]),
        t,
    );
    let mut volumes: Vec<String> = Vec::new();
    for row in json_rows(&vols.stdout) {
        let l = labels_of(&row);
        let run = l.get(LABEL_RUN).cloned().unwrap_or_default();
        let project = l
            .get("com.docker.compose.project")
            .cloned()
            .unwrap_or_default();
        if live_runs.contains(&run) || live_projects.contains(&project) || !is_ours(&project) {
            continue;
        }
        projects.insert(project);
        if let Some(n) = row["Name"].as_str() {
            volumes.push(n.to_string());
        }
    }
    for p in &projects {
        if cli.run(&down_args(p), Duration::from_secs(120)).ok() {
            out.projects.push(p.clone());
        }
    }
    for id in loose {
        if cli.run(&args(&["rm", "-f", "-v", &id]), t).ok() {
            out.containers += 1;
        }
    }
    for v in volumes {
        // `down -v` usually took it already; a second removal just fails.
        if cli.run(&args(&["volume", "rm", &v]), t).ok() {
            out.volumes += 1;
        }
    }
    out
}

/// Images the runner pulled, and when a round last used each (RFC 3339).
pub fn images_path(state: &Path) -> PathBuf {
    state.join("services_images.json")
}

pub fn load_images(state: &Path) -> BTreeMap<String, String> {
    std::fs::read(images_path(state))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

pub fn save_images(state: &Path, m: &BTreeMap<String, String>) {
    if let Ok(b) = serde_json::to_vec(m) {
        let _ = crate::home::write_private(&images_path(state), &b);
    }
}

/// Removes images the runner pulled whose last use is older than `days`
/// (all of them when `days` is 0, as when the disk is short). Returns the
/// images removed.
pub fn prune_images(
    cli: &dyn DockerCli,
    state: &Path,
    now: chrono::DateTime<chrono::Utc>,
    days: i64,
) -> Vec<String> {
    let mut m = load_images(state);
    let mut removed = Vec::new();
    let keys: Vec<String> = m.keys().cloned().collect();
    for image in keys {
        let last = m
            .get(&image)
            .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
            .map(|t| t.with_timezone(&chrono::Utc));
        let old = last.is_none_or(|t| now - t >= chrono::Duration::days(days));
        if !old {
            continue;
        }
        let r = cli.run(&args(&["image", "rm", &image]), Duration::from_secs(60));
        let gone = r.ok() || r.stderr.to_ascii_lowercase().contains("no such image");
        if gone {
            m.remove(&image);
            removed.push(image);
        }
    }
    save_images(state, &m);
    removed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::docker::fake::FakeCli;

    #[test]
    fn the_sweep_removes_only_what_rounds_left() {
        let cli = FakeCli::default();
        let ps = [
            r#"{"ID":"a1","Labels":"com.coderhelm.run=run_old,com.docker.compose.project=ch-abcdefgh-1,com.docker.compose.service=postgres"}"#,
            r#"{"ID":"b2","Labels":"com.coderhelm.run=run_live,com.docker.compose.project=ch-livelive-3"}"#,
            r#"{"ID":"c3","Labels":"com.coderhelm.run=run_old2"}"#,
            r#"{"ID":"d4","Labels":"com.coderhelm.run=x,com.docker.compose.project=acme-web"}"#,
        ]
        .join("\n");
        cli.on(&["ps", "-a"], 0, &ps, "");
        cli.on(
            &["volume", "ls"],
            0,
            r#"{"Name":"ch-zzzzzzzz-2_pgdata","Labels":"com.coderhelm.run=run_z,com.docker.compose.project=ch-zzzzzzzz-2"}"#,
            "",
        );
        let live_p: BTreeSet<String> = ["ch-livelive-3".to_string()].into();
        let live_r: BTreeSet<String> = ["run_live".to_string()].into();
        let s = sweep(&cli, &live_p, &live_r);
        assert_eq!(s.projects, vec!["ch-abcdefgh-1", "ch-zzzzzzzz-2"]);
        assert_eq!(s.containers, 1);
        let downs = cli.calls_with(&["down", "-v", "--remove-orphans", "--rmi", "local"]);
        assert_eq!(downs.len(), 2);
        // The live round and the person's own project are untouched.
        assert!(cli
            .calls()
            .iter()
            .all(|c| !c.contains(&"ch-livelive-3".to_string())));
        assert!(cli
            .calls()
            .iter()
            .all(|c| !c.contains(&"acme-web".to_string())));
        assert_eq!(cli.calls_with(&["rm", "-f", "-v", "c3"]).len(), 1);
        // Never a system prune.
        assert!(cli
            .calls()
            .iter()
            .all(|c| !c.contains(&"prune".to_string())));
    }

    #[test]
    fn pulled_images_are_kept_seven_days() {
        let dir = std::env::temp_dir().join(format!("ch-img-{}", rand::random::<u32>()));
        std::fs::create_dir_all(&dir).unwrap();
        let now = chrono::Utc::now();
        let m: BTreeMap<String, String> = [
            (
                "postgres:16.4".to_string(),
                (now - chrono::Duration::days(8)).to_rfc3339(),
            ),
            (
                "redis:7.4".to_string(),
                (now - chrono::Duration::days(2)).to_rfc3339(),
            ),
        ]
        .into();
        save_images(&dir, &m);
        let cli = FakeCli::default();
        let gone = prune_images(&cli, &dir, now, runner_api::services::IMAGE_DAYS);
        assert_eq!(gone, vec!["postgres:16.4"]);
        assert_eq!(load_images(&dir).len(), 1);
        // Short of disk: every image the runner pulled goes.
        let gone = prune_images(&cli, &dir, now, 0);
        assert_eq!(gone, vec!["redis:7.4"]);
        assert_eq!(cli.calls_with(&["image", "rm"]).len(), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
