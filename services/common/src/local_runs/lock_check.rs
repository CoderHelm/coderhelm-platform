//! The lockfile a person's machine wrote, checked by code before it is
//! taken.
//!
//! An upload is never trusted for what it claims (`super::gate`), and a
//! lockfile decides which code every later install runs: one changed
//! address or hash in it is enough. So nothing in it is taken on the
//! machine's word. Every line it adds against the base must be a version
//! the ecosystem's public registry publishes, under that name, with that
//! hash:
//!
//! - [`needs`] reads the two versions and lists the records to look up, or
//!   says why this file can't be checked this way (another registry, a git
//!   or file address, one package under another's name, a manager not read
//!   here);
//! - [`verify`] looks them up.
//!
//! A file that doesn't pass is written again in CoderHelm's sandbox, as
//! every lockfile was before. The repository's CI installs from the
//! lockfile, so one that doesn't fit its manifest fails there.

use std::collections::{BTreeMap, BTreeSet};

use futures::{FutureExt, StreamExt};
use serde_json::Value;

/// The most records one landing looks up.
pub const MAX_NEEDS: usize = 400;
/// The largest lockfile checked here.
pub const MAX_BYTES: usize = 4 * 1024 * 1024;

const NPM: &str = "https://registry.npmjs.org";
const CRATES: &str = "https://index.crates.io";
const GO: &str = "https://sum.golang.org";
const CRATES_SOURCE: &str = "registry+https://github.com/rust-lang/crates.io-index";

/// One record a lockfile's new line must match.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Need {
    Npm {
        name: String,
        version: String,
        integrity: String,
        /// The address it is fetched from, when the lockfile says one.
        tarball: String,
    },
    Crate {
        name: String,
        version: String,
        checksum: String,
    },
    /// A line of `go.sum`, as it stands.
    Go {
        module: String,
        version: String,
        line: String,
    },
}

fn base_name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

/// Whether a manifest in `folder` can be a lockfile's: the lockfile is
/// beside it, or above it in a workspace.
pub fn covers(lockfile: &str, folder: &str) -> bool {
    let dir = lockfile.rsplit_once('/').map_or("", |(d, _)| d);
    dir.is_empty() || folder == dir || folder.starts_with(&format!("{dir}/"))
}

/// Whether [`needs`] reads this lockfile.
pub fn supported(path: &str) -> bool {
    matches!(
        base_name(path),
        "package-lock.json" | "npm-shrinkwrap.json" | "pnpm-lock.yaml" | "Cargo.lock" | "go.sum"
    )
}

/// The records behind every line `new` adds to `base` (empty for a new
/// file); `Err` says why the file can't be checked here.
pub fn needs(path: &str, base: &str, new: &str) -> Result<Vec<Need>, String> {
    if new.len() > MAX_BYTES {
        return Err("it is too large to check".into());
    }
    let out = match base_name(path) {
        "package-lock.json" | "npm-shrinkwrap.json" => npm(base, new)?,
        "pnpm-lock.yaml" => pnpm(base, new)?,
        "Cargo.lock" => cargo(base, new)?,
        "go.sum" => go(base, new)?,
        other => return Err(format!("{other} isn't checked against a registry")),
    };
    if out.len() > MAX_NEEDS {
        return Err(format!(
            "it changes {} packages, more than are looked up",
            out.len()
        ));
    }
    Ok(out.into_iter().collect())
}

/// A name or version that is safe in a registry's address.
fn plain(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 214
        && !s.contains("..")
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || "@/._-+~!".contains(c))
}

fn npm_need(name: &str, version: &str, integrity: &str, tarball: &str) -> Result<Need, String> {
    if !plain(name) || !plain(version) || !version.starts_with(|c: char| c.is_ascii_digit()) {
        return Err(format!("`{name}` isn't a version from the npm registry"));
    }
    if !integrity.starts_with("sha512-") {
        return Err(format!("`{name}@{version}` has no sha512 hash"));
    }
    if !tarball.is_empty() && !tarball.starts_with(&format!("{NPM}/")) {
        return Err(format!("`{name}@{version}` comes from another address"));
    }
    Ok(Need::Npm {
        name: name.into(),
        version: version.into(),
        integrity: integrity.into(),
        tarball: tarball.into(),
    })
}

/// Every installed package of a `package-lock.json`: its name and what the
/// entry says of where it comes from.
fn npm_entries(v: &Value) -> Vec<(String, Value)> {
    fn tree(deps: &Value, out: &mut Vec<(String, Value)>) {
        for (name, e) in deps.as_object().into_iter().flatten() {
            out.push((name.clone(), pick(e)));
            tree(&e["dependencies"], out);
        }
    }
    /// The parts of an entry that decide what is installed.
    fn pick(e: &Value) -> Value {
        let mut m = serde_json::Map::new();
        for k in [
            "name",
            "version",
            "resolved",
            "integrity",
            "link",
            "inBundle",
            "bundled",
        ] {
            if let Some(x) = e.get(k) {
                m.insert(k.into(), x.clone());
            }
        }
        Value::Object(m)
    }
    let mut out = Vec::new();
    for (path, e) in v["packages"].as_object().into_iter().flatten() {
        match path.rsplit_once("node_modules/") {
            Some((_, name)) => out.push((name.to_string(), pick(e))),
            // The project itself or a workspace's folder: nothing is
            // fetched for it.
            None if e.get("resolved").is_none() && e.get("integrity").is_none() => {}
            None => out.push((path.clone(), pick(e))),
        }
    }
    tree(&v["dependencies"], &mut out);
    out
}

fn npm(base: &str, new: &str) -> Result<BTreeSet<Need>, String> {
    let read = |t: &str| serde_json::from_str::<Value>(t).ok();
    let v = read(new).ok_or("it isn't JSON")?;
    if !v["packages"].is_object() {
        return Err("it is in an older format".into());
    }
    let had = read(base).map(|b| npm_entries(&b)).unwrap_or_default();
    let mut out = BTreeSet::new();
    for (name, e) in npm_entries(&v) {
        if had.iter().any(|(n, x)| *n == name && *x == e) {
            continue;
        }
        let s = |k: &str| e[k].as_str().unwrap_or("");
        let resolved = s("resolved");
        if e["link"] == true {
            // A workspace's own folder.
            if resolved.contains(':') || resolved.starts_with('/') || resolved.contains("..") {
                return Err(format!("`{name}` links outside the repository"));
            }
            continue;
        }
        if resolved.is_empty()
            && s("integrity").is_empty()
            && (e["inBundle"] == true || e["bundled"] == true)
        {
            // Inside its parent's own package, which is checked.
            continue;
        }
        if !s("name").is_empty() && s("name") != name {
            return Err(format!("`{name}` stands for another package"));
        }
        if resolved.is_empty() {
            return Err(format!("`{name}` doesn't say where it comes from"));
        }
        out.insert(npm_need(&name, s("version"), s("integrity"), resolved)?);
    }
    Ok(out)
}

/// `name` and version of a pnpm package key (`/name@1.2.3(peer@1)` before
/// version 9, `name@1.2.3` since).
fn pnpm_key(key: &str) -> Option<(&str, &str)> {
    let k = key.strip_prefix('/').unwrap_or(key);
    let k = k.split_once('(').map_or(k, |(a, _)| a);
    let at = k.rfind('@').filter(|i| *i > 0)?;
    Some((&k[..at], &k[at + 1..]))
}

/// Every place a pnpm lockfile says which version a dependency is: the
/// dependency's name and the version it points to.
fn pnpm_points(v: &serde_yaml::Value) -> BTreeSet<(String, String)> {
    let mut out = BTreeSet::new();
    let mut read = |holder: &serde_yaml::Value| {
        for k in ["dependencies", "devDependencies", "optionalDependencies"] {
            for (name, d) in holder
                .get(k)
                .and_then(|d| d.as_mapping())
                .into_iter()
                .flatten()
            {
                let to = d.get("version").unwrap_or(d);
                let word = |x: &serde_yaml::Value| match x {
                    serde_yaml::Value::String(s) => s.clone(),
                    // Unquoted, `1.2` reads as a number.
                    other => serde_yaml::to_string(other)
                        .unwrap_or_default()
                        .trim()
                        .to_string(),
                };
                out.insert((word(name), word(to)));
            }
        }
    };
    read(v);
    for part in ["importers", "packages", "snapshots"] {
        for (_, e) in v
            .get(part)
            .and_then(|p| p.as_mapping())
            .into_iter()
            .flatten()
        {
            read(e);
        }
    }
    out
}

fn pnpm(base: &str, new: &str) -> Result<BTreeSet<Need>, String> {
    use serde_yaml::Value as Y;
    let read = |t: &str| serde_yaml::from_str::<Y>(t).unwrap_or(Y::Null);
    let (b, v) = (read(base), read(new));
    let format = match v.get("lockfileVersion") {
        Some(Y::String(s)) => s.clone(),
        _ => String::new(),
    };
    if !format.starts_with("6.") && !format.starts_with("9.") {
        return Err("it is in an older format".into());
    }
    // What isn't about packages (overrides, patches, hooks) must be as it
    // was: those change what a version is.
    const KNOWN: &[&str] = &[
        "lockfileVersion",
        "settings",
        "catalogs",
        "importers",
        "packages",
        "snapshots",
        "dependencies",
        "devDependencies",
        "optionalDependencies",
    ];
    for (k, x) in v.as_mapping().into_iter().flatten() {
        let k = k.as_str().unwrap_or("");
        if !KNOWN.contains(&k) && b.get(k) != Some(x) {
            return Err(format!("its `{k}` part changed"));
        }
    }
    // A dependency must point to a version of itself.
    let had = pnpm_points(&b);
    for (name, to) in pnpm_points(&v) {
        let own = to.split_once('(').map_or(to.as_str(), |(x, _)| x);
        let version = own.starts_with(|c: char| c.is_ascii_digit()) && !own.contains('@');
        let folder = own
            .strip_prefix("link:")
            .is_some_and(|p| !p.starts_with('/') && !p.contains(':'));
        if !version && !folder && !had.contains(&(name.clone(), to.clone())) {
            return Err(format!("`{name}` stands for another package"));
        }
    }
    let before = b.get("packages");
    let mut out = BTreeSet::new();
    for (key, e) in v
        .get("packages")
        .and_then(|p| p.as_mapping())
        .into_iter()
        .flatten()
    {
        let key = key.as_str().ok_or("a package's name isn't text")?;
        let resolution = e.get("resolution");
        if before
            .and_then(|p| p.get(key))
            .is_some_and(|x| x.get("resolution") == resolution)
        {
            continue;
        }
        let (name, version) = pnpm_key(key)
            .ok_or_else(|| format!("`{key}` isn't a version from the npm registry"))?;
        let only_hash = resolution
            .and_then(|r| r.as_mapping())
            .is_some_and(|m| m.len() == 1);
        let integrity = resolution
            .and_then(|r| r.get("integrity"))
            .and_then(|i| i.as_str())
            .filter(|_| only_hash)
            .ok_or_else(|| format!("`{key}` comes from another address"))?;
        // `name:` says what the package is when the key doesn't.
        if e.get("name").is_some_and(|n| n.as_str() != Some(name)) {
            return Err(format!("`{name}` stands for another package"));
        }
        out.insert(npm_need(name, version, integrity, "")?);
    }
    Ok(out)
}

/// The packages of a `Cargo.lock`, as `key = "value"` maps, and the other
/// tables it has.
fn cargo_blocks(text: &str) -> (Vec<BTreeMap<String, String>>, BTreeSet<String>) {
    let mut out: Vec<BTreeMap<String, String>> = Vec::new();
    let mut other = BTreeSet::new();
    let mut inside = false;
    for l in text.lines() {
        let l = l.trim();
        if l == "[[package]]" {
            out.push(BTreeMap::new());
            inside = true;
        } else if l.starts_with('[') {
            other.insert(l.to_string());
            inside = false;
        } else if let (true, Some((k, v))) = (inside, l.split_once(" = ")) {
            if let Some(m) = out.last_mut() {
                m.insert(k.to_string(), v.trim_matches('"').to_string());
            }
        }
    }
    (out, other)
}

fn cargo(base: &str, new: &str) -> Result<BTreeSet<Need>, String> {
    let (had, had_tables) = cargo_blocks(base);
    let (now, tables) = cargo_blocks(new);
    if let Some(t) = tables.difference(&had_tables).next() {
        return Err(format!("its `{t}` part is new"));
    }
    let of = |m: &BTreeMap<String, String>, k: &str| m.get(k).cloned().unwrap_or_default();
    let same = |a: &BTreeMap<String, String>, b: &BTreeMap<String, String>| {
        ["name", "version", "source", "checksum"]
            .iter()
            .all(|k| of(a, k) == of(b, k))
    };
    let mut out = BTreeSet::new();
    for p in &now {
        let (name, source) = (of(p, "name"), of(p, "source"));
        // No source: a crate of this repository.
        if source.is_empty() || had.iter().any(|h| same(h, p)) {
            continue;
        }
        let (version, checksum) = (of(p, "version"), of(p, "checksum"));
        if source != CRATES_SOURCE || checksum.len() != 64 {
            return Err(format!("`{name}` comes from another address"));
        }
        if !plain(&name) || name.contains('/') || !plain(&version) {
            return Err(format!("`{name}` isn't a crate's name"));
        }
        out.insert(Need::Crate {
            name,
            version,
            checksum,
        });
    }
    Ok(out)
}

fn go(base: &str, new: &str) -> Result<BTreeSet<Need>, String> {
    let had: BTreeSet<&str> = base.lines().map(str::trim).collect();
    let mut out = BTreeSet::new();
    for l in new.lines().map(str::trim).filter(|l| !l.is_empty()) {
        if had.contains(l) {
            continue;
        }
        let w: Vec<&str> = l.split_whitespace().collect();
        let [module, version, hash] = w[..] else {
            return Err("a line isn't a module, a version and a hash".into());
        };
        let version = version.strip_suffix("/go.mod").unwrap_or(version);
        if !plain(module) || !plain(version) || !hash.starts_with("h1:") {
            return Err(format!("`{module}` isn't a module's name"));
        }
        out.insert(Need::Go {
            module: module.into(),
            version: version.into(),
            line: w.join(" "),
        });
    }
    Ok(out)
}

/// The registries' addresses.
#[derive(Debug, Clone)]
pub struct Registries {
    pub npm: String,
    pub crates: String,
    pub go: String,
}

impl Default for Registries {
    fn default() -> Self {
        Registries {
            npm: NPM.into(),
            crates: CRATES.into(),
            go: GO.into(),
        }
    }
}

impl Need {
    /// The package, as a note names it.
    pub fn label(&self) -> String {
        match self {
            Need::Npm { name, version, .. } | Need::Crate { name, version, .. } => {
                format!("`{name}@{version}`")
            }
            Need::Go {
                module, version, ..
            } => format!("`{module}@{version}`"),
        }
    }

    fn url(&self, r: &Registries) -> String {
        match self {
            Need::Npm { name, version, .. } => {
                format!("{}/{}/{version}", r.npm, name.replace('/', "%2F"))
            }
            Need::Crate { name, .. } => {
                let n = name.to_ascii_lowercase();
                let folder = match n.len() {
                    1 => "1".to_string(),
                    2 => "2".to_string(),
                    3 => format!("3/{}", &n[..1]),
                    _ => format!("{}/{}", &n[..2], &n[2..4]),
                };
                format!("{}/{folder}/{n}", r.crates)
            }
            Need::Go {
                module, version, ..
            } => {
                // Go's proxies write a capital as `!` and its small letter.
                let esc = |s: &str| {
                    s.chars()
                        .flat_map(|c| {
                            let up = c.is_ascii_uppercase().then_some('!');
                            up.into_iter().chain([c.to_ascii_lowercase()])
                        })
                        .collect::<String>()
                };
                format!("{}/lookup/{}@{}", r.go, esc(module), esc(version))
            }
        }
    }

    /// Whether the registry's answer publishes this record.
    fn published(&self, body: &str) -> bool {
        match self {
            Need::Npm {
                name,
                version,
                integrity,
                tarball,
            } => serde_json::from_str::<Value>(body).is_ok_and(|v| {
                v["name"] == name.as_str()
                    && v["version"] == version.as_str()
                    && v["dist"]["integrity"] == integrity.as_str()
                    && (tarball.is_empty() || v["dist"]["tarball"] == tarball.as_str())
            }),
            Need::Crate {
                name,
                version,
                checksum,
            } => body
                .lines()
                .filter_map(|l| serde_json::from_str::<Value>(l).ok())
                .any(|v| {
                    v["name"] == name.as_str()
                        && v["vers"] == version.as_str()
                        && v["cksum"] == checksum.as_str()
                }),
            Need::Go { line, .. } => body.lines().any(|l| l.trim() == line),
        }
    }
}

/// Asks the public registry about one entry.
async fn ask(http: &reqwest::Client, at: &Registries, n: &Need) -> Result<(), String> {
    let read = async {
        let r = http
            .get(n.url(at))
            .timeout(std::time::Duration::from_secs(15))
            .send()
            .await
            .map_err(|_| "didn't answer".to_string())?;
        if !r.status().is_success() {
            return Err(format!("answered {}", r.status().as_u16()));
        }
        r.text().await.map_err(|_| "didn't answer".to_string())
    }
    .await;
    match read {
        Ok(body) if n.published(&body) => Ok(()),
        Ok(_) => Err(format!(
            "{} isn't what the public registry publishes",
            n.label()
        )),
        Err(why) => Err(format!("the public registry {why} for {}", n.label())),
    }
}

/// Looks every record up; `Err` names the first one the registry doesn't
/// publish that way, or couldn't answer for.
pub async fn verify(http: &reqwest::Client, at: &Registries, needs: &[Need]) -> Result<(), String> {
    // Boxed: a stream of borrowing closures isn't general enough for a
    // future the worker spawns.
    let asked: Vec<futures::future::BoxFuture<'_, Result<(), String>>> =
        needs.iter().map(|n| ask(http, at, n).boxed()).collect();
    let mut answers = futures::stream::iter(asked).buffer_unordered(12);
    while let Some(r) = answers.next().await {
        r?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SUM: &str = "sha512-abc==";

    fn npm_lock(entries: Value) -> String {
        let mut p = serde_json::json!({"": {"name": "fernway-shop"}});
        for (k, v) in entries.as_object().unwrap() {
            p[k] = v.clone();
        }
        serde_json::json!({"lockfileVersion": 3, "packages": p}).to_string()
    }

    fn pkg(name: &str, v: &str) -> Value {
        let tail = name.rsplit('/').next().unwrap();
        serde_json::json!({
            "version": v,
            "resolved": format!("{NPM}/{name}/-/{tail}-{v}.tgz"),
            "integrity": SUM,
        })
    }

    #[test]
    fn only_what_is_new_is_looked_up() {
        let base = npm_lock(serde_json::json!({"node_modules/zod": pkg("zod", "3.0.0")}));
        let new = npm_lock(serde_json::json!({
            "node_modules/zod": pkg("zod", "3.0.0"),
            "node_modules/@fernway/money": pkg("@fernway/money", "1.2.0"),
        }));
        let n = needs("web/package-lock.json", &base, &new).unwrap();
        assert_eq!(n.len(), 1);
        assert_eq!(n[0].label(), "`@fernway/money@1.2.0`");
        assert_eq!(
            n[0].url(&Registries::default()),
            "https://registry.npmjs.org/@fernway%2Fmoney/1.2.0"
        );
        assert!(needs("package-lock.json", &new, &new).unwrap().is_empty());
    }

    #[test]
    fn a_package_from_elsewhere_or_under_anothers_name_is_never_taken() {
        let cases = [
            // Another address.
            serde_json::json!({"version": "3.0.0", "resolved": "https://example.com/zod.tgz", "integrity": SUM}),
            // A git address.
            serde_json::json!({"version": "3.0.0", "resolved": "git+ssh://git@github.com/x/zod.git#1"}),
            // No hash.
            serde_json::json!({"version": "3.0.0", "resolved": format!("{NPM}/zod/-/zod-3.0.0.tgz")}),
            // Another package under this name.
            serde_json::json!({"name": "zodd", "version": "3.0.0", "resolved": format!("{NPM}/zodd/-/zodd-3.0.0.tgz"), "integrity": SUM}),
            // Nowhere at all.
            serde_json::json!({"version": "3.0.0"}),
            // A link out of the repository.
            serde_json::json!({"link": true, "resolved": "../../elsewhere"}),
        ];
        for c in cases {
            let new = npm_lock(serde_json::json!({"node_modules/zod": c.clone()}));
            assert!(needs("package-lock.json", "", &new).is_err(), "{c}");
        }
        // The same address under another name: the registry's own address
        // for the version is compared, and it isn't this one.
        let new = npm_lock(serde_json::json!({"node_modules/zod": pkg("zodd", "3.0.0")}));
        let n = needs("package-lock.json", "", &new).unwrap();
        assert!(!n[0].published(
            &serde_json::json!({"name": "zod", "version": "3.0.0", "dist": {
                "integrity": SUM, "tarball": format!("{NPM}/zod/-/zod-3.0.0.tgz")}})
            .to_string()
        ));
    }

    #[test]
    fn a_changed_hash_is_not_what_the_registry_publishes() {
        let new = npm_lock(serde_json::json!({"node_modules/zod": pkg("zod", "3.0.0")}));
        let n = needs("package-lock.json", "", &new).unwrap();
        let answer = |sum: &str| {
            serde_json::json!({"name": "zod", "version": "3.0.0", "dist": {
                "integrity": sum, "tarball": format!("{NPM}/zod/-/zod-3.0.0.tgz")}})
            .to_string()
        };
        assert!(n[0].published(&answer(SUM)));
        assert!(!n[0].published(&answer("sha512-other==")));
        assert!(!n[0].published("not json"));
    }

    #[test]
    fn the_older_tree_of_a_version_2_file_is_checked_too() {
        let new = serde_json::json!({
            "lockfileVersion": 2,
            "packages": {"": {}},
            "dependencies": {"zod": {"version": "3.0.0", "resolved": "https://example.com/z.tgz", "integrity": SUM}},
        })
        .to_string();
        assert!(needs("package-lock.json", "", &new).is_err());
    }

    fn pnpm_lock(dep: &str, package: &str) -> String {
        format!(
            "lockfileVersion: '9.0'\n\nimporters:\n  .:\n    dependencies:\n      zod:\n        specifier: ^3\n        version: {dep}\n\npackages:\n  {package}\n\nsnapshots:\n  zod@3.0.0: {{}}\n"
        )
    }

    #[test]
    fn pnpm_files_are_read_and_an_alias_is_not_taken() {
        let good = pnpm_lock(
            "3.0.0",
            "zod@3.0.0:\n    resolution: {integrity: sha512-abc==}",
        );
        let n = needs("pnpm-lock.yaml", "", &good).unwrap();
        assert_eq!(
            n,
            vec![Need::Npm {
                name: "zod".into(),
                version: "3.0.0".into(),
                integrity: SUM.into(),
                tarball: String::new(),
            }]
        );
        assert!(needs("pnpm-lock.yaml", &good, &good).unwrap().is_empty());
        let alias = pnpm_lock(
            "zodd@3.0.0",
            "zodd@3.0.0:\n    resolution: {integrity: sha512-abc==}",
        );
        assert!(needs("pnpm-lock.yaml", "", &alias).is_err());
        let elsewhere = pnpm_lock(
            "3.0.0",
            "zod@3.0.0:\n    resolution: {integrity: sha512-abc==, tarball: https://example.com/z.tgz}",
        );
        assert!(needs("pnpm-lock.yaml", "", &elsewhere).is_err());
        let patched = format!("{good}\npatchedDependencies:\n  zod: x\n");
        assert!(needs("pnpm-lock.yaml", &good, &patched).is_err());
        assert_eq!(
            pnpm_key("/@fernway/money@1.2.0(react@18.0.0)"),
            Some(("@fernway/money", "1.2.0"))
        );
    }

    #[test]
    fn cargo_and_go_files_are_read() {
        let sum = "a".repeat(64);
        let krate = |source: &str| {
            format!("version = 4\n\n[[package]]\nname = \"shop\"\nversion = \"0.1.0\"\n\n[[package]]\nname = \"serde\"\nversion = \"1.0.0\"\nsource = \"{source}\"\nchecksum = \"{sum}\"\n")
        };
        let n = needs("Cargo.lock", "", &krate(CRATES_SOURCE)).unwrap();
        assert_eq!(n.len(), 1, "the repository's own crate isn't looked up");
        assert_eq!(
            n[0].url(&Registries::default()),
            "https://index.crates.io/se/rd/serde"
        );
        assert!(n[0].published(&format!(
            "{{\"name\":\"serde\",\"vers\":\"0.9.0\",\"cksum\":\"x\"}}\n{{\"name\":\"serde\",\"vers\":\"1.0.0\",\"cksum\":\"{sum}\"}}"
        )));
        assert!(needs("Cargo.lock", "", &krate("git+https://example.com/serde")).is_err());

        let line = "github.com/Fernway/money v1.2.0/go.mod h1:abc=";
        let n = needs("go.sum", "", line).unwrap();
        assert_eq!(
            n[0].url(&Registries::default()),
            "https://sum.golang.org/lookup/github.com/!fernway/money@v1.2.0"
        );
        assert!(n[0].published(&format!("12\n{line}\n")));
        assert!(!n[0].published("github.com/Fernway/money v1.2.0/go.mod h1:other="));
        assert!(needs("go.sum", line, line).unwrap().is_empty());
    }

    #[test]
    fn a_workspaces_lockfile_is_above_its_packages() {
        assert!(covers("pnpm-lock.yaml", "packages/cart"));
        assert!(covers("web/package-lock.json", "web"));
        assert!(covers("web/package-lock.json", "web/cart"));
        assert!(!covers("web/package-lock.json", "website"));
        assert!(!covers("web/package-lock.json", ""));
    }

    #[test]
    fn a_manager_not_read_here_goes_to_the_sandbox() {
        for p in ["yarn.lock", "poetry.lock", "Gemfile.lock", "bun.lockb"] {
            assert!(!supported(p));
            assert!(needs(p, "", "x").is_err());
        }
    }
}
