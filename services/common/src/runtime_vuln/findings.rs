//! A repository's runtime declarations against the runtime advisories, as
//! dependency findings (`security_fixes`) of the [`super::ECOSYSTEM`]
//! ecosystem, so they take the same tiers, cards, fix runs and pull
//! requests.
//!
//! - One finding per declaration and CVE: package = the image's name (or
//!   the runtime's), version = the tag or value as written, manifest = the
//!   file.
//! - An exact build that is affected gets a pull request when a fixed build
//!   is known in the same form: for an image, a published tag of the same
//!   variant past the last affected build ([`fixed_tag`], from the
//!   registry's tag list); for a version file or a CI pin, the upstream fix
//!   (or the vendor's fixed build, when the advisory names the vendor's).
//! - A line, a floating tag (`21-jre`), or a tag the registry republishes
//!   for each build of an update (`amazoncorretto:21.0.13`) stands where
//!   the line's newest published build does ([`advisories::next_build`]):
//!   past the advisory's last affected build, it is fixed on its next build
//!   (rebuild and redeploy; `Finding::next_build`, the lowest tier), with an
//!   optional pull request that pins the newest fixed build where the file
//!   can say it (a version file, a CI step); still affected, no fix yet.
//! - A JDK declared only to build the code ([`build_only`]: a toolchain, a
//!   build target, a CI step) is build-time, tiered like a development
//!   dependency; a runtime image's JDK stays runtime.
//! - Every finding names the advisory's hardware condition and its JVM flag
//!   for the time until the fix runs. An image built only for an
//!   architecture the advisory says is not affected stays a finding, with
//!   that reason and the lowest tier ([`Verdict::NotReachable`]).
//! - Lambda runtimes are the infrastructure findings' (AWS patches them).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::advisories::{self, standing, LineRange, RuntimeAdvisory, Standing};
use super::decls::{Decl, DeclKind};
use super::{java_cmp, java_numbers, Runtime};
use crate::security_fixes::{
    self as sec, AdvisoryRecord, Evidence, Finding, FindingState, FixUnit, Observation, Relation,
    Scope, Status, Verdict,
};

/// Why a runtime finding has no code verdict.
pub const NOT_CODE: &str = "a runtime's own flaw: what runs it decides, not a call in the code";

/// What one read of a repository's runtime declarations found, for
/// closing findings the code no longer has.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Read {
    /// Files read in full this time.
    pub files: BTreeSet<String>,
    /// `(manifest, package, written)` to the advisory ids it is affected by.
    pub seen: BTreeMap<(String, String, String), BTreeSet<String>>,
}

/// A tag the registry republishes for each build of an update: three
/// numbers, no build, at the update the advisory's last affected build is
/// on (`21.0.13` while the last affected build is `21.0.13.0.3`).
fn moving_tag(d: &Decl, l: &LineRange) -> bool {
    if d.kind != DeclKind::Image || d.version.contains(['_', '+']) {
        return false;
    }
    let v = java_numbers(&d.version);
    let last = java_numbers(&l.last_affected);
    v.len() == 3 && last.len() > 3 && last[..3] == v[..]
}

/// The newest-variant-preserving fixed tag: the lowest published tag with
/// the same shape (`21.0.4_7-jre` keeps `_N-jre`) on the same line, past
/// the last affected build.
pub fn fixed_tag(current: &str, tags: &[String], l: &LineRange) -> Option<String> {
    let shape = |t: &str| -> Option<(Vec<u64>, String)> {
        let lead: String = t
            .chars()
            .take_while(|c| c.is_ascii_digit() || matches!(c, '.' | '_' | '+'))
            .collect();
        if lead.is_empty() {
            return None;
        }
        let suffix = t[lead.len()..].to_string();
        let build = lead.contains(['_', '+']);
        let mut n = java_numbers(&lead);
        if build {
            // Keep the build as a last number so `_9` sorts after `_7`.
            let b: u64 = lead
                .rsplit(['_', '+'])
                .next()
                .and_then(|x| x.parse().ok())
                .unwrap_or(0);
            n.push(b);
        }
        Some((n, format!("{}|{suffix}", if build { "b" } else { "" })))
    };
    let (_, want) = shape(current)?;
    let line = &l.line;
    let mut best: Option<(Vec<u64>, String)> = None;
    for t in tags {
        let Some((n, s)) = shape(t) else { continue };
        if s != want || n.first().map(|x| x.to_string()).as_deref() != Some(line.as_str()) {
            continue;
        }
        let lead: String = t
            .chars()
            .take_while(|c| c.is_ascii_digit() || c == &'.')
            .collect();
        if !java_cmp(&lead, &l.last_affected).is_gt() {
            continue;
        }
        if !l.introduced.is_empty() && java_cmp(&lead, &l.introduced).is_lt() {
            continue;
        }
        if best.as_ref().is_none_or(|(b, _)| n < *b) {
            best = Some((n, t.clone()));
        }
    }
    best.map(|(_, t)| t)
}

/// The fixed value for an exact version file or CI pin, written the way
/// the file writes it. A plain version (`17.0.15`) takes the form the tool
/// reading it accepts ([`value_form`]); a vendor's identifier takes the
/// vendor's fixed build when a source names it. `Err(None)`: no fixed
/// build is named for the vendor yet; `Err(Some(why))`: one is, but this
/// file can't be written to it.
fn fixed_value(
    d: &Decl,
    l: &LineRange,
    target: &str,
    advs: &[RuntimeAdvisory],
) -> Result<String, Option<String>> {
    if plain(d) {
        if target.is_empty() {
            return Err(None);
        }
        return value_form(d, target, &l.line, advs).map_err(Some);
    }
    let Some(numbers_at) = d.written.find(|c: char| c.is_ascii_digit()) else {
        return Err(None);
    };
    let prefix = &d.written[..numbers_at];
    let to = match d.vendor.as_str() {
        "corretto" => l
            .vendor_fixed
            .iter()
            .find_map(|v| v.strip_prefix("corretto "))
            .map(|v| format!("{prefix}{v}"))
            .ok_or(None)?,
        // A vendor whose fixed build no source names yet.
        _ => return Err(None),
    };
    if to.is_empty() {
        Err(None)
    } else {
        Ok(to)
    }
}

/// A value written as a plain version (`17`, `'17'`, `17.0.15`).
fn plain(d: &Decl) -> bool {
    !d.written.is_empty() && d.written.chars().all(|c| c.is_ascii_digit() || c == '.')
}

/// The `actions/setup-java` distributions whose `java-version` is matched as
/// SemVer against three-part updates, so `17.0.22` takes the newest build
/// of that update (read in the action's installers: each turns the
/// distribution's release into `major.minor.patch+build` and matches the
/// request as a SemVer range). Corretto takes only a major version or a
/// full Corretto release; the others (Oracle, GraalVM, JetBrains, Dragonwell,
/// Kona, a local file) resolve versions their own way.
const SEMVER_DISTRIBUTIONS: &[&str] = &[
    "temurin",
    "zulu",
    "microsoft",
    "liberica",
    "semeru",
    "sapmachine",
];

/// The first three numbers of a build (`17.0.22` for `17.0.22.1`).
fn update_of(build: &str) -> Option<String> {
    let n = java_numbers(build);
    (n.len() >= 3).then(|| {
        n[..3]
            .iter()
            .map(|x| x.to_string())
            .collect::<Vec<_>>()
            .join(".")
    })
}

/// Whether every build of `update` is past every advisory: its lowest build
/// (`17.0.22` itself) is affected by none.
fn update_clear(update: &str, advs: &[RuntimeAdvisory]) -> bool {
    advs.iter()
        .filter(|a| a.runtime == Runtime::Java)
        .all(|a| standing(a, update, true).0 != Standing::Affected)
}

/// A plain-version value set so it runs `build` (or a later build of the
/// line), in the form the tool reading the file accepts; why not otherwise.
///
/// - A CI step (`actions/setup-java`): for a SemVer distribution, the
///   three-part update when every build of it is fixed (a four-part update
///   such as `17.0.21.1` has no SemVer form: `17.0.21` also matches the
///   affected `17.0.21` builds, a cached one included, and the respin's
///   build number isn't in the advisories); for Corretto, a full Corretto
///   release a source names; for a step that names no distribution, or
///   another one, nothing.
/// - `.java-version`: jenv and setup-java's `java-version-file` both read a
///   three-part version, so the same rule as a SemVer distribution.
/// - `.tool-versions` and `.sdkmanrc` name a vendor's build (`temurin-17.0.22+7`,
///   `17.0.22-tem`), whose build number the advisories don't give.
fn value_form(
    d: &Decl,
    build: &str,
    line: &str,
    advs: &[RuntimeAdvisory],
) -> Result<String, String> {
    if !plain(d) {
        return Err(format!(
            "`{}` isn't a plain version CoderHelm can rewrite",
            d.written
        ));
    }
    let three_part = |reader: &str| -> Result<String, String> {
        let update = update_of(build).unwrap_or_default();
        if !update.is_empty() && update_clear(&update, advs) {
            return Ok(update);
        }
        Err(format!(
            "{reader} a three-part version, and `{update}` would also match the affected {update} builds; the fixed build {build} is a four-part update with no form that excludes them"
        ))
    };
    match d.kind {
        DeclKind::Ci => match d.vendor.as_str() {
            "corretto" => advs
                .iter()
                .filter(|a| a.runtime == Runtime::Java)
                .filter_map(|a| a.line(line))
                .flat_map(|l| l.vendor_fixed.iter())
                .filter_map(|v| v.strip_prefix("corretto "))
                .filter(|v| java_numbers(v).len() == 5 && update_clear(v, advs))
                .max_by(|a, b| java_cmp(a, b))
                .map(str::to_string)
                .ok_or_else(|| {
                    "setup-java's Corretto takes a major version or a full Corretto release (`17.0.21.1.2`), and no source names a fixed Corretto build of this line".to_string()
                }),
            v if SEMVER_DISTRIBUTIONS.contains(&v) => {
                three_part(&format!("setup-java matches `{v}` versions as SemVer:"))
            }
            "" => Err(
                "the setup-java step names no `distribution`, so the form its versions take isn't known".to_string(),
            ),
            v => Err(format!(
                "setup-java's `{v}` distribution resolves versions its own way, so no pinned form is written for it"
            )),
        },
        DeclKind::VersionFile => match d.file.rsplit('/').next().unwrap_or(&d.file) {
            ".java-version" => three_part("jenv and setup-java's `java-version-file` read `.java-version` as"),
            ".tool-versions" => Err(
                "asdf names a vendor's build in `.tool-versions` (`temurin-17.0.22+7`), and the advisories don't give the vendor's build number".to_string(),
            ),
            ".sdkmanrc" => Err(
                "SDKMAN names a vendor's build in `.sdkmanrc` (`17.0.22-tem`), and the advisories don't give the vendor's build number".to_string(),
            ),
            _ => Err("the tool that reads this file isn't known".to_string()),
        },
        _ => Err("this kind of declaration can't pin a build".to_string()),
    }
}

/// A declaration that only builds the code: a build toolchain, a build
/// target, or a CI setup step. The JDK it names compiles and tests the
/// code; what the shipped app runs on is declared elsewhere (a runtime
/// image's `FROM`), so its findings are tiered as build-time.
pub fn build_only(d: &Decl) -> bool {
    matches!(
        d.kind,
        DeclKind::Toolchain | DeclKind::BuildTarget | DeclKind::Ci
    )
}

/// Why a line's declaration can't take a pinned build, in words.
fn pin_refused(d: &Decl) -> Option<String> {
    match d.kind {
        DeclKind::Toolchain => Some(format!(
            "No pin offered: a build toolchain names only the feature line (`{}`) and can't pin a patch build; the JDK it provisions is the newest of the line when the build runs (pin the build in `.java-version` or the CI setup step if one has to be held)",
            d.written
        )),
        DeclKind::BuildTarget => Some(format!(
            "No pin offered: a build target (`{}`) names the bytecode level, not a JDK build; the JDK that builds it is whatever the build machine or CI step provides",
            d.written
        )),
        DeclKind::Image => Some(format!(
            "To pin instead, move `{}:{}` to a tag that names a fixed build",
            d.package, d.written
        )),
        _ => None,
    }
}

fn hardware_lines(adv: &RuntimeAdvisory) -> Vec<String> {
    let mut out = Vec::new();
    let h = &adv.hardware;
    if !h.is_empty() {
        let mut s = String::from("Hardware: exploitable only on ");
        s.push_str(if h.arch.is_empty() {
            "CPUs"
        } else {
            "x86-64 CPUs"
        });
        if h.cpu_feature == "avx512_vbmi" {
            s.push_str(&format!(
                " with AVX-512 VBMI ({})",
                super::cpu::families_with("avx512_vbmi")
            ));
        }
        if !h.not_arch.is_empty() {
            s.push_str(&format!("; {} is not affected", h.not_arch.join(", ")));
        }
        out.push(s);
    }
    if !adv.mitigations.is_empty() {
        out.push(format!(
            "Until the fix runs: start the JVM with {} (for example in JAVA_TOOL_OPTIONS), then remove it once the fixed build runs",
            adv.mitigations.join(" ")
        ));
    }
    out
}

/// The observations a repository's declarations make, and what the read
/// saw. `fixed_tags` maps `(image, tag)` to the fixed tag the registry has.
pub fn observations(
    repo: &str,
    decls: &[Decl],
    files_read: &BTreeSet<String>,
    advs: &[RuntimeAdvisory],
    fixed_tags: &BTreeMap<(String, String), String>,
) -> (Vec<Observation>, Read) {
    let mut out = Vec::new();
    let mut read = Read {
        files: files_read.clone(),
        ..Default::default()
    };
    for d in decls.iter().filter(|d| d.kind != DeclKind::Lambda) {
        for adv in advs.iter().filter(|a| a.runtime == d.runtime) {
            let Some(l) = adv.line(&super::java_line(&d.version)) else {
                continue;
            };
            let exact = d.exact && !moving_tag(d, l);
            let (st, _) = standing(adv, &d.version, exact);
            if st == Standing::NotAffected {
                continue;
            }
            read.seen
                .entry((d.file.clone(), d.package.clone(), d.written.clone()))
                .or_default()
                .insert(adv.id.clone());
            let mut path = vec![format!(
                "{} {}: {} {} on the {} line, affected through {}{}",
                d.describe(),
                if exact { "pins" } else { "follows" },
                d.runtime.label(),
                d.version,
                l.line,
                l.last_affected,
                if l.introduced.is_empty() {
                    String::new()
                } else {
                    format!(" from {}", l.introduced)
                }
            )];
            let fixed_words = if l.fixed.is_empty() {
                format!("the first build after {}", l.last_affected)
            } else {
                l.fixed.clone()
            };
            let mut next = None;
            let pin_build = advisories::pin_build(advs, d.runtime, &l.line);
            let to: Option<String> = match (st, d.kind) {
                (Standing::Floating, _) => {
                    let what = if moving_tag(d, l) {
                        "tag is republished for each build of the update and"
                    } else {
                        "line"
                    };
                    next = advisories::next_build(adv, advs, &l.line);
                    match &next {
                        Some(n) => {
                            path.push(format!(
                                "Fixed on next build: the newest {} build published is {n}, past the last affected {}. Rebuild and redeploy so it runs {n} or later (this {what} takes the newest build when it is built); nothing in the code has to change",
                                l.line, l.last_affected
                            ));
                            let pin = match (pin_refused(d), &pin_build) {
                                (Some(why), _) => Err(why),
                                (None, None) => Err(format!(
                                    "No pin offered: the newest {} build is affected by another advisory; the rebuild still takes this fix",
                                    l.line
                                )),
                                (None, Some(b)) => value_form(d, b, &l.line, advs)
                                    .map_err(|why| format!("No pin offered: {why}; the rebuild still takes the fix")),
                            };
                            path.push(match &pin {
                                Ok(p) => format!(
                                    "Optional: pin `{p}` in `{}` so no build can take an older one (a pull request when asked for)",
                                    d.file
                                ),
                                Err(why) => why.clone(),
                            });
                            pin.ok()
                        }
                        None => {
                            path.push(format!(
                                "No fix yet: the newest {} build published is still affected (through {}). Once {fixed_words} is published, a rebuild and redeploy takes it (this {what} takes the newest build when it is built); until then use the JVM flag below",
                                l.line, l.last_affected
                            ));
                            None
                        }
                    }
                }
                (_, DeclKind::Image) => {
                    let t = fixed_tags
                        .get(&(d.package.clone(), d.written.clone()))
                        .cloned();
                    match &t {
                        Some(t) => path.push(format!("Fix: move the image to `{}:{t}`, then rebuild and redeploy", d.package)),
                        None => path.push(format!(
                            "Fix: no `{}` tag of this variant past {} is published yet; until one is, rebuild on the line's floating tag or use the JVM flag below",
                            d.package, l.last_affected
                        )),
                    }
                    t
                }
                _ => {
                    let target = pin_build.clone().unwrap_or_else(|| l.fixed.clone());
                    match fixed_value(d, l, &target, advs) {
                        Ok(t) => {
                            path.push(format!("Fix: set it to `{t}`"));
                            Some(t)
                        }
                        Err(Some(why)) => {
                            path.push(format!(
                                "Fix: move to {fixed_words} or later by hand; CoderHelm doesn't write the value because {why}; until then use the JVM flag below"
                            ));
                            None
                        }
                        Err(None) => {
                            path.push(format!(
                                "Fix: move to {}'s build of {fixed_words} once it is published; until then use the JVM flag below",
                                if d.vendor.is_empty() { "the distribution" } else { d.vendor.as_str() }
                            ));
                            None
                        }
                    }
                }
            };
            path.extend(hardware_lines(adv));
            if !l.vendor_fixed.is_empty() {
                path.push(format!("Fixed builds: {}", l.vendor_fixed.join(", ")));
            }
            let build = build_only(d);
            if build {
                path.push(format!(
                    "Build time: a {} sets the JDK that compiles and tests the code, not the one the shipped app runs on, so the app's users can't reach it; tiered like a development dependency. A JDK in a runtime image is a finding of its own",
                    d.kind.label()
                ));
            }
            out.push(Observation {
                repo: repo.to_string(),
                manifest: d.file.clone(),
                ecosystem: super::ECOSYSTEM.into(),
                package: d.package.clone(),
                version: d.written.clone(),
                advisory: AdvisoryRecord {
                    ids: vec![adv.id.clone()],
                    title: format!(
                        "{} in the {} {} runtime ({})",
                        adv.id,
                        d.runtime.label(),
                        l.line,
                        adv.component
                    ),
                    summary: adv.summary.clone(),
                    cvss: adv.cvss,
                    severity: Some(adv.severity().into()),
                    published_at: Some(adv.published.clone()),
                    urls: adv
                        .sources
                        .iter()
                        .filter(|s| s.starts_with("https://"))
                        .cloned()
                        .collect(),
                    source: "openjdk".into(),
                    fixed: to.into_iter().collect(),
                    ..Default::default()
                },
                scope: if build { Scope::Dev } else { Scope::Runtime },
                relation: Relation::Direct,
                path,
                next_build: next,
                ..Default::default()
            });
        }
    }
    (out, read)
}

/// The verdict a runtime finding carries: an image built only for an
/// architecture the advisory says is not affected is not reachable (the
/// lowest tier, with the reason); everything else is not known from code.
fn verdict_of(f: &Finding, decls: &[Decl], advs: &[RuntimeAdvisory]) -> (Verdict, String) {
    let decl = decls
        .iter()
        .find(|d| d.file == f.manifest && d.package == f.package && d.written == f.version);
    if let Some(d) = decl.filter(|d| build_only(d)) {
        return (
            Verdict::NotLoaded,
            format!(
                "Build time only: the {} `{}` in `{}` names the JDK that compiles and tests the code; the shipped app doesn't run on it",
                d.kind.label(),
                d.written,
                d.file
            ),
        );
    }
    let platform_arch = decl
        .map(|d| d.platform.rsplit('/').next().unwrap_or("").to_string())
        .unwrap_or_default();
    let arch = match platform_arch.as_str() {
        "arm64" | "aarch64" => "arm64",
        "amd64" | "x86_64" => "x86_64",
        _ => "",
    };
    let not = advs
        .iter()
        .filter(|a| f.advisory.ids.iter().any(|i| i.eq_ignore_ascii_case(&a.id)))
        .all(|a| !arch.is_empty() && a.hardware.not_arch.iter().any(|x| x == arch));
    if not {
        return (
            Verdict::NotReachable,
            format!("The image is built for linux/{arch}, which the advisory says is not affected: kept at the lowest tier in case the platform changes"),
        );
    }
    (Verdict::Unknown, NOT_CODE.to_string())
}

/// What [`apply_reads`] changed on a finding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    Fixed,
    Updated,
}

/// Brings a repository's runtime findings up to date with the read: a
/// finding whose file was read and no longer declares an affected runtime
/// is fixed; the rest carry their verdict (never triaged in code) and tier.
pub fn apply_reads(
    findings: &mut [(Finding, FindingState)],
    repo: &str,
    read: &Read,
    decls: &[Decl],
    advs: &[RuntimeAdvisory],
    cfg: &sec::SecurityConfig,
) -> Vec<(usize, Change)> {
    let mut out = Vec::new();
    for (i, (f, st)) in findings.iter_mut().enumerate() {
        if f.ecosystem != super::ECOSYSTEM
            || !f.repo.eq_ignore_ascii_case(repo)
            || !f.status.is_open()
        {
            continue;
        }
        let before = (f.fixed_version.clone(), f.verdict, f.tier);
        if read.files.contains(&f.manifest) {
            let still = read
                .seen
                .get(&(f.manifest.clone(), f.package.clone(), f.version.clone()))
                .is_some_and(|ids| f.advisory.ids.iter().any(|id| ids.contains(id)));
            if !still {
                f.status = Status::Fixed;
                f.updated_at = chrono::Utc::now().to_rfc3339();
                out.push((i, Change::Fixed));
                continue;
            }
        }
        let (v, why) = verdict_of(f, decls, advs);
        if f.verdict != v || f.evidence.as_ref().map(|e| e.summary.as_str()) != Some(why.as_str()) {
            f.verdict = v;
            f.evidence = Some(Evidence {
                summary: why,
                lines: Vec::new(),
                checked:
                    "The runtime declarations in the repository, against the runtime advisories"
                        .into(),
                confidence: "medium".into(),
            });
        }
        sec::retier(f, st, cfg);
        if (f.fixed_version.clone(), f.verdict, f.tier) != before {
            f.updated_at = chrono::Utc::now().to_rfc3339();
            out.push((i, Change::Updated));
        }
    }
    out
}

/// The plan a runtime fix run follows: the exact line to change.
pub fn ticket_body(unit: &FixUnit, members: &[&Finding]) -> String {
    let mut s = format!(
        "{}\n<!-- coderhelm:security-branch {} -->\n\n",
        sec::MARKER,
        unit.branch
    );
    s.push_str("Fix these advisories in a language runtime the repository pins (a JDK build). Change only the lines named here.\n\n## Change\n");
    for b in &unit.bumps {
        let runtime_name = [Runtime::Java, Runtime::Node, Runtime::Python, Runtime::Go]
            .iter()
            .any(|r| r.name() == b.package);
        let file = if b.manifest.is_empty() {
            "the file"
        } else {
            b.manifest.as_str()
        };
        if runtime_name {
            s.push_str(&format!(
                "- In `{file}`, replace the value `{}` with `{}`. Keep the file's format; change nothing else in it.\n",
                b.from, b.to
            ));
            if java_numbers(&b.from).len() < 3 {
                s.push_str(&format!(
                    "  - `{}` names only the line, and a rebuild already takes a fixed build; this optional change pins `{}` so no build can take an older one. Keep the quotes the value has.\n",
                    b.from, b.to
                ));
            }
        } else {
            s.push_str(&format!(
                "- In `{file}`, replace `FROM {}:{}` with `FROM {}:{}`. Keep the line's flags and its `AS` stage name. Every other `FROM {}:{}` in the repository changes the same way.\n",
                b.package, b.from, b.package, b.to, b.package, b.from
            ));
        }
    }
    s.push_str("\nThe new build is on the same feature line as the old one; don't move to another line or another vendor. Once merged, every image and service built from these files has to be rebuilt and redeployed for the fix to run.\n\n## Advisories\n");
    for f in members {
        s.push_str(&format!(
            "- {} ({})\n",
            f.advisory.primary,
            f.advisory.ids.join(", ")
        ));
        for p in &f.path {
            s.push_str(&format!("  - {p}\n"));
        }
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_vuln::advisories::tests::java4shell;
    use crate::runtime_vuln::decls::{from_dockerfile, from_file};

    fn scan(files: &[(&str, &str)]) -> (Vec<Decl>, BTreeSet<String>) {
        let mut decls = Vec::new();
        let mut read = BTreeSet::new();
        for (p, t) in files {
            read.insert(p.to_string());
            if p.ends_with("Dockerfile") {
                decls.extend(from_dockerfile(p, t));
            } else {
                decls.extend(from_file(p, t));
            }
        }
        (decls, read)
    }

    fn temurin_tags() -> Vec<String> {
        [
            "21.0.4_7-jre",
            "21.0.12_7-jre",
            "21.0.13_11-jre",
            "21.0.13.1_2-jre",
            "21.0.13.1_2-jdk",
            "21.0.13.1_3-jre",
            "21-jre",
            "25.0.5.1_1-jre",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect()
    }

    fn findings_of(
        repo: &str,
        files: &[(&str, &str)],
        tags: &BTreeMap<(String, String), String>,
    ) -> (Vec<(Finding, FindingState)>, Vec<Decl>, Read) {
        findings_with(&[java4shell()], repo, files, tags)
    }

    fn findings_with(
        advs: &[RuntimeAdvisory],
        repo: &str,
        files: &[(&str, &str)],
        tags: &BTreeMap<(String, String), String>,
    ) -> (Vec<(Finding, FindingState)>, Vec<Decl>, Read) {
        let advs = advs.to_vec();
        let (decls, read_files) = scan(files);
        let (obs, read) = observations(repo, &decls, &read_files, &advs, tags);
        let now = chrono::Utc::now();
        let mut out: Vec<(Finding, FindingState)> = Vec::new();
        for o in &obs {
            let idx = out.iter().position(|(f, _)| {
                sec::merges_into_at(
                    f,
                    &o.advisory.ids,
                    &o.repo,
                    &o.manifest,
                    &o.package,
                    &o.version,
                )
            });
            let (f, st, _) = sec::apply(idx.map(|i| out[i].clone()), o, now);
            match idx {
                Some(i) => out[i] = (f, st),
                None => out.push((f, st)),
            }
        }
        let cfg = sec::SecurityConfig {
            enabled: true,
            ..Default::default()
        };
        apply_reads(&mut out, repo, &read, &decls, &advs, &cfg);
        (out, decls, read)
    }

    fn cfg() -> sec::SecurityConfig {
        sec::SecurityConfig {
            enabled: true,
            ..Default::default()
        }
    }

    /// (a) A pinned JDK image and a floating one.
    #[test]
    fn a_pinned_jdk_image_gets_a_pull_request_to_the_fixed_tag() {
        let l = java4shell().line("21").unwrap().clone();
        let fixed = fixed_tag("21.0.4_7-jre", &temurin_tags(), &l).unwrap();
        assert_eq!(fixed, "21.0.13.1_2-jre", "same variant, lowest fixed");
        let tags = BTreeMap::from([(
            ("eclipse-temurin".to_string(), "21.0.4_7-jre".to_string()),
            fixed.clone(),
        )]);
        let (f, _, _) = findings_of(
            "acme/api",
            &[(
                "Dockerfile",
                "FROM eclipse-temurin:21.0.4_7-jre\nCOPY app.jar /app.jar\n",
            )],
            &tags,
        );
        assert_eq!(f.len(), 1);
        let (x, _) = &f[0];
        assert_eq!(x.advisory.primary, "CVE-2026-114938");
        assert_eq!(x.ecosystem, "runtime");
        assert_eq!(
            (x.package.as_str(), x.version.as_str()),
            ("eclipse-temurin", "21.0.4_7-jre")
        );
        assert_eq!(x.fixed_version.as_deref(), Some("21.0.13.1_2-jre"));
        assert_eq!(x.verdict, Verdict::Unknown);
        assert_eq!(
            x.tier,
            Some(sec::Tier::P2),
            "8.1, a runtime, hardware not known from code: not settled, so not tiered as reachable"
        );
        assert!(
            x.path.iter().any(|p| p.contains("AVX-512 VBMI")),
            "{:?}",
            x.path
        );
        assert!(x
            .path
            .iter()
            .any(|p| p.contains("-XX:-UseBASE64Intrinsics")));
        // One unit, one bump, and the ticket names the FROM line.
        let units = sec::plan_units(&f, &cfg(), chrono::Utc::now());
        assert_eq!(units.len(), 1, "{units:?}");
        assert_eq!(units[0].bumps[0].to, "21.0.13.1_2-jre");
        let members: Vec<&Finding> = f.iter().map(|(x, _)| x).collect();
        let body = sec::ticket_body(&units[0], &members, &cfg());
        assert!(
            body.contains("replace `FROM eclipse-temurin:21.0.4_7-jre` with `FROM eclipse-temurin:21.0.13.1_2-jre`"),
            "{body}"
        );
        assert!(!body.contains("lockfile"));
    }

    #[test]
    fn a_floating_jdk_tag_is_a_rebuild_not_a_pull_request() {
        let (f, _, _) = findings_of(
            "acme/api",
            &[("Dockerfile", "FROM eclipse-temurin:21-jre\n")],
            &BTreeMap::new(),
        );
        assert_eq!(f.len(), 1);
        let (x, _) = &f[0];
        assert!(x.fixed_version.is_none());
        assert!(
            x.path.iter().any(|p| p.contains("Rebuild and redeploy")),
            "{:?}",
            x.path
        );
        assert!(x.path.iter().any(|p| p.contains("21.0.13.1")));
        assert!(sec::plan_units(&f, &cfg(), chrono::Utc::now()).is_empty());
        // A pinned build no registry has a fix for yet: a finding, no PR.
        let (g, _, _) = findings_of(
            "acme/api",
            &[("Dockerfile", "FROM eclipse-temurin:21.0.12_7-jre\n")],
            &BTreeMap::new(),
        );
        assert_eq!(g.len(), 1);
        assert!(g[0].0.fixed_version.is_none());
        // A tag republished for each build of the update.
        let (h, _, _) = findings_of(
            "acme/api",
            &[("Dockerfile", "FROM amazoncorretto:21.0.13-al2023\n")],
            &BTreeMap::new(),
        );
        assert!(
            h[0].0.path.iter().any(|p| p.contains("republished")),
            "{:?}",
            h[0].0.path
        );
    }

    /// (b) A version file.
    #[test]
    fn a_java_version_file_on_17_is_bumped_to_the_fix() {
        let (f, _, _) = findings_of(
            "acme/svc",
            &[(".java-version", "17.0.15\n")],
            &BTreeMap::new(),
        );
        assert_eq!(f.len(), 1);
        let (x, _) = &f[0];
        // The fix is a four-part update (17.0.21.1): no three-part value
        // excludes the affected 17.0.21 builds, so none is written.
        assert!(x.fixed_version.is_none());
        assert!(
            x.path.iter().any(|p| p.contains("four-part update")),
            "{:?}",
            x.path
        );
        // A fix in a new update is written in the three-part form.
        let (f, _, _) = findings_with(
            &[update_fixed()],
            "acme/svc",
            &[(".java-version", "17.0.15\n")],
            &BTreeMap::new(),
        );
        assert_eq!(f[0].0.fixed_version.as_deref(), Some("17.0.22"));
        let units = sec::plan_units(&f, &cfg(), chrono::Utc::now());
        let members: Vec<&Finding> = f.iter().map(|(x, _)| x).collect();
        let body = sec::ticket_body(&units[0], &members, &cfg());
        assert!(
            body.contains("In `.java-version`, replace the value `17.0.15` with `17.0.22`"),
            "{body}"
        );
        // A vendor whose fixed build no source names: a finding, no PR.
        let (g, _, _) = findings_of(
            "acme/svc",
            &[(".sdkmanrc", "java=21.0.4-tem\n")],
            &BTreeMap::new(),
        );
        assert_eq!(g.len(), 1);
        assert!(g[0].0.fixed_version.is_none());
        assert!(
            g[0].0.path.iter().any(|p| p.contains("temurin's build")),
            "{:?}",
            g[0].0.path
        );
    }

    /// (c) A Gradle toolchain, Maven's release, and CI's setup-java.
    #[test]
    fn toolchains_and_ci_lines_are_findings_to_rebuild() {
        let (f, _, _) = findings_of(
            "acme/svc",
            &[
                ("build.gradle.kts", "java { toolchain { languageVersion = JavaLanguageVersion.of(21) } }\n"),
                ("pom.xml", "<maven.compiler.release>21</maven.compiler.release>\n"),
                (".github/workflows/ci.yml", "      - uses: actions/setup-java@v4\n        with:\n          java-version: '21'\n"),
            ],
            &BTreeMap::new(),
        );
        let manifests: BTreeSet<&str> = f.iter().map(|(x, _)| x.manifest.as_str()).collect();
        assert_eq!(
            manifests,
            BTreeSet::from(["build.gradle.kts", "pom.xml", ".github/workflows/ci.yml"])
        );
        assert!(f.iter().all(|(x, _)| x.status == Status::Open
            && x.next_build.as_deref() == Some("21.0.13.1")
            && x.scope == Scope::Dev
            && x.tier == Some(sec::Tier::P3)));
        // Nothing is pinned: the toolchain and the build target can't, and
        // the CI step names no distribution, so its form isn't known.
        assert!(f.iter().all(|(x, _)| x.fixed_version.is_none()));
        assert!(the(&f, ".github/workflows/ci.yml")
            .path
            .iter()
            .any(|p| p.contains("names no `distribution`")));
        assert!(f
            .iter()
            .all(|(x, _)| x.advisory.ids.contains(&"CVE-2026-114938".to_string())));
    }

    fn the(f: &[(Finding, FindingState)], manifest: &str) -> Finding {
        f.iter()
            .find(|(x, _)| x.manifest == manifest)
            .map(|(x, _)| x.clone())
            .unwrap_or_else(|| panic!("no finding in {manifest}"))
    }

    /// An advisory older than [`java4shell`] on the same line, fixed by
    /// the build that the newer one lists as affected.
    fn older() -> RuntimeAdvisory {
        RuntimeAdvisory {
            id: "CVE-2026-100001".into(),
            runtime: Runtime::Java,
            component: "core-libs/java.net".into(),
            cvss: Some(7.5),
            published: "2026-07-21".into(),
            lines: vec![LineRange {
                line: "17".into(),
                last_affected: "17.0.20".into(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    /// [`java4shell`] the day it was published, before any source named a
    /// fixed build of its lines.
    fn unfixed() -> RuntimeAdvisory {
        let mut a = java4shell();
        for l in a.lines.iter_mut() {
            l.fixed.clear();
            l.vendor_fixed.clear();
        }
        a
    }

    /// (d) A line whose newest build is past every advisory's last affected
    /// build is fixed on its next build, at the lowest tier, never overdue.
    #[test]
    fn a_line_whose_newest_build_is_fixed_reads_fixed_on_next_build() {
        let (mut f, _, _) =
            findings_of("acme/shelf", &[(".java-version", "17\n")], &BTreeMap::new());
        assert_eq!(f.len(), 1);
        // The likelihood that ranked it P1 doesn't, once a rebuild fixes it.
        f[0].0.advisory.epss = Some(0.73);
        let (x, st) = &mut f[0];
        sec::retier(x, st, &cfg());
        let x = &f[0].0;
        assert_eq!(x.next_build.as_deref(), Some("17.0.21.1"));
        assert_eq!(x.scope, Scope::Runtime, "a version file may run the app");
        assert_eq!(x.tier, Some(sec::Tier::P3));
        let due = sec::parse_time(&x.due_at).unwrap();
        assert!(
            due > chrono::Utc::now() + chrono::Duration::days(60),
            "{due}"
        );
        assert!(
            x.path.iter().any(|p| p.starts_with("Fixed on next build")
                && p.contains("17.0.21.1")
                && p.contains("past the last affected 17.0.21.0.3")),
            "{:?}",
            x.path
        );
        assert!(!x.path.iter().any(|p| p.starts_with("No fix yet")));
        let g = sec::groups(&f);
        assert_eq!(g[0].next_build.as_deref(), Some("17.0.21.1"));
        assert_eq!(g[0].no_fix, 0);
        assert_eq!(g[0].advisories[0].next_build.as_deref(), Some("17.0.21.1"));
        let card = format!(
            "{:?}",
            sec::card(
                x,
                sec::Stage::New,
                "https://app/security/detail/?id=a",
                chrono::Utc::now()
            )
        );
        assert!(card.contains("Fixed on next build"), "{card}");
    }

    /// (e) Only a newest build that is still affected is "no fix yet"; an
    /// older advisory the same newest build is past is fixed on rebuild.
    #[test]
    fn a_line_whose_newest_build_is_still_affected_reads_no_fix_yet() {
        let (f, _, _) = findings_with(
            &[older(), unfixed()],
            "acme/shelf",
            &[(".java-version", "17\n")],
            &BTreeMap::new(),
        );
        assert_eq!(f.len(), 2);
        let by = |id: &str| f.iter().find(|(x, _)| x.advisory.primary == id).unwrap();
        let (new, _) = by("CVE-2026-114938");
        assert!(new.next_build.is_none());
        assert!(new.fixed_version.is_none(), "no build to pin");
        assert!(
            new.path.iter().any(|p| p.starts_with("No fix yet")),
            "{:?}",
            new.path
        );
        let (old, _) = by("CVE-2026-100001");
        assert_eq!(old.next_build.as_deref(), Some("17.0.21.0.3"));
        assert!(
            old.fixed_version.is_none(),
            "the newest build is affected by the other"
        );
        assert!(
            old.path
                .iter()
                .any(|p| p.contains("affected by another advisory")),
            "{:?}",
            old.path
        );
        let g = sec::groups(&f);
        assert_eq!(g.len(), 1);
        assert!(g[0].next_build.is_none(), "one advisory has no fix yet");
        assert_eq!(g[0].no_fix, 1);
        // Once a fixed build is named, both are fixed on the next build and
        // the line can be pinned past both.
        let (h, _, _) = findings_with(
            &[older(), update_fixed()],
            "acme/shelf",
            &[(".java-version", "17\n")],
            &BTreeMap::new(),
        );
        assert!(h
            .iter()
            .all(|(x, _)| x.next_build.as_deref() == Some("17.0.22")
                && x.fixed_version.as_deref() == Some("17.0.22")));
    }

    /// [`java4shell`] had its 17 line been fixed in a new update (`17.0.22`)
    /// rather than a four-part respin (`17.0.21.1`).
    fn update_fixed() -> RuntimeAdvisory {
        let mut a = java4shell();
        for l in a.lines.iter_mut().filter(|l| l.line == "17") {
            l.fixed = "17.0.22".into();
        }
        a
    }

    fn setup_java(distribution: &str) -> String {
        let with = if distribution.is_empty() {
            String::new()
        } else {
            format!("          distribution: {distribution}\n")
        };
        format!("    steps:\n      - uses: actions/checkout@v4\n      - uses: actions/setup-java@v4\n        with:\n{with}          java-version: '17'\n      - run: ./gradlew build\n")
    }

    /// (f) The optional pin, in the form the tool reading the file accepts:
    /// setup-java matches its SemVer distributions' three-part updates,
    /// Corretto takes a full Corretto release, jenv and setup-java read
    /// `.java-version` as three parts; asdf and SDKMAN name a vendor's build
    /// the advisories don't give, a step without a distribution has no known
    /// form, and a Gradle toolchain can't pin a patch build.
    #[test]
    fn a_line_offers_an_optional_pin_in_the_form_the_file_uses() {
        let files: Vec<(String, String)> = vec![
            (".java-version".into(), "17\n".into()),
            (".tool-versions".into(), "java 17\n".into()),
            (".sdkmanrc".into(), "java=17\n".into()),
            (
                ".github/workflows/temurin.yml".into(),
                setup_java("temurin"),
            ),
            (".github/workflows/zulu.yml".into(), setup_java("'zulu'")),
            (
                ".github/workflows/corretto.yml".into(),
                setup_java("corretto"),
            ),
            (".github/workflows/oracle.yml".into(), setup_java("oracle")),
            (".github/workflows/none.yml".into(), setup_java("")),
            (
                "app/build.gradle.kts".into(),
                "kotlin { jvmToolchain(17) }\n".into(),
            ),
        ];
        let files: Vec<(&str, &str)> = files
            .iter()
            .map(|(a, b)| (a.as_str(), b.as_str()))
            .collect();
        let pins = |f: &[(Finding, FindingState)]| -> BTreeMap<String, Option<String>> {
            f.iter()
                .map(|(x, _)| (x.manifest.clone(), x.fixed_version.clone()))
                .collect()
        };
        let why = |f: &[(Finding, FindingState)], m: &str, words: &str| {
            let x = the(f, m);
            assert!(x.fixed_version.is_none(), "{m}");
            assert!(
                x.path
                    .iter()
                    .any(|p| p.starts_with("No pin offered") && p.contains(words)),
                "{m}: {:?}",
                x.path
            );
        };
        // Fixed in a new update: every reader that takes three parts gets it.
        let (f, _, _) = findings_with(&[update_fixed()], "acme/shelf", &files, &BTreeMap::new());
        let s = |v: &str| Some(v.to_string());
        assert_eq!(
            pins(&f),
            BTreeMap::from([
                (".java-version".to_string(), s("17.0.22")),
                (".tool-versions".to_string(), None),
                (".sdkmanrc".to_string(), None),
                (".github/workflows/temurin.yml".to_string(), s("17.0.22")),
                (".github/workflows/zulu.yml".to_string(), s("17.0.22")),
                (
                    ".github/workflows/corretto.yml".to_string(),
                    s("17.0.21.1.2")
                ),
                (".github/workflows/oracle.yml".to_string(), None),
                (".github/workflows/none.yml".to_string(), None),
                ("app/build.gradle.kts".to_string(), None),
            ])
        );
        why(&f, ".tool-versions", "asdf names a vendor's build");
        why(&f, ".sdkmanrc", "SDKMAN names a vendor's build");
        why(
            &f,
            ".github/workflows/oracle.yml",
            "`oracle` distribution resolves versions its own way",
        );
        why(&f, ".github/workflows/none.yml", "names no `distribution`");
        assert!(the(&f, "app/build.gradle.kts")
            .path
            .iter()
            .any(|p| p.contains("can't pin a patch build")));
        // Fixed only in a four-part respin: no three-part value excludes the
        // affected builds, so only Corretto's full release is written.
        let (g, _, _) = findings_with(&[java4shell()], "acme/shelf", &files, &BTreeMap::new());
        assert_eq!(
            the(&g, ".github/workflows/corretto.yml")
                .fixed_version
                .as_deref(),
            Some("17.0.21.1.2")
        );
        why(&g, ".java-version", "four-part update");
        why(
            &g,
            ".github/workflows/temurin.yml",
            "`17.0.21` would also match the affected 17.0.21 builds",
        );
        // Optional: nothing opens by itself; asked for, each pin is a change.
        assert!(sec::plan_units(&f, &cfg(), chrono::Utc::now()).is_empty());
        let ids: Vec<String> = f.iter().map(|(x, _)| x.id.clone()).collect();
        let (units, skipped) = sec::manual_units(&f, &ids, &cfg(), chrono::Utc::now());
        assert_eq!(skipped.len(), 5, "{skipped:?}");
        let bumps: BTreeSet<(&str, &str, &str)> = units
            .iter()
            .flat_map(|u| u.bumps.iter())
            .map(|b| (b.manifest.as_str(), b.from.as_str(), b.to.as_str()))
            .collect();
        assert_eq!(
            bumps,
            BTreeSet::from([
                (".java-version", "17", "17.0.22"),
                (".github/workflows/temurin.yml", "17", "17.0.22"),
                (".github/workflows/zulu.yml", "17", "17.0.22"),
                (".github/workflows/corretto.yml", "17", "17.0.21.1.2"),
            ])
        );
        let members: Vec<&Finding> = f.iter().map(|(x, _)| x).collect();
        let body = ticket_body(&units[0], &members);
        assert!(
            body.contains("replace the value `17` with `17.0.22`"),
            "{body}"
        );
        assert!(body.contains("optional change pins"), "{body}");
    }

    /// (g) A JDK that only builds the code is build-time: tiered like a
    /// development dependency whatever its EPSS; a runtime image's JDK
    /// stays runtime.
    #[test]
    fn a_build_toolchain_jdk_is_build_time_and_a_runtime_image_stays_runtime() {
        let (mut f, decls, read) = findings_of(
            "acme/shelf",
            &[
                ("app/build.gradle.kts", "kotlin { jvmToolchain(17) }\n"),
                (".github/workflows/build.yml", "      - uses: actions/setup-java@v4\n        with:\n          java-version: '17'\n"),
                ("Dockerfile", "FROM eclipse-temurin:17.0.15_6-jre\nCOPY app.jar /app.jar\n"),
            ],
            &BTreeMap::new(),
        );
        for (x, _) in f.iter_mut() {
            x.advisory.epss = Some(0.73);
        }
        apply_reads(&mut f, "acme/shelf", &read, &decls, &[java4shell()], &cfg());
        for m in ["app/build.gradle.kts", ".github/workflows/build.yml"] {
            let x = the(&f, m);
            assert_eq!(x.scope, Scope::Dev, "{m}");
            assert_eq!(x.verdict, Verdict::NotLoaded, "{m}");
            assert_eq!(x.tier, Some(sec::Tier::P3), "{m}");
            assert!(x.path.iter().any(|p| p.starts_with("Build time")), "{m}");
            assert!(x
                .evidence
                .as_ref()
                .unwrap()
                .summary
                .starts_with("Build time only"));
        }
        let image = the(&f, "Dockerfile");
        assert_eq!(image.scope, Scope::Runtime);
        assert_eq!(image.verdict, Verdict::Unknown);
        assert_eq!(
            image.tier,
            Some(sec::Tier::P1),
            "EPSS 0.73 on a runtime JDK"
        );
        assert!(image.next_build.is_none(), "an exact build is not a line");
        // The inventory lists the build JDK as a development dependency.
        let scopes: Vec<(String, Scope)> = decls
            .iter()
            .map(|d| (d.file.clone(), d.to_dep().scope))
            .collect();
        assert!(scopes.contains(&("app/build.gradle.kts".into(), Scope::Dev)));
        assert!(scopes.contains(&("Dockerfile".into(), Scope::Runtime)));
        // A floating runtime image is runtime too, and fixed on rebuild.
        let (g, _, _) = findings_of(
            "acme/shelf",
            &[("Dockerfile", "FROM eclipse-temurin:17-jre\n")],
            &BTreeMap::new(),
        );
        assert_eq!(g[0].0.scope, Scope::Runtime);
        assert_eq!(g[0].0.next_build.as_deref(), Some("17.0.21.1"));
        assert!(
            g[0].0.fixed_version.is_none(),
            "a tag pin needs the registry's tags"
        );
    }

    #[test]
    fn java_8_11_and_fixed_builds_are_not_findings() {
        let (f, _, _) = findings_of(
            "acme/old",
            &[
                ("Dockerfile", "FROM eclipse-temurin:11.0.25_9-jre\nFROM eclipse-temurin:8u432-b06-jre\nFROM eclipse-temurin:21.0.13.1_2-jre\nFROM openjdk:17.0.5-jdk\n"),
                (".java-version", "11.0.25\n"),
                ("pom.xml", "<java.version>1.8</java.version>\n"),
                (".tool-versions", "java 21.0.13.1\n"),
            ],
            &BTreeMap::new(),
        );
        assert!(
            f.is_empty(),
            "{:?}",
            f.iter()
                .map(|(x, _)| (&x.manifest, &x.version))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn an_arm64_only_image_is_kept_at_the_lowest_tier_with_the_reason() {
        let (f, _, _) = findings_of(
            "acme/api",
            &[(
                "Dockerfile",
                "FROM --platform=linux/arm64 eclipse-temurin:21-jre\n",
            )],
            &BTreeMap::new(),
        );
        assert_eq!(f.len(), 1, "never dropped");
        let (x, _) = &f[0];
        assert_eq!(x.verdict, Verdict::NotReachable);
        assert_eq!(x.tier, Some(sec::Tier::P3));
        assert!(x.evidence.as_ref().unwrap().summary.contains("arm64"));
    }

    #[test]
    fn a_file_that_no_longer_declares_an_affected_build_closes_its_finding() {
        let (mut f, _, _) = findings_of(
            "acme/svc",
            &[(".java-version", "17.0.15\n")],
            &BTreeMap::new(),
        );
        let advs = vec![java4shell()];
        let (decls, files) = scan(&[(".java-version", "17.0.21.1\n")]);
        let (obs, read) = observations("acme/svc", &decls, &files, &advs, &BTreeMap::new());
        assert!(obs.is_empty());
        let ch = apply_reads(&mut f, "acme/svc", &read, &decls, &advs, &cfg());
        assert_eq!(ch, vec![(0, Change::Fixed)]);
        assert_eq!(f[0].0.status, Status::Fixed);
        // A read that did not read the file closes nothing.
        let (mut g, _, _) = findings_of(
            "acme/svc",
            &[(".java-version", "17.0.15\n")],
            &BTreeMap::new(),
        );
        apply_reads(&mut g, "acme/svc", &Read::default(), &[], &advs, &cfg());
        assert!(g[0].0.status.is_open());
    }

    #[test]
    fn lambda_declarations_are_left_to_the_infrastructure_findings() {
        let (f, decls, _) = findings_of(
            "acme/infra",
            &[(
                "lambda.tf",
                "resource \"aws_lambda_function\" \"f\" {\n  runtime = \"java21\"\n}\n",
            )],
            &BTreeMap::new(),
        );
        assert_eq!(decls.len(), 1);
        assert!(f.is_empty());
    }
}
