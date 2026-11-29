//! ws. A mobile app's repository declared its JDK only as a version line:
//! a Gradle toolchain of 17 and a CI setup step with `java-version: '17'`.
//! Security fixes showed one row, `java 17`, grouping every JDK advisory of
//! the 17 line, with "No fix yet" in the fix column, a lock instead of a
//! checkbox, tier P1 from one advisory's EPSS, and the row overdue. Every
//! one of those advisories had a fixed 17 build published: a line takes the
//! newest build when the job runs, so the next build was already fixed.
//! The finding never compared the line's newest build with the advisories'
//! last affected builds; a line was "no pull request", which the page read
//! as "no fix". And the JDK that compiles an app was tiered as if the app's
//! users ran it.
//!
//! Guarantees: a line stands where its newest published build does. When
//! that build is past an advisory's last affected build, the finding is
//! "Fixed on next build" (rebuild and redeploy), at the lowest tier and
//! never overdue, and its advisories say so; only a newest build that is
//! still affected is "No fix yet". A version file or a CI step written as
//! a plain line offers an optional pull request that pins the newest fixed
//! build in a form the tool reading it accepts (never opened by itself): a
//! three-part update for setup-java's SemVer distributions and
//! `.java-version`, a full release for Corretto, and no pin, with the
//! reason, when no form excludes the affected builds; a Gradle
//! toolchain can't pin a patch build, and the finding says so. A JDK
//! declared only to build the code (a toolchain, a build target, a CI
//! setup step) is build-time: tiered like a development dependency. A JDK
//! in a runtime image stays runtime.

use std::collections::{BTreeMap, BTreeSet};

use common::runtime_vuln::advisories::{LineRange, RuntimeAdvisory};
use common::runtime_vuln::decls::{from_dockerfile, from_file, Decl};
use common::runtime_vuln::findings::{apply_reads, observations};
use common::runtime_vuln::Runtime;
use common::security_fixes::{
    self as sec, Finding, FindingState, Scope, SecurityConfig, Tier, Verdict,
};

const REPO: &str = "acme/shelf-app";

fn adv(id: &str, last: &str, fixed: &str) -> RuntimeAdvisory {
    RuntimeAdvisory {
        id: id.into(),
        runtime: Runtime::Java,
        component: "core-libs/java.util".into(),
        cvss: Some(7.4),
        published: "2031-04-15".into(),
        lines: vec![LineRange {
            line: "17".into(),
            last_affected: last.into(),
            fixed: fixed.into(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// An older advisory and a newer one on the 17 line; `fixed` is the fixed
/// build a source names for the newer one (empty: none named yet).
fn advisories(fixed: &str) -> Vec<RuntimeAdvisory> {
    vec![
        adv("CVE-2099-10001", "17.0.30", ""),
        adv("CVE-2099-10002", "17.0.31.0.2", fixed),
    ]
}

const GRADLE: &str =
    "android {\n  namespace = \"com.acme.shelf\"\n}\nkotlin { jvmToolchain(17) }\n";
const CI: &str = "jobs:\n  build:\n    steps:\n      - uses: actions/setup-java@v4\n        with:\n          distribution: temurin\n          java-version: '17'\n      - run: ./gradlew assembleRelease\n";

fn cfg() -> SecurityConfig {
    SecurityConfig {
        enabled: true,
        ..Default::default()
    }
}

/// The repository read as the security pass reads it: its declarations,
/// the observations, one finding each, an EPSS of 0.73 on every advisory,
/// and the read settled.
fn read(files: &[(&str, &str)], advs: &[RuntimeAdvisory]) -> Vec<(Finding, FindingState)> {
    let mut decls: Vec<Decl> = Vec::new();
    let mut seen = BTreeSet::new();
    for (p, t) in files {
        seen.insert(p.to_string());
        if p.ends_with("Dockerfile") {
            decls.extend(from_dockerfile(p, t));
        } else {
            decls.extend(from_file(p, t));
        }
    }
    let (obs, r) = observations(REPO, &decls, &seen, advs, &BTreeMap::new());
    let now = chrono::Utc::now();
    let mut out: Vec<(Finding, FindingState)> = Vec::new();
    for o in &obs {
        let mut o = o.clone();
        o.advisory.epss = Some(0.73);
        let i = out.iter().position(|(f, _)| {
            sec::merges_into_at(
                f,
                &o.advisory.ids,
                &o.repo,
                &o.manifest,
                &o.package,
                &o.version,
            )
        });
        let (f, st, _) = sec::apply(i.map(|i| out[i].clone()), &o, now);
        match i {
            Some(i) => out[i] = (f, st),
            None => out.push((f, st)),
        }
    }
    apply_reads(&mut out, REPO, &r, &decls, advs, &cfg());
    out
}

#[test]
fn a_line_whose_newest_build_is_fixed_is_fixed_on_next_build_at_the_lowest_tier() {
    let f = read(
        &[
            ("app/build.gradle.kts", GRADLE),
            (".github/workflows/android.yml", CI),
        ],
        &advisories("17.0.32"),
    );
    assert_eq!(f.len(), 4, "two files, two advisories");
    for (x, _) in &f {
        assert_eq!(x.next_build.as_deref(), Some("17.0.32"), "{}", x.id);
        assert_eq!(x.tier, Some(Tier::P3), "not P1 for its EPSS");
        assert_eq!(
            x.scope,
            Scope::Dev,
            "the JDK builds the app; users don't run it"
        );
        assert_eq!(x.verdict, Verdict::NotLoaded);
        let due = sec::parse_time(&x.due_at).unwrap();
        assert!(
            due > chrono::Utc::now(),
            "never overdue on the day it is read"
        );
        assert!(x.path.iter().any(|p| p.starts_with("Fixed on next build")));
    }
    // One row per file's package and version: `java 17`.
    let groups = sec::groups(&f);
    assert_eq!(groups.len(), 1);
    let g = &groups[0];
    assert_eq!((g.package.as_str(), g.version.as_str()), ("java", "17"));
    assert_eq!(g.next_build.as_deref(), Some("17.0.32"));
    assert_eq!(g.no_fix, 0, "no advisory reads no fix yet");
    assert!(g.advisories.iter().all(|a| a.next_build.is_some()));
    // The pin: optional, in the CI step's own form; the toolchain can't.
    assert_eq!(g.fixed_version.as_deref(), Some("17.0.32"));
    assert!(sec::plan_units(&f, &cfg(), chrono::Utc::now()).is_empty());
    let gradle: Vec<&Finding> = f
        .iter()
        .map(|(x, _)| x)
        .filter(|x| x.manifest == "app/build.gradle.kts")
        .collect();
    assert!(gradle.iter().all(|x| x.fixed_version.is_none()
        && x.path.iter().any(|p| p.contains("can't pin a patch build"))));
    let ids: Vec<String> = f.iter().map(|(x, _)| x.id.clone()).collect();
    let (units, skipped) = sec::manual_units(&f, &ids, &cfg(), chrono::Utc::now());
    assert_eq!(skipped.len(), 2, "the toolchain's two: {skipped:?}");
    assert_eq!(units.len(), 1);
    let b = &units[0].bumps;
    assert_eq!(b.len(), 1);
    assert_eq!(
        (b[0].manifest.as_str(), b[0].from.as_str(), b[0].to.as_str()),
        (".github/workflows/android.yml", "17", "17.0.32")
    );
}

/// A fix that is only a four-part respin (`17.0.31.1`) has no form that
/// setup-java's SemVer match keeps apart from the affected `17.0.31`
/// builds: fixed on next build, with the reason no pin is written.
#[test]
fn a_four_part_respin_is_fixed_on_next_build_without_a_pin() {
    let f = read(
        &[(".github/workflows/android.yml", CI)],
        &advisories("17.0.31.1"),
    );
    for (x, _) in &f {
        assert_eq!(x.next_build.as_deref(), Some("17.0.31.1"));
        assert!(x.fixed_version.is_none(), "{}", x.id);
        assert!(
            x.path.iter().any(|p| p.starts_with("No pin offered")
                && p.contains("`17.0.31` would also match the affected 17.0.31 builds")),
            "{:?}",
            x.path
        );
    }
}

#[test]
fn only_a_newest_build_still_affected_is_no_fix_yet() {
    let f = read(&[(".github/workflows/android.yml", CI)], &advisories(""));
    let by = |id: &str| &f.iter().find(|(x, _)| x.advisory.primary == id).unwrap().0;
    // The newer advisory's last affected build is the newest the sources
    // show: still affected, so no fix yet, and nothing to pin.
    let new = by("CVE-2099-10002");
    assert!(new.next_build.is_none());
    assert!(new.fixed_version.is_none());
    assert!(new.path.iter().any(|p| p.starts_with("No fix yet")));
    // The older one is past: its next build is fixed.
    assert_eq!(
        by("CVE-2099-10001").next_build.as_deref(),
        Some("17.0.31.0.2")
    );
    let g = &sec::groups(&f)[0];
    assert!(g.next_build.is_none());
    assert_eq!(g.no_fix, 1);
}

#[test]
fn a_jdk_in_a_runtime_image_stays_runtime() {
    let f = read(
        &[(
            "Dockerfile",
            "FROM eclipse-temurin:17.0.20_8-jre\nCOPY shelf.jar /srv/shelf.jar\n",
        )],
        &advisories("17.0.32"),
    );
    assert!(!f.is_empty());
    for (x, _) in &f {
        assert_eq!(x.scope, Scope::Runtime);
        assert_eq!(x.verdict, Verdict::Unknown);
        assert!(x.next_build.is_none(), "an exact build is not a line");
        assert_eq!(
            x.tier,
            Some(Tier::P1),
            "EPSS 0.73 on the JDK the service runs"
        );
    }
}
