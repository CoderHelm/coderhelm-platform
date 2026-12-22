//! The one place local runs' notifications, emails and the digest get their
//! links: a page of the dashboard, as a path, made absolute once with the
//! app's address. Every page here is a real one: the tests check each
//! against the dashboard's own list of pages (`dashboard_routes.txt`,
//! mirrored from the coderhelm repo's `dashboard/src/lib/routes.ts`).

use runner_api::notify::Moment;

/// A dashboard page a local-run message opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Page<'a> {
    /// The run's page (the plan, progress, the pull request).
    Run(&'a str),
    /// The one-screen answer to the run's question.
    Answer(&'a str),
    /// Notification settings.
    Notifications,
    /// The person's own page, with their local queue.
    ForYou,
    /// Your machine: the install command and what runs there.
    Machine,
    /// The team's local runs settings (admins: who may, which repos,
    /// every machine).
    TeamSettings,
}

impl Page<'_> {
    /// The page's path (no host).
    pub fn path(self) -> String {
        match self {
            Page::Run(id) => format!("/runs/detail?id={}", urlencoding::encode(id)),
            Page::Answer(id) => format!("/foryou/answer?run={}", urlencoding::encode(id)),
            Page::Notifications => "/settings/notifications".into(),
            Page::ForYou => "/foryou".into(),
            Page::Machine => "/machine".into(),
            Page::TeamSettings => "/settings/local-runs".into(),
        }
    }

    /// The page on `app` (the app's address, with or without a trailing
    /// slash): the host once, never twice.
    pub fn url_on(self, app: &str) -> String {
        absolute(app, &self.path())
    }

    /// The page on this install's app.
    pub fn url(self) -> String {
        self.url_on(crate::public_urls::app_url_from_env())
    }
}

/// A path made absolute on `app`; an absolute link is kept as it is, so a
/// link is never given the host twice.
pub fn absolute(app: &str, path: &str) -> String {
    if path.starts_with("https://") || path.starts_with("http://") {
        return path.to_string();
    }
    format!(
        "{}/{}",
        app.trim_end_matches('/'),
        path.trim_start_matches('/')
    )
}

/// Where a moment's notification takes the person: the answer box for a
/// question, the run's page for everything else.
pub fn for_moment(m: Moment, run_id: &str) -> Page<'_> {
    match m {
        Moment::NeedsAnswer => Page::Answer(run_id),
        _ => Page::Run(run_id),
    }
}

/// [`for_moment`], for a moment's own kind: an approval or a step named on
/// the run is on the run's page, not in the answer box.
pub fn for_kind<'a>(m: Moment, kind: &str, run_id: &'a str) -> Page<'a> {
    match kind {
        "needs_approval" | "needs_you" => Page::Run(run_id),
        _ => for_moment(m, run_id),
    }
}

/// The dashboard's pages (`dashboard_routes.txt`).
pub fn dashboard_pages() -> Vec<&'static str> {
    include_str!("dashboard_routes.txt")
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .collect()
}

/// The dashboard page a link (absolute or a path) opens, if it is one.
pub fn page_of(link: &str) -> Option<&'static str> {
    let path = match link.split_once("://") {
        Some((_, rest)) => rest.find('/').map(|i| &rest[i..]).unwrap_or("/"),
        None => link,
    };
    let path = path.split(['?', '#']).next().unwrap_or("");
    let path = if path.len() > 1 {
        path.trim_end_matches('/')
    } else {
        path
    };
    dashboard_pages().into_iter().find(|p| *p == path)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn every_page() -> Vec<Page<'static>> {
        vec![
            Page::Run("01J/x y"),
            Page::Answer("01J"),
            Page::Notifications,
            Page::ForYou,
            Page::Machine,
            Page::TeamSettings,
        ]
    }

    #[test]
    fn every_link_is_a_real_dashboard_page() {
        assert!(dashboard_pages().len() > 50, "the route list was read");
        for p in every_page() {
            let url = p.url_on("https://app.example.com/");
            assert!(page_of(&url).is_some(), "{url} is no dashboard page");
            assert!(page_of(&p.path()).is_some());
        }
        for m in Moment::ALL {
            let link = for_moment(m, "run-1").url_on("https://app.example.com");
            assert!(page_of(&link).is_some(), "{m:?}: {link}");
        }
        for (kind, want) in [
            ("needs_answer", Page::Answer("r")),
            ("needs_approval", Page::Run("r")),
            ("needs_you", Page::Run("r")),
        ] {
            assert_eq!(for_kind(Moment::NeedsAnswer, kind, "r"), want, "{kind}");
        }
        // What version 1 linked to, and isn't a page (gap 6).
        for dead in ["/runs/run-1", "/local-runs/", "/local-runs/notifications/"] {
            assert!(page_of(dead).is_none(), "{dead}");
        }
    }

    #[test]
    fn the_host_is_added_once() {
        let app = "https://app.example.com/";
        let u = Page::Run("run-1").url_on(app);
        assert_eq!(u, "https://app.example.com/runs/detail?id=run-1");
        // An absolute link is kept (gap 5: the digest doubled the host).
        assert_eq!(absolute(app, &u), u);
        assert_eq!(
            Page::Answer("a b").path(),
            "/foryou/answer?run=a%20b",
            "ids are encoded"
        );
    }

    /// Every dashboard link the gateway's local-runs routes, the worker's
    /// local-run passes, the runner and the installer build by hand, read
    /// from their source: each must be a page. (The consent link once
    /// pointed at /local-runs/connect and the "ask an admin" email at
    /// /settings/local-runs/team; neither page exists.)
    #[test]
    fn every_hand_built_link_is_a_real_dashboard_page() {
        let services = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let dirs = [
            "gateway/src/routes/local_runs",
            "worker/src/passes/local_run",
            "common/src/local_runs",
            "runner/src",
            "runner-api/src",
        ];
        let pats = [
            // "{app}/machine", "{app_url}/...", "{origin}/..."
            r#""\{(?:app|app_url|origin)\}(/[A-Za-z0-9_./-]*)"#,
            // format!("{}/runs/detail?id={id}", app_origin(server))
            r#"format!\(\s*"\{\}(/[A-Za-z0-9_./-]*)[^"]*",\s*app_origin"#,
            // app_page("/settings/..."), page: Some("/settings/...")
            r#"(?:app_page|page:\s*Some)\(\s*"(/[A-Za-z0-9_./-]*)"#,
        ]
        .map(|p| regex::Regex::new(p).unwrap());
        let mut files = Vec::new();
        let mut stack: Vec<std::path::PathBuf> = dirs.iter().map(|d| services.join(d)).collect();
        while let Some(d) = stack.pop() {
            for e in std::fs::read_dir(&d).unwrap_or_else(|e| panic!("{}: {e}", d.display())) {
                let p = e.unwrap().path();
                if p.is_dir() {
                    stack.push(p);
                } else if p.extension().is_some_and(|x| x == "rs") {
                    files.push(p);
                }
            }
        }
        files.push(services.join("../scripts/runner/install.sh"));
        let mut found = Vec::new();
        let mut dead = Vec::new();
        for f in &files {
            let text = std::fs::read_to_string(f).unwrap();
            // Only what ships: a file's tests start at its test module.
            let shipped = text.split("#[cfg(test)]").next().unwrap_or("");
            let name = f.strip_prefix(&services).unwrap_or(f).display().to_string();
            if name.ends_with("e2e.rs") || name.contains("/tests") {
                continue;
            }
            for re in &pats {
                for c in re.captures_iter(shipped) {
                    let path = c[1].to_string();
                    if path.starts_with("/api/") {
                        continue;
                    }
                    found.push(format!("{name}: {path}"));
                    if page_of(&path).is_none() {
                        dead.push(format!("{name}: {path}"));
                    }
                }
            }
        }
        assert!(
            found.iter().any(|f| f.contains("/runs/detail")),
            "the scan read the runner's run link: {found:?}"
        );
        assert!(
            dead.is_empty(),
            "links to pages the dashboard doesn't have (add the page to \
             the dashboard's routes.ts and dashboard_routes.txt, or link a real one): {dead:?}"
        );
    }
}
