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
    /// Your machine.
    Machine,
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
}
