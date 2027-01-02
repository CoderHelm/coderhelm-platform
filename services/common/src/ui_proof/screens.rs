//! Whether a change touches a screen, and which.
//!
//! The team's app map (Floorplan, `crate::app_map`) knows each screen, the
//! file it is in and what that file imports. A changed file that is a
//! screen's, or one a screen's file links to directly (a component it
//! renders, a hook it calls), touches that screen. Without a map, or when
//! the map doesn't have the file, the path is read the way the preview
//! reads it (`crate::preview::is_user_visible`).

use serde_json::Value;

/// One screen the change touches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Touched {
    /// The screen's address on the site (`/cart`), "" when the map has none.
    pub url: String,
    /// Its name on the map.
    pub name: String,
    /// The changed file that reaches it.
    pub by: String,
}

/// What the change touches.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Reach {
    /// Screens on the map the change reaches.
    pub screens: Vec<Touched>,
    /// Changed files that read as something a person sees, without a map.
    pub visible: Vec<String>,
    /// The change has more files than GitHub lists ([`LISTED_FILES`]): what
    /// the others touch isn't known.
    pub more: bool,
}

/// The files GitHub lists of a comparison at most.
pub const LISTED_FILES: usize = 300;

impl Reach {
    pub fn any(&self) -> bool {
        !self.screens.is_empty() || !self.visible.is_empty() || self.more
    }

    /// One line on what the change touches, for the run page.
    pub fn line(&self) -> String {
        if !self.screens.is_empty() {
            let names: Vec<String> = self
                .screens
                .iter()
                .take(4)
                .map(|t| {
                    if t.url.is_empty() {
                        t.name.clone()
                    } else {
                        format!("`{}`", t.url)
                    }
                })
                .collect();
            format!("the change reaches {} on the app map", names.join(", "))
        } else if !self.visible.is_empty() {
            format!(
                "the change edits {} a person sees",
                self.visible
                    .iter()
                    .take(3)
                    .map(|p| format!("`{p}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        } else if self.more {
            format!("the change has more than the {LISTED_FILES} files GitHub lists, so it may touch a page")
        } else {
            "the change touches no screen".into()
        }
    }
}

fn arr<'a>(v: &'a Value, k: &str) -> impl Iterator<Item = &'a Value> {
    v[k].as_array().into_iter().flatten()
}

/// What `changed` (repository paths of `repo`) touches, on `graph` when
/// there is one.
pub fn reach(graph: Option<&Value>, repo: &str, changed: &[String]) -> Reach {
    let mut out = Reach::default();
    if let Some(g) = graph {
        let mapped: Vec<(String, &String)> = changed
            .iter()
            .filter_map(|p| crate::app_map::map_path(g, repo, p).map(|m| (m, p)))
            .collect();
        for s in arr(g, "screens") {
            let Some(file) = s["file"].as_str() else {
                continue;
            };
            let fid = format!("f:{file}");
            let by = mapped.iter().find(|(m, _)| {
                m == file
                    || arr(g, "links").any(|l| {
                        let (a, b) = (l["a"].as_str().unwrap_or(""), l["b"].as_str().unwrap_or(""));
                        let mid = format!("f:{m}");
                        (a == fid && b == mid) || (a == mid && b == fid)
                    })
            });
            if let Some((_, orig)) = by {
                let t = Touched {
                    url: s["url"].as_str().unwrap_or("").to_string(),
                    name: s["name"].as_str().unwrap_or("").to_string(),
                    by: (*orig).clone(),
                };
                if !out.screens.contains(&t) {
                    out.screens.push(t);
                }
            }
        }
    }
    out.visible = changed
        .iter()
        .filter(|p| crate::preview::is_user_visible(p))
        .cloned()
        .collect();
    out
}

/// [`reach`] of the files a comparison lists, `(path, status, patch)` each.
/// A deleted file counts too, and a full list is a change that may touch
/// more than it says.
pub fn reach_of(graph: Option<&Value>, repo: &str, files: &[(String, String, String)]) -> Reach {
    let changed: Vec<String> = files.iter().map(|(p, _, _)| p.clone()).collect();
    Reach {
        more: files.len() >= LISTED_FILES,
        ..reach(graph, repo, &changed)
    }
}

/// The page to open for a look at the change: one the change touches and a
/// criterion names, else the first it touches, else a criterion's. Only an
/// address that can be opened as it is (`/orders/[id]` can't).
pub fn look_page(touched: &[String], named: &[String]) -> Option<String> {
    let opens = |p: &&String| p.starts_with('/') && !p.contains(['[', ':', '*', '{', '$']);
    touched
        .iter()
        .filter(|p| named.contains(p))
        .chain(touched)
        .chain(named)
        .find(opens)
        .cloned()
}

/// The site paths to prove on: the screens' addresses first, then the
/// pages the preview reads from the changed files.
pub fn pages(reach: &Reach, routes: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for t in &reach.screens {
        if t.url.starts_with('/') && !out.contains(&t.url) {
            out.push(t.url.clone());
        }
    }
    for r in routes {
        if !out.contains(r) {
            out.push(r.clone());
        }
    }
    out
}
