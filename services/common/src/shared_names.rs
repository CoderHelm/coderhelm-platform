//! Branches others work from, by the names teams give them: for one GitHub
//! says nothing about, neither the default nor protected.

/// The long-lived ones, by their whole name.
const KEPT: &[&str] = &[
    "main",
    "master",
    "trunk",
    "mainline",
    "develop",
    "development",
    "dev",
    "integration",
    "next",
    "test",
    "testing",
    "qa",
    "uat",
    "stage",
    "staging",
    "preprod",
    "pre-prod",
    "preproduction",
    "pre-production",
    "prod",
    "production",
    "live",
    "release",
    "releases",
    "stable",
    "gh-pages",
];

/// Whether the whole name is one teams keep.
pub fn kept(branch: &str) -> bool {
    KEPT.contains(&branch.to_ascii_lowercase().as_str())
}

/// Whether the name is a release's: `release/1.4`, `release-1.4`, `v1.x`.
pub fn of_a_release(branch: &str) -> bool {
    let b = branch.to_ascii_lowercase();
    let version = b.strip_prefix('v').unwrap_or(&b);
    ["release/", "releases/", "release-"]
        .iter()
        .any(|p| b.starts_with(p))
        || (version.starts_with(|c: char| c.is_ascii_digit())
            && (version.contains('.') || version.len() < b.len())
            && version
                .split('.')
                .all(|n| n == "x" || (!n.is_empty() && n.chars().all(|c| c.is_ascii_digit()))))
}

/// Whether the name is one of a kind teams release or deploy from.
pub fn of_a_kind(branch: &str) -> bool {
    let b = branch.to_ascii_lowercase();
    of_a_release(branch)
        || ["hotfix/", "deploy/", "deployment/", "env/", "environment/"]
            .iter()
            .any(|p| b.starts_with(p))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_teams_keep_are_told_from_work() {
        for b in ["main", "Develop", "staging", "production"] {
            assert!(kept(b), "{b}");
        }
        for b in ["release/1.4", "release-1.4", "v1.x", "v2", "1.x", "1.4.2"] {
            assert!(of_a_release(b) && of_a_kind(b) && !kept(b), "{b}");
        }
        for b in ["hotfix/cart", "deploy/eu", "env/qa"] {
            assert!(of_a_kind(b) && !of_a_release(b), "{b}");
        }
        for b in [
            "feature/release",
            "release_notes",
            "v1-cart",
            "412",
            "main-menu",
            "vat",
        ] {
            assert!(!kept(b) && !of_a_kind(b), "{b}");
        }
    }
}
