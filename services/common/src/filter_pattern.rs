//! GitHub Actions filter patterns, as `on.push.tags`, `tags-ignore`,
//! `branches` and `paths` read them (GitHub's "Filter pattern cheat sheet"):
//!
//!   - `*` matches zero or more characters, but not `/`.
//!   - `**` matches zero or more of any character; `**/` also matches no
//!     directory at all, so `**/README.md` takes `README.md`.
//!   - `?` matches zero or one of the preceding character (or class).
//!   - `+` matches one or more of the preceding character (or class).
//!   - `[...]` matches one character listed in the brackets or in a range
//!     (`[0-9a-z]`, `[CB]`).
//!   - `\` makes the next character literal.
//!   - A leading `!` excludes; a list is read in order, so a later pattern
//!     can take back what an earlier `!` excluded.
//!
//! Everything else, `.` included, is literal.

use regex::Regex;

/// The pattern as an anchored regular expression, or `None` when it can't be
/// read (it never is for a pattern GitHub accepts).
fn to_regex(pattern: &str) -> Option<Regex> {
    let chars: Vec<char> = pattern.chars().collect();
    let mut out = String::from("^");
    // Whether the last piece written is one character (or class) a `?` or
    // `+` may repeat.
    let mut repeatable = false;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        match c {
            '\\' if i + 1 < chars.len() => {
                out.push_str(&regex::escape(&chars[i + 1].to_string()));
                repeatable = true;
                i += 2;
                continue;
            }
            '*' if chars.get(i + 1) == Some(&'*') => {
                if chars.get(i + 2) == Some(&'/') {
                    out.push_str("(?:.*/)?");
                    i += 3;
                } else {
                    out.push_str(".*");
                    i += 2;
                }
                repeatable = false;
                continue;
            }
            '*' => {
                out.push_str("[^/]*");
                repeatable = false;
            }
            '?' | '+' if repeatable => {
                out.push(c);
                repeatable = false;
            }
            // After a `*` the set it matches is unchanged; anywhere else
            // there is nothing to repeat, so it is the character itself.
            '?' | '+' if i > 0 && chars[i - 1] == '*' => {}
            '[' => match class(&chars[i + 1..]) {
                Some((set, used)) => {
                    out.push_str(&set);
                    repeatable = true;
                    i += used + 1;
                    continue;
                }
                None => {
                    out.push_str(r"\[");
                    repeatable = true;
                }
            },
            _ => {
                out.push_str(&regex::escape(&c.to_string()));
                repeatable = true;
            }
        }
        i += 1;
    }
    out.push('$');
    Regex::new(&out).ok()
}

/// A `[...]` class starting just after its `[`: the regex class and how many
/// characters it took, the closing `]` included. `None` when it never closes
/// or is empty, and the `[` is then a literal.
fn class(rest: &[char]) -> Option<(String, usize)> {
    let end = rest.iter().position(|&c| c == ']')?;
    if end == 0 {
        return None;
    }
    let body = &rest[..end];
    let mut set = String::from("[");
    let mut j = 0;
    while j < body.len() {
        let c = body[j];
        if j + 2 < body.len() && body[j + 1] == '-' && c <= body[j + 2] {
            set.push_str(&regex::escape(&c.to_string()));
            set.push('-');
            set.push_str(&regex::escape(&body[j + 2].to_string()));
            j += 3;
        } else {
            set.push_str(&regex::escape(&c.to_string()));
            j += 1;
        }
    }
    set.push(']');
    Some((set, end + 1))
}

/// Whether one pattern (no leading `!`) matches `name`.
pub fn matches(pattern: &str, name: &str) -> bool {
    to_regex(pattern).is_some_and(|re| re.is_match(name))
}

/// Whether a list of filters takes `name`: patterns are read in order, a
/// match sets it in, a matching `!pattern` sets it out again.
pub fn list_takes(patterns: &[String], name: &str) -> bool {
    let mut on = false;
    for p in patterns {
        match p.strip_prefix('!') {
            Some(neg) if matches(neg, name) => on = false,
            None if matches(p, name) => on = true,
            _ => {}
        }
    }
    on
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every row of GitHub's "Filter pattern cheat sheet", plus the rules the
    /// sheet states in words: (pattern, matches, does not match).
    #[test]
    fn the_cheat_sheet_reads_as_github_reads_it() {
        let rows: &[(&str, &[&str], &[&str])] = &[
            // Branches and tags.
            (
                "feature/*",
                &["feature/my-branch", "feature/your-branch"],
                &["feature/a/b", "feature"],
            ),
            (
                "feature/**",
                &[
                    "feature/beta-a/my-branch",
                    "feature/your-branch",
                    "feature/mona/the/octocat",
                ],
                &["features/x"],
            ),
            ("main", &["main"], &["mainline", "a/main"]),
            (
                "releases/mona-the-octocat",
                &["releases/mona-the-octocat"],
                &["releases/mona"],
            ),
            ("*", &["main", "releases"], &["releases/v1"]),
            ("**", &["all/the/branches", "every/tag", "x"], &[]),
            (
                "*feature",
                &["mona-feature", "feature", "ver-10-feature"],
                &["a/feature"],
            ),
            ("v2*", &["v2", "v2.0", "v2.9"], &["v3", "v2/x"]),
            (
                "v[12].[0-9]+.[0-9]+",
                &["v1.10.1", "v2.0.0", "v1.0.10"],
                &["v3.0.0", "v1.0", "v1.a.0", "v1x0.0"],
            ),
            // Paths.
            (
                "*.jsx?",
                &["page.js", "page.jsx"],
                &["page.jsxx", "a/page.js"],
            ),
            ("**.js", &["app.js", "index.js", "src/app.js"], &["app.ts"]),
            (
                "docs/*",
                &["docs/README.md", "docs/file.txt"],
                &["docs/a/b.md"],
            ),
            (
                "docs/**",
                &["docs/README.md", "docs/mona/octocat.txt"],
                &["src/docs.md"],
            ),
            (
                "docs/**/*.md",
                &[
                    "docs/README.md",
                    "docs/mona/hello-world.md",
                    "docs/a/markdown/file.md",
                ],
                &["docs/a/file.txt"],
            ),
            (
                "**/docs/**",
                &[
                    "docs/hello.md",
                    "dir/docs/my-file.txt",
                    "space/docs/plan/space.doc",
                ],
                &["docs"],
            ),
            (
                "**/README.md",
                &["README.md", "js/README.md"],
                &["README.mdx"],
            ),
            (
                "**/*src/**",
                &["a/src/app.js", "my-src/code/js/app.js"],
                &["src.js"],
            ),
            ("**/*-post.md", &["my-post.md", "path/their-post.md"], &[]),
            (
                "**/migrate-*.sql",
                &[
                    "migrate-10909.sql",
                    "db/migrate-v1.0.sql",
                    "db/sept/migrate-v1.sql",
                ],
                &["db/migrate.sql"],
            ),
            ("*.md", &["README.md"], &["docs/README.md"]),
            ("README*", &["README.md", "README.doc"], &["docs/README.md"]),
            // `?` and `+` repeat the preceding character or class.
            ("v?[0-9]*", &["v1", "1.2", "v10.0"], &["x1", "vv1"]),
            ("a+b", &["ab", "aaab"], &["b"]),
            ("[CB]at", &["Cat", "Bat"], &["Hat", "cat"]),
            ("[1-2]00", &["100", "200"], &["300"]),
            ("[0-9a-z]", &["5", "q"], &["Q", "55"]),
            // `\` makes a special character literal.
            (r"v1\+build", &["v1+build"], &["v1build", "v11build"]),
            (r"release\*", &["release*"], &["release1"]),
            (r"what\?", &["what?"], &["what", "wha"]),
            (r"\[x\]", &["[x]"], &["x"]),
            // Nothing to repeat: the character itself.
            ("+v", &["+v"], &["v"]),
            // An unclosed class is a literal `[`.
            ("v[1", &["v[1"], &["v1"]),
        ];
        for (pattern, yes, no) in rows {
            for name in *yes {
                assert!(matches(pattern, name), "{pattern} should take {name}");
            }
            for name in *no {
                assert!(!matches(pattern, name), "{pattern} should not take {name}");
            }
        }
    }

    #[test]
    fn exclusions_are_read_in_order() {
        let l = |ps: &[&str]| ps.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        // The sheet's `*.md` then `!README.md`.
        assert!(list_takes(&l(&["*.md", "!README.md"]), "hello.md"));
        assert!(!list_takes(&l(&["*.md", "!README.md"]), "README.md"));
        // A later pattern takes back what an earlier `!` set out.
        let ps = l(&["*.md", "!README*", "README-x.md"]);
        assert!(list_takes(&ps, "README-x.md"));
        assert!(!list_takes(&ps, "README-y.md"));
        // Only a `!` that matches sets a name out.
        assert!(list_takes(&l(&["v*", "!v*-rc*"]), "v1.2.0"));
        assert!(!list_takes(&l(&["v*", "!v*-rc*"]), "v1.2.0-rc1"));
        // A `!` alone takes nothing.
        assert!(!list_takes(&l(&["!v*"]), "x1"));
    }
}
