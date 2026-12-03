//! A pull request never ships a placeholder in place of what its ticket
//! asks for.
//!
//! A run's plan put a scheduled function's module in an infrastructure
//! repository and the function's code in an API repository. Only the
//! first pull request was opened, and its function was a placeholder file
//! (`modules/<name>/placeholder/index.js`): the change looked complete in
//! the repository it was in, and the real code was nowhere.
//!
//! [`stubs`] reads a pull request's diff (each changed file, its status and
//! its patch) and names every place that stands in for real code: a file
//! the diff adds under a `placeholder` folder or named so, an added handler
//! whose body is empty, `throw new Error("not implemented")` and its kin in other
//! languages, and a `TODO` that says the implementation is still to come.
//! Tests, fixtures, mocks and documents are not read: a stub there is the
//! test's own. A file the diff removes ships nothing, and a file it only
//! changes is read by the lines it adds, never by its path. The ready
//! decision (`ready::decide`) never offers a pull
//! request for review while this finds anything; CoderHelm's coder replaces
//! each one, or, when the real code belongs to another repository of the
//! same plan, that repository is built first and the pull requests are
//! linked.

use std::sync::LazyLock;

use regex::Regex;

/// One file a pull request changes, as GitHub lists it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Changed {
    pub path: String,
    /// GitHub's status: `added`, `removed`, `modified`, `renamed`,
    /// `copied`, `changed` or `unchanged`.
    pub status: String,
    /// The unified patch; empty when GitHub leaves it out (binary or too
    /// large).
    pub patch: String,
}

impl Changed {
    /// One entry of GitHub's pull request files listing.
    pub fn of_github(f: &serde_json::Value) -> Option<Changed> {
        Some(Changed {
            path: f["filename"].as_str()?.to_string(),
            status: f["status"].as_str().unwrap_or("").to_string(),
            patch: f["patch"].as_str().unwrap_or("").to_string(),
        })
    }

    /// The file is new at its path in this diff: added, or renamed or
    /// copied into it.
    fn new_at_path(&self) -> bool {
        matches!(self.status.as_str(), "added" | "renamed" | "copied")
    }
}

/// One place that stands in for real code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stub {
    pub path: String,
    /// The head line, when the patch shows it; 0 for the whole file.
    pub line: u64,
    /// What it is, in plain words.
    pub what: String,
}

impl Stub {
    /// One line for the pull request and the coder.
    pub fn line(&self) -> String {
        let at = if self.line > 0 {
            format!("`{}:{}`", self.path, self.line)
        } else {
            format!("`{}`", self.path)
        };
        format!(
            "{at} ships {} in place of the code the ticket needs",
            self.what
        )
    }
}

static NOT_IMPLEMENTED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)(throw\s+new\s+\w*Error\(\s*["'`][^"'`]*not\s+(yet\s+)?implemented|unimplemented!\(|todo!\(|raise\s+NotImplementedError|panic\(\s*"[^"]*not\s+implemented)"#,
    )
    .expect("regex")
});

static TODO_IMPL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)(//|#|/\*|\*|--)\s*(todo|fixme)\b[^\n]*\b(implement|real (code|handler|logic)|replace (this|the placeholder|the stub))",
    )
    .expect("regex")
});

static PLACEHOLDER_COMMENT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)(//|#|/\*|\*|--)\s*(placeholder|stub)\b[^\n]*\b(code|handler|implementation|lambda|function|until|for now|replaced)",
    )
    .expect("regex")
});

static EMPTY_HANDLER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)(handler\s*[:=]\s*(async\s*)?(\([^)]*\)|\w+)\s*=>\s*\{\s*\}|function\s+handler\s*\([^)]*\)\s*\{\s*\}|handler\s*[:=]\s*(async\s+)?function\s*\([^)]*\)\s*\{\s*\})",
    )
    .expect("regex")
});

/// A Python entry point by the names a function runtime calls: a no-op
/// hook such as `error_handler` or an abstract method is real code.
static PY_HANDLER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*(async\s+)?def\s+(lambda_)?handler\s*\(").expect("regex"));

/// A path a stub belongs in: tests, fixtures, mocks, documents.
fn not_read(path: &str) -> bool {
    let p = path.to_ascii_lowercase();
    let segs: Vec<&str> = p.split('/').collect();
    let name = segs.last().copied().unwrap_or("");
    segs.iter().any(|s| {
        matches!(
            *s,
            "test"
                | "tests"
                | "__tests__"
                | "spec"
                | "specs"
                | "fixtures"
                | "__mocks__"
                | "mocks"
                | "testdata"
                | "e2e"
                | "docs"
        )
    }) || name.contains(".test.")
        || name.contains(".spec.")
        || name.contains("_test.")
        || name.starts_with("test_")
        || [".md", ".mdx", ".txt", ".rst", ".snap"]
            .iter()
            .any(|x| name.ends_with(x))
}

/// A file that is itself a placeholder: under a `placeholder` folder, or
/// named so. A `stub` or `stubs` folder is not read by its name: generated
/// RPC stubs are real code.
fn placeholder_path(path: &str) -> bool {
    let p = path.to_ascii_lowercase();
    let segs: Vec<&str> = p.split('/').collect();
    let (dirs, name) = segs.split_at(segs.len().saturating_sub(1));
    let stem = name
        .first()
        .map(|n| n.split('.').next().unwrap_or(n))
        .unwrap_or("");
    dirs.iter()
        .any(|d| matches!(*d, "placeholder" | "placeholders"))
        || stem == "placeholder"
}

/// Every place in the diff (one [`Changed`] per file) that stands in for
/// real code. See the module comment.
pub fn stubs(files: &[Changed]) -> Vec<Stub> {
    let mut out = Vec::new();
    for file in files {
        let (path, patch) = (&file.path, &file.patch);
        // A removed file ships nothing, whatever its path was.
        if file.status == "removed" || not_read(path) {
            continue;
        }
        if file.new_at_path() && placeholder_path(path) {
            out.push(Stub {
                path: path.clone(),
                line: 0,
                what: "a placeholder file".into(),
            });
            continue;
        }
        let mut line = 0u64;
        let mut py_handler_at: Option<u64> = None;
        for l in patch.lines() {
            if let Some(h) = l.strip_prefix("@@") {
                line = h
                    .split('+')
                    .nth(1)
                    .and_then(|p| p.trim().split([',', ' ']).next())
                    .and_then(|n| n.parse().ok())
                    .unwrap_or(0);
                py_handler_at = None;
                continue;
            }
            let (added, text) = match l.chars().next() {
                Some('+') if !l.starts_with("+++") => (true, &l[1..]),
                Some('-') | Some('\\') => continue,
                _ => (false, l.get(1..).unwrap_or("")),
            };
            let here = line;
            line += 1;
            if !added {
                py_handler_at = None;
                continue;
            }
            let what = if NOT_IMPLEMENTED.is_match(text) {
                Some("a \"not implemented\" error")
            } else if EMPTY_HANDLER.is_match(text) {
                Some("an empty handler")
            } else if TODO_IMPL.is_match(text) {
                Some("a TODO where the implementation goes")
            } else if PLACEHOLDER_COMMENT.is_match(text) {
                Some("placeholder code")
            } else {
                None
            };
            if let Some(what) = what {
                out.push(Stub {
                    path: path.clone(),
                    line: here,
                    what: what.into(),
                });
                py_handler_at = None;
                continue;
            }
            let t = text.trim();
            if PY_HANDLER.is_match(text) {
                py_handler_at = Some(here);
                continue;
            }
            if let Some(at) = py_handler_at {
                if t.is_empty() || t.starts_with('#') || t.starts_with("\"\"\"") {
                    continue;
                }
                if matches!(t, "pass" | "..." | "return" | "return None") {
                    out.push(Stub {
                        path: path.clone(),
                        line: at,
                        what: "an empty handler".into(),
                    });
                }
                py_handler_at = None;
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(path: &str, added: &[&str]) -> Changed {
        let mut patch = format!("@@ -0,0 +1,{} @@\n", added.len());
        for a in added {
            patch.push('+');
            patch.push_str(a);
            patch.push('\n');
        }
        Changed {
            path: path.to_string(),
            status: "added".into(),
            patch,
        }
    }

    #[test]
    fn a_placeholder_file_is_found() {
        let s = stubs(&[f(
            "modules/stock_sync/placeholder/index.js",
            &["exports.handler = async () => ({ statusCode: 200 });"],
        )]);
        assert_eq!(s.len(), 1);
        assert_eq!(s[0].line, 0);
        assert!(s[0].line().contains("placeholder file"), "{}", s[0].line());
        assert_eq!(crate::rendered::person_text(&s[0].line()), None);
    }

    #[test]
    fn stand_ins_for_code_are_found_in_each_language() {
        for (path, lines) in [
            (
                "src/sync.ts",
                vec![
                    "export async function run() {",
                    "  throw new Error(\"Not implemented\");",
                    "}",
                ],
            ),
            ("src/sync.rs", vec!["pub fn run() {", "    todo!()", "}"]),
            (
                "src/sync.py",
                vec!["def run():", "    raise NotImplementedError"],
            ),
            (
                "lambda/index.js",
                vec!["exports.handler = async (event) => {}"],
            ),
            (
                "lambda/index.ts",
                vec!["export const handler = async (event: Event) => {};"],
            ),
            (
                "lambda/handler.py",
                vec!["def lambda_handler(event, context):", "    pass"],
            ),
            (
                "src/stock.go",
                vec!["// TODO: implement the nightly stock sync"],
            ),
            (
                "src/stock.js",
                vec!["// placeholder handler until the api repo ships"],
            ),
        ] {
            let s = stubs(&[f(path, &lines)]);
            assert_eq!(s.len(), 1, "{path}: {s:?}");
            assert!(s[0].line > 0, "{path}");
        }
    }

    #[test]
    fn real_code_tests_and_form_placeholders_pass() {
        let s = stubs(&[
            f(
                "lambda/index.js",
                &[
                    "exports.handler = async (event) => {",
                    "  const rows = await syncStock(event.date);",
                    "  return { synced: rows.length };",
                    "};",
                ],
            ),
            f(
                "lambda/handler.py",
                &["def handler(event, context):", "    return sync(event)"],
            ),
            f(
                "src/Search.tsx",
                &["<input placeholder=\"Search books\" />"],
            ),
            f("src/styles.css", &["input::placeholder { color: gray; }"]),
            f(
                "tests/sync.test.js",
                &["throw new Error('not implemented')"],
            ),
            f(
                "src/__mocks__/client.ts",
                &["export const handler = async () => {};"],
            ),
            f("docs/sync.md", &["TODO: implement the retries section"]),
        ]);
        assert!(s.is_empty(), "{s:?}");
    }

    #[test]
    fn a_removed_placeholder_or_a_changed_file_in_its_folder_is_not_a_stub() {
        // The fix for a shipped placeholder removes it and adds the real
        // code: the listing still names the removed path.
        let removed = Changed {
            path: "modules/stock_sync/placeholder/index.js".into(),
            status: "removed".into(),
            patch: "@@ -1,1 +0,0 @@\n-exports.handler = async () => ({ statusCode: 200 });\n"
                .into(),
        };
        let real = f(
            "modules/stock_sync/index.js",
            &["exports.handler = async (event) => syncStock(event.date);"],
        );
        // A file already under such a folder, changed only by real lines.
        let changed = Changed {
            path: "vendor/placeholder/config.js".into(),
            status: "modified".into(),
            patch: "@@ -3,1 +3,1 @@\n-const RETRIES = 2;\n+const RETRIES = 3;\n".into(),
        };
        assert!(stubs(&[removed, real, changed]).is_empty());
        // A file renamed into a placeholder folder is new at its path.
        let moved = Changed {
            path: "modules/stock_sync/placeholder/index.js".into(),
            status: "renamed".into(),
            patch: String::new(),
        };
        assert_eq!(stubs(&[moved]).len(), 1);
    }

    #[test]
    fn generated_stubs_and_no_op_hooks_are_real_code() {
        let s = stubs(&[
            f(
                "src/rpc/stubs/inventory_pb2_grpc.py",
                &["class InventoryStub(object):", "    pass"],
            ),
            f(
                "src/app/hooks.py",
                &["def error_handler(request, exc):", "    pass"],
            ),
            f(
                "src/app/base.py",
                &["    def handle_handler(self, event):", "        ..."],
            ),
        ]);
        assert!(s.is_empty(), "{s:?}");
    }

    #[test]
    fn the_github_listing_carries_the_status() {
        let v = serde_json::json!({
            "filename": "modules/stock_sync/placeholder/index.js",
            "status": "removed",
            "patch": "@@ -1 +0,0 @@\n-x\n"
        });
        let c = Changed::of_github(&v).unwrap();
        assert_eq!(c.status, "removed");
        assert!(stubs(&[c]).is_empty());
    }
}
