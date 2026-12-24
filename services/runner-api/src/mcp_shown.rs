//! What a repository's MCP server would start, as its person sees it before
//! they say yes: the command, its arguments and address, the names of its
//! environment variables and headers, and what differs from the last one
//! they approved.
//!
//! Never the value of a variable or a header. What looks like a secret in a
//! command, an argument or an address is [`HIDDEN`] and counted, so the
//! page can say that something isn't shown. When unsure, it is hidden.

use std::sync::LazyLock;

use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::project::secret_name;

/// What stands where something is hidden.
pub const HIDDEN: &str = "[hidden]";
/// The longest text shown whole, and the most entries in a list.
pub const TEXT_MAX: usize = 400;
pub const LIST_MAX: usize = 40;
/// The approvals a machine names.
pub const APPROVALS_MAX: usize = 5;
/// All that one machine's servers may show together, in bytes: a heartbeat
/// is one record.
pub const ALL_MAX: usize = 60_000;

/// One server as it would start.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct McpView {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub command: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    /// A remote server's address.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub address: String,
    /// Names only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env: Vec<String>,
    /// Names only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub headers: Vec<String>,
    /// The repository's files it names.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
    /// How many places are [`HIDDEN`].
    #[serde(default)]
    pub hidden: u32,
    /// Some of it was too long to show.
    #[serde(default)]
    pub cut: bool,
    /// It starts a program that downloads what it runs (`npx`, `uvx`).
    #[serde(default)]
    pub downloads: bool,
}

/// Which part of a server differs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum McpPart {
    Command,
    Arguments,
    Address,
    Env,
    Header,
    File,
    /// A setting runs don't use, or one this version doesn't know.
    Other,
}

/// How that part differs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum McpHow {
    Added,
    Removed,
    Changed,
}

/// One difference from the last approved one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct McpChange {
    pub part: McpPart,
    pub how: McpHow,
    /// The variable, header or file.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    /// It differs only in what is hidden or cut.
    #[serde(default)]
    pub unseen: bool,
}

/// A server that waits for its person's yes ([`crate::own_mcp::OwnServer::shown`]).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct McpShown {
    /// The word a yes to this carries back
    /// ([`crate::own_mcp::McpChoice::look`]). Only the machine knows what
    /// it stands for, and it works once.
    pub look: String,
    pub now: McpView,
    /// The last one approved, when the machine kept it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub was: Option<McpView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changes: Vec<McpChange>,
    /// One was approved, by a runner that didn't keep what it was.
    #[serde(default)]
    pub was_unknown: bool,
    /// Another clone here has it another way; the yes is for this one.
    #[serde(default)]
    pub other_clone: bool,
}

/// Where a yes came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ApprovedFrom {
    #[default]
    Page,
    Terminal,
    ClaudeCode,
}

impl ApprovedFrom {
    pub fn word(self) -> &'static str {
        match self {
            ApprovedFrom::Page => "on the CoderHelm page",
            ApprovedFrom::Terminal => "in a terminal on this machine",
            ApprovedFrom::ClaudeCode => "in Claude Code",
        }
    }
}

/// A yes this machine took.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct McpApproval {
    pub server: String,
    pub repo: String,
    /// Epoch milliseconds.
    pub at: i64,
    #[serde(default)]
    pub from: ApprovedFrom,
}

impl McpView {
    /// Cut to what a heartbeat keeps; it says so when something went.
    pub fn fit(mut self) -> Self {
        let mut cut = false;
        for s in [&mut self.command, &mut self.address] {
            cut |= shorten(s);
        }
        for l in [
            &mut self.args,
            &mut self.env,
            &mut self.headers,
            &mut self.files,
        ] {
            cut |= l.len() > LIST_MAX;
            l.truncate(LIST_MAX);
            for s in l {
                cut |= shorten(s);
            }
        }
        self.cut |= cut;
        self
    }

    fn size(&self) -> usize {
        let l = |v: &[String]| v.iter().map(|s| s.len() + 4).sum::<usize>();
        self.command.len()
            + self.address.len()
            + l(&self.args)
            + l(&self.env)
            + l(&self.headers)
            + l(&self.files)
    }
}

impl McpShown {
    pub fn fit(mut self) -> Self {
        self.now = self.now.fit();
        self.was = self.was.map(McpView::fit);
        self.changes.truncate(LIST_MAX);
        for c in &mut self.changes {
            shorten(&mut c.name);
        }
        self
    }

    pub fn size(&self) -> usize {
        self.now.size()
            + self.was.as_ref().map_or(0, McpView::size)
            + self
                .changes
                .iter()
                .map(|c| c.name.len() + 60)
                .sum::<usize>()
    }
}

/// `s` in at most [`TEXT_MAX`] characters; true when it was longer.
fn shorten(s: &mut String) -> bool {
    match s.char_indices().nth(TEXT_MAX) {
        Some((at, _)) => {
            s.truncate(at);
            true
        }
        None => false,
    }
}

/// `text` with every character that prints nothing, or turns the text
/// around, shown as one that does.
pub fn printable(text: &str) -> String {
    text.chars()
        .map(|c| {
            let unseen = c.is_control()
                || matches!(c as u32,
                    0x00AD | 0x034F | 0x061C | 0x115F | 0x1160 | 0x17B4 | 0x17B5 | 0x180B..=0x180F
                    | 0x200B..=0x200F | 0x2028..=0x202E | 0x2060..=0x206F | 0x3164 | 0xFE00..=0xFE0F
                    | 0xFEFF | 0xFFA0 | 0xFFF0..=0xFFF8 | 0xE0000..=0xE0FFF);
            if unseen {
                char::REPLACEMENT_CHARACTER
            } else {
                c
            }
        })
        .collect()
}

/// `user:password@` in an address, and each value of its query.
static USERINFO: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"([A-Za-z][A-Za-z0-9+.\-]*://)([^/\s"'`?#]+)@"#).expect("userinfo pattern")
});
static QUERY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"([?&;][^=&;\s"'`#]+=)([^&;\s"'`#]+)"#).expect("query pattern"));
static FRAGMENT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(://[^\s"'`#]*#)([^\s"'`]+)"#).expect("fragment pattern"));
static ADDRESS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"[A-Za-z][A-Za-z0-9+.\-]*://[^\s"'`]+"#).expect("address pattern")
});
/// `Bearer abc`, `Basic abc`.
static SCHEME: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)\b(bearer|basic|token)(\s+)([^\s"'`]+)"#).expect("scheme pattern")
});
/// `name=value`, `name: value`, `"name": "value"`.
static NAMED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"([A-Za-z0-9_.\-]+)(["']?\s*[=:]\s*["']?)([^\s"'`&;,]+)"#).expect("named pattern")
});
/// `--name value` in one text.
static FLAGGED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(--?[A-Za-z0-9_.\-]+)(\s+["']?)([^\s"'`\-][^\s"'`]*)"#).expect("flag pattern")
});
/// `${NAME}`, `${NAME:-default}`, `$NAME`.
static VARIABLE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^\$(?:\{[A-Za-z_][A-Za-z0-9_]*\}|[A-Za-z_][A-Za-z0-9_]*)$")
        .expect("variable pattern")
});

/// Whether a flag's or a setting's name says its value is a secret. Wider
/// than [`secret_name`]: the short words people use in commands.
fn says_secret(name: &str) -> bool {
    let bare = name.trim_start_matches('-').to_ascii_lowercase();
    secret_name(&bare)
        || bare.split(|c: char| !c.is_ascii_alphanumeric()).any(|w| {
            matches!(
                w,
                "pass" | "pwd" | "pw" | "pat" | "jwt" | "bearer" | "sig" | "signature" | "cert"
            )
        })
}

/// A value to hide: anything but a variable's name.
fn value(v: &str) -> &str {
    if VARIABLE.is_match(v) || v.starts_with(HIDDEN) {
        v
    } else {
        HIDDEN
    }
}

/// A piece of an address's path that reads as a key: long, with letters and
/// digits.
fn keyish(piece: &str) -> bool {
    piece.len() >= 16
        && piece.chars().any(|c| c.is_ascii_digit())
        && piece.chars().any(|c| c.is_ascii_alphabetic())
        && !piece.contains('.')
}

fn address(a: &str) -> String {
    let a = USERINFO.replace_all(a, |c: &regex::Captures| format!("{}{HIDDEN}@", &c[1]));
    let a = FRAGMENT.replace_all(&a, |c: &regex::Captures| {
        format!("{}{}", &c[1], value(&c[2]))
    });
    let a = QUERY.replace_all(&a, |c: &regex::Captures| {
        format!("{}{}", &c[1], value(&c[2]))
    });
    let Some((head, rest)) = a.split_once("://") else {
        return a.into_owned();
    };
    let end = rest.find(['?', '#']).unwrap_or(rest.len());
    let path: Vec<&str> = rest[..end]
        .split('/')
        .enumerate()
        .map(|(i, p)| if i > 0 && keyish(p) { HIDDEN } else { p })
        .collect();
    format!("{head}://{}{}", path.join("/"), &rest[end..])
}

/// `text` as it may be shown: nothing in it that looks like a secret.
pub fn text(text: &str) -> String {
    let t = printable(text);
    let t = ADDRESS.replace_all(&t, |c: &regex::Captures| address(&c[0]));
    let t = SCHEME.replace_all(&t, |c: &regex::Captures| {
        format!("{}{}{}", &c[1], &c[2], value(&c[3]))
    });
    let t = NAMED.replace_all(&t, |c: &regex::Captures| {
        if says_secret(&c[1])
            && !matches!(
                c[3].to_ascii_lowercase().as_str(),
                "bearer" | "basic" | "token"
            )
        {
            format!("{}{}{}", &c[1], &c[2], value(&c[3]))
        } else {
            c[0].to_string()
        }
    });
    let t = FLAGGED.replace_all(&t, |c: &regex::Captures| {
        if says_secret(&c[1]) {
            format!("{}{}{}", &c[1], &c[2], value(&c[3]))
        } else {
            c[0].to_string()
        }
    });
    crate::scan::scrub(&defaults(&t))
}

/// `${NAME:-default}` with the default hidden: a key is often written there.
fn defaults(t: &str) -> String {
    static DEFAULT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(:?[-=+?])([^}]*)\}").expect("default pattern")
    });
    DEFAULT
        .replace_all(t, |c: &regex::Captures| {
            if c[3].is_empty() {
                c[0].to_string()
            } else {
                format!("${{{}{}{HIDDEN}}}", &c[1], &c[2])
            }
        })
        .into_owned()
}

/// A command's arguments as they may be shown: each by itself, and by the
/// flag before it.
pub fn args(all: &[&str]) -> Vec<String> {
    let mut before = "";
    all.iter()
        .map(|a| {
            let flag = std::mem::replace(&mut before, *a);
            let is_value = flag.starts_with('-') && !flag.contains('=') && !a.starts_with("--");
            // `-p 8080` is a port; `-p` with a word may be a password.
            let short = flag == "-p" && !a.chars().all(|c| c.is_ascii_digit() || c == ':');
            if is_value && (short || says_secret(flag)) {
                return value(&printable(a)).to_string();
            }
            // `-u name:password`
            if is_value && matches!(flag, "-u" | "--user") {
                if let Some((who, _)) = a.split_once(':') {
                    return format!("{}:{HIDDEN}", text(who));
                }
            }
            // `-pPASSWORD`
            if let Some(rest) = a.strip_prefix("-p") {
                if !rest.is_empty()
                    && !rest.starts_with(['=', '-'])
                    && !rest.chars().all(|c| c.is_ascii_digit() || c == ':')
                {
                    return format!("-p{HIDDEN}");
                }
            }
            text(a)
        })
        .collect()
}

/// How many places in `shown` are hidden.
pub fn hidden_in(shown: &str) -> u32 {
    shown.matches(HIDDEN).count() as u32
}

/// Whether a command, by its name, downloads the program it runs.
pub fn downloads(command: &str, args: &[&str]) -> bool {
    let name = |c: &str| c.rsplit('/').next().unwrap_or(c).to_ascii_lowercase();
    let first = args.iter().find(|a| !a.starts_with('-')).copied();
    let one = |c: &str, next: Option<&str>| match name(c).as_str() {
        "npx" | "uvx" | "bunx" | "pipx" | "docker" | "podman" => true,
        "npm" | "pnpm" | "yarn" => matches!(next, Some("exec" | "dlx" | "x")),
        "uv" => matches!(next, Some("tool" | "run")),
        "bun" => next == Some("x"),
        "deno" | "go" => next == Some("run"),
        _ => false,
    };
    one(command, first)
        || args.iter().any(|a| {
            // `sh -c "npx thing"`, `cmd /c npx thing`
            let w: Vec<&str> = a.split_whitespace().collect();
            w.iter()
                .enumerate()
                .any(|(i, x)| one(x, w.get(i + 1).copied()))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_looks_like_a_secret_is_hidden_and_the_rest_is_shown() {
        for (given, shown) in [
            ("https://mcp.example.com/v1", "https://mcp.example.com/v1"),
            (
                "https://priya:pa55@mcp.example.com/v1?team=blue&key=abc#frag",
                "https://[hidden]@mcp.example.com/v1?team=[hidden]&key=[hidden]#[hidden]",
            ),
            (
                "https://hooks.example.com/services/a1b2c3d4e5f6a7b8/x",
                "https://hooks.example.com/services/[hidden]/x",
            ),
            (
                "https://${HOST}/mcp?key=${API_KEY}",
                "https://${HOST}/mcp?key=${API_KEY}",
            ),
            ("--api-key=abc", "--api-key=[hidden]"),
            ("--api-key=${API_KEY}", "--api-key=${API_KEY}"),
            ("--mode=fast", "--mode=fast"),
            (
                "Authorization: Bearer abc",
                "Authorization: Bearer [hidden]",
            ),
            (
                "DB_PASSWORD=hunter2 node tools/x.js --port 80",
                "DB_PASSWORD=[hidden] node tools/x.js --port 80",
            ),
            (
                "node x.js --token abc --port 80",
                "node x.js --token [hidden] --port 80",
            ),
            ("${MODE:-abc}", "${MODE:-[hidden]}"),
            ("tools/server.js", "tools/server.js"),
            ("@acme/server@1.2.0", "@acme/server@1.2.0"),
        ] {
            assert_eq!(text(given), shown, "{given}");
        }
        let shown = args(&[
            "--token",
            "abc",
            "--port",
            "8080",
            "-p",
            "hunter2",
            "-p",
            "8080",
            "-u",
            "priya:pa55",
            "-phunter2",
            "--password",
            "$PASS",
            "run",
        ]);
        assert_eq!(
            shown,
            [
                "--token",
                "[hidden]",
                "--port",
                "8080",
                "-p",
                "[hidden]",
                "-p",
                "8080",
                "-u",
                "priya:[hidden]",
                "-p[hidden]",
                "--password",
                "$PASS",
                "run"
            ]
        );
        assert_eq!(shown.iter().map(|s| hidden_in(s)).sum::<u32>(), 4);
    }

    #[test]
    fn text_that_prints_nothing_is_seen() {
        assert_eq!(
            text("a\u{202e}b\u{200b}c\nd"),
            "a\u{fffd}b\u{fffd}c\u{fffd}d"
        );
    }

    #[test]
    fn what_is_too_long_says_so() {
        let v = McpView {
            args: vec!["a".repeat(TEXT_MAX + 1)],
            ..Default::default()
        }
        .fit();
        assert!(v.cut && v.args[0].len() == TEXT_MAX);
        let v = McpView {
            env: vec!["A".into(); LIST_MAX + 1],
            ..Default::default()
        }
        .fit();
        assert!(v.cut && v.env.len() == LIST_MAX);
        assert!(!McpView::default().fit().cut);
    }

    #[test]
    fn a_launcher_that_downloads_is_named() {
        assert!(downloads("npx", &["-y", "@acme/server"]));
        assert!(downloads("/usr/local/bin/uvx", &["server"]));
        assert!(downloads("sh", &["-c", "npx thing"]));
        assert!(downloads("npm", &["exec", "thing"]));
        assert!(!downloads("npm", &["run", "mcp"]));
        assert!(!downloads("node", &["tools/npx.js"]));
    }
}
