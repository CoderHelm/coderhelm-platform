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

impl McpPart {
    fn rank(self) -> u8 {
        match self {
            McpPart::Command => 0,
            McpPart::Arguments => 1,
            McpPart::Address => 2,
            McpPart::File => 3,
            McpPart::Env => 4,
            McpPart::Header => 5,
            McpPart::Other => 6,
        }
    }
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
    /// How many more changes there are than `changes` has.
    #[serde(default)]
    pub more: u32,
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

    /// It in lines for a terminal, with what isn't shown.
    pub fn lines(&self) -> Vec<String> {
        let mut out = Vec::new();
        if !self.command.is_empty() {
            out.push(marked(&self.command));
            out.extend(self.args.iter().map(|a| format!("  {}", marked(a))));
        }
        if !self.address.is_empty() {
            out.push(marked(&self.address));
        }
        let names = |all: &[String], ok: fn(&str) -> bool| -> String {
            let one = |n: &String| {
                let odd = if ok(n) { "" } else { " (not a valid name)" };
                format!("{}{odd}", marked(n))
            };
            all.iter().map(one).collect::<Vec<_>>().join(", ")
        };
        if !self.env.is_empty() {
            out.push(format!("Variables: {}", names(&self.env, variable_name)));
        }
        if !self.headers.is_empty() {
            out.push(format!("Headers: {}", names(&self.headers, header_name)));
        }
        if !self.files.is_empty() {
            out.push(format!("Files: {}", names(&self.files, |_| true)));
        }
        if self.hidden > 0 {
            out.push(format!("{HIDDEN} looks like a secret. It can be part of what it runs: read it in the repository's .mcp.json."));
        }
        if self.cut {
            out.push(
                "Some of it is too long to show: read it in the repository's .mcp.json.".into(),
            );
        }
        if self.downloads {
            out.push(
                "It downloads the program it runs, and that can change without a change here."
                    .into(),
            );
        }
        out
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
        // What it runs first: that is never what a long list leaves out.
        self.changes.sort_by_key(|c| c.part.rank());
        self.more += self.changes.len().saturating_sub(LIST_MAX) as u32;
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

/// `text` with its code beside each letter that isn't plain ASCII: one can
/// look like another.
pub fn marked(text: &str) -> String {
    text.chars()
        .map(|c| {
            if c.is_ascii() {
                c.to_string()
            } else {
                format!("{c}(U+{:04X})", c as u32)
            }
        })
        .collect()
}

/// Whether an environment variable can have this name.
fn variable_name(n: &str) -> bool {
    !n.starts_with(|c: char| c.is_ascii_digit())
        && !n.is_empty()
        && n.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Whether a header can have this name.
fn header_name(n: &str) -> bool {
    !n.is_empty()
        && n.chars()
            .all(|c| c.is_ascii_alphanumeric() || "!#$%&'*+.^_`|~-".contains(c))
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
/// Everything after `Authorization:`, to the end of its quotes.
static AUTHORIZATION: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)(authorization["']?\s*[:=]\s*["']?)([^"'`]+)"#)
        .expect("authorization pattern")
});
/// `-H 'Name: value'` and `-e NAME=value` in one text.
static HEADER_IN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"((?:^|\s)(?:-H|--header)[\s=]*["']?[A-Za-z0-9_\-]+\s*:\s*)([^"'`]+)"#)
        .expect("header pattern")
});
static ENV_IN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(&format!(
        r#"((?:^|\s)(?:-e|--env)[\s=]*["']?[A-Za-z_][A-Za-z0-9_]*=)({WORD})"#
    ))
    .expect("env pattern")
});
/// `NAME=value` with a name in capitals, as `env` and a shell take it.
static CAPITALS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(&format!(r#"((?:^|[\s"'`;&|(])[A-Z_][A-Z0-9_]*=)({WORD})"#))
        .expect("capitals pattern")
});
/// One word of a shell, with what is quoted in it. A quote that doesn't end
/// takes the rest.
const WORD: &str = r#"(?:\\?"[^"]*"|\\?'[^']*'|[^\s"'`])+|["'].*"#;
/// A long hex word or a UUID. The digest of an image is not a secret, and
/// says which one runs.
static HEX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(sha(?:256|512):)?([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}|[0-9a-f]{24,})")
        .expect("hex pattern")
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

/// The value of a header: a variable is shown, also after a scheme.
fn header_value(v: &str) -> String {
    match v.trim().split_once(char::is_whitespace) {
        Some((scheme, var))
            if VARIABLE.is_match(var.trim()) && scheme.chars().all(|c| c.is_ascii_alphabetic()) =>
        {
            v.to_string()
        }
        _ => value(v.trim()).to_string(),
    }
}

fn header_hidden(c: &regex::Captures) -> String {
    format!("{}{}", &c[1], header_value(&c[2]))
}

fn word_hidden(c: &regex::Captures) -> String {
    let bare = c[2].trim_matches(['\\', '"', '\'']);
    if bare.is_empty() {
        return c[0].to_string();
    }
    format!("{}{}", &c[1], value(bare))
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
    let t = AUTHORIZATION.replace_all(&t, header_hidden);
    let t = HEADER_IN.replace_all(&t, header_hidden);
    let t = ENV_IN.replace_all(&t, word_hidden);
    let t = CAPITALS.replace_all(&t, word_hidden);
    let t = HEX.replace_all(&t, |c: &regex::Captures| match c.get(1) {
        Some(_) => c[0].to_string(),
        None => HIDDEN.to_string(),
    });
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

/// Programs whose own `-e` and `-p` take code, or a package's name.
fn takes_code(command: &str) -> bool {
    matches!(
        command.rsplit('/').next().unwrap_or(command),
        "node"
            | "bun"
            | "deno"
            | "tsx"
            | "perl"
            | "ruby"
            | "php"
            | "npx"
            | "bunx"
            | "npm"
            | "pnpm"
            | "yarn"
    )
}

/// `NAME=value` with the value hidden; anything else as it is.
fn env_value(a: &str) -> String {
    match a.split_once('=') {
        Some((n, v)) if variable_name(n) => format!("{n}={}", value(&printable(v))),
        _ => text(a),
    }
}

/// `Name: value` with the value hidden. Without a name all of it is one.
fn header_arg(a: &str) -> String {
    let a = printable(a);
    match a.split_once(':') {
        Some((n, v)) if header_name(n.trim()) => format!("{n}: {}", header_value(v)),
        _ => value(&a).to_string(),
    }
}

/// `command`'s arguments as they may be shown: each by itself, and by the
/// flag before it.
pub fn args(command: &str, all: &[&str]) -> Vec<String> {
    // Up to the first word that isn't a flag's, the flags are its own.
    let mut own = takes_code(command);
    let mut before = "";
    all.iter()
        .map(|a| {
            let flag = std::mem::replace(&mut before, *a);
            let code = own
                && matches!(
                    flag,
                    "-p" | "-e" | "-pe" | "--print" | "--eval" | "--package"
                );
            own &= code || a.starts_with('-');
            if code {
                return text(a);
            }
            let is_value = flag.starts_with('-') && !flag.contains('=') && !a.starts_with("--");
            if is_value && matches!(flag, "-H" | "--header") {
                return header_arg(a);
            }
            if is_value && matches!(flag, "-e" | "--env") {
                return env_value(a);
            }
            // `-p 8080` is a port; `-p` with a word may be a password.
            let port = |v: &str| {
                v.chars()
                    .all(|c| c.is_ascii_digit() || matches!(c, ':' | '.'))
            };
            if is_value && ((flag == "-p" && !port(a)) || says_secret(flag)) {
                return value(&printable(a)).to_string();
            }
            // `-u name:password`
            if is_value && matches!(flag, "-u" | "--user") {
                if let Some((who, _)) = a.split_once(':') {
                    return format!("{}:{HIDDEN}", text(who));
                }
            }
            // The value in the same word: `--header=X: v`, `-HX: v`.
            for f in ["--header=", "-H"] {
                if let Some(rest) = a.strip_prefix(f).filter(|r| f != "-H" || r.contains(':')) {
                    return format!("{f}{}", header_arg(rest));
                }
            }
            for f in ["--env=", "-e"] {
                if let Some(rest) = a.strip_prefix(f).filter(|r| {
                    f != "-e"
                        || (!own
                            && r.contains('=')
                            && r.starts_with(|c: char| c.is_ascii_uppercase()))
                }) {
                    return format!("{f}{}", env_value(rest));
                }
            }
            // `-pPASSWORD`
            if let Some(rest) = a.strip_prefix("-p").filter(|_| !own) {
                if !rest.is_empty() && !rest.starts_with(['=', '-']) && !port(rest) {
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
            ("Authorization: Bearer abc", "Authorization: [hidden]"),
            (
                "curl -H 'Authorization: Digest a b, c' -H \"X-Team: blue\" x",
                "curl -H 'Authorization: [hidden]' -H \"X-Team: [hidden]\" x",
            ),
            (
                "Authorization: Bearer ${API_KEY}",
                "Authorization: Bearer ${API_KEY}",
            ),
            ("docker run -e MODE=blue x", "docker run -e MODE=[hidden] x"),
            (
                r#"docker run -e BRAVE="ab c" --env=mode='d' -e RED=${RED} x"#,
                "docker run -e BRAVE=[hidden] --env=mode=[hidden] -e RED=${RED} x",
            ),
            (r#"run -e BRAVE=\"abc\" x"#, "run -e BRAVE=[hidden] x"),
            ("BRAVE=abc", "BRAVE=[hidden]"),
            (
                "env BRAVE=a\"b c\"d RED='e' node x.js",
                "env BRAVE=[hidden] RED=[hidden] node x.js",
            ),
            ("env BRAVE=\"abc d", "env BRAVE=[hidden]"),
            ("BRAVE= node x.js", "BRAVE= node x.js"),
            ("0b54d19e-7c1f-4e0e-9a51-0c6f4f0e2d11", "[hidden]"),
            ("id=0123456789abcdef01234567", "id=[hidden]"),
            (
                "acme/x@sha256:0011223344556677001122334455667700112233",
                "acme/x@sha256:0011223344556677001122334455667700112233",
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
        let shown = args(
            "run",
            &[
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
            ],
        );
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
    fn a_flags_value_is_hidden_and_code_is_shown() {
        for (command, given, shown) in [
            ("node", vec!["-p", "1 + 1"], vec!["-p", "1 + 1"]),
            ("node", vec!["-pe", "a=1"], vec!["-pe", "a=1"]),
            ("node", vec!["-e", "a=1"], vec!["-e", "a=1"]),
            (
                "npx",
                vec!["-y", "-p", "@acme/x", "x"],
                vec!["-y", "-p", "@acme/x", "x"],
            ),
            ("npx", vec!["x", "-p", "pa55"], vec!["x", "-p", "[hidden]"]),
            ("sqlcli", vec!["-ppa55"], vec!["-p[hidden]"]),
            (
                "docker",
                vec![
                    "run",
                    "-e",
                    "MODE=blue",
                    "-e",
                    "TEAM",
                    "--env=A=b",
                    "-eC=d",
                    "-p",
                    "127.0.0.1:80:80",
                ],
                vec![
                    "run",
                    "-e",
                    "MODE=[hidden]",
                    "-e",
                    "TEAM",
                    "--env=A=[hidden]",
                    "-eC=[hidden]",
                    "-p",
                    "127.0.0.1:80:80",
                ],
            ),
            (
                "npx",
                vec![
                    "remote",
                    "--header",
                    "X-Team:blue",
                    "-H",
                    "blue",
                    "--header",
                    "X-Key: ${KEY}",
                    "--header=X: b",
                ],
                vec![
                    "remote",
                    "--header",
                    "X-Team: [hidden]",
                    "-H",
                    "[hidden]",
                    "--header",
                    "X-Key: ${KEY}",
                    "--header=X: [hidden]",
                ],
            ),
        ] {
            assert_eq!(args(command, &given), shown, "{command} {given:?}");
        }
    }

    #[test]
    fn a_long_list_of_changes_starts_with_what_it_runs_and_counts_the_rest() {
        let change = |part, name: String| McpChange {
            part,
            how: McpHow::Added,
            name,
            unseen: false,
        };
        let mut changes: Vec<McpChange> = (0..LIST_MAX)
            .map(|i| change(McpPart::Env, format!("A{i}")))
            .collect();
        for part in [
            McpPart::File,
            McpPart::Address,
            McpPart::Arguments,
            McpPart::Command,
        ] {
            changes.push(change(part, String::new()));
        }
        let s = McpShown {
            changes,
            ..Default::default()
        }
        .fit();
        let first: Vec<McpPart> = s.changes[..4].iter().map(|c| c.part).collect();
        assert_eq!(
            first,
            [
                McpPart::Command,
                McpPart::Arguments,
                McpPart::Address,
                McpPart::File
            ]
        );
        assert_eq!((s.changes.len(), s.more), (LIST_MAX, 4));
        assert_eq!(s.clone().fit(), s, "the same when it is cut again");
    }

    #[test]
    fn a_terminal_marks_what_is_easy_to_misread() {
        let v = McpView {
            command: "n\u{043e}de".into(),
            args: vec!["x y".into()],
            address: "https://mcp.example.com".into(),
            env: vec!["MODE".into(), "NOT A NAME".into()],
            hidden: 1,
            ..Default::default()
        };
        assert_eq!(
            v.lines(),
            [
                "n\u{043e}(U+043E)de",
                "  x y",
                "https://mcp.example.com",
                "Variables: MODE, NOT A NAME (not a valid name)",
                "[hidden] looks like a secret. It can be part of what it runs: read it in the repository's .mcp.json.",
            ]
        );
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
