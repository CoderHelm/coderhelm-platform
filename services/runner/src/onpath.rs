//! `coderhelm` on PATH, the way the install script puts it there
//! (scripts/runner/install.sh, modify_path and link_on_path), kept so by
//! the runner itself: when the agent starts, after a self-update, and when
//! `coderhelm setup`, `status` or `diagnose` runs. So an install made by an
//! older script, or one whose link was deleted, heals without a reinstall.
//!
//! - A link to `~/.coderhelm/bin/coderhelm` in the first ordinary bin
//!   folder on PATH that this user owns and can write: the shell that ran
//!   the command finds `coderhelm` with nothing sourced. Never a folder of
//!   root's, never another tool's, never with sudo.
//! - `~/.coderhelm/env` (and `env.fish`), read by one line in each shell's
//!   startup file, for new terminals.
//!
//! Only for the installer's runner (`~/.coderhelm/bin/coderhelm`); Homebrew
//! puts its own on PATH. `--no-modify-path` leaves a mark
//! (`state/no-modify-path`) that keeps all of this off.

use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use crate::{home, log};

/// The line the installer adds to shell startup files.
pub const PATH_LINE: &str =
    r#"if [ -f "$HOME/.coderhelm/env" ]; then . "$HOME/.coderhelm/env"; fi # coderhelm"#;

/// `~/.coderhelm/env`, as the installer writes it.
pub const ENV_SH: &str = r#"# Added by the CoderHelm installer: puts coderhelm on PATH.
case ":${PATH}:" in
  *:"$HOME/.coderhelm/bin":*) ;;
  *) export PATH="$HOME/.coderhelm/bin:$PATH" ;;
esac
# Tab completion in zsh (bash and fish find theirs by themselves).
if [ -n "${ZSH_VERSION-}" ]; then eval 'fpath=("$HOME/.coderhelm/completions" $fpath)'; fi
"#;

/// `~/.coderhelm/env.fish`, as the installer writes it.
pub const ENV_FISH: &str = r#"# Added by the CoderHelm installer: puts coderhelm on PATH.
if not contains -- "$HOME/.coderhelm/bin" $PATH
    set -gx PATH "$HOME/.coderhelm/bin" $PATH
end
"#;

const FISH_CONF: &str =
    "if test -f \"$HOME/.coderhelm/env.fish\"; source \"$HOME/.coderhelm/env.fish\"; end # coderhelm\n";

/// The one line to paste when no PATH folder takes a link.
pub const PASTE: &str = r#"export PATH="$HOME/.coderhelm/bin:$PATH""#;

/// The shared bin folders a link may go into, outside the home. The
/// installer has the same list (normal_bin_dir), and the same setting.
const SHARED: &str = "/opt/homebrew/bin:/usr/local/bin:/home/linuxbrew/.linuxbrew/bin";

/// Names other folders than [`SHARED`], `:` between them; empty: none. Every
/// test that runs the runner or the installer sets it, since the runner adds
/// the shared folders that exist to its own PATH (`unknown::widened_path`).
pub const LINK_DIRS: &str = "CODERHELM_LINK_DIRS";

/// The folders `dirs` names, or [`SHARED`] when nothing is set.
fn shared(dirs: Option<String>) -> Vec<PathBuf> {
    let dirs = dirs.unwrap_or_else(|| SHARED.into());
    let named = dirs.split(':').filter(|d| d.starts_with('/'));
    named.map(PathBuf::from).collect()
}

/// Where to look and what to change.
#[derive(Clone, Debug)]
pub struct Place {
    pub home: PathBuf,
    /// `~/.coderhelm`.
    pub root: PathBuf,
    /// The PATH of the terminal (or of the agent, which has the PATH
    /// `coderhelm setup` ran with).
    pub path: String,
    /// The shared folders a link may go into ([`LINK_DIRS`]).
    pub shared: Vec<PathBuf>,
    pub shell: String,
    pub zdotdir: Option<PathBuf>,
    pub xdg_config: Option<PathBuf>,
}

impl Place {
    /// This machine, with this process's PATH; None unless the runner is
    /// the installer's `~/.coderhelm/bin/coderhelm`.
    pub fn here() -> Option<Place> {
        let h = home::user_home();
        let root = home::root();
        if root != h.join(".coderhelm") || !root.join("bin/coderhelm").is_file() {
            return None;
        }
        let var = |n: &str| std::env::var_os(n).filter(|v| !v.is_empty());
        Some(Place {
            home: h,
            root,
            path: std::env::var("PATH").unwrap_or_default(),
            shared: shared(std::env::var(LINK_DIRS).ok()),
            shell: std::env::var("SHELL").unwrap_or_default(),
            zdotdir: var("ZDOTDIR").map(PathBuf::from),
            xdg_config: var("XDG_CONFIG_HOME").map(PathBuf::from),
        })
    }

    /// The runner the link points to.
    pub fn bin(&self) -> PathBuf {
        self.root.join("bin/coderhelm")
    }

    fn own_bin_dir(&self) -> PathBuf {
        self.root.join("bin")
    }

    fn dirs(&self) -> Vec<PathBuf> {
        self.path
            .split(':')
            .filter(|d| d.starts_with('/'))
            .map(PathBuf::from)
            .collect()
    }

    /// The ordinary bin folders that hold a person's own commands (the
    /// installer's normal_bin_dir).
    pub fn normal_bin_dirs(&self) -> Vec<PathBuf> {
        let own = [self.home.join(".local/bin"), self.home.join("bin")];
        self.shared.iter().cloned().chain(own).collect()
    }

    fn tilde(&self, p: &Path) -> String {
        match p.strip_prefix(&self.home) {
            Ok(rest) => format!("~/{}", rest.display()),
            Err(_) => p.display().to_string(),
        }
    }

    /// Is a shell of this name on this machine?
    fn has_shell(&self, name: &str) -> bool {
        self.shell.ends_with(&format!("/{name}"))
            || ["/bin", "/usr/bin", "/usr/local/bin", "/opt/homebrew/bin"]
                .iter()
                .chain(self.path.split(':').collect::<Vec<_>>().iter())
                .any(|d| !d.is_empty() && Path::new(d).join(name).is_file())
    }
}

/// What `ensure` found and did.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Report {
    /// The folder holding the link to the runner, when there is one.
    pub link: Option<PathBuf>,
    /// The link was made now.
    pub linked_now: bool,
    /// Startup files (and env files) changed now, as `~/...`.
    pub files: Vec<String>,
    /// Another `coderhelm` comes first on PATH.
    pub other_first: Option<PathBuf>,
    /// A shell with this PATH runs the runner by name.
    pub reachable: bool,
    /// The person asked the installer to leave PATH alone.
    pub left_alone: bool,
    /// Other copies of the runner on PATH, different from the install's
    /// (see [`copies`]).
    pub copies: Vec<PathBuf>,
}

impl Report {
    /// Something changed.
    pub fn changed(&self) -> bool {
        self.linked_now || !self.files.is_empty()
    }

    /// What a person reads: what changed, and what is still wrong.
    pub fn lines(&self, place: &Place) -> Vec<String> {
        let mut out = Vec::new();
        if let (true, Some(d)) = (self.linked_now, &self.link) {
            out.push(format!(
                "Linked coderhelm into {}, so it runs in this terminal now.",
                d.display()
            ));
        }
        if !self.files.is_empty() {
            out.push(format!(
                "Added coderhelm to PATH for new terminals, in {}.",
                self.files.join(" ")
            ));
        }
        for c in &self.copies {
            out.push(format!(
                "Two different coderhelm copies on this Mac: {} is a copy of its own, not a link to {}, which the background service runs. Fix: coderhelm update",
                c.display(),
                place.tilde(&place.bin())
            ));
        }
        if let Some(o) = self
            .other_first
            .as_ref()
            .filter(|o| !self.copies.contains(o))
        {
            out.push(format!(
                "This terminal finds another coderhelm first, at {}.",
                o.display()
            ));
        }
        if !self.reachable {
            if self.left_alone {
                out.push(format!(
                    "coderhelm isn't on this terminal's PATH (installed with --no-modify-path): add {} to it.",
                    place.tilde(&place.own_bin_dir())
                ));
            } else {
                out.push(format!(
                    "New terminals find coderhelm. This one has no PATH folder to link it into; here, paste: {PASTE}"
                ));
            }
        }
        out
    }

    /// One line for `coderhelm diagnose`'s report.
    pub fn summary(&self) -> String {
        let mut s = if !self.reachable {
            "no".to_string()
        } else if let Some(d) = &self.link {
            format!("yes (link in {})", d.display())
        } else {
            "yes (~/.coderhelm/bin on PATH)".to_string()
        };
        if self.changed() {
            s.push_str(", fixed now");
        }
        if self.left_alone {
            s.push_str(", --no-modify-path");
        }
        if self.other_first.is_some() {
            s.push_str(", another coderhelm comes first");
        }
        if !self.copies.is_empty() {
            s.push_str(", two different coderhelm copies");
        }
        s
    }
}

/// Whether `p` is in one of the machine's folders for temporary files.
fn temporary(p: &Path) -> bool {
    let real = std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    let inside = |p: &Path| {
        let known = [
            "/tmp",
            "/private/tmp",
            "/var/folders",
            "/private/var/folders",
        ];
        known.iter().any(|t| p.starts_with(t)) || p.starts_with(std::env::temp_dir())
    };
    inside(&real) || inside(p)
}

/// Stops a development build whose home is temporary, as a test's is, before
/// it changes `at` outside of the temporary folders: the machine's own
/// `coderhelm` is there.
fn keep_to_the_test(place: &Place, at: &Path) {
    let folder = at.parent().unwrap_or(at);
    if cfg!(debug_assertions) && temporary(&place.home) && !temporary(folder) {
        panic!(
            "a test would change {}, outside its folder: set {LINK_DIRS} and PATH",
            at.display()
        );
    }
}

fn owned_and_writable(d: &Path) -> bool {
    let Ok(m) = std::fs::metadata(d) else {
        return false;
    };
    // SAFETY: geteuid has no preconditions.
    let me = unsafe { libc::geteuid() };
    if !m.is_dir() || m.uid() != me {
        return false;
    }
    let Ok(c) = CString::new(d.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: c is a valid NUL-terminated path for the call's duration.
    unsafe { libc::access(c.as_ptr(), libc::W_OK) == 0 }
}

/// Is `l` a link to the runner?
fn ours(l: &Path, bin: &Path) -> bool {
    std::fs::read_link(l).is_ok_and(|t| t == bin)
}

/// Links the runner into the first ordinary bin folder on PATH (see the
/// module notes). Returns the folder and whether the link is new.
fn link(place: &Place) -> Option<(PathBuf, bool)> {
    let bin = place.bin();
    let dirs = place.dirs();
    if let Some(d) = dirs.iter().find(|d| ours(&d.join("coderhelm"), &bin)) {
        return Some((d.clone(), false));
    }
    let normal = place.normal_bin_dirs();
    for d in dirs.iter().filter(|d| normal.contains(d)) {
        // ~/.local/bin and ~/bin are made when PATH names them.
        if !d.is_dir() && (!d.starts_with(&place.home) || std::fs::create_dir_all(d).is_err()) {
            continue;
        }
        if !owned_and_writable(d) {
            continue;
        }
        let l = d.join("coderhelm");
        if let Ok(m) = std::fs::symlink_metadata(&l) {
            let replace = m.file_type().is_symlink()
                && (std::fs::read_link(&l).is_ok_and(|t| t.starts_with(&place.root))
                    || !l.exists());
            if !replace {
                continue;
            }
            keep_to_the_test(place, &l);
            if std::fs::remove_file(&l).is_err() {
                continue;
            }
        }
        keep_to_the_test(place, &l);
        if std::os::unix::fs::symlink(&bin, &l).is_ok() {
            return Some((d.clone(), true));
        }
    }
    None
}

/// Adds the startup line where the installer adds it; the files changed.
fn startup_files(place: &Place) -> Vec<String> {
    let mut changed = Vec::new();
    let h = &place.home;
    let mut files = vec![h.join(".profile")];
    if h.join(".bash_profile").is_file() {
        files.push(h.join(".bash_profile"));
    }
    if h.join(".bashrc").is_file() || place.has_shell("bash") {
        files.push(h.join(".bashrc"));
    }
    if place.has_shell("zsh") {
        files.push(
            place
                .zdotdir
                .clone()
                .unwrap_or_else(|| h.clone())
                .join(".zshenv"),
        );
    }
    for f in files {
        let text = match std::fs::read_to_string(&f) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(_) => continue,
        };
        if text.lines().any(|l| l == PATH_LINE) {
            continue;
        }
        use std::io::Write;
        let ok = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&f)
            .and_then(|mut w| w.write_all(format!("\n{PATH_LINE}\n").as_bytes()));
        if ok.is_ok() {
            changed.push(place.tilde(&f));
        }
    }
    let config = place
        .xdg_config
        .clone()
        .unwrap_or_else(|| h.join(".config"));
    if place.has_shell("fish") || config.join("fish").is_dir() {
        let conf = config.join("fish/conf.d/coderhelm.fish");
        if !conf.is_file()
            && conf
                .parent()
                .is_some_and(|d| std::fs::create_dir_all(d).is_ok())
            && std::fs::write(&conf, FISH_CONF).is_ok()
        {
            changed.push(place.tilde(&conf));
        }
    }
    changed
}

/// Writes `~/.coderhelm/env` and `env.fish` when they are missing or
/// differ; the files changed.
fn env_files(place: &Place) -> Vec<String> {
    let mut changed = Vec::new();
    for (name, text) in [("env", ENV_SH), ("env.fish", ENV_FISH)] {
        let f = place.root.join(name);
        if std::fs::read_to_string(&f).is_ok_and(|t| t == text) {
            continue;
        }
        if std::fs::write(&f, text).is_ok() {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o644));
            changed.push(place.tilde(&f));
        }
    }
    changed
}

/// The first `coderhelm` a shell with this PATH runs.
fn first_on_path(place: &Place) -> Option<PathBuf> {
    place
        .dirs()
        .into_iter()
        .map(|d| d.join("coderhelm"))
        .find(|f| f.is_file())
}

/// Makes sure `coderhelm` runs by name, in this PATH's shell and in new
/// terminals. Safe to run any number of times: it changes only what is
/// missing.
pub fn ensure(place: &Place) -> Report {
    let mut r = Report::default();
    let bin = place.bin();
    if place.root.join("state/no-modify-path").exists() {
        r.left_alone = true;
    } else {
        r.files = startup_files(place);
        r.files.extend(env_files(place));
        if let Some((d, new)) = link(place) {
            r.link = Some(d);
            r.linked_now = new;
        }
    }
    r.copies = copies(place)
        .into_iter()
        .filter(|c| differs(c, &bin))
        .collect();
    let first = first_on_path(place);
    let own_dir_on_path = place.dirs().contains(&place.own_bin_dir());
    r.reachable = r.link.is_some() || own_dir_on_path;
    if let Some(f) = first {
        let canon = |p: &Path| std::fs::canonicalize(p).ok();
        if canon(&f) != canon(&bin) {
            r.other_first = Some(f);
        }
    }
    r
}

/// `ensure` for this machine, logging what changed (`path_fixed`); None
/// when the runner isn't the installer's.
pub fn heal(when: &str) -> Option<(Place, Report)> {
    let place = Place::here()?;
    let r = ensure(&place);
    if r.changed() {
        let link = r
            .link
            .as_ref()
            .filter(|_| r.linked_now)
            .map(|d| d.display().to_string())
            .unwrap_or_default();
        log::event(
            "path_fixed",
            &[
                ("when", when),
                ("link", &link),
                ("files", &r.files.join(" ")),
            ],
        );
    }
    Some((place, r))
}

/// Bytes every runner binary holds (its service's label), and no other
/// program named `coderhelm` would.
const RUNNER_MARK: &[u8] = crate::unit::LABEL.as_bytes();

/// Whether the file at `p` is a CoderHelm runner.
fn is_runner(p: &Path) -> bool {
    std::fs::read(p).is_ok_and(|b| b.windows(RUNNER_MARK.len()).any(|w| w == RUNNER_MARK))
}

fn differs(a: &Path, b: &Path) -> bool {
    match (std::fs::read(a), std::fs::read(b)) {
        (Ok(x), Ok(y)) => x != y,
        _ => true,
    }
}

/// Every `coderhelm` on PATH that is a CoderHelm runner but neither the
/// install's binary nor a link to it: a second copy. An update made through
/// one once replaced that copy and left the service's runner behind; it
/// also misses every update after.
pub fn copies(place: &Place) -> Vec<PathBuf> {
    let canon = |p: &Path| std::fs::canonicalize(p).ok();
    let ours = canon(&place.bin());
    let mut out: Vec<PathBuf> = Vec::new();
    for f in place.dirs().into_iter().map(|d| d.join("coderhelm")) {
        if !f.is_file() || canon(&f) == ours || out.contains(&f) {
            continue;
        }
        if is_runner(&f) {
            out.push(f);
        }
    }
    out
}

/// What [`relink_copies`] did with one copy.
#[derive(Clone, Debug, PartialEq)]
pub enum Relinked {
    /// Replaced by a link to the install's runner.
    Linked(PathBuf),
    /// Left, with why (not this user's to change, or a link to another
    /// install such as Homebrew's).
    Left(PathBuf, String),
}

impl Relinked {
    pub fn line(&self, place: &Place) -> String {
        let bin = place.tilde(&place.bin());
        match self {
            Relinked::Linked(p) => format!(
                "Replaced the separate coderhelm copy at {} with a link to {bin}, so every coderhelm here is the one the service runs.",
                p.display()
            ),
            Relinked::Left(p, why) => format!(
                "Two different coderhelm copies on this Mac: {} ({why}) isn't the one the service runs. Remove it, or run: ln -sf {} {}",
                p.display(),
                place.bin().display(),
                p.display()
            ),
        }
    }
}

/// Replaces each second copy on PATH ([`copies`]) that is a file of its own
/// with a link to the install's runner (`coderhelm update`), so whichever
/// `coderhelm` a terminal finds is the one the service runs. A link to
/// another install (Homebrew's) or a file this user can't change is left
/// and said. Nothing when the person asked to leave PATH alone.
pub fn relink_copies(place: &Place) -> Vec<Relinked> {
    if place.root.join("state/no-modify-path").exists() {
        return copies(place)
            .into_iter()
            .filter(|c| differs(c, &place.bin()))
            .map(|c| Relinked::Left(c, "installed with --no-modify-path".into()))
            .collect();
    }
    let bin = place.bin();
    let mut out = Vec::new();
    for c in copies(place) {
        let meta = std::fs::symlink_metadata(&c);
        if meta.as_ref().is_ok_and(|m| m.file_type().is_symlink()) {
            if differs(&c, &bin) {
                let to = std::fs::read_link(&c)
                    .map(|t| t.display().to_string())
                    .unwrap_or_default();
                out.push(Relinked::Left(c, format!("a link to {to}")));
            }
            continue;
        }
        // SAFETY: geteuid has no preconditions.
        let me = unsafe { libc::geteuid() };
        let mine = meta.is_ok_and(|m| m.uid() == me) && c.parent().is_some_and(owned_and_writable);
        if mine {
            keep_to_the_test(place, &c);
        }
        // A link made beside it, then moved over it: the copy is never
        // gone without the link in its place.
        let tmp = c.with_file_name(".coderhelm.link");
        if mine {
            let _ = std::fs::remove_file(&tmp);
        }
        let done = mine
            && std::os::unix::fs::symlink(&bin, &tmp).is_ok()
            && std::fs::rename(&tmp, &c).is_ok();
        let _ = std::fs::remove_file(&tmp);
        if done {
            log::event("copy_relinked", &[("at", &c.to_string_lossy())]);
            out.push(Relinked::Linked(c));
        } else if differs(&c, &bin) {
            out.push(Relinked::Left(c, "not this user's to change".into()));
        }
    }
    out
}

/// [`relink_copies`] for this machine; None when the runner isn't the
/// installer's.
pub fn relink_here() -> Option<(Place, Vec<Relinked>)> {
    let place = Place::here()?;
    let r = relink_copies(&place);
    Some((place, r))
}

/// Takes out every link to the runner in the ordinary bin folders and on
/// PATH (`coderhelm uninstall`); anyone else's `coderhelm` stays. The
/// links removed.
pub fn remove_links(place: &Place) -> Vec<PathBuf> {
    let bin = place.bin();
    let mut dirs = place.normal_bin_dirs();
    for d in place.dirs() {
        if !dirs.contains(&d) {
            dirs.push(d);
        }
    }
    let mut gone = Vec::new();
    for d in dirs {
        let l = d.join("coderhelm");
        if ours(&l, &bin) && std::fs::remove_file(&l).is_ok() {
            gone.push(l);
        }
    }
    gone
}

#[cfg(test)]
mod tests {
    use super::*;

    struct T {
        dir: PathBuf,
        place: Place,
    }

    impl Drop for T {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    /// A home with an installed runner and the PATH `path` (`~` is the
    /// home); bash and zsh are the shell's.
    fn at(name: &str, path: &str) -> T {
        let dir = std::env::temp_dir().join(format!(
            "coderhelm-onpath-{name}-{}-{}",
            std::process::id(),
            rand::random::<u32>()
        ));
        let home = dir.join("home");
        let root = home.join(".coderhelm");
        std::fs::create_dir_all(root.join("bin")).unwrap();
        std::fs::write(root.join("bin/coderhelm"), "#!/bin/sh\necho coderhelm\n").unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            root.join("bin/coderhelm"),
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        let path = path.replace('~', &home.display().to_string());
        T {
            place: Place {
                home,
                root,
                path,
                shared: Vec::new(),
                shell: "/bin/zsh".into(),
                zdotdir: None,
                xdg_config: None,
            },
            dir,
        }
    }

    fn link_of(p: &Path) -> Option<PathBuf> {
        std::fs::read_link(p).ok()
    }

    #[test]
    fn an_install_with_no_link_gets_one_in_the_first_ordinary_folder_and_stays_so() {
        let t = at("first", "/usr/bin:~/.local/bin:~/bin:/bin");
        let p = &t.place;
        let r = ensure(p);
        assert_eq!(r.link, Some(p.home.join(".local/bin")));
        assert!(
            r.linked_now && r.reachable && r.other_first.is_none(),
            "{r:?}"
        );
        assert_eq!(link_of(&p.home.join(".local/bin/coderhelm")), Some(p.bin()));
        assert!(!p.home.join("bin/coderhelm").exists());
        assert!(r.files.contains(&"~/.profile".to_string()), "{r:?}");
        assert!(r.files.contains(&"~/.zshenv".to_string()), "{r:?}");
        assert!(r.files.contains(&"~/.coderhelm/env".to_string()), "{r:?}");
        assert_eq!(std::fs::read_to_string(p.root.join("env")).unwrap(), ENV_SH);
        assert!(r.lines(p)[0].starts_with("Linked coderhelm into "));
        // Again: nothing changes, nothing is said.
        let again = ensure(p);
        assert!(!again.changed(), "{again:?}");
        assert!(again.lines(p).is_empty(), "{:?}", again.lines(p));
        assert_eq!(
            std::fs::read_to_string(p.home.join(".zshenv"))
                .unwrap()
                .matches(PATH_LINE)
                .count(),
            1
        );
    }

    #[test]
    fn the_shared_folders_can_be_named_and_are_the_installers() {
        let named = |d: Option<&str>| shared(d.map(str::to_string));
        assert_eq!(named(Some("")), Vec::<PathBuf>::new());
        assert_eq!(named(Some("/a:b:/c")), ["/a", "/c"].map(PathBuf::from));
        let usual = named(None);
        assert!(usual.contains(&PathBuf::from("/opt/homebrew/bin")));
        let sh = include_str!("../../../scripts/runner/install.sh");
        assert!(
            sh.contains(&format!("${{{LINK_DIRS}-{SHARED}}}")),
            "{SHARED}"
        );

        let t = at("named", "~/shared:~/.local/bin");
        let mut p = t.place.clone();
        p.shared = vec![p.home.join("shared")];
        std::fs::create_dir_all(&p.shared[0]).unwrap();
        assert_eq!(ensure(&p).link, Some(p.shared[0].clone()));
    }

    /// The guard itself: a link outside the temporary folders is refused
    /// before anything is written there.
    #[test]
    fn a_test_never_links_outside_its_folder() {
        let t = at("outside", "~/.local/bin");
        let real = std::env::var_os("HOME").map(PathBuf::from).unwrap();
        let there = Path::new("/opt/homebrew/bin/coderhelm");
        for l in [there, &real.join("bin/coderhelm")] {
            let place = t.place.clone();
            let why = std::panic::catch_unwind(|| keep_to_the_test(&place, l));
            assert_eq!(why.is_err(), !temporary(l.parent().unwrap()), "{l:?}");
        }
        keep_to_the_test(&t.place, &t.place.home.join(".local/bin/coderhelm"));
        // The person's own home is no test's.
        let mut own = t.place.clone();
        own.home = "/Users/priya".into();
        keep_to_the_test(&own, there);
    }

    #[test]
    fn a_link_already_on_path_is_kept_and_no_second_one_made() {
        let t = at("kept", "~/.local/bin:~/bin");
        let p = &t.place;
        std::fs::create_dir_all(p.home.join("bin")).unwrap();
        std::os::unix::fs::symlink(p.bin(), p.home.join("bin/coderhelm")).unwrap();
        let r = ensure(p);
        assert_eq!(r.link, Some(p.home.join("bin")));
        assert!(!r.linked_now);
        assert!(!p.home.join(".local/bin/coderhelm").exists());
    }

    #[test]
    fn someone_elses_coderhelm_is_left_and_the_next_folder_linked() {
        let t = at("other", "~/.local/bin:~/bin");
        let p = &t.place;
        std::fs::create_dir_all(p.home.join(".local/bin")).unwrap();
        std::fs::create_dir_all(p.home.join("bin")).unwrap();
        std::fs::write(p.home.join(".local/bin/coderhelm"), "theirs").unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            p.home.join(".local/bin/coderhelm"),
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        let r = ensure(p);
        assert_eq!(r.link, Some(p.home.join("bin")));
        assert_eq!(
            std::fs::read_to_string(p.home.join(".local/bin/coderhelm")).unwrap(),
            "theirs"
        );
        assert_eq!(r.other_first, Some(p.home.join(".local/bin/coderhelm")));
        assert!(r
            .lines(p)
            .iter()
            .any(|l| l.contains("finds another coderhelm first")));
    }

    #[test]
    fn an_old_or_dangling_link_is_replaced() {
        let t = at("dangling", "~/.local/bin");
        let p = &t.place;
        std::fs::create_dir_all(p.home.join(".local/bin")).unwrap();
        std::os::unix::fs::symlink(p.root.join("bin/gone"), p.home.join(".local/bin/coderhelm"))
            .unwrap();
        let r = ensure(p);
        assert!(r.linked_now);
        assert_eq!(link_of(&p.home.join(".local/bin/coderhelm")), Some(p.bin()));
    }

    #[test]
    fn no_ordinary_writable_folder_means_no_link_and_one_line_to_paste() {
        let t = at("none", "/usr/bin:/bin:~/tools");
        let p = &t.place;
        std::fs::create_dir_all(p.home.join("tools")).unwrap();
        let r = ensure(p);
        assert!(r.link.is_none() && !r.reachable, "{r:?}");
        assert!(!p.home.join("tools/coderhelm").exists());
        let lines = r.lines(p);
        assert_eq!(lines.iter().filter(|l| l.contains(PASTE)).count(), 1);
        assert_eq!(r.summary(), "no, fixed now");
    }

    #[test]
    fn the_own_folder_on_path_is_reachable_without_a_link() {
        let t = at("own", "~/.coderhelm/bin:/usr/bin");
        let r = ensure(&t.place);
        assert!(r.reachable && r.link.is_none(), "{r:?}");
    }

    #[test]
    fn no_modify_path_changes_nothing() {
        let t = at("nomod", "~/.local/bin");
        let p = &t.place;
        std::fs::create_dir_all(p.root.join("state")).unwrap();
        std::fs::write(p.root.join("state/no-modify-path"), "").unwrap();
        let r = ensure(p);
        assert!(r.left_alone && !r.changed() && !r.reachable, "{r:?}");
        assert!(!p.home.join(".local/bin").exists());
        assert!(!p.home.join(".profile").exists());
    }

    /// A runner binary of its own at `p` (it holds the runner's mark).
    fn runner_copy(p: &Path, version: &str) {
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(
            p,
            format!(
                "#!/bin/sh\n# {}\necho coderhelm {version}\n",
                crate::unit::LABEL
            ),
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn a_second_runner_copy_on_path_is_said_and_relinked() {
        let t = at("copies", "~/.local/bin:~/.coderhelm/bin:/usr/bin");
        let p = &t.place;
        runner_copy(&p.bin(), "0.1.10");
        let stray = p.home.join(".local/bin/coderhelm");
        runner_copy(&stray, "0.1.9");
        let r = ensure(p);
        assert_eq!(r.copies, vec![stray.clone()], "{r:?}");
        let lines = r.lines(p);
        assert!(
            lines.iter().any(
                |l| l.starts_with("Two different coderhelm copies on this Mac: ")
                    && l.contains("~/.coderhelm/bin/coderhelm")
                    && l.ends_with("Fix: coderhelm update")
            ),
            "{lines:?}"
        );
        // Said once, not also as "another coderhelm first".
        assert_eq!(
            lines
                .iter()
                .filter(|l| l.contains("coderhelm first"))
                .count(),
            0
        );
        assert!(r.summary().contains("two different coderhelm copies"));

        let done = relink_copies(p);
        assert_eq!(done, vec![Relinked::Linked(stray.clone())]);
        assert_eq!(link_of(&stray), Some(p.bin()));
        assert!(done[0]
            .line(p)
            .starts_with("Replaced the separate coderhelm copy at "));
        assert!(!p.home.join(".local/bin/.coderhelm.link").exists());
        let again = ensure(p);
        assert!(
            again.copies.is_empty() && again.other_first.is_none(),
            "{again:?}"
        );
        assert!(relink_copies(p).is_empty());
    }

    #[test]
    fn someone_elses_program_named_coderhelm_is_no_copy() {
        let t = at("notours", "~/.local/bin");
        let p = &t.place;
        std::fs::create_dir_all(p.home.join(".local/bin")).unwrap();
        std::fs::write(
            p.home.join(".local/bin/coderhelm"),
            "#!/bin/sh\necho theirs\n",
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            p.home.join(".local/bin/coderhelm"),
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        assert!(copies(p).is_empty());
        assert!(relink_copies(p).is_empty());
        assert_eq!(
            std::fs::read_to_string(p.home.join(".local/bin/coderhelm")).unwrap(),
            "#!/bin/sh\necho theirs\n"
        );
    }

    #[test]
    fn a_copy_that_cant_be_changed_or_links_elsewhere_is_said_plainly() {
        let t = at("left", "~/ro:~/other");
        let p = &t.place;
        runner_copy(&p.bin(), "0.1.10");
        let ro = p.home.join("ro/coderhelm");
        runner_copy(&ro, "0.1.9");
        let elsewhere = t.dir.join("cellar/coderhelm");
        runner_copy(&elsewhere, "0.1.8");
        std::fs::create_dir_all(p.home.join("other")).unwrap();
        std::os::unix::fs::symlink(&elsewhere, p.home.join("other/coderhelm")).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(p.home.join("ro"), std::fs::Permissions::from_mode(0o500))
            .unwrap();
        let done = relink_copies(p);
        std::fs::set_permissions(p.home.join("ro"), std::fs::Permissions::from_mode(0o700))
            .unwrap();
        assert_eq!(done.len(), 2, "{done:?}");
        assert!(
            matches!(&done[0], Relinked::Left(c, why) if *c == ro && why.contains("not this user's"))
        );
        assert!(matches!(&done[1], Relinked::Left(_, why) if why.starts_with("a link to ")));
        assert!(
            done[0].line(p).contains("Remove it, or run: ln -sf "),
            "{}",
            done[0].line(p)
        );
        // Both are still there, untouched.
        assert!(std::fs::read_to_string(&ro).unwrap().contains("0.1.9"));
        assert_eq!(link_of(&p.home.join("other/coderhelm")), Some(elsewhere));
    }

    #[test]
    fn uninstall_removes_only_links_to_the_runner() {
        let t = at("remove", "~/.local/bin:~/bin");
        let p = &t.place;
        ensure(p);
        std::fs::create_dir_all(p.home.join("bin")).unwrap();
        std::os::unix::fs::symlink("/usr/bin/true", p.home.join("bin/coderhelm")).unwrap();
        let gone = remove_links(p);
        assert_eq!(gone, vec![p.home.join(".local/bin/coderhelm")]);
        assert!(std::fs::symlink_metadata(p.home.join(".local/bin/coderhelm")).is_err());
        assert_eq!(
            link_of(&p.home.join("bin/coderhelm")),
            Some(PathBuf::from("/usr/bin/true"))
        );
    }
}
