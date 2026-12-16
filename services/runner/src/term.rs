//! The person's terminal, for the steps that need one even when this
//! process's input is a pipe.
//!
//! `curl ... | sh` leaves the install script's input on the download, so
//! the script starts `coderhelm setup </dev/tty` (as rustup and Homebrew
//! do). That is enough for our own questions, but not for a child that
//! watches its input with kqueue: on macOS kqueue refuses `/dev/tty` (the
//! alias for "my terminal") with EINVAL, and Claude Code, a Bun program,
//! then stops with `error: EINVAL: invalid argument, kqueue` before it can
//! sign in. Its own device (`/dev/ttys003`, `/dev/pts/2`) works. So a child
//! that needs the terminal gets the terminal's real device for its input,
//! output and errors.

use std::fs::{File, OpenOptions};
use std::path::PathBuf;
use std::process::Stdio;

/// The name `ttyname` gives a descriptor, when it is a terminal.
fn name_of(fd: i32) -> Option<String> {
    // SAFETY: isatty and ttyname take any descriptor number; ttyname's
    // buffer is copied out before any other call can reuse it.
    unsafe {
        if libc::isatty(fd) != 1 {
            return None;
        }
        let p = libc::ttyname(fd);
        if p.is_null() {
            return None;
        }
        Some(std::ffi::CStr::from_ptr(p).to_string_lossy().into_owned())
    }
}

/// A device path that is the terminal itself, not the `/dev/tty` alias.
fn real(name: &str) -> bool {
    name.starts_with("/dev/") && name != "/dev/tty"
}

/// The controlling terminal's own device, as `ps` names it (`ttys003`,
/// `pts/2`), for when none of the standard descriptors is on it.
fn controlling() -> Option<String> {
    let out = std::process::Command::new("ps")
        .args(["-o", "tty=", "-p", &std::process::id().to_string()])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    let t = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if t.is_empty() || t.starts_with('?') || t.contains("..") {
        return None;
    }
    let p = format!("/dev/{t}");
    real(&p).then_some(p)
}

/// The path of the person's terminal: the device a standard descriptor is
/// on, else the controlling terminal's device, else `/dev/tty` when it
/// opens (Linux's epoll takes the alias). None with no terminal at all
/// (CI, a service, `setsid`).
pub fn path() -> Option<PathBuf> {
    for fd in [0, 1, 2] {
        if let Some(n) = name_of(fd).filter(|n| real(n)) {
            return Some(PathBuf::from(n));
        }
    }
    if let Some(p) = controlling().filter(|p| open(p).is_some()) {
        return Some(PathBuf::from(p));
    }
    open("/dev/tty").map(|_| PathBuf::from("/dev/tty"))
}

fn open(p: &str) -> Option<File> {
    OpenOptions::new().read(true).write(true).open(p).ok()
}

/// The person's terminal, open for reading and writing.
pub fn open_terminal() -> Option<File> {
    path().and_then(|p| open(&p.to_string_lossy()))
}

/// Whether a person can answer here: input is a terminal, or there is one
/// to ask on.
pub fn available() -> bool {
    // SAFETY: isatty on a standard descriptor has no preconditions.
    let stdin = unsafe { libc::isatty(0) == 1 };
    stdin || path().is_some()
}

/// Input, output and errors for a child that needs the terminal, each on
/// the terminal's own device. None when there is no terminal.
pub fn stdio() -> Option<(Stdio, Stdio, Stdio)> {
    let f = open_terminal()?;
    let o = f.try_clone().ok()?;
    let e = f.try_clone().ok()?;
    Some((Stdio::from(f), Stdio::from(o), Stdio::from(e)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_alias_is_not_the_terminal() {
        assert!(!real("/dev/tty"));
        assert!(real("/dev/ttys003"));
        assert!(real("/dev/pts/2"));
        assert!(!real("not a tty"));
    }
}
