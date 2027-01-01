//! One refresh of the machine's sign-in at a time, across every CoderHelm
//! program on the machine and every thread in it. A refresh token works
//! once, so reading it, using it and saving the next one belong together.
//!
//! An `flock` on a file in the state folder: the system lets go of it when
//! its holder ends, however it ends, so a program that was killed never
//! leaves it taken. It isn't about secrets: the file is empty.

use std::fs::{File, OpenOptions};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crate::home;

/// How long the keychain has to answer before a refresh sends anything. A
/// locked one asks the person, and the turn isn't theirs to keep.
pub const KEYCHAIN: Duration = Duration::from_secs(20);

/// Longer than one refresh can take ([`KEYCHAIN`], and the runner's calls
/// end after 45 seconds), so a slow one ahead is waited for.
pub const WAIT: Duration = Duration::from_secs(70);

/// Said when the wait ran out. Never a refresh without the turn.
pub const BUSY: &str =
    "Another CoderHelm command on this machine is still signing in. Try again in a minute.";

/// This program's turn; over when dropped.
pub struct Turn(#[allow(dead_code)] File);

pub fn path() -> PathBuf {
    home::state_dir().join("signin.lock")
}

/// Waits at most `wait` for the turn: `None` when it didn't come.
pub fn take(wait: Duration) -> std::io::Result<Option<Turn>> {
    home::ensure()?;
    take_at(&path(), wait)
}

pub(crate) fn take_at(p: &Path, wait: Duration) -> std::io::Result<Option<Turn>> {
    let until = Instant::now() + wait;
    loop {
        if let Some(dir) = p.parent() {
            std::fs::create_dir_all(dir)?;
        }
        // Closed in every program started from here (Rust opens with
        // O_CLOEXEC), so none of them keeps the turn.
        let f = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(p)?;
        // SAFETY: flock on a descriptor `f` owns.
        if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
            // The file may have been deleted (an uninstall) and made again
            // since it was opened: a lock on the old one is no turn.
            let (mine, there) = (f.metadata()?, std::fs::metadata(p));
            if there.is_ok_and(|t| (t.dev(), t.ino()) == (mine.dev(), mine.ino())) {
                return Ok(Some(Turn(f)));
            }
        } else {
            let e = std::io::Error::last_os_error();
            if !matches!(
                e.kind(),
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
            ) {
                return Err(e);
            }
        }
        if Instant::now() >= until {
            return Ok(None);
        }
        std::thread::sleep(Duration::from_millis(40));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_at_a_time_in_threads_and_over_when_dropped() {
        let h = home::testenv::home("turn");
        let p = h.dir.join("state/signin.lock");
        let first = take_at(&p, Duration::ZERO).unwrap().expect("the turn");
        assert!(take_at(&p, Duration::from_millis(90)).unwrap().is_none());
        drop(first);
        assert!(take_at(&p, Duration::ZERO).unwrap().is_some());
        // Never two at once, over many turns.
        let inside = std::sync::atomic::AtomicU32::new(0);
        std::thread::scope(|s| {
            for _ in 0..6 {
                s.spawn(|| {
                    for _ in 0..15 {
                        let _t = take_at(&p, Duration::from_secs(60)).unwrap().unwrap();
                        use std::sync::atomic::Ordering::SeqCst;
                        assert_eq!(inside.fetch_add(1, SeqCst), 0);
                        std::thread::sleep(Duration::from_millis(1));
                        inside.fetch_sub(1, SeqCst);
                    }
                });
            }
        });
    }

    #[test]
    fn a_turn_on_a_deleted_file_is_no_turn() {
        let h = home::testenv::home("turndl");
        let p = h.dir.join("state/signin.lock");
        let old = take_at(&p, Duration::ZERO).unwrap().unwrap();
        std::fs::remove_file(&p).unwrap();
        let new = take_at(&p, Duration::ZERO).unwrap();
        assert!(new.is_some(), "a new file has its own turn");
        assert!(take_at(&p, Duration::ZERO).unwrap().is_none());
        drop(old);
        assert!(take_at(&p, Duration::ZERO).unwrap().is_none());
    }
}
