//! One shell on a pseudo terminal, and the end of what it printed.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::watch;

/// How much output is kept for a person who connects again.
pub const KEEP: usize = 2 * 1024 * 1024;
/// How many typed pieces are remembered, so one sent twice is typed once.
const IDS: usize = 256;

struct State {
    /// The terminal's own side, while a shell runs.
    pty: Option<Arc<File>>,
    kept: VecDeque<u8>,
    /// Bytes printed before the first one kept.
    gone: u64,
    ids: VecDeque<String>,
    size: (u16, u16),
}

pub struct Shell {
    dir: PathBuf,
    state: Arc<Mutex<State>>,
    /// Bytes printed so far.
    printed: watch::Sender<u64>,
}

fn lock(s: &Mutex<State>) -> MutexGuard<'_, State> {
    s.lock().unwrap_or_else(|e| e.into_inner())
}

fn keep(state: &Mutex<State>, printed: &watch::Sender<u64>, bytes: &[u8]) {
    let total = {
        let mut s = lock(state);
        s.kept.extend(bytes);
        let over = s.kept.len().saturating_sub(KEEP);
        s.kept.drain(..over);
        s.gone += over as u64;
        s.gone + s.kept.len() as u64
    };
    printed.send_replace(total);
}

/// Opens a pseudo terminal: its own side and the shell's.
fn open_pty(cols: u16, rows: u16) -> io::Result<(OwnedFd, OwnedFd)> {
    let (mut a, mut b) = (0, 0);
    let mut size = libc::winsize {
        ws_row: rows,
        ws_col: cols,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: both descriptors are written by the call before it returns 0,
    // and are owned by nobody else.
    unsafe {
        if libc::openpty(
            &mut a,
            &mut b,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &mut size,
        ) != 0
        {
            return Err(io::Error::last_os_error());
        }
        // The shell and what it starts never hold the terminal's own side.
        libc::fcntl(a, libc::F_SETFD, libc::FD_CLOEXEC);
        libc::fcntl(b, libc::F_SETFD, libc::FD_CLOEXEC);
        Ok((OwnedFd::from_raw_fd(a), OwnedFd::from_raw_fd(b)))
    }
}

impl Shell {
    pub fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            state: Arc::new(Mutex::new(State {
                pty: None,
                kept: VecDeque::new(),
                gone: 0,
                ids: VecDeque::new(),
                size: (100, 30),
            })),
            printed: watch::channel(0).0,
        }
    }

    /// Starts the shell when none runs.
    pub fn ensure(&self) -> io::Result<()> {
        let mut s = lock(&self.state);
        if s.pty.is_some() {
            return Ok(());
        }
        let (ours, theirs) = open_pty(s.size.0, s.size.1)?;
        let mut cmd = match std::env::var("CODERHELM_LIVE_SHELL") {
            Ok(sh) => Command::new(sh),
            Err(_) => {
                let mut c = Command::new("bash");
                c.arg("-l");
                c
            }
        };
        cmd.current_dir(&self.dir)
            .env("TERM", "xterm-256color")
            .env("COLORTERM", "truecolor")
            .stdin(Stdio::from(theirs.try_clone()?))
            .stdout(Stdio::from(theirs.try_clone()?))
            .stderr(Stdio::from(theirs));
        // SAFETY: only calls allowed between fork and exec. The shell leads
        // its own session with this terminal, so Ctrl-C reaches what it runs.
        unsafe {
            cmd.pre_exec(|| {
                if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = cmd.spawn()?;
        // Drops our copies of the shell's side, so its end is seen.
        drop(cmd);
        let pty = Arc::new(File::from(ours));
        s.pty = Some(pty.clone());
        let (state, printed) = (self.state.clone(), self.printed.clone());
        std::thread::spawn(move || {
            let mut buf = [0u8; 16 * 1024];
            // Linux answers with an error once the last writer is gone.
            while let Ok(n) = (&*pty).read(&mut buf) {
                if n == 0 {
                    break;
                }
                keep(&state, &printed, &buf[..n]);
            }
            lock(&state).pty = None;
            let _ = child.wait();
            keep(
                &state,
                &printed,
                b"\r\nThe shell ended. Press a key to start another.\r\n",
            );
        });
        Ok(())
    }

    /// Types `bytes`, once for each `id` (an empty id is never remembered).
    pub fn write(&self, id: &str, bytes: &[u8]) -> io::Result<()> {
        let pty = {
            let mut s = lock(&self.state);
            if !id.is_empty() {
                if s.ids.iter().any(|x| x == id) {
                    return Ok(());
                }
                s.ids.push_back(id.to_string());
                if s.ids.len() > IDS {
                    s.ids.pop_front();
                }
            }
            s.pty.clone()
        };
        match pty {
            Some(p) => (&*p).write_all(bytes),
            None => Err(io::Error::other("the shell ended")),
        }
    }

    pub fn size(&self, cols: u16, rows: u16) -> io::Result<()> {
        let mut s = lock(&self.state);
        s.size = (cols.clamp(20, 500), rows.clamp(5, 300));
        let size = libc::winsize {
            ws_col: s.size.0,
            ws_row: s.size.1,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        if let Some(p) = &s.pty {
            // SAFETY: the descriptor is open for as long as `p`.
            if unsafe { libc::ioctl(p.as_raw_fd(), libc::TIOCSWINSZ as _, &size) } != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }

    /// Where reading from `after` starts: the first byte still kept, at
    /// least, and never past the end.
    pub fn first(&self, after: u64) -> u64 {
        let s = lock(&self.state);
        after.clamp(s.gone, s.gone + s.kept.len() as u64)
    }

    /// What was printed from `at` on, waiting until there is some, and
    /// where the next read starts.
    pub async fn next(&self, at: u64) -> (Vec<u8>, u64) {
        let mut printed = self.printed.subscribe();
        // The sender lives as long as this shell.
        let _ = printed.wait_for(|n| *n > at).await;
        let s = lock(&self.state);
        let from = at.max(s.gone);
        let bytes: Vec<u8> = s
            .kept
            .iter()
            .skip((from - s.gone) as usize)
            .take(64 * 1024)
            .copied()
            .collect();
        let end = from + bytes.len() as u64;
        (bytes, end)
    }
}
