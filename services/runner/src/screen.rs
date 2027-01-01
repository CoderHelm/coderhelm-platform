//! A full screen on the person's terminal: entered once, drawn by line,
//! and always given back.
//!
//! - The alternate screen, so what was there before returns on leaving.
//!   Leaving happens on every way out: a key, a signal (SIGINT, SIGTERM,
//!   SIGHUP), a panic (the release build aborts on one, so its hook
//!   restores first) and Ctrl-Z, which comes back drawn again.
//! - Only lines that changed are written, inside one synchronized update,
//!   so nothing flickers over a slow connection either.
//! - The program sleeps in `select` until a key, a resize, a wake from
//!   another thread ([`Waker`]) or the time it asked for.

use std::collections::VecDeque;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, Instant};

use crate::form::{parse_key, raw_of, Key};
use crate::style::{self, Line, Paint};

/// What ended a wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    Key(Key),
    /// Text pasted in one go.
    Paste(String),
    /// Time passed, another thread woke the screen, or it changed size.
    Tick,
    /// The terminal went away or the program was told to stop.
    Gone,
}

// The tab's own title is kept on the terminal's stack, and put back.
// 1007: the wheel moves as the arrows do. The mouse itself isn't taken, so
// text is selected and copied as anywhere else.
const ENTER: &str = "\x1b[22;0t\x1b[?1049h\x1b[?25l\x1b[?7l\x1b[?2004h\x1b[?1007h\x1b[2J\x1b[H";
const LEAVE: &str =
    "\x1b[?2026l\x1b[0m\x1b[?1007l\x1b[?2004l\x1b[?7h\x1b[?25h\x1b[?1049l\x1b]0;\x07\x1b[23;0t";

/// Told to stop.
static STOP: AtomicBool = AtomicBool::new(false);
/// The terminal to put back, while a screen is up.
static UP: Mutex<Option<(i32, libc::termios)>> = Mutex::new(None);

extern "C" fn on_stop(_: libc::c_int) {
    STOP.store(true, Ordering::SeqCst);
}
/// Only so a resize ends the wait.
extern "C" fn on_resize(_: libc::c_int) {}

fn handle(sig: libc::c_int, f: extern "C" fn(libc::c_int)) {
    // SAFETY: a zeroed sigaction with a handler that only stores to an
    // atomic (or does nothing). No SA_RESTART: `select` must return.
    unsafe {
        let mut a: libc::sigaction = std::mem::zeroed();
        a.sa_sigaction = f as *const () as libc::sighandler_t;
        libc::sigemptyset(&mut a.sa_mask);
        libc::sigaction(sig, &a, std::ptr::null_mut());
    }
}

/// Gives the terminal back if a screen is up. Safe to call twice.
pub fn restore() {
    // A panic while drawing may hold the lock: that terminal still has to
    // come back, so a poisoned lock is read all the same.
    let was = match UP.try_lock() {
        Ok(mut g) => g.take(),
        Err(std::sync::TryLockError::Poisoned(e)) => e.into_inner().take(),
        Err(std::sync::TryLockError::WouldBlock) => None,
    };
    let Some((fd, saved)) = was else {
        return;
    };
    let mut o = std::io::stdout();
    let _ = o.write_all(LEAVE.as_bytes());
    let _ = o.flush();
    // SAFETY: puts back the settings read from this same terminal.
    unsafe { libc::tcsetattr(fd, libc::TCSAFLUSH, &saved) };
}

/// Ends a wait from another thread.
#[derive(Clone)]
pub struct Waker(Arc<AtomicI32>);

impl Waker {
    pub fn wake(&self) {
        let fd = self.0.load(Ordering::SeqCst);
        if fd >= 0 {
            // SAFETY: one byte to our own pipe, which doesn't block.
            unsafe { libc::write(fd, [1u8].as_ptr() as *const libc::c_void, 1) };
        }
    }
}

pub struct Screen {
    fd: i32,
    pub paint: Paint,
    shown: Vec<String>,
    size: (usize, usize),
    titled: String,
    keys: VecDeque<u8>,
    pipe: i32,
    waker: Waker,
}

impl Screen {
    /// None when stdin isn't a terminal that can be set up.
    pub fn open(paint: Paint) -> Option<Screen> {
        static HOOK: Once = Once::new();
        HOOK.call_once(|| {
            let before = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |i| {
                restore();
                before(i);
            }));
        });
        let mut p = [-1i32; 2];
        // SAFETY: fills two descriptors; both are made non blocking and
        // closed on exec.
        unsafe {
            if libc::pipe(p.as_mut_ptr()) != 0 {
                return None;
            }
            for fd in p {
                libc::fcntl(fd, libc::F_SETFL, libc::O_NONBLOCK);
                libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
            }
        }
        for s in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
            handle(s, on_stop);
        }
        handle(libc::SIGWINCH, on_resize);
        let mut s = Screen {
            fd: 0,
            paint,
            shown: Vec::new(),
            size: (0, 0),
            titled: String::new(),
            keys: VecDeque::new(),
            pipe: p[0],
            waker: Waker(Arc::new(AtomicI32::new(p[1]))),
        };
        // What was typed before a question was there isn't its answer.
        s.take(libc::TCSAFLUSH).then_some(s)
    }

    pub fn waker(&self) -> Waker {
        self.waker.clone()
    }

    /// Takes the terminal again after [`Screen::leave`]. Of what was typed
    /// before the screen was there, only what leaves or moves counts
    /// ([`still_meant`]).
    pub fn enter(&mut self) -> bool {
        if !self.take(libc::TCSADRAIN) {
            return false;
        }
        self.typed_before(Duration::from_millis(30));
        true
    }

    /// Reads what was typed before the screen was there, and keeps what
    /// still counts of it. A paste comes in pieces: once there is something,
    /// it is all there when nothing came for `quiet`. A key held down never
    /// stops, so this ends by itself after a second or so.
    fn typed_before(&mut self, quiet: Duration) {
        let until = Instant::now() + quiet * 40;
        let mut wait = Duration::ZERO;
        while Instant::now() < until {
            match self.ready(wait, false) {
                Some((true, _)) if self.fill() => wait = quiet,
                // A resize came in between: look again.
                None if !STOP.load(Ordering::SeqCst) => {}
                _ => break,
            }
        }
        self.keys = still_meant(self.keys.make_contiguous());
    }

    /// The same after a program with keys of its own: what was typed was for
    /// that one.
    pub fn enter_anew(&mut self) -> bool {
        self.keys.clear();
        self.take(libc::TCSAFLUSH)
    }

    /// `when`: whether what is typed already is kept or dropped.
    fn take(&mut self, when: libc::c_int) -> bool {
        // SAFETY: tcgetattr fills a zeroed termios from our terminal;
        // tcsetattr sets a changed copy, `restore` the saved one.
        let mut t: libc::termios = unsafe { std::mem::zeroed() };
        if unsafe { libc::tcgetattr(self.fd, &mut t) } != 0 {
            return false;
        }
        *UP.lock().unwrap_or_else(|e| e.into_inner()) = Some((self.fd, t));
        let raw = raw_of(t);
        // A resize in this moment interrupts it: then once more.
        while unsafe { libc::tcsetattr(self.fd, when, &raw) } != 0
            && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted
        {}
        self.shown.clear();
        self.size = (0, 0);
        self.titled.clear();
        let mut o = std::io::stdout();
        let _ = o.write_all(ENTER.as_bytes());
        o.flush().is_ok()
    }

    /// Names the terminal's tab. Written only when it changed.
    pub fn title(&mut self, t: &str) {
        if self.titled == t {
            return;
        }
        self.titled = t.to_string();
        let mut o = std::io::stdout();
        let _ = write!(o, "\x1b]0;{}\x07", style::clean(t)).and_then(|_| o.flush());
    }

    /// Gives the terminal back for a while (or for good).
    pub fn leave(&mut self) {
        restore();
    }

    /// Columns and rows now.
    pub fn size(&self) -> (usize, usize) {
        style::size().unwrap_or((80, 24))
    }

    /// Shows `lines`, writing the ones that changed. False when the
    /// terminal is gone.
    pub fn draw(&mut self, lines: &[Line]) -> bool {
        let size = self.size();
        let mut s = String::new();
        if size != self.size {
            self.size = size;
            self.shown.clear();
            s.push_str("\x1b[2J");
        }
        let now: Vec<String> = lines.iter().map(|l| l.render(&self.paint)).collect();
        changes(&self.shown, &now, size.1, &mut s);
        self.shown = now;
        if s.is_empty() {
            return true;
        }
        let mut o = std::io::stdout();
        o.write_all(format!("\x1b[?2026h{s}\x1b[?2026l").as_bytes())
            .and_then(|_| o.flush())
            .is_ok()
    }

    /// Whether a byte (or a wake) comes within `d`. None: interrupted.
    fn ready(&self, d: Duration, wakes: bool) -> Option<(bool, bool)> {
        // `select`, not `poll`: macOS can't poll a terminal opened as
        // /dev/tty.
        // SAFETY: a zeroed set with two small descriptors of ours.
        unsafe {
            let mut set: libc::fd_set = std::mem::zeroed();
            libc::FD_SET(self.fd, &mut set);
            if wakes {
                libc::FD_SET(self.pipe, &mut set);
            }
            let mut tv: libc::timeval = std::mem::zeroed();
            tv.tv_sec = d.as_secs() as _;
            tv.tv_usec = d.subsec_micros() as _;
            let n = libc::select(
                self.fd.max(self.pipe) + 1,
                &mut set,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &mut tv,
            );
            if n < 0 {
                return None;
            }
            Some((
                n > 0 && libc::FD_ISSET(self.fd, &set),
                n > 0 && wakes && libc::FD_ISSET(self.pipe, &set),
            ))
        }
    }

    /// Reads what was typed. False when the terminal is gone.
    fn fill(&mut self) -> bool {
        let mut b = [0u8; 1024];
        // SAFETY: reads into our buffer from our terminal.
        let n = unsafe { libc::read(self.fd, b.as_mut_ptr() as *mut libc::c_void, b.len()) };
        match n {
            0 => false,
            n if n < 0 => std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted,
            n => {
                self.keys.extend(&b[..n as usize]);
                true
            }
        }
    }

    /// The next byte, waiting a moment for one that belongs to a key.
    fn next(&mut self) -> Option<u8> {
        self.next_within(Duration::from_millis(60))
    }

    /// The next byte if one comes within `d`, also when the window changes
    /// its size meanwhile.
    fn next_within(&mut self, d: Duration) -> Option<u8> {
        let until = Instant::now() + d;
        while self.keys.is_empty() {
            let left = until.saturating_duration_since(Instant::now());
            match self.ready(left, false) {
                Some((true, _)) => {
                    self.fill();
                    break;
                }
                None if !STOP.load(Ordering::SeqCst) => {}
                _ => return None,
            }
        }
        self.keys.pop_front()
    }

    /// Waits up to `most` for something to happen.
    pub fn wait(&mut self, most: Duration) -> Event {
        let until = Instant::now() + most;
        loop {
            if STOP.load(Ordering::SeqCst) {
                return Event::Gone;
            }
            if let Some(b) = self.keys.pop_front() {
                return self.key(b);
            }
            let left = until.saturating_duration_since(Instant::now());
            match self.ready(left, true) {
                Some((true, _)) => {
                    if !self.fill() {
                        return Event::Gone;
                    }
                }
                Some((_, true)) => {
                    let mut b = [0u8; 64];
                    // SAFETY: empties our own non blocking pipe.
                    while unsafe {
                        libc::read(self.pipe, b.as_mut_ptr() as *mut libc::c_void, b.len())
                    } > 0
                    {}
                    return Event::Tick;
                }
                // A signal: a resize draws again, a stop is seen above.
                None if !STOP.load(Ordering::SeqCst) => return Event::Tick,
                None => {}
                Some(_) => return Event::Tick,
            }
        }
    }

    fn key(&mut self, first: u8) -> Event {
        // Ctrl-Z: the terminal goes back, the program stops, and once it
        // goes on the screen is there again.
        if first == 0x1a {
            self.leave();
            // SAFETY: stops our own process group, as the terminal does.
            unsafe { libc::kill(0, libc::SIGTSTP) };
            self.enter();
            return Event::Tick;
        }
        if first == 0x1b {
            let Some(b) = self.next_within(AFTER_ESC) else {
                return Event::Key(Key::Esc);
            };
            self.keys.push_front(b);
            if leaves(b) {
                return Event::Key(Key::Esc);
            }
            const PASTE: &[u8] = b"[200~";
            let mut got = Vec::new();
            while got.len() < PASTE.len() {
                match self.next() {
                    Some(b) => {
                        got.push(b);
                        if !PASTE.starts_with(&got) {
                            break;
                        }
                    }
                    None => break,
                }
            }
            if got == PASTE {
                return Event::Paste(self.pasted());
            }
            for b in got.into_iter().rev() {
                self.keys.push_front(b);
            }
        }
        let mut next = |_: bool| self.next();
        Event::Key(parse_key(first, &mut next))
    }

    fn pasted(&mut self) -> String {
        const END: &[u8] = b"\x1b[201~";
        let mut out = Vec::new();
        // The last bytes read, also of what is too much to keep.
        let mut last = VecDeque::new();
        while let Some(b) = self.next_within(PASTE_PAUSE) {
            last.push_back(b);
            if last.len() > END.len() {
                out.extend(last.pop_front().filter(|_| out.len() < 64 * 1024));
            }
            if last.iter().eq(END) {
                last.clear();
                break;
            }
        }
        out.extend(last);
        String::from_utf8_lossy(&out).into_owned()
    }
}

impl Drop for Screen {
    fn drop(&mut self) {
        restore();
        let w = self.waker.0.swap(-1, Ordering::SeqCst);
        // SAFETY: closes the two ends of our own pipe, once.
        unsafe {
            libc::close(self.pipe);
            libc::close(w);
        }
    }
}

/// How long after Esc the rest of an arrow may take to come, over a slow
/// line.
const AFTER_ESC: Duration = Duration::from_millis(120);

/// How long the rest of a paste may take over a slow line. What came after
/// it would be keys, and some of them stop a run.
const PASTE_PAUSE: Duration = Duration::from_secs(5);

/// Whether `b` right after Esc is a key of its own, typed fast, and not one
/// pressed with Alt: a second Esc, q or Ctrl-C.
fn leaves(b: u8) -> bool {
    matches!(b, 0x1b | b'q' | 3)
}

/// What counts of `typed`, which came before the screen it goes to: q,
/// Ctrl-C, Esc and the arrows. Any other key could start or answer something
/// the person didn't see yet.
fn still_meant(typed: &[u8]) -> VecDeque<u8> {
    let mut out = VecDeque::new();
    let mut i = 0;
    while let Some(&b) = typed.get(i) {
        i += 1;
        if b != 0x1b {
            if matches!(b, b'q' | 3) {
                out.push_back(b);
            }
            continue;
        }
        match typed.get(i) {
            // Esc by itself, or the start of an arrow that is still coming.
            None => out.push_back(b),
            Some(&n) if leaves(n) => out.push_back(b),
            Some(b'[' | b'O') => {
                let from = i + 1;
                let len = typed[from..].iter().position(|c| (0x40..=0x7e).contains(c));
                let end = len.map_or(typed.len(), |n| from + n + 1);
                let code = &typed[from..end];
                if matches!(code, [b'A'..=b'D']) {
                    out.extend(&typed[i - 1..end]);
                }
                i = end;
                // A paste goes with all that is in it.
                if code == b"200~" {
                    let rest = &typed[i..];
                    let done = rest.windows(6).position(|w| w == b"\x1b[201~");
                    i = done.map_or(typed.len(), |n| i + n + 6);
                }
            }
            // A key pressed with Alt.
            Some(_) => i += 1,
        }
    }
    out
}

/// What to write to go from one screen to the next: each line that
/// changed, then what is left below cleared.
fn changes(was: &[String], now: &[String], rows: usize, s: &mut String) {
    for i in 0..now.len().max(was.len()).min(rows) {
        let new = now.get(i).map(String::as_str).unwrap_or("");
        if was.get(i).map(String::as_str).unwrap_or("") != new {
            s.push_str(&format!("\x1b[{};1H{new}\x1b[K", i + 1));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_lines_that_changed_are_written() {
        let l = |t: &[&str]| t.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let mut s = String::new();
        changes(&l(&["a", "b", "c"]), &l(&["a", "x", "c"]), 10, &mut s);
        assert_eq!(s, "\x1b[2;1Hx\x1b[K");
        s.clear();
        changes(&l(&["a", "b"]), &l(&["a", "b"]), 10, &mut s);
        assert_eq!(s, "");
        // A shorter screen clears what is left, and nothing goes past the
        // last row.
        changes(&l(&["a", "b", "c"]), &l(&["a"]), 2, &mut s);
        assert_eq!(s, "\x1b[2;1H\x1b[K");
    }

    #[test]
    fn only_leaving_and_moving_count_from_before_the_screen() {
        let left = |t: &[u8]| Vec::from(still_meant(t));
        assert_eq!(left(b"xyq"), b"q");
        assert_eq!(left(b"gt+s\r\n \t\x7f"), b"");
        assert_eq!(left(b"x\x03"), b"\x03");
        assert_eq!(left(b"y\x1b"), b"\x1b");
        assert_eq!(left(b"\x1b[Ax\x1bOB\x1b\x1b[D"), b"\x1b[A\x1bOB\x1b\x1b[D");
        // Another key's code, one with Alt, and one that isn't whole.
        assert_eq!(left(b"\x1b[5~\x1b[1;5A\x1b[Hq"), b"q");
        assert_eq!(left(b"\x1bxy\x1b[1"), b"");
        // Esc and then another key to leave, typed fast, is none with Alt.
        assert_eq!(left(b"\x1bqy"), b"\x1bq");
        assert_eq!(left(b"\x1b\x1b"), b"\x1b\x1b");
        assert_eq!(left(b"\x1b[200~q\x1b[Aq\x1b[201~q"), b"q");
        assert_eq!(left(b"\x1b[200~quit"), b"");
    }

    /// A screen that reads from a pipe, and the end to write to.
    fn piped() -> (Screen, i32) {
        let mut p = [-1i32; 2];
        // SAFETY: fills two descriptors.
        assert_eq!(unsafe { libc::pipe(p.as_mut_ptr()) }, 0);
        let s = Screen {
            fd: p[0],
            paint: Paint::PLAIN,
            shown: Vec::new(),
            size: (0, 0),
            titled: String::new(),
            keys: VecDeque::new(),
            pipe: p[0],
            waker: Waker(Arc::new(AtomicI32::new(-1))),
        };
        (s, p[1])
    }

    fn send(fd: i32, b: &[u8]) {
        // SAFETY: writes our bytes to our own pipe.
        let n = unsafe { libc::write(fd, b.as_ptr() as *const libc::c_void, b.len()) };
        assert_eq!(n, b.len() as isize);
    }

    /// The keys in what is typed at once.
    fn keys(typed: &[u8]) -> Vec<Key> {
        let (mut s, w) = piped();
        send(w, typed);
        let mut out = Vec::new();
        while let Some(first) = s.next() {
            match s.key(first) {
                Event::Key(k) => out.push(k),
                _ => panic!("no key in {typed:?}"),
            }
        }
        out
    }

    #[test]
    fn keys_to_leave_typed_fast_each_count() {
        assert_eq!(keys(b"\x1bq"), [Key::Esc, Key::Char('q')]);
        assert_eq!(keys(b"\x1b\x1b"), [Key::Esc, Key::Esc]);
        assert_eq!(keys(b"\x1b\x03"), [Key::Esc, Key::Quit]);
        assert_eq!(keys(b"\x1b\x1b[D"), [Key::Esc, Key::Left]);
        // The rest stays as it was.
        assert_eq!(keys(b"\x1b[A\x1bx"), [Key::Up, Key::Other]);
    }

    #[test]
    fn an_arrow_that_comes_in_two_parts_is_an_arrow() {
        handle(libc::SIGWINCH, on_resize);
        // SAFETY: names this thread, which outlives the one that signals it.
        let me = unsafe { libc::pthread_self() } as usize;
        for resized in [false, true] {
            // A busy machine can send the rest too late: that try says
            // nothing.
            let key = (0..50).find_map(|_| {
                let (mut s, w) = piped();
                let from = Instant::now();
                let rest = std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(45));
                    if resized {
                        // SAFETY: a signal whose handler does nothing.
                        unsafe { libc::pthread_kill(me as libc::pthread_t, libc::SIGWINCH) };
                    }
                    std::thread::sleep(Duration::from_millis(45));
                    send(w, b"[A");
                    from.elapsed()
                });
                let key = s.key(0x1b);
                let took = rest.join().unwrap();
                (took < AFTER_ESC).then_some(key)
            });
            assert!(
                matches!(key, Some(Event::Key(Key::Up))),
                "resized: {resized}"
            );
        }
    }

    #[test]
    fn what_still_comes_before_the_screen_is_read_to_its_end() {
        handle(libc::SIGWINCH, on_resize);
        // SAFETY: names this thread, which outlives the one that signals it.
        let me = unsafe { libc::pthread_self() } as usize;
        for (parts, left) in [
            // A paste in pieces is one paste, and nothing in it leaves.
            (
                vec![&b"\x1b[200~go"[..], b" and q", b"uit", b" now\x1b[201~"],
                &b""[..],
            ),
            (vec![b"x", b"yq"], b"q"),
        ] {
            let (mut s, w) = piped();
            send(w, parts[0]);
            let rest: Vec<Vec<u8>> = parts[1..].iter().map(|p| p.to_vec()).collect();
            let more = std::thread::spawn(move || {
                for part in rest {
                    std::thread::sleep(Duration::from_millis(20));
                    // The window changes its size while the next is awaited.
                    // SAFETY: a signal whose handler does nothing.
                    unsafe { libc::pthread_kill(me as libc::pthread_t, libc::SIGWINCH) };
                    std::thread::sleep(Duration::from_millis(20));
                    send(w, &part);
                }
                // SAFETY: closes our own end: nothing more comes.
                unsafe { libc::close(w) };
            });
            s.typed_before(Duration::from_secs(5));
            more.join().unwrap();
            let kept = Vec::from(std::mem::take(&mut s.keys));
            assert_eq!(s.next(), None, "all of it was read");
            assert_eq!(kept, left);
        }
    }

    #[test]
    fn leaving_undoes_what_entering_did() {
        for on in ["?1049h", "?2004h", "?1007h"] {
            assert!(ENTER.contains(on));
            assert!(LEAVE.contains(&on.replace('h', "l")));
        }
        assert!(ENTER.contains("?25l") && LEAVE.contains("?25h"));
        assert!(ENTER.contains("?7l") && LEAVE.contains("?7h"));
    }
}
