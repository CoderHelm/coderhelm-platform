//! macOS privacy folders (Documents, Desktop, Downloads) that hold a
//! person's clone: whether the runner may read them, checked by reading,
//! never guessed from a path.
//!
//! macOS asks the first time a program reads one of these folders, and the
//! read waits for the answer. A run reads the person's clone from the
//! background service, where nobody may be looking, so the question has to
//! come while the person is: `coderhelm setup` and `coderhelm fix` ask the
//! service to read each folder now ([`request`]), and say what macOS
//! answered ([`wait_for`]). The question has to come from the service
//! itself: macOS keeps the answer for the program that asked, and a read
//! from the terminal would only allow the terminal app.
//!
//! After that the service reads each folder again with every readiness
//! check ([`check`]), so the page shows a missing permission only when it
//! is missing. A folder nobody has asked about yet is never read by the
//! service on its own: it says "not checked" instead, so macOS never asks
//! while nobody is there.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use runner_api::poll::FolderAccess;
use serde::{Deserialize, Serialize};

use crate::home;

/// How long one read may wait (macOS holds it while its question is open).
pub const READ_LIMIT: Duration = Duration::from_secs(3);
/// How long `setup` and `fix` wait for the person to answer macOS.
pub const ANSWER_LIMIT: Duration = Duration::from_secs(120);

/// What one read found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Read {
    Allowed,
    Refused,
    /// No answer within the limit: macOS's question is still open.
    Waiting,
    /// The folder isn't there (or isn't a folder): nothing to ask.
    Missing,
}

/// Reads a folder: the real thing, or what a test says.
pub trait Probe {
    fn read(&self, dir: &Path, limit: Duration) -> Read;
}

/// The real read: lists the folder on a thread, so a read macOS holds
/// open never holds up the caller.
pub struct Real;

impl Probe for Real {
    fn read(&self, dir: &Path, limit: Duration) -> Read {
        let d = dir.to_path_buf();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let r = match std::fs::read_dir(&d) {
                Ok(mut it) => {
                    // The first entry is what macOS guards, not the open.
                    let _ = it.next();
                    Read::Allowed
                }
                Err(e) => match e.raw_os_error() {
                    Some(libc::EPERM) | Some(libc::EACCES) => Read::Refused,
                    _ if e.kind() == std::io::ErrorKind::NotFound => Read::Missing,
                    _ => Read::Refused,
                },
            };
            let _ = tx.send(r);
        });
        rx.recv_timeout(limit).unwrap_or(Read::Waiting)
    }
}

/// The privacy folders the clones sit in, in order.
pub fn folders_of(clones: &[PathBuf], user_home: &Path) -> Vec<&'static str> {
    let set: BTreeSet<&'static str> = clones
        .iter()
        .filter_map(|c| crate::facts::privacy_folder(c, user_home))
        .collect();
    set.into_iter().collect()
}

/// The clones this machine's runs read: each repo's clone the person
/// confirmed, linked or scanned.
pub fn clones(person: &runner_api::poll::PersonState) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = person
        .projects
        .values()
        .filter(|p| !p.clone.is_empty())
        .map(|p| crate::project::unlabel(&p.clone))
        .collect();
    let links = crate::project::Links::load();
    out.extend(links.links.values().map(|l| crate::project::unlabel(l)));
    out
}

/// What the service last found for each folder, kept between starts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seen {
    /// Folder to `true` (allowed) or `false` (refused).
    #[serde(default)]
    pub folders: BTreeMap<String, bool>,
    /// The folders the clones sit in, as of the service's last check.
    #[serde(default)]
    pub needed: Vec<String>,
}

impl Seen {
    /// The folders a clone sits in that the service can't read, or hasn't
    /// read yet (what `coderhelm fix` asks about).
    pub fn missing(&self) -> Vec<&str> {
        self.needed
            .iter()
            .filter(|f| self.folders.get(*f) != Some(&true))
            .map(String::as_str)
            .collect()
    }
}

fn seen_path() -> PathBuf {
    home::state_dir().join("folder_access.json")
}

fn request_path() -> PathBuf {
    home::state_dir().join("folder_access.request")
}

pub fn load() -> Seen {
    std::fs::read(seen_path())
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

fn save(s: &Seen) {
    if let Ok(b) = serde_json::to_vec_pretty(s) {
        let _ = home::write_private(&seen_path(), &b);
    }
}

/// Asks the service to read `folders` now (from `setup` or `fix`, while
/// the person looks).
pub fn request(folders: &[&str]) {
    let _ = home::write_private(&request_path(), folders.join("\n").as_bytes());
}

/// Setup or fix asked for a read and the service hasn't done it yet.
pub fn requested() -> bool {
    request_path().exists()
}

/// The folders asked for, if any.
fn asked() -> Vec<String> {
    std::fs::read_to_string(request_path())
        .unwrap_or_default()
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(str::to_string)
        .collect()
}

/// The service's check, with each readiness check: reads every folder
/// asked about (now, or before), keeps what it found, and says it for the
/// heartbeat. A folder never asked about is reported unchecked, unread.
/// The request is taken only once what was found is kept, so a waiting
/// [`wait_for`] reads the answer.
pub fn check(probe: &dyn Probe, needed: &[&str], user_home: &Path) -> Vec<FolderAccess> {
    let mut seen = load();
    let asked: BTreeSet<String> = asked().into_iter().collect();
    let mut out = Vec::new();
    for f in needed {
        let known = seen.folders.contains_key(*f);
        let granted = if known || asked.contains(*f) {
            match probe.read(&user_home.join(f), READ_LIMIT) {
                Read::Allowed => Some(true),
                Read::Refused => Some(false),
                Read::Waiting | Read::Missing => None,
            }
        } else {
            None
        };
        if let Some(g) = granted {
            seen.folders.insert(f.to_string(), g);
        }
        out.push(FolderAccess {
            folder: f.to_string(),
            granted,
        });
    }
    seen.needed = needed.iter().map(|f| f.to_string()).collect();
    save(&seen);
    if !asked.is_empty() {
        home::remove(&request_path());
    }
    out
}

/// After [`request`]: what the service found for each of `folders` once
/// it took the request, or `None` for each when `limit` passed first (no
/// service running, or macOS's question still open).
pub fn wait_for(folders: &[&str], limit: Duration) -> Vec<FolderAccess> {
    let until = Instant::now() + limit;
    while request_path().exists() && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(300));
    }
    let taken = !request_path().exists();
    let now = load();
    folders
        .iter()
        .map(|f| FolderAccess {
            folder: f.to_string(),
            granted: if taken {
                now.folders.get(*f).copied()
            } else {
                None
            },
        })
        .collect()
}

/// The line for one folder, as setup, fix and the page say it.
pub fn line(a: &FolderAccess) -> String {
    match a.granted {
        Some(true) => format!("ok   CoderHelm can read your {} folder.", a.folder),
        Some(false) => format!(
            "no   CoderHelm can't read your {f} folder, where your clone is. Fix: System Settings, Privacy & Security, Files and Folders: turn on {f} for coderhelm.",
            f = a.folder
        ),
        None => format!(
            "?    CoderHelm hasn't read your {} folder yet. Fix: coderhelm fix",
            a.folder
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    struct Fake {
        answer: Read,
        reads: RefCell<Vec<PathBuf>>,
    }

    impl Probe for Fake {
        fn read(&self, dir: &Path, _: Duration) -> Read {
            self.reads.borrow_mut().push(dir.to_path_buf());
            self.answer
        }
    }

    fn fake(answer: Read) -> Fake {
        Fake {
            answer,
            reads: RefCell::new(Vec::new()),
        }
    }

    #[test]
    fn only_folders_that_hold_a_clone() {
        let h = Path::new("/Users/ana");
        let clones = vec![
            PathBuf::from("/Users/ana/Documents/code/shop"),
            PathBuf::from("/Users/ana/Documents/web"),
            PathBuf::from("/Users/ana/code/api"),
            PathBuf::from("/Users/ana/Desktop/tools"),
        ];
        assert_eq!(folders_of(&clones, h), vec!["Desktop", "Documents"]);
        assert!(folders_of(&[PathBuf::from("/Users/ana/src/x")], h).is_empty());
    }

    #[test]
    fn the_service_never_reads_a_folder_nobody_asked_about() {
        let _h = home::testenv::home("fa-unasked");
        let p = fake(Read::Allowed);
        let got = check(&p, &["Documents"], Path::new("/Users/ana"));
        assert!(p.reads.borrow().is_empty(), "read without asking");
        assert_eq!(
            got,
            vec![FolderAccess {
                folder: "Documents".into(),
                granted: None
            }]
        );
    }

    #[test]
    fn asked_once_it_reads_and_keeps_reading_on_each_check() {
        let _h = home::testenv::home("fa-asked");
        request(&["Documents"]);
        let p = fake(Read::Allowed);
        let got = check(&p, &["Documents"], Path::new("/Users/ana"));
        assert_eq!(got[0].granted, Some(true));
        assert_eq!(p.reads.borrow()[0], PathBuf::from("/Users/ana/Documents"));
        // The request is taken; the next check reads again (the answer
        // can change in System Settings).
        let refused = fake(Read::Refused);
        let got = check(&refused, &["Documents"], Path::new("/Users/ana"));
        assert_eq!(got[0].granted, Some(false));
        assert_eq!(refused.reads.borrow().len(), 1);
        assert_eq!(load().folders.get("Documents"), Some(&false));
        assert_eq!(load().missing(), vec!["Documents"]);
        check(
            &fake(Read::Allowed),
            &["Documents"],
            Path::new("/Users/ana"),
        );
        assert!(load().missing().is_empty());
    }

    #[test]
    fn a_question_still_open_is_not_a_no() {
        let _h = home::testenv::home("fa-waiting");
        request(&["Desktop"]);
        let got = check(&fake(Read::Waiting), &["Desktop"], Path::new("/Users/ana"));
        assert_eq!(got[0].granted, None);
        assert!(load().folders.is_empty());
    }

    #[test]
    fn setup_waits_for_the_services_answer() {
        let _h = home::testenv::home("fa-wait");
        request(&["Documents"]);
        // The service reads it on another thread a moment later.
        let t = std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(300));
            check(
                &fake(Read::Allowed),
                &["Documents"],
                Path::new("/Users/ana"),
            );
        });
        let got = wait_for(&["Documents"], Duration::from_secs(10));
        t.join().unwrap();
        assert_eq!(got[0].granted, Some(true));
        // No service: the wait ends at its limit, unanswered.
        request(&["Downloads"]);
        let got = wait_for(&["Downloads"], Duration::from_millis(600));
        assert_eq!(got[0].granted, None);
        home::remove(&request_path());
    }

    #[test]
    fn the_real_read_tells_allowed_from_missing() {
        let _h = home::testenv::home("fa-real");
        let d = home::root().join("plain");
        std::fs::create_dir_all(&d).unwrap();
        assert_eq!(Real.read(&d, READ_LIMIT), Read::Allowed);
        assert_eq!(Real.read(&d.join("nope"), READ_LIMIT), Read::Missing);
    }

    #[test]
    fn lines_say_the_fix() {
        let no = line(&FolderAccess {
            folder: "Documents".into(),
            granted: Some(false),
        });
        assert!(no.contains("Files and Folders"), "{no}");
        let unread = line(&FolderAccess {
            folder: "Desktop".into(),
            granted: None,
        });
        assert!(unread.contains("coderhelm fix"), "{unread}");
    }
}
