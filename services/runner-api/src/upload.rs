//! The work a round uploads: `POST /api/runner/runs/{run_id}/upload`.
//!
//! The runner sends its commits as file contents against `base_sha`, never
//! as git objects: CoderHelm rebuilds every commit itself through GitHub's
//! API, as its bot with the person as author, so nothing of the laptop's
//! commit objects (authors, dates, signatures, modes it shouldn't have)
//! reaches the repository. The server's upload gate checks the files first
//! (refused paths, lockfiles, shape, scope, a secret scan, test integrity)
//! and binds the upload to the round: `epoch` and `base_sha` must be the
//! lease's, and [`diff_hash`] of the commits must equal the hash in the
//! round's last `diff` summary.
//!
//! A `checkpoint` is the work so far, kept for whoever goes on with the run
//! (this machine after an answer, or the cloud). It is never pushed to the
//! pull request. A `final` upload is the round's work: the server checks it
//! again in its own sandbox and pushes it.

use base64::Engine;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// The largest file an upload may carry, decoded.
pub const MAX_FILE_BYTES: usize = 1024 * 1024;
/// The most files one upload may change across its commits.
pub const MAX_FILES: usize = 300;
/// The most commits in one upload.
pub const MAX_COMMITS: usize = 30;
/// The largest commit message.
pub const MAX_MESSAGE: usize = 4000;

/// A regular file.
pub const MODE_FILE: &str = "100644";
/// An executable file.
pub const MODE_EXEC: &str = "100755";
/// A symlink (always refused).
pub const MODE_LINK: &str = "120000";
/// A gitlink, a submodule (always refused).
pub const MODE_GITLINK: &str = "160000";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum UploadKind {
    Checkpoint,
    Final,
}

/// One file's change in a commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct FileChange {
    /// Repository-relative.
    pub path: String,
    /// `100644`, `100755`, or (refused) `120000` and `160000`. Empty for a
    /// deletion.
    #[serde(default)]
    pub mode: String,
    /// The whole new content, base64. Absent for a deletion. A rename is a
    /// deletion and an addition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_b64: Option<String>,
}

impl FileChange {
    pub fn deleted(&self) -> bool {
        self.content_b64.is_none()
    }

    /// The decoded content, when it decodes.
    pub fn bytes(&self) -> Option<Vec<u8>> {
        let b = self.content_b64.as_ref()?;
        base64::engine::general_purpose::STANDARD.decode(b).ok()
    }
}

/// One commit: its message and its files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct UploadCommit {
    pub message: String,
    pub files: Vec<FileChange>,
}

/// `POST /api/runner/runs/{run_id}/upload`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct UploadRequest {
    pub round: u32,
    pub epoch: u64,
    pub kind: UploadKind,
    /// The commit the round started from (the brief's `base_sha`).
    pub base_sha: String,
    /// [`diff_hash`] of `commits`.
    pub diff_hash: String,
    pub commits: Vec<UploadCommit>,
    /// In a round across several repositories, the part this upload is
    /// for (`owner/name`, one of the brief's parts), uploaded before the
    /// round's own; empty: the brief's `repo`. A part's final upload is
    /// kept and lands with the round's own final upload.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub repo: String,
    /// The machine's re-check of exactly this change (`crate::recheck`),
    /// with a final upload, when the brief asked for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recheck: Option<crate::recheck::Recheck>,
}

/// Why the gate refused an upload, or held one of its files. The words
/// name the file and line, never a secret's value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct GateNote {
    /// `refused_path`, `lockfile`, `symlink`, `submodule`, `too_large`,
    /// `binary`, `executable`, `guide_file`, `lfs`, `secret`, `out_of_scope`,
    /// `test_integrity`, `hash_mismatch`, `base_moved`, `bad_path`,
    /// `too_many`.
    pub code: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub line: u32,
    /// One sentence for a person.
    pub message: String,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// What the gate decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// Taken: a checkpoint is kept, a final upload goes to the server's
    /// check and then the pull request.
    Accepted,
    /// Taken, but some files are outside the plan: the run asks the person
    /// to keep or drop them before anything is pushed.
    Held,
    /// Not taken; nothing was pushed. `notes` say why.
    Refused,
}

/// The answer to [`UploadRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct UploadAnswer {
    pub verdict: Verdict,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub upload_id: String,
    /// Why refused, or which files are held.
    #[serde(default)]
    pub notes: Vec<GateNote>,
    /// Taken, but the pull request is never merged by CoderHelm on its own
    /// (test changes, an unlocked path): a person merges it.
    #[serde(default)]
    pub flags: Vec<GateNote>,
}

/// The hash that binds an upload to the round's progress: sha256 over each
/// commit in order and, within it, each file sorted by path, as
/// `path NUL mode NUL sha256(content) LF` (`-` for a deletion), with a
/// `commit LF` line before each commit. Messages are not part of it.
pub fn diff_hash(commits: &[UploadCommit]) -> String {
    let mut h = Sha256::new();
    for c in commits {
        h.update(b"commit\n");
        let mut files: Vec<&FileChange> = c.files.iter().collect();
        files.sort_by(|a, b| a.path.cmp(&b.path));
        for f in files {
            let content = match f.bytes() {
                Some(b) => hex::encode(Sha256::digest(&b)),
                None if f.deleted() => "-".to_string(),
                None => "undecodable".to_string(),
            };
            h.update(f.path.as_bytes());
            h.update([0]);
            h.update(f.mode.as_bytes());
            h.update([0]);
            h.update(content.as_bytes());
            h.update(b"\n");
        }
    }
    hex::encode(h.finalize())
}

/// 64 lowercase hex characters.
pub fn looks_like_hash(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// A full git commit sha (40 hex characters).
pub fn looks_like_sha(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Content that is not text: a NUL in the first 8 KB.
pub fn binary(bytes: &[u8]) -> bool {
    bytes.iter().take(8192).any(|b| *b == 0)
}

/// A Git LFS pointer file.
pub fn lfs_pointer(bytes: &[u8]) -> bool {
    bytes.starts_with(b"version https://git-lfs.github.com/spec/v1")
}

/// Base64 of `bytes`, as [`FileChange::content_b64`] carries it.
pub fn encode(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(path: &str, body: &str) -> FileChange {
        FileChange {
            path: path.into(),
            mode: MODE_FILE.into(),
            content_b64: Some(encode(body.as_bytes())),
        }
    }

    #[test]
    fn the_hash_ignores_file_order_and_messages_but_not_content() {
        let a = vec![UploadCommit {
            message: "one".into(),
            files: vec![file("b.ts", "b"), file("a.ts", "a")],
        }];
        let b = vec![UploadCommit {
            message: "two".into(),
            files: vec![file("a.ts", "a"), file("b.ts", "b")],
        }];
        assert_eq!(diff_hash(&a), diff_hash(&b));
        assert!(looks_like_hash(&diff_hash(&a)));
        let c = vec![UploadCommit {
            message: "one".into(),
            files: vec![file("a.ts", "a"), file("b.ts", "B")],
        }];
        assert_ne!(diff_hash(&a), diff_hash(&c));
        // A split into two commits is a different upload.
        let d = vec![
            UploadCommit {
                message: "x".into(),
                files: vec![file("a.ts", "a")],
            },
            UploadCommit {
                message: "y".into(),
                files: vec![file("b.ts", "b")],
            },
        ];
        assert_ne!(diff_hash(&a), diff_hash(&d));
    }

    #[test]
    fn shapes() {
        assert!(binary(b"ab\0c"));
        assert!(!binary(b"plain text"));
        assert!(lfs_pointer(
            b"version https://git-lfs.github.com/spec/v1\noid sha256:00\n"
        ));
        assert!(looks_like_sha("0123456789abcdef0123456789abcdef01234567"));
    }
}
