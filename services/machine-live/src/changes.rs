//! What a person changed: the repository against the commit it started at.

use std::io;
use std::path::Path;
use std::process::Output;

use base64::Engine;
use serde::{Deserialize, Serialize};
use tokio::process::Command;

/// The largest patch answered, and the most file content. Over either
/// nothing is cut: the answer says so, and names the files.
pub const MAX_PATCH: usize = 5 * 1024 * 1024;
pub const MAX_CONTENT: usize = 20 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change {
    pub path: String,
    /// `A` added, `M` changed, `D` deleted, `T` another kind of file.
    pub status: String,
    /// Git's mode of the file as it is now: `100644`, `100755`, `120000` for
    /// a link, `160000` for a repository inside this one. Empty when deleted.
    pub mode: String,
    /// The file as it is now, in base64: what a commit is made of. Empty when
    /// deleted, for a repository inside this one, and when too large.
    pub content: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Changes {
    pub files: Vec<Change>,
    /// A patch git can apply to the start, binary files included.
    pub patch: String,
    /// The patch or the files were too large to answer with.
    pub too_large: bool,
}

async fn git(repo: &Path, index: &Path, args: &[&str]) -> io::Result<Output> {
    let out = Command::new("git")
        .arg("-C")
        .arg(repo)
        // Reads the changes as they are, whatever this repository sets.
        .args(["-c", "core.quotePath=false", "-c", "core.fsmonitor=false"])
        .args(args)
        .env("GIT_INDEX_FILE", index)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .output()
        .await?;
    if out.status.success() {
        Ok(out)
    } else {
        Err(io::Error::other(
            String::from_utf8_lossy(&out.stderr).trim().to_string(),
        ))
    }
}

/// Everything that differs from the first commit: commits the person made,
/// staged and unstaged edits, and new files. Their own index isn't touched.
pub async fn of(repo: &Path) -> io::Result<Changes> {
    let index = std::env::temp_dir().join(format!(
        "coderhelm-changes-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let got = read(repo, &index).await;
    let _ = std::fs::remove_file(&index);
    got
}

async fn read(repo: &Path, index: &Path) -> io::Result<Changes> {
    let first = git(repo, index, &["rev-list", "--max-parents=0", "HEAD"]).await?;
    let first = String::from_utf8_lossy(&first.stdout)
        .lines()
        .last()
        .unwrap_or("HEAD")
        .to_string();
    git(repo, index, &["read-tree", &first]).await?;
    git(repo, index, &["add", "-A"]).await?;
    let names = git(
        repo,
        index,
        &[
            "diff",
            "--cached",
            "--no-renames",
            "--raw",
            "--no-abbrev",
            "-z",
            &first,
        ],
    )
    .await?;
    // `:<old mode> <new mode> <old id> <new id> <status>`, then the path.
    let mut parts = names.stdout.split(|b| *b == 0).filter(|p| !p.is_empty());
    let mut files = Vec::new();
    let mut size = 0;
    while let (Some(about), Some(path)) = (parts.next(), parts.next()) {
        let about = String::from_utf8_lossy(about).into_owned();
        let about: Vec<&str> = about.trim_start_matches(':').split(' ').collect();
        let &[_, mode, _, id, status] = about.as_slice() else {
            return Err(io::Error::other("git described a change in another way"));
        };
        // A name this can't write down exactly would be saved as another file.
        let path = std::str::from_utf8(path)
            .map_err(|_| io::Error::other("a changed file's name isn't UTF-8"))?;
        let deleted = status == "D";
        let mut content = String::new();
        if !deleted && mode != "160000" && size <= MAX_CONTENT {
            let len = git(repo, index, &["cat-file", "-s", id]).await?.stdout;
            size += String::from_utf8_lossy(&len)
                .trim()
                .parse::<usize>()
                .map_err(io::Error::other)?;
            if size <= MAX_CONTENT {
                let blob = git(repo, index, &["cat-file", "blob", id]).await?.stdout;
                content = base64::engine::general_purpose::STANDARD.encode(blob);
            }
        }
        files.push(Change {
            path: path.to_string(),
            status: status.to_string(),
            mode: if deleted {
                String::new()
            } else {
                mode.to_string()
            },
            content,
        });
    }
    let patch = git(
        repo,
        index,
        &[
            "diff",
            "--cached",
            "--no-renames",
            "--binary",
            "--no-ext-diff",
            "--no-textconv",
            "--no-color",
            &first,
        ],
    )
    .await?
    .stdout;
    let too_large = patch.len() > MAX_PATCH || size > MAX_CONTENT;
    Ok(Changes {
        files,
        patch: if too_large {
            String::new()
        } else {
            String::from_utf8_lossy(&patch).into_owned()
        },
        too_large,
    })
}
