//! Install capture's Git hooks only on explicit enablement. The hooks are shared by linked
//! worktrees, while the command checks consent in the worktree Git actually ran it in.
//! `post-commit` observes ordinary commits; `post-rewrite` supplies exact amend or rebase pairs
//! (`parse_post_rewrite`). A foreign hook is never overwritten, chained or removed.

use std::path::Path;
use std::path::PathBuf;

use intxt_core::capture::RewritePair;
use serde::Deserialize;
use serde::Serialize;

use crate::Error;
use crate::git::Git;

#[derive(Debug, Clone, Copy)]
pub enum Hook {
    Commit,
    Rewrite,
}

impl Hook {
    fn name(self) -> &'static str {
        match self {
            Self::Commit => "post-commit",
            Self::Rewrite => "post-rewrite",
        }
    }

    fn marker(self) -> String {
        format!("# intxt-capture: managed {} hook", self.name())
    }

    fn script(self) -> String {
        let command = match self {
            Self::Commit => "git-commit",
            Self::Rewrite => "git-rewrite \"$1\"",
        };
        format!(
            "#!/bin/sh\n{}\nexec day intxt capture {command}\n",
            self.marker()
        )
    }
}

/// What capture knows of one hook in a clone, kept in the worktree's local state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HookState {
    /// The hook is capture's and is in place.
    Installed,
    /// The operator already has a hook here; capture left it alone.
    #[serde(alias = "ForeignPostRewrite")]
    Foreign,
    /// Installing failed (a read-only hooks directory, say). Enabling the worktree again tries
    /// again.
    Failed { reason: String },
}

impl HookState {
    /// The sentence for `day intxt capture status`.
    pub fn describe(&self, hook: Hook) -> String {
        let name = hook.name();
        match self {
            Self::Installed => format!("{name} installed"),
            Self::Foreign => format!("hook not installed: foreign {name}"),
            Self::Failed { reason } => format!("{name} install failed: {reason}"),
        }
    }
}

/// What [`install_post_rewrite`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Install {
    /// Wrote the hook (none was there, or ours was out of date).
    Installed(PathBuf),
    /// Ours was already in place; nothing changed.
    AlreadyInstalled(PathBuf),
    /// A `post-rewrite` that is not ours is at the path; nothing was written.
    Foreign(PathBuf),
}

impl Install {
    pub fn state(&self) -> HookState {
        match self {
            Self::Installed(_) | Self::AlreadyInstalled(_) => HookState::Installed,
            Self::Foreign(_) => HookState::Foreign,
        }
    }
}

/// The clone's `post-rewrite` hook path: `git rev-parse --git-path hooks`, which follows
/// `core.hooksPath` and is the clone's own directory shared by all its linked worktrees.
fn hook_path(root: &Path, hook: Hook) -> Result<PathBuf, Error> {
    Ok(PathBuf::from(Git::new(root).text(&[
        "rev-parse",
        "--path-format=absolute",
        "--git-path",
        "hooks",
    ])?)
    .join(hook.name()))
}

/// What Git finds at the hook path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HookFile {
    Absent(PathBuf),
    /// A hook carrying this hook's marker.
    Ours(PathBuf),
    /// A hook that is not capture's, which capture never overwrites.
    Foreign(PathBuf),
}

/// Inspect the hook without changing it.
pub fn inspect(root: &Path, hook: Hook) -> Result<HookFile, Error> {
    let path = hook_path(root, hook)?;
    let marker = hook.marker();
    match std::fs::read(&path) {
        Ok(existing)
            if String::from_utf8_lossy(&existing)
                .lines()
                .any(|line| line == marker) =>
        {
            Ok(HookFile::Ours(path))
        }
        Ok(_) => Ok(HookFile::Foreign(path)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(HookFile::Absent(path)),
        Err(error) => Err(error.into()),
    }
}

/// Install a hook in the clone. An up-to-date managed hook only has its executable bit checked.
pub fn install(root: &Path, hook: Hook) -> Result<Install, Error> {
    let path = hook_path(root, hook)?;
    let hooks = path.parent().expect("a hook path has a directory");
    let wanted = hook.script();
    let marker = hook.marker();
    match std::fs::read(&path) {
        Ok(existing) => {
            let existing = String::from_utf8_lossy(&existing);
            if !existing.lines().any(|line| line == marker) {
                return Ok(Install::Foreign(path));
            }
            if existing == wanted {
                make_executable(&path)?;
                return Ok(Install::AlreadyInstalled(path));
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    std::fs::create_dir_all(hooks)?;
    // Through a temporary file in the same directory, so git never runs a half-written hook.
    let temporary = hooks.join(format!("{}.intxt-tmp", hook.name()));
    std::fs::write(&temporary, wanted)?;
    make_executable(&temporary)?;
    std::fs::rename(&temporary, &path)?;
    Ok(Install::Installed(path))
}

/// Remove a managed hook, leaving a missing or foreign one alone.
pub fn uninstall(root: &Path, hook: Hook) -> Result<Option<PathBuf>, Error> {
    match inspect(root, hook)? {
        HookFile::Ours(path) => {
            std::fs::remove_file(&path)?;
            Ok(Some(path))
        }
        HookFile::Absent(_) | HookFile::Foreign(_) => Ok(None),
    }
}

#[cfg(unix)]
fn make_executable(path: &Path) -> Result<(), Error> {
    use std::os::unix::fs::PermissionsExt;
    let mut permissions = std::fs::metadata(path)?.permissions();
    if permissions.mode() & 0o111 != 0o111 {
        permissions.set_mode(permissions.mode() | 0o755);
        std::fs::set_permissions(path, permissions)?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn make_executable(_: &Path) -> Result<(), Error> {
    Ok(())
}

/// The pairs of `post-rewrite`'s stdin: one `<old> <new>[ <extra>]` per line. A pair whose two
/// ids are equal is no rewrite and is dropped; a line that is not two object ids is an error,
/// since the hook's input is git's and a different shape is a programming error.
pub fn parse_post_rewrite(input: &str) -> Result<Vec<RewritePair>, Error> {
    let mut pairs = Vec::new();
    for line in input.lines().filter(|line| !line.trim().is_empty()) {
        let mut fields = line.split_whitespace();
        let (Some(old), Some(new)) = (fields.next(), fields.next()) else {
            return Err(Error::Format(format!(
                "post-rewrite input line {line:?} is not `<old> <new>`"
            )));
        };
        for id in [old, new] {
            if !matches!(id.len(), 40 | 64) || !id.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err(Error::Format(format!(
                    "post-rewrite input line {line:?}: {id:?} is not an object id"
                )));
            }
        }
        if old != new {
            pairs.push(RewritePair {
                old: old.to_ascii_lowercase(),
                new: new.to_ascii_lowercase(),
                extra: Default::default(),
            });
        }
    }
    Ok(pairs)
}

#[cfg(test)]
#[path = "git_hooks_tests.rs"]
mod tests;
