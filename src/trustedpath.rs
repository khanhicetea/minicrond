//! Opt-in executable search path validation.
//!
//! Trusted means administrator-controlled: root owns every traversed directory
//! and file, with no group/other write permission. Root is already the trusted
//! administrator, not a sandboxed job identity. This deliberately rejects
//! user-owned toolchains (even chmod 0555: their owner could chmod them back).

use std::collections::VecDeque;
use std::fs::{self, Metadata};
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

/// Maximum number of directories allowed in a trusted PATH list.
pub const MAX_DIRS: usize = 32;

/// Maximum number of symlinks followed while resolving a single path.
pub const MAX_SYMLINKS: usize = 40;

/// Maximum length in bytes of a path passed to [`resolve`].
pub const MAX_PATH_LEN: usize = 4096;

/// Error returned by [`resolve`].
#[derive(Debug, thiserror::Error)]
pub enum TrustedPathError {
    #[error("{0}")]
    Invalid(String),
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl TrustedPathError {
    /// Returns `true` when the underlying error is an I/O `NotFound` error.
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::Io(err) if err.kind() == io::ErrorKind::NotFound)
    }
}

/// Validates at most [`MAX_DIRS`] absolute directories.
///
/// `None` retains legacy lookup; an explicitly empty slice is an error rather
/// than silently changing policy.
pub fn validate(dirs: Option<&[String]>) -> Result<(), String> {
    let Some(dirs) = dirs else {
        return Ok(());
    };
    if dirs.is_empty() || dirs.len() > MAX_DIRS {
        return Err(format!("must contain between 1 and {MAX_DIRS} directories"));
    }
    for dir in dirs {
        let (_, meta) = resolve(dir).map_err(|err| format!("directory {dir:?}: {err}"))?;
        if !meta.is_dir() {
            return Err(format!("{dir:?} is not a directory"));
        }
    }
    Ok(())
}

/// Resolves a bare executable name strictly within `dirs`.
///
/// Never consults ambient or definition-provided `PATH`. Callers validate the
/// directory list at spawn time; candidate files and every traversed directory
/// are checked here too. Continues to the next directory only on `NotFound`,
/// failing immediately on any untrusted path, permission error, or symlink loop.
pub fn look_path(program: &str, dirs: &[String]) -> Result<String, String> {
    if program.is_empty() || program.contains('/') {
        return Err("expected a bare executable name".to_string());
    }
    for dir in dirs {
        let candidate = format!("{}/{}", dir.trim_end_matches('/'), program);
        match resolve(&candidate) {
            Ok((path, meta)) => {
                if meta.is_file() && (meta.mode() & 0o111) != 0 {
                    return Ok(path);
                }
            }
            Err(err) if err.is_not_found() => continue,
            Err(err) => return Err(format!("trusted executable {program:?}: {err}")),
        }
    }
    Err(format!("executable {program:?} not found in trusted PATH"))
}

/// Walks symlinks component by component, checking *all* traversed directories,
/// not merely the final canonical path. A link via a writable intermediate
/// directory must not become trusted just because it currently resolves back
/// into `/usr/bin`. At most [`MAX_SYMLINKS`] symlinks are followed.
pub fn resolve(path: &str) -> Result<(String, Metadata), TrustedPathError> {
    if !path.starts_with('/') || path.contains(':') || path.len() > MAX_PATH_LEN {
        return Err(TrustedPathError::Invalid(format!(
            "must be an absolute path of at most {MAX_PATH_LEN} bytes without ':'"
        )));
    }

    let mut current = "/".to_string();
    let root_meta = fs::symlink_metadata(&current)?;
    if let Err(err) = trusted(&root_meta) {
        return Err(TrustedPathError::Invalid(format!("{current}: {err}")));
    }

    let mut parts: VecDeque<String> = path.split('/').map(ToString::to_string).collect();
    let mut links: usize = 0;

    while let Some(part) = parts.pop_front() {
        match part.as_str() {
            "" | "." => continue,
            ".." => {
                current = match Path::new(&current).parent() {
                    Some(parent) => parent.to_string_lossy().into_owned(),
                    None => "/".to_string(),
                };
                continue;
            }
            _ => {}
        }

        let candidate = if current == "/" {
            format!("/{part}")
        } else {
            format!("{current}/{part}")
        };

        let meta = fs::symlink_metadata(&candidate)?;
        if meta.file_type().is_symlink() {
            links += 1;
            if links > MAX_SYMLINKS {
                return Err(TrustedPathError::Invalid("too many symlinks".to_string()));
            }
            let target = fs::read_link(&candidate)?;
            let target_str = target.to_str().ok_or_else(|| {
                TrustedPathError::Invalid("symlink target is not valid UTF-8".to_string())
            })?;
            if target_str.starts_with('/') {
                current = "/".to_string();
            }
            for seg in target_str.split('/').rev() {
                parts.push_front(seg.to_string());
            }
            continue;
        }

        if !parts.is_empty() && !meta.is_dir() {
            return Err(TrustedPathError::Invalid(format!(
                "{candidate:?} is not a directory"
            )));
        }
        if let Err(err) = trusted(&meta) {
            return Err(TrustedPathError::Invalid(format!("{candidate}: {err}")));
        }
        current = candidate;
    }

    let final_meta = fs::symlink_metadata(&current)?;
    Ok((current, final_meta))
}

fn trusted(meta: &Metadata) -> Result<(), String> {
    check_trusted(meta.uid(), meta.mode())
}

fn check_trusted(uid: u32, mode: u32) -> Result<(), String> {
    // The group bits include the POSIX ACL mask, so an ACL granting write to a
    // named non-root user/group also fails this check on supported Linux systems.
    if uid != 0 || (mode & 0o022) != 0 {
        return Err("must be root-owned and not group/other writable".to_string());
    }
    let file_type = mode & (libc::S_IFMT as u32);
    if file_type != (libc::S_IFDIR as u32) && file_type != (libc::S_IFREG as u32) {
        return Err("must be a regular file or directory".to_string());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn ownership_and_permissions() {
        let s_ifdir = libc::S_IFDIR as u32;
        let s_ifreg = libc::S_IFREG as u32;
        let s_ifchr = libc::S_IFCHR as u32;
        let s_ifblk = libc::S_IFBLK as u32;
        let s_ififo = libc::S_IFIFO as u32;
        let s_ifsock = libc::S_IFSOCK as u32;

        let cases = [
            ("root directory", s_ifdir | 0o755, 0, true),
            ("root executable", s_ifreg | 0o755, 0, true),
            ("root readonly file", s_ifreg | 0o444, 0, true),
            ("user owned readonly", s_ifdir | 0o555, 1000, false),
            ("user owned executable", s_ifreg | 0o555, 1000, false),
            ("group writable or ACL mask", s_ifdir | 0o775, 0, false),
            ("world writable", s_ifreg | 0o777, 0, false),
            ("sticky directory", s_ifdir | 0o1777, 0, false),
            ("char device", s_ifchr | 0o755, 0, false),
            ("block device", s_ifblk | 0o755, 0, false),
            ("fifo", s_ififo | 0o755, 0, false),
            ("socket", s_ifsock | 0o755, 0, false),
        ];

        for (name, mode, uid, allowed) in cases {
            let res = check_trusted(uid, mode);
            assert_eq!(res.is_ok(), allowed, "case {name}: res={res:?}");
        }
    }

    #[test]
    fn path_validation_and_safe_symlinks() {
        let too_many: Vec<String> = (0..=MAX_DIRS).map(|_| "/usr/bin".to_string()).collect();
        let long_path = format!("/{}", "a".repeat(MAX_PATH_LEN));

        let invalid_lists: Vec<Vec<String>> = vec![
            vec![],
            vec![".".to_string()],
            vec!["bin".to_string()],
            vec!["/usr/bin:/bin".to_string()],
            vec![long_path],
            vec!["/bin/sh".to_string()], // file, not a directory
            too_many,
        ];
        for dirs in &invalid_lists {
            assert!(validate(Some(dirs)).is_err(), "accepted {dirs:?}");
        }

        assert!(validate(None).is_ok());

        let valid_dirs = vec!["/usr/bin".to_string(), "/bin".to_string()];
        assert!(validate(Some(&valid_dirs)).is_ok());

        let path = look_path("sh", &["/bin".to_string()]).expect("sh should resolve in /bin");
        let want = fs::canonicalize("/bin/sh").expect("canonicalize /bin/sh");
        assert_eq!(path, want.to_string_lossy());

        assert!(
            look_path("../sh", &["/bin".to_string()]).is_err(),
            "relative executable accepted"
        );
        assert!(
            look_path("", &["/bin".to_string()]).is_err(),
            "empty executable accepted"
        );
        assert!(
            look_path("/bin/sh", &["/bin".to_string()]).is_err(),
            "absolute executable accepted"
        );
        assert!(
            look_path(".", &["/bin".to_string()]).is_err(),
            "dot executable accepted"
        );
        assert!(
            look_path("..", &["/bin".to_string()]).is_err(),
            "dotdot executable accepted"
        );
    }

    #[test]
    fn writable_symlink_route_rejected_even_with_safe_target() {
        let dir = tempfile::tempdir().expect("tempdir");
        let link = dir.path().join("safe-looking");
        symlink("/usr/bin", &link).expect("symlink");
        let link_str = link.to_string_lossy().into_owned();

        let err = validate(Some(std::slice::from_ref(&link_str)))
            .expect_err("untrusted route to trusted directory accepted");
        assert!(
            err.contains("writable"),
            "expected writable error, got: {err}"
        );

        assert!(
            look_path("sh", std::slice::from_ref(&link_str)).is_err(),
            "untrusted executable route accepted"
        );
    }

    #[test]
    fn look_path_fails_fast_on_untrusted_before_later_trusted_dir() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dir_str = dir.path().to_string_lossy().into_owned();
        let err = look_path("sh", &[dir_str, "/bin".to_string()])
            .expect_err("must fail immediately on untrusted dir, not fall through");
        assert!(
            err.contains("writable"),
            "expected writable error, got: {err}"
        );
    }

    #[test]
    fn missing_and_non_executable_candidates() {
        assert!(
            look_path("minicrond-deliberately-missing", &["/usr/bin".to_string()]).is_err(),
            "missing executable accepted"
        );
        assert!(
            look_path("passwd", &["/etc".to_string()]).is_err(),
            "non-executable accepted"
        );
        // Continues past NotFound in first trusted dir to find executable in second.
        let path = look_path("sh", &["/etc".to_string(), "/bin".to_string()])
            .expect("should continue past NotFound in /etc to find sh in /bin");
        let want = fs::canonicalize("/bin/sh").expect("canonicalize /bin/sh");
        assert_eq!(path, want.to_string_lossy());
    }

    #[test]
    fn resolve_edge_cases() {
        // Trailing slash on a regular file is rejected as not a directory.
        let err = resolve("/bin/sh/").expect_err("trailing slash on file accepted");
        assert!(err.to_string().contains("not a directory"), "err={err}");

        // Trailing slash on a directory succeeds.
        let (resolved, meta) = resolve("/usr/bin/").expect("/usr/bin/ should resolve");
        assert_eq!(resolved, "/usr/bin");
        assert!(meta.is_dir());

        // Dot and dotdot traversal stays within trusted dirs.
        let (resolved, meta) = resolve("/usr/./bin/../bin").expect("dot/dotdot should resolve");
        assert_eq!(resolved, "/usr/bin");
        assert!(meta.is_dir());

        // Root itself resolves and is a directory.
        let (resolved, meta) = resolve("/").expect("/ should resolve");
        assert_eq!(resolved, "/");
        assert!(meta.is_dir());

        // Dotdot above root clamps at root.
        let (resolved, _) = resolve("/../../usr/bin").expect("root clamp should resolve");
        assert_eq!(resolved, "/usr/bin");

        // Missing file inside trusted directory yields NotFound Io error.
        let err = resolve("/usr/bin/minicrond-deliberately-missing")
            .expect_err("missing path should fail");
        assert!(err.is_not_found(), "expected NotFound, got: {err:?}");
    }
}
