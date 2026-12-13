use std::io;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};

use crate::table::APPS_ROOT;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileKind {
    File,
    Dir,
    Symlink,
    Other,
}

#[derive(Debug, Clone, Copy)]
pub struct FileMeta {
    pub kind: FileKind,
    pub uid: u32,
    /// Permission and special bits (`st_mode & 0o7777`).
    pub mode: u32,
}

/// `lstat` of one path (never follows a final symlink). Injected so tests need
/// no root and no real filesystem.
pub trait PathStat {
    fn lstat(&self, path: &Path) -> io::Result<FileMeta>;
}

pub struct RealStat;

impl PathStat for RealStat {
    fn lstat(&self, path: &Path) -> io::Result<FileMeta> {
        let m = std::fs::symlink_metadata(path)?;
        let t = m.file_type();
        let kind = if t.is_symlink() {
            FileKind::Symlink
        } else if t.is_dir() {
            FileKind::Dir
        } else if t.is_file() {
            FileKind::File
        } else {
            debug_assert!(
                t.is_block_device() || t.is_char_device() || t.is_fifo() || t.is_socket()
            );
            FileKind::Other
        };
        Ok(FileMeta {
            kind,
            uid: m.uid(),
            mode: m.mode() & 0o7777,
        })
    }
}

/// Absolute, no empty, `.` or `..` segment, no trailing slash, no NUL.
/// Works on the raw bytes because `Path::components` silently drops `.`
/// and empty segments.
pub(crate) fn is_normal_abs(path: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let b = path.as_os_str().as_bytes();
    b.first() == Some(&b'/')
        && !b.contains(&0)
        && b[1..]
            .split(|&c| c == b'/')
            .all(|s| !s.is_empty() && s != b"." && s != b"..")
}

#[derive(Debug, PartialEq, Eq)]
pub enum PathError {
    NotUnderApps,
    /// `..`, `.`, relative or otherwise non-normal path.
    NotNormal,
    Stat(PathBuf),
    Symlink(PathBuf),
    NotRoot(PathBuf),
    Writable(PathBuf),
    /// A directory component is not a directory, or the target is not a regular file.
    WrongKind(PathBuf),
    /// Target is not executable or has setuid/setgid/sticky bits.
    BadMode(PathBuf),
}

/// Check `path` and every ancestor from `/` down: lstat only, no symlinks,
/// owned by uid 0, no group/world write. The target must be a regular
/// executable file without special bits.
///
/// This is an early, cheap refusal. The helper must still open the file with
/// `RESOLVE_NO_SYMLINKS` and exec that fd; this check alone is racy.
pub fn check_path(path: &Path, fs: &dyn PathStat) -> Result<(), PathError> {
    check_path_under(path, Path::new(APPS_ROOT), fs)
}

/// Check a path using the trusted-root ownership and mode rules under `root`.
/// Production callers should use [`check_path`], which fixes the root to `/usr/apps`.
pub fn check_path_under(path: &Path, root: &Path, fs: &dyn PathStat) -> Result<(), PathError> {
    if !path.starts_with(root) || path == root {
        return Err(PathError::NotUnderApps);
    }
    if !is_normal_abs(root) || !is_normal_abs(path) {
        return Err(PathError::NotNormal);
    }
    let mut cur = PathBuf::new();
    let last = path.components().count() - 1;
    for (i, c) in path.components().enumerate() {
        cur.push(c);
        let m = fs.lstat(&cur).map_err(|_| PathError::Stat(cur.clone()))?;
        if m.kind == FileKind::Symlink {
            return Err(PathError::Symlink(cur));
        }
        if m.uid != 0 {
            return Err(PathError::NotRoot(cur));
        }
        if m.mode & 0o022 != 0 {
            return Err(PathError::Writable(cur));
        }
        let want = if i == last {
            FileKind::File
        } else {
            FileKind::Dir
        };
        if m.kind != want {
            return Err(PathError::WrongKind(cur));
        }
        if i == last && (m.mode & 0o111 == 0 || m.mode & 0o7000 != 0) {
            return Err(PathError::BadMode(cur));
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::collections::HashMap;

    #[derive(Default)]
    pub struct FakeFs(pub HashMap<PathBuf, FileMeta>);

    impl FakeFs {
        pub fn good() -> Self {
            let mut f = FakeFs::default();
            let d = FileMeta {
                kind: FileKind::Dir,
                uid: 0,
                mode: 0o755,
            };
            for p in ["/", "/usr", "/usr/apps", "/usr/apps/a"] {
                f.0.insert(p.into(), d);
            }
            f.0.insert(
                "/usr/apps/a/run".into(),
                FileMeta {
                    kind: FileKind::File,
                    uid: 0,
                    mode: 0o755,
                },
            );
            f
        }
        fn with(mut self, p: &str, f: impl FnOnce(&mut FileMeta)) -> Self {
            f(self.0.get_mut(Path::new(p)).unwrap());
            self
        }
    }

    impl PathStat for FakeFs {
        fn lstat(&self, p: &Path) -> io::Result<FileMeta> {
            self.0
                .get(p)
                .copied()
                .ok_or_else(|| io::ErrorKind::NotFound.into())
        }
    }

    const P: &str = "/usr/apps/a/run";

    #[test]
    fn path_check() {
        let chk = |fs: &FakeFs, p: &str| check_path(Path::new(p), fs);
        assert_eq!(chk(&FakeFs::good(), P), Ok(()));

        let f = FakeFs::good().with(P, |m| m.uid = 1000);
        assert!(matches!(chk(&f, P), Err(PathError::NotRoot(_))));
        let f = FakeFs::good().with(P, |m| m.mode = 0o775);
        assert!(matches!(chk(&f, P), Err(PathError::Writable(_))));
        let f = FakeFs::good().with(P, |m| m.mode = 0o757);
        assert!(matches!(chk(&f, P), Err(PathError::Writable(_))));
        let f = FakeFs::good().with("/usr/apps/a", |m| m.mode = 0o777);
        assert!(matches!(chk(&f, P), Err(PathError::Writable(_))));
        let f = FakeFs::good().with("/usr/apps/a", |m| m.uid = 1000);
        assert!(matches!(chk(&f, P), Err(PathError::NotRoot(_))));
        let f = FakeFs::good().with("/usr", |m| m.mode = 0o775);
        assert!(matches!(chk(&f, P), Err(PathError::Writable(_))));
        let f = FakeFs::good().with("/usr/apps/a", |m| m.kind = FileKind::Symlink);
        assert!(matches!(chk(&f, P), Err(PathError::Symlink(_))));
        let f = FakeFs::good().with(P, |m| m.kind = FileKind::Symlink);
        assert!(matches!(chk(&f, P), Err(PathError::Symlink(_))));
        let f = FakeFs::good().with(P, |m| m.kind = FileKind::Dir);
        assert!(matches!(chk(&f, P), Err(PathError::WrongKind(_))));
        let f = FakeFs::good().with(P, |m| m.mode = 0o4755);
        assert!(matches!(chk(&f, P), Err(PathError::BadMode(_))));
        let f = FakeFs::good().with(P, |m| m.mode = 0o644);
        assert!(matches!(chk(&f, P), Err(PathError::BadMode(_))));
        assert!(matches!(
            chk(&FakeFs::good(), "/usr/apps/a/missing"),
            Err(PathError::Stat(_))
        ));

        let g = FakeFs::good();
        assert_eq!(chk(&g, "/usr/bin/sh"), Err(PathError::NotUnderApps));
        assert_eq!(chk(&g, "/usr/apps"), Err(PathError::NotUnderApps));
        assert_eq!(chk(&g, "/usr/appsx/a"), Err(PathError::NotUnderApps));
        assert_eq!(chk(&g, "usr/apps/a/run"), Err(PathError::NotUnderApps));
        assert_eq!(chk(&g, "/usr/apps/a/../a/run"), Err(PathError::NotNormal));
        assert_eq!(chk(&g, "/usr/apps/./a/run"), Err(PathError::NotNormal));
        println!("SPAWN_PATH_CHECK PASS");
    }
}
