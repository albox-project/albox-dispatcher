use std::path::{Path, PathBuf};

use crate::path::{check_path_under, PathError, PathStat};
use crate::request::{AppId, RequestError};
use crate::table::Table;
use crate::target::{Target, TargetError};

/// Fd number the created Wayland socket must have in the child.
pub const WAYLAND_FD: i32 = 3;

#[derive(Debug, PartialEq, Eq)]
pub enum SpawnError {
    Request(RequestError),
    UnknownId,
    Path(PathError),
    Target(TargetError),
}

/// Everything the helper needs to exec, decided without side effects.
#[derive(Debug, PartialEq, Eq)]
pub struct SpawnPlan {
    pub path: PathBuf,
    /// Holds the `app.toml` of the app.
    pub app_dir: PathBuf,
    pub args: Vec<String>,
    pub target: Target,
    /// The created fd must be dup'd to this number; all other fds are closed.
    pub fd: i32,
}

/// Request payload -> plan, or the first refusal.
pub fn prepare(
    payload: &[u8],
    table: &Table,
    fs: &dyn PathStat,
    target: impl FnOnce(&AppId) -> Result<Target, TargetError>,
) -> Result<SpawnPlan, SpawnError> {
    let id: AppId = AppId::parse(payload).map_err(SpawnError::Request)?;
    let entry = table.get(&id).ok_or(SpawnError::UnknownId)?;
    check_path_under(&entry.path, Path::new(entry.root), fs).map_err(SpawnError::Path)?;
    let target = target(&id).map_err(SpawnError::Target)?;
    if target.uid == 0 || target.gid == 0 {
        return Err(SpawnError::Target(TargetError::Root));
    }
    Ok(SpawnPlan {
        path: entry.path.clone(),
        app_dir: Path::new(entry.root).join(id.as_str()),
        args: entry.args.clone(),
        target,
        fd: WAYLAND_FD,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::path::tests::FakeFs;

    const T: &[u8] = b"a\t/usr/apps/a/run\t-x\n";

    #[test]
    fn plan_has_fixed_fd_and_user() {
        let t = Table::parse(T).unwrap();
        let p = prepare(b"a", &t, &FakeFs::good(), |_| {
            Ok(Target {
                uid: 10000,
                gid: 10000,
            })
        })
        .unwrap();
        assert_eq!(p.path, PathBuf::from("/usr/apps/a/run"));
        assert_eq!(p.app_dir, PathBuf::from("/usr/apps/a"));
        assert_eq!(p.args, ["-x"]);
        assert_eq!(
            p.target,
            Target {
                uid: 10000,
                gid: 10000,
            }
        );
        assert_eq!(p.fd, 3);
    }

    #[test]
    fn refusals_in_order() {
        let t = Table::parse(T).unwrap();
        let fs = FakeFs::good();
        let ok = |_: &AppId| {
            Ok(Target {
                uid: 10000,
                gid: 10000,
            })
        };
        assert_eq!(
            prepare(b"a -x", &t, &fs, ok),
            Err(SpawnError::Request(RequestError::BadByte))
        );
        assert_eq!(prepare(b"b", &t, &fs, ok), Err(SpawnError::UnknownId));
        assert!(matches!(
            prepare(b"a", &t, &FakeFs::default(), ok),
            Err(SpawnError::Path(_))
        ));
        assert_eq!(
            prepare(b"a", &t, &fs, |_| Ok(Target { uid: 0, gid: 10000 })),
            Err(SpawnError::Target(TargetError::Root))
        );
        assert_eq!(
            prepare(b"a", &t, &fs, |_| Err(TargetError::Missing)),
            Err(SpawnError::Target(TargetError::Missing))
        );
    }
}
