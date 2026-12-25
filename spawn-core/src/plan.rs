use std::path::{Path, PathBuf};

use crate::path::{check_path_under, PathError, PathStat};
use crate::request::{AppId, RequestError};
use crate::table::Table;
use crate::target::{resolve_target, Target, TargetError};

/// Fd number the minted Wayland socket must have in the child.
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
    pub args: Vec<String>,
    pub target: Target,
    /// The minted fd must be dup'd to this number; all other fds are closed.
    pub fd: i32,
    /// The complete child environment. Nothing is inherited.
    pub env: Vec<(String, String)>,
}

/// Request payload -> plan, or the first refusal.
pub fn prepare(
    payload: &[u8],
    table: &Table,
    fs: &dyn PathStat,
    lookup: impl FnOnce(&str) -> Option<(u32, u32)>,
) -> Result<SpawnPlan, SpawnError> {
    let id: AppId = AppId::parse(payload).map_err(SpawnError::Request)?;
    let entry = table.get(&id).ok_or(SpawnError::UnknownId)?;
    check_path_under(&entry.path, Path::new(entry.root), fs).map_err(SpawnError::Path)?;
    let target = resolve_target(lookup).map_err(SpawnError::Target)?;
    Ok(SpawnPlan {
        path: entry.path.clone(),
        args: entry.args.clone(),
        target,
        fd: WAYLAND_FD,
        env: vec![("WAYLAND_SOCKET".into(), WAYLAND_FD.to_string())],
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::path::tests::FakeFs;

    const T: &[u8] = b"a\t/usr/apps/a/run\t-x\n";

    #[test]
    fn plan_has_fixed_env_fd_and_user() {
        let t = Table::parse(T).unwrap();
        let p = prepare(b"a", &t, &FakeFs::good(), |_| Some((1000, 1001))).unwrap();
        assert_eq!(p.path, PathBuf::from("/usr/apps/a/run"));
        assert_eq!(p.args, ["-x"]);
        assert_eq!(
            p.target,
            Target {
                uid: 1000,
                gid: 1001
            }
        );
        assert_eq!(p.fd, 3);
        assert_eq!(p.env, [("WAYLAND_SOCKET".to_owned(), "3".to_owned())]);
    }

    #[test]
    fn refusals_in_order() {
        let t = Table::parse(T).unwrap();
        let fs = FakeFs::good();
        let ok = |_: &str| Some((1000, 1000));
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
            prepare(b"a", &t, &fs, |_| Some((0, 0))),
            Err(SpawnError::Target(TargetError::Root))
        );
        assert_eq!(
            prepare(b"a", &t, &fs, |_| None),
            Err(SpawnError::Target(TargetError::Missing))
        );
    }
}
