//! Pure, host-testable decisions for the root `albox-spawn` helper.
//!
//! Nothing here starts a process or listens on a socket. The helper asks this
//! crate "may I run this?" and gets back either a [`SpawnPlan`] or an error.
//! The caller supplies only an app id; everything else comes from the
//! root-owned table, the app's root-owned `app.toml` and fixed constants.

mod env;
mod path;
mod plan;
mod request;
mod table;
mod target;

pub use env::{check_env, manifest_env};
pub use path::{check_path, check_path_under, FileKind, FileMeta, PathError, PathStat, RealStat};
pub use plan::{prepare, SpawnError, SpawnPlan, WAYLAND_FD};
pub use request::{AppId, RequestError, MAX_ID_LEN};
pub use table::{Entry, Table, TableError, APPS_ROOT, INSTALLED_APPS_ROOT, MAX_TABLE_BYTES};
pub use target::{
    system_user, Target, TargetError, UidMap, UidMapError, APP_UID_BASE, APP_UID_MAX,
};
