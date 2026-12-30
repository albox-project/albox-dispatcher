//! The only place that forks and execs an app. Everything is decided before
//! `fork` (spawn-core plan, argv/envp, ids); the child runs a fixed sequence
//! of plain syscalls on pre-built data and never allocates.

use spawn_core::{
    manifest_env, prepare, AppId, SpawnError, SpawnPlan, Table, Target, TargetError, UidMap,
    APPS_ROOT, INSTALLED_APPS_ROOT, WAYLAND_FD,
};
use std::collections::BTreeMap;
use std::ffi::CString;
use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Longest the daemon waits for a child to either exec or report failure.
const EXEC_WAIT: Duration = Duration::from_secs(5);
const NOFILE_LIMIT: u64 = 1024;
/// Per-app process limit; set ALBOX_SPAWN_NPROC_LIMIT at build time (default 64).
const NPROC_LIMIT: u64 = match option_env!("ALBOX_SPAWN_NPROC_LIMIT") {
    Some(v) => match parse_u64(v.as_bytes()) {
        Some(n) if n > 0 => n,
        _ => 64,
    },
    None => 64,
};
const fn parse_u64(s: &[u8]) -> Option<u64> {
    let mut i = 0;
    let mut n = 0u64;
    while i < s.len() {
        let b = s[i];
        if b < b'0' || b > b'9' {
            return None;
        }
        let multiplied = match n.checked_mul(10) {
            Some(x) => x,
            None => return None,
        };
        n = match multiplied.checked_add((b - b'0') as u64) {
            Some(x) => x,
            None => return None,
        };
        i += 1;
    }
    if i == 0 {
        None
    } else {
        Some(n)
    }
}
const APP_UMASK: libc::mode_t = 0o077;
/// Fixed child fd layout: 0/1/2 = /dev/null, 3 = Wayland socket,
/// 4 = exec file, 5 = failure pipe; everything from `FIRST_CLOSED` is closed.
const EXEC_FD: RawFd = 4;
const ERR_FD: RawFd = 5;
const FIRST_CLOSED: libc::c_uint = 6;
/// Staging fds are moved above this before being placed at their fixed number.
const STAGE_MIN: RawFd = 10;

const RESOLVE_NO_MAGICLINKS: u64 = 0x02;
const RESOLVE_NO_SYMLINKS: u64 = 0x04;
const RESOLVE_BENEATH: u64 = 0x08;

#[repr(C)]
struct OpenHow {
    flags: u64,
    mode: u64,
    resolve: u64,
}

/// Why a start was refused or failed; `code` goes to the dispatcher.
#[derive(Debug, PartialEq, Eq)]
pub struct StartError {
    pub code: &'static str,
}

fn err(code: &'static str) -> StartError {
    StartError { code }
}

pub trait Launcher {
    /// Start app `id` with `wayland` as its Wayland socket. Returns its pid
    /// (also its process group id).
    fn start(&mut self, id: &spawn_core::AppId, wayland: OwnedFd) -> Result<i32, StartError>;
}

pub struct RealLauncher {
    pub table: PathBuf,
    /// Written by albox-install. It may be absent, and cannot replace an app of
    /// `table`.
    pub installed_table: PathBuf,
    /// Persisted `app_id -> uid` map.
    pub uid_map: PathBuf,
    /// The only uid that may own the table and the app binaries.
    pub owner_uid: u32,
    pub client_uid: u32,
}

impl Launcher for RealLauncher {
    fn start(&mut self, id: &spawn_core::AppId, wayland: OwnedFd) -> Result<i32, StartError> {
        let uid_map = &self.uid_map;
        let owner_uid = self.owner_uid;
        let client_uid = self.client_uid;
        let plan = prepare_plan(
            &self.table,
            &self.installed_table,
            owner_uid,
            client_uid,
            id,
            &spawn_core::RealStat,
            |app_id| resolve_app_uid(uid_map, app_id, owner_uid, client_uid),
        )?;
        let env = app_env(&plan.app_dir, self.owner_uid)?;
        let exe = open_exe(&plan.path, self.owner_uid).map_err(err)?;
        spawn(&plan, &env, exe, wayland)
    }
}

/// Look up or assign a stable per-app UID/GID persisted at `path`.
fn resolve_app_uid(
    path: &Path,
    id: &AppId,
    owner: u32,
    client_uid: u32,
) -> Result<Target, TargetError> {
    let fail = |msg: &str| {
        eprintln!("albox-spawn: uid map {}: {msg}", path.display());
        TargetError::Missing
    };
    let dir_path = path
        .parent()
        .and_then(cstr)
        .ok_or_else(|| fail("bad parent"))?;
    let name = path
        .file_name()
        .map(Path::new)
        .and_then(cstr)
        .ok_or_else(|| fail("bad file name"))?;
    // SAFETY: `dir_path` is NUL-terminated; the kernel only reads it.
    let dfd = unsafe {
        libc::open(
            dir_path.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if dfd < 0 {
        return Err(fail(&format!(
            "open parent: {}",
            std::io::Error::last_os_error()
        )));
    }
    // SAFETY: open just returned this fd and nothing else owns it.
    let dir = File::from(unsafe { OwnedFd::from_raw_fd(dfd) });
    let dm = dir
        .metadata()
        .map_err(|e| fail(&format!("stat parent: {e}")))?;
    if !dm.is_dir() || dm.uid() != owner || dm.mode() & 0o022 != 0 {
        return Err(fail("unsafe parent dir owner or mode"));
    }

    let mut map = match openat2_raw(
        dir.as_raw_fd(),
        &name,
        libc::O_RDONLY | libc::O_CLOEXEC,
        RESOLVE_NO_SYMLINKS | RESOLVE_BENEATH,
    ) {
        Ok(fd) => {
            let mut f = File::from(fd);
            let m = f.metadata().map_err(|e| fail(&format!("stat file: {e}")))?;
            if !m.is_file() || m.uid() != owner || m.mode() & 0o022 != 0 {
                return Err(fail("unsafe file owner or mode"));
            }
            let mut buf = Vec::new();
            (&mut f)
                .take(spawn_core::MAX_TABLE_BYTES as u64 + 1)
                .read_to_end(&mut buf)
                .map_err(|e| fail(&format!("read file: {e}")))?;
            if buf.len() > spawn_core::MAX_TABLE_BYTES {
                return Err(fail("file exceeds MAX_TABLE_BYTES"));
            }
            UidMap::parse(&buf).map_err(|e| fail(&format!("parse: {e:?}")))?
        }
        Err(libc::ENOENT) => UidMap::default(),
        Err(errno) => return Err(fail(&format!("open file: errno {errno}"))),
    };

    let (target, changed) = map.assign(id, &[0, owner, client_uid]).inspect_err(|e| {
        eprintln!("albox-spawn: uid map {}: assign {e:?}", path.display());
    })?;
    if changed {
        let encoded = map.encode().inspect_err(|e| {
            eprintln!("albox-spawn: uid map {}: encode {e:?}", path.display());
        })?;
        let tmp_name = CString::new(".uids.tmp").expect("static");
        // SAFETY: `tmp_name` is NUL-terminated; `dir` is held open without symlinks.
        let tfd = unsafe {
            libc::openat(
                dir.as_raw_fd(),
                tmp_name.as_ptr(),
                libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                0o600 as libc::c_uint,
            )
        };
        if tfd < 0 {
            return Err(fail(&format!(
                "open tmp: {}",
                std::io::Error::last_os_error()
            )));
        }
        // SAFETY: openat returned a new fd that nothing else owns.
        let mut tmp = File::from(unsafe { OwnedFd::from_raw_fd(tfd) });
        tmp.write_all(&encoded)
            .map_err(|e| fail(&format!("write tmp: {e}")))?;
        tmp.sync_all()
            .map_err(|e| fail(&format!("fsync tmp: {e}")))?;
        drop(tmp);
        // SAFETY: both names are NUL-terminated; `dir` is a valid directory fd.
        if unsafe {
            libc::renameat(
                dir.as_raw_fd(),
                tmp_name.as_ptr(),
                dir.as_raw_fd(),
                name.as_ptr(),
            )
        } < 0
        {
            return Err(fail(&format!(
                "renameat: {}",
                std::io::Error::last_os_error()
            )));
        }
        dir.sync_all()
            .map_err(|e| fail(&format!("fsync dir: {e}")))?;
    }
    Ok(target)
}

fn prepare_plan(
    table_path: &Path,
    installed_path: &Path,
    owner_uid: u32,
    client_uid: u32,
    id: &spawn_core::AppId,
    fs: &dyn spawn_core::PathStat,
    target_for: impl FnOnce(&AppId) -> Result<Target, TargetError>,
) -> Result<SpawnPlan, StartError> {
    let mut table = load_table(table_path, APPS_ROOT, owner_uid).ok_or(err("table_unreadable"))?;
    if table.get(id).is_none() {
        if let Some(installed) = load_table(installed_path, INSTALLED_APPS_ROOT, owner_uid) {
            table = installed;
        }
    }
    let plan = prepare(id.as_str().as_bytes(), &table, fs, target_for).map_err(|e| match e {
        SpawnError::Request(_) => err("bad_request"),
        SpawnError::UnknownId => err("unknown_id"),
        SpawnError::Path(_) => err("path_refused"),
        SpawnError::Target(_) => err("target_refused"),
    })?;
    if plan.target.uid == 0
        || plan.target.gid == 0
        || plan.target.uid == client_uid
        || plan.target.uid == owner_uid
    {
        return Err(err("target_refused"));
    }
    Ok(plan)
}

/// The complete environment of the app: the `[env]` table of its own manifest.
fn app_env(app_dir: &Path, owner: u32) -> Result<BTreeMap<String, String>, StartError> {
    let manifest =
        read_owned(&app_dir.join("app.toml"), owner).ok_or(err("manifest_unreadable"))?;
    manifest_env(&manifest).map_err(|e| {
        eprintln!("albox-spawn: {}/app.toml: {e}", app_dir.display());
        err("bad_manifest")
    })
}

fn load_table(path: &Path, root: &'static str, owner: u32) -> Option<Table> {
    Table::parse_under(&read_owned(path, owner)?, root).ok()
}

/// Read a small root-owned file through fds we hold: open the parent directory without
/// following a symlink, then `openat2` the file inside it with no symlinks.
/// Owner and mode are checked on the directory and file objects held, not on
/// a path that could change between check and read.
fn read_owned(path: &Path, owner: u32) -> Option<Vec<u8>> {
    let dir_path = cstr(path.parent()?)?;
    let name = cstr(Path::new(path.file_name()?))?;
    // SAFETY: `dir_path` is NUL-terminated; the kernel only reads it.
    let dfd = unsafe {
        libc::open(
            dir_path.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if dfd < 0 {
        return None;
    }
    // SAFETY: open just returned this fd and nothing else owns it.
    let dir = File::from(unsafe { OwnedFd::from_raw_fd(dfd) });
    let dm = dir.metadata().ok()?;
    if !dm.is_dir() || dm.uid() != owner || dm.mode() & 0o022 != 0 {
        return None;
    }
    let fd = openat2(
        dir.as_raw_fd(),
        &name,
        libc::O_RDONLY | libc::O_CLOEXEC,
        RESOLVE_NO_SYMLINKS | RESOLVE_BENEATH,
    )
    .ok()?;
    let mut f = File::from(fd);
    let m = f.metadata().ok()?;
    if !m.is_file() || m.uid() != owner || m.mode() & 0o022 != 0 {
        return None;
    }
    let mut buf = Vec::new();
    (&mut f)
        .take(spawn_core::MAX_TABLE_BYTES as u64 + 1)
        .read_to_end(&mut buf)
        .ok()?;
    (buf.len() <= spawn_core::MAX_TABLE_BYTES).then_some(buf)
}

fn cstr(p: &Path) -> Option<CString> {
    CString::new(p.as_os_str().as_bytes()).ok()
}

fn openat2_raw(dir: RawFd, path: &CString, flags: i32, resolve: u64) -> Result<OwnedFd, i32> {
    let how = OpenHow {
        flags: flags as u64,
        mode: 0,
        resolve,
    };
    // SAFETY: `path` is NUL-terminated, `how` is a valid open_how of the size
    // passed; the kernel only reads them.
    let fd = unsafe {
        libc::syscall(
            libc::SYS_openat2,
            dir,
            path.as_ptr(),
            &how as *const OpenHow,
            std::mem::size_of::<OpenHow>(),
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error()
            .raw_os_error()
            .unwrap_or(libc::EIO));
    }
    // SAFETY: the syscall returned a new fd that nothing else owns.
    Ok(unsafe { OwnedFd::from_raw_fd(fd as RawFd) })
}

fn openat2(dir: RawFd, path: &CString, flags: i32, resolve: u64) -> Result<OwnedFd, ()> {
    openat2_raw(dir, path, flags, resolve).map_err(|_| ())
}

/// Open the app binary refusing symlinks and magic links, then re-check the
/// object we actually hold. Exec uses this fd, never the path. BENEATH from
/// "/" confines nothing: the rule on app roots lives in spawn-core only.
fn open_exe(path: &Path, owner: u32) -> Result<OwnedFd, &'static str> {
    let rel = path
        .strip_prefix("/")
        .map_err(|_| "path_refused")
        .and_then(|p| cstr(p).ok_or("path_refused"))?;
    let root = File::open("/").map_err(|_| "path_refused")?;
    let res = RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS | RESOLVE_BENEATH;
    let fd = openat2(
        root.as_raw_fd(),
        &rel,
        libc::O_RDONLY | libc::O_CLOEXEC,
        res,
    )
    .map_err(|_| "path_refused")?;
    let m = File::from(fd.try_clone().map_err(|_| "path_refused")?)
        .metadata()
        .map_err(|_| "path_refused")?;
    let ok = m.is_file() && m.uid() == owner && m.mode() & 0o7022 == 0 && m.mode() & 0o111 != 0;
    if ok {
        Ok(fd)
    } else {
        Err("path_refused")
    }
}

fn cstring(s: &str) -> Option<CString> {
    CString::new(s).ok()
}

/// Why `spawn_inner` failed: before the fork, or a child step byte.
#[derive(Debug, PartialEq, Eq)]
enum Fail {
    Setup(StartError),
    /// The child reported this step (0: no answer within `EXEC_WAIT`).
    Child(u8),
}

fn spawn(
    plan: &SpawnPlan,
    env: &BTreeMap<String, String>,
    exe: OwnedFd,
    wayland: OwnedFd,
) -> Result<i32, StartError> {
    spawn_inner(plan, env, exe, wayland).map_err(|f| match f {
        Fail::Setup(e) => e,
        Fail::Child(0) => {
            eprintln!("albox-spawn: child step 0 failed (no answer)");
            err("spawn_failed")
        }
        Fail::Child(n) => {
            eprintln!("albox-spawn: child step {n} failed");
            err("spawn_failed")
        }
    })
}

fn spawn_inner(
    plan: &SpawnPlan,
    env: &BTreeMap<String, String>,
    exe: OwnedFd,
    wayland: OwnedFd,
) -> Result<i32, Fail> {
    spawn_inner_impl(plan, env, exe, wayland, true)
}

fn spawn_inner_impl(
    plan: &SpawnPlan,
    env: &BTreeMap<String, String>,
    exe: OwnedFd,
    wayland: OwnedFd,
    drop_privs: bool,
) -> Result<i32, Fail> {
    let setup = |c| Fail::Setup(err(c));
    // Everything the child touches is built here, before fork.
    let argv0 = cstr(&plan.path).ok_or(setup("bad_table"))?;
    let mut argv: Vec<CString> = vec![argv0];
    for a in &plan.args {
        argv.push(cstring(a).ok_or(setup("bad_table"))?);
    }
    let envs: Vec<CString> = env
        .iter()
        .map(|(k, v)| cstring(&format!("{k}={v}")))
        .collect::<Option<_>>()
        .ok_or(setup("bad_table"))?;
    let mut argp: Vec<*const libc::c_char> = argv.iter().map(|c| c.as_ptr()).collect();
    argp.push(std::ptr::null());
    let mut envp: Vec<*const libc::c_char> = envs.iter().map(|c| c.as_ptr()).collect();
    envp.push(std::ptr::null());
    let devnull = File::open("/dev/null").map_err(|_| setup("spawn_failed"))?;

    let mut pipefd = [0 as RawFd; 2];
    // SAFETY: pipefd has room for two ints.
    if unsafe { libc::pipe2(pipefd.as_mut_ptr(), libc::O_CLOEXEC) } < 0 {
        return Err(setup("spawn_failed"));
    }
    // SAFETY: pipe2 just created both fds; each is wrapped exactly once.
    let (rd, wr) = unsafe {
        (
            OwnedFd::from_raw_fd(pipefd[0]),
            OwnedFd::from_raw_fd(pipefd[1]),
        )
    };
    let ppid = std::process::id() as libc::pid_t;

    // SAFETY: the daemon is single-threaded, so the child holds no foreign
    // lock; it runs only async-signal-safe syscalls on data built above, and
    // allocates nothing.
    let pid = unsafe { libc::fork() };
    if pid < 0 {
        return Err(setup("spawn_failed"));
    }
    if pid == 0 {
        // SAFETY: we are the forked child; `child` never returns.
        unsafe {
            child(
                plan,
                &argp,
                &envp,
                exe.as_raw_fd(),
                wayland.as_raw_fd(),
                wr.as_raw_fd(),
                devnull.as_raw_fd(),
                ppid,
                drop_privs,
            )
        }
    }
    drop((exe, wayland, wr, devnull));
    match read_failure(&rd) {
        None => Ok(pid),
        Some(n) => {
            // Child failed before exec (or hung): make sure it is gone and reaped.
            // SAFETY: plain syscalls on the child we just forked.
            unsafe {
                libc::kill(pid, libc::SIGKILL);
                libc::waitpid(pid, std::ptr::null_mut(), 0);
            }
            Err(Fail::Child(n))
        }
    }
}

/// `None` when the pipe closed with no data (exec happened); `Some(step)` when
/// the child wrote a failure byte; `Some(0)` when it did not answer in time
/// or the read failed.
fn read_failure(rd: &OwnedFd) -> Option<u8> {
    let mut pfd = libc::pollfd {
        fd: rd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: one valid pollfd.
    let n = unsafe { libc::poll(&mut pfd, 1, EXEC_WAIT.as_millis() as i32) };
    if n <= 0 {
        return Some(0);
    }
    let mut b = [0u8; 1];
    // SAFETY: reading one byte into a one-byte buffer.
    let r = unsafe { libc::read(rd.as_raw_fd(), b.as_mut_ptr().cast(), 1) };
    match r {
        0 => None,
        1 => Some(b[0]),
        _ => Some(0),
    }
}

/// Child side. On any failure writes one byte (the step) to `errfd` and
/// `_exit`s. No allocation, no panics, no unwinding.
///
/// # Safety
/// Call only in the freshly forked child of a single-threaded process, with
/// valid fds and NUL-terminated, null-terminated argv/envp.
#[allow(clippy::too_many_arguments)]
unsafe fn child(
    plan: &SpawnPlan,
    argp: &[*const libc::c_char],
    envp: &[*const libc::c_char],
    exe: RawFd,
    wayland: RawFd,
    errfd: RawFd,
    devnull: RawFd,
    ppid: libc::pid_t,
    drop_privs: bool,
) -> ! {
    // From step 2 on the failure channel is the fixed `ERR_FD`: close_range
    // closes the original `errfd`, so the macro must never name it.
    macro_rules! step {
        ($n:expr, $call:expr) => {
            if $call < 0 {
                let b = $n as u8;
                libc::write(ERR_FD, (&b as *const u8).cast(), 1);
                libc::_exit(127);
            }
        };
    }
    // Stage the fds we keep out of the way, then place them at fixed numbers.
    let w = libc::fcntl(wayland, libc::F_DUPFD_CLOEXEC, STAGE_MIN);
    let x = libc::fcntl(exe, libc::F_DUPFD_CLOEXEC, STAGE_MIN);
    let e = libc::fcntl(errfd, libc::F_DUPFD_CLOEXEC, STAGE_MIN);
    let n = libc::fcntl(devnull, libc::F_DUPFD_CLOEXEC, STAGE_MIN);
    if w < 0 || x < 0 || e < 0 || n < 0 {
        let b = 1u8;
        libc::write(errfd, (&b as *const u8).cast(), 1);
        libc::_exit(127);
    }
    if libc::dup3(e, ERR_FD, libc::O_CLOEXEC) < 0 {
        let b = 1u8;
        libc::write(errfd, (&b as *const u8).cast(), 1);
        libc::_exit(127);
    }
    step!(2, libc::dup3(x, EXEC_FD, libc::O_CLOEXEC));
    step!(3, libc::dup2(n, 0));
    step!(17, libc::dup2(n, 1));
    step!(18, libc::dup2(n, 2));
    // dup2 clears CLOEXEC: this one fd is meant to survive exec.
    step!(4, libc::dup2(w, WAYLAND_FD));
    // Close everything else, including the staging copies.
    if libc::syscall(libc::SYS_close_range, FIRST_CLOSED, libc::c_uint::MAX, 0) < 0 {
        for fd in FIRST_CLOSED as RawFd..4096 {
            libc::close(fd);
        }
    }
    // Signals: default dispositions, empty mask.
    for sig in 1..=64 {
        if sig != libc::SIGKILL && sig != libc::SIGSTOP {
            libc::signal(sig, libc::SIG_DFL);
        }
    }
    let mut set: libc::sigset_t = std::mem::zeroed();
    libc::sigemptyset(&mut set);
    step!(
        5,
        libc::sigprocmask(libc::SIG_SETMASK, &set, std::ptr::null_mut())
    );
    libc::umask(APP_UMASK);
    step!(6, libc::setsid());
    step!(19, libc::chdir(c"/".as_ptr()));
    let nofile = libc::rlimit {
        rlim_cur: NOFILE_LIMIT,
        rlim_max: NOFILE_LIMIT,
    };
    step!(7, libc::setrlimit(libc::RLIMIT_NOFILE, &nofile));
    let nocore = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    step!(8, libc::setrlimit(libc::RLIMIT_CORE, &nocore));
    let nproc = libc::rlimit {
        rlim_cur: NPROC_LIMIT,
        rlim_max: NPROC_LIMIT,
    };
    step!(20, libc::setrlimit(libc::RLIMIT_NPROC, &nproc));
    step!(9, libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0));
    if drop_privs {
        // Drop: groups first, then gid, then uid; all three ids of each.
        step!(10, libc::setgroups(0, std::ptr::null()));
        step!(
            11,
            libc::setresgid(plan.target.gid, plan.target.gid, plan.target.gid)
        );
        step!(
            12,
            libc::setresuid(plan.target.uid, plan.target.uid, plan.target.uid)
        );
        // The drop must be irreversible: regaining root has to fail.
        let mut ru = 0;
        let mut eu = 0;
        let mut su = 0;
        let mut rg = 0;
        let mut eg = 0;
        let mut sg = 0;
        let ng = libc::getgroups(0, std::ptr::null_mut());
        if libc::getresuid(&mut ru, &mut eu, &mut su) < 0
            || libc::getresgid(&mut rg, &mut eg, &mut sg) < 0
            || ru != plan.target.uid
            || eu != plan.target.uid
            || su != plan.target.uid
            || rg != plan.target.gid
            || eg != plan.target.gid
            || sg != plan.target.gid
            || ng != 0
            || libc::setuid(0) == 0
        {
            let b = 13u8;
            libc::write(ERR_FD, (&b as *const u8).cast(), 1);
            libc::_exit(127);
        }
    }
    // Die with the daemon (set after the uid change, which clears it). The
    // getppid check closes the window in which the daemon died already.
    step!(
        14,
        libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0)
    );
    if libc::getppid() != ppid {
        let b = 16u8;
        libc::write(ERR_FD, (&b as *const u8).cast(), 1);
        libc::_exit(127);
    }
    libc::syscall(
        libc::SYS_execveat,
        EXEC_FD,
        c"".as_ptr(),
        argp.as_ptr(),
        envp.as_ptr(),
        libc::AT_EMPTY_PATH,
    );
    let b = 15u8;
    libc::write(ERR_FD, (&b as *const u8).cast(), 1);
    libc::_exit(127)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::os::unix::fs::{symlink, PermissionsExt};
    use std::os::unix::net::UnixStream;

    fn me() -> u32 {
        // SAFETY: geteuid cannot fail.
        unsafe { libc::geteuid() }
    }

    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!(
            "albox-spawn-{name}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o700)).unwrap();
        d
    }

    fn put(p: &Path, body: &[u8], mode: u32) {
        std::fs::write(p, body).unwrap();
        std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    const TABLE: &[u8] = b"a\t/usr/apps/a/run\n";

    #[test]
    fn load_table_accepts_and_refuses() {
        let d = dir("table");
        let t = d.join("spawn.table");
        put(&t, TABLE, 0o600);
        assert_eq!(load_table(&t, APPS_ROOT, me()).map(|t| t.len()), Some(1));

        // Wrong owner: object held is checked against `owner`.
        assert!(load_table(&t, APPS_ROOT, me() + 1).is_none());

        // Group/world writable file.
        for m in [0o620, 0o602] {
            put(&t, TABLE, m);
            assert!(load_table(&t, APPS_ROOT, me()).is_none(), "mode {m:o}");
        }
        put(&t, TABLE, 0o600);

        // Oversize.
        let big = d.join("big.table");
        put(&big, &vec![b'#'; spawn_core::MAX_TABLE_BYTES + 1], 0o600);
        assert!(load_table(&big, APPS_ROOT, me()).is_none());

        // Symlinked file.
        let l = d.join("link.table");
        // Relative target, so only the symlink rule (not BENEATH) can refuse it.
        symlink("spawn.table", &l).unwrap();
        assert!(load_table(&l, APPS_ROOT, me()).is_none());

        // Directory instead of file.
        let sub = d.join("dir.table");
        std::fs::create_dir(&sub).unwrap();
        assert!(load_table(&sub, APPS_ROOT, me()).is_none());

        // Symlinked parent directory.
        let dl = std::env::temp_dir().join(format!("albox-spawn-tl-{}", std::process::id()));
        let _ = std::fs::remove_file(&dl);
        symlink(&d, &dl).unwrap();
        assert!(load_table(&dl.join("spawn.table"), APPS_ROOT, me()).is_none());
        std::fs::remove_file(&dl).unwrap();

        // Group/world writable parent directory.
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o770)).unwrap();
        assert!(load_table(&t, APPS_ROOT, me()).is_none());
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(load_table(&t, APPS_ROOT, me()).is_some());
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn app_env_comes_from_a_safe_manifest() {
        let d = dir("app-env");
        let manifest = d.join("app.toml");
        assert_eq!(app_env(&d, me()), Err(err("manifest_unreadable")));

        put(&manifest, b"id='a'\nname='A'\n", 0o644);
        assert_eq!(app_env(&d, me()), Ok(BTreeMap::new()));

        let env = b"id='a'\n[env]\nLD_LIBRARY_PATH='/opt/apps/a/lib'\n";
        put(&manifest, env, 0o644);
        let want = [("LD_LIBRARY_PATH".into(), "/opt/apps/a/lib".into())];
        assert_eq!(app_env(&d, me()), Ok(BTreeMap::from(want)));
        assert_eq!(app_env(&d, me() + 1), Err(err("manifest_unreadable")));

        put(&manifest, env, 0o666);
        assert_eq!(app_env(&d, me()), Err(err("manifest_unreadable")));

        put(&manifest, b"[env]\nWAYLAND_SOCKET='4'\n", 0o644);
        assert_eq!(app_env(&d, me()), Err(err("bad_manifest")));
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn open_exe_accepts_and_refuses() {
        // Assumes TMPDIR crosses no symlink (/tmp on this host).
        let d = dir("exe");
        let x = d.join("x");
        put(&x, b"#!/bin/true\n", 0o755);
        assert!(open_exe(&x, me()).is_ok());
        assert!(open_exe(&x, me() + 1).is_err(), "wrong owner");

        let l = d.join("l");
        symlink(&x, &l).unwrap();
        assert!(open_exe(&l, me()).is_err(), "symlink");

        let sd = d.join("sd");
        symlink(&d, &sd).unwrap();
        assert!(
            open_exe(&sd.join("x"), me()).is_err(),
            "intermediate symlink"
        );

        for (m, what) in [
            (0o757, "world-writable"),
            (0o4755, "setuid"),
            (0o644, "no exec"),
        ] {
            let p = d.join(format!("m{m:o}"));
            put(&p, b"x", m);
            assert!(open_exe(&p, me()).is_err(), "{what}");
        }
        assert!(open_exe(&d, me()).is_err(), "directory");
        std::fs::remove_dir_all(&d).unwrap();
    }

    struct TestFs;
    impl spawn_core::PathStat for TestFs {
        fn lstat(&self, path: &Path) -> std::io::Result<spawn_core::FileMeta> {
            let kind = if path.ends_with("run") {
                spawn_core::FileKind::File
            } else {
                spawn_core::FileKind::Dir
            };
            Ok(spawn_core::FileMeta {
                kind,
                uid: 0,
                mode: 0o755,
            })
        }
    }

    #[test]
    fn prepare_plan_refuses_zero_owner_and_client_uid() {
        let d = dir("prepare-plan");
        let table_path = d.join("spawn.table");
        put(&table_path, TABLE, 0o600);
        let none = d.join("none");
        let id = spawn_core::AppId::parse(b"a").unwrap();
        let owner = me();
        let client = owner + 1;
        for bad in [0, owner, client] {
            assert_eq!(
                prepare_plan(&table_path, &none, owner, client, &id, &TestFs, |_| {
                    Ok(Target { uid: bad, gid: bad })
                }),
                Err(err("target_refused")),
                "bad uid {bad}"
            );
        }
        assert!(
            prepare_plan(&table_path, &none, owner, client, &id, &TestFs, |_| {
                Ok(Target {
                    uid: 10000,
                    gid: 10000,
                })
            })
            .is_ok()
        );
        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn resolve_app_uid_persists_and_refuses_unsafe() {
        let d = dir("uid-map");
        let map_path = d.join("uids");
        let a = AppId::parse(b"app-a").unwrap();
        let b = AppId::parse(b"app-b").unwrap();
        let t1 = resolve_app_uid(&map_path, &a, me(), me() + 1).unwrap();
        assert_eq!(
            t1,
            Target {
                uid: 10000,
                gid: 10000
            }
        );
        // Same app returns same UID after reload.
        assert_eq!(resolve_app_uid(&map_path, &a, me(), me() + 1).unwrap(), t1);
        let t2 = resolve_app_uid(&map_path, &b, me(), me() + 1).unwrap();
        assert_eq!(
            t2,
            Target {
                uid: 10001,
                gid: 10001
            }
        );
        // Wrong owner refused.
        assert!(resolve_app_uid(&map_path, &a, me() + 1, me() + 2).is_err());
        // Group/world-writable file refused.
        std::fs::set_permissions(&map_path, std::fs::Permissions::from_mode(0o660)).unwrap();
        assert!(resolve_app_uid(&map_path, &a, me(), me() + 1).is_err());
        std::fs::set_permissions(&map_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        // Symlinked file refused.
        let link = d.join("link");
        symlink("uids", &link).unwrap();
        assert!(resolve_app_uid(&link, &a, me(), me() + 1).is_err());
        // Symlinked dir refused.
        let dlink = std::env::temp_dir().join(format!("albox-spawn-udl-{}", std::process::id()));
        let _ = std::fs::remove_file(&dlink);
        symlink(&d, &dlink).unwrap();
        assert!(resolve_app_uid(&dlink.join("uids"), &a, me(), me() + 1).is_err());
        std::fs::remove_file(&dlink).unwrap();
        // Group/world-writable parent dir refused.
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o770)).unwrap();
        assert!(resolve_app_uid(&map_path, &a, me(), me() + 1).is_err());
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o700)).unwrap();
        // Existing entry matching client_uid refused.
        assert!(resolve_app_uid(&map_path, &a, me(), 10000).is_err());
        if me() == 0 {
            let c_dir = cstr(&d).unwrap();
            let c_file = cstr(&map_path).unwrap();
            // Parent owned by 0, file owned by 1000 -> must fail file owner check.
            assert_eq!(unsafe { libc::chown(c_file.as_ptr(), 1000, 1000) }, 0);
            assert!(resolve_app_uid(&map_path, &a, 0, 1501).is_err());
            assert_eq!(unsafe { libc::chown(c_file.as_ptr(), 0, 0) }, 0);
            // File owned by 0, parent owned by 1000 -> must fail parent owner check.
            assert_eq!(unsafe { libc::chown(c_dir.as_ptr(), 1000, 1000) }, 0);
            assert!(resolve_app_uid(&map_path, &a, 0, 1501).is_err());
            assert_eq!(unsafe { libc::chown(c_dir.as_ptr(), 0, 0) }, 0);
        }
        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn nproc_probe_noop() {
        let Ok(mode) = std::env::var("ALBOX_SPAWN_NPROC_PROBE_MODE") else {
            return;
        };
        let uid = unsafe { libc::geteuid() };
        let pid = unsafe { libc::getpid() };
        let msg = if mode == "saturate" {
            let mut forked = 0u32;
            let mut children = Vec::new();
            for _ in 0..128 {
                let c = unsafe { libc::fork() };
                if c == 0 {
                    unsafe {
                        libc::pause();
                        libc::_exit(0);
                    }
                } else if c > 0 {
                    forked += 1;
                    children.push(c);
                } else {
                    break;
                }
            }
            format!("pid={pid} uid={uid} forked={forked}\n")
        } else {
            let c = unsafe { libc::fork() };
            if c == 0 {
                unsafe { libc::_exit(0) };
            } else if c > 0 {
                let mut st = 0;
                unsafe { libc::waitpid(c, &mut st, 0) };
                let kill_rc = std::env::var("ALBOX_SPAWN_NPROC_PEER_PID")
                    .ok()
                    .and_then(|s| s.parse::<i32>().ok())
                    .map(|p| unsafe {
                        if libc::kill(p, 0) < 0 {
                            *libc::__errno_location()
                        } else {
                            0
                        }
                    })
                    .unwrap_or(-1);
                format!("fork=ok uid={uid} kill_errno={kill_rc}\n")
            } else {
                let e = unsafe { *libc::__errno_location() };
                format!("fork=err errno={e} uid={uid}\n")
            }
        };
        let b = msg.as_bytes();
        unsafe { libc::write(spawn_core::WAYLAND_FD, b.as_ptr().cast(), b.len()) };
        if mode == "saturate" {
            unsafe { libc::pause() };
        }
    }

    #[test]
    #[ignore = "requires unprivileged userns (unshare --user --map-auto --map-root-user)"]
    fn isolated_apps_do_not_exhaust_nproc() {
        assert_eq!(
            me(),
            0,
            "run under unshare --user --map-auto --map-root-user"
        );
        let d = dir("nproc-iso");
        let map_path = d.join("uids");
        let app_a = AppId::parse(b"app-a").unwrap();
        let app_b = AppId::parse(b"app-b").unwrap();
        let target_a = resolve_app_uid(&map_path, &app_a, 0, 1501).unwrap();
        let target_a_again = resolve_app_uid(&map_path, &app_a, 0, 1501).unwrap();
        let target_b = resolve_app_uid(&map_path, &app_b, 0, 1501).unwrap();
        assert_eq!(target_a, target_a_again);
        assert_ne!(target_a.uid, target_b.uid);

        let binary = std::env::current_exe().unwrap();
        let launch_probe = |target: spawn_core::Target, mode: &str, peer: Option<i32>| {
            let plan = SpawnPlan {
                path: binary.clone(),
                app_dir: PathBuf::new(),
                args: vec!["--exact".into(), "launch::tests::nproc_probe_noop".into()],
                target,
                fd: spawn_core::WAYLAND_FD,
            };
            let mut env = BTreeMap::from([
                ("WAYLAND_SOCKET".into(), "3".into()),
                ("ALBOX_SPAWN_NPROC_PROBE_MODE".into(), mode.into()),
            ]);
            if let Some(p) = peer {
                env.insert("ALBOX_SPAWN_NPROC_PEER_PID".into(), p.to_string());
            }
            let exe = OwnedFd::from(File::open(&binary).unwrap());
            let (parent, child_socket) = UnixStream::pair().unwrap();
            let pid = spawn_inner_impl(&plan, &env, exe, child_socket.into(), true).unwrap();
            (pid, parent)
        };

        struct KillGroup(i32);
        impl Drop for KillGroup {
            fn drop(&mut self) {
                unsafe {
                    libc::kill(-self.0, libc::SIGKILL);
                    let mut st = 0;
                    libc::waitpid(self.0, &mut st, 0);
                }
            }
        }

        let (pid_a, mut rd_a) = launch_probe(target_a, "saturate", None);
        let _guard_a = KillGroup(pid_a);
        let mut line_a = String::new();
        std::io::BufRead::read_line(&mut std::io::BufReader::new(&mut rd_a), &mut line_a).unwrap();
        assert!(
            line_a.contains(&format!("uid={}", target_a.uid)),
            "app-a: {line_a}"
        );

        // Negative control: same app_id/UID hits EAGAIN (errno 11).
        let (pid_a2, mut rd_a2) = launch_probe(target_a_again, "try", None);
        let mut out_a2 = String::new();
        rd_a2.read_to_string(&mut out_a2).unwrap();
        let mut st = 0;
        unsafe { libc::waitpid(pid_a2, &mut st, 0) };
        assert!(
            out_a2.contains("fork=err errno=11"),
            "expected EAGAIN for same UID, got: {out_a2}"
        );

        // Isolated app-b succeeds at fork and gets EPERM (errno 1) signaling app-a.
        let (pid_b, mut rd_b) = launch_probe(target_b, "try", Some(pid_a));
        let mut out_b = String::new();
        rd_b.read_to_string(&mut out_b).unwrap();
        unsafe { libc::waitpid(pid_b, &mut st, 0) };
        assert!(
            out_b.contains("fork=ok") && out_b.contains("kill_errno=1"),
            "expected fork=ok and kill_errno=1 for isolated app-b, got: {out_b}"
        );

        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn unknown_or_refused_id_leaves_uid_map_unchanged() {
        let d = dir("uid-map-unchanged");
        let table_path = d.join("spawn.table");
        put(&table_path, TABLE, 0o600);
        let none = d.join("none");
        let map_path = d.join("uids");
        let mut called = false;
        let unknown = AppId::parse(b"missing").unwrap();
        assert_eq!(
            prepare_plan(
                &table_path,
                &none,
                me(),
                me() + 1,
                &unknown,
                &TestFs,
                |_| {
                    called = true;
                    resolve_app_uid(&map_path, &unknown, me(), me() + 1)
                }
            ),
            Err(err("unknown_id"))
        );
        assert!(!called);
        assert!(!map_path.exists());

        struct BadFs;
        impl spawn_core::PathStat for BadFs {
            fn lstat(&self, _path: &Path) -> std::io::Result<spawn_core::FileMeta> {
                Err(std::io::Error::from_raw_os_error(libc::ENOENT))
            }
        }
        let a = AppId::parse(b"a").unwrap();
        assert_eq!(
            prepare_plan(&table_path, &none, me(), me() + 1, &a, &BadFs, |_| {
                called = true;
                resolve_app_uid(&map_path, &a, me(), me() + 1)
            }),
            Err(err("path_refused"))
        );
        assert!(!called);
        assert!(!map_path.exists());
        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn installed_apps_start_but_never_replace_image_apps() {
        let d = dir("installed");
        let image = d.join("spawn.table");
        let installed = d.join("installed.table");
        put(&image, TABLE, 0o600);
        put(
            &installed,
            b"a\t/opt/apps/a/run\nb\t/opt/apps/b/run\n",
            0o600,
        );
        let plan = |id: &[u8]| {
            let id = spawn_core::AppId::parse(id).unwrap();
            prepare_plan(&image, &installed, me(), me() + 1, &id, &TestFs, |_| {
                Ok(Target {
                    uid: me() + 2,
                    gid: me() + 2,
                })
            })
            .map(|plan| plan.path)
        };
        assert_eq!(plan(b"a"), Ok(PathBuf::from("/usr/apps/a/run")));
        assert_eq!(plan(b"b"), Ok(PathBuf::from("/opt/apps/b/run")));
        assert_eq!(plan(b"c"), Err(err("unknown_id")));

        // A table that others can write is ignored.
        put(&installed, b"b\t/opt/apps/b/run\n", 0o622);
        assert_eq!(plan(b"b"), Err(err("unknown_id")));
        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn child_probe_noop() {
        if std::env::var_os("ALBOX_SPAWN_TEST_CHILD_PROBE").is_none() {
            return;
        }
        let cwd = std::env::current_dir().unwrap();
        let mut stdout: libc::stat = unsafe { std::mem::zeroed() };
        let mut stderr: libc::stat = unsafe { std::mem::zeroed() };
        let mut null: libc::stat = unsafe { std::mem::zeroed() };
        assert_eq!(unsafe { libc::fstat(1, &mut stdout) }, 0);
        assert_eq!(unsafe { libc::fstat(2, &mut stderr) }, 0);
        assert_eq!(unsafe { libc::stat(c"/dev/null".as_ptr(), &mut null) }, 0);
        let mut limit: libc::rlimit = unsafe { std::mem::zeroed() };
        assert_eq!(
            unsafe { libc::getrlimit(libc::RLIMIT_NPROC, &mut limit) },
            0
        );
        let output = format!(
            "{} {} {} {} {}",
            cwd.display(),
            stdout.st_rdev,
            stderr.st_rdev,
            null.st_rdev,
            limit.rlim_cur
        );
        let bytes = output.as_bytes();
        assert_eq!(
            unsafe { libc::write(spawn_core::WAYLAND_FD, bytes.as_ptr().cast(), bytes.len()) },
            bytes.len() as isize
        );
    }

    #[test]
    fn child_hardening_behavior() {
        let binary = std::env::current_exe().unwrap();
        let plan = SpawnPlan {
            path: binary.clone(),
            app_dir: PathBuf::new(),
            args: vec!["--exact".into(), "launch::tests::child_probe_noop".into()],
            target: spawn_core::Target {
                uid: me(),
                gid: unsafe { libc::getegid() },
            },
            fd: spawn_core::WAYLAND_FD,
        };
        let env = BTreeMap::from([
            ("WAYLAND_SOCKET".into(), "3".into()),
            ("ALBOX_SPAWN_TEST_CHILD_PROBE".into(), "1".into()),
        ]);
        let exe = OwnedFd::from(File::open(binary).unwrap());
        let (mut parent, child_socket) = UnixStream::pair().unwrap();
        let pid = spawn_inner_impl(&plan, &env, exe, child_socket.into(), false).unwrap();
        let mut output = String::new();
        parent.read_to_string(&mut output).unwrap();
        let mut status = 0;
        assert_eq!(unsafe { libc::waitpid(pid, &mut status, 0) }, pid);
        assert!(
            libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0,
            "child status {status}"
        );
        let fields: Vec<_> = output.split_whitespace().collect();
        assert_eq!(fields[0], "/");
        let null: libc::stat = unsafe {
            let mut s = std::mem::zeroed();
            libc::stat(c"/dev/null".as_ptr(), &mut s);
            s
        };
        assert_eq!(fields[1], null.st_rdev.to_string());
        assert_eq!(fields[2], null.st_rdev.to_string());
        assert_eq!(fields[3], null.st_rdev.to_string());
        assert_eq!(fields[4], NPROC_LIMIT.to_string());
    }

    #[test]
    fn read_failure_none_or_byte() {
        let mut p = [0 as RawFd; 2];
        // SAFETY: two-int array.
        assert_eq!(unsafe { libc::pipe2(p.as_mut_ptr(), libc::O_CLOEXEC) }, 0);
        // SAFETY: fds just created, wrapped once each.
        let (rd, wr) = unsafe { (OwnedFd::from_raw_fd(p[0]), OwnedFd::from_raw_fd(p[1])) };
        drop(wr);
        assert_eq!(read_failure(&rd), None);

        let mut p = [0 as RawFd; 2];
        // SAFETY: as above.
        assert_eq!(unsafe { libc::pipe2(p.as_mut_ptr(), libc::O_CLOEXEC) }, 0);
        // SAFETY: as above.
        let (rd, wr) = unsafe { (OwnedFd::from_raw_fd(p[0]), OwnedFd::from_raw_fd(p[1])) };
        // SAFETY: one byte from a live buffer.
        assert_eq!(
            unsafe { libc::write(wr.as_raw_fd(), [7u8].as_ptr().cast(), 1) },
            1
        );
        assert_eq!(read_failure(&rd), Some(7));
        // The EXEC_WAIT timeout path (Some(0)) is not tested: it takes 5 s.
    }

    /// The child's failure byte must reach the daemon (not a closed fd).
    /// Non-root: setgroups is refused (step 10). Root: the drop works and
    /// execveat of /dev/null fails (step 15).
    #[test]
    fn child_failure_byte_reaches_parent() {
        let plan = SpawnPlan {
            path: PathBuf::from("/dev/null"),
            app_dir: PathBuf::new(),
            args: vec![],
            target: spawn_core::Target {
                uid: 12345,
                gid: 12345,
            },
            fd: WAYLAND_FD,
        };
        let exe = OwnedFd::from(File::open("/dev/null").unwrap());
        let (a, _b) = UnixStream::pair().unwrap();
        let want = if me() == 0 { 15 } else { 10 };
        assert_eq!(
            spawn_inner(&plan, &BTreeMap::new(), exe, OwnedFd::from(a)),
            Err(Fail::Child(want))
        );
    }
}
