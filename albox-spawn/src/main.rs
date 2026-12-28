//! albox-spawn: tiny root helper that starts apps for the dispatcher.
//! Started by init, never setuid. See `launch.rs` for the exec path.

mod daemon;
#[cfg(test)]
mod fuzz;
mod launch;
mod procs;

use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

const DEFAULT_SOCKET: &str = "/run/albox-spawn/spawn.sock";
const DEFAULT_TABLE: &str = "/etc/albox-dispatch/spawn.table";
const DEFAULT_INSTALLED_TABLE: &str = "/mnt/data/albox-install/spawn.table";
const DEFAULT_UID_MAP: &str = "/mnt/data/albox-spawn/uids";
/// Account whose uid may talk to the helper.
const CLIENT_USER: &str = "albox-sys";

fn safe_startup_ids(ruid: u32, euid: u32, secure: libc::c_ulong) -> bool {
    ruid == 0 && euid == 0 && secure == 0
}

fn verify_startup() -> Result<(), &'static str> {
    // SAFETY: These queries have no pointer arguments or side effects.
    let (ruid, euid, secure) = unsafe {
        (
            libc::getuid(),
            libc::geteuid(),
            libc::getauxval(libc::AT_SECURE),
        )
    };
    if safe_startup_ids(ruid, euid, secure) {
        Ok(())
    } else {
        Err("must run as real/effective root without AT_SECURE")
    }
}

static STOP: AtomicBool = AtomicBool::new(false);

extern "C" fn on_term(_: libc::c_int) {
    STOP.store(true, Ordering::SeqCst);
}

struct Args {
    socket: PathBuf,
    table: PathBuf,
    installed_table: PathBuf,
    uid_map: PathBuf,
    client_uid: Option<u32>,
}

fn parse_args() -> Result<Args, String> {
    parse_args_from(std::env::args().skip(1))
}

fn parse_args_from<I, S>(args: I) -> Result<Args, String>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut a = Args {
        socket: DEFAULT_SOCKET.into(),
        table: DEFAULT_TABLE.into(),
        installed_table: DEFAULT_INSTALLED_TABLE.into(),
        uid_map: DEFAULT_UID_MAP.into(),
        client_uid: None,
    };
    let mut it = args.into_iter().map(Into::into);
    while let Some(k) = it.next() {
        let v = it.next().ok_or(format!("{k} needs a value"))?;
        match k.as_str() {
            "--socket" => a.socket = v.into(),
            "--table" => a.table = v.into(),
            "--installed-table" => a.installed_table = v.into(),
            "--uid-map" => a.uid_map = v.into(),
            "--client-uid" => a.client_uid = Some(v.parse().map_err(|_| "bad --client-uid")?),
            _ => return Err(format!("unknown option {k}")),
        }
    }
    Ok(a)
}

/// Block SIGCHLD and return a non-blocking signalfd for it.
fn sigchld_fd() -> std::io::Result<OwnedFd> {
    // SAFETY: `set` is initialised by sigemptyset before use; the calls only
    // read it. The returned fd is checked and owned exactly once.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGCHLD);
        if libc::sigprocmask(libc::SIG_BLOCK, &set, std::ptr::null_mut()) < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let fd = libc::signalfd(-1, &set, libc::SFD_NONBLOCK | libc::SFD_CLOEXEC);
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(OwnedFd::from_raw_fd(fd))
    }
}

/// Bind the control socket, mode 0600, owned by the client uid so that only
/// it can connect. The peer-uid check stays the real access control. On any
/// failure after the bind the socket file is removed again.
fn bind_socket(path: &Path, uid: u32) -> std::io::Result<UnixListener> {
    let listener = UnixListener::bind(path)?;
    let owned = (|| {
        let c = std::ffi::CString::new(path.as_os_str().as_bytes())
            .map_err(|_| std::io::Error::from(std::io::ErrorKind::InvalidInput))?;
        // SAFETY: `c` is NUL-terminated; lchown only reads it. lchown so
        // a path swapped for a symlink is never followed.
        let r = unsafe { libc::lchown(c.as_ptr(), uid, u32::MAX) };
        if r < 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(())
        }
    })();
    if let Err(e) = owned {
        let _ = std::fs::remove_file(path);
        return Err(e);
    }
    Ok(listener)
}

fn run() -> Result<(), String> {
    verify_startup().map_err(str::to_owned)?;
    let args = parse_args()?;
    let uid = match args.client_uid {
        Some(u) => u,
        None => {
            spawn_core::system_user(CLIENT_USER)
                .ok_or(format!("no user {CLIENT_USER}"))?
                .0
        }
    };
    if uid == 0 {
        return Err("client uid must not be 0".into());
    }
    // SAFETY: handler only stores to an atomic; no SA_RESTART so poll wakes.
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = on_term as extern "C" fn(libc::c_int) as usize;
        libc::sigemptyset(&mut sa.sa_mask);
        libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
    }
    let sigfd = sigchld_fd().map_err(|e| format!("signalfd: {e}"))?;
    let _ = std::fs::remove_file(&args.socket);
    // No umask restore: nothing else here creates files, and the daemon is
    // still single-threaded.
    // SAFETY: umask cannot fail.
    unsafe { libc::umask(0o177) };
    let listener = bind_socket(&args.socket, uid).map_err(|e| format!("bind: {e}"))?;
    let mut d = daemon::Daemon::new(
        procs::RealOs::new(),
        launch::RealLauncher {
            table: args.table,
            installed_table: args.installed_table,
            uid_map: args.uid_map,
            owner_uid: 0,
            client_uid: uid,
        },
        uid,
    );
    d.run(&listener, &sigfd, &|| STOP.load(Ordering::SeqCst));
    let _ = std::fs::remove_file(&args.socket);
    Ok(())
}

fn main() {
    if let Err(e) = run() {
        eprintln!("albox-spawn: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;

    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!(
            "albox-spawn-{name}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn default_table_path_when_omitted() {
        assert_eq!(DEFAULT_TABLE, "/etc/albox-dispatch/spawn.table");
        assert_eq!(
            parse_args_from(std::iter::empty::<String>()).unwrap().table,
            PathBuf::from("/etc/albox-dispatch/spawn.table")
        );
        assert_eq!(
            parse_args_from(["--table", "/custom/spawn.table"])
                .unwrap()
                .table,
            PathBuf::from("/custom/spawn.table")
        );
    }

    #[test]
    fn startup_guard_rejects_nonroot_and_secure_exec() {
        assert!(safe_startup_ids(0, 0, 0));
        assert!(!safe_startup_ids(1, 0, 0));
        assert!(!safe_startup_ids(0, 1, 0));
        assert!(!safe_startup_ids(0, 0, 1));
    }

    #[test]
    fn socket_is_0600_for_own_uid() {
        let d = dir("sock");
        let p = d.join("s.sock");
        // SAFETY: geteuid cannot fail.
        let me = unsafe { libc::geteuid() };
        // Production sets this before bind; the mode must come from umask.
        let old = unsafe { libc::umask(0o177) };
        let _l = bind_socket(&p, me).unwrap();
        unsafe { libc::umask(old) };
        assert_eq!(std::fs::symlink_metadata(&p).unwrap().mode() & 0o777, 0o600);
        drop(_l);
        let loose = d.join("loose.sock");
        let old = unsafe { libc::umask(0o022) };
        let listener = bind_socket(&loose, me).unwrap();
        unsafe { libc::umask(old) };
        assert_eq!(
            std::fs::symlink_metadata(&loose).unwrap().mode() & 0o777,
            0o755
        );
        drop(listener);
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn socket_owner_is_set_or_socket_removed() {
        let d = dir("own");
        let p = d.join("s.sock");
        // SAFETY: geteuid cannot fail.
        let me = unsafe { libc::geteuid() };
        let r = bind_socket(&p, me + 1);
        if me == 0 {
            let _l = r.unwrap();
            assert_eq!(std::fs::symlink_metadata(&p).unwrap().uid(), me + 1);
        } else {
            assert!(r.is_err(), "lchown to another uid must fail without root");
            assert!(!p.exists(), "failed bind must not leave the socket");
        }
        std::fs::remove_dir_all(&d).unwrap();
    }
}
