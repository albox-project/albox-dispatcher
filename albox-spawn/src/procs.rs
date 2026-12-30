//! Live app table and the stop logic, over an injected OS so the timing and
//! reaping rules are host-testable without root or real processes.

use std::time::Duration;

/// Grace between SIGTERM and SIGKILL for stop requests.
pub const STOP_GRACE: Duration = Duration::from_secs(2);
/// After SIGKILL, how long a group may stay unreaped before we report failure.
pub const KILL_WAIT: Duration = Duration::from_secs(5);
const POLL: Duration = Duration::from_millis(20);

/// Debug sink name: `/run/albox-debug/spawn.log`, written only when it exists.
pub const DEBUG_LOG: &str = "spawn";

/// Fields of a `SPAWN_START` debug line; `pid` is `-` when the start failed.
pub fn start_fields<'a>(
    id: &'a str,
    pid: Option<i32>,
    result: &'a str,
) -> impl FnOnce(&mut String) + 'a {
    move |line| {
        let pid = pid.map_or_else(|| "-".to_owned(), |p| p.to_string());
        line.push_str(&format!(" id={id} pid={pid} result={result}"));
    }
}

/// Fields of a `SPAWN_STOP` debug line; `id` is `*` for stop-all.
pub fn stop_fields<'a>(id: &'a str, result: &'a str) -> impl FnOnce(&mut String) + 'a {
    move |line| line.push_str(&format!(" id={id} result={result}"))
}

/// Fields of a `SPAWN_EXIT` debug line.
pub fn exit_fields(e: &Exited) -> impl FnOnce(&mut String) + '_ {
    move |line| line.push_str(&format!(" id={} pid={} status={}", e.id, e.pid, e.status))
}

/// The few process operations the table needs.
pub trait Os {
    /// Signal the whole process group `pgid` (the app is its own group leader).
    fn killpg(&mut self, pgid: i32, sig: i32);
    /// Non-blocking reap of exactly `pid`. `Some(status)` once it is gone:
    /// the exit code, or `128 + signal` when killed. Never waits for others.
    fn try_reap(&mut self, pid: i32) -> Option<i32>;
    /// Start time (field 22 of `/proc/<pid>/stat`, clock ticks since boot), or `0` if unavailable.
    fn start_time(&mut self, pid: i32) -> u64;
    /// Monotonic time.
    fn now(&mut self) -> Duration;
    fn sleep(&mut self, d: Duration);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveProc {
    pub id: String,
    pub pid: i32,
    pub start_time: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exited {
    pub id: String,
    pub pid: i32,
    pub status: i32,
}

#[derive(Debug)]
struct Slot {
    id: String,
    pid: i32,
    start_time: u64,
}

#[derive(Debug)]
pub struct Procs {
    slots: Vec<Slot>,
    max: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Stuck;

#[derive(Debug, PartialEq, Eq)]
pub struct UnknownId;

impl Procs {
    pub fn new(max: usize) -> Self {
        Procs {
            slots: Vec::new(),
            max,
        }
    }

    pub fn is_full(&self) -> bool {
        self.slots.len() >= self.max
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    pub fn add(&mut self, id: &str, pid: i32, start_time: u64) {
        self.slots.push(Slot {
            id: id.to_owned(),
            pid,
            start_time,
        });
    }

    pub fn has_id(&self, id: &str) -> bool {
        self.slots.iter().any(|s| s.id == id)
    }

    pub fn list(&self) -> Vec<LiveProc> {
        self.slots
            .iter()
            .map(|s| LiveProc {
                id: s.id.clone(),
                pid: s.pid,
                start_time: s.start_time,
            })
            .collect()
    }

    /// Reap every slot that has exited; the slot is freed with the reap.
    pub fn reap(&mut self, os: &mut dyn Os) -> Vec<Exited> {
        self.reap_matching(os, None)
    }

    /// Stop all slots, including those that have not responded to TERM.
    pub fn terminate(
        &mut self,
        os: &mut dyn Os,
        grace: Duration,
        sink: &mut dyn FnMut(Exited),
    ) -> Result<(), Stuck> {
        self.terminate_matching(os, None, grace, sink)
    }

    /// Stop only tracked slots with this exact id. Reap matching leaders before
    /// signalling so an already-exited leader's group cannot be reused.
    pub fn terminate_id(
        &mut self,
        os: &mut dyn Os,
        id: &str,
        sink: &mut dyn FnMut(Exited),
    ) -> Result<Result<(), Stuck>, UnknownId> {
        if !self.slots.iter().any(|s| s.id == id) {
            return Err(UnknownId);
        }
        self.reap_matching(os, Some(id))
            .into_iter()
            .for_each(&mut *sink);
        if !self.slots.iter().any(|s| s.id == id) {
            return Ok(Ok(()));
        }
        Ok(self.terminate_matching(os, Some(id), STOP_GRACE, sink))
    }

    fn reap_matching(&mut self, os: &mut dyn Os, id: Option<&str>) -> Vec<Exited> {
        let mut out = Vec::new();
        self.slots.retain(|s| {
            if id.is_some_and(|id| id != s.id) {
                return true;
            }
            match os.try_reap(s.pid) {
                Some(status) => {
                    let exited = Exited {
                        id: s.id.clone(),
                        pid: s.pid,
                        status,
                    };
                    albox_ipc::debuglog::debug_line(DEBUG_LOG, "SPAWN_EXIT", exit_fields(&exited));
                    out.push(exited);
                    false
                }
                None => true,
            }
        });
        out
    }

    fn terminate_matching(
        &mut self,
        os: &mut dyn Os,
        id: Option<&str>,
        grace: Duration,
        sink: &mut dyn FnMut(Exited),
    ) -> Result<(), Stuck> {
        let start = os.now();
        let mut killed_at = None;
        if grace.is_zero() {
            self.signal_matching(os, id, libc::SIGKILL);
            killed_at = Some(start);
        } else {
            self.signal_matching(os, id, libc::SIGTERM);
        }
        loop {
            self.reap_matching(os, id).into_iter().for_each(&mut *sink);
            if !self.slots.iter().any(|s| id.is_none_or(|id| id == s.id)) {
                return Ok(());
            }
            let now = os.now();
            match killed_at {
                None if now - start >= grace => {
                    self.signal_matching(os, id, libc::SIGKILL);
                    killed_at = Some(now);
                }
                Some(t) if now - t >= KILL_WAIT => return Err(Stuck),
                _ => os.sleep(POLL),
            }
        }
    }

    fn signal_matching(&self, os: &mut dyn Os, id: Option<&str>, sig: i32) {
        for s in &self.slots {
            if id.is_none_or(|id| id == s.id) {
                os.killpg(s.pid, sig);
            }
        }
    }
}

/// The real thing: `kill(-pgid)`, `waitpid(pid, WNOHANG)` on known pids only.
pub struct RealOs {
    t0: std::time::Instant,
}

impl RealOs {
    pub fn new() -> Self {
        RealOs {
            t0: std::time::Instant::now(),
        }
    }
}

impl Os for RealOs {
    fn killpg(&mut self, pgid: i32, sig: i32) {
        if pgid > 1 {
            // SAFETY: plain syscall on an integer id we spawned; pgid > 1 so
            // it can never address "every process" (-1) or init's group.
            unsafe { libc::kill(-pgid, sig) };
        }
    }

    fn try_reap(&mut self, pid: i32) -> Option<i32> {
        // Peek first (WNOWAIT) so the leader stays a zombie, which keeps its
        // pid from being recycled while we kill the rest of its group.
        // SAFETY: `info` is zeroed and only written by the kernel.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        // SAFETY: valid out pointer; WNOHANG never blocks.
        let r = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if r < 0 {
            // Not our child any more (ECHILD): free the slot, no group kill.
            return Some(-1);
        }
        // SAFETY: waitid succeeded; si_pid is valid to read.
        if unsafe { info.si_pid() } == 0 {
            return None;
        }
        // The leader is gone: kill what it left behind. pgid == pid only
        // because `step!(6, setsid())` made the leader a group leader; no pgid
        // is stored. A child that calls setsid/setpgid escapes this (the real
        // fix is cgroups, out of scope). Every leader exit is covered, clean
        // ones too: no table app is meant to daemonize.
        self.killpg(pid, libc::SIGKILL);
        let mut st = 0;
        // SAFETY: `st` is a valid out pointer; the zombie is ours.
        let w = unsafe { libc::waitpid(pid, &mut st, libc::WNOHANG) };
        if w <= 0 {
            Some(-1)
        } else if libc::WIFEXITED(st) {
            Some(libc::WEXITSTATUS(st))
        } else {
            Some(128 + libc::WTERMSIG(st))
        }
    }

    fn start_time(&mut self, pid: i32) -> u64 {
        if pid <= 0 {
            return 0;
        }
        let Ok(text) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            return 0;
        };
        let Some(end) = text.rfind(')') else {
            return 0;
        };
        text[end + 1..]
            .split_whitespace()
            .nth(19)
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0)
    }

    fn now(&mut self) -> Duration {
        self.t0.elapsed()
    }

    fn sleep(&mut self, d: Duration) {
        std::thread::sleep(d);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::collections::HashMap;

    /// Injected process table: each pid dies on the first signal in `dies_on`.
    #[derive(Default)]
    pub struct FakeOs {
        pub clock: Duration,
        pub alive: HashMap<i32, i32>, // pid -> signal that kills it
        pub gone: HashMap<i32, i32>,  // pid -> status, waiting to be reaped
        pub start_times: HashMap<i32, u64>,
        pub sent: Vec<(Duration, i32, i32)>,
    }

    impl FakeOs {
        pub fn app(&mut self, pid: i32, dies_on: i32) {
            self.alive.insert(pid, dies_on);
        }
    }

    impl Os for FakeOs {
        fn killpg(&mut self, pgid: i32, sig: i32) {
            self.sent.push((self.clock, pgid, sig));
            if self.alive.get(&pgid) == Some(&sig) {
                self.alive.remove(&pgid);
                self.gone.insert(pgid, 128 + sig);
            }
        }
        fn try_reap(&mut self, pid: i32) -> Option<i32> {
            self.gone.remove(&pid)
        }
        fn start_time(&mut self, pid: i32) -> u64 {
            self.start_times.get(&pid).copied().unwrap_or(0)
        }
        fn now(&mut self) -> Duration {
            self.clock
        }
        fn sleep(&mut self, d: Duration) {
            self.clock += d;
        }
    }

    #[test]
    fn stop_one_other_survives() {
        let mut os = FakeOs::default();
        os.app(10, libc::SIGKILL);
        os.app(11, libc::SIGKILL);
        let mut p = Procs::new(2);
        p.add("a", 10, 1);
        p.add("launcher", 11, 2);
        let mut seen = Vec::new();
        assert_eq!(
            p.terminate_id(&mut os, "a", &mut |e| seen.push(e)),
            Ok(Ok(()))
        );
        assert_eq!(
            seen,
            [Exited {
                id: "a".into(),
                pid: 10,
                status: 128 + libc::SIGKILL
            }]
        );
        assert_eq!(
            os.sent,
            [
                (Duration::ZERO, 10, libc::SIGTERM),
                (STOP_GRACE, 10, libc::SIGKILL)
            ]
        );
        assert!(os.alive.contains_key(&11));
        assert!(!p.is_full());
    }

    #[test]
    fn stop_unknown_id_refused() {
        let mut os = FakeOs::default();
        os.app(11, libc::SIGTERM);
        let mut p = Procs::new(1);
        p.add("launcher", 11, 2);
        assert_eq!(
            p.terminate_id(&mut os, "missing", &mut |_| panic!("unexpected exit")),
            Err(UnknownId)
        );
        assert!(os.sent.is_empty());
        assert!(p.is_full());
    }

    #[test]
    fn stop_duplicate_and_stuck_slots() {
        let mut os = FakeOs::default();
        os.app(10, libc::SIGTERM);
        os.app(11, 0);
        os.app(12, libc::SIGTERM);
        let mut p = Procs::new(3);
        p.add("a", 10, 1);
        p.add("a", 11, 2);
        p.add("launcher", 12, 3);
        let mut seen = Vec::new();
        assert_eq!(
            p.terminate_id(&mut os, "a", &mut |e| seen.push(e)),
            Ok(Err(Stuck))
        );
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].pid, 10);
        assert!(!p.is_full());
        assert_eq!(
            os.sent.iter().map(|s| s.1).collect::<Vec<_>>(),
            [10, 11, 11]
        );
        assert!(os.clock >= STOP_GRACE + KILL_WAIT);
        assert!(os.alive.contains_key(&12));
        assert_eq!(p.terminate_id(&mut os, "a", &mut |_| {}), Ok(Err(Stuck)));
        assert!(p.slots.iter().any(|s| s.pid == 11));
    }

    #[test]
    fn stop_pre_reaps_only_matching_leaders() {
        let mut os = FakeOs::default();
        os.gone.insert(10, 0);
        os.gone.insert(11, 0);
        let mut p = Procs::new(2);
        p.add("a", 10, 1);
        p.add("b", 11, 2);
        let mut seen = Vec::new();
        assert_eq!(
            p.terminate_id(&mut os, "a", &mut |e| seen.push(e)),
            Ok(Ok(()))
        );
        assert_eq!(seen.len(), 1);
        assert!(os.sent.is_empty());
        assert_eq!(os.gone.get(&11), Some(&0));
        assert_eq!(p.slots.len(), 1);
    }

    #[test]
    fn stop_all_reaps() {
        let mut os = FakeOs::default();
        os.app(10, libc::SIGTERM); // polite
        os.app(11, libc::SIGKILL); // ignores SIGTERM
        os.app(12, libc::SIGKILL);
        let mut p = Procs::new(4);
        p.add("a", 10, 1);
        p.add("b", 11, 2);
        p.add("c", 12, 3);
        let mut seen = Vec::new();
        p.terminate(&mut os, STOP_GRACE, &mut |e| seen.push(e))
            .unwrap();
        assert!(p.is_empty());
        // SIGTERM to all at t=0; SIGKILL only to the two survivors, not before 2 s.
        let term: Vec<_> = os.sent.iter().filter(|s| s.2 == libc::SIGTERM).collect();
        let kill: Vec<_> = os.sent.iter().filter(|s| s.2 == libc::SIGKILL).collect();
        assert_eq!(term.len(), 3);
        assert!(term.iter().all(|s| s.0 == Duration::ZERO));
        assert_eq!(kill.iter().map(|s| s.1).collect::<Vec<_>>(), [11, 12]);
        assert!(kill.iter().all(|s| s.0 >= STOP_GRACE));
        seen.sort_by_key(|e| e.pid);
        assert_eq!(
            seen,
            [
                Exited {
                    id: "a".into(),
                    pid: 10,
                    status: 128 + libc::SIGTERM
                },
                Exited {
                    id: "b".into(),
                    pid: 11,
                    status: 128 + libc::SIGKILL
                },
                Exited {
                    id: "c".into(),
                    pid: 12,
                    status: 128 + libc::SIGKILL
                },
            ]
        );
        println!("STOP_ALL_REAPS PASS");
    }

    #[test]
    fn zero_grace_goes_straight_to_sigkill() {
        let mut os = FakeOs::default();
        os.app(10, libc::SIGKILL);
        let mut p = Procs::new(1);
        p.add("a", 10, 1);
        p.terminate(&mut os, Duration::ZERO, &mut |_| {}).unwrap();
        assert_eq!(os.sent, [(Duration::ZERO, 10, libc::SIGKILL)]);
    }

    #[test]
    fn unkillable_group_is_reported_not_waited_on_forever() {
        let mut os = FakeOs::default();
        os.app(10, 0); // no signal kills it
        let mut p = Procs::new(1);
        p.add("a", 10, 1);
        assert_eq!(p.terminate(&mut os, STOP_GRACE, &mut |_| {}), Err(Stuck));
        assert!(!p.is_empty());
        assert!(os.clock >= STOP_GRACE + KILL_WAIT);
    }

    #[test]
    fn empty_table_returns_at_once() {
        let mut os = FakeOs::default();
        let mut p = Procs::new(1);
        p.terminate(&mut os, STOP_GRACE, &mut |_| {}).unwrap();
        assert!(os.sent.is_empty() && os.clock.is_zero());
    }

    #[test]
    fn reap_frees_slot_and_cap_holds() {
        let mut os = FakeOs::default();
        let mut p = Procs::new(2);
        p.add("a", 10, 1);
        p.add("b", 11, 2);
        assert!(p.is_full());
        os.gone.insert(10, 3);
        let ex = p.reap(&mut os);
        assert_eq!(ex.len(), 1);
        assert_eq!((ex[0].id.as_str(), ex[0].pid, ex[0].status), ("a", 10, 3));
        assert!(!p.is_full());
        assert!(p.reap(&mut os).is_empty());
    }

    #[test]
    fn real_os_start_time_reads_proc_stat_and_rejects_invalid_pid() {
        let mut os = RealOs::new();
        assert_eq!(os.start_time(0), 0);
        assert_eq!(os.start_time(-1), 0);
        let me = std::process::id() as i32;
        assert!(
            os.start_time(me) > 0,
            "expected non-zero start_time for self"
        );
    }

    #[test]
    fn list_and_has_id_report_live_slots() {
        let mut p = Procs::new(2);
        assert!(!p.has_id("a"));
        assert!(p.list().is_empty());
        p.add("a", 10, 42);
        p.add("b", 11, 99);
        assert!(p.has_id("a"));
        assert!(p.has_id("b"));
        assert!(!p.has_id("c"));
        assert_eq!(
            p.list(),
            [
                LiveProc {
                    id: "a".into(),
                    pid: 10,
                    start_time: 42,
                },
                LiveProc {
                    id: "b".into(),
                    pid: 11,
                    start_time: 99,
                },
            ]
        );
    }

    /// A leader that exits leaves a background child in its group: `try_reap`
    /// must kill it.
    #[test]
    fn leader_exit_kills_its_group() {
        use std::io::{BufRead, BufReader};
        use std::os::unix::process::CommandExt;
        use std::process::{Command, Stdio};

        struct Guard(i32);
        impl Drop for Guard {
            fn drop(&mut self) {
                // SAFETY: plain kill of the test's own sleeper / its group.
                unsafe {
                    libc::kill(self.0, libc::SIGKILL);
                    libc::kill(-self.0, libc::SIGKILL);
                }
            }
        }

        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", "sleep 30 & echo $!; exit 0"])
            .stdout(Stdio::piped());
        // SAFETY: setsid is async-signal-safe; makes the shell a group leader.
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                Ok(())
            })
        };
        // The leader is reaped by `RealOs::try_reap`, which is under test.
        #[allow(clippy::zombie_processes)]
        let mut child = cmd.spawn().unwrap();
        let leader = child.id() as i32;
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let sleeper: i32 = line.trim().parse().unwrap();
        let _g = Guard(sleeper);

        let mut os = RealOs::new();
        let mut status = None;
        for _ in 0..500 {
            status = os.try_reap(leader);
            if status.is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(status, Some(0));
        let stat = format!("/proc/{sleeper}/stat");
        let mut dead = false;
        for _ in 0..500 {
            match std::fs::read_to_string(&stat) {
                Err(_) => dead = true,
                Ok(t) => dead = t.rsplit(") ").next().is_some_and(|r| r.starts_with('Z')),
            }
            if dead {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(dead, "sleeper outlived its leader");
    }

    /// Private 0700 dir with a 0600 `{name}.log`, owned by the test uid.
    fn debug_dir(tag: &str, precreate: bool) -> std::path::PathBuf {
        use std::os::unix::fs::PermissionsExt;
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "dbg-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        if precreate {
            let f = dir.join(format!("{tag}.log"));
            std::fs::write(&f, b"").unwrap();
            std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        dir
    }

    #[test]
    fn debug_lines_are_ordered_start_stop_exit() {
        use albox_ipc::debuglog::debug_line_for_uid;
        // SAFETY: geteuid has no preconditions.
        let uid = unsafe { libc::geteuid() };
        let dir = debug_dir("spawn", true);
        let e = Exited {
            id: "a".into(),
            pid: 7,
            status: 143,
        };
        debug_line_for_uid(
            &dir,
            uid,
            uid,
            "spawn",
            "SPAWN_START",
            start_fields("a", Some(7), "ok"),
        );
        debug_line_for_uid(
            &dir,
            uid,
            uid,
            "spawn",
            "SPAWN_STOP",
            stop_fields("a", "ok"),
        );
        debug_line_for_uid(&dir, uid, uid, "spawn", "SPAWN_EXIT", exit_fields(&e));
        let text = std::fs::read_to_string(dir.join("spawn.log")).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3, "{text}");
        assert!(lines[0].starts_with("SPAWN_START id=a pid=7 result=ok t_ms="));
        assert!(lines[1].starts_with("SPAWN_STOP id=a result=ok t_ms="));
        assert!(lines[2].starts_with("SPAWN_EXIT id=a pid=7 status=143 t_ms="));
    }

    #[test]
    fn debug_closure_not_called_when_file_absent() {
        use albox_ipc::debuglog::debug_line_for_uid;
        // SAFETY: geteuid has no preconditions.
        let uid = unsafe { libc::geteuid() };
        let dir = debug_dir("spawn", false);
        let mut called = false;
        debug_line_for_uid(&dir, uid, uid, "spawn", "SPAWN_START", |_| called = true);
        assert!(!called);
        assert!(!dir.join("spawn.log").exists());
    }
}
