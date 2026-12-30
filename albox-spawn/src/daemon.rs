//! Socket, peer check, request dispatch and the poll loop. One dispatcher
//! connection at a time, one request handled to completion at a time, so at
//! most one start is ever in flight.

use crate::launch::{Launcher, StartError};
use crate::procs::{start_fields, stop_fields, Exited, Os, Procs, DEBUG_LOG, STOP_GRACE};
use albox_ipc::debuglog::debug_line;
use albox_ipc::{Connection, Error, Message, Received};
use serde_json::{json, Value};
use spawn_core::AppId;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::net::UnixListener;
use std::time::Duration;

/// Live apps at once.
pub const MAX_APPS: usize = 4;
/// Per-frame I/O deadline on the dispatcher connection.
pub const IO_TIMEOUT: Duration = Duration::from_secs(2);

/// A request after validation, before any side effect.
#[derive(Debug, PartialEq, Eq)]
pub enum Request {
    Spawn(AppId),
    StopAll,
    Stop(AppId),
    List,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Refusal {
    UnknownOp,
    BadRequest,
    /// `spawn` needs exactly one fd; `stop` and `stop_all` need none.
    FdCount,
}

impl Refusal {
    fn code(&self) -> &'static str {
        match self {
            Refusal::UnknownOp => "unknown_op",
            Refusal::BadRequest => "bad_request",
            Refusal::FdCount => "bad_fd",
        }
    }
}

/// `spawn{id}` + one fd, `stop{id}` + no fd, or `stop_all{}` + no fd.
/// Each id payload holds exactly one validated app id and no other key: no
/// command, pid, argument or environment can travel in a request.
pub fn parse_request(msg: &Message, has_fd: bool) -> Result<Request, Refusal> {
    let obj = msg.payload.as_object().ok_or(Refusal::BadRequest);
    match msg.op.as_str() {
        "spawn" => {
            let obj = obj?;
            if obj.len() != 1 {
                return Err(Refusal::BadRequest);
            }
            let id = obj
                .get("id")
                .and_then(Value::as_str)
                .ok_or(Refusal::BadRequest)?;
            let id = AppId::parse(id.as_bytes()).map_err(|_| Refusal::BadRequest)?;
            if !has_fd {
                return Err(Refusal::FdCount);
            }
            Ok(Request::Spawn(id))
        }
        "stop" => {
            let obj = obj?;
            if obj.len() != 1 {
                return Err(Refusal::BadRequest);
            }
            let id = obj
                .get("id")
                .and_then(Value::as_str)
                .ok_or(Refusal::BadRequest)?;
            let id = AppId::parse(id.as_bytes()).map_err(|_| Refusal::BadRequest)?;
            if has_fd {
                return Err(Refusal::FdCount);
            }
            Ok(Request::Stop(id))
        }
        "stop_all" => {
            if !obj?.is_empty() {
                return Err(Refusal::BadRequest);
            }
            if has_fd {
                return Err(Refusal::FdCount);
            }
            Ok(Request::StopAll)
        }
        "list" => {
            if !obj?.is_empty() {
                return Err(Refusal::BadRequest);
            }
            if has_fd {
                return Err(Refusal::FdCount);
            }
            Ok(Request::List)
        }
        _ => Err(Refusal::UnknownOp),
    }
}

/// Only the configured uid may talk to us.
pub fn peer_allowed(peer_uid: u32, allowed_uid: u32) -> bool {
    allowed_uid != 0 && peer_uid == allowed_uid
}

pub struct Daemon<O: Os, L: Launcher> {
    pub os: O,
    pub launcher: L,
    pub procs: Procs,
    pub allowed_uid: u32,
}

impl<O: Os, L: Launcher> Daemon<O, L> {
    pub fn new(os: O, launcher: L, allowed_uid: u32) -> Self {
        Daemon {
            os,
            launcher,
            procs: Procs::new(MAX_APPS),
            allowed_uid,
        }
    }

    /// Serve until `stop` returns true (checked between poll rounds).
    /// `sigchld` is a readable fd that signals "some child changed state".
    pub fn run(&mut self, listener: &UnixListener, sigchld: &OwnedFd, stop: &dyn Fn() -> bool) {
        let mut conn: Option<Connection> = None;
        while !stop() {
            let mut fds = [
                pollfd(listener.as_raw_fd()),
                pollfd(sigchld.as_raw_fd()),
                pollfd(conn.as_ref().map_or(-1, |c| c.stream().as_raw_fd())),
            ];
            // SAFETY: three valid pollfds; a negative fd is ignored by poll.
            let n = unsafe { libc::poll(fds.as_mut_ptr(), 3, 500) };
            if n <= 0 {
                continue;
            }
            if fds[1].revents != 0 {
                drain(sigchld);
                let exited = self.procs.reap(&mut self.os);
                if let Some(c) = &conn {
                    for e in &exited {
                        send_exited(c, e);
                    }
                }
            }
            if fds[0].revents != 0 {
                if let Ok((s, _)) = listener.accept() {
                    match Connection::new(s, IO_TIMEOUT) {
                        Ok(c) if conn.is_none() && peer_allowed(c.peer().uid, self.allowed_uid) => {
                            conn = Some(c)
                        }
                        // Wrong uid, or a second dispatcher: dropped unanswered.
                        _ => {}
                    }
                }
            }
            if fds[2].revents != 0 {
                let alive = conn.as_ref().is_some_and(|c| self.serve_one(c));
                if !alive {
                    conn = None;
                }
            }
        }
        self.on_disconnect();
    }

    /// Dispatcher gone (or daemon stopping): nothing may outlive it.
    fn on_disconnect(&mut self) {
        let _ = self
            .procs
            .terminate(&mut self.os, Duration::ZERO, &mut |_| {});
    }

    /// Handle one request. `false` means drop the connection.
    fn serve_one(&mut self, c: &Connection) -> bool {
        let Received { message, fd } = match c.receive() {
            Ok(r) => r,
            Err(Error::Timeout) | Err(Error::Closed) => return false,
            Err(_) => return false,
        };
        let op = message.op.clone();
        let fd_valid = fd.as_ref().is_none_or(|f| valid_wayland_fd(f.as_raw_fd()));
        let reply = if !fd_valid {
            c.reply_error(message.id, &op, "bad_fd", "expected AF_UNIX stream socket")
        } else {
            match parse_request(&message, fd.is_some()) {
                Err(r) => c.reply_error(message.id, &op, r.code(), "request refused"),
                Ok(Request::Stop(id)) => {
                    match self
                        .procs
                        .terminate_id(&mut self.os, id.as_str(), &mut |e| send_exited(c, &e))
                    {
                        Err(_) => {
                            debug_line(
                                DEBUG_LOG,
                                "SPAWN_STOP",
                                stop_fields(id.as_str(), "unknown_id"),
                            );
                            c.reply_error(message.id, &op, "unknown_id", "app not tracked")
                        }
                        Ok(Err(_)) => {
                            debug_line(DEBUG_LOG, "SPAWN_STOP", stop_fields(id.as_str(), "stuck"));
                            c.reply_error(message.id, &op, "stuck", "a group did not die")
                        }
                        Ok(Ok(())) => {
                            debug_line(DEBUG_LOG, "SPAWN_STOP", stop_fields(id.as_str(), "ok"));
                            c.reply(message.id, &op, json!({}), None)
                        }
                    }
                }
                Ok(Request::StopAll) => match self.stop_all(c) {
                    Ok(()) => {
                        debug_line(DEBUG_LOG, "SPAWN_STOP", stop_fields("*", "ok"));
                        c.reply(message.id, &op, json!({}), None)
                    }
                    Err(()) => {
                        debug_line(DEBUG_LOG, "SPAWN_STOP", stop_fields("*", "stuck"));
                        c.reply_error(message.id, &op, "stuck", "a group did not die")
                    }
                },
                Ok(Request::List) => {
                    let exited = self.procs.reap(&mut self.os);
                    for e in &exited {
                        send_exited(c, e);
                    }
                    let procs: Vec<Value> = self
                        .procs
                        .list()
                        .into_iter()
                        .map(|p| {
                            json!({
                                "id": p.id,
                                "pid": p.pid,
                                "start_time": p.start_time,
                            })
                        })
                        .collect();
                    c.reply(message.id, &op, json!({ "procs": procs }), None)
                }
                Ok(Request::Spawn(id)) => {
                    let exited = self.procs.reap(&mut self.os);
                    for e in &exited {
                        send_exited(c, e);
                    }
                    match self.spawn(&id, fd) {
                        Ok(pid) => {
                            debug_line(
                                DEBUG_LOG,
                                "SPAWN_START",
                                start_fields(id.as_str(), Some(pid), "ok"),
                            );
                            c.reply(
                                message.id,
                                &op,
                                json!({ "id": id.as_str(), "pid": pid }),
                                None,
                            )
                        }
                        Err(e) => {
                            debug_line(
                                DEBUG_LOG,
                                "SPAWN_START",
                                start_fields(id.as_str(), None, e.code),
                            );
                            c.reply_error(message.id, &op, e.code, "start refused")
                        }
                    }
                }
            }
        };
        reply.is_ok()
    }

    fn spawn(&mut self, id: &AppId, fd: Option<OwnedFd>) -> Result<i32, StartError> {
        let fd = fd.ok_or(StartError { code: "bad_fd" })?;
        if self.procs.has_id(id.as_str()) {
            return Err(StartError {
                code: "already_running",
            });
        }
        if self.procs.is_full() {
            return Err(StartError { code: "busy" });
        }
        let pid = self.launcher.start(id, fd)?;
        let start_time = self.os.start_time(pid);
        self.procs.add(id.as_str(), pid, start_time);
        Ok(pid)
    }

    fn stop_all(&mut self, c: &Connection) -> Result<(), ()> {
        self.procs
            .terminate(&mut self.os, STOP_GRACE, &mut |e| send_exited(c, &e))
            .map_err(|_| ())
    }
}

fn valid_wayland_fd(fd: i32) -> bool {
    // SAFETY: fstat/getsockopt write only into initialized local storage.
    unsafe {
        let mut st: libc::stat = std::mem::zeroed();
        if libc::fstat(fd, &mut st) < 0 || (st.st_mode & libc::S_IFMT) != libc::S_IFSOCK {
            return false;
        }
        let mut domain: libc::c_int = 0;
        let mut ty: libc::c_int = 0;
        let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_DOMAIN,
            (&mut domain as *mut libc::c_int).cast(),
            &mut len,
        ) == 0
            && domain == libc::AF_UNIX
            && {
                len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
                libc::getsockopt(
                    fd,
                    libc::SOL_SOCKET,
                    libc::SO_TYPE,
                    (&mut ty as *mut libc::c_int).cast(),
                    &mut len,
                ) == 0
                    && ty == libc::SOCK_STREAM
            }
    }
}

fn send_exited(c: &Connection, e: &Exited) {
    let _ = c.send_event(
        "exited",
        json!({ "id": e.id, "pid": e.pid, "status": e.status }),
    );
}

fn pollfd(fd: i32) -> libc::pollfd {
    libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    }
}

/// Empty a non-blocking signalfd.
fn drain(fd: &OwnedFd) {
    let mut buf = [0u8; 128];
    // SAFETY: reading into a local buffer of the length passed.
    while unsafe { libc::read(fd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) } > 0 {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::procs::tests::FakeOs;
    use albox_ipc::{Client, Kind};
    use std::collections::VecDeque;
    use std::os::fd::AsFd;
    use std::os::unix::net::UnixStream;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    fn req(op: &str, payload: Value) -> Message {
        Message::new(Kind::Request, 1, op, payload)
    }

    #[test]
    fn validates_passed_fd_kind() {
        let (stream, _peer) = UnixStream::pair().unwrap();
        assert!(valid_wayland_fd(stream.as_raw_fd()));
        let (datagram, _peer) = std::os::unix::net::UnixDatagram::pair().unwrap();
        assert!(!valid_wayland_fd(datagram.as_raw_fd()));
        let file = std::fs::File::open("/dev/null").unwrap();
        assert!(!valid_wayland_fd(file.as_raw_fd()));
    }

    #[test]
    fn requests_are_id_only() {
        let id = |s: &str| AppId::parse(s.as_bytes()).unwrap();
        assert_eq!(
            parse_request(&req("spawn", json!({"id":"a"})), true),
            Ok(Request::Spawn(id("a")))
        );
        assert_eq!(
            parse_request(&req("stop", json!({"id":"a"})), false),
            Ok(Request::Stop(id("a")))
        );
        assert_eq!(
            parse_request(&req("stop_all", json!({})), false),
            Ok(Request::StopAll)
        );
        let bad = [
            ("spawn", json!({"id":"a","cmd":"/bin/sh"}), true),
            ("spawn", json!({"id":"a","env":{"X":"1"}}), true),
            ("spawn", json!({"cmd":"/bin/sh"}), true),
            ("spawn", json!({"id":"/bin/sh"}), true),
            ("spawn", json!({"id":"a b"}), true),
            ("spawn", json!({"id":7}), true),
            ("spawn", json!({}), true),
            ("spawn", json!("a"), true),
            ("spawn", json!({"id":"a"}), false),
            ("stop", json!({"id":"a","pid":77}), false),
            ("stop", json!({"id":"a","cmd":"x"}), false),
            ("stop", json!({"id":"/bin/sh"}), false),
            ("stop", json!({"id":"a"}), true),
            ("stop", json!({}), false),
            ("stop_all", json!({"id":"a"}), false),
            ("stop_all", json!({}), true),
            ("run", json!({}), false),
        ];
        for (op, p, fd) in bad {
            assert!(parse_request(&req(op, p.clone()), fd).is_err(), "{op} {p}");
        }
    }

    #[test]
    fn peer_uid_only() {
        assert!(peer_allowed(1001, 1001));
        assert!(!peer_allowed(1002, 1001));
        assert!(!peer_allowed(0, 1001));
        assert!(!peer_allowed(0, 0), "uid 0 is never an allowed client");
    }

    /// Launcher that hands out pids and never forks.
    struct FakeLauncher(VecDeque<i32>);
    impl Launcher for FakeLauncher {
        fn start(&mut self, _: &AppId, _: OwnedFd) -> Result<i32, StartError> {
            self.0.pop_front().ok_or(StartError {
                code: "spawn_failed",
            })
        }
    }

    fn me() -> u32 {
        // SAFETY: getuid cannot fail.
        unsafe { libc::getuid() }
    }

    fn sigfd() -> OwnedFd {
        let (a, _b) = UnixStream::pair().unwrap();
        // Never readable; polling it just times out.
        std::mem::forget(_b);
        a.into()
    }

    /// Serve `daemon` on a temp socket in a thread; returns (path, stop flag, join).
    fn serve(
        mut daemon: Daemon<FakeOs, FakeLauncher>,
    ) -> (
        std::path::PathBuf,
        Arc<AtomicBool>,
        std::thread::JoinHandle<Daemon<FakeOs, FakeLauncher>>,
    ) {
        let dir = std::env::temp_dir().join(format!(
            "albox-spawn-test-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("s.sock");
        let _ = std::fs::remove_file(&path);
        let l = UnixListener::bind(&path).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let st = stop.clone();
        let h = std::thread::spawn(move || {
            let sf = sigfd();
            daemon.run(&l, &sf, &|| st.load(Ordering::SeqCst));
            daemon
        });
        (path, stop, h)
    }

    fn spawn_req(c: &mut Client, payload: Value) -> Received {
        let (fd, _peer) = UnixStream::pair().unwrap();
        c.request_with_fd("spawn", payload, Some(fd.as_fd()))
            .unwrap()
    }

    #[test]
    fn foreign_uid_is_dropped_and_good_uid_is_served() {
        let t = Duration::from_secs(2);
        // Allowed uid is someone else: the connection is closed unanswered.
        let d = Daemon::new(FakeOs::default(), FakeLauncher(VecDeque::new()), me() + 1);
        let (path, stop, h) = serve(d);
        let mut c = Client::connect(&path, t).unwrap();
        assert!(c.request("stop_all", json!({})).is_err());
        stop.store(true, Ordering::SeqCst);
        h.join().unwrap();

        let d = Daemon::new(FakeOs::default(), FakeLauncher(VecDeque::new()), me());
        let (path, stop, h) = serve(d);
        let mut c = Client::connect(&path, t).unwrap();
        let r = c.request("stop_all", json!({})).unwrap();
        assert_eq!(r.message.kind, Kind::Reply);
        let r = spawn_req(&mut c, json!({"id":"a","cmd":"x"}));
        assert_eq!(r.message.kind, Kind::Error);
        stop.store(true, Ordering::SeqCst);
        h.join().unwrap();
    }

    #[test]
    fn disconnect_keeps_groups_alive_and_daemon_exit_kills_them() {
        let t = Duration::from_secs(2);
        let mut os = FakeOs::default();
        os.app(100, libc::SIGKILL);
        os.app(101, libc::SIGKILL);
        os.start_times.insert(100, 111);
        os.start_times.insert(101, 222);
        let d = Daemon::new(os, FakeLauncher(VecDeque::from([100, 101])), me());
        let (path, stop, h) = serve(d);
        let mut c = Client::connect(&path, t).unwrap();
        for id in ["a", "b"] {
            let r = spawn_req(&mut c, json!({"id": id}));
            assert_eq!(r.message.kind, Kind::Reply);
        }
        drop(c);
        std::thread::sleep(Duration::from_millis(700));
        // Reconnect before daemon exit: both groups must still be alive.
        let mut c2 = Client::connect(&path, t).unwrap();
        let list = c2.request("list", json!({})).unwrap();
        assert_eq!(list.message.kind, Kind::Reply);
        assert_eq!(
            list.message.payload,
            json!({
                "procs": [
                    { "id": "a", "pid": 100, "start_time": 111 },
                    { "id": "b", "pid": 101, "start_time": 222 },
                ]
            })
        );
        drop(c2);
        stop.store(true, Ordering::SeqCst);
        let d = h.join().unwrap();
        assert!(d.procs.is_empty());
        let killed: Vec<_> = d.os.sent.iter().map(|s| (s.1, s.2)).collect();
        assert_eq!(
            killed,
            [(100, libc::SIGKILL), (101, libc::SIGKILL)],
            "daemon exit must still kill every group"
        );
    }

    #[test]
    fn stop_socket_validates_and_sends_exit_before_reply() {
        let t = Duration::from_secs(9);
        let mut os = FakeOs::default();
        os.app(100, libc::SIGKILL);
        os.app(101, libc::SIGKILL);
        let d = Daemon::new(os, FakeLauncher(VecDeque::from([100, 101])), me());
        let (path, stop, h) = serve(d);
        let mut c = Client::connect(&path, t).unwrap();
        for id in ["a", "b"] {
            assert_eq!(
                spawn_req(&mut c, json!({"id":id})).message.kind,
                Kind::Reply
            );
        }
        for payload in [
            json!({"id":"a","pid":100}),
            json!({"id":"/bin/sh"}),
            json!({}),
        ] {
            assert_eq!(
                c.request("stop", payload).unwrap().message.kind,
                Kind::Error
            );
        }
        let (fd, _peer) = UnixStream::pair().unwrap();
        assert_eq!(
            c.request_with_fd("stop", json!({"id":"a"}), Some(fd.as_fd()))
                .unwrap()
                .message
                .payload["code"],
            "bad_fd"
        );
        assert_eq!(
            c.request("stop", json!({"id":"missing"}))
                .unwrap()
                .message
                .payload["code"],
            "unknown_id"
        );
        // The simple Client rejects an event before the reply; IpcSpawn's
        // frame-level test below checks buffering on this protocol.
        assert!(c.request("stop", json!({"id":"a"})).is_err());
        drop(c);
        stop.store(true, Ordering::SeqCst);
        let d = h.join().unwrap();
        assert!(d.procs.is_empty());
        assert_eq!(
            d.os.sent.iter().map(|s| (s.1, s.2)).collect::<Vec<_>>(),
            [
                (100, libc::SIGTERM),
                (100, libc::SIGKILL),
                (101, libc::SIGKILL)
            ]
        );
    }

    #[test]
    fn stop_socket_exit_precedes_reply_and_preserves_other_slot() {
        use albox_ipc::{recv_message, send_message, Deadline, MAX_REPLY_LEN, MAX_REQUEST_LEN};
        let mut os = FakeOs::default();
        os.app(100, libc::SIGTERM);
        os.app(101, libc::SIGKILL);
        let mut d = Daemon::new(os, FakeLauncher(VecDeque::new()), me());
        d.procs.add("a", 100, 1);
        d.procs.add("launcher", 101, 2);
        let (path, stop, h) = serve(d);
        let stream = UnixStream::connect(&path).unwrap();
        let t = Duration::from_secs(9);
        send_message(
            &stream,
            req("stop", json!({"id":"a"})),
            MAX_REQUEST_LEN,
            None,
            Deadline::after(t),
        )
        .unwrap();
        let event = recv_message(&stream, MAX_REPLY_LEN, Deadline::after(t)).unwrap();
        assert_eq!(event.message.kind, Kind::Event);
        assert_eq!(event.message.payload["id"], "a");
        let reply = recv_message(&stream, MAX_REPLY_LEN, Deadline::after(t)).unwrap();
        assert_eq!(reply.message.kind, Kind::Reply);
        assert_eq!(reply.message.op, "stop");
        drop(stream);
        stop.store(true, Ordering::SeqCst);
        let d = h.join().unwrap();
        assert_eq!(
            d.os.sent.iter().map(|s| (s.1, s.2)).collect::<Vec<_>>(),
            [(100, libc::SIGTERM), (101, libc::SIGKILL)]
        );
    }

    #[test]
    fn max_apps_is_enforced() {
        let t = Duration::from_secs(2);
        let pids = (200..200 + MAX_APPS as i32 + 1).collect();
        let d = Daemon::new(FakeOs::default(), FakeLauncher(pids), me());
        let (path, stop, h) = serve(d);
        let mut c = Client::connect(&path, t).unwrap();
        for i in 0..MAX_APPS {
            let id = format!("a{i}");
            let r = spawn_req(&mut c, json!({"id": id}));
            assert_eq!(r.message.kind, Kind::Reply);
        }
        let r = spawn_req(&mut c, json!({"id":"extra"}));
        assert_eq!(r.message.kind, Kind::Error);
        assert_eq!(r.message.payload["code"], "busy");
        // Duplicate live id returns already_running even when table is full.
        let r = spawn_req(&mut c, json!({"id":"a0"}));
        assert_eq!(r.message.kind, Kind::Error);
        assert_eq!(r.message.payload["code"], "already_running");
        stop.store(true, Ordering::SeqCst);
        h.join().unwrap();
    }

    #[test]
    fn list_reaps_exited_and_validates_request() {
        use albox_ipc::{recv_message, send_message, Deadline, MAX_REPLY_LEN, MAX_REQUEST_LEN};
        let mut os = FakeOs::default();
        os.gone.insert(100, 0);
        os.app(101, libc::SIGKILL);
        let mut d = Daemon::new(os, FakeLauncher(VecDeque::new()), me());
        d.procs.add("dead", 100, 11);
        d.procs.add("live", 101, 22);
        let (path, stop, h) = serve(d);
        let stream = UnixStream::connect(&path).unwrap();
        let t = Duration::from_secs(2);
        send_message(
            &stream,
            req("list", json!({})),
            MAX_REQUEST_LEN,
            None,
            Deadline::after(t),
        )
        .unwrap();
        let event = recv_message(&stream, MAX_REPLY_LEN, Deadline::after(t)).unwrap();
        assert_eq!(event.message.kind, Kind::Event);
        assert_eq!(event.message.op, "exited");
        assert_eq!(event.message.payload["id"], "dead");
        assert_eq!(event.message.payload["pid"], 100);
        let reply = recv_message(&stream, MAX_REPLY_LEN, Deadline::after(t)).unwrap();
        assert_eq!(reply.message.kind, Kind::Reply);
        assert_eq!(reply.message.op, "list");
        assert_eq!(
            reply.message.payload,
            json!({ "procs": [{ "id": "live", "pid": 101, "start_time": 22 }] })
        );
        // Reject extra fields and fd on list.
        let mut c = Client::from_stream(stream, t);
        assert_eq!(
            c.request("list", json!({"id":"a"}))
                .unwrap()
                .message
                .kind,
            Kind::Error
        );
        let (fd, _peer) = UnixStream::pair().unwrap();
        assert_eq!(
            c.request_with_fd("list", json!({}), Some(fd.as_fd()))
                .unwrap()
                .message
                .payload["code"],
            "bad_fd"
        );
        drop(c);
        stop.store(true, Ordering::SeqCst);
        h.join().unwrap();
    }

    #[test]
    fn spawn_pre_reaps_exited_id_for_relaunch() {
        use albox_ipc::{recv_message, send_message, Deadline, MAX_REPLY_LEN, MAX_REQUEST_LEN};
        let mut os = FakeOs::default();
        os.gone.insert(100, 0);
        os.start_times.insert(101, 555);
        let mut d = Daemon::new(os, FakeLauncher(VecDeque::from([101])), me());
        d.procs.add("a", 100, 444);
        let (path, stop, h) = serve(d);
        let stream = UnixStream::connect(&path).unwrap();
        let t = Duration::from_secs(2);
        let (fd, _peer) = UnixStream::pair().unwrap();
        send_message(
            &stream,
            req("spawn", json!({"id":"a"})),
            MAX_REQUEST_LEN,
            Some(fd.as_fd()),
            Deadline::after(t),
        )
        .unwrap();
        let event = recv_message(&stream, MAX_REPLY_LEN, Deadline::after(t)).unwrap();
        assert_eq!(event.message.kind, Kind::Event);
        assert_eq!(event.message.payload["id"], "a");
        assert_eq!(event.message.payload["pid"], 100);
        let reply = recv_message(&stream, MAX_REPLY_LEN, Deadline::after(t)).unwrap();
        assert_eq!(reply.message.kind, Kind::Reply);
        assert_eq!(reply.message.payload["pid"], 101);
        drop(stream);
        stop.store(true, Ordering::SeqCst);
        h.join().unwrap();
    }
}
