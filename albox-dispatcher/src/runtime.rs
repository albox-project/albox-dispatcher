//! Launcher startup orchestration and injectable control seams.
use crate::ipc::AppControl;
use crate::Catalog;
use albox_ipc::{
    recv_message, send_message, Client, Connection, Deadline, Error as IpcError, Kind, Message,
    Received, Server, MAX_REPLY_LEN, MAX_REQUEST_LEN,
};
use serde_json::{json, Value};
use spawn_core::AppId;
use std::collections::{HashMap, VecDeque};
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const CONTROL_SOCKET: &str = "/run/albox-compositor/control.sock";
pub const REGISTRY_SOCKET: &str = "/run/albox/registry.sock";
pub const SPAWN_SOCKET: &str = "/run/albox-spawn/spawn.sock";
pub const DISPATCHER_SOCKET: &str = "/run/albox/dispatcher.sock";
pub const REGISTRY_BUDGET: Duration = Duration::from_secs(3);
pub const SPAWN_ACK_TIMEOUT: Duration = Duration::from_secs(30);
const IO_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY_DELAY: Duration = Duration::from_millis(50);
const POLL_TIMEOUT: Duration = Duration::from_millis(50);
const SERVER_TIMEOUT: Duration = Duration::from_secs(2);
pub const LAUNCHER_BACKOFF: [Duration; 3] = [
    Duration::from_millis(250),
    Duration::from_secs(1),
    Duration::from_secs(5),
];
pub const LAUNCHER_FAST_FAILURE_UPTIME: Duration = Duration::from_secs(10);
pub const LAUNCHER_CRASH_WINDOW: Duration = Duration::from_secs(60);
pub const LAUNCHER_CRASH_LIMIT: usize = 3;

/// Injectable peer interfaces keep lifecycle ordering testable without root.
pub trait ControlPeer {
    fn ready(&mut self) -> Result<u64, String>;
    fn poll_ready(&mut self) -> Result<Option<u64>, String> {
        self.ready().map(Some)
    }
    fn mint_client(&mut self, label: &str, kind: &str) -> Result<OwnedFd, String>;
    fn show_error(&mut self, reason: &str) -> Result<(), String>;
    fn clear_error(&mut self) -> Result<(), String>;
}
pub trait RegistryPeer {
    fn launcher_id(&mut self) -> Result<String, String>;
}
impl<T: RegistryPeer + ?Sized> RegistryPeer for Box<T> {
    fn launcher_id(&mut self) -> Result<String, String> {
        (**self).launcher_id()
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exited {
    pub id: AppId,
    pub pid: i32,
    pub status: i32,
}
pub trait SpawnPeer {
    fn stop_all(&mut self) -> Result<(), String>;
    fn spawn(&mut self, id: &AppId, fd: &OwnedFd) -> Result<i32, String>;
    fn poll_exited(&mut self) -> Result<Vec<Exited>, String> {
        Ok(Vec::new())
    }
}

pub struct IpcControl {
    client: Client,
}
impl IpcControl {
    pub fn connect(path: &Path) -> Result<Self, String> {
        Client::connect(path, IO_TIMEOUT)
            .map(|client| Self { client })
            .map_err(|e| e.to_string())
    }
}
impl ControlPeer for IpcControl {
    fn ready(&mut self) -> Result<u64, String> {
        self.read_ready()
    }
    fn poll_ready(&mut self) -> Result<Option<u64>, String> {
        self.client.timeout = POLL_TIMEOUT;
        let result = self.read_ready();
        self.client.timeout = IO_TIMEOUT;
        match result {
            Ok(epoch) => Ok(Some(epoch)),
            Err(e) if e == IpcError::Timeout.to_string() => Ok(None),
            Err(e) => Err(e),
        }
    }
    fn mint_client(&mut self, label: &str, kind: &str) -> Result<OwnedFd, String> {
        let received = self
            .client
            .request("mint_client", json!({"label":label,"kind":kind}))
            .map_err(|e| e.to_string())?;
        if received.message.kind != Kind::Reply {
            return Err(error_code(&received.message));
        }
        received.fd.ok_or_else(|| "missing_client_fd".into())
    }
    fn show_error(&mut self, reason: &str) -> Result<(), String> {
        self.control_request("show_error", json!({"reason":reason}))
    }
    fn clear_error(&mut self) -> Result<(), String> {
        self.control_request("clear_error", json!({}))
    }
}
impl IpcControl {
    fn read_ready(&mut self) -> Result<u64, String> {
        let event = self.client.recv_event().map_err(|e| e.to_string())?.message;
        if event.op != "ready" || event.kind != Kind::Event {
            return Err("control_not_ready".into());
        }
        event
            .payload
            .get("epoch")
            .and_then(Value::as_u64)
            .ok_or_else(|| "bad_ready_epoch".into())
    }
}
impl IpcControl {
    fn control_request(&mut self, op: &str, payload: Value) -> Result<(), String> {
        let received = self
            .client
            .request(op, payload)
            .map_err(|e| e.to_string())?;
        if received.message.kind == Kind::Reply {
            Ok(())
        } else {
            Err(error_code(&received.message))
        }
    }
}

pub struct IpcRegistry {
    path: PathBuf,
}
impl IpcRegistry {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }
}
impl RegistryPeer for IpcRegistry {
    fn launcher_id(&mut self) -> Result<String, String> {
        let mut client = Client::connect(&self.path, IO_TIMEOUT).map_err(|e| e.to_string())?;
        let reply = client
            .request("get", json!({"key":"session.launcher_id"}))
            .map_err(|e| e.to_string())?;
        if reply.message.kind != Kind::Reply {
            return Err(error_code(&reply.message));
        }
        reply
            .message
            .payload
            .get("value")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| "registry_corrupt".into())
    }
}

pub struct IpcSpawn {
    path: PathBuf,
    timeout: Duration,
    connection: Option<Connection>,
    next_id: u64,
    events: VecDeque<Exited>,
}
impl IpcSpawn {
    pub fn new(path: PathBuf, timeout: Duration) -> Self {
        Self {
            path,
            timeout,
            connection: None,
            next_id: 1,
            events: VecDeque::new(),
        }
    }
    fn connect(&mut self) -> Result<&mut Connection, String> {
        if self.connection.is_none() {
            let stream = UnixStream::connect(&self.path).map_err(|e| e.to_string())?;
            self.connection =
                Some(Connection::new(stream, self.timeout).map_err(|e| e.to_string())?);
        }
        Ok(self.connection.as_mut().expect("connection installed"))
    }
    fn request(
        &mut self,
        op: &str,
        payload: Value,
        fd: Option<std::os::fd::BorrowedFd<'_>>,
    ) -> Result<Received, String> {
        let result = self.request_frame(op, payload, fd);
        if result.is_err() {
            self.connection = None;
        }
        result
    }
    fn request_frame(
        &mut self,
        op: &str,
        payload: Value,
        fd: Option<std::os::fd::BorrowedFd<'_>>,
    ) -> Result<Received, String> {
        let id = self.next_id;
        self.next_id += 1;
        let timeout = self.timeout;
        {
            let conn = self.connect()?;
            send_message(
                conn.stream(),
                Message::new(Kind::Request, id, op, payload),
                MAX_REQUEST_LEN,
                fd,
                Deadline::after(timeout),
            )
            .map_err(|e| e.to_string())?;
        }
        loop {
            let received = {
                let conn = self.connection.as_mut().expect("connection installed");
                recv_message(conn.stream(), MAX_REPLY_LEN, Deadline::after(timeout))
                    .map_err(|e| e.to_string())?
            };
            match received.message.kind {
                Kind::Event => self.events.push_back(parse_exited(received)?),
                Kind::Reply | Kind::Error if received.message.id == id => return Ok(received),
                _ => return Err("spawn_protocol_error".into()),
            }
        }
    }
    fn drain_events(&mut self) -> Result<(), String> {
        let Some(conn) = self.connection.as_mut() else {
            return Ok(());
        };
        let fd = conn.stream().as_raw_fd();
        loop {
            let mut pollfd = libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: poll receives one valid descriptor and initialized pollfd.
            let result = unsafe { libc::poll(&mut pollfd, 1, 0) };
            if result < 0 {
                return Err(std::io::Error::last_os_error().to_string());
            }
            if result == 0 {
                break;
            }
            match recv_message(conn.stream(), MAX_REPLY_LEN, Deadline::after(self.timeout)) {
                Ok(received) if received.message.kind == Kind::Event => {
                    self.events.push_back(parse_exited(received)?)
                }
                Ok(_) => return Err("spawn_unexpected_frame".into()),
                Err(e) => return Err(e.to_string()),
            }
        }
        Ok(())
    }
}
fn parse_exited(received: Received) -> Result<Exited, String> {
    let m = received.message;
    if m.kind != Kind::Event || m.id != 0 || m.op != "exited" || m.fd {
        return Err("spawn_protocol_error".into());
    }
    let id = m
        .payload
        .get("id")
        .and_then(Value::as_str)
        .ok_or("bad_exited_event")?;
    let id = AppId::parse(id.as_bytes()).map_err(|_| "bad_exited_event")?;
    let pid = m
        .payload
        .get("pid")
        .and_then(Value::as_i64)
        .and_then(|n| i32::try_from(n).ok())
        .ok_or("bad_exited_event")?;
    let status = m
        .payload
        .get("status")
        .and_then(Value::as_i64)
        .and_then(|n| i32::try_from(n).ok())
        .ok_or("bad_exited_event")?;
    Ok(Exited { id, pid, status })
}

impl SpawnPeer for IpcSpawn {
    fn stop_all(&mut self) -> Result<(), String> {
        let reply = self.request("stop_all", json!({}), None)?;
        if reply.message.kind == Kind::Reply {
            Ok(())
        } else {
            Err(error_code(&reply.message))
        }
    }
    fn spawn(&mut self, id: &AppId, fd: &OwnedFd) -> Result<i32, String> {
        let reply = self.request("spawn", json!({"id":id.as_str()}), Some(fd.as_fd()))?;
        if reply.message.kind != Kind::Reply {
            return Err(error_code(&reply.message));
        }
        reply
            .message
            .payload
            .get("pid")
            .and_then(Value::as_i64)
            .and_then(|n| i32::try_from(n).ok())
            .ok_or_else(|| "spawn_bad_reply".into())
    }
    fn poll_exited(&mut self) -> Result<Vec<Exited>, String> {
        if let Err(error) = self.drain_events() {
            self.connection = None;
            return Err(error);
        }
        Ok(self.events.drain(..).collect())
    }
}

fn error_code(message: &Message) -> String {
    message
        .payload
        .get("code")
        .and_then(Value::as_str)
        .unwrap_or("peer_error")
        .to_owned()
}

/// Drive one ready epoch. Stop-all is always the first spawn-side action.
pub fn start_launcher<C: ControlPeer, R: RegistryPeer + ?Sized, S: SpawnPeer>(
    control: &mut C,
    registry: &mut R,
    spawn: &mut S,
    catalog: &Catalog,
    registry_budget: Duration,
    spawn_timeout: Duration,
) -> Result<AppId, String> {
    spawn.stop_all().map_err(|_| "stop_all_failed".to_owned())?;
    let id_text = registry_id(registry, registry_budget)?;
    let id = AppId::parse(id_text.as_bytes()).map_err(|_| "registry_corrupt".to_owned())?;
    if catalog.find(id.as_str()).is_none() {
        return Err("unknown_launcher_id".into());
    }
    let fd = control
        .mint_client(id.as_str(), "launcher")
        .map_err(|_| "mint_client_failed".to_owned())?;
    let started = Instant::now();
    spawn.spawn(&id, &fd).map_err(|e| {
        if started.elapsed() >= spawn_timeout {
            "spawn_timeout".into()
        } else {
            e
        }
    })?;
    if started.elapsed() > spawn_timeout {
        return Err("spawn_timeout".into());
    }
    control
        .clear_error()
        .map_err(|_| "clear_error_failed".to_owned())?;
    Ok(id)
}
fn registry_id<R: RegistryPeer + ?Sized>(
    registry: &mut R,
    budget: Duration,
) -> Result<String, String> {
    let deadline = Instant::now() + budget;
    loop {
        let last = match registry.launcher_id() {
            Ok(id) => return Ok(id),
            Err(e) => e,
        };
        let now = Instant::now();
        if now >= deadline {
            return Err(
                if last == "registry_missing"
                    || last == "registry_unavailable"
                    || last == "deadline exceeded"
                {
                    "registry_timeout".into()
                } else {
                    last
                },
            );
        }
        std::thread::sleep(RETRY_DELAY.min(deadline - now));
    }
}

#[derive(Debug, Clone)]
struct RunningLauncher {
    id: AppId,
    pid: i32,
    started: Instant,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LauncherFailure {
    RestartAfter(Duration),
    CrashLoop,
}
pub trait Sleeper {
    fn sleep(&mut self, duration: Duration);
}
#[derive(Debug)]
pub struct LauncherSupervisor {
    epoch: Instant,
    fast_failures: VecDeque<Duration>,
    backoff_index: usize,
    disabled: bool,
}
impl Default for LauncherSupervisor {
    fn default() -> Self {
        Self {
            epoch: Instant::now(),
            fast_failures: VecDeque::new(),
            backoff_index: 0,
            disabled: false,
        }
    }
}
impl LauncherSupervisor {
    pub fn on_exit(&mut self, uptime: Duration) -> LauncherFailure {
        self.on_exit_at(self.epoch.elapsed(), uptime)
    }
    pub fn on_exit_at(&mut self, now: Duration, uptime: Duration) -> LauncherFailure {
        if uptime < LAUNCHER_FAST_FAILURE_UPTIME {
            while self
                .fast_failures
                .front()
                .is_some_and(|at| now.saturating_sub(*at) >= LAUNCHER_CRASH_WINDOW)
            {
                self.fast_failures.pop_front();
            }
            self.fast_failures.push_back(now);
        } else {
            self.fast_failures.clear();
            if uptime >= LAUNCHER_CRASH_WINDOW {
                self.backoff_index = 0;
            }
        }
        if self.fast_failures.len() >= LAUNCHER_CRASH_LIMIT {
            self.disabled = true;
            return LauncherFailure::CrashLoop;
        }
        let delay = LAUNCHER_BACKOFF[self.backoff_index.min(LAUNCHER_BACKOFF.len() - 1)];
        self.backoff_index = (self.backoff_index + 1).min(LAUNCHER_BACKOFF.len() - 1);
        LauncherFailure::RestartAfter(delay)
    }
    pub fn enabled(&self) -> bool {
        !self.disabled
    }
    fn now(&self) -> Duration {
        self.epoch.elapsed()
    }
    pub fn wait_for_retry(&self, sleeper: &mut impl Sleeper, delay: Duration) {
        sleeper.sleep(delay);
    }
}

/// Shared dispatcher state: the single compositor connection is never duplicated.
pub struct DispatcherState<C, S> {
    pub catalog: Catalog,
    pub control: Option<C>,
    pub spawn: S,
    pub slots: Vec<AppId>,
    slot_pids: HashMap<AppId, i32>,
    pid_identities: HashMap<i32, PidIdentity>,
    launcher: Option<RunningLauncher>,
    last_launcher_id: Option<AppId>,
    restart_at: Option<Instant>,
    supervisor: LauncherSupervisor,
}
#[derive(Debug, Clone)]
struct PidIdentity {
    app_id: AppId,
    start_time: u64,
}
pub type SharedState<C, S> = Arc<Mutex<DispatcherState<C, S>>>;

fn read_proc_starttime(pid: i32) -> Option<u64> {
    if pid <= 0 {
        return None;
    }
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let close = stat.rfind(')')?;
    stat[close + 1..].split_whitespace().nth(19)?.parse().ok()
}

fn record_pid<C, S>(state: &mut DispatcherState<C, S>, id: &AppId, pid: i32) {
    if let Some(start_time) = read_proc_starttime(pid) {
        state.pid_identities.insert(
            pid,
            PidIdentity {
                app_id: id.clone(),
                start_time,
            },
        );
    }
}
impl<C, S> DispatcherState<C, S> {
    pub fn new(catalog: Catalog, spawn: S) -> Self {
        Self {
            catalog,
            control: None,
            spawn,
            slots: Vec::new(),
            slot_pids: HashMap::new(),
            pid_identities: HashMap::new(),
            launcher: None,
            last_launcher_id: None,
            restart_at: None,
            supervisor: LauncherSupervisor::default(),
        }
    }
}
impl<C: ControlPeer, S: SpawnPeer> AppControl for SharedState<C, S> {
    fn launch(&mut self, id: &AppId) -> Result<Value, String> {
        let mut state = self.lock().map_err(|_| "dispatcher state poisoned")?;
        if state.slots.contains(id) {
            return Ok(json!({"id":id.as_str()}));
        }
        let control = state.control.as_mut().ok_or("control_disconnected")?;
        let fd = control.mint_client(id.as_str(), "app")?;
        let pid = state.spawn.spawn(id, &fd)?;
        state.slots.push(id.clone());
        state.slot_pids.insert(id.clone(), pid);
        record_pid(&mut state, id, pid);
        Ok(json!({"id":id.as_str()}))
    }
    fn stop(&mut self, id: &AppId) -> Result<Value, String> {
        let mut state = self.lock().map_err(|_| "dispatcher state poisoned")?;
        state.slots.retain(|slot| slot != id);
        if let Some(pid) = state.slot_pids.remove(id) {
            state.pid_identities.remove(&pid);
        }
        Ok(json!({"id":id.as_str()}))
    }
    fn activate(&mut self, id: &AppId) -> Result<Value, String> {
        let state = self.lock().map_err(|_| "dispatcher state poisoned")?;
        if state.slots.contains(id) {
            Ok(json!({"id":id.as_str()}))
        } else {
            Err("app is not running".into())
        }
    }
    fn identify_pid(&mut self, pid: i32) -> Result<Value, String> {
        let mut state = self.lock().map_err(|_| "dispatcher state poisoned")?;
        let identity = state
            .pid_identities
            .get(&pid)
            .cloned()
            .ok_or("unknown_pid")?;
        if read_proc_starttime(pid) != Some(identity.start_time) {
            state.pid_identities.remove(&pid);
            return Err("unknown_pid".into());
        }
        let manifest = state
            .catalog
            .find(identity.app_id.as_str())
            .ok_or("unknown_pid")?;
        Ok(
            json!({"app_id": identity.app_id.as_str(), "start_time": identity.start_time, "preferences": manifest.preferences}),
        )
    }
}

#[derive(Debug, PartialEq, Eq)]
struct LauncherFailureInfo {
    reason: String,
    detail: Option<String>,
}
impl LauncherFailureInfo {
    fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
            detail: None,
        }
    }
    fn mint_client(detail: String) -> Self {
        Self {
            reason: "mint_client_failed".into(),
            detail: Some(detail),
        }
    }
    fn log_line(&self) -> String {
        match &self.detail {
            Some(detail) => format!(
                "DISPATCHER_LAUNCHER_FAILED reason={} detail={detail}",
                self.reason
            ),
            None => format!("DISPATCHER_LAUNCHER_FAILED reason={}", self.reason),
        }
    }
}

fn start_launcher_state<C: ControlPeer, S: SpawnPeer, R: RegistryPeer>(
    state: &mut DispatcherState<C, S>,
    registry: &mut R,
    registry_budget: Duration,
    spawn_timeout: Duration,
) -> Result<AppId, LauncherFailureInfo> {
    state
        .spawn
        .stop_all()
        .map_err(|_| LauncherFailureInfo::new("stop_all_failed"))?;
    state
        .spawn
        .poll_exited()
        .map_err(|_| LauncherFailureInfo::new("spawn_events_failed"))?;
    state.slots.clear();
    state.slot_pids.clear();
    state.pid_identities.clear();
    state.launcher = None;
    state.restart_at = None;
    let id_text = registry_id(registry, registry_budget).map_err(LauncherFailureInfo::new)?;
    let id = AppId::parse(id_text.as_bytes())
        .map_err(|_| LauncherFailureInfo::new("registry_corrupt"))?;
    if state.catalog.find(id.as_str()).is_none() {
        return Err(LauncherFailureInfo::new("unknown_launcher_id"));
    }
    let control = state
        .control
        .as_mut()
        .ok_or_else(|| LauncherFailureInfo::new("control_disconnected"))?;
    let fd = control
        .mint_client(id.as_str(), "launcher")
        .map_err(LauncherFailureInfo::mint_client)?;
    let started = Instant::now();
    let pid = state.spawn.spawn(&id, &fd).map_err(|e| {
        LauncherFailureInfo::new(if started.elapsed() >= spawn_timeout {
            "spawn_timeout"
        } else {
            &e
        })
    })?;
    if started.elapsed() > spawn_timeout {
        return Err(LauncherFailureInfo::new("spawn_timeout"));
    }
    state
        .control
        .as_mut()
        .ok_or_else(|| LauncherFailureInfo::new("control_disconnected"))?
        .clear_error()
        .map_err(|_| LauncherFailureInfo::new("clear_error_failed"))?;
    state.slots.push(id.clone());
    state.slot_pids.insert(id.clone(), pid);
    record_pid(state, &id, pid);
    state.launcher = Some(RunningLauncher {
        id: id.clone(),
        pid,
        started: Instant::now(),
    });
    Ok(id)
}

fn restart_launcher_state<C: ControlPeer, S: SpawnPeer, R: RegistryPeer>(
    state: &mut DispatcherState<C, S>,
    registry: &mut R,
    registry_budget: Duration,
    spawn_timeout: Duration,
) -> Result<AppId, LauncherFailureInfo> {
    let id_text = registry_id(registry, registry_budget).map_err(LauncherFailureInfo::new)?;
    let id = AppId::parse(id_text.as_bytes())
        .map_err(|_| LauncherFailureInfo::new("registry_corrupt"))?;
    if state.catalog.find(id.as_str()).is_none() {
        return Err(LauncherFailureInfo::new("unknown_launcher_id"));
    }
    if state.slots.contains(&id) {
        if let Some(pid) = state.slot_pids.get(&id).copied() {
            state.launcher = Some(RunningLauncher {
                id: id.clone(),
                pid,
                started: Instant::now(),
            });
            return Ok(id);
        }
    }
    let control = state
        .control
        .as_mut()
        .ok_or_else(|| LauncherFailureInfo::new("control_disconnected"))?;
    let fd = control
        .mint_client(id.as_str(), "launcher")
        .map_err(LauncherFailureInfo::mint_client)?;
    let started = Instant::now();
    let pid = state.spawn.spawn(&id, &fd).map_err(|e| {
        LauncherFailureInfo::new(if started.elapsed() >= spawn_timeout {
            "spawn_timeout"
        } else {
            &e
        })
    })?;
    if started.elapsed() > spawn_timeout {
        return Err(LauncherFailureInfo::new("spawn_timeout"));
    }
    let control = state
        .control
        .as_mut()
        .ok_or_else(|| LauncherFailureInfo::new("control_disconnected"))?;
    control
        .clear_error()
        .map_err(|_| LauncherFailureInfo::new("clear_error_failed"))?;
    state.slots.push(id.clone());
    state.slot_pids.insert(id.clone(), pid);
    record_pid(state, &id, pid);
    state.launcher = Some(RunningLauncher {
        id: id.clone(),
        pid,
        started: Instant::now(),
    });
    Ok(id)
}

fn handle_launcher_exit<C: ControlPeer, S: SpawnPeer, L: FnMut(&str)>(
    state: &mut DispatcherState<C, S>,
    now: Duration,
    uptime: Duration,
    id: &str,
    on_log: &mut L,
) -> LauncherFailure {
    state.last_launcher_id = AppId::parse(id.as_bytes()).ok();
    let failure = state.supervisor.on_exit_at(now, uptime);
    match failure {
        LauncherFailure::CrashLoop => {
            state.restart_at = None;
            on_log(&format!("DISPATCHER_LAUNCHER_CRASH_LOOP id={id}"));
            if let Some(control) = state.control.as_mut() {
                let _ = control.show_error("launcher-crash-loop");
            }
        }
        LauncherFailure::RestartAfter(delay) => {
            state.restart_at = Some(Instant::now() + delay);
            on_log(&format!(
                "DISPATCHER_LAUNCHER_RESTART id={id} delay_ms={}",
                delay.as_millis()
            ));
        }
    }
    failure
}

fn process_exited<C: ControlPeer, S: SpawnPeer, L: FnMut(&str)>(
    state: &mut DispatcherState<C, S>,
    on_log: &mut L,
) -> Result<(), String> {
    let events = match state.spawn.poll_exited() {
        Ok(events) => events,
        Err(error) => {
            let launcher = state.launcher.take();
            state.slots.clear();
            state.slot_pids.clear();
            state.pid_identities.clear();
            if let Some(launcher) = launcher {
                handle_launcher_exit(
                    state,
                    state.supervisor.now(),
                    launcher.started.elapsed(),
                    launcher.id.as_str(),
                    on_log,
                );
            }
            return Err(error);
        }
    };
    for event in events {
        if state
            .pid_identities
            .get(&event.pid)
            .is_some_and(|identity| identity.app_id == event.id)
        {
            state.pid_identities.remove(&event.pid);
        }
        if state.slot_pids.get(&event.id) == Some(&event.pid) {
            state.slot_pids.remove(&event.id);
            state.slots.retain(|slot| slot != &event.id);
        }
        if state
            .launcher
            .as_ref()
            .is_some_and(|l| l.id == event.id && l.pid == event.pid)
        {
            let launcher = state.launcher.take().expect("launcher matched");
            let uptime = launcher.started.elapsed();
            on_log(&format!(
                "DISPATCHER_LAUNCHER_EXIT id={} pid={} status={} uptime_ms={}",
                launcher.id.as_str(),
                launcher.pid,
                event.status,
                uptime.as_millis()
            ));
            handle_launcher_exit(
                state,
                state.supervisor.now(),
                uptime,
                launcher.id.as_str(),
                on_log,
            );
        }
    }
    Ok(())
}

fn try_scheduled_restart<C, S, R, L>(
    state: &mut DispatcherState<C, S>,
    registry: &mut R,
    registry_budget: Duration,
    spawn_timeout: Duration,
    now_elapsed: Duration,
    mut on_log: L,
) -> bool
where
    C: ControlPeer,
    S: SpawnPeer,
    R: RegistryPeer,
    L: FnMut(&str),
{
    if !state.supervisor.enabled() || state.restart_at.is_none_or(|at| Instant::now() < at) {
        return false;
    }
    state.restart_at = None;
    if let Err(failure) = restart_launcher_state(state, registry, registry_budget, spawn_timeout) {
        on_log(&failure.log_line());
        if let Some(control) = state.control.as_mut() {
            let _ = control.show_error(&failure.reason);
        }
        let launcher_id = state
            .launcher
            .as_ref()
            .map(|launcher| launcher.id.as_str().to_owned())
            .or_else(|| {
                state
                    .last_launcher_id
                    .as_ref()
                    .map(|id| id.as_str().to_owned())
            })
            .unwrap_or_else(|| "unknown".to_owned());
        handle_launcher_exit(
            state,
            now_elapsed,
            Duration::ZERO,
            &launcher_id,
            &mut on_log,
        );
    }
    true
}

/// Run one connection through ready epochs and idle polls, releasing the state lock between polls.
pub fn run_until<C, S, R, F, Stop, Log>(
    state: &SharedState<C, S>,
    mut connect: F,
    registry: &mut R,
    registry_budget: Duration,
    spawn_timeout: Duration,
    mut should_stop: Stop,
    mut on_log: Log,
) where
    C: ControlPeer,
    S: SpawnPeer,
    R: RegistryPeer,
    F: FnMut() -> Result<C, String>,
    Stop: FnMut() -> bool,
    Log: FnMut(&str),
{
    while !should_stop() {
        let control = match connect() {
            Ok(c) => c,
            Err(e) => {
                on_log(&format!("dispatcher control connect failed: {e}"));
                std::thread::sleep(RETRY_DELAY);
                continue;
            }
        };
        {
            let mut guard = match state.lock() {
                Ok(g) => g,
                Err(_) => return,
            };
            guard.control = Some(control);
        }
        let initial = {
            let mut guard = match state.lock() {
                Ok(g) => g,
                Err(_) => return,
            };
            guard.control.as_mut().expect("control installed").ready()
        };
        let mut epoch = match initial {
            Ok(e) => e,
            Err(_) => {
                if let Ok(mut g) = state.lock() {
                    g.control = None;
                }
                continue;
            }
        };
        loop {
            if should_stop() {
                break;
            }
            {
                let mut guard = match state.lock() {
                    Ok(g) => g,
                    Err(_) => return,
                };
                if let Err(failure) =
                    start_launcher_state(&mut guard, registry, registry_budget, spawn_timeout)
                {
                    on_log(&failure.log_line());
                    if let Some(control) = guard.control.as_mut() {
                        let _ = control.show_error(&failure.reason);
                    }
                }
            }
            if should_stop() {
                break;
            }
            let mut disconnected = false;
            loop {
                if should_stop() {
                    break;
                }
                let poll = {
                    let mut guard = match state.lock() {
                        Ok(g) => g,
                        Err(_) => return,
                    };
                    if let Err(e) = process_exited(&mut guard, &mut on_log) {
                        on_log(&format!("dispatcher spawn event failed: {e}"));
                    }
                    let now_elapsed = guard.supervisor.now();
                    try_scheduled_restart(
                        &mut guard,
                        registry,
                        registry_budget,
                        spawn_timeout,
                        now_elapsed,
                        &mut on_log,
                    );
                    match guard.control.as_mut() {
                        Some(control) => control.poll_ready(),
                        None => Err("control disconnected".into()),
                    }
                };
                match poll {
                    Ok(None) => std::thread::sleep(RETRY_DELAY),
                    Ok(Some(next)) if next == epoch => std::thread::sleep(RETRY_DELAY),
                    Ok(Some(next)) => {
                        epoch = next;
                        break;
                    }
                    Err(_) => {
                        disconnected = true;
                        break;
                    }
                }
            }
            if should_stop() || disconnected {
                break;
            }
        }
        if let Ok(mut guard) = state.lock() {
            guard.control = None;
        }
    }
    if let Ok(mut guard) = state.lock() {
        let _ = guard.spawn.stop_all();
        guard.slots.clear();
        guard.slot_pids.clear();
        guard.pid_identities.clear();
        guard.launcher = None;
        guard.restart_at = None;
        guard.control = None;
    }
}

/// Production reconnect loop.
pub fn run<C, S, R, F, Stop>(
    state: &SharedState<C, S>,
    connect: F,
    registry: &mut R,
    registry_budget: Duration,
    spawn_timeout: Duration,
    should_stop: Stop,
) where
    C: ControlPeer,
    S: SpawnPeer,
    R: RegistryPeer,
    F: FnMut() -> Result<C, String>,
    Stop: FnMut() -> bool,
{
    run_until(
        state,
        connect,
        registry,
        registry_budget,
        spawn_timeout,
        should_stop,
        |line| eprintln!("{line}"),
    );
}

/// Bind and serve dispatcher requests until the caller terminates this thread.
pub fn serve_dispatcher<C, S>(path: &Path, state: SharedState<C, S>) -> Result<(), String>
where
    C: ControlPeer + Send + 'static,
    S: SpawnPeer + Send + 'static,
{
    serve_dispatcher_with_policy(path, state, identify_uid_allowed)
}

fn identify_uid_allowed(uid: u32) -> bool {
    uid == 0 || uid == 1501
}

fn serve_dispatcher_with_policy<C, S>(
    path: &Path,
    state: SharedState<C, S>,
    allow_identify_uid: fn(u32) -> bool,
) -> Result<(), String>
where
    C: ControlPeer + Send + 'static,
    S: SpawnPeer + Send + 'static,
{
    if let Err(e) = std::fs::remove_file(path) {
        if e.kind() != std::io::ErrorKind::NotFound {
            return Err(e.to_string());
        }
    }
    let server = Server::bind(path, SERVER_TIMEOUT).map_err(|e| e.to_string())?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .map_err(|e| e.to_string())?;
    loop {
        match server.accept(Duration::from_millis(100)) {
            Ok(connection) => {
                let state = state.clone();
                std::thread::spawn(move || loop {
                    if !serve_one(&connection, &state, allow_identify_uid) {
                        break;
                    }
                });
            }
            Err(IpcError::Timeout) => continue,
            Err(e) => return Err(e.to_string()),
        }
    }
}
fn serve_one<C, S>(
    connection: &Connection,
    state: &SharedState<C, S>,
    allow_identify_uid: fn(u32) -> bool,
) -> bool
where
    C: ControlPeer,
    S: SpawnPeer,
{
    let received = match connection.receive() {
        Ok(r) => r,
        Err(_) => return false,
    };
    if received.message.op == "identify_pid" && !allow_identify_uid(connection.peer().uid) {
        let _ = connection.reply_error(
            received.message.id,
            &received.message.op,
            "refused",
            "permission_denied",
        );
        return true;
    }
    let mut app_control = state.clone();
    let catalog = match state.lock() {
        Ok(g) => g.catalog.clone(),
        Err(_) => return false,
    };
    let result = handle_dispatcher_message(&received.message, &catalog, &mut app_control);
    match result {
        Ok(value) => {
            let _ = connection.reply(received.message.id, &received.message.op, value, None);
        }
        Err(e) => {
            let _ =
                connection.reply_error(received.message.id, &received.message.op, "refused", &e);
        }
    }
    true
}

/// Handle one dispatcher IPC message against the catalog and injected app-control seam.
pub fn handle_dispatcher_message(
    message: &Message,
    catalog: &Catalog,
    control: &mut impl AppControl,
) -> Result<Value, String> {
    let request = crate::ipc::parse_request(message).map_err(|refusal| format!("{refusal:?}"))?;
    crate::ipc::handle(request, catalog, control)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::os::unix::net::UnixStream;

    fn catalog() -> Catalog {
        catalog_for_id("launcher")
    }

    fn catalog_for_id(app_id: &str) -> Catalog {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "dispatcher-runtime-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let app = root.join(app_id);
        std::fs::create_dir_all(&app).unwrap();
        let command = app.join("run");
        std::fs::write(&command, "#!/bin/sh\n").unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&command, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(
            app.join("app.toml"),
            format!(
                "id='{app_id}'\nname='Launcher'\nicon='i'\ncommand='{}'\n",
                command.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&app, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755)).unwrap();
        struct TestStat {
            root: std::path::PathBuf,
        }
        impl spawn_core::PathStat for TestStat {
            fn lstat(&self, path: &Path) -> std::io::Result<spawn_core::FileMeta> {
                if path.starts_with(&self.root) {
                    let mut meta = spawn_core::RealStat.lstat(path)?;
                    meta.uid = 0;
                    meta.mode &= !0o022;
                    Ok(meta)
                } else {
                    Ok(spawn_core::FileMeta {
                        kind: spawn_core::FileKind::Dir,
                        uid: 0,
                        mode: 0o755,
                    })
                }
            }
        }
        let stat = TestStat { root: root.clone() };
        let c = Catalog::scan_with_stat(&root, &stat).unwrap();
        std::fs::remove_dir_all(root).unwrap();
        c
    }
    struct FakeControl {
        fail_mint: bool,
        fail_error: Option<String>,
        calls: Vec<String>,
        ready: VecDeque<Result<Option<u64>, String>>,
        poll_count: Option<Arc<std::sync::atomic::AtomicUsize>>,
        recorder: Option<Arc<Mutex<Vec<String>>>>,
    }
    impl ControlPeer for FakeControl {
        fn ready(&mut self) -> Result<u64, String> {
            self.ready
                .pop_front()
                .unwrap_or(Ok(Some(1)))
                .and_then(|v| v.ok_or("no ready event".into()))
        }
        fn poll_ready(&mut self) -> Result<Option<u64>, String> {
            if let Some(counter) = &self.poll_count {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            self.ready.pop_front().unwrap_or(Ok(None))
        }
        fn mint_client(&mut self, label: &str, kind: &str) -> Result<OwnedFd, String> {
            self.calls.push(format!("mint:{label}:{kind}"));
            if self.fail_mint {
                return Err("failed".into());
            }
            let (fd, _peer) = UnixStream::pair().unwrap();
            Ok(fd.into())
        }
        fn show_error(&mut self, reason: &str) -> Result<(), String> {
            self.calls.push(format!("error:{reason}"));
            if let Some(recorder) = &self.recorder {
                recorder.lock().unwrap().push(format!("error:{reason}"));
            }
            if self.fail_error.as_deref() == Some(reason) {
                Err("show_error_failed".into())
            } else {
                Ok(())
            }
        }
        fn clear_error(&mut self) -> Result<(), String> {
            self.calls.push("clear_error".into());
            Ok(())
        }
    }
    struct FakeRegistry {
        values: VecDeque<Result<String, String>>,
        calls: usize,
    }
    impl RegistryPeer for FakeRegistry {
        fn launcher_id(&mut self) -> Result<String, String> {
            self.calls += 1;
            self.values
                .pop_front()
                .unwrap_or_else(|| Ok("launcher".into()))
        }
    }
    #[derive(Default)]
    struct FakeSpawn {
        calls: Vec<String>,
        live: usize,
        fail: bool,
        delay: Duration,
        exited: VecDeque<Exited>,
        pid_override: Option<i32>,
    }
    impl SpawnPeer for FakeSpawn {
        fn stop_all(&mut self) -> Result<(), String> {
            self.calls.push("stop_all".into());
            self.live = 0;
            Ok(())
        }
        fn spawn(&mut self, id: &AppId, _fd: &OwnedFd) -> Result<i32, String> {
            self.calls.push(format!("spawn:{}", id.as_str()));
            if !self.delay.is_zero() {
                std::thread::sleep(self.delay);
            }
            if self.fail {
                return Err("spawn_failed".into());
            }
            self.live += 1;
            Ok(self.pid_override.unwrap_or(self.live as i32))
        }
        fn poll_exited(&mut self) -> Result<Vec<Exited>, String> {
            Ok(self.exited.drain(..).collect())
        }
    }
    fn registry(value: Result<String, String>) -> FakeRegistry {
        FakeRegistry {
            values: VecDeque::from([value]),
            calls: 0,
        }
    }

    #[test]
    fn launcher_start_order_and_fd_delivery() {
        let c = catalog();
        let mut ctl = FakeControl {
            fail_mint: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
            recorder: None,
        };
        let mut reg = registry(Ok("launcher".into()));
        let mut sp = FakeSpawn::default();
        start_launcher(
            &mut ctl,
            &mut reg,
            &mut sp,
            &c,
            Duration::from_millis(20),
            Duration::from_secs(1),
        )
        .unwrap();
        assert_eq!(sp.calls, ["stop_all", "spawn:launcher"]);
        assert_eq!(ctl.calls, ["mint:launcher:launcher", "clear_error"]);
        assert_eq!(sp.live, 1);
        println!("LAUNCHER_START_ORDER PASS");
    }
    #[test]
    fn every_initialization_failure_has_no_spawn_and_error_reason() {
        let c = catalog();
        for (registry_result, mint, expected) in [
            (Err("registry_locked".into()), false, "registry_locked"),
            (Err("registry_corrupt".into()), false, "registry_corrupt"),
            (
                Err("registry_bad_declaration".into()),
                false,
                "registry_bad_declaration",
            ),
            (
                Err("registry_type_mismatch".into()),
                false,
                "registry_type_mismatch",
            ),
            (Ok("not-in-catalog".into()), false, "unknown_launcher_id"),
            (Ok("launcher".into()), true, "mint_client_failed"),
        ] {
            let mut ctl = FakeControl {
                fail_mint: mint,
                fail_error: None,
                calls: vec![],
                ready: VecDeque::new(),
                poll_count: None,
                recorder: None,
            };
            struct PersistentError(&'static str);
            impl RegistryPeer for PersistentError {
                fn launcher_id(&mut self) -> Result<String, String> {
                    Err(self.0.into())
                }
            }
            let mut reg = match expected {
                "registry_locked" => {
                    Box::new(PersistentError("registry_locked")) as Box<dyn RegistryPeer>
                }
                "registry_corrupt" => {
                    Box::new(PersistentError("registry_corrupt")) as Box<dyn RegistryPeer>
                }
                "registry_bad_declaration" => {
                    Box::new(PersistentError("registry_bad_declaration")) as Box<dyn RegistryPeer>
                }
                "registry_type_mismatch" => {
                    Box::new(PersistentError("registry_type_mismatch")) as Box<dyn RegistryPeer>
                }
                _ => Box::new(registry(registry_result)) as Box<dyn RegistryPeer>,
            };
            let mut sp = FakeSpawn::default();
            let reason = start_launcher(
                &mut ctl,
                &mut reg,
                &mut sp,
                &c,
                Duration::from_millis(1),
                Duration::from_secs(1),
            )
            .unwrap_err();
            assert_eq!(reason, expected);
            assert!(sp.calls.iter().all(|call| call != "spawn:launcher"));
            ctl.show_error(&reason).unwrap();
            assert!(ctl
                .calls
                .iter()
                .any(|call| call == &format!("error:{expected}")));
        }
        for (delay, expected) in [
            (Duration::ZERO, "spawn_failed"),
            (Duration::from_millis(5), "spawn_timeout"),
        ] {
            let mut ctl = FakeControl {
                fail_mint: false,
                fail_error: None,
                calls: vec![],
                ready: VecDeque::new(),
                poll_count: None,
                recorder: None,
            };
            let mut reg = registry(Ok("launcher".into()));
            let mut sp = FakeSpawn {
                fail: true,
                delay,
                ..FakeSpawn::default()
            };
            let got = start_launcher(
                &mut ctl,
                &mut reg,
                &mut sp,
                &c,
                Duration::from_secs(1),
                if expected == "spawn_timeout" {
                    Duration::from_millis(1)
                } else {
                    Duration::from_secs(1)
                },
            )
            .unwrap_err();
            assert_eq!(got, expected);
            ctl.show_error(&got).unwrap();
            assert!(ctl
                .calls
                .iter()
                .any(|call| call == &format!("error:{expected}")));
        }
        let mut ctl = FakeControl {
            fail_mint: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
            recorder: None,
        };
        struct MissingRegistry;
        impl RegistryPeer for MissingRegistry {
            fn launcher_id(&mut self) -> Result<String, String> {
                Err("registry_missing".into())
            }
        }
        let mut reg = MissingRegistry;
        let mut sp = FakeSpawn::default();
        let reason = start_launcher(
            &mut ctl,
            &mut reg,
            &mut sp,
            &c,
            Duration::from_millis(2),
            Duration::from_secs(1),
        )
        .unwrap_err();
        assert_eq!(reason, "registry_timeout");
        assert!(sp.calls.iter().all(|call| call != "spawn:launcher"));
        println!("NO_FALLBACK_ERROR PASS");
    }
    #[test]
    fn run_logs_and_shows_error_without_fallback() {
        let c = catalog();
        let recorder = Arc::new(Mutex::new(Vec::new()));
        let control = FakeControl {
            fail_mint: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::from([Ok(Some(7)), Err("closed".into())]),
            poll_count: None,
            recorder: Some(recorder.clone()),
        };
        let state: SharedState<FakeControl, FakeSpawn> =
            Arc::new(Mutex::new(DispatcherState::new(c, FakeSpawn::default())));
        let mut ctl = Some(control);
        struct MissingRegistry;
        impl RegistryPeer for MissingRegistry {
            fn launcher_id(&mut self) -> Result<String, String> {
                Err("registry_missing".into())
            }
        }
        let mut reg = MissingRegistry;
        let mut logs = Vec::new();
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done_log = done.clone();
        run_until(
            &state,
            || ctl.take().ok_or("no further control".into()),
            &mut reg,
            Duration::from_millis(2),
            Duration::from_secs(1),
            || done.load(std::sync::atomic::Ordering::SeqCst),
            |line| {
                logs.push(line.to_owned());
                done_log.store(true, std::sync::atomic::Ordering::SeqCst);
            },
        );
        let g = state.lock().unwrap();
        assert!(g.spawn.calls.iter().all(|c| c != "spawn:launcher"));
        assert!(g.control.is_none());
        assert!(logs
            .iter()
            .any(|line| line == "DISPATCHER_LAUNCHER_FAILED reason=registry_timeout"));
        assert!(recorder
            .lock()
            .unwrap()
            .contains(&"error:registry_timeout".to_owned()));
        assert!(g.control.is_none());
        drop(g);
    }

    #[test]
    fn epoch_restart_reaps_before_new_launcher() {
        let c = catalog();
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let control = FakeControl {
            fail_mint: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::from([Ok(Some(1)), Ok(None), Ok(Some(2)), Err("closed".into())]),
            poll_count: Some(count.clone()),
            recorder: None,
        };
        let state: SharedState<FakeControl, FakeSpawn> = Arc::new(Mutex::new(
            DispatcherState::new(c.clone(), FakeSpawn::default()),
        ));
        {
            let mut g = state.lock().unwrap();
            g.slots.push(AppId::parse(b"launcher").unwrap());
        }
        let ctl = std::cell::RefCell::new(Some(control));
        let mut registry = registry(Ok("launcher".into()));
        run_until(
            &state,
            || ctl.borrow_mut().take().ok_or("finished".into()),
            &mut registry,
            Duration::from_secs(1),
            Duration::from_secs(1),
            || count.load(std::sync::atomic::Ordering::SeqCst) >= 3,
            |_| {},
        );
        let g = state.lock().unwrap();
        assert_eq!(
            g.spawn.calls,
            [
                "stop_all",
                "spawn:launcher",
                "stop_all",
                "spawn:launcher",
                "stop_all"
            ]
        );
        assert_eq!(g.spawn.live, 0);
        assert!(g.slots.is_empty());
        assert!(g.control.is_none());
        println!("NEW_EPOCH_RESTARTS_FLOW PASS");
        println!("EPOCH_CHANGE_REAPS_OLD PASS");
    }

    #[test]
    fn reconnect_restarts_even_with_same_epoch() {
        let c = catalog();
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let make = |polls: Arc<std::sync::atomic::AtomicUsize>| FakeControl {
            fail_mint: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::from([Ok(Some(9)), Err("closed".into())]),
            poll_count: Some(polls),
            recorder: None,
        };
        let state: SharedState<FakeControl, FakeSpawn> =
            Arc::new(Mutex::new(DispatcherState::new(c, FakeSpawn::default())));
        let controls =
            std::cell::RefCell::new(VecDeque::from([make(polls.clone()), make(polls.clone())]));
        let mut reg = registry(Ok("launcher".into()));
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done2 = done.clone();
        run_until(
            &state,
            || controls.borrow_mut().pop_front().ok_or("no control".into()),
            &mut reg,
            Duration::from_secs(1),
            Duration::from_secs(1),
            || done.load(std::sync::atomic::Ordering::SeqCst),
            |_| {
                if controls.borrow().is_empty()
                    && polls.load(std::sync::atomic::Ordering::SeqCst) >= 2
                {
                    done2.store(true, std::sync::atomic::Ordering::SeqCst)
                }
            },
        );
        let g = state.lock().unwrap();
        assert_eq!(
            g.spawn.calls,
            [
                "stop_all",
                "spawn:launcher",
                "stop_all",
                "spawn:launcher",
                "stop_all"
            ]
        );
        assert_eq!(g.spawn.live, 0);
    }

    #[test]
    fn dispatcher_listener_wires_list_launch_stop_activate() {
        use albox_ipc::Client;
        let c = catalog();
        let state: SharedState<FakeControl, FakeSpawn> =
            Arc::new(Mutex::new(DispatcherState::new(c, FakeSpawn::default())));
        {
            let mut g = state.lock().unwrap();
            g.control = Some(FakeControl {
                fail_mint: false,
                fail_error: None,
                calls: vec![],
                ready: VecDeque::new(),
                poll_count: None,
                recorder: None,
            });
        }
        let path = std::env::temp_dir().join(format!("dispatcher-api-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let th_state = state.clone();
        let th_path = path.clone();
        let thread = std::thread::spawn(move || serve_dispatcher(&th_path, th_state));
        let mut client = None;
        for _ in 0..100 {
            if let Ok(c) = Client::connect(&path, Duration::from_millis(30)) {
                client = Some(c);
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let mut client = client.expect("listener started");
        let list = client.request("list", json!({})).unwrap();
        assert_eq!(list.message.kind, Kind::Reply);
        assert_eq!(list.message.payload["apps"][0]["id"], "launcher");
        let launch = client.request("launch", json!({"id":"launcher"})).unwrap();
        assert_eq!(launch.message.kind, Kind::Reply);
        let active = client
            .request("activate", json!({"id":"launcher"}))
            .unwrap();
        assert_eq!(active.message.kind, Kind::Reply);
        let stop = client.request("stop", json!({"id":"launcher"})).unwrap();
        assert_eq!(stop.message.kind, Kind::Reply);
        let inactive = client
            .request("activate", json!({"id":"launcher"}))
            .unwrap();
        assert_eq!(inactive.message.kind, Kind::Error);
        // Thread has an intentionally long-lived service loop; detach it after exercising its socket.
        drop(thread);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn identify_pid_rejects_unauthorized_peer_uid() {
        let (server, client) = UnixStream::pair().unwrap();
        let connection = Connection::new(server, Duration::from_secs(1)).unwrap();
        let peer_uid = connection.peer().uid;
        assert!(identify_uid_allowed(0));
        assert!(identify_uid_allowed(1501));
        assert!(!identify_uid_allowed(1500));
        assert!(!identify_uid_allowed(peer_uid));
        let client_thread = std::thread::spawn(move || {
            let mut client = albox_ipc::Client::from_stream(client, Duration::from_secs(1));
            client
                .request("identify_pid", json!({"pid": std::process::id()}))
                .unwrap()
                .message
        });
        let state: SharedState<FakeControl, FakeSpawn> = Arc::new(Mutex::new(
            DispatcherState::new(catalog(), FakeSpawn::default()),
        ));
        assert!(serve_one(&connection, &state, allow_identify_test_uid));
        let reply = client_thread.join().unwrap();
        assert_eq!(reply.kind, Kind::Error);
        assert_eq!(reply.payload["message"], "permission_denied");
        println!("DISPATCHER_IDENTIFY_PID_DENIED PASS");
    }

    fn allow_identify_test_uid(uid: u32) -> bool {
        identify_uid_allowed(uid)
    }

    #[test]
    fn identify_pid_returns_tracked_process_identity_and_cleans_stale_entries() {
        let state: SharedState<FakeControl, FakeSpawn> = Arc::new(Mutex::new(
            DispatcherState::new(catalog(), FakeSpawn::default()),
        ));
        let pid = std::process::id() as i32;
        let start_time = read_proc_starttime(pid).expect("current process stat");
        state.lock().unwrap().pid_identities.insert(
            pid,
            PidIdentity {
                app_id: AppId::parse(b"launcher").unwrap(),
                start_time,
            },
        );
        let mut control = state.clone();
        let got = control.identify_pid(pid).unwrap();
        assert_eq!(got["app_id"], "launcher");
        assert_eq!(got["start_time"], start_time);
        assert!(got["preferences"]["read"].is_array());
        state
            .lock()
            .unwrap()
            .pid_identities
            .get_mut(&pid)
            .unwrap()
            .start_time += 1;
        assert_eq!(control.identify_pid(pid), Err("unknown_pid".into()));
        assert!(!state.lock().unwrap().pid_identities.contains_key(&pid));
        println!("DISPATCHER_IDENTIFY_PID PASS");
    }

    #[test]
    fn launched_pid_is_identified_and_removed_by_stop_and_exit() {
        let pid = std::process::id() as i32;
        let mut spawn = FakeSpawn::default();
        spawn.pid_override = Some(pid);
        let state: SharedState<FakeControl, FakeSpawn> =
            Arc::new(Mutex::new(DispatcherState::new(catalog(), spawn)));
        state.lock().unwrap().control = Some(FakeControl {
            fail_mint: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
            recorder: None,
        });
        let mut control = state.clone();
        let id = AppId::parse(b"launcher").unwrap();
        control.launch(&id).unwrap();
        let start_time = read_proc_starttime(pid).unwrap();
        assert_eq!(
            state
                .lock()
                .unwrap()
                .pid_identities
                .get(&pid)
                .map(|i| i.start_time),
            Some(start_time)
        );
        assert_eq!(control.identify_pid(pid).unwrap()["app_id"], "launcher");
        control.stop(&id).unwrap();
        assert!(!state.lock().unwrap().pid_identities.contains_key(&pid));

        control.launch(&id).unwrap();
        assert_eq!(control.identify_pid(pid).unwrap()["app_id"], "launcher");
        state.lock().unwrap().spawn.exited.push_back(Exited {
            id: id.clone(),
            pid,
            status: 0,
        });
        process_exited(&mut state.lock().unwrap(), &mut |_| {}).unwrap();
        assert!(!state.lock().unwrap().pid_identities.contains_key(&pid));
        println!("DISPATCHER_PID_LIFECYCLE PASS");
    }

    #[test]
    fn listener_handles_clients_concurrently_and_sets_socket_mode() {
        use albox_ipc::Client;
        use std::os::unix::fs::PermissionsExt;
        let path =
            std::env::temp_dir().join(format!("dispatcher-concurrent-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let state: SharedState<FakeControl, FakeSpawn> = Arc::new(Mutex::new(
            DispatcherState::new(catalog(), FakeSpawn::default()),
        ));
        let th_path = path.clone();
        let thread = std::thread::spawn(move || serve_dispatcher(&th_path, state));
        let mut first = None;
        for _ in 0..100 {
            if let Ok(c) = Client::connect(&path, Duration::from_millis(30)) {
                first = Some(c);
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let first = first.expect("listener started");
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let mut second = Client::connect(&path, Duration::from_millis(250)).unwrap();
        // An idle accepted client must not prevent the second client's request.
        let reply = second.request("list", json!({})).unwrap();
        assert_eq!(reply.message.kind, Kind::Reply);
        drop(first);
        drop(second);
        drop(thread);
        let _ = std::fs::remove_file(path);
        println!("DISPATCHER_CONCURRENT_IPC PASS");
    }

    #[test]
    fn launcher_backoff_and_crash_loop_markers() {
        let mut supervisor = LauncherSupervisor::default();
        assert_eq!(
            supervisor.on_exit_at(Duration::from_secs(1), Duration::from_secs(1)),
            LauncherFailure::RestartAfter(Duration::from_millis(250))
        );
        assert_eq!(
            supervisor.on_exit_at(Duration::from_secs(2), Duration::from_secs(1)),
            LauncherFailure::RestartAfter(Duration::from_secs(1))
        );
        assert_eq!(
            supervisor.on_exit_at(Duration::from_secs(3), Duration::from_secs(1)),
            LauncherFailure::CrashLoop
        );
        assert!(!supervisor.enabled());
        let mut progression = LauncherSupervisor::default();
        assert_eq!(
            progression.on_exit_at(Duration::from_secs(1), Duration::from_secs(10)),
            LauncherFailure::RestartAfter(Duration::from_millis(250))
        );
        assert_eq!(
            progression.on_exit_at(Duration::from_secs(2), Duration::from_secs(10)),
            LauncherFailure::RestartAfter(Duration::from_secs(1))
        );
        assert_eq!(
            progression.on_exit_at(Duration::from_secs(3), Duration::from_secs(10)),
            LauncherFailure::RestartAfter(Duration::from_secs(5))
        );
        let calls = Arc::new(Mutex::new(Vec::new()));
        struct Recorder(Arc<Mutex<Vec<Duration>>>);
        impl Sleeper for Recorder {
            fn sleep(&mut self, d: Duration) {
                self.0.lock().unwrap().push(d);
            }
        }
        let mut sleeper = Recorder(calls.clone());
        supervisor.wait_for_retry(&mut sleeper, Duration::from_millis(250));
        assert_eq!(*calls.lock().unwrap(), [Duration::from_millis(250)]);

        let mut ctl = FakeControl {
            fail_mint: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
            recorder: None,
        };
        let mut state = DispatcherState::new(catalog(), FakeSpawn::default());
        state.control = Some(ctl);
        let mut logs = Vec::new();
        for t in 1..=3 {
            handle_launcher_exit(
                &mut state,
                Duration::from_secs(t),
                Duration::from_secs(1),
                "launcher",
                &mut |line| logs.push(line.to_owned()),
            );
        }
        assert_eq!(
            logs,
            [
                "DISPATCHER_LAUNCHER_RESTART id=launcher delay_ms=250",
                "DISPATCHER_LAUNCHER_RESTART id=launcher delay_ms=1000",
                "DISPATCHER_LAUNCHER_CRASH_LOOP id=launcher",
            ]
        );
        ctl = state.control.take().unwrap();
        assert!(ctl.calls.contains(&"error:launcher-crash-loop".to_owned()));
        println!("LAUNCHER_BACKOFF PASS");
        println!("LAUNCHER_CRASH_LOOP_ERROR PASS");
        println!("DISPATCHER_LAUNCHER_DIAGNOSTICS PASS");
    }

    #[test]
    fn launcher_exit_logs_status_pid_and_uptime() {
        let id = AppId::parse(b"launcher").unwrap();
        let mut state = DispatcherState::new(catalog(), FakeSpawn::default());
        state.control = Some(FakeControl {
            fail_mint: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
            recorder: None,
        });
        state.launcher = Some(RunningLauncher {
            id: id.clone(),
            pid: 42,
            started: Instant::now(),
        });
        state.spawn.exited.push_back(Exited {
            id,
            pid: 42,
            status: 17,
        });
        let mut logs = Vec::new();

        process_exited(&mut state, &mut |line| logs.push(line.to_owned())).unwrap();

        assert!(logs.iter().any(|line| {
            line.starts_with("DISPATCHER_LAUNCHER_EXIT id=launcher pid=42 status=17 uptime_ms=")
        }));
        assert!(logs
            .iter()
            .any(|line| line == "DISPATCHER_LAUNCHER_RESTART id=launcher delay_ms=250"));
    }

    #[test]
    fn restart_failure_uses_backoff_and_triggers_crash_loop() {
        let mut state = DispatcherState::new(catalog(), FakeSpawn::default());
        state.control = Some(FakeControl {
            fail_mint: true,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
            recorder: None,
        });
        let mut reg = registry(Ok("launcher".into()));
        let mut logs = Vec::new();

        for attempt in 1..=3 {
            state.restart_at = Some(Instant::now());
            assert!(try_scheduled_restart(
                &mut state,
                &mut reg,
                Duration::from_millis(1),
                Duration::from_secs(1),
                Duration::from_secs(attempt),
                |line| logs.push(line.to_owned()),
            ));
            if attempt < 3 {
                assert!(state.restart_at.is_some());
            }
        }
        assert!(state.supervisor.disabled);
        assert!(state.restart_at.is_none());
        assert_eq!(state.supervisor.backoff_index, 2);
        assert_eq!(reg.calls, 3);
        let control = state.control.as_ref().unwrap();
        assert_eq!(
            control
                .calls
                .iter()
                .filter(|c| c.as_str() == "error:mint_client_failed")
                .count(),
            3
        );
        assert!(control
            .calls
            .iter()
            .any(|c| c == "error:launcher-crash-loop"));
        assert_eq!(logs.len(), 6);
        assert!(logs
            .iter()
            .any(|line| line == "DISPATCHER_LAUNCHER_RESTART id=unknown delay_ms=250"));
        assert!(logs
            .iter()
            .any(|line| line == "DISPATCHER_LAUNCHER_RESTART id=unknown delay_ms=1000"));
        assert!(logs
            .iter()
            .any(|line| line == "DISPATCHER_LAUNCHER_CRASH_LOOP id=unknown"));
        assert_eq!(
            logs.iter()
                .filter(|line| line.starts_with("DISPATCHER_LAUNCHER_FAILED "))
                .count(),
            3
        );

        state.restart_at = Some(Instant::now());
        assert!(!try_scheduled_restart(
            &mut state,
            &mut reg,
            Duration::from_millis(1),
            Duration::from_secs(1),
            Duration::from_secs(4),
            |_| {},
        ));
        assert_eq!(reg.calls, 3, "disabled crash loop must not retry");
    }

    #[test]
    fn app_one_instance_and_reap_cycles() {
        let c = catalog();
        let mut state: SharedState<FakeControl, FakeSpawn> =
            Arc::new(Mutex::new(DispatcherState::new(c, FakeSpawn::default())));
        state.lock().unwrap().control = Some(FakeControl {
            fail_mint: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
            recorder: None,
        });
        let id = AppId::parse(b"launcher").unwrap();
        state.launch(&id).unwrap();
        state.launch(&id).unwrap();
        assert_eq!(
            state
                .lock()
                .unwrap()
                .spawn
                .calls
                .iter()
                .filter(|c| c.as_str() == "spawn:launcher")
                .count(),
            1
        );
        println!("APP_ONE_INSTANCE PASS");
        for _ in 0..100 {
            let pid = *state.lock().unwrap().slot_pids.get(&id).unwrap();
            state.lock().unwrap().spawn.exited.push_back(Exited {
                id: id.clone(),
                pid,
                status: 0,
            });
            process_exited(&mut state.lock().unwrap(), &mut |_| {}).unwrap();
            assert!(state.lock().unwrap().slots.is_empty());
            state.launch(&id).unwrap();
        }
        assert_eq!(state.lock().unwrap().slots.len(), 1);
        assert_eq!(
            state
                .lock()
                .unwrap()
                .spawn
                .calls
                .iter()
                .filter(|c| c.as_str() == "spawn:launcher")
                .count(),
            101
        );
        println!("APP_REAP PASS");
    }

    #[test]
    fn spawn_connection_buffers_exit_event_before_reply() {
        use albox_ipc::{Connection, Kind};
        use std::os::unix::net::UnixListener;
        let path = std::env::temp_dir().join(format!(
            "dispatcher-spawn-events-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let conn = Connection::new(stream, Duration::from_secs(2)).unwrap();
            let req = conn.receive().unwrap();
            conn.send_event("exited", json!({"id":"launcher","pid":77,"status":0}))
                .unwrap();
            conn.reply(req.message.id, &req.message.op, json!({}), None)
                .unwrap();
            std::thread::sleep(Duration::from_millis(100));
        });
        let mut spawn = IpcSpawn::new(path.clone(), Duration::from_secs(2));
        spawn.stop_all().unwrap();
        let got = spawn.poll_exited().unwrap();
        assert_eq!(
            got,
            [Exited {
                id: AppId::parse(b"launcher").unwrap(),
                pid: 77,
                status: 0
            }]
        );
        server.join().unwrap();
        std::fs::remove_file(path).unwrap();
        let _ = Kind::Event;
    }

    #[test]
    fn ipc_start_launcher_orders_registry_mint_and_spawn_with_fd() {
        use albox_ipc::Connection;
        use std::os::unix::net::UnixListener;

        let root =
            std::env::temp_dir().join(format!("dispatcher-start-ipc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let control_path = root.join("control.sock");
        let registry_path = root.join("registry.sock");
        let spawn_path = root.join("spawn.sock");
        let control_listener = UnixListener::bind(&control_path).unwrap();
        let registry_listener = UnixListener::bind(&registry_path).unwrap();
        let spawn_listener = UnixListener::bind(&spawn_path).unwrap();
        let spawn_ops = Arc::new(Mutex::new(Vec::new()));
        let spawn_ops_thread = spawn_ops.clone();
        let (client_fd, _client_peer) = UnixStream::pair().unwrap();
        let client_fd: OwnedFd = client_fd.into();
        let control_thread = std::thread::spawn(move || {
            let (stream, _) = control_listener.accept().unwrap();
            let connection = Connection::new(stream, Duration::from_secs(2)).unwrap();
            connection.send_event("ready", json!({"epoch":7})).unwrap();
            let request = connection.receive().unwrap();
            assert_eq!(request.message.op, "mint_client");
            assert_eq!(request.message.payload["label"], "launcher-fixture");
            assert_eq!(request.message.payload["kind"], "launcher");
            connection
                .reply(
                    request.message.id,
                    &request.message.op,
                    json!({}),
                    Some(client_fd.as_fd()),
                )
                .unwrap();
            let request = connection.receive().unwrap();
            assert_eq!(request.message.op, "clear_error");
            connection
                .reply(request.message.id, &request.message.op, json!({}), None)
                .unwrap();
        });
        let registry_thread = std::thread::spawn(move || {
            let (stream, _) = registry_listener.accept().unwrap();
            let connection = Connection::new(stream, Duration::from_secs(2)).unwrap();
            let request = connection.receive().unwrap();
            assert_eq!(request.message.op, "get");
            assert_eq!(request.message.payload["key"], "session.launcher_id");
            connection
                .reply(
                    request.message.id,
                    &request.message.op,
                    json!({"value":"launcher-fixture"}),
                    None,
                )
                .unwrap();
        });
        let spawn_thread = std::thread::spawn(move || {
            let (stream, _) = spawn_listener.accept().unwrap();
            let connection = Connection::new(stream, Duration::from_secs(2)).unwrap();
            let stop = connection.receive().unwrap();
            assert_eq!(stop.message.op, "stop_all");
            spawn_ops_thread.lock().unwrap().push("stop_all".to_owned());
            connection
                .reply(stop.message.id, &stop.message.op, json!({}), None)
                .unwrap();
            connection
                .send_event("exited", json!({"id":"stale-app", "pid":9, "status":0}))
                .unwrap();
            let spawn = connection.receive().unwrap();
            assert_eq!(spawn.message.op, "spawn");
            assert_eq!(spawn.message.payload["id"], "launcher-fixture");
            assert!(
                spawn.fd.is_some(),
                "spawn must receive the minted compositor fd"
            );
            spawn_ops_thread.lock().unwrap().push("spawn_fd".to_owned());
            connection
                .reply(spawn.message.id, &spawn.message.op, json!({"pid":42}), None)
                .unwrap();
        });

        let mut control = IpcControl::connect(&control_path).unwrap();
        assert_eq!(control.ready().unwrap(), 7);
        let mut state = DispatcherState::new(
            catalog_for_id("launcher-fixture"),
            IpcSpawn::new(spawn_path, Duration::from_secs(2)),
        );
        state.control = Some(control);
        let mut registry = IpcRegistry::new(registry_path);
        let id = start_launcher_state(
            &mut state,
            &mut registry,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        assert_eq!(id.as_str(), "launcher-fixture");
        assert_eq!(state.slots, [id]);
        assert_eq!(*spawn_ops.lock().unwrap(), ["stop_all", "spawn_fd"]);
        control_thread.join().unwrap();
        registry_thread.join().unwrap();
        spawn_thread.join().unwrap();
        std::fs::remove_dir_all(root).unwrap();
        println!("IPC_START_LAUNCHER_STATE_FD_FLOW PASS");
    }

    #[test]
    fn mint_failure_log_preserves_inner_detail_and_public_reason() {
        let mut state = DispatcherState::new(catalog(), FakeSpawn::default());
        state.control = Some(FakeControl {
            fail_mint: true,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
            recorder: None,
        });
        let mut registry = registry(Ok("launcher".into()));
        let mut logs = Vec::new();
        state.restart_at = Some(Instant::now());
        try_scheduled_restart(
            &mut state,
            &mut registry,
            Duration::from_millis(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            |line| logs.push(line.to_owned()),
        );
        assert_eq!(
            logs[0],
            "DISPATCHER_LAUNCHER_FAILED reason=mint_client_failed detail=failed"
        );
        assert!(state
            .control
            .as_ref()
            .unwrap()
            .calls
            .iter()
            .any(|call| call == "error:mint_client_failed"));
        println!("MINT_FAILURE_DETAIL_LOG PASS");
    }

    #[test]
    fn ipc_control_idle_timeout_preserves_connection() {
        use albox_ipc::Server;
        use std::os::unix::net::UnixListener;
        let path =
            std::env::temp_dir().join(format!("dispatcher-control-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let server = Server::from_listener(listener, Duration::from_secs(1));
        let path2 = path.clone();
        let server_thread = std::thread::spawn(move || {
            let connection = server.accept(Duration::from_secs(1)).unwrap();
            connection.send_event("ready", json!({"epoch":1})).unwrap();
            std::thread::sleep(POLL_TIMEOUT + Duration::from_millis(20));
            let req = connection.receive().unwrap();
            assert_eq!(req.message.op, "mint_client");
            let (fd, _peer) = UnixStream::pair().unwrap();
            connection
                .reply(req.message.id, &req.message.op, json!({}), Some(fd.as_fd()))
                .unwrap();
        });
        let mut ctl = IpcControl::connect(&path2).unwrap();
        assert_eq!(ctl.ready().unwrap(), 1);
        assert_eq!(ctl.poll_ready().unwrap(), None);
        let fd = ctl.mint_client("launcher", "launcher").unwrap();
        drop(fd);
        server_thread.join().unwrap();
        std::fs::remove_file(path).unwrap();
    }
}
