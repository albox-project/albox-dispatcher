//! Launcher startup orchestration and injectable control seams.
use crate::ipc::AppControl;
use crate::Catalog;
use albox_ipc::broker::DISPATCHER_ID;
use albox_ipc::{
    recv_message, send_message, BusClient, Client, Connection, Deadline, Error as IpcError, Kind,
    Message, Received, MAX_REPLY_LEN, MAX_REQUEST_LEN,
};
use serde_json::{json, Value};
use spawn_core::AppId;
use std::collections::{HashMap, VecDeque};
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

pub const CONTROL_SOCKET: &str = "/run/albox-compositor/control.sock";
pub const BUS_SOCKET: &str = "/run/albox/ipc-broker.sock";
pub const SPAWN_SOCKET: &str = "/run/albox-spawn/spawn.sock";
pub const BUS_WAIT: Duration = Duration::from_secs(10);
pub const REGISTRY_BUDGET: Duration = Duration::from_secs(10);
pub const SPAWN_ACK_TIMEOUT: Duration = Duration::from_secs(30);
const IO_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY_DELAY: Duration = Duration::from_millis(50);
const POLL_TIMEOUT: Duration = Duration::from_millis(50);
const REGISTRY_TRY: Duration = Duration::from_millis(300);
const REGISTRY_RETRY: Duration = Duration::from_millis(200);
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
    fn stop(&mut self, id: &AppId) -> Result<(), String>;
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

pub type Bus = Arc<Mutex<BusClient>>;
pub fn connect_bus(path: &Path, wait: Duration) -> Result<Bus, String> {
    BusClient::connect(path, DISPATCHER_ID, wait)
        .map(|b| Arc::new(Mutex::new(b)))
        .map_err(|e| e.to_string())
}
pub struct IpcRegistry {
    pub bus: Bus,
}
impl IpcRegistry {
    pub fn new(bus: Bus) -> Self {
        Self { bus }
    }
}
impl RegistryPeer for IpcRegistry {
    fn launcher_id(&mut self) -> Result<String, String> {
        let mut bus = self.bus.lock().map_err(|_| "bus poisoned")?;
        let reply = bus
            .request(
                "com.albox.system.registry",
                "get",
                json!({"key":"system.boot.launcher_app_id"}),
                REGISTRY_TRY,
            )
            .map_err(|e| match e {
                IpcError::Timeout => "registry_unavailable".to_string(),
                IpcError::Closed => "bus_closed".to_string(),
                IpcError::Remote { code, .. } if code == "target_unavailable" => {
                    "registry_unavailable".to_string()
                }
                IpcError::Remote { code, .. } => code,
                other => other.to_string(),
            })?;
        reply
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
    fn stop(&mut self, id: &AppId) -> Result<(), String> {
        let reply = self.request("stop", json!({"id": id.as_str()}), None)?;
        if reply.message.kind == Kind::Reply {
            Ok(())
        } else {
            Err(error_code(&reply.message))
        }
    }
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
        let transient = last == "registry_missing"
            || last == "registry_unavailable"
            || last == "deadline exceeded";
        if !transient {
            return Err(last);
        }
        if now >= deadline {
            return Err("registry_unavailable".into());
        }
        std::thread::sleep(REGISTRY_RETRY.min(deadline - now));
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
    pub pids: PidTable,
    launcher: Option<RunningLauncher>,
    last_launcher_id: Option<AppId>,
    restart_at: Option<Instant>,
    supervisor: LauncherSupervisor,
}
#[derive(Debug, Clone)]
pub struct PidIdentity {
    app_id: AppId,
    start_time: u64,
}
pub type SharedState<C, S> = Arc<Mutex<DispatcherState<C, S>>>;
pub type PidTable = Arc<Mutex<HashMap<i32, PidIdentity>>>;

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
        state.pids.lock().unwrap().insert(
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
            pids: Arc::new(Mutex::new(HashMap::new())),
            launcher: None,
            last_launcher_id: None,
            restart_at: None,
            supervisor: LauncherSupervisor::default(),
        }
    }
}
pub struct Dispatcher<C, S> {
    pub state: SharedState<C, S>,
    pub pids: PidTable,
    pub catalog: Arc<Catalog>,
}
impl<C, S> Dispatcher<C, S> {
    pub fn new(state: SharedState<C, S>, catalog: Arc<Catalog>) -> Self {
        let pids = state.lock().unwrap().pids.clone();
        Self {
            state,
            pids,
            catalog,
        }
    }
}
impl<C: ControlPeer, S: SpawnPeer> AppControl for Dispatcher<C, S> {
    fn launch(&mut self, id: &AppId) -> Result<Value, String> {
        let mut state = self.state.lock().map_err(|_| "dispatcher state poisoned")?;
        if state.slots.contains(id) {
            return Ok(json!({"id":id.as_str()}));
        }
        let fd = state
            .control
            .as_mut()
            .ok_or("control_disconnected")?
            .mint_client(id.as_str(), "app")?;
        let pid = state.spawn.spawn(id, &fd)?;
        state.slots.push(id.clone());
        state.slot_pids.insert(id.clone(), pid);
        record_pid(&mut state, id, pid);
        Ok(json!({"id":id.as_str()}))
    }
    fn stop(&mut self, id: &AppId) -> Result<Value, String> {
        let mut s = self.state.lock().map_err(|_| "dispatcher state poisoned")?;
        s.slots.retain(|x| x != id);
        if let Some(pid) = s.slot_pids.remove(id) {
            s.pids.lock().unwrap().remove(&pid);
        }
        Ok(json!({"id":id.as_str()}))
    }
    fn activate(&mut self, id: &AppId) -> Result<Value, String> {
        let s = self.state.lock().map_err(|_| "dispatcher state poisoned")?;
        if s.slots.contains(id) {
            Ok(json!({"id":id.as_str()}))
        } else {
            Err("app is not running".into())
        }
    }
    fn identify_pid(&mut self, pid: i32) -> Result<Value, String> {
        let mut p = self.pids.lock().map_err(|_| "pid table poisoned")?;
        let identity = p.get(&pid).cloned().ok_or("unknown_pid")?;
        if read_proc_starttime(pid) != Some(identity.start_time) {
            p.remove(&pid);
            return Err("unknown_pid".into());
        }
        if self.catalog.find(identity.app_id.as_str()).is_none() {
            return Err("unknown_pid".into());
        }
        Ok(json!({"app_id":identity.app_id.as_str(),"start_time":identity.start_time}))
    }
}

#[cfg(test)]
impl<C: ControlPeer, S: SpawnPeer> AppControl for SharedState<C, S> {
    fn launch(&mut self, id: &AppId) -> Result<Value, String> {
        let cat = Arc::new(self.lock().map_err(|_| "state poisoned")?.catalog.clone());
        Dispatcher::new(self.clone(), cat).launch(id)
    }
    fn stop(&mut self, id: &AppId) -> Result<Value, String> {
        let cat = Arc::new(self.lock().map_err(|_| "state poisoned")?.catalog.clone());
        Dispatcher::new(self.clone(), cat).stop(id)
    }
    fn activate(&mut self, id: &AppId) -> Result<Value, String> {
        let cat = Arc::new(self.lock().map_err(|_| "state poisoned")?.catalog.clone());
        Dispatcher::new(self.clone(), cat).activate(id)
    }
    fn identify_pid(&mut self, pid: i32) -> Result<Value, String> {
        let cat = Arc::new(self.lock().map_err(|_| "state poisoned")?.catalog.clone());
        Dispatcher::new(self.clone(), cat).identify_pid(pid)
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
    state.pids.lock().unwrap().clear();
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
            state.pids.lock().unwrap().clear();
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
            .pids
            .lock()
            .unwrap()
            .get(&event.pid)
            .is_some_and(|identity| identity.app_id == event.id)
        {
            state.pids.lock().unwrap().remove(&event.pid);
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
        guard.pids.lock().unwrap().clear();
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

#[derive(Debug, PartialEq, Eq)]
enum WorkerQueueError {
    Full,
    Disconnected,
}
fn enqueue_worker(tx: &mpsc::SyncSender<Message>, req: &Message) -> Result<(), WorkerQueueError> {
    tx.try_send(req.clone()).map_err(|e| match e {
        mpsc::TrySendError::Full(_) => WorkerQueueError::Full,
        mpsc::TrySendError::Disconnected(_) => WorkerQueueError::Disconnected,
    })
}

/// Serve broker requests; handlers run on a single worker without holding the bus lock.
pub fn serve_bus<C, S>(
    bus: Bus,
    dispatcher: Dispatcher<C, S>,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> Result<(), String>
where
    C: ControlPeer + Send + 'static,
    S: SpawnPeer + Send + 'static,
{
    let (tx, rx) = mpsc::sync_channel::<Message>(16);
    let worker_bus = bus.clone();
    let worker_catalog = dispatcher.catalog.clone();
    let worker_state = dispatcher.state.clone();
    let worker_pids = dispatcher.pids.clone();
    std::thread::spawn(move || {
        let mut worker = Dispatcher {
            state: worker_state,
            pids: worker_pids,
            catalog: worker_catalog.clone(),
        };
        while let Ok(req) = rx.recv() {
            let result = handle_dispatcher_message(&req, &worker_catalog, &mut worker);
            if let Ok(mut b) = worker_bus.lock() {
                match result {
                    Ok(v) => {
                        let _ = b.reply(&req, v);
                    }
                    Err(e) => {
                        let _ = b.reply_error(&req, "refused", &e);
                    }
                }
            }
        }
    });
    while !stop.load(std::sync::atomic::Ordering::SeqCst) {
        let result = {
            bus.lock()
                .map_err(|_| "bus poisoned")?
                .recv(Duration::from_millis(20))
        };
        match result {
            Ok(req) if req.kind == Kind::Request => {
                let from = req.from.as_deref().unwrap_or("");
                if req.op == "identify_pid" {
                    if from != albox_ipc::broker::BROKER_ID {
                        let _ = bus.lock().unwrap().reply_error(
                            &req,
                            "permission_denied",
                            "permission_denied",
                        );
                        continue;
                    }
                    let mut d = Dispatcher {
                        state: dispatcher.state.clone(),
                        pids: dispatcher.pids.clone(),
                        catalog: dispatcher.catalog.clone(),
                    };
                    let ans = crate::ipc::parse_request(&req)
                        .map_err(|e| format!("{e:?}"))
                        .and_then(|r| match r {
                            crate::ipc::Request::IdentifyPid(pid) => d.identify_pid(pid),
                            _ => Err("bad_request".into()),
                        });
                    let mut b = bus.lock().unwrap();
                    match ans {
                        Ok(v) => b.reply(&req, v).map_err(|e| e.to_string())?,
                        Err(e) => b
                            .reply_error(&req, "refused", &e)
                            .map_err(|e| e.to_string())?,
                    }
                    continue;
                }
                if !(from == "root" || from.starts_with("com.albox.system.")) {
                    let _ = bus.lock().unwrap().reply_error(
                        &req,
                        "permission_denied",
                        "permission_denied",
                    );
                    continue;
                }
                match enqueue_worker(&tx, &req) {
                    Ok(()) => {}
                    Err(WorkerQueueError::Full) => {
                        bus.lock()
                            .unwrap()
                            .reply_error(&req, "refused", "busy")
                            .map_err(|e| e.to_string())?;
                    }
                    Err(WorkerQueueError::Disconnected) => return Err("worker closed".into()),
                }
            }
            Err(IpcError::Timeout) => std::thread::sleep(Duration::from_millis(5)),
            Err(e) => return Err(format!("bus closed: {e}")),
            _ => {}
        }
    }
    Ok(())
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
        catalog_for_id("com.albox.app.launcher")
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
                .unwrap_or_else(|| Ok("com.albox.app.launcher".into()))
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
        fn stop(&mut self, id: &AppId) -> Result<(), String> {
            self.calls.push(format!("stop:{}", id.as_str()));
            Ok(())
        }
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

    struct TimedRegistry {
        started: Instant,
        available_after: Duration,
        calls: usize,
    }
    impl RegistryPeer for TimedRegistry {
        fn launcher_id(&mut self) -> Result<String, String> {
            self.calls += 1;
            if self.started.elapsed() >= self.available_after {
                Ok("com.albox.app.launcher".into())
            } else {
                Err("registry_unavailable".into())
            }
        }
    }
    #[test]
    fn bus_wait_constant_and_missing_broker_timeout() {
        let path =
            std::env::temp_dir().join(format!("no-dispatcher-broker-{}.sock", std::process::id()));
        assert_eq!(BUS_WAIT, Duration::from_secs(10));
        let start = Instant::now();
        assert!(connect_bus(&path, Duration::from_secs(1)).is_err());
        assert!(start.elapsed() >= Duration::from_millis(800));
        assert!(start.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn registry_waits_default_budget_then_stops() {
        let mut reg = FakeRegistry {
            values: VecDeque::from(vec![Err("registry_unavailable".into()); 100]),
            calls: 0,
        };
        let mut state = DispatcherState::new(catalog(), FakeSpawn::default());
        state.control = Some(FakeControl {
            fail_mint: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
            recorder: None,
        });
        let began = Instant::now();
        let error = start_launcher_state(
            &mut state,
            &mut reg,
            REGISTRY_BUDGET,
            Duration::from_secs(1),
        )
        .unwrap_err();
        assert_eq!(error.reason, "registry_unavailable");
        state
            .control
            .as_mut()
            .unwrap()
            .show_error(&error.reason)
            .unwrap();
        assert!(began.elapsed() >= Duration::from_secs(10));
        assert!(began.elapsed() <= Duration::from_secs(14));
        assert_eq!(state.spawn.calls, ["stop_all"]);
        assert!(state.restart_at.is_none());
        assert!(state
            .control
            .as_ref()
            .unwrap()
            .calls
            .contains(&"error:registry_unavailable".into()));
        println!("DISPATCHER_REGISTRY_WAIT PASS");
    }
    #[test]
    fn registry_late_bind_within_budget() {
        let mut reg = TimedRegistry {
            started: Instant::now(),
            available_after: Duration::from_secs(5),
            calls: 0,
        };
        let mut state = DispatcherState::new(catalog(), FakeSpawn::default());
        state.control = Some(FakeControl {
            fail_mint: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
            recorder: None,
        });
        let began = Instant::now();
        let id = start_launcher_state(
            &mut state,
            &mut reg,
            REGISTRY_BUDGET,
            Duration::from_secs(1),
        )
        .unwrap();
        assert_eq!(id.as_str(), "com.albox.app.launcher");
        assert!(began.elapsed() >= Duration::from_secs(5));
        assert!(began.elapsed() <= Duration::from_secs(9));
        assert_eq!(
            state.spawn.calls,
            ["stop_all", "spawn:com.albox.app.launcher"]
        );
        println!("DISPATCHER_REGISTRY_LATE_BIND PASS");
    }
    #[test]
    fn bus_closed_is_not_retried_as_registry_unavailable() {
        let mut reg = registry(Err("bus_closed".into()));
        let start = Instant::now();
        assert_eq!(
            registry_id(&mut reg, REGISTRY_BUDGET),
            Err("bus_closed".into())
        );
        assert!(start.elapsed() < Duration::from_secs(1));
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
        let mut reg = registry(Ok("com.albox.app.launcher".into()));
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
        assert_eq!(sp.calls, ["stop_all", "spawn:com.albox.app.launcher"]);
        assert_eq!(
            ctl.calls,
            ["mint:com.albox.app.launcher:launcher", "clear_error"]
        );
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
            (
                Ok("com.albox.app.launcher".into()),
                true,
                "mint_client_failed",
            ),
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
            assert!(sp
                .calls
                .iter()
                .all(|call| call != "spawn:com.albox.app.launcher"));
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
            let mut reg = registry(Ok("com.albox.app.launcher".into()));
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
        assert_eq!(reason, "registry_unavailable");
        assert!(sp
            .calls
            .iter()
            .all(|call| call != "spawn:com.albox.app.launcher"));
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
        assert!(g
            .spawn
            .calls
            .iter()
            .all(|c| c != "spawn:com.albox.app.launcher"));
        assert!(g.control.is_none());
        assert!(logs
            .iter()
            .any(|line| line == "DISPATCHER_LAUNCHER_FAILED reason=registry_unavailable"));
        assert!(recorder
            .lock()
            .unwrap()
            .contains(&"error:registry_unavailable".to_owned()));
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
            g.slots
                .push(AppId::parse(b"com.albox.app.launcher").unwrap());
        }
        let ctl = std::cell::RefCell::new(Some(control));
        let mut registry = registry(Ok("com.albox.app.launcher".into()));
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
                "spawn:com.albox.app.launcher",
                "stop_all",
                "spawn:com.albox.app.launcher",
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
        let mut reg = registry(Ok("com.albox.app.launcher".into()));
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
                "spawn:com.albox.app.launcher",
                "stop_all",
                "spawn:com.albox.app.launcher",
                "stop_all"
            ]
        );
        assert_eq!(g.spawn.live, 0);
    }

    #[test]
    fn identify_pid_returns_tracked_process_identity_and_cleans_stale_entries() {
        let state: SharedState<FakeControl, FakeSpawn> = Arc::new(Mutex::new(
            DispatcherState::new(catalog(), FakeSpawn::default()),
        ));
        let pid = std::process::id() as i32;
        let start_time = read_proc_starttime(pid).expect("current process stat");
        state.lock().unwrap().pids.lock().unwrap().insert(
            pid,
            PidIdentity {
                app_id: AppId::parse(b"com.albox.app.launcher").unwrap(),
                start_time,
            },
        );
        let mut control = state.clone();
        let got = control.identify_pid(pid).unwrap();
        assert_eq!(got["app_id"], "com.albox.app.launcher");
        assert_eq!(got["start_time"], start_time);
        assert!(got.get("preferences").is_none());
        state
            .lock()
            .unwrap()
            .pids
            .lock()
            .unwrap()
            .get_mut(&pid)
            .unwrap()
            .start_time += 1;
        assert_eq!(control.identify_pid(pid), Err("unknown_pid".into()));
        assert!(!state
            .lock()
            .unwrap()
            .pids
            .lock()
            .unwrap()
            .contains_key(&pid));
        println!("DISPATCHER_IDENTIFY_PID PASS");
    }

    #[test]
    fn launched_pid_is_identified_and_removed_by_stop_and_exit() {
        let pid = std::process::id() as i32;
        let spawn = FakeSpawn {
            pid_override: Some(pid),
            ..FakeSpawn::default()
        };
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
        let id = AppId::parse(b"com.albox.app.launcher").unwrap();
        control.launch(&id).unwrap();
        let start_time = read_proc_starttime(pid).unwrap();
        assert_eq!(
            state
                .lock()
                .unwrap()
                .pids
                .lock()
                .unwrap()
                .get(&pid)
                .map(|i| i.start_time),
            Some(start_time)
        );
        assert_eq!(
            control.identify_pid(pid).unwrap()["app_id"],
            "com.albox.app.launcher"
        );
        control.stop(&id).unwrap();
        assert!(!state
            .lock()
            .unwrap()
            .pids
            .lock()
            .unwrap()
            .contains_key(&pid));

        control.launch(&id).unwrap();
        assert_eq!(
            control.identify_pid(pid).unwrap()["app_id"],
            "com.albox.app.launcher"
        );
        state.lock().unwrap().spawn.exited.push_back(Exited {
            id: id.clone(),
            pid,
            status: 0,
        });
        process_exited(&mut state.lock().unwrap(), &mut |_| {}).unwrap();
        assert!(!state
            .lock()
            .unwrap()
            .pids
            .lock()
            .unwrap()
            .contains_key(&pid));
        println!("DISPATCHER_PID_LIFECYCLE PASS");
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
                "com.albox.app.launcher",
                &mut |line| logs.push(line.to_owned()),
            );
        }
        assert_eq!(
            logs,
            [
                "DISPATCHER_LAUNCHER_RESTART id=com.albox.app.launcher delay_ms=250",
                "DISPATCHER_LAUNCHER_RESTART id=com.albox.app.launcher delay_ms=1000",
                "DISPATCHER_LAUNCHER_CRASH_LOOP id=com.albox.app.launcher",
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
        let id = AppId::parse(b"com.albox.app.launcher").unwrap();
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
            line.starts_with(
                "DISPATCHER_LAUNCHER_EXIT id=com.albox.app.launcher pid=42 status=17 uptime_ms=",
            )
        }));
        assert!(logs.iter().any(
            |line| line == "DISPATCHER_LAUNCHER_RESTART id=com.albox.app.launcher delay_ms=250"
        ));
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
        let mut reg = registry(Ok("com.albox.app.launcher".into()));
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
        let id = AppId::parse(b"com.albox.app.launcher").unwrap();
        state.launch(&id).unwrap();
        state.launch(&id).unwrap();
        assert_eq!(
            state
                .lock()
                .unwrap()
                .spawn
                .calls
                .iter()
                .filter(|c| c.as_str() == "spawn:com.albox.app.launcher")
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
                .filter(|c| c.as_str() == "spawn:com.albox.app.launcher")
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
            conn.send_event(
                "exited",
                json!({"id":"com.albox.app.launcher","pid":77,"status":0}),
            )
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
                id: AppId::parse(b"com.albox.app.launcher").unwrap(),
                pid: 77,
                status: 0
            }]
        );
        server.join().unwrap();
        std::fs::remove_file(path).unwrap();
        let _ = Kind::Event;
    }

    #[test]
    fn stop_connection_buffers_exit_and_reports_error() {
        use albox_ipc::Connection;
        use std::os::unix::net::UnixListener;
        let path = std::env::temp_dir().join(format!(
            "dispatcher-stop-events-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let conn = Connection::new(stream, Duration::from_secs(2)).unwrap();
            let req = conn.receive().unwrap();
            assert_eq!(req.message.op, "stop");
            assert_eq!(req.message.payload, json!({"id":"a"}));
            assert!(req.fd.is_none());
            conn.send_event("exited", json!({"id":"a","pid":77,"status":0}))
                .unwrap();
            conn.reply(req.message.id, &req.message.op, json!({}), None)
                .unwrap();
            let req = conn.receive().unwrap();
            conn.reply_error(
                req.message.id,
                &req.message.op,
                "unknown_id",
                "app not tracked",
            )
            .unwrap();
        });
        let mut spawn = IpcSpawn::new(path.clone(), Duration::from_secs(9));
        let id = AppId::parse(b"a").unwrap();
        spawn.stop(&id).unwrap();
        assert_eq!(
            spawn.poll_exited().unwrap(),
            [Exited {
                id: id.clone(),
                pid: 77,
                status: 0
            }]
        );
        assert_eq!(spawn.stop(&id), Err("unknown_id".into()));
        server.join().unwrap();
        std::fs::remove_file(path).unwrap();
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
        let mut registry = registry(Ok("com.albox.app.launcher".into()));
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
        let fd = ctl
            .mint_client("com.albox.app.launcher", "com.albox.app.launcher")
            .unwrap();
        drop(fd);
        server_thread.join().unwrap();
        std::fs::remove_file(path).unwrap();
    }

    struct BrokerFixture {
        root: PathBuf,
        socket: PathBuf,
        broker: albox_ipc::broker::Broker,
    }
    fn broker_fixture(extra: usize) -> BrokerFixture {
        use albox_ipc::broker::{Broker, BrokerConfig};
        use std::os::unix::fs::PermissionsExt;
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "dispatcher-integration-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let ids = root.join("ids");
        std::fs::create_dir_all(&ids).unwrap();
        std::fs::set_permissions(&ids, std::fs::Permissions::from_mode(0o755)).unwrap();
        let exe = std::env::current_exe().unwrap();
        let uid = unsafe { libc::geteuid() };
        let mut names = vec![
            "com.albox.system.dispatcher".to_owned(),
            "com.albox.system.registry".to_owned(),
            "com.albox.system.probe".to_owned(),
        ];
        names.extend((0..extra).map(|n| format!("com.albox.system.probe-{n}")));
        for id in names {
            let file = ids.join(format!("{id}.toml"));
            std::fs::write(
                &file,
                format!("id='{id}'\nexe='{}'\nuid={uid}\n", exe.display()),
            )
            .unwrap();
            std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o644)).unwrap();
        }
        let socket = root.join("bus.sock");
        let mut cfg = BrokerConfig::new(&socket, &ids);
        cfg.root_uid = uid;
        cfg.trusted_owner = uid;
        let broker = Broker::start(cfg).unwrap();
        BrokerFixture {
            root,
            socket,
            broker,
        }
    }
    fn dispatcher_state(spawn: FakeSpawn) -> (Arc<Catalog>, SharedState<FakeControl, FakeSpawn>) {
        let catalog = Arc::new(catalog());
        let state = Arc::new(Mutex::new(DispatcherState::new((*catalog).clone(), spawn)));
        state.lock().unwrap().control = Some(FakeControl {
            fail_mint: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
            recorder: None,
        });
        (catalog, state)
    }
    fn run_dispatcher_bus(
        socket: &Path,
        catalog: Arc<Catalog>,
        state: SharedState<FakeControl, FakeSpawn>,
    ) -> (Bus, std::thread::JoinHandle<Result<(), String>>) {
        let bus = connect_bus(socket, Duration::from_secs(1)).unwrap();
        let th_bus = bus.clone();
        let d = Dispatcher::new(state, catalog);
        let handle = std::thread::spawn(move || {
            serve_bus(
                th_bus,
                d,
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
            )
        });
        (bus, handle)
    }

    #[test]
    fn registry_wait_and_late_bind_use_broker_transport() {
        use albox_ipc::BusClient;
        let fixture = broker_fixture(0);
        let (catalog, state) = dispatcher_state(FakeSpawn::default());
        let pid = std::process::id() as i32;
        state.lock().unwrap().pids.lock().unwrap().insert(
            pid,
            PidIdentity {
                app_id: AppId::parse(b"com.albox.app.launcher").unwrap(),
                start_time: read_proc_starttime(pid).unwrap(),
            },
        );
        let (bus, server) = run_dispatcher_bus(&fixture.socket, catalog, state.clone());
        let (root_tx, root_rx) = std::sync::mpsc::channel();
        let app_socket = fixture.socket.clone();
        let pids = state.lock().unwrap().pids.clone();
        let (app_go_tx, app_go_rx) = std::sync::mpsc::channel();
        let app = std::thread::spawn(move || {
            app_go_rx.recv().unwrap();
            let id = AppId::parse(b"com.albox.app.launcher").unwrap();
            let start = Instant::now();
            loop {
                let inserted = {
                    let mut table = pids.lock().unwrap();
                    if let std::collections::hash_map::Entry::Vacant(entry) = table.entry(pid) {
                        entry.insert(PidIdentity {
                            app_id: id.clone(),
                            start_time: read_proc_starttime(pid).unwrap(),
                        });
                        true
                    } else {
                        false
                    }
                };
                if inserted {
                    break;
                }
                assert!(start.elapsed() < Duration::from_secs(1));
                std::thread::sleep(Duration::from_millis(2));
            }
            let started = Instant::now();
            let _client = BusClient::connect(
                &app_socket,
                "com.albox.app.launcher",
                Duration::from_secs(1),
            )
            .unwrap();
            started.elapsed()
        });
        let registry_bus = bus.clone();
        let state_for_start = state.clone();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let start_thread = std::thread::spawn(move || {
            let mut registry = IpcRegistry::new(registry_bus);
            let mut guard = state_for_start.lock().unwrap();
            started_tx.send(()).unwrap();
            let began = Instant::now();
            let result = start_launcher_state(
                &mut guard,
                &mut registry,
                REGISTRY_BUDGET,
                Duration::from_secs(1),
            );
            if let Err(failure) = &result {
                guard
                    .control
                    .as_mut()
                    .unwrap()
                    .show_error(&failure.reason)
                    .unwrap();
            }
            (
                result.map_err(|e| e.reason),
                began.elapsed(),
                guard.spawn.calls.clone(),
                guard.control.as_ref().unwrap().calls.clone(),
            )
        });
        started_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        app_go_tx.send(()).unwrap();
        let root_socket = fixture.socket.clone();
        std::thread::spawn(move || {
            let mut root =
                BusClient::connect(&root_socket, "root", Duration::from_secs(1)).unwrap();
            let result = root.request(DISPATCHER_ID, "list", json!({}), Duration::from_secs(15));
            root_tx.send(result).unwrap();
        });
        assert!(app.join().unwrap() < Duration::from_secs(1));
        let (error, elapsed, spawn_calls, control_calls) = start_thread.join().unwrap();
        assert_eq!(error, Err("registry_unavailable".into()));
        assert!(elapsed >= Duration::from_secs(10) && elapsed <= Duration::from_secs(14));
        assert_eq!(spawn_calls, ["stop_all"]);
        assert!(control_calls
            .iter()
            .any(|c| c == "error:registry_unavailable"));
        assert!(root_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .is_ok());
        let mut late_registry = BusClient::connect(
            &fixture.socket,
            "com.albox.system.registry",
            Duration::from_secs(1),
        )
        .unwrap();
        assert!(matches!(
            late_registry.recv(Duration::from_millis(1500)),
            Err(IpcError::Timeout)
        ));
        assert_eq!(state.lock().unwrap().spawn.calls, ["stop_all"]);
        drop(late_registry);
        drop(bus);
        fixture.broker.shutdown();
        assert!(server.join().unwrap().is_err());
        let _ = std::fs::remove_dir_all(fixture.root);
        println!("DISPATCHER_REGISTRY_WAIT PASS");
        println!("DISPATCHER_BUS_CLIENT PASS");
    }

    #[test]
    fn registry_late_bind_broker_spawns_once() {
        use albox_ipc::BusClient;
        let fixture = broker_fixture(0);
        let (catalog, state) = dispatcher_state(FakeSpawn::default());
        let (bus, server) = run_dispatcher_bus(&fixture.socket, catalog, state.clone());
        let socket = fixture.socket.clone();
        let fake = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(5));
            let mut client =
                BusClient::connect(&socket, "com.albox.system.registry", Duration::from_secs(1))
                    .unwrap();
            let req = client.recv(Duration::from_secs(5)).unwrap();
            assert_eq!(req.op, "get");
            assert_eq!(req.from.as_deref(), Some(DISPATCHER_ID));
            assert_eq!(req.payload, json!({"key":"system.boot.launcher_app_id"}));
            client
                .reply(&req, json!({"value":"com.albox.app.launcher"}))
                .unwrap();
        });
        let mut registry = IpcRegistry::new(bus.clone());
        let began = Instant::now();
        let id = start_launcher_state(
            &mut state.lock().unwrap(),
            &mut registry,
            REGISTRY_BUDGET,
            Duration::from_secs(1),
        )
        .unwrap();
        assert_eq!(id.as_str(), "com.albox.app.launcher");
        assert!(
            began.elapsed() >= Duration::from_secs(5) && began.elapsed() <= Duration::from_secs(9)
        );
        fake.join().unwrap();
        assert_eq!(
            state.lock().unwrap().spawn.calls,
            ["stop_all", "spawn:com.albox.app.launcher"]
        );
        drop(bus);
        fixture.broker.shutdown();
        assert!(server.join().unwrap().is_err());
        let _ = std::fs::remove_dir_all(fixture.root);
        println!("DISPATCHER_REGISTRY_LATE_BIND PASS");
    }

    #[test]
    fn full_worker_channel_replies_busy_over_bus() {
        use albox_ipc::BusClient;
        let count = 22;
        let fixture = broker_fixture(count);
        let (catalog, state) = dispatcher_state(FakeSpawn {
            delay: Duration::from_secs(2),
            ..FakeSpawn::default()
        });
        let (_bus, server) = run_dispatcher_bus(&fixture.socket, catalog, state);
        let gate = Arc::new(std::sync::Barrier::new(count + 1));
        let mut workers = Vec::new();
        for i in 0..count {
            let socket = fixture.socket.clone();
            let gate = gate.clone();
            workers.push(std::thread::spawn(move || {
                let id = format!("com.albox.system.probe-{i}");
                let mut client = BusClient::connect(&socket, &id, Duration::from_secs(2)).unwrap();
                gate.wait();
                client.request(
                    DISPATCHER_ID,
                    "launch",
                    json!({"id":"com.albox.app.launcher"}),
                    Duration::from_secs(10),
                )
            }));
        }
        gate.wait();
        let results: Vec<_> = workers.into_iter().map(|w| w.join().unwrap()).collect();
        assert!(results.iter().any(|r|matches!(r,Err(IpcError::Remote{code,message}) if code=="refused"&&message=="busy")),"no request received busy: {results:?}");
        fixture.broker.shutdown();
        assert!(server.join().unwrap().is_err());
        let _ = std::fs::remove_dir_all(fixture.root);
    }
    #[test]
    fn broker_app_verify_during_spawn_does_not_take_state_lock() {
        let spawn = FakeSpawn {
            delay: Duration::from_millis(1500),
            pid_override: Some(std::process::id() as i32),
            ..FakeSpawn::default()
        };
        let catalog = Arc::new(catalog());
        let state: SharedState<FakeControl, FakeSpawn> =
            Arc::new(Mutex::new(DispatcherState::new((*catalog).clone(), spawn)));
        state.lock().unwrap().control = Some(FakeControl {
            fail_mint: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
            recorder: None,
        });
        let id = AppId::parse(b"com.albox.app.launcher").unwrap();
        let pid = std::process::id() as i32;
        state.lock().unwrap().pids.lock().unwrap().insert(
            pid,
            PidIdentity {
                app_id: id.clone(),
                start_time: read_proc_starttime(pid).unwrap(),
            },
        );
        let mut launch_dispatcher = Dispatcher::new(state.clone(), catalog.clone());
        let mut identify = Dispatcher::new(state, catalog);
        let launch_id = id.clone();
        let launch = std::thread::spawn(move || launch_dispatcher.launch(&launch_id));
        std::thread::sleep(Duration::from_millis(100));
        let started = Instant::now();
        assert_eq!(
            identify.identify_pid(pid).unwrap()["app_id"],
            "com.albox.app.launcher"
        );
        assert!(started.elapsed() < Duration::from_secs(1));
        launch.join().unwrap().unwrap();
        println!("BROKER_APP_VERIFY_DURING_SPAWN PASS");
    }

    #[test]
    fn bounded_worker_queue_reports_full() {
        let (tx, _rx) = mpsc::sync_channel(1);
        tx.send(Message::new(Kind::Request, 1, "occupied", json!({})))
            .unwrap();
        let req = Message::new(Kind::Request, 2, "busy-probe", json!({}));
        assert_eq!(enqueue_worker(&tx, &req), Err(WorkerQueueError::Full));
    }

    #[test]
    fn broker_bus_client_and_identify_policy() {
        use albox_ipc::{
            broker::{Broker, BrokerConfig},
            BusClient,
        };
        let tmp =
            std::env::temp_dir().join(format!("dispatcher-broker-test-{}", std::process::id()));
        let ids = tmp.join("ids");
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&ids).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&ids, std::fs::Permissions::from_mode(0o755)).unwrap();
        let exe = std::env::current_exe().unwrap();
        let uid = unsafe { libc::geteuid() };
        for id in [
            "com.albox.system.dispatcher",
            "com.albox.system.registry",
            "com.albox.system.probe",
        ] {
            std::fs::write(
                ids.join(format!("{id}.toml")),
                format!("id='{id}'\nexe='{}'\nuid={uid}\n", exe.display()),
            )
            .unwrap();
            std::fs::set_permissions(
                ids.join(format!("{id}.toml")),
                std::fs::Permissions::from_mode(0o644),
            )
            .unwrap();
        }
        let socket = tmp.join("bus.sock");
        let mut cfg = BrokerConfig::new(&socket, &ids);
        cfg.root_uid = uid;
        cfg.trusted_owner = uid;
        let broker = Broker::start(cfg).unwrap();
        let catalog = Arc::new(catalog());
        let slow_spawn = FakeSpawn {
            delay: Duration::from_millis(1500),
            ..FakeSpawn::default()
        };
        let state: SharedState<FakeControl, FakeSpawn> = Arc::new(Mutex::new(
            DispatcherState::new((*catalog).clone(), slow_spawn),
        ));
        state.lock().unwrap().control = Some(FakeControl {
            fail_mint: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
            recorder: None,
        });
        let pid = std::process::id() as i32;
        state.lock().unwrap().pids.lock().unwrap().insert(
            pid,
            PidIdentity {
                app_id: AppId::parse(b"com.albox.app.launcher").unwrap(),
                start_time: read_proc_starttime(pid).unwrap(),
            },
        );
        let dispatch = Dispatcher::new(state.clone(), catalog.clone());
        let bus = connect_bus(&socket, Duration::from_secs(1)).unwrap();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop2 = stop.clone();
        let bus2 = bus.clone();
        let server = std::thread::spawn(move || serve_bus(bus2, dispatch, stop2));
        let mut root = BusClient::connect(&socket, "root", Duration::from_secs(1)).unwrap();
        assert!(root
            .request(DISPATCHER_ID, "list", json!({}), Duration::from_secs(1))
            .is_ok());
        assert!(root
            .request(
                DISPATCHER_ID,
                "identify_pid",
                json!({"pid":pid}),
                Duration::from_secs(1)
            )
            .is_err());
        let mut probe =
            BusClient::connect(&socket, "com.albox.system.probe", Duration::from_secs(1)).unwrap();
        assert!(probe
            .request(DISPATCHER_ID, "list", json!({}), Duration::from_secs(1))
            .is_ok());
        assert!(probe
            .request(
                DISPATCHER_ID,
                "identify_pid",
                json!({"pid":pid}),
                Duration::from_secs(1)
            )
            .is_err());
        let launch = std::thread::spawn(move || {
            root.request(
                DISPATCHER_ID,
                "launch",
                json!({"id":"com.albox.app.launcher"}),
                Duration::from_secs(3),
            )
        });
        std::thread::sleep(Duration::from_millis(100));
        let verify_started = Instant::now();
        let mut app =
            BusClient::connect(&socket, "com.albox.app.launcher", Duration::from_secs(1)).unwrap();
        assert!(verify_started.elapsed() < Duration::from_secs(1));
        assert!(
            matches!(app.request(DISPATCHER_ID,"launch",json!({"id":"com.albox.app.launcher"}),Duration::from_secs(1)),Err(IpcError::Remote{ref code,..}) if code=="permission_denied")
        );
        assert!(launch.join().unwrap().is_ok());
        let socket2 = socket.clone();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let registry = std::thread::spawn(move || {
            let mut client = BusClient::connect(
                &socket2,
                "com.albox.system.registry",
                Duration::from_secs(1),
            )
            .unwrap();
            ready_tx.send(()).unwrap();
            let req = client.recv(Duration::from_secs(2)).unwrap();
            assert_eq!(req.op, "get");
            assert_eq!(req.from.as_deref(), Some(DISPATCHER_ID));
            assert_eq!(req.payload, json!({"key":"system.boot.launcher_app_id"}));
            client
                .reply(&req, json!({"value":"com.albox.app.launcher"}))
                .unwrap();
        });
        ready_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        let mut ipc_registry = IpcRegistry::new(bus.clone());
        let id = start_launcher_state(
            &mut state.lock().unwrap(),
            &mut ipc_registry,
            Duration::from_secs(1),
            Duration::from_secs(2),
        )
        .unwrap();
        assert_eq!(id.as_str(), "com.albox.app.launcher");
        assert!(state
            .lock()
            .unwrap()
            .spawn
            .calls
            .iter()
            .any(|c| c == "spawn:com.albox.app.launcher"));
        registry.join().unwrap();
        println!("DISPATCHER_LAUNCHER_KEY PASS");
        println!("IPC_START_LAUNCHER_STATE_FD_FLOW PASS");
        println!("DISPATCHER_BUS_CLIENT PASS");
        println!("DISPATCHER_IDENTIFY_BROKER_ONLY PASS");
        drop(probe);
        drop(app);
        drop(bus);
        broker.shutdown();
        assert!(server.join().unwrap().is_err());
        let _ = std::fs::remove_dir_all(tmp);
    }
}
