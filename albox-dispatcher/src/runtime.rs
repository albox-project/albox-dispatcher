//! Launcher startup orchestration and injectable control seams.
use crate::ipc::AppControl;
use crate::{Catalog, CatalogError};
use albox_dispatcher_api::{
    ActivateReply, AppStateData, AppStateEvent, AppStateGapEvent, DispatcherOp, DispatcherRequest,
    DispatcherServer, IdentifyPidReply, LaunchReply, ParseError, ReloadReply, RequestContext,
    ServiceError, SnapshotReply, SnapshotReplyAppsItem, SnapshotReplyCursor, StopReply,
    SubscribeReply, SubscribeReplyCursor,
};
use albox_ipc::broker::DISPATCHER_ID;
#[cfg(test)]
use albox_ipc::BusClient;
use albox_ipc::{
    recv_message, send_message, ConnectState, Connection, Cursor, Deadline,
    Error as IpcError, EventLog, Kind, Message, Received, ReconnectPolicy, ReconnectingBus,
    MAX_REPLY_LEN, MAX_REQUEST_LEN,
};
use serde_json::{json, Value};
use spawn_core::AppId;
use std::collections::{HashMap, HashSet, VecDeque};
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

pub const COMPOSITOR_ID: &str = "com.albox.system.compositor";
pub const BUS_SOCKET: &str = "/run/albox/ipc-broker.sock";
pub const SPAWN_SOCKET: &str = "/run/albox-spawn/spawn.sock";
pub const BUS_WAIT: Duration = Duration::from_secs(10);
pub const BUS_RECONNECT_INITIAL: Duration = Duration::from_millis(100);
pub const BUS_RECONNECT_MAX: Duration = Duration::from_secs(2);
const BUS_RECONNECT_SLICE: Duration = Duration::from_millis(25);
const BUS_CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const BUS_CLOSED_RESTART_DELAY: Duration = Duration::from_secs(1);
const ADOPT_RETRY_DELAY: Duration = Duration::from_millis(250);
const ADOPT_ABSENT_RETRY: Duration = Duration::from_secs(1);
pub const REGISTRY_BUDGET: Duration = Duration::from_secs(10);
pub const SPAWN_ACK_TIMEOUT: Duration = Duration::from_secs(30);
pub const IO_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY_DELAY: Duration = Duration::from_millis(50);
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompositorClient {
    pub label: String,
    pub kind: String,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompositorClients {
    pub epoch: u64,
    pub clients: Vec<CompositorClient>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpawnProc {
    pub id: AppId,
    pub pid: i32,
    pub start_time: u64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BusNotice {
    Connected {
        generation: u64,
    },
    PeerState {
        id: String,
        present: bool,
        instance_id: u64,
    },
}

/// Tracks the latest `(instance_id, present)` state observed for a watched peer.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PeerTracker {
    instance_id: u64,
    pub present: bool,
}
impl PeerTracker {
    pub fn reset(&mut self) {
        self.instance_id = 0;
        self.present = false;
    }
    /// Returns `true` only when a newer peer instance is reported present.
    pub fn update(&mut self, instance_id: u64, present: bool) -> bool {
        if instance_id > self.instance_id {
            self.instance_id = instance_id;
            self.present = present;
            present
        } else if instance_id == self.instance_id {
            if !present {
                self.present = false;
            }
            false
        } else {
            false
        }
    }
}

/// Injectable peer interfaces keep lifecycle ordering testable without root.
pub trait ControlPeer {
    fn list_clients(&mut self) -> Result<CompositorClients, String>;
    fn create_client(&mut self, label: &str, kind: &str) -> Result<OwnedFd, String>;
    fn activate_app(&mut self, _id: &str) -> Result<(), String> {
        Err("activate_unavailable".into())
    }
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
    fn list(&mut self) -> Result<Vec<SpawnProc>, String>;
    fn stop(&mut self, id: &AppId) -> Result<(), String>;
    fn stop_all(&mut self) -> Result<(), String>;
    fn spawn(&mut self, id: &AppId, fd: &OwnedFd) -> Result<i32, String>;
    fn poll_exited(&mut self) -> Result<Vec<Exited>, String> {
        Ok(Vec::new())
    }
}

/// Compositor control over the shared IPC broker connection.
#[derive(Clone)]
pub struct BusControl {
    bus: Bus,
    timeout: Duration,
}
impl BusControl {
    pub fn new(bus: Bus, timeout: Duration) -> Self {
        Self { bus, timeout }
    }
}
fn map_control_error(err: IpcError) -> String {
    match err {
        IpcError::Remote { code, .. } => code,
        IpcError::Timeout => IpcError::Timeout.to_string(),
        IpcError::Closed => "bus_closed".into(),
        other => other.to_string(),
    }
}
fn parse_compositor_clients(payload: &Value) -> Result<CompositorClients, String> {
    let obj = payload.as_object().ok_or("compositor_bad_reply")?;
    let epoch = obj
        .get("epoch")
        .and_then(Value::as_u64)
        .ok_or("compositor_bad_reply")?;
    let arr = obj
        .get("clients")
        .and_then(Value::as_array)
        .ok_or("compositor_bad_reply")?;
    let mut clients = Vec::with_capacity(arr.len());
    for item in arr {
        let o = item.as_object().ok_or("compositor_bad_reply")?;
        let label = o
            .get("label")
            .and_then(Value::as_str)
            .ok_or("compositor_bad_reply")?
            .to_owned();
        let kind = o
            .get("kind")
            .and_then(Value::as_str)
            .ok_or("compositor_bad_reply")?
            .to_owned();
        clients.push(CompositorClient { label, kind });
    }
    Ok(CompositorClients { epoch, clients })
}
impl ControlPeer for BusControl {
    fn list_clients(&mut self) -> Result<CompositorClients, String> {
        let reply = self
            .bus
            .request_json(COMPOSITOR_ID, "list_clients", json!({}), self.timeout)
            .map_err(map_control_error)?;
        parse_compositor_clients(&reply.payload)
    }
    fn create_client(&mut self, label: &str, kind: &str) -> Result<OwnedFd, String> {
        let payload = json!({"label": label, "kind": kind});
        let first = self
            .bus
            .request_with_fd(COMPOSITOR_ID, "create_client", payload.clone(), self.timeout);
        let received = match first {
            Err(IpcError::Remote { ref code, .. }) if code == "fd_limit" => self
                .bus
                .request_with_fd(COMPOSITOR_ID, "create_client", payload, self.timeout)
                .map_err(map_control_error)?,
            other => other.map_err(map_control_error)?,
        };
        received.fd.ok_or_else(|| "missing_client_fd".into())
    }
    fn activate_app(&mut self, id: &str) -> Result<(), String> {
        self.bus
            .request_json(COMPOSITOR_ID, "activate_app", json!({"label": id}), self.timeout)
            .map(drop)
            .map_err(map_control_error)
    }
}

fn is_fatal_connect_error(err: &IpcError) -> bool {
    matches!(err, IpcError::PathTooLong)
}
fn map_registry_error(e: IpcError) -> String {
    match e {
        IpcError::Timeout => "registry_unavailable".to_string(),
        IpcError::Closed => "bus_closed".to_string(),
        IpcError::Remote { code, .. } if code == "target_unavailable" => {
            "registry_unavailable".to_string()
        }
        IpcError::Remote { code, .. } => code,
        other => {
            eprintln!("DISPATCHER_BUS_REGISTRY_ERROR {other}");
            "bus_closed".to_string()
        }
    }
}
fn sleep_interruptible(duration: Duration, stop: &std::sync::atomic::AtomicBool) -> bool {
    let deadline = Instant::now() + duration;
    while !stop.load(std::sync::atomic::Ordering::SeqCst) {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return true;
        }
        std::thread::sleep(left.min(BUS_RECONNECT_SLICE));
    }
    false
}
fn reconnect_policy() -> ReconnectPolicy {
    ReconnectPolicy {
        initial_delay: BUS_RECONNECT_INITIAL,
        max_delay: BUS_RECONNECT_MAX,
        connect_timeout: BUS_CONNECT_TIMEOUT,
    }
}

struct BusInner {
    client: ReconnectingBus,
    max_delay: Duration,
}
#[derive(Clone)]
pub struct Bus(Arc<Mutex<BusInner>>);
enum BusSendError {
    Stale,
    Transport(IpcError),
}
enum ReconnectStep {
    Connected { state: ConnectState, generation: u64 },
    Backoff(Duration),
    Retry { err: IpcError, wait: Duration, uid_mismatch: bool },
    Fatal(String),
}
impl Bus {
    #[cfg(test)]
    fn disconnected(path: impl AsRef<Path>, expected_uid: u32) -> Self {
        Self::disconnected_with_policy(path, expected_uid, reconnect_policy())
    }
    #[cfg(test)]
    fn disconnected_with_policy(
        path: impl AsRef<Path>,
        expected_uid: u32,
        policy: ReconnectPolicy,
    ) -> Self {
        let max_delay = policy.max_delay;
        let client = ReconnectingBus::new(path, DISPATCHER_ID, expected_uid, policy);
        Self(Arc::new(Mutex::new(BusInner { client, max_delay })))
    }
    fn is_connected(&self) -> bool {
        self.0
            .lock()
            .map(|inner| inner.client.is_connected())
            .unwrap_or(false)
    }
    fn current_gen(&self) -> Option<u64> {
        let inner = self.0.lock().ok()?;
        inner.client.is_connected().then(|| inner.client.generation())
    }
    fn ensure_connected_step(&self) -> ReconnectStep {
        let mut inner = match self.0.lock() {
            Ok(g) => g,
            Err(_) => return ReconnectStep::Fatal("bus poisoned".into()),
        };
        match inner.client.ensure_connected() {
            Ok(ConnectState::Backoff(rem)) => ReconnectStep::Backoff(rem),
            Ok(state) => ReconnectStep::Connected {
                state,
                generation: inner.client.generation(),
            },
            Err(err) if is_fatal_connect_error(&err) => ReconnectStep::Fatal(err.to_string()),
            Err(err @ IpcError::UnexpectedPeerUid { .. }) => ReconnectStep::Retry {
                err,
                wait: inner.max_delay,
                uid_mismatch: true,
            },
            Err(err) => {
                let wait = inner.client.retry_after().unwrap_or(inner.max_delay);
                ReconnectStep::Retry {
                    err,
                    wait,
                    uid_mismatch: false,
                }
            }
        }
    }
    fn recv_for_gen(&self, expected: u64, timeout: Duration) -> Result<Message, IpcError> {
        let mut inner = self.0.lock().map_err(|_| IpcError::Closed)?;
        if !inner.client.is_connected() || inner.client.generation() != expected {
            return Err(IpcError::Closed);
        }
        let (_msg_gen, msg) = inner.client.recv(timeout)?;
        Ok(msg)
    }
    fn reply_for_gen(
        &self,
        expected: u64,
        req: &Message,
        payload: Value,
    ) -> Result<(), BusSendError> {
        let mut inner = self
            .0
            .lock()
            .map_err(|_| BusSendError::Transport(IpcError::Closed))?;
        if !inner.client.is_connected() || inner.client.generation() != expected {
            return Err(BusSendError::Stale);
        }
        inner
            .client
            .reply(expected, req, payload)
            .map_err(BusSendError::Transport)
    }
    fn reply_error_for_gen(
        &self,
        expected: u64,
        req: &Message,
        code: &str,
        msg: &str,
    ) -> Result<(), BusSendError> {
        let mut inner = self
            .0
            .lock()
            .map_err(|_| BusSendError::Transport(IpcError::Closed))?;
        if !inner.client.is_connected() || inner.client.generation() != expected {
            return Err(BusSendError::Stale);
        }
        inner
            .client
            .reply_error(expected, req, code, msg)
            .map_err(BusSendError::Transport)
    }
    fn send_event_for_gen(
        &self,
        expected: u64,
        to: &str,
        op: &str,
        payload: Value,
    ) -> Result<(), BusSendError> {
        let mut inner = self
            .0
            .lock()
            .map_err(|_| BusSendError::Transport(IpcError::Closed))?;
        if !inner.client.is_connected() || inner.client.generation() != expected {
            return Err(BusSendError::Stale);
        }
        inner
            .client
            .send_event(to, op, payload)
            .map_err(BusSendError::Transport)
    }
    fn request_json(
        &self,
        to: &str,
        op: &str,
        payload: Value,
        timeout: Duration,
    ) -> Result<Message, IpcError> {
        let mut inner = self.0.lock().map_err(|_| IpcError::Closed)?;
        if !inner.client.is_connected() {
            return Err(IpcError::Closed);
        }
        inner.client.request(to, op, payload, timeout)
    }
    fn request_with_fd(
        &self,
        to: &str,
        op: &str,
        payload: Value,
        timeout: Duration,
    ) -> Result<Received, IpcError> {
        let mut inner = self.0.lock().map_err(|_| IpcError::Closed)?;
        if !inner.client.is_connected() {
            return Err(IpcError::Closed);
        }
        inner.client.request_with_fd(to, op, payload, timeout)
    }
    pub fn watch_peer(&self, target_id: &str, timeout: Duration) -> Result<(bool, u64), IpcError> {
        let reply = self.request_json(
            albox_ipc::broker::BROKER_ID,
            "watch_peer",
            json!({"id": target_id}),
            timeout,
        )?;
        let bad = || IpcError::Remote {
            code: "bad_reply".into(),
            message: "watch_peer".into(),
        };
        let obj = reply.payload.as_object().ok_or_else(bad)?;
        let present = obj.get("present").and_then(Value::as_bool).ok_or_else(bad)?;
        let instance_id = obj
            .get("instance_id")
            .and_then(Value::as_u64)
            .ok_or_else(bad)?;
        Ok((present, instance_id))
    }
    fn request_for_registry(&self, timeout: Duration) -> Result<Message, IpcError> {
        self.request_json(
            "com.albox.system.registry",
            "get",
            json!({"key":"system.boot.launcher_app_id"}),
            timeout,
        )
    }
}
pub fn connect_bus(path: &Path, wait: Duration, expected_uid: u32) -> Result<Bus, String> {
    let policy = reconnect_policy();
    let max_delay = policy.max_delay;
    let mut client = ReconnectingBus::new(path, DISPATCHER_ID, expected_uid, policy);
    let deadline = Instant::now() + wait;
    let mut last = IpcError::Closed;
    while Instant::now() < deadline {
        match client.ensure_connected() {
            Ok(
                ConnectState::Connected
                | ConnectState::Reconnected
                | ConnectState::AlreadyConnected,
            ) => return Ok(Bus(Arc::new(Mutex::new(BusInner { client, max_delay })))),
            Err(e @ (IpcError::UnexpectedPeerUid { .. } | IpcError::PathTooLong)) => {
                return Err(e.to_string());
            }
            Ok(ConnectState::Backoff(rem)) => {
                let left = deadline.saturating_duration_since(Instant::now());
                if !left.is_zero() {
                    std::thread::sleep(rem.min(left));
                }
            }
            Err(e) => {
                let step = client.retry_after().unwrap_or(max_delay);
                last = e;
                let left = deadline.saturating_duration_since(Instant::now());
                if !left.is_zero() {
                    std::thread::sleep(step.min(left));
                }
            }
        }
    }
    Err(last.to_string())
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
        let reply = self
            .bus
            .request_for_registry(REGISTRY_TRY)
            .map_err(map_registry_error)?;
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
    connection_lost: bool,
    next_id: u64,
    events: VecDeque<Exited>,
}
impl IpcSpawn {
    pub fn new(path: PathBuf, timeout: Duration) -> Self {
        Self {
            path,
            timeout,
            connection: None,
            connection_lost: false,
            next_id: 1,
            events: VecDeque::new(),
        }
    }
    fn drop_connection(&mut self) {
        if self.connection.take().is_some() {
            self.connection_lost = true;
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
            self.drop_connection();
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
        if self.connection_lost {
            self.connection_lost = false;
            return Err("spawn_disconnected".into());
        }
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
    fn list(&mut self) -> Result<Vec<SpawnProc>, String> {
        let reply = self.request("list", json!({}), None)?;
        self.connection_lost = false;
        if reply.message.kind != Kind::Reply {
            return Err(error_code(&reply.message));
        }
        let arr = reply
            .message
            .payload
            .get("procs")
            .and_then(Value::as_array)
            .ok_or("spawn_bad_reply")?;
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            let obj = item.as_object().ok_or("spawn_bad_reply")?;
            let id_str = obj
                .get("id")
                .and_then(Value::as_str)
                .ok_or("spawn_bad_reply")?;
            let id = AppId::parse(id_str.as_bytes()).map_err(|_| "spawn_bad_reply")?;
            let pid = obj
                .get("pid")
                .and_then(Value::as_i64)
                .and_then(|n| i32::try_from(n).ok())
                .filter(|&p| p > 0)
                .ok_or("spawn_bad_reply")?;
            let start_time = obj
                .get("start_time")
                .and_then(Value::as_u64)
                .ok_or("spawn_bad_reply")?;
            out.push(SpawnProc {
                id,
                pid,
                start_time,
            });
        }
        Ok(out)
    }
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
            self.connection_lost = false;
            return Err(error);
        }
        Ok(self.events.drain(..).collect())
    }
}

/// Peers report errors as text, so a timeout is known by its message.
fn is_timeout(error: &str) -> bool {
    error == IpcError::Timeout.to_string()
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
        .create_client(id.as_str(), "launcher")
        .map_err(|_| "create_client_failed".to_owned())?;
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
    live_launcher: Arc<Mutex<Option<AppId>>>,
    launcher: Option<RunningLauncher>,
    last_launcher_id: Option<AppId>,
    restart_at: Option<Instant>,
    restart_is_crash_retry: bool,
    supervisor: LauncherSupervisor,
    events: EventLog,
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

fn sync_live_launcher<C, S>(state: &DispatcherState<C, S>) {
    let next = if state.control.is_some() {
        state.launcher.as_ref().and_then(|l| {
            if state.catalog.find(l.id.as_str()).is_some()
                && state.slot_pids.get(&l.id) == Some(&l.pid)
            {
                Some(l.id.clone())
            } else {
                None
            }
        })
    } else {
        None
    };
    if let Ok(mut live) = state.live_launcher.lock() {
        *live = next;
    }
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
fn event_epoch() -> u64 {
    use std::sync::{
        atomic::{AtomicU64, Ordering},
        OnceLock,
    };
    static SEED: OnceLock<u64> = OnceLock::new();
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let seed = *SEED.get_or_init(|| {
        let mut bytes = [0u8; 8];
        let _ = std::fs::File::open("/dev/urandom").and_then(|mut f| {
            use std::io::Read;
            f.read_exact(&mut bytes)
        });
        u64::from_ne_bytes(bytes)
    });
    seed.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed))
}

fn push_app_state<C, S>(state: &mut DispatcherState<C, S>, data: AppStateData) {
    state
        .events
        .push(serde_json::to_value(data).expect("app_state data serializes"));
}

impl<C, S> DispatcherState<C, S> {
    fn snapshot_reply(&self) -> SnapshotReply {
        let head = self.events.head();
        SnapshotReply {
            apps: self
                .catalog
                .list()
                .map(|a| SnapshotReplyAppsItem {
                    id: a.id.clone(),
                    name: a.name.clone(),
                    icon: a.icon.clone(),
                })
                .collect(),
            running: self
                .slots
                .iter()
                .map(|id| id.as_str().to_owned())
                .collect(),
            cursor: SnapshotReplyCursor {
                epoch: head.epoch,
                seq: head.seq,
            },
        }
    }
    #[cfg(test)]
    fn snapshot(&self) -> Value {
        serde_json::to_value(self.snapshot_reply()).expect("snapshot reply serializes")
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
            live_launcher: Arc::new(Mutex::new(None)),
            launcher: None,
            last_launcher_id: None,
            restart_at: None,
            restart_is_crash_retry: false,
            supervisor: LauncherSupervisor::default(),
            events: EventLog::new(event_epoch(), 128),
        }
    }
}
type SharedCatalog = Arc<RwLock<Catalog>>;
pub struct Dispatcher<C, S> {
    pub state: SharedState<C, S>,
    pub pids: PidTable,
    /// Kept outside the state, which is locked while an app starts.
    pub catalog: SharedCatalog,
    scan: fn() -> Result<Catalog, CatalogError>,
}
impl<C, S> Dispatcher<C, S> {
    pub fn new(state: SharedState<C, S>, catalog: Arc<Catalog>) -> Self {
        let pids = state.lock().unwrap().pids.clone();
        Self {
            state,
            pids,
            catalog: Arc::new(RwLock::new((*catalog).clone())),
            scan: Catalog::system,
        }
    }
    /// Scan the apps again and tell the launcher when they changed.
    fn reload(&self) -> Result<Value, String> {
        let next = (self.scan)().map_err(|e| format!("catalog: {e:?}"))?;
        let mut state = self.state.lock().map_err(|_| "dispatcher state poisoned")?;
        if state.catalog != next {
            *self.catalog.write().map_err(|_| "catalog poisoned")? = next.clone();
            state.catalog = next;
            push_app_state(&mut state, AppStateData::AppsChanged);
        }
        serde_json::to_value(ReloadReply {}).map_err(|e| e.to_string())
    }
}
impl<C: ControlPeer, S: SpawnPeer> AppControl for Dispatcher<C, S> {
    fn launch(&mut self, id: &AppId) -> Result<Value, String> {
        let mut state = self.state.lock().map_err(|_| "dispatcher state poisoned")?;
        if state.slots.contains(id) {
            // The launcher is always there and cannot be activated.
            if state.launcher.as_ref().map(|l| &l.id) != Some(id) {
                state
                    .control
                    .as_mut()
                    .ok_or("control_disconnected")?
                    .activate_app(id.as_str())?;
            }
            return serde_json::to_value(LaunchReply {
                id: id.as_str().to_owned(),
            })
            .map_err(|e| e.to_string());
        }
        let fd = state
            .control
            .as_mut()
            .ok_or("control_disconnected")?
            .create_client(id.as_str(), "app")?;
        let pid = state.spawn.spawn(id, &fd)?;
        state.slots.push(id.clone());
        state.slot_pids.insert(id.clone(), pid);
        sync_live_launcher(&state);
        record_pid(&mut state, id, pid);
        push_app_state(
            &mut state,
            AppStateData::Started {
                id: id.as_str().to_owned(),
                pid: i64::from(pid),
            },
        );
        // The app did start, so a refusal here is not a failed launch.
        if let Some(Err(error)) = state
            .control
            .as_mut()
            .map(|control| control.activate_app(id.as_str()))
        {
            eprintln!(
                "DISPATCHER_ACTIVATE_FAILED id={} error={error}",
                id.as_str()
            );
        }
        serde_json::to_value(LaunchReply {
            id: id.as_str().to_owned(),
        })
        .map_err(|e| e.to_string())
    }
    fn stop(&mut self, id: &AppId) -> Result<Value, String> {
        let mut s = self.state.lock().map_err(|_| "dispatcher state poisoned")?;
        if !s.slots.contains(id) {
            return Err("app is not running".into());
        }
        s.spawn.stop(id)?;
        let _ = process_exited(&mut s, &mut |_| {});
        if s.slots.contains(id) {
            s.slots.retain(|x| x != id);
            if let Some(pid) = s.slot_pids.remove(id) {
                sync_live_launcher(&s);
                s.pids.lock().unwrap().remove(&pid);
                push_app_state(
                    &mut s,
                    AppStateData::Stopped {
                        id: id.as_str().to_owned(),
                        pid: i64::from(pid),
                    },
                );
            }
        }
        serde_json::to_value(StopReply {
            id: id.as_str().to_owned(),
        })
        .map_err(|e| e.to_string())
    }
    fn activate(&mut self, id: &AppId) -> Result<Value, String> {
        let mut s = self.state.lock().map_err(|_| "dispatcher state poisoned")?;
        if !s.slots.contains(id) {
            return Err("app is not running".into());
        }
        s.control
            .as_mut()
            .ok_or("control_disconnected")?
            .activate_app(id.as_str())?;
        serde_json::to_value(ActivateReply {
            id: id.as_str().to_owned(),
        })
        .map_err(|e| e.to_string())
    }
    fn identify_pid(&mut self, pid: i32) -> Result<Value, String> {
        let mut p = self.pids.lock().map_err(|_| "pid table poisoned")?;
        let identity = p.get(&pid).cloned().ok_or("unknown_pid")?;
        if read_proc_starttime(pid) != Some(identity.start_time) {
            p.remove(&pid);
            return Err("unknown_pid".into());
        }
        let catalog = self.catalog.read().map_err(|_| "catalog poisoned")?;
        if catalog.find(identity.app_id.as_str()).is_none() {
            return Err("unknown_pid".into());
        }
        serde_json::to_value(IdentifyPidReply {
            app_id: identity.app_id.as_str().to_owned(),
            start_time: identity.start_time,
        })
        .map_err(|e| e.to_string())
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
    fn create_client(detail: String) -> Self {
        Self {
            reason: "create_client_failed".into(),
            detail: Some(detail),
        }
    }
    fn spawn(code: String) -> Self {
        Self {
            reason: code.clone(),
            detail: Some(code),
        }
    }
    /// The compositor was too slow, which says nothing about the launcher.
    fn control_timeout(&self) -> bool {
        self.detail.as_deref().is_some_and(is_timeout)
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
        return Err(LauncherFailureInfo::new("launcher_id_occupied"));
    }
    let control = state
        .control
        .as_mut()
        .ok_or_else(|| LauncherFailureInfo::new("control_disconnected"))?;
    let fd = control
        .create_client(id.as_str(), "launcher")
        .map_err(LauncherFailureInfo::create_client)?;
    let started = Instant::now();
    let pid = state.spawn.spawn(&id, &fd).map_err(|e| {
        LauncherFailureInfo::spawn(if started.elapsed() >= spawn_timeout {
            "spawn_timeout".into()
        } else {
            e
        })
    })?;
    if started.elapsed() > spawn_timeout {
        return Err(LauncherFailureInfo::spawn("spawn_timeout".into()));
    }
    state.slots.push(id.clone());
    state.slot_pids.insert(id.clone(), pid);
    record_pid(state, &id, pid);
    push_app_state(
        state,
        AppStateData::Started {
            id: id.as_str().to_owned(),
            pid: i64::from(pid),
        },
    );
    state.launcher = Some(RunningLauncher {
        id: id.clone(),
        pid,
        started: Instant::now(),
    });
    sync_live_launcher(state);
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
            state.restart_is_crash_retry = false;
            on_log(&format!(
                "DISPATCHER_LAUNCHER_CRASH_LOOP id={id} reason=launcher-crash-loop"
            ));
        }
        LauncherFailure::RestartAfter(delay) => {
            state.restart_at = Some(Instant::now() + delay);
            state.restart_is_crash_retry = true;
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
) -> Result<Vec<Exited>, String> {
    let events = state.spawn.poll_exited()?;
    for event in &events {
        albox_ipc::debuglog::debug_line(DEBUG_LOG, "DISPATCHER_APP_EXIT", app_exit_fields(event));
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
            sync_live_launcher(state);
            state.slots.retain(|slot| slot != &event.id);
            push_app_state(
                state,
                AppStateData::Exited {
                    id: event.id.as_str().to_owned(),
                    pid: i64::from(event.pid),
                    status: i64::from(event.status),
                },
            );
        }
        if state
            .launcher
            .as_ref()
            .is_some_and(|l| l.id == event.id && l.pid == event.pid)
        {
            let launcher = state.launcher.take().expect("launcher matched");
            sync_live_launcher(state);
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
    Ok(events)
}

#[derive(Debug, PartialEq, Eq)]
enum AdoptError {
    SpawnList(String),
    CompositorList(String),
    ControlDisconnected,
    SpawnPoll(String),
}
impl std::fmt::Display for AdoptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AdoptError::SpawnList(e) => write!(f, "spawn list: {e}"),
            AdoptError::CompositorList(e) => write!(f, "compositor list_clients: {e}"),
            AdoptError::ControlDisconnected => write!(f, "control disconnected"),
            AdoptError::SpawnPoll(e) => write!(f, "spawn poll_exited: {e}"),
        }
    }
}

/// Reconcile dispatcher state with live `albox-spawn` and compositor state.
/// Never starts a launcher and never calls `stop_all()`.
fn adopt_state<C: ControlPeer, S: SpawnPeer, L: FnMut(&str)>(
    state: &mut DispatcherState<C, S>,
    on_log: &mut L,
) -> Result<(), AdoptError> {
    // Step 1: hard gate on both lists succeeding.
    let procs = state.spawn.list().map_err(AdoptError::SpawnList)?;
    let compositor = state
        .control
        .as_mut()
        .ok_or(AdoptError::ControlDisconnected)?
        .list_clients()
        .map_err(AdoptError::CompositorList)?;
    // Step 2: drain reaped exits before diffing so dead procs are not resurrected.
    let drained = process_exited(state, on_log).map_err(AdoptError::SpawnPoll)?;
    let exited_keys: HashSet<(AppId, i32)> = drained.into_iter().map(|e| (e.id, e.pid)).collect();

    // Step 3: filter, diff, and apply.
    let comp_by_label: HashMap<&str, &CompositorClient> = compositor
        .clients
        .iter()
        .map(|c| (c.label.as_str(), c))
        .collect();
    let mut filtered_procs = Vec::new();
    let mut spawn_by_id: HashMap<&str, &SpawnProc> = HashMap::new();
    for proc in &procs {
        if exited_keys.contains(&(proc.id.clone(), proc.pid)) {
            continue;
        }
        filtered_procs.push(proc);
    }
    for proc in &filtered_procs {
        spawn_by_id.insert(proc.id.as_str(), proc);
    }

    let mut new_slots = Vec::new();
    let mut new_slot_pids = HashMap::new();
    let mut new_pids = HashMap::new();
    let mut new_launcher: Option<RunningLauncher> = None;

    for proc in &filtered_procs {
        if let Some(client) = comp_by_label.get(proc.id.as_str()) {
            new_slots.push(proc.id.clone());
            new_slot_pids.insert(proc.id.clone(), proc.pid);
            if client.kind == "launcher" && new_launcher.is_none() {
                let started = state
                    .launcher
                    .as_ref()
                    .filter(|l| l.id == proc.id && l.pid == proc.pid)
                    .map_or_else(Instant::now, |l| l.started);
                new_launcher = Some(RunningLauncher {
                    id: proc.id.clone(),
                    pid: proc.pid,
                    started,
                });
            }
            if state.catalog.find(proc.id.as_str()).is_some()
                && proc.start_time > 0
                && read_proc_starttime(proc.pid) == Some(proc.start_time)
            {
                new_pids.insert(
                    proc.pid,
                    PidIdentity {
                        app_id: proc.id.clone(),
                        start_time: proc.start_time,
                    },
                );
            } else {
                on_log(&format!(
                    "DISPATCHER_ADOPT_PID_OMITTED id={} pid={} start_time={}",
                    proc.id.as_str(),
                    proc.pid,
                    proc.start_time
                ));
            }
        } else {
            // Orphan in albox-spawn with no compositor client: stop only that app.
            if let Err(e) = state.spawn.stop(&proc.id) {
                on_log(&format!(
                    "DISPATCHER_ADOPT_STOP_FAILED id={} error={e}",
                    proc.id.as_str()
                ));
            }
        }
    }

    let old_slot_pids = std::mem::take(&mut state.slot_pids);
    for (id, pid) in &old_slot_pids {
        if new_slot_pids.get(id) != Some(pid) && !exited_keys.contains(&(id.clone(), *pid)) {
            push_app_state(
                state,
                AppStateData::Exited {
                    id: id.as_str().to_owned(),
                    pid: i64::from(*pid),
                    status: -1,
                },
            );
        }
    }
    for (id, pid) in &new_slot_pids {
        if old_slot_pids.get(id) != Some(pid) {
            push_app_state(
                state,
                AppStateData::Started {
                    id: id.as_str().to_owned(),
                    pid: i64::from(*pid),
                },
            );
        }
    }

    state.slots = new_slots;
    state.slot_pids = new_slot_pids;
    *state.pids.lock().unwrap() = new_pids;
    state.launcher = new_launcher;
    sync_live_launcher(state);

    // Step 4: arm launcher start without launching here.
    if state.launcher.is_some() {
        state.restart_at = None;
        state.restart_is_crash_retry = false;
    } else if state.supervisor.enabled() && state.restart_at.is_none() {
        state.restart_at = Some(Instant::now());
        state.restart_is_crash_retry = false;
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
enum RestartOutcome {
    Idle,
    Started,
    RetryAfter,
    NeedsAdopt(Duration),
    Permanent,
}

fn try_scheduled_restart<C, S, R, L>(
    state: &mut DispatcherState<C, S>,
    registry: &mut R,
    registry_budget: Duration,
    spawn_timeout: Duration,
    now_elapsed: Duration,
    mut on_log: L,
    last_log: &mut Option<String>,
) -> RestartOutcome
where
    C: ControlPeer,
    S: SpawnPeer,
    R: RegistryPeer,
    L: FnMut(&str),
{
    if !state.supervisor.enabled() || state.restart_at.is_none_or(|at| Instant::now() < at) {
        return RestartOutcome::Idle;
    }
    state.restart_at = None;
    let err = match restart_launcher_state(state, registry, registry_budget, spawn_timeout) {
        Ok(_) => {
            *last_log = None;
            state.restart_is_crash_retry = false;
            return RestartOutcome::Started;
        }
        Err(failure) => failure,
    };
    let line = err.log_line();
    let is_needs_adopt = (err.reason == "create_client_failed"
        && matches!(
            err.detail.as_deref(),
            Some(
                "target_unavailable"
                    | "bus_closed"
                    | "control_disconnected"
                    | "duplicate_label"
                    | "launcher_exists"
            )
        ))
        || matches!(err.reason.as_str(), "already_running" | "spawn_timeout");
    if is_needs_adopt {
        if last_log.as_deref() != Some(&line) {
            on_log(&line);
            *last_log = Some(line);
        }
        return RestartOutcome::NeedsAdopt(ADOPT_RETRY_DELAY);
    }
    on_log(&line);
    *last_log = Some(line);
    if err.control_timeout()
        || (err.reason == "create_client_failed" && err.detail.as_deref() == Some("fd_limit"))
    {
        state.restart_at = Some(Instant::now() + LAUNCHER_BACKOFF[0]);
        return RestartOutcome::RetryAfter;
    }
    if err.reason == "bus_closed" {
        state.restart_at = Some(Instant::now() + BUS_CLOSED_RESTART_DELAY);
        return RestartOutcome::RetryAfter;
    }
    if !state.restart_is_crash_retry {
        return RestartOutcome::Permanent;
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
    RestartOutcome::RetryAfter
}

/// Reconcile with live compositor/spawn state and supervise the launcher without stopping apps.
#[allow(clippy::too_many_arguments)]
pub fn run_until<C, S, R, F, W, Stop, Log>(
    state: &SharedState<C, S>,
    mut connect: F,
    mut watch_peer: W,
    notices: mpsc::Receiver<BusNotice>,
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
    W: FnMut() -> Result<(bool, u64), IpcError>,
    Stop: FnMut() -> bool,
    Log: FnMut(&str),
{
    if let Ok(control) = connect() {
        if let Ok(mut guard) = state.lock() {
            guard.control = Some(control);
            sync_live_launcher(&guard);
        }
    }
    let mut tracker = PeerTracker::default();
    let mut needs_watch = true;
    let mut needs_adopt = true;
    let mut next_watch_at = Instant::now();
    let mut next_adopt_at = Instant::now();
    let mut last_watch_error: Option<String> = None;
    let mut last_adopt_error: Option<String> = None;
    let mut last_restart_log: Option<String> = None;

    while !should_stop() {
        while let Ok(notice) = notices.try_recv() {
            match notice {
                BusNotice::Connected { .. } => {
                    tracker.reset();
                    needs_watch = true;
                    next_watch_at = Instant::now();
                    needs_adopt = true;
                    next_adopt_at = Instant::now();
                }
                BusNotice::PeerState {
                    id,
                    present,
                    instance_id,
                } if id == COMPOSITOR_ID => {
                    if tracker.update(instance_id, present) {
                        needs_adopt = true;
                        next_adopt_at = Instant::now();
                    }
                }
                BusNotice::PeerState { .. } => {}
            }
        }
        if needs_watch && Instant::now() >= next_watch_at {
            match watch_peer() {
                Ok((present, instance_id)) => {
                    needs_watch = false;
                    last_watch_error = None;
                    if tracker.update(instance_id, present) {
                        needs_adopt = true;
                        next_adopt_at = Instant::now();
                    }
                }
                Err(e) => {
                    let msg = format!("dispatcher watch_peer failed: {e}");
                    if last_watch_error.as_deref() != Some(&msg) {
                        on_log(&msg);
                        last_watch_error = Some(msg);
                    }
                    next_watch_at = Instant::now() + ADOPT_RETRY_DELAY;
                }
            }
        }
        {
            let mut guard = match state.lock() {
                Ok(g) => g,
                Err(_) => return,
            };
            if guard.control.is_none() {
                if let Ok(control) = connect() {
                    guard.control = Some(control);
                    sync_live_launcher(&guard);
                }
            }
            if let Err(e) = process_exited(&mut guard, &mut on_log) {
                on_log(&format!("dispatcher spawn event failed: {e}"));
                needs_adopt = true;
                next_adopt_at = Instant::now();
            }
            if needs_adopt && Instant::now() >= next_adopt_at {
                match adopt_state(&mut guard, &mut on_log) {
                    Ok(()) => {
                        needs_adopt = false;
                        last_adopt_error = None;
                    }
                    Err(e) => {
                        let msg = format!("dispatcher adopt failed: {e}");
                        if last_adopt_error.as_deref() != Some(&msg) {
                            on_log(&msg);
                            last_adopt_error = Some(msg);
                        }
                        let delay = if tracker.present {
                            ADOPT_RETRY_DELAY
                        } else {
                            ADOPT_ABSENT_RETRY
                        };
                        next_adopt_at = Instant::now() + delay;
                    }
                }
            }
            if !needs_adopt {
                let now_elapsed = guard.supervisor.now();
                if let RestartOutcome::NeedsAdopt(delay) = try_scheduled_restart(
                    &mut guard,
                    registry,
                    registry_budget,
                    spawn_timeout,
                    now_elapsed,
                    &mut on_log,
                    &mut last_restart_log,
                ) {
                    needs_adopt = true;
                    next_adopt_at = Instant::now() + delay;
                }
            }
        }
        std::thread::sleep(RETRY_DELAY);
    }
    if let Ok(mut guard) = state.lock() {
        guard.control = None;
        sync_live_launcher(&guard);
    }
}

/// Production reconnect loop.
#[allow(clippy::too_many_arguments)]
pub fn run<C, S, R, F, W, Stop>(
    state: &SharedState<C, S>,
    connect: F,
    watch_peer: W,
    notices: mpsc::Receiver<BusNotice>,
    registry: &mut R,
    registry_budget: Duration,
    spawn_timeout: Duration,
    should_stop: Stop,
) where
    C: ControlPeer,
    S: SpawnPeer,
    R: RegistryPeer,
    F: FnMut() -> Result<C, String>,
    W: FnMut() -> Result<(bool, u64), IpcError>,
    Stop: FnMut() -> bool,
{
    run_until(
        state,
        connect,
        watch_peer,
        notices,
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

/// Debug sink name: `/run/albox-debug/dispatcher.log`, written only when it exists.
const DEBUG_LOG: &str = "dispatcher";

/// Fields of a `DISPATCHER_OP` debug line; runs only when a line is written.
fn op_fields<'a>(
    op: &'a str,
    id: &'a str,
    stage: &'a str,
    result: &'a str,
    ms_since_received: u128,
) -> impl FnOnce(&mut String) + 'a {
    move |line| {
        line.push_str(&format!(
            " op={op} id={id} stage={stage} result={result} ms_since_received={ms_since_received}"
        ));
    }
}

/// Fields of a `DISPATCHER_APP_EXIT` debug line.
fn app_exit_fields(event: &Exited) -> impl FnOnce(&mut String) + '_ {
    move |line| {
        line.push_str(&format!(
            " id={} pid={} status={}",
            event.id.as_str(),
            event.pid,
            event.status
        ));
    }
}

fn request_log(message: &Message, ok: bool) -> Option<String> {
    let from = message.from.as_deref()?;
    if !matches!(message.op.as_str(), "launch" | "stop" | "activate") {
        return None;
    }
    let request = crate::ipc::parse_request(message).ok()?;
    let id = match request {
        crate::ipc::Request::Launch(id)
        | crate::ipc::Request::Stop(id)
        | crate::ipc::Request::Activate(id) => id,
        _ => return None,
    };
    Some(format!(
        "DISPATCHER_REQUEST from={from} op={} id={} result={}",
        message.op,
        id.as_str(),
        if ok { "ok" } else { "refused" }
    ))
}

// Registry I/O must happen outside the state lock: the broker's PID verifier
// reads the independent PID table while registry requests are in flight.
fn launcher_authorized<C, S>(
    state: &SharedState<C, S>,
    registry: &mut impl RegistryPeer,
    from: &str,
) -> bool {
    let Ok(current) = registry.launcher_id() else {
        return false;
    };
    if current != from {
        return false;
    }
    let Ok(state) = state.lock() else {
        return false;
    };
    state.control.is_some()
        && state.catalog.find(from).is_some()
        && state.launcher.as_ref().is_some_and(|launcher| {
            launcher.id.as_str() == from && state.slot_pids.get(&launcher.id) == Some(&launcher.pid)
        })
}

struct WorkerServer<'a, C, S> {
    worker: &'a mut Dispatcher<C, S>,
    subscriber: &'a mut Option<(String, Cursor)>,
    app: bool,
}

impl<'a, C: ControlPeer, S: SpawnPeer> WorkerServer<'a, C, S> {
    fn refused(msg: impl Into<String>) -> ServiceError {
        ServiceError {
            code: "refused".into(),
            message: msg.into(),
        }
    }

    fn denied() -> ServiceError {
        ServiceError {
            code: "permission_denied".into(),
            message: "permission_denied".into(),
        }
    }

    fn clone_catalog(&self) -> Result<Catalog, ServiceError> {
        self.worker
            .catalog
            .read()
            .map(|c| c.clone())
            .map_err(|_| Self::refused("catalog poisoned"))
    }

    fn control_op<R: serde::de::DeserializeOwned>(
        &mut self,
        ctx: &RequestContext<'_>,
        raw_id: &str,
        make_req: impl FnOnce(AppId) -> crate::ipc::Request,
    ) -> Result<R, ServiceError> {
        let id = crate::ipc::parse_app_id(raw_id).map_err(|e| Self::refused(format!("{e:?}")))?;
        if self.app && ctx.from == id.as_str() {
            return Err(Self::refused("launcher_self_control"));
        }
        let catalog = self.clone_catalog()?;
        let val = crate::ipc::handle(make_req(id), &catalog, self.worker).map_err(Self::refused)?;
        serde_json::from_value(val).map_err(|e| Self::refused(e.to_string()))
    }
}

impl<'a, C: ControlPeer, S: SpawnPeer> DispatcherServer for WorkerServer<'a, C, S> {
    fn list(
        &mut self,
        _ctx: &RequestContext<'_>,
        _req: albox_dispatcher_api::ListPayload,
    ) -> Result<albox_dispatcher_api::ListReply, ServiceError> {
        let catalog = self.clone_catalog()?;
        let val = crate::ipc::handle(crate::ipc::Request::List, &catalog, self.worker)
            .map_err(Self::refused)?;
        serde_json::from_value(val).map_err(|e| Self::refused(e.to_string()))
    }

    fn snapshot(
        &mut self,
        _ctx: &RequestContext<'_>,
        _req: albox_dispatcher_api::SnapshotPayload,
    ) -> Result<SnapshotReply, ServiceError> {
        self.worker
            .state
            .lock()
            .map(|s| s.snapshot_reply())
            .map_err(|_| Self::refused("state poisoned"))
    }

    fn subscribe(
        &mut self,
        ctx: &RequestContext<'_>,
        p: albox_dispatcher_api::SubscribePayload,
    ) -> Result<SubscribeReply, ServiceError> {
        let cursor = Cursor {
            epoch: p.epoch,
            seq: p.seq,
        };
        let replay = self
            .worker
            .state
            .lock()
            .map_err(|_| Self::refused("state poisoned"))
            .and_then(|state| {
                state.events.since(cursor).map_err(|gap| ServiceError {
                    code: "gap".into(),
                    message: format!("gap epoch={} seq={}", gap.epoch, gap.seq),
                })
            });
        match replay {
            Ok(_) => {
                *self.subscriber = Some((ctx.from.to_owned(), cursor));
                Ok(SubscribeReply {
                    cursor: SubscribeReplyCursor {
                        epoch: cursor.epoch,
                        seq: cursor.seq,
                    },
                })
            }
            Err(e) => {
                *self.subscriber = None;
                Err(e)
            }
        }
    }

    fn launch(
        &mut self,
        ctx: &RequestContext<'_>,
        p: albox_dispatcher_api::LaunchPayload,
    ) -> Result<LaunchReply, ServiceError> {
        self.control_op(ctx, &p.id, crate::ipc::Request::Launch)
    }

    fn stop(
        &mut self,
        ctx: &RequestContext<'_>,
        p: albox_dispatcher_api::StopPayload,
    ) -> Result<StopReply, ServiceError> {
        self.control_op(ctx, &p.id, crate::ipc::Request::Stop)
    }

    fn activate(
        &mut self,
        ctx: &RequestContext<'_>,
        p: albox_dispatcher_api::ActivatePayload,
    ) -> Result<ActivateReply, ServiceError> {
        self.control_op(ctx, &p.id, crate::ipc::Request::Activate)
    }

    fn reload(
        &mut self,
        ctx: &RequestContext<'_>,
        _req: albox_dispatcher_api::ReloadPayload,
    ) -> Result<ReloadReply, ServiceError> {
        if ctx.from != "root" {
            return Err(Self::denied());
        }
        let val = self.worker.reload().map_err(Self::refused)?;
        serde_json::from_value(val).map_err(|e| Self::refused(e.to_string()))
    }

    fn identify_pid(
        &mut self,
        _ctx: &RequestContext<'_>,
        _req: albox_dispatcher_api::IdentifyPidPayload,
    ) -> Result<IdentifyPidReply, ServiceError> {
        Err(Self::denied())
    }
}

// The worker and the tests share this result-to-log path: success is logged
// only after the actual peer operation acknowledges it.
fn execute_worker_request<C: ControlPeer, S: SpawnPeer, R: RegistryPeer>(
    req: &Message,
    worker: &mut Dispatcher<C, S>,
    registry: &mut R,
    subscriber: &mut Option<(String, Cursor)>,
    on_log: &mut impl FnMut(&str),
) -> Result<Value, String> {
    let received = Instant::now();
    let from = req.from.as_deref().unwrap_or("");
    let parsed = albox_dispatcher_api::parse_request(req);
    let app = from.starts_with("com.albox.app.");
    let authorized = !app || launcher_authorized(&worker.state, registry, from);
    if app && !authorized {
        *subscriber = None;
    }
    let result = if !authorized {
        Err("permission_denied".into())
    } else {
        match parsed {
            Ok(parsed_req) => {
                let ctx = RequestContext {
                    from,
                    msg_id: req.id,
                };
                let mut server = WorkerServer {
                    worker,
                    subscriber,
                    app,
                };
                albox_dispatcher_api::dispatch_parsed(&mut server, &ctx, parsed_req)
                    .map_err(|e| e.message)
            }
            Err(ParseError::UnknownOp) => Err("UnknownOp".into()),
            Err(ParseError::BadRequest(_)) => Err("BadRequest".into()),
        }
    };
    if let Some(line) = request_log(req, result.is_ok()) {
        on_log(&line);
    }
    if let Some(id) = reject_id(req) {
        let outcome = match &result {
            Ok(_) => "ok",
            Err(e) if e == "permission_denied" => "denied",
            Err(_) => "refused",
        };
        albox_ipc::debuglog::debug_line(
            DEBUG_LOG,
            "DISPATCHER_OP",
            op_fields(
                safe_op(&req.op),
                id.as_str(),
                "worker",
                outcome,
                received.elapsed().as_millis(),
            ),
        );
    }
    result
}

fn live_launcher_hint_matches(live_launcher: &Mutex<Option<AppId>>, from: &str) -> bool {
    live_launcher
        .lock()
        .ok()
        .and_then(|guard| guard.as_ref().map(|id| id.as_str() == from))
        .unwrap_or(false)
}

fn safe_op(op: &str) -> &'static str {
    DispatcherOp::parse(op)
        .map(DispatcherOp::as_str)
        .unwrap_or("other")
}

fn reject_id(req: &Message) -> Option<AppId> {
    match crate::ipc::parse_request(req).ok()? {
        crate::ipc::Request::Launch(id)
        | crate::ipc::Request::Stop(id)
        | crate::ipc::Request::Activate(id) => Some(id),
        _ => None,
    }
}

struct RejectLogger {
    counts: [usize; 4],
    suppressed: [bool; 4],
}

impl RejectLogger {
    fn new() -> Self {
        Self {
            counts: [0; 4],
            suppressed: [false; 4],
        }
    }

    fn log(
        &mut self,
        reason: &str,
        from: &str,
        req: &Message,
        on_reader_log: &mut impl FnMut(&str),
    ) {
        let op = safe_op(&req.op);
        let op_bucket = if op == "launch" { "launch" } else { "other" };
        let idx = match (reason, op_bucket) {
            ("state_busy", "launch") => 0,
            ("state_busy", _) => 1,
            ("queue_full", "launch") => 2,
            _ => 3,
        };
        if self.counts[idx] < 8 {
            self.counts[idx] += 1;
            let line = match reject_id(req) {
                Some(id) => format!(
                    "DISPATCHER_REJECT reason={reason} from={from} op={op} id={}",
                    id.as_str()
                ),
                None => format!("DISPATCHER_REJECT reason={reason} from={from} op={op}"),
            };
            on_reader_log(&line);
        } else if !self.suppressed[idx] {
            self.suppressed[idx] = true;
            on_reader_log(&format!(
                "DISPATCHER_REJECT suppressed=true bucket={reason}:{op_bucket}"
            ));
        }
    }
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
    serve_bus_with_hooks(
        bus,
        dispatcher,
        stop,
        None,
        |line| eprintln!("{line}"),
        |line| eprintln!("{line}"),
        |_, _, _| {},
    )
}

/// Serve broker requests in a reconnect loop until `stop` or a fatal error.
pub fn serve_bus_reconnecting<C, S>(
    bus: Bus,
    dispatcher: Dispatcher<C, S>,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> Result<(), String>
where
    C: ControlPeer + Send + 'static,
    S: SpawnPeer + Send + 'static,
{
    serve_bus_reconnecting_with_notices(bus, dispatcher, stop, None)
}

/// Serve broker requests in a reconnect loop and forward connection / peer-state notices.
pub fn serve_bus_reconnecting_with_notices<C, S>(
    bus: Bus,
    dispatcher: Dispatcher<C, S>,
    stop: Arc<std::sync::atomic::AtomicBool>,
    notices: Option<mpsc::Sender<BusNotice>>,
) -> Result<(), String>
where
    C: ControlPeer + Send + 'static,
    S: SpawnPeer + Send + 'static,
{
    serve_bus_reconnecting_with_hooks(bus, dispatcher, stop, notices, |line| eprintln!("{line}"))
}

fn serve_bus_reconnecting_with_hooks<C, S>(
    bus: Bus,
    dispatcher: Dispatcher<C, S>,
    stop: Arc<std::sync::atomic::AtomicBool>,
    notices: Option<mpsc::Sender<BusNotice>>,
    mut on_log: impl FnMut(&str) + Send + 'static,
) -> Result<(), String>
where
    C: ControlPeer + Send + 'static,
    S: SpawnPeer + Send + 'static,
{
    while !stop.load(std::sync::atomic::Ordering::SeqCst) {
        if !bus.is_connected() {
            match bus.ensure_connected_step() {
                ReconnectStep::Connected { state, generation } => {
                    if state != ConnectState::AlreadyConnected {
                        on_log(&format!("DISPATCHER_BUS_RECONNECTED generation={generation}"));
                        if let Some(tx) = &notices {
                            let _ = tx.send(BusNotice::Connected { generation });
                        }
                    }
                }
                ReconnectStep::Backoff(rem) => {
                    if !sleep_interruptible(rem, &stop) {
                        return Ok(());
                    }
                    continue;
                }
                ReconnectStep::Retry {
                    err,
                    wait,
                    uid_mismatch,
                } => {
                    if uid_mismatch {
                        on_log(&format!(
                            "DISPATCHER_BUS_RECONNECT_UID_MISMATCH delay_ms={} {err}",
                            wait.as_millis()
                        ));
                    } else {
                        on_log(&format!(
                            "DISPATCHER_BUS_RECONNECT_FAILED delay_ms={} {err}",
                            wait.as_millis()
                        ));
                    }
                    if !sleep_interruptible(wait, &stop) {
                        return Ok(());
                    }
                    continue;
                }
                ReconnectStep::Fatal(err) => {
                    on_log(&format!("DISPATCHER_BUS_RECONNECT_FATAL {err}"));
                    return Err(format!("bus fatal: {err}"));
                }
            }
        }
        let session_dispatcher = Dispatcher {
            state: dispatcher.state.clone(),
            pids: dispatcher.pids.clone(),
            catalog: dispatcher.catalog.clone(),
            scan: dispatcher.scan,
        };
        match serve_bus_with_hooks(
            bus.clone(),
            session_dispatcher,
            stop.clone(),
            notices.clone(),
            |line| eprintln!("{line}"),
            |line| eprintln!("{line}"),
            |_, _, _| {},
        ) {
            Ok(()) => return Ok(()),
            Err(err) if !err.starts_with("bus closed:") => {
                on_log(&format!("DISPATCHER_BUS_SERVE_FATAL {err}"));
                return Err(err);
            }
            Err(err) => {
                on_log(&format!("DISPATCHER_BUS_CLOSED {err} reconnecting=true"));
            }
        }
    }
    Ok(())
}

fn serve_bus_with_hooks<C, S>(
    bus: Bus,
    dispatcher: Dispatcher<C, S>,
    stop: Arc<std::sync::atomic::AtomicBool>,
    notices: Option<mpsc::Sender<BusNotice>>,
    mut on_reader_log: impl FnMut(&str),
    mut on_worker_log: impl FnMut(&str) + Send + 'static,
    mut on_ingress: impl FnMut(&str, &str, &'static str),
) -> Result<(), String>
where
    C: ControlPeer + Send + 'static,
    S: SpawnPeer + Send + 'static,
{
    let Some(session_gen) = bus.current_gen() else {
        return Err("bus closed: disconnected".into());
    };
    let live_launcher = dispatcher
        .state
        .lock()
        .map_err(|_| "dispatcher state poisoned")?
        .live_launcher
        .clone();
    let mut reject_log = RejectLogger::new();
    let (tx, rx) = mpsc::sync_channel::<Message>(16);
    let session_stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let worker_stop = session_stop.clone();
    let worker_bus = bus.clone();
    let worker_catalog = dispatcher.catalog.clone();
    let worker_state = dispatcher.state.clone();
    let worker_pids = dispatcher.pids.clone();
    let scan = dispatcher.scan;
    let worker_handle = std::thread::spawn(move || {
        let mut worker = Dispatcher {
            state: worker_state,
            pids: worker_pids,
            catalog: worker_catalog,
            scan,
        };
        // The worker owns the subscription cursor. The log is the bounded live queue;
        // polling it under the state lock prevents a replay/live handover race.
        let mut subscriber: Option<(String, Cursor)> = None;
        let mut registry = IpcRegistry::new(worker_bus.clone());
        loop {
            let req = match rx.recv_timeout(Duration::from_millis(40)) {
                Ok(req) => Some(req),
                Err(mpsc::RecvTimeoutError::Timeout) => None,
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            };
            if let Some(req) = req {
                if worker_stop.load(std::sync::atomic::Ordering::SeqCst)
                    || worker_bus.current_gen() != Some(session_gen)
                {
                    continue;
                }
                let result = execute_worker_request(
                    &req,
                    &mut worker,
                    &mut registry,
                    &mut subscriber,
                    &mut on_worker_log,
                );
                match result {
                    Ok(v) => {
                        let _ = worker_bus.reply_for_gen(session_gen, &req, v);
                    }
                    Err(e) => {
                        let _ = worker_bus.reply_error_for_gen(
                            session_gen,
                            &req,
                            if e == "permission_denied" {
                                "permission_denied"
                            } else if e.starts_with("gap ") {
                                "gap"
                            } else {
                                "refused"
                            },
                            &e,
                        );
                    }
                }
            }
            if worker_stop.load(std::sync::atomic::Ordering::SeqCst) {
                break;
            }
            if let Some((ref id, ref mut cursor)) = subscriber {
                if !launcher_authorized(&worker.state, &mut registry, id) {
                    subscriber = None;
                    continue;
                }
                let pending = worker
                    .state
                    .lock()
                    .map_err(|_| "state poisoned".to_string())
                    .and_then(|state| {
                        state
                            .events
                            .since(*cursor)
                            .map_err(|gap| format!("gap epoch={} seq={}", gap.epoch, gap.seq))
                    });
                match pending {
                    Ok(events) => {
                        for event in events {
                            // A successful write is not a delivery acknowledgement. On disconnect
                            // the client must resume from its own saved cursor.
                            let sent = serde_json::from_value::<AppStateData>(event.data.clone())
                                .ok()
                                .and_then(|data| {
                                    let wire_event = AppStateEvent {
                                        epoch: event.epoch,
                                        seq: event.seq,
                                        data,
                                    };
                                    serde_json::to_value(&wire_event).ok().and_then(|payload| {
                                        worker_bus
                                            .send_event_for_gen(
                                                session_gen,
                                                id,
                                                "app_state",
                                                payload,
                                            )
                                            .ok()
                                    })
                                })
                                .is_some();
                            if !sent {
                                subscriber = None;
                                break;
                            }
                            *cursor = Cursor {
                                epoch: event.epoch,
                                seq: event.seq,
                            };
                        }
                    }
                    Err(_) => {
                        let head = worker.state.lock().ok().map(|s| s.events.head());
                        if let Some(head) = head {
                            if let Ok(payload) = serde_json::to_value(&AppStateGapEvent {
                                epoch: head.epoch,
                                seq: head.seq,
                            }) {
                                let _ = worker_bus.send_event_for_gen(
                                    session_gen,
                                    id,
                                    "app_state_gap",
                                    payload,
                                );
                            }
                        }
                        subscriber = None;
                    }
                }
            }
        }
    });
    let mut exit_err: Option<String> = None;
    while !stop.load(std::sync::atomic::Ordering::SeqCst) {
        let result = bus.recv_for_gen(session_gen, Duration::from_millis(20));
        match result {
            Ok(req) if req.kind == Kind::Request => {
                let from = req.from.as_deref().unwrap_or("");
                if DispatcherOp::parse(&req.op) == Some(DispatcherOp::IdentifyPid) {
                    if from != albox_ipc::broker::BROKER_ID {
                        match bus.reply_error_for_gen(
                            session_gen,
                            &req,
                            "permission_denied",
                            "permission_denied",
                        ) {
                            Ok(()) => continue,
                            Err(BusSendError::Stale) => {
                                exit_err = Some("bus closed: disconnected".into());
                                break;
                            }
                            Err(BusSendError::Transport(e)) => {
                                exit_err = Some(format!("bus closed: {e}"));
                                break;
                            }
                        }
                    }
                    let mut d = Dispatcher {
                        state: dispatcher.state.clone(),
                        pids: dispatcher.pids.clone(),
                        catalog: dispatcher.catalog.clone(),
                        scan,
                    };
                    let ans = match albox_dispatcher_api::parse_request(&req) {
                        Err(ParseError::UnknownOp) => Err("UnknownOp".into()),
                        Err(ParseError::BadRequest(_)) => Err("BadRequest".into()),
                        Ok(DispatcherRequest::IdentifyPid(p)) => crate::ipc::parse_pid(p.pid)
                            .map_err(|e| format!("{e:?}"))
                            .and_then(|pid| d.identify_pid(pid)),
                        Ok(_) => Err("bad_request".into()),
                    };
                    let send_res = match ans {
                        Ok(v) => bus.reply_for_gen(session_gen, &req, v),
                        Err(e) => bus.reply_error_for_gen(session_gen, &req, "refused", &e),
                    };
                    match send_res {
                        Ok(()) => continue,
                        Err(BusSendError::Stale) => {
                            exit_err = Some("bus closed: disconnected".into());
                            break;
                        }
                        Err(BusSendError::Transport(e)) => {
                            exit_err = Some(format!("bus closed: {e}"));
                            break;
                        }
                    }
                }
                if !(from == "root" || from.starts_with("com.albox.app.")) {
                    match bus.reply_error_for_gen(
                        session_gen,
                        &req,
                        "permission_denied",
                        "permission_denied",
                    ) {
                        Ok(()) => continue,
                        Err(BusSendError::Stale) => {
                            exit_err = Some("bus closed: disconnected".into());
                            break;
                        }
                        Err(BusSendError::Transport(e)) => {
                            exit_err = Some(format!("bus closed: {e}"));
                            break;
                        }
                    }
                }
                // Never make an unverified app wait behind a slow spawn. When the
                // state lock is busy, admit only the cached live launcher hint;
                // the worker still performs full launcher_authorized() verification.
                if from.starts_with("com.albox.app.") && dispatcher.state.try_lock().is_err() {
                    let hinted = live_launcher_hint_matches(&live_launcher, from);
                    if !hinted {
                        reject_log.log("state_busy", from, &req, &mut on_reader_log);
                        on_ingress(from, safe_op(&req.op), "state_busy");
                        match bus.reply_error_for_gen(
                            session_gen,
                            &req,
                            "permission_denied",
                            "permission_denied",
                        ) {
                            Ok(()) => continue,
                            Err(BusSendError::Stale) => {
                                exit_err = Some("bus closed: disconnected".into());
                                break;
                            }
                            Err(BusSendError::Transport(e)) => {
                                exit_err = Some(format!("bus closed: {e}"));
                                break;
                            }
                        }
                    }
                }
                match enqueue_worker(&tx, &req) {
                    Ok(()) => {
                        on_ingress(from, safe_op(&req.op), "enqueued");
                    }
                    Err(WorkerQueueError::Full) => {
                        reject_log.log("queue_full", from, &req, &mut on_reader_log);
                        on_ingress(from, safe_op(&req.op), "queue_full");
                        match bus.reply_error_for_gen(session_gen, &req, "refused", "busy") {
                            Ok(()) => {}
                            Err(BusSendError::Stale) => {
                                exit_err = Some("bus closed: disconnected".into());
                                break;
                            }
                            Err(BusSendError::Transport(e)) => {
                                exit_err = Some(format!("bus closed: {e}"));
                                break;
                            }
                        }
                    }
                    Err(WorkerQueueError::Disconnected) => {
                        exit_err = Some("worker closed".into());
                        break;
                    }
                }
            }
            Ok(ev)
                if ev.kind == Kind::Event
                    && ev.op == "peer_state"
                    && ev.from.as_deref() == Some(albox_ipc::broker::BROKER_ID) =>
            {
                if let (Some(tx), Some(obj)) = (&notices, ev.payload.as_object()) {
                    if let (Some(id), Some(present), Some(instance_id)) = (
                        obj.get("id").and_then(Value::as_str),
                        obj.get("present").and_then(Value::as_bool),
                        obj.get("instance_id").and_then(Value::as_u64),
                    ) {
                        let _ = tx.send(BusNotice::PeerState {
                            id: id.to_owned(),
                            present,
                            instance_id,
                        });
                    }
                }
            }
            Err(IpcError::Timeout) => std::thread::sleep(Duration::from_millis(5)),
            Err(e) => {
                exit_err = Some(format!("bus closed: {e}"));
                break;
            }
            _ => {}
        }
    }
    session_stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(tx);
    let _ = worker_handle.join();
    if let Some(err) = exit_err {
        return Err(err);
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

    fn connect_raw_root(path: &Path) -> UnixStream {
        let stream = UnixStream::connect(path).unwrap();
        let hello = Message::new(Kind::Request, 1, "hello", json!({"id": "root"}))
            .with_to(albox_ipc::broker::BROKER_ID);
        send_message(
            &stream,
            hello,
            MAX_REQUEST_LEN,
            None,
            Deadline::after(Duration::from_secs(2)),
        )
        .unwrap();
        let reply = recv_message(&stream, MAX_REPLY_LEN, Deadline::after(Duration::from_secs(2)))
            .unwrap();
        assert_eq!(reply.message.kind, Kind::Reply, "{:?}", reply.message);
        stream
    }

    fn send_routed_request(stream: &UnixStream, id: u64, op: &str, payload: Value) {
        let mut msg = Message::new(Kind::Request, id, op, payload);
        msg.to = Some(DISPATCHER_ID.to_owned());
        send_message(
            stream,
            msg,
            MAX_REQUEST_LEN,
            None,
            Deadline::after(Duration::from_secs(2)),
        )
        .unwrap();
    }

    fn connect(path: &Path, id: &str, wait: Duration) -> Result<BusClient, IpcError> {
        // SAFETY: geteuid has no preconditions.
        BusClient::connect(path, id, wait, unsafe { libc::geteuid() })
    }

    fn catalog() -> Catalog {
        catalog_for_id("com.albox.app.launcher")
    }

    fn catalog_for_id(app_id: &str) -> Catalog {
        catalog_for_ids(&[app_id])
    }
    fn catalog_for_ids(app_ids: &[&str]) -> Catalog {
        use std::os::unix::fs::PermissionsExt;
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "dispatcher-runtime-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        for app_id in app_ids {
            let app = root.join(app_id);
            std::fs::create_dir_all(&app).unwrap();
            let command = app.join("run");
            std::fs::write(&command, "#!/bin/sh\n").unwrap();
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&command, std::fs::Permissions::from_mode(0o755)).unwrap();
            std::fs::write(
                app.join("app.toml"),
                format!(
                    "id='{app_id}'\nname='Launcher'\nicon='i'\ncommand=['{}']\n",
                    command.display()
                ),
            )
            .unwrap();
            std::fs::set_permissions(&app, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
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
        fail_create: bool,
        fail_error: Option<String>,
        calls: Vec<String>,
        ready: VecDeque<Result<Option<u64>, String>>,
        poll_count: Option<Arc<std::sync::atomic::AtomicUsize>>,
    }
    impl ControlPeer for FakeControl {
        fn list_clients(&mut self) -> Result<CompositorClients, String> {
            self.calls.push("list_clients".into());
            if let Some(err) = self.fail_error.as_deref() {
                if err == "list_clients" {
                    return Err("target_unavailable".into());
                }
            }
            Ok(CompositorClients {
                epoch: 1,
                clients: Vec::new(),
            })
        }
        fn create_client(&mut self, label: &str, kind: &str) -> Result<OwnedFd, String> {
            self.calls.push(format!("create_client:{label}:{kind}"));
            if self.fail_create {
                return Err("failed".into());
            }
            if self.fail_error.as_deref() == Some("create_client_timeout") {
                return Err(IpcError::Timeout.to_string());
            }
            let (fd, _peer) = UnixStream::pair().unwrap();
            Ok(fd.into())
        }
        fn activate_app(&mut self, id: &str) -> Result<(), String> {
            self.calls.push(format!("activate:{id}"));
            if self.fail_error.as_deref() == Some("activate") {
                return Err("activate_failed".into());
            }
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
    struct SpawnGate {
        entered: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
    }
    #[derive(Default)]
    struct FakeSpawn {
        calls: Vec<String>,
        live: usize,
        fail: bool,
        fail_stop: bool,
        delay: Duration,
        exited: VecDeque<Exited>,
        pid_override: Option<i32>,
        spawn_gate: Option<SpawnGate>,
    }
    impl SpawnPeer for FakeSpawn {
        fn list(&mut self) -> Result<Vec<SpawnProc>, String> {
            self.calls.push("list".into());
            Ok(Vec::new())
        }
        fn stop(&mut self, id: &AppId) -> Result<(), String> {
            self.calls.push(format!("stop:{}", id.as_str()));
            if self.fail_stop {
                return Err("stop_failed".into());
            }
            Ok(())
        }
        fn stop_all(&mut self) -> Result<(), String> {
            self.calls.push("stop_all".into());
            self.live = 0;
            Ok(())
        }
        fn spawn(&mut self, id: &AppId, _fd: &OwnedFd) -> Result<i32, String> {
            self.calls.push(format!("spawn:{}", id.as_str()));
            if let Some(gate) = self.spawn_gate.take() {
                let _ = gate.entered.send(());
                let _ = gate.release.recv_timeout(Duration::from_secs(5));
            }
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
        assert!(connect_bus(&path, Duration::from_secs(1), unsafe { libc::geteuid() }).is_err());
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
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
        });
        let began = Instant::now();
        let error = restart_launcher_state(
            &mut state,
            &mut reg,
            REGISTRY_BUDGET,
            Duration::from_secs(1),
        )
        .unwrap_err();
        assert_eq!(error.reason, "registry_unavailable");
        assert!(began.elapsed() >= Duration::from_secs(10));
        assert!(began.elapsed() <= Duration::from_secs(14));
        assert_eq!(state.spawn.calls, [] as [&str; 0]);
        assert!(state.restart_at.is_none());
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
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
        });
        let began = Instant::now();
        let id = restart_launcher_state(
            &mut state,
            &mut reg,
            REGISTRY_BUDGET,
            Duration::from_secs(1),
        )
        .unwrap();
        assert_eq!(id.as_str(), "com.albox.app.launcher");
        assert!(began.elapsed() >= Duration::from_secs(5));
        assert!(began.elapsed() <= Duration::from_secs(9));
        assert_eq!(state.spawn.calls, ["spawn:com.albox.app.launcher"]);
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
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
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
        assert_eq!(ctl.calls, ["create_client:com.albox.app.launcher:launcher"]);
        assert_eq!(sp.live, 1);
        println!("LAUNCHER_START_ORDER PASS");
    }
    #[test]
    fn every_initialization_failure_has_no_spawn_and_error_reason() {
        let c = catalog();
        for (registry_result, fail_create, expected) in [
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
                "create_client_failed",
            ),
        ] {
            let mut ctl = FakeControl {
                fail_create,
                fail_error: None,
                calls: vec![],
                ready: VecDeque::new(),
                poll_count: None,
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
        }
        for (delay, expected) in [
            (Duration::ZERO, "spawn_failed"),
            (Duration::from_millis(5), "spawn_timeout"),
        ] {
            let mut ctl = FakeControl {
                fail_create: false,
                fail_error: None,
                calls: vec![],
                ready: VecDeque::new(),
                poll_count: None,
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
        }
        let mut ctl = FakeControl {
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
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
    fn run_logs_error_without_fallback() {
        let c = catalog();
        let control = FakeControl {
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::from([Ok(Some(7)), Err("closed".into())]),
            poll_count: None,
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
        let (_notice_tx, notice_rx) = mpsc::channel();
        run_until(
            &state,
            || ctl.take().ok_or("no further control".into()),
            || Ok((true, 1)),
            notice_rx,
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
        assert!(g.control.is_none());
        drop(g);
    }

    #[test]
    fn run_until_adopts_without_stop_all_on_startup_and_shutdown() {
        let c = catalog();
        let control = FakeControl {
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
        };
        let state: SharedState<FakeControl, FakeSpawn> =
            Arc::new(Mutex::new(DispatcherState::new(c, FakeSpawn::default())));
        let ctl = std::cell::RefCell::new(Some(control));
        let mut reg = registry(Ok("com.albox.app.launcher".into()));
        let (_notice_tx, notice_rx) = mpsc::channel();
        let mut ticks = 0;
        run_until(
            &state,
            || ctl.borrow_mut().take().ok_or("finished".into()),
            || Ok((true, 1)),
            notice_rx,
            &mut reg,
            Duration::from_secs(1),
            Duration::from_secs(1),
            || {
                ticks += 1;
                ticks > 2
            },
            |_| {},
        );
        let g = state.lock().unwrap();
        assert!(!g.spawn.calls.iter().any(|c| c == "stop_all"));
        assert!(g.spawn.calls.iter().any(|c| c == "list"));
        assert!(g.control.is_none());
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
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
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

        let ctl = FakeControl {
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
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
                "DISPATCHER_LAUNCHER_CRASH_LOOP id=com.albox.app.launcher reason=launcher-crash-loop",
            ]
        );
        println!("LAUNCHER_BACKOFF PASS");
        println!("LAUNCHER_CRASH_LOOP_ERROR PASS");
        println!("DISPATCHER_LAUNCHER_DIAGNOSTICS PASS");
    }

    #[test]
    fn launcher_exit_logs_status_pid_and_uptime() {
        let id = AppId::parse(b"com.albox.app.launcher").unwrap();
        let mut state = DispatcherState::new(catalog(), FakeSpawn::default());
        state.control = Some(FakeControl {
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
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
            fail_create: true,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
        });
        let mut reg = registry(Ok("com.albox.app.launcher".into()));
        let mut logs = Vec::new();

        let mut last_log = None;
        for attempt in 1..=3 {
            state.restart_at = Some(Instant::now());
            state.restart_is_crash_retry = true;
            assert_eq!(
                try_scheduled_restart(
                    &mut state,
                    &mut reg,
                    Duration::from_millis(1),
                    Duration::from_secs(1),
                    Duration::from_secs(attempt),
                    |line| logs.push(line.to_owned()),
                    &mut last_log,
                ),
                RestartOutcome::RetryAfter
            );
            if attempt < 3 {
                assert!(state.restart_at.is_some());
            }
        }
        assert!(state.supervisor.disabled);
        assert!(state.restart_at.is_none());
        assert_eq!(state.supervisor.backoff_index, 2);
        assert_eq!(reg.calls, 3);
        assert_eq!(logs.len(), 6);
        assert!(logs
            .iter()
            .any(|line| line == "DISPATCHER_LAUNCHER_RESTART id=unknown delay_ms=250"));
        assert!(logs
            .iter()
            .any(|line| line == "DISPATCHER_LAUNCHER_RESTART id=unknown delay_ms=1000"));
        assert!(logs
            .iter()
            .any(|line| line == "DISPATCHER_LAUNCHER_CRASH_LOOP id=unknown reason=launcher-crash-loop"));
        assert_eq!(
            logs.iter()
                .filter(|line| line.starts_with("DISPATCHER_LAUNCHER_FAILED "))
                .count(),
            3
        );

        state.restart_at = Some(Instant::now());
        assert_eq!(
            try_scheduled_restart(
                &mut state,
                &mut reg,
                Duration::from_millis(1),
                Duration::from_secs(1),
                Duration::from_secs(4),
                |_| {},
                &mut last_log,
            ),
            RestartOutcome::Idle
        );
        assert_eq!(reg.calls, 3, "disabled crash loop must not retry");
    }

    #[test]
    fn app_one_instance_and_reap_cycles() {
        let c = catalog();
        let mut state: SharedState<FakeControl, FakeSpawn> =
            Arc::new(Mutex::new(DispatcherState::new(c, FakeSpawn::default())));
        state.lock().unwrap().control = Some(FakeControl {
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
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
    fn create_client_failure_log_preserves_inner_detail_and_public_reason() {
        let mut state = DispatcherState::new(catalog(), FakeSpawn::default());
        state.control = Some(FakeControl {
            fail_create: true,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
        });
        let mut registry = registry(Ok("com.albox.app.launcher".into()));
        let mut logs = Vec::new();
        let mut last_log = None;
        state.restart_at = Some(Instant::now());
        try_scheduled_restart(
            &mut state,
            &mut registry,
            Duration::from_millis(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            |line| logs.push(line.to_owned()),
            &mut last_log,
        );
        assert_eq!(
            logs[0],
            "DISPATCHER_LAUNCHER_FAILED reason=create_client_failed detail=failed"
        );
        println!("CREATE_CLIENT_FAILURE_DETAIL_LOG PASS");
    }

    fn timing_out_control(what: &str) -> FakeControl {
        FakeControl {
            fail_create: false,
            fail_error: Some(what.into()),
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
        }
    }

    #[test]
    fn slow_create_client_on_restart_is_retried_without_counting_as_a_crash() {
        let mut state = DispatcherState::new(catalog(), FakeSpawn::default());
        state.control = Some(timing_out_control("create_client_timeout"));
        let mut reg = registry(Ok("com.albox.app.launcher".into()));
        let mut last_log = None;
        for _ in 0..LAUNCHER_CRASH_LIMIT + 1 {
            state.restart_at = Some(Instant::now());
            assert_eq!(
                try_scheduled_restart(
                    &mut state,
                    &mut reg,
                    Duration::from_millis(1),
                    Duration::from_secs(1),
                    Duration::from_secs(1),
                    |_| {},
                    &mut last_log,
                ),
                RestartOutcome::RetryAfter
            );
            assert!(state.restart_at.is_some());
        }
        assert!(state.supervisor.enabled());
        state.control.as_mut().unwrap().fail_error = None;
        state.restart_at = Some(Instant::now());
        try_scheduled_restart(
            &mut state,
            &mut reg,
            Duration::from_millis(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            |_| {},
            &mut last_log,
        );
        assert!(state.launcher.is_some());
    }

    #[test]
    fn peer_tracker_handles_higher_equal_and_lower_instance_id() {
        let mut t = PeerTracker::default();
        assert!(t.update(1, true));
        assert!(t.present);
        assert!(!t.update(1, true));
        assert!(!t.update(1, false));
        assert!(!t.present);
        // Same instance cannot flip false back to true.
        assert!(!t.update(1, true));
        assert!(!t.present);
        // Stale lower instance ignored.
        assert!(!t.update(0, true));
        assert!(!t.present);
        // Newer instance becomes active and triggers adopt.
        assert!(t.update(2, true));
        assert!(t.present);
        t.reset();
        assert!(!t.present);
        assert!(t.update(1, true));
    }

    #[test]
    fn adopt_state_hard_gate_and_live_adoption_and_orphans() {
        struct CustomControl {
            clients: Result<CompositorClients, String>,
        }
        impl ControlPeer for CustomControl {
            fn list_clients(&mut self) -> Result<CompositorClients, String> {
                self.clients.clone()
            }
            fn create_client(&mut self, _: &str, _: &str) -> Result<OwnedFd, String> {
                let (fd, _p) = UnixStream::pair().unwrap();
                Ok(fd.into())
            }
        }
        struct CustomSpawn {
            procs: Result<Vec<SpawnProc>, String>,
            exits: Result<Vec<Exited>, String>,
            stopped: Vec<String>,
            stop_all_calls: usize,
        }
        impl SpawnPeer for CustomSpawn {
            fn list(&mut self) -> Result<Vec<SpawnProc>, String> {
                self.procs.clone()
            }
            fn stop(&mut self, id: &AppId) -> Result<(), String> {
                self.stopped.push(id.as_str().to_owned());
                Ok(())
            }
            fn stop_all(&mut self) -> Result<(), String> {
                self.stop_all_calls += 1;
                Ok(())
            }
            fn spawn(&mut self, _: &AppId, _: &OwnedFd) -> Result<i32, String> {
                Ok(1)
            }
            fn poll_exited(&mut self) -> Result<Vec<Exited>, String> {
                self.exits.clone()
            }
        }

        let cat = catalog_for_ids(&["com.albox.app.launcher", "com.albox.app.second"]);
        let launcher_id = AppId::parse(b"com.albox.app.launcher").unwrap();
        let second_id = AppId::parse(b"com.albox.app.second").unwrap();
        let my_pid = std::process::id() as i32;
        let my_start = read_proc_starttime(my_pid).unwrap();

        // 1. Hard gate: spawn.list() error mutates nothing.
        let mut s = DispatcherState::new(
            cat.clone(),
            CustomSpawn {
                procs: Err("spawn_down".into()),
                exits: Ok(vec![]),
                stopped: vec![],
                stop_all_calls: 0,
            },
        );
        s.control = Some(CustomControl {
            clients: Ok(CompositorClients {
                epoch: 1,
                clients: vec![],
            }),
        });
        s.slots.push(launcher_id.clone());
        s.slot_pids.insert(launcher_id.clone(), my_pid);
        assert!(adopt_state(&mut s, &mut |_| {}).is_err());
        assert_eq!(s.slots, vec![launcher_id.clone()]);
        assert_eq!(s.spawn.stop_all_calls, 0);

        // 2. Hard gate: compositor.list_clients() error mutates nothing.
        s.spawn.procs = Ok(vec![SpawnProc {
            id: launcher_id.clone(),
            pid: my_pid,
            start_time: my_start,
        }]);
        s.control.as_mut().unwrap().clients = Err("target_unavailable".into());
        assert!(adopt_state(&mut s, &mut |_| {}).is_err());
        assert_eq!(s.slots, vec![launcher_id.clone()]);
        assert!(s.spawn.stopped.is_empty());

        // 3. Live adoption of launcher + app, orphan stop, EventLog preserved.
        let head_before = s.events.head();
        let started_before = Instant::now() - Duration::from_secs(5);
        s.launcher = Some(RunningLauncher {
            id: launcher_id.clone(),
            pid: my_pid,
            started: started_before,
        });
        let orphan_id = AppId::parse(b"com.albox.app.orphan").unwrap();
        s.spawn.procs = Ok(vec![
            SpawnProc {
                id: launcher_id.clone(),
                pid: my_pid,
                start_time: my_start,
            },
            SpawnProc {
                id: second_id.clone(),
                pid: my_pid,
                start_time: my_start + 1, // mismatched start_time: omitted from pids
            },
            SpawnProc {
                id: orphan_id.clone(),
                pid: 99999,
                start_time: 123,
            },
        ]);
        s.control.as_mut().unwrap().clients = Ok(CompositorClients {
            epoch: 2,
            clients: vec![
                CompositorClient {
                    label: "com.albox.app.launcher".into(),
                    kind: "launcher".into(),
                },
                CompositorClient {
                    label: "com.albox.app.second".into(),
                    kind: "app".into(),
                },
            ],
        });
        adopt_state(&mut s, &mut |_| {}).unwrap();
        assert_eq!(s.spawn.stop_all_calls, 0);
        assert_eq!(s.spawn.stopped, vec!["com.albox.app.orphan"]);
        assert_eq!(s.launcher.as_ref().unwrap().started, started_before);
        assert_eq!(s.events.head().epoch, head_before.epoch);
        assert!(s.restart_at.is_none());
        assert!(s.pids.lock().unwrap().get(&my_pid).is_some());

        // 4. Drained exit filtered before diff: dead launcher not resurrected, restart armed.
        let mut s2 = DispatcherState::new(
            cat.clone(),
            CustomSpawn {
                procs: Ok(vec![SpawnProc {
                    id: launcher_id.clone(),
                    pid: 4242,
                    start_time: 99,
                }]),
                exits: Ok(vec![Exited {
                    id: launcher_id.clone(),
                    pid: 4242,
                    status: 1,
                }]),
                stopped: vec![],
                stop_all_calls: 0,
            },
        );
        s2.control = Some(CustomControl {
            clients: Ok(CompositorClients {
                epoch: 3,
                clients: vec![CompositorClient {
                    label: "com.albox.app.launcher".into(),
                    kind: "launcher".into(),
                }],
            }),
        });
        adopt_state(&mut s2, &mut |_| {}).unwrap();
        assert!(s2.slots.is_empty());
        assert!(s2.launcher.is_none());
        assert!(s2.restart_at.is_some());

        // 5. Hard gate: process_exited error mutates nothing.
        let mut s3 = DispatcherState::new(
            cat.clone(),
            CustomSpawn {
                procs: Ok(vec![]),
                exits: Err("spawn_disconnected".into()),
                stopped: vec![],
                stop_all_calls: 0,
            },
        );
        s3.control = Some(CustomControl {
            clients: Ok(CompositorClients {
                epoch: 4,
                clients: vec![],
            }),
        });
        s3.slots.push(launcher_id.clone());
        assert!(adopt_state(&mut s3, &mut |_| {}).is_err());
        assert_eq!(s3.slots, vec![launcher_id.clone()]);
        assert!(s3.spawn.stopped.is_empty());

        // 6. Live child start_time mismatch omitted from pids while my_pid is recorded.
        struct ChildGuard(std::process::Child);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
        let child = ChildGuard(std::process::Command::new("sleep").arg("10").spawn().unwrap());
        let child_pid = child.0.id() as i32;
        let child_start = read_proc_starttime(child_pid).unwrap();
        let mut s4 = DispatcherState::new(
            cat.clone(),
            CustomSpawn {
                procs: Ok(vec![
                    SpawnProc {
                        id: launcher_id.clone(),
                        pid: my_pid,
                        start_time: my_start,
                    },
                    SpawnProc {
                        id: second_id.clone(),
                        pid: child_pid,
                        start_time: child_start + 1,
                    },
                ]),
                exits: Ok(vec![]),
                stopped: vec![],
                stop_all_calls: 0,
            },
        );
        s4.control = Some(CustomControl {
            clients: Ok(CompositorClients {
                epoch: 5,
                clients: vec![
                    CompositorClient {
                        label: "com.albox.app.launcher".into(),
                        kind: "launcher".into(),
                    },
                    CompositorClient {
                        label: "com.albox.app.second".into(),
                        kind: "app".into(),
                    },
                ],
            }),
        });
        let pending = Instant::now() + Duration::from_secs(30);
        s4.restart_at = Some(pending);
        s4.restart_is_crash_retry = true;
        adopt_state(&mut s4, &mut |_| {}).unwrap();
        assert!(s4.pids.lock().unwrap().get(&child_pid).is_none());
        assert_eq!(
            s4.pids.lock().unwrap().get(&my_pid).map(|i| &i.app_id),
            Some(&launcher_id)
        );
        // Live launcher clears restart_at and restart_is_crash_retry.
        assert!(s4.restart_at.is_none());
        assert!(!s4.restart_is_crash_retry);

        // 7. Absent launcher preserves existing pending restart_at.
        let mut s5 = DispatcherState::new(
            cat,
            CustomSpawn {
                procs: Ok(vec![]),
                exits: Ok(vec![]),
                stopped: vec![],
                stop_all_calls: 0,
            },
        );
        s5.control = Some(CustomControl {
            clients: Ok(CompositorClients {
                epoch: 6,
                clients: vec![],
            }),
        });
        s5.restart_at = Some(pending);
        adopt_state(&mut s5, &mut |_| {}).unwrap();
        assert_eq!(s5.restart_at, Some(pending));
    }

    #[test]
    fn ipc_spawn_connection_lost_once_and_missing_socket_idle() {
        let missing = std::env::temp_dir().join(format!(
            "albox-spawn-missing-{}.sock",
            std::process::id()
        ));
        let mut sp = IpcSpawn::new(missing, Duration::from_millis(200));
        assert!(sp.list().is_err());
        assert_eq!(sp.poll_exited().unwrap(), vec![]);

        let (a, b) = UnixStream::pair().unwrap();
        sp.connection = Some(Connection::new(a, Duration::from_millis(200)).unwrap());
        drop(b);
        assert!(sp.list().is_err());
        assert!(sp.poll_exited().is_err(), "first poll reports disconnect");
        assert_eq!(sp.poll_exited().unwrap(), vec![], "second poll is idle");
    }

    #[test]
    fn restart_outcome_classifies_permanent_and_needs_adopt() {
        struct PermControl(String);
        impl ControlPeer for PermControl {
            fn list_clients(&mut self) -> Result<CompositorClients, String> {
                Ok(CompositorClients {
                    epoch: 1,
                    clients: vec![],
                })
            }
            fn create_client(&mut self, _: &str, _: &str) -> Result<OwnedFd, String> {
                Err(self.0.clone())
            }
        }
        let mut state: DispatcherState<PermControl, FakeSpawn> =
            DispatcherState::new(catalog(), FakeSpawn::default());
        state.control = Some(PermControl("target_unavailable".into()));
        let mut reg = registry(Ok("com.albox.app.launcher".into()));
        let mut last_log = None;
        state.restart_at = Some(Instant::now());
        assert_eq!(
            try_scheduled_restart(
                &mut state,
                &mut reg,
                Duration::from_millis(1),
                Duration::from_secs(1),
                Duration::from_secs(1),
                |_| {},
                &mut last_log,
            ),
            RestartOutcome::NeedsAdopt(ADOPT_RETRY_DELAY)
        );
        state.control = Some(PermControl("permission_denied".into()));
        state.restart_at = Some(Instant::now());
        assert_eq!(
            try_scheduled_restart(
                &mut state,
                &mut reg,
                Duration::from_millis(1),
                Duration::from_secs(1),
                Duration::from_secs(1),
                |_| {},
                &mut last_log,
            ),
            RestartOutcome::Permanent
        );
    }

    #[test]
    fn slow_create_client_on_start_retries_without_reconnecting() {
        struct OnceTimeoutControl(bool);
        impl ControlPeer for OnceTimeoutControl {
            fn list_clients(&mut self) -> Result<CompositorClients, String> {
                Ok(CompositorClients {
                    epoch: 1,
                    clients: vec![],
                })
            }
            fn create_client(&mut self, _: &str, _: &str) -> Result<OwnedFd, String> {
                if !self.0 {
                    self.0 = true;
                    return Err(IpcError::Timeout.to_string());
                }
                let (fd, _p) = UnixStream::pair().unwrap();
                Ok(fd.into())
            }
        }
        let state: SharedState<OnceTimeoutControl, FakeSpawn> = Arc::new(Mutex::new(
            DispatcherState::new(catalog(), FakeSpawn::default()),
        ));
        let connects = std::cell::Cell::new(0);
        let (_notice_tx, notice_rx) = mpsc::channel();
        run_until(
            &state,
            || {
                connects.set(connects.get() + 1);
                Ok(OnceTimeoutControl(false))
            },
            || Ok((true, 1)),
            notice_rx,
            &mut registry(Ok("com.albox.app.launcher".into())),
            Duration::from_millis(1),
            Duration::from_secs(1),
            || state.lock().unwrap().launcher.is_some(),
            |_| {},
        );
        assert_eq!(connects.get(), 1);
        assert!(state
            .lock()
            .unwrap()
            .spawn
            .calls
            .contains(&"spawn:com.albox.app.launcher".to_string()));
    }

    struct BrokerFixture {
        root: PathBuf,
        socket: PathBuf,
        ids: PathBuf,
        broker: albox_ipc::broker::Broker,
    }
    fn start_broker(socket: &Path, ids: &Path) -> albox_ipc::broker::Broker {
        use albox_ipc::broker::{Broker, BrokerConfig};
        let uid = unsafe { libc::geteuid() };
        let mut cfg = BrokerConfig::new(socket, ids);
        cfg.root_uid = uid;
        cfg.trusted_owner = uid;
        Broker::start(cfg).unwrap()
    }
    fn broker_fixture(extra: usize) -> BrokerFixture {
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
        let broker = start_broker(&socket, &ids);
        BrokerFixture {
            root,
            socket,
            ids,
            broker,
        }
    }
    fn dispatcher_state(spawn: FakeSpawn) -> (Arc<Catalog>, SharedState<FakeControl, FakeSpawn>) {
        let catalog = Arc::new(catalog());
        let state = Arc::new(Mutex::new(DispatcherState::new((*catalog).clone(), spawn)));
        state.lock().unwrap().control = Some(FakeControl {
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
        });
        (catalog, state)
    }
    fn run_dispatcher_bus(
        socket: &Path,
        catalog: Arc<Catalog>,
        state: SharedState<FakeControl, FakeSpawn>,
    ) -> (Bus, std::thread::JoinHandle<Result<(), String>>) {
        let bus = connect_bus(socket, Duration::from_secs(1), unsafe { libc::geteuid() }).unwrap();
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
                        table.remove(&pid);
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
            let _client = connect(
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
            let result = restart_launcher_state(
                &mut guard,
                &mut registry,
                REGISTRY_BUDGET,
                Duration::from_secs(1),
            );
            (
                result.map_err(|e| e.reason),
                began.elapsed(),
                guard.spawn.calls.clone(),
            )
        });
        started_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        app_go_tx.send(()).unwrap();
        let root_socket = fixture.socket.clone();
        std::thread::spawn(move || {
            let mut root =
                connect(&root_socket, "root", Duration::from_secs(1)).unwrap();
            let result = root.request(DISPATCHER_ID, "list", json!({}), Duration::from_secs(15));
            root_tx.send(result).unwrap();
        });
        assert!(app.join().unwrap() < Duration::from_secs(1));
        let (error, elapsed, spawn_calls) = start_thread.join().unwrap();
        assert_eq!(error, Err("registry_unavailable".into()));
        assert!(elapsed >= Duration::from_secs(10) && elapsed <= Duration::from_secs(14));
        assert_eq!(spawn_calls, [] as [String; 0]);
        assert!(root_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .is_ok());
        let mut late_registry = connect(
            &fixture.socket,
            "com.albox.system.registry",
            Duration::from_secs(1),
        )
        .unwrap();
        assert!(matches!(
            late_registry.recv(Duration::from_millis(1500)),
            Err(IpcError::Timeout)
        ));
        assert_eq!(state.lock().unwrap().spawn.calls, [] as [String; 0]);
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
        let fixture = broker_fixture(0);
        let (catalog, state) = dispatcher_state(FakeSpawn::default());
        let (bus, server) = run_dispatcher_bus(&fixture.socket, catalog, state.clone());
        let socket = fixture.socket.clone();
        let fake = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(5));
            let mut client =
                connect(&socket, "com.albox.system.registry", Duration::from_secs(1))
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
        let id = restart_launcher_state(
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
            ["spawn:com.albox.app.launcher"]
        );
        drop(bus);
        fixture.broker.shutdown();
        assert!(server.join().unwrap().is_err());
        let _ = std::fs::remove_dir_all(fixture.root);
        println!("DISPATCHER_REGISTRY_LATE_BIND PASS");
    }

    #[test]
    fn reload_picks_up_changed_apps_for_root_only() {
        struct Registry;
        impl RegistryPeer for Registry {
            fn launcher_id(&mut self) -> Result<String, String> {
                Ok("com.albox.app.launcher".into())
            }
        }
        let (catalog, state) = dispatcher_state(FakeSpawn::default());
        let mut dispatcher = Dispatcher::new(state.clone(), catalog);
        dispatcher.scan = || {
            static CHANGED: std::sync::OnceLock<Catalog> = std::sync::OnceLock::new();
            let ids = ["com.albox.app.launcher", "org.example.demo"];
            Ok(CHANGED.get_or_init(|| catalog_for_ids(&ids)).clone())
        };
        let start = state.lock().unwrap().events.head();
        let mut request = |from: &str, op: &str, payload: Value| {
            let mut message = Message::new(Kind::Request, 1, op, payload);
            message.from = Some(from.into());
            execute_worker_request(
                &message,
                &mut dispatcher,
                &mut Registry,
                &mut None,
                &mut |_| {},
            )
        };
        let demo = json!({"id":"org.example.demo"});
        assert_eq!(
            request("root", "launch", demo.clone()),
            Err("unknown app".into())
        );
        assert_eq!(
            request("com.albox.system.probe", "reload", json!({})),
            Err("permission_denied".into())
        );
        request("root", "reload", json!({})).unwrap();
        // Nothing changed since, so the launcher hears of it once.
        request("root", "reload", json!({})).unwrap();
        let snapshot = request("root", "snapshot", json!({})).unwrap();
        assert_eq!(snapshot["apps"].as_array().unwrap().len(), 2);
        request("root", "launch", demo).unwrap();
        let events = state.lock().unwrap().events.since(start).unwrap();
        let kinds: Vec<_> = events.iter().map(|e| e.data["type"].clone()).collect();
        assert_eq!(kinds, ["apps_changed", "started"]);
    }

    #[test]
    fn full_worker_channel_replies_busy_over_bus() {
        let count = 22;
        let fixture = broker_fixture(count);
        let (catalog, state) = dispatcher_state(FakeSpawn {
            delay: Duration::from_secs(2),
            ..FakeSpawn::default()
        });
        let (_bus, server) = run_dispatcher_bus(&fixture.socket, catalog, state);
        let root = connect_raw_root(&fixture.socket);
        for i in 0..count {
            send_routed_request(
                &root,
                100 + i as u64,
                "launch",
                json!({"id":"com.albox.app.launcher"}),
            );
        }
        let mut results = Vec::new();
        for _ in 0..count {
            let reply =
                recv_message(&root, MAX_REPLY_LEN, Deadline::after(Duration::from_secs(10)))
                    .unwrap();
            results.push(reply.message);
        }
        assert!(
            results.iter().any(|m| m.kind == Kind::Error
                && m.payload.get("code").and_then(Value::as_str) == Some("refused")
                && m.payload.get("message").and_then(Value::as_str) == Some("busy")),
            "no request received busy: {results:?}"
        );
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
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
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
    fn request_log_only_uses_validated_ids_and_real_result() {
        let mut request = Message::new(
            Kind::Request,
            1,
            "launch",
            json!({"id":"com.albox.app.second"}),
        );
        request.from = Some("com.albox.app.launcher".into());
        assert_eq!(request_log(&request,true).as_deref(),Some("DISPATCHER_REQUEST from=com.albox.app.launcher op=launch id=com.albox.app.second result=ok"));
        assert_eq!(request_log(&request,false).as_deref(),Some("DISPATCHER_REQUEST from=com.albox.app.launcher op=launch id=com.albox.app.second result=refused"));
        request.payload = json!({"id":"../bad","command":"/bin/sh"});
        assert_eq!(request_log(&request, true), None);
    }

    #[test]
    fn worker_logs_actual_peer_outcomes_without_forged_success() {
        struct Registry;
        impl RegistryPeer for Registry {
            fn launcher_id(&mut self) -> Result<String, String> {
                Ok("com.albox.app.launcher".into())
            }
        }
        let catalog = Arc::new(catalog_for_ids(&[
            "com.albox.app.launcher",
            "com.albox.app.second",
        ]));
        let state: SharedState<FakeControl, FakeSpawn> = Arc::new(Mutex::new(
            DispatcherState::new((*catalog).clone(), FakeSpawn::default()),
        ));
        state.lock().unwrap().control = Some(FakeControl {
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
        });
        restart_launcher_state(
            &mut state.lock().unwrap(),
            &mut Registry,
            Duration::from_millis(1),
            Duration::from_secs(1),
        )
        .unwrap();
        let mut dispatcher = Dispatcher::new(state.clone(), catalog);
        let mut subscriber = None;
        let mut lines = Vec::new();
        let request = |op, payload| {
            let mut message = Message::new(Kind::Request, 1, op, payload);
            message.from = Some("com.albox.app.launcher".into());
            message
        };
        let launch = request("launch", json!({"id":"com.albox.app.second"}));
        let stop = request("stop", json!({"id":"com.albox.app.second"}));
        let activate = request("activate", json!({"id":"com.albox.app.second"}));
        let mut run = |req: &Message, d: &mut Dispatcher<_, _>, lines: &mut Vec<String>| {
            execute_worker_request(req, d, &mut Registry, &mut subscriber, &mut |line| {
                lines.push(line.into())
            })
        };
        let head = state.lock().unwrap().events.head();
        state.lock().unwrap().spawn.fail = true;
        assert_eq!(
            run(&launch, &mut dispatcher, &mut lines),
            Err("spawn_failed".into())
        );
        assert_eq!(state.lock().unwrap().events.head(), head);
        assert_eq!(lines.last().unwrap(),"DISPATCHER_REQUEST from=com.albox.app.launcher op=launch id=com.albox.app.second result=refused");
        state.lock().unwrap().spawn.fail = false;
        run(&launch, &mut dispatcher, &mut lines).unwrap();
        assert_eq!(lines.last().unwrap(),"DISPATCHER_REQUEST from=com.albox.app.launcher op=launch id=com.albox.app.second result=ok");
        let head = state.lock().unwrap().events.head();
        state.lock().unwrap().spawn.fail_stop = true;
        assert_eq!(
            run(&stop, &mut dispatcher, &mut lines),
            Err("stop_failed".into())
        );
        assert_eq!(state.lock().unwrap().events.head(), head);
        assert_eq!(lines.last().unwrap(),"DISPATCHER_REQUEST from=com.albox.app.launcher op=stop id=com.albox.app.second result=refused");
        state.lock().unwrap().control.as_mut().unwrap().fail_error = Some("activate".into());
        assert_eq!(
            run(&activate, &mut dispatcher, &mut lines),
            Err("activate_failed".into())
        );
        assert_eq!(state.lock().unwrap().events.head(), head);
        assert_eq!(lines.last().unwrap(),"DISPATCHER_REQUEST from=com.albox.app.launcher op=activate id=com.albox.app.second result=refused");
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.ends_with("result=ok"))
                .count(),
            1
        );
        state.lock().unwrap().control.as_mut().unwrap().fail_error = None;
        run(&activate, &mut dispatcher, &mut lines).unwrap();
        assert_eq!(lines.last().unwrap(),"DISPATCHER_REQUEST from=com.albox.app.launcher op=activate id=com.albox.app.second result=ok");
        state.lock().unwrap().spawn.fail_stop = false;
        run(&stop, &mut dispatcher, &mut lines).unwrap();
        assert_eq!(lines.last().unwrap(),"DISPATCHER_REQUEST from=com.albox.app.launcher op=stop id=com.albox.app.second result=ok");
    }

    #[test]
    fn launch_brings_the_app_to_the_front() {
        let (catalog, state) = dispatcher_state(FakeSpawn::default());
        restart_launcher_state(
            &mut state.lock().unwrap(),
            &mut registry(Ok("com.albox.app.launcher".into())),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        let mut d = Dispatcher::new(state.clone(), catalog);
        let app = AppId::parse(b"com.albox.app.second").unwrap();
        let launcher = AppId::parse(b"com.albox.app.launcher").unwrap();
        let calls = || {
            state
                .lock()
                .unwrap()
                .control
                .as_ref()
                .unwrap()
                .calls
                .clone()
        };
        let front = "activate:com.albox.app.second";

        d.launch(&app).unwrap();
        assert_eq!(calls().last().unwrap(), front);

        let before = calls().len();
        let head = state.lock().unwrap().events.head();
        d.launch(&app).unwrap();
        assert_eq!(calls()[before..], [front], "already running");
        assert_eq!(state.lock().unwrap().events.head(), head);

        let before = calls().len();
        d.launch(&launcher).unwrap();
        assert_eq!(calls().len(), before, "the launcher is never activated");

        state.lock().unwrap().control.as_mut().unwrap().fail_error = Some("activate".into());
        assert_eq!(d.launch(&app), Err("activate_failed".into()));
        d.stop(&app).unwrap();
        d.launch(&app).unwrap();
        assert!(state.lock().unwrap().slots.contains(&app));

        state.lock().unwrap().control = None;
        assert_eq!(d.launch(&app), Err("control_disconnected".into()));
    }

    #[test]
    fn failed_controls_do_not_forge_app_state() {
        let (catalog, state) = dispatcher_state(FakeSpawn::default());
        let mut d = Dispatcher::new(state.clone(), catalog);
        let app = AppId::parse(b"com.albox.app.launcher").unwrap();
        let head = state.lock().unwrap().events.head();
        state.lock().unwrap().spawn.fail = true;
        assert_eq!(d.launch(&app), Err("spawn_failed".into()));
        assert_eq!(state.lock().unwrap().events.head(), head);
        state.lock().unwrap().spawn.fail = false;
        d.launch(&app).unwrap();
        let head = state.lock().unwrap().events.head();
        state.lock().unwrap().spawn.fail_stop = true;
        assert_eq!(d.stop(&app), Err("stop_failed".into()));
        assert_eq!(state.lock().unwrap().events.head(), head);
        assert!(state.lock().unwrap().slots.contains(&app));
        state.lock().unwrap().control.as_mut().unwrap().fail_error = Some("activate".into());
        assert_eq!(d.activate(&app), Err("activate_failed".into()));
        assert_eq!(state.lock().unwrap().events.head(), head);
        state.lock().unwrap().spawn.fail_stop = false;
        d.stop(&app).unwrap();
        assert_eq!(state.lock().unwrap().events.head().seq, head.seq + 1);
    }

    #[test]
    fn launcher_authorization_follows_live_launcher_kind_and_registry() {
        struct Registry(String);
        impl RegistryPeer for Registry {
            fn launcher_id(&mut self) -> Result<String, String> {
                if self.0.is_empty() {
                    Err("registry_unavailable".into())
                } else {
                    Ok(self.0.clone())
                }
            }
        }
        let cat = catalog_for_ids(&["com.albox.app.launcher", "com.albox.app.second"]);
        let state: SharedState<FakeControl, FakeSpawn> =
            Arc::new(Mutex::new(DispatcherState::new(cat, FakeSpawn::default())));
        let launch = AppId::parse(b"com.albox.app.launcher").unwrap();
        let second = AppId::parse(b"com.albox.app.second").unwrap();
        {
            let mut s = state.lock().unwrap();
            s.slots.extend([launch.clone(), second.clone()]);
            s.slot_pids.insert(launch.clone(), 11);
            s.slot_pids.insert(second.clone(), 12);
        }
        assert!(!launcher_authorized(
            &state,
            &mut Registry(launch.as_str().into()),
            launch.as_str()
        ));
        {
            let mut s = state.lock().unwrap();
            s.control = Some(FakeControl {
                fail_create: false,
                fail_error: None,
                calls: vec![],
                ready: VecDeque::new(),
                poll_count: None,
            });
            s.launcher = Some(RunningLauncher {
                id: launch.clone(),
                pid: 11,
                started: Instant::now(),
            });
        }
        assert!(launcher_authorized(
            &state,
            &mut Registry(launch.as_str().into()),
            launch.as_str()
        ));
        assert!(!launcher_authorized(
            &state,
            &mut Registry(second.as_str().into()),
            launch.as_str()
        ));
        assert!(!launcher_authorized(
            &state,
            &mut Registry(second.as_str().into()),
            second.as_str()
        ));
        assert!(!launcher_authorized(
            &state,
            &mut Registry("".into()),
            launch.as_str()
        ));
        state.lock().unwrap().launcher = None;
        assert!(!launcher_authorized(
            &state,
            &mut Registry(launch.as_str().into()),
            launch.as_str()
        ));
    }

    #[test]
    fn stop_all_rebuild_resyncs_snapshot_and_invalidates_prior_cursor() {
        let cat = Arc::new(catalog_for_ids(&[
            "com.albox.app.launcher",
            "com.albox.app.second",
        ]));
        let state: SharedState<FakeControl, FakeSpawn> = Arc::new(Mutex::new(
            DispatcherState::new((*cat).clone(), FakeSpawn::default()),
        ));
        state.lock().unwrap().control = Some(FakeControl {
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
        });
        let mut registry = registry(Ok("com.albox.app.launcher".into()));
        restart_launcher_state(
            &mut state.lock().unwrap(),
            &mut registry,
            Duration::from_millis(1),
            Duration::from_secs(1),
        )
        .unwrap();
        let mut dispatcher = Dispatcher::new(state.clone(), cat);
        dispatcher
            .launch(&AppId::parse(b"com.albox.app.second").unwrap())
            .unwrap();
        let before = state.lock().unwrap().snapshot();
        assert_eq!(before["running"].as_array().unwrap().len(), 2);
        let previous = Cursor {
            epoch: before["cursor"]["epoch"].as_u64().unwrap(),
            seq: before["cursor"]["seq"].as_u64().unwrap(),
        };
        {
            let mut g = state.lock().unwrap();
            g.slots.clear();
            g.slot_pids.clear();
            g.launcher = None;
            g.events = EventLog::new(event_epoch(), 128);
            sync_live_launcher(&g);
        }
        restart_launcher_state(
            &mut state.lock().unwrap(),
            &mut registry,
            Duration::from_millis(1),
            Duration::from_secs(1),
        )
        .unwrap();
        let after = state.lock().unwrap().snapshot();
        assert_eq!(after["running"], json!(["com.albox.app.launcher"]));
        assert_ne!(after["cursor"]["epoch"], before["cursor"]["epoch"]);
        let guard = state.lock().unwrap();
        assert!(guard.events.since(previous).is_err());
        assert_eq!(
            guard
                .spawn
                .calls
                .iter()
                .filter(|s| s.as_str() == "stop_all")
                .count(),
            0
        );
        assert_eq!(
            guard
                .spawn
                .calls
                .iter()
                .filter(|s| s.as_str() == "spawn:com.albox.app.launcher")
                .count(),
            2
        );
    }

    #[test]
    fn event_replay_gap_and_epoch_reset() {
        let mut state: DispatcherState<FakeControl, FakeSpawn> =
            DispatcherState::new(catalog(), FakeSpawn::default());
        let head = state.events.head();
        let mut cursor = head;
        for i in 0..130 {
            let event = state.events.push(
                serde_json::to_value(AppStateData::Started {
                    id: "com.albox.app.launcher".into(),
                    pid: i,
                })
                .unwrap(),
            );
            if i < 2 {
                cursor.apply(&event).unwrap();
            }
        }
        assert_eq!(state.events.since(head).unwrap_err().seq, 130);
        let replay = state.events.since(cursor).unwrap();
        assert_eq!(replay.len(), 128);
        for event in &replay {
            cursor.apply(event).unwrap();
        }
        let offline = state.events.push(
            serde_json::to_value(AppStateData::Exited {
                id: "com.albox.app.launcher".into(),
                pid: 0,
                status: 0,
            })
            .unwrap(),
        );
        for event in state.events.since(cursor).unwrap() {
            cursor.apply(&event).unwrap();
        }
        assert_eq!(cursor.seq, offline.seq);
        state.events = EventLog::new(event_epoch(), 128);
        assert!(state.events.since(cursor).is_err());
    }

    #[test]
    fn broker_other_app_probe() {
        let Ok(socket) = std::env::var("T857_BROKER_PROBE_SOCKET") else {
            return;
        };
        use std::io::Read;
        let mut go = [0];
        std::io::stdin().read_exact(&mut go).unwrap();
        let mut app = connect(
            Path::new(&socket),
            "com.albox.app.second",
            Duration::from_secs(3),
        )
        .unwrap();
        for (op, payload) in [
            ("list", json!({})),
            ("snapshot", json!({})),
            ("launch", json!({"id":"com.albox.app.launcher"})),
            ("stop", json!({"id":"com.albox.app.launcher"})),
            ("activate", json!({"id":"com.albox.app.launcher"})),
            ("subscribe", json!({"epoch":0,"seq":0})),
        ] {
            assert!(
                matches!(app.request(DISPATCHER_ID,op,payload,Duration::from_secs(3)),
                Err(IpcError::Remote {ref code,..}) if code == "permission_denied"),
                "{op}"
            );
        }
        println!("BROKER_AUTHENTICATED_OTHER_APP_DENIED PASS");
    }

    #[test]
    fn launcher_dispatcher_only_broker_integration() {
        use albox_ipc::Event;
        use std::sync::atomic::{AtomicBool, Ordering};
        let fixture = broker_fixture(0);
        let launcher = "com.albox.app.launcher";
        let other = "com.albox.app.second";
        let catalog = Arc::new(catalog_for_ids(&[launcher, other]));
        let spawn = FakeSpawn {
            pid_override: Some(std::process::id() as i32),
            ..Default::default()
        };
        let state: SharedState<FakeControl, FakeSpawn> =
            Arc::new(Mutex::new(DispatcherState::new((*catalog).clone(), spawn)));
        state.lock().unwrap().control = Some(FakeControl {
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
        });
        let bus = connect_bus(
            &fixture.socket,
            Duration::from_secs(1),
            unsafe { libc::geteuid() },
        )
        .unwrap();
        let closed = Arc::new(AtomicBool::new(false));
        let server = {
            let bus = bus.clone();
            let catalog = catalog.clone();
            let state = state.clone();
            let closed = closed.clone();
            std::thread::spawn(move || serve_bus(bus, Dispatcher::new(state, catalog), closed))
        };
        let registry_stop = Arc::new(AtomicBool::new(false));
        let registry_value = Arc::new(Mutex::new(launcher.to_owned()));
        let registry_thread = {
            let socket = fixture.socket.clone();
            let stop = registry_stop.clone();
            let value = registry_value.clone();
            std::thread::spawn(move || {
                let mut peer = connect(
                    &socket,
                    "com.albox.system.registry",
                    Duration::from_secs(1),
                )
                .unwrap();
                while !stop.load(Ordering::SeqCst) {
                    match peer.recv(Duration::from_millis(80)) {
                        Ok(req) if req.op == "get" => {
                            assert_eq!(req.payload, json!({"key":"system.boot.launcher_app_id"}));
                            peer.reply(&req, json!({"value":*value.lock().unwrap()}))
                                .unwrap();
                        }
                        Err(IpcError::Timeout) => (),
                        Err(_) => break,
                        _ => (),
                    }
                }
            })
        };
        std::thread::sleep(Duration::from_millis(50));
        {
            let mut s = state.lock().unwrap();
            restart_launcher_state(
                &mut s,
                &mut IpcRegistry::new(bus.clone()),
                Duration::from_secs(2),
                Duration::from_secs(2),
            )
            .unwrap();
        }
        let mut app =
            connect(&fixture.socket, launcher, Duration::from_secs(2)).unwrap();
        assert!(connect(&fixture.socket, other, Duration::from_secs(2)).is_err());
        let timeout = Duration::from_secs(2);
        assert!(
            app.request(DISPATCHER_ID, "list", json!({}), timeout)
                .unwrap()
                .payload["apps"]
                .as_array()
                .unwrap()
                .len()
                == 2
        );

        assert!(app
            .request(DISPATCHER_ID, "stop", json!({"id":launcher}), timeout)
            .is_err());
        let snapshot = app
            .request(DISPATCHER_ID, "snapshot", json!({}), timeout)
            .unwrap()
            .payload;
        let mut cursor = Cursor {
            epoch: snapshot["cursor"]["epoch"].as_u64().unwrap(),
            seq: snapshot["cursor"]["seq"].as_u64().unwrap(),
        };
        assert_eq!(snapshot["running"], json!([launcher]));
        app.request(
            DISPATCHER_ID,
            "subscribe",
            json!({"epoch":cursor.epoch,"seq":cursor.seq}),
            timeout,
        )
        .unwrap();
        use std::io::Write;
        use std::process::{Command, Stdio};
        let mut probe = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "runtime::tests::broker_other_app_probe",
                "--nocapture",
            ])
            .env("T857_BROKER_PROBE_SOCKET", &fixture.socket)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        state.lock().unwrap().spawn.pid_override = Some(probe.id() as i32);
        app.request(DISPATCHER_ID, "launch", json!({"id":other}), timeout)
            .unwrap();
        let started: Event = serde_json::from_value(app.recv(timeout).unwrap().payload).unwrap();
        cursor.apply(&started).unwrap();
        assert_eq!(started.data["type"], "started");
        assert_eq!(started.data["id"], other);
        // Both identities are broker-verified; a private registry swap grants
        // neither the old launcher nor the already-running ordinary app rights.
        *registry_value.lock().unwrap() = other.into();
        assert!(
            matches!(app.request(DISPATCHER_ID,"list",json!({}),timeout),
            Err(IpcError::Remote {ref code,..}) if code == "permission_denied")
        );
        probe.stdin.take().unwrap().write_all(&[1]).unwrap();
        let proof = probe.wait_with_output().unwrap();
        assert!(
            proof.status.success(),
            "{} {}",
            String::from_utf8_lossy(&proof.stdout),
            String::from_utf8_lossy(&proof.stderr)
        );
        assert!(String::from_utf8_lossy(&proof.stdout)
            .contains("BROKER_AUTHENTICATED_OTHER_APP_DENIED PASS"));
        *registry_value.lock().unwrap() = launcher.into();
        // Swap revoked the old subscription; resume from the last applied cursor.
        app.request(
            DISPATCHER_ID,
            "subscribe",
            json!({"epoch":cursor.epoch,"seq":cursor.seq}),
            timeout,
        )
        .unwrap();
        app.request(DISPATCHER_ID, "activate", json!({"id":other}), timeout)
            .unwrap();
        app.request(DISPATCHER_ID, "stop", json!({"id":other}), timeout)
            .unwrap();
        let stopped: Event = serde_json::from_value(app.recv(timeout).unwrap().payload).unwrap();
        cursor.apply(&stopped).unwrap();
        assert_eq!(stopped.data["type"], "stopped");
        assert_eq!(stopped.data["id"], other);
        drop(app);
        {
            let mut s = state.lock().unwrap();
            s.spawn.exited.push_back(Exited {
                id: AppId::parse(other.as_bytes()).unwrap(),
                pid: 999,
                status: 1,
            });
            s.slots.push(AppId::parse(other.as_bytes()).unwrap());
            s.slot_pids
                .insert(AppId::parse(other.as_bytes()).unwrap(), 999);
            process_exited(&mut s, &mut |_| {}).unwrap();
        }
        let mut reconnected =
            connect(&fixture.socket, launcher, Duration::from_secs(2)).unwrap();
        reconnected
            .request(
                DISPATCHER_ID,
                "subscribe",
                json!({"epoch":cursor.epoch,"seq":cursor.seq}),
                timeout,
            )
            .unwrap();
        let offline: Event =
            serde_json::from_value(reconnected.recv(timeout).unwrap().payload).unwrap();
        cursor.apply(&offline).unwrap();
        assert_eq!(offline.data["type"], "exited");
        assert_eq!(offline.data["id"], other);
        state.lock().unwrap().spawn.exited.push_back(Exited {
            id: AppId::parse(launcher.as_bytes()).unwrap(),
            pid: std::process::id() as i32,
            status: 0,
        });
        process_exited(&mut state.lock().unwrap(), &mut |_| {}).unwrap();
        assert!(state
            .lock()
            .unwrap()
            .events
            .since(cursor)
            .unwrap()
            .iter()
            .any(|e| e.data["type"] == "exited"));
        registry_stop.store(true, Ordering::SeqCst);
        closed.store(true, Ordering::SeqCst);
        registry_thread.join().unwrap();
        server.join().unwrap().unwrap();
        println!("LAUNCHER_DISPATCHER_ONLY PASS");
    }

    #[test]
    fn broker_bus_client_and_identify_policy() {
        use albox_ipc::broker::{Broker, BrokerConfig};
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
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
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
        let bus = connect_bus(&socket, Duration::from_secs(1), unsafe { libc::geteuid() }).unwrap();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop2 = stop.clone();
        let bus2 = bus.clone();
        let server = std::thread::spawn(move || serve_bus(bus2, dispatch, stop2));
        let mut root = connect(&socket, "root", Duration::from_secs(1)).unwrap();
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
            connect(&socket, "com.albox.system.probe", Duration::from_secs(1)).unwrap();
        assert!(matches!(
            probe.request(DISPATCHER_ID, "list", json!({}), Duration::from_secs(1)),
            Err(IpcError::Remote { ref code, .. }) if code == "permission_denied"
        ));
        assert!(matches!(
            probe.request(
                DISPATCHER_ID,
                "identify_pid",
                json!({"pid":pid}),
                Duration::from_secs(1)
            ),
            Err(IpcError::Remote { ref code, .. }) if code == "permission_denied"
        ));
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
            connect(&socket, "com.albox.app.launcher", Duration::from_secs(1)).unwrap();
        assert!(verify_started.elapsed() < Duration::from_secs(1));
        assert!(
            matches!(app.request(DISPATCHER_ID,"launch",json!({"id":"com.albox.app.launcher"}),Duration::from_secs(1)),Err(IpcError::Remote{ref code,..}) if code=="permission_denied")
        );
        assert!(launch.join().unwrap().is_ok());
        let socket2 = socket.clone();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let registry = std::thread::spawn(move || {
            let mut client = connect(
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
        {
            let mut g = state.lock().unwrap();
            g.slots.clear();
            g.slot_pids.clear();
            g.launcher = None;
        }
        let id = restart_launcher_state(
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

    #[test]
    fn live_launcher_admitted_under_held_state_lock() {
        use std::sync::atomic::AtomicBool;
        let fixture = broker_fixture(2);
        let launcher = "com.albox.app.launcher";
        let other = "com.albox.app.second";
        let catalog = Arc::new(catalog_for_ids(&[launcher, other]));
        let spawn = FakeSpawn {
            pid_override: Some(std::process::id() as i32),
            ..Default::default()
        };
        let state: SharedState<FakeControl, FakeSpawn> =
            Arc::new(Mutex::new(DispatcherState::new((*catalog).clone(), spawn)));
        state.lock().unwrap().control = Some(FakeControl {
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
        });
        let reg_socket = fixture.socket.clone();
        let (reg_ready_tx, reg_ready_rx) = mpsc::channel();
        let reg_stop = Arc::new(AtomicBool::new(false));
        let reg_stop_t = reg_stop.clone();
        let registry = std::thread::spawn(move || {
            let mut client = connect(
                &reg_socket,
                "com.albox.system.registry",
                Duration::from_secs(2),
            )
            .unwrap();
            reg_ready_tx.send(()).unwrap();
            while !reg_stop_t.load(std::sync::atomic::Ordering::SeqCst) {
                match client.recv(Duration::from_millis(50)) {
                    Ok(req) if req.kind == Kind::Request && req.op == "get" => {
                        let _ = client.reply(&req, json!({"value": launcher}));
                    }
                    Err(IpcError::Timeout) => {}
                    _ => break,
                }
            }
        });
        reg_ready_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        let bus = connect_bus(
            &fixture.socket,
            Duration::from_secs(2),
            unsafe { libc::geteuid() },
        )
        .unwrap();
        let mut ipc_registry = IpcRegistry::new(bus.clone());
        let id = restart_launcher_state(
            &mut state.lock().unwrap(),
            &mut ipc_registry,
            Duration::from_secs(1),
            Duration::from_secs(2),
        )
        .unwrap();
        assert_eq!(id.as_str(), launcher);
        assert_eq!(
            state
                .lock()
                .unwrap()
                .live_launcher
                .lock()
                .unwrap()
                .as_ref()
                .map(AppId::as_str),
            Some(launcher)
        );

        let reader_logs = Arc::new(Mutex::new(Vec::<String>::new()));
        let worker_logs = Arc::new(Mutex::new(Vec::<String>::new()));
        let (ingress_tx, ingress_rx) = mpsc::channel::<(String, String, &'static str)>();
        let stop = Arc::new(AtomicBool::new(false));
        let dispatcher = Dispatcher::new(state.clone(), catalog);
        let server_reader_logs = reader_logs.clone();
        let server_worker_logs = worker_logs.clone();
        let server_stop = stop.clone();
        let server = std::thread::spawn(move || {
            serve_bus_with_hooks(
                bus,
                dispatcher,
                server_stop,
                None,
                move |line| server_reader_logs.lock().unwrap().push(line.to_string()),
                move |line| server_worker_logs.lock().unwrap().push(line.to_string()),
                move |from, op, outcome| {
                    let _ = ingress_tx.send((from.to_string(), op.to_string(), outcome));
                },
            )
        });

        let (locked_tx, locked_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let mut ready_client = connect(
            &fixture.socket,
            "root",
            Duration::from_secs(2),
        )
        .unwrap();
        let _ = ready_client.request(DISPATCHER_ID, "list", json!({}), Duration::from_secs(2));
        let ready_decision = ingress_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(
            ready_decision,
            (
                "root".to_string(),
                "list".to_string(),
                "enqueued"
            )
        );
        let holder_state = state.clone();
        let holder = std::thread::spawn(move || {
            let _guard = holder_state.lock().unwrap();
            locked_tx.send(()).unwrap();
            let _ = release_rx.recv_timeout(Duration::from_secs(5));
        });
        locked_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        let client_socket = fixture.socket.clone();
        let client = std::thread::spawn(move || {
            let mut app =
                connect(&client_socket, launcher, Duration::from_secs(2)).unwrap();
            app.request(
                DISPATCHER_ID,
                "launch",
                json!({"id": other}),
                Duration::from_secs(5),
            )
        });

        let decision = ingress_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        assert_eq!(
            decision,
            (launcher.to_string(), "launch".to_string(), "enqueued"),
            "live launcher must be enqueued while state lock is held"
        );

        let reply = client.join().unwrap();
        assert_eq!(reply.unwrap().payload, json!({"id": other}));
        let spawn_count = state
            .lock()
            .unwrap()
            .spawn
            .calls
            .iter()
            .filter(|c| c.as_str() == format!("spawn:{other}"))
            .count();
        assert_eq!(spawn_count, 1);
        assert!(worker_logs.lock().unwrap().iter().any(|l| {
            l == "DISPATCHER_REQUEST from=com.albox.app.launcher op=launch id=com.albox.app.second result=ok"
        }));
        assert!(!reader_logs
            .lock()
            .unwrap()
            .iter()
            .any(|l| l.contains("DISPATCHER_REJECT") && l.contains(launcher)));

        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        reg_stop.store(true, std::sync::atomic::Ordering::SeqCst);
        fixture.broker.shutdown();
        let _ = server.join();
        let _ = registry.join();
        let _ = std::fs::remove_dir_all(fixture.root);
    }

    #[test]
    fn non_launcher_app_rejected_under_held_state_lock() {
        use std::io::Write;
        use std::process::{Command, Stdio};
        use std::sync::atomic::AtomicBool;
        let fixture = broker_fixture(2);
        let launcher = "com.albox.app.launcher";
        let other = "com.albox.app.second";
        let catalog = Arc::new(catalog_for_ids(&[launcher, other]));
        let spawn = FakeSpawn::default();
        let state: SharedState<FakeControl, FakeSpawn> =
            Arc::new(Mutex::new(DispatcherState::new((*catalog).clone(), spawn)));
        let bus = connect_bus(
            &fixture.socket,
            Duration::from_secs(2),
            unsafe { libc::geteuid() },
        )
        .unwrap();
        let reader_logs = Arc::new(Mutex::new(Vec::<String>::new()));
        let ingress = Arc::new(Mutex::new(Vec::<(String, String, &'static str)>::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let dispatcher = Dispatcher::new(state.clone(), catalog);
        let server_reader_logs = reader_logs.clone();
        let server_ingress = ingress.clone();
        let server_stop = stop.clone();
        let server = std::thread::spawn(move || {
            serve_bus_with_hooks(
                bus,
                dispatcher,
                server_stop,
                None,
                move |line| server_reader_logs.lock().unwrap().push(line.to_string()),
                |_| {},
                move |from, op, outcome| {
                    server_ingress.lock().unwrap().push((
                        from.to_string(),
                        op.to_string(),
                        outcome,
                    ));
                },
            )
        });

        let (locked_tx, locked_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let mut ready_client = connect(
            &fixture.socket,
            "root",
            Duration::from_secs(2),
        )
        .unwrap();
        let _ = ready_client.request(DISPATCHER_ID, "list", json!({}), Duration::from_secs(2));
        assert!(ingress
            .lock()
            .unwrap()
            .iter()
            .any(|(from, op, outcome)| from == "root"
                && op == "list"
                && *outcome == "enqueued"));
        let pids = state.lock().unwrap().pids.clone();
        let holder_state = state.clone();
        let holder = std::thread::spawn(move || {
            let _guard = holder_state.lock().unwrap();
            locked_tx.send(()).unwrap();
            let _ = release_rx.recv_timeout(Duration::from_secs(5));
        });
        locked_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "runtime::tests::broker_other_app_probe",
                "--nocapture",
            ])
            .env("T857_BROKER_PROBE_SOCKET", &fixture.socket)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let child_pid = child.id() as i32;
        if let Some(start_time) = read_proc_starttime(child_pid) {
            pids.lock().unwrap().insert(
                child_pid,
                PidIdentity {
                    app_id: AppId::parse(other.as_bytes()).unwrap(),
                    start_time,
                },
            );
        }
        child.stdin.as_mut().unwrap().write_all(&[1]).unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "probe failed: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        let busy_count = ingress
            .lock()
            .unwrap()
            .iter()
            .filter(|(from, _, outcome)| from == other && *outcome == "state_busy")
            .count();
        release_tx.send(()).unwrap();
        holder.join().unwrap();

        assert_eq!(
            busy_count, 6,
            "all 6 probe ops must hit state_busy while lock is held"
        );
        assert!(reader_logs
            .lock()
            .unwrap()
            .iter()
            .any(|l| l.contains("DISPATCHER_REJECT reason=state_busy from=com.albox.app.second")));

        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        fixture.broker.shutdown();
        let _ = server.join();
        let _ = std::fs::remove_dir_all(fixture.root);
    }

    #[test]
    fn full_worker_channel_logs_queue_full_reject() {
        use std::sync::atomic::AtomicBool;
        struct GateSpawn {
            entered: Mutex<Option<mpsc::Sender<()>>>,
            release: Mutex<Option<mpsc::Receiver<()>>>,
        }
        impl SpawnPeer for GateSpawn {
            fn list(&mut self) -> Result<Vec<SpawnProc>, String> {
                Ok(Vec::new())
            }
            fn stop(&mut self, _: &AppId) -> Result<(), String> {
                Ok(())
            }
            fn stop_all(&mut self) -> Result<(), String> {
                Ok(())
            }
            fn spawn(&mut self, _: &AppId, _: &OwnedFd) -> Result<i32, String> {
                if let Some(tx) = self.entered.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release.lock().unwrap().take() {
                    let _ = rx.recv_timeout(Duration::from_secs(5));
                }
                Ok(1)
            }
        }
        let fixture = broker_fixture(18);
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let catalog = Arc::new(catalog());
        let state: SharedState<FakeControl, GateSpawn> =
            Arc::new(Mutex::new(DispatcherState::new(
                (*catalog).clone(),
                GateSpawn {
                    entered: Mutex::new(Some(entered_tx)),
                    release: Mutex::new(Some(release_rx)),
                },
            )));
        state.lock().unwrap().control = Some(FakeControl {
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
        });
        let bus = connect_bus(
            &fixture.socket,
            Duration::from_secs(2),
            unsafe { libc::geteuid() },
        )
        .unwrap();
        let reader_logs = Arc::new(Mutex::new(Vec::<String>::new()));
        let (ingress_tx, ingress_rx) = mpsc::channel::<(String, String, &'static str)>();
        let stop = Arc::new(AtomicBool::new(false));
        let dispatcher = Dispatcher::new(state, catalog);
        let server_reader_logs = reader_logs.clone();
        let server_stop = stop.clone();
        let server = std::thread::spawn(move || {
            serve_bus_with_hooks(
                bus,
                dispatcher,
                server_stop,
                None,
                move |line| server_reader_logs.lock().unwrap().push(line.to_string()),
                |_| {},
                move |from, op, outcome| {
                    let _ = ingress_tx.send((from.to_string(), op.to_string(), outcome));
                },
            )
        });

        let root = connect_raw_root(&fixture.socket);
        // Send req 1 and wait until the worker is blocked inside GateSpawn::spawn.
        send_routed_request(&root, 100, "launch", json!({"id":"com.albox.app.launcher"}));
        assert_eq!(
            ingress_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            ("root".to_string(), "launch".to_string(), "enqueued")
        );
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        // Fill all 16 bounded channel slots deterministically.
        for i in 1..=16 {
            send_routed_request(
                &root,
                100 + i as u64,
                "launch",
                json!({"id":"com.albox.app.launcher"}),
            );
        }
        for _ in 0..16 {
            let (_, op, outcome) = ingress_rx.recv_timeout(Duration::from_secs(2)).unwrap();
            assert_eq!((op.as_str(), outcome), ("launch", "enqueued"));
        }

        // The 18th request must deterministically hit queue_full while the worker is gated.
        send_routed_request(&root, 117, "launch", json!({"id":"com.albox.app.launcher"}));
        let mut saw_busy = false;
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Ok(m) = recv_message(&root, MAX_REPLY_LEN, Deadline::after(Duration::from_millis(200))) {
                if m.message.id == 117 {
                    assert_eq!(m.message.kind, Kind::Error);
                    assert_eq!(m.message.payload.get("code").and_then(Value::as_str), Some("refused"));
                    assert_eq!(m.message.payload.get("message").and_then(Value::as_str), Some("busy"));
                    saw_busy = true;
                    break;
                }
            }
        }
        assert!(saw_busy, "18th request did not get busy");
        assert_eq!(
            ingress_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            ("root".to_string(), "launch".to_string(), "queue_full")
        );
        let expected_log =
            "DISPATCHER_REJECT reason=queue_full from=root op=launch id=com.albox.app.launcher";
        assert!(
            reader_logs
                .lock()
                .unwrap()
                .iter()
                .any(|l| l == expected_log),
            "missing expected reject log: {expected_log}"
        );

        let _ = release_tx.send(());
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        fixture.broker.shutdown();
        let _ = server.join();
        let _ = std::fs::remove_dir_all(fixture.root);
    }

    #[test]
    fn live_launcher_stale_hint_denied_and_lifecycle_clears() {
        use std::sync::atomic::AtomicBool;
        let launcher = "com.albox.app.launcher";
        let other = "com.albox.app.second";
        let launcher_id = AppId::parse(launcher.as_bytes()).unwrap();
        let other_id = AppId::parse(other.as_bytes()).unwrap();
        let catalog = Arc::new(catalog_for_ids(&[launcher, other]));
        let spawn = FakeSpawn {
            pid_override: Some(1234),
            ..Default::default()
        };
        let state: SharedState<FakeControl, FakeSpawn> =
            Arc::new(Mutex::new(DispatcherState::new((*catalog).clone(), spawn)));
        let live_hint = state.lock().unwrap().live_launcher.clone();
        assert!(live_hint.lock().unwrap().is_none());

        // Control installed + start_launcher_state populates live_launcher.
        state.lock().unwrap().control = Some(FakeControl {
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
        });
        struct StaticRegistry(&'static str);
        impl RegistryPeer for StaticRegistry {
            fn launcher_id(&mut self) -> Result<String, String> {
                Ok(self.0.to_string())
            }
        }
        restart_launcher_state(
            &mut state.lock().unwrap(),
            &mut StaticRegistry(launcher),
            Duration::from_secs(1),
            Duration::from_secs(2),
        )
        .unwrap();
        assert_eq!(
            live_hint.lock().unwrap().as_ref().map(AppId::as_str),
            Some(launcher)
        );

        // Stale hint does not bypass worker launcher_authorized() when registry changes.
        let mut dispatcher = Dispatcher::new(state.clone(), catalog.clone());
        let mut worker_logs = Vec::new();
        let mut subscriber = None;
        let mut req = Message::new(Kind::Request, 1, "launch", json!({"id": other}));
        req.from = Some(launcher.to_string());
        let res = execute_worker_request(
            &req,
            &mut dispatcher,
            &mut StaticRegistry(other),
            &mut subscriber,
            &mut |line| worker_logs.push(line.to_string()),
        );
        assert_eq!(res.unwrap_err(), "permission_denied");
        assert!(worker_logs
            .iter()
            .any(|l| l.contains("DISPATCHER_REQUEST") && l.ends_with("result=refused")));

        // Dispatcher::stop clears live_launcher when stopping the launcher.
        dispatcher.stop(&launcher_id).unwrap();
        assert!(live_hint.lock().unwrap().is_none());

        // restart_launcher_state leaves live_launcher untouched on failure.
        *live_hint.lock().unwrap() = Some(launcher_id.clone());
        let _ = restart_launcher_state(
            &mut state.lock().unwrap(),
            &mut StaticRegistry("com.albox.app.missing"),
            Duration::from_secs(1),
            Duration::from_secs(2),
        );
        assert!(live_hint.lock().unwrap().is_some());

        // process_exited (launcher-exit branch) clears live_launcher.
        restart_launcher_state(
            &mut state.lock().unwrap(),
            &mut StaticRegistry(launcher),
            Duration::from_secs(1),
            Duration::from_secs(2),
        )
        .unwrap();
        assert_eq!(
            live_hint.lock().unwrap().as_ref().map(AppId::as_str),
            Some(launcher)
        );
        state.lock().unwrap().spawn.exited.push_back(Exited {
            id: launcher_id.clone(),
            pid: 1234,
            status: 0,
        });
        let _ = process_exited(&mut state.lock().unwrap(), &mut |_| {});
        assert!(live_hint.lock().unwrap().is_none());

        // process_exited (spawn-error branch) clears live_launcher.
        struct FailPollSpawn;
        impl SpawnPeer for FailPollSpawn {
            fn list(&mut self) -> Result<Vec<SpawnProc>, String> {
                Ok(Vec::new())
            }
            fn stop(&mut self, _: &AppId) -> Result<(), String> {
                Ok(())
            }
            fn stop_all(&mut self) -> Result<(), String> {
                Ok(())
            }
            fn spawn(&mut self, _: &AppId, _: &OwnedFd) -> Result<i32, String> {
                Ok(1234)
            }
            fn poll_exited(&mut self) -> Result<Vec<Exited>, String> {
                Err("poll_failed".into())
            }
        }
        let err_state: SharedState<FakeControl, FailPollSpawn> = Arc::new(Mutex::new(
            DispatcherState::new((*catalog).clone(), FailPollSpawn),
        ));
        let err_hint = err_state.lock().unwrap().live_launcher.clone();
        {
            let mut es = err_state.lock().unwrap();
            es.control = Some(FakeControl {
                fail_create: false,
                fail_error: None,
                calls: vec![],
                ready: VecDeque::new(),
                poll_count: None,
            });
            es.slots.push(launcher_id.clone());
            es.slot_pids.insert(launcher_id.clone(), 1234);
            es.launcher = Some(RunningLauncher {
                id: launcher_id.clone(),
                pid: 1234,
                started: Instant::now(),
            });
            sync_live_launcher(&es);
        }
        assert_eq!(
            err_hint.lock().unwrap().as_ref().map(AppId::as_str),
            Some(launcher)
        );
        let _ = process_exited(&mut err_state.lock().unwrap(), &mut |_| {});
        assert_eq!(
            err_hint.lock().unwrap().as_ref().map(AppId::as_str),
            Some(launcher),
            "poll_exited error must preserve live_launcher and state"
        );

        // Production run_until clears live_launcher when control disconnects.
        {
            let mut s = state.lock().unwrap();
            s.slots.push(launcher_id.clone());
            s.slot_pids.insert(launcher_id.clone(), 1234);
            s.launcher = Some(RunningLauncher {
                id: launcher_id,
                pid: 1234,
                started: Instant::now(),
            });
            sync_live_launcher(&s);
        }
        assert!(live_hint.lock().unwrap().is_some());
        let mut stop_calls = 0usize;
        let mut cleared_at_disconnect = false;
        let (_notice_tx, notice_rx) = mpsc::channel();
        run_until(
            &state,
            || {
                Ok(FakeControl {
                    fail_create: false,
                    fail_error: None,
                    calls: vec![],
                    ready: VecDeque::from([Err("disconnected".into())]),
                    poll_count: None,
                })
            },
            || Ok((true, 1)),
            notice_rx,
            &mut StaticRegistry(launcher),
            Duration::from_secs(1),
            Duration::from_secs(2),
            || {
                let current = stop_calls;
                stop_calls += 1;
                if current == 0 {
                    false
                } else {
                    cleared_at_disconnect = live_hint.lock().unwrap().is_none();
                    true
                }
            },
            |_| {},
        );
        assert!(
            cleared_at_disconnect,
            "live_launcher must be cleared at the ready-error disconnect boundary before final teardown"
        );
        let _ = other_id;
        let _ = AtomicBool::new(false);
    }

    #[test]
    fn reject_logger_caps_buckets_sanitizes_and_poisoned_hint_fails_closed() {
        let mut logger = RejectLogger::new();
        let launch_msg = Message::new(
            Kind::Request,
            1,
            "launch",
            json!({"id": "com.albox.app.second"}),
        );
        let invalid_id_launch = Message::new(Kind::Request, 2, "launch", json!({"id": "bad id"}));
        let weird_msg = Message::new(Kind::Request, 3, "bogus\nop=fake", json!({"id": "bad id"}));

        let buckets: [(&str, &str, &Message, String); 4] = [
            (
                "state_busy",
                "launch",
                &launch_msg,
                "DISPATCHER_REJECT reason=state_busy from=com.albox.app.second op=launch id=com.albox.app.second".to_string(),
            ),
            (
                "state_busy",
                "other",
                &weird_msg,
                "DISPATCHER_REJECT reason=state_busy from=com.albox.app.second op=other".to_string(),
            ),
            (
                "queue_full",
                "launch",
                &invalid_id_launch,
                "DISPATCHER_REJECT reason=queue_full from=com.albox.app.second op=launch".to_string(),
            ),
            (
                "queue_full",
                "other",
                &weird_msg,
                "DISPATCHER_REJECT reason=queue_full from=com.albox.app.second op=other".to_string(),
            ),
        ];
        for (reason, op_bucket, msg, expected_line) in buckets {
            let mut lines = Vec::new();
            for _ in 0..10 {
                logger.log(reason, "com.albox.app.second", msg, &mut |l| {
                    lines.push(l.to_string())
                });
            }
            let mut expected = vec![expected_line; 8];
            expected.push(format!(
                "DISPATCHER_REJECT suppressed=true bucket={reason}:{op_bucket}"
            ));
            assert_eq!(lines, expected, "bucket {reason}:{op_bucket}");
        }

        // Poisoned live_launcher fails closed on the shared production admission predicate.
        let poisoned = Arc::new(Mutex::new(Some(
            AppId::parse(b"com.albox.app.launcher").unwrap(),
        )));
        let p = poisoned.clone();
        let _ = std::thread::spawn(move || {
            let _g = p.lock().unwrap();
            panic!("poison live_launcher");
        })
        .join();
        assert!(
            !live_launcher_hint_matches(&poisoned, "com.albox.app.launcher"),
            "poisoned live_launcher must fail closed"
        );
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
    fn debug_op_lines_are_ordered_launch_then_stop() {
        use albox_ipc::debuglog::debug_line_for_uid;
        // SAFETY: geteuid has no preconditions.
        let uid = unsafe { libc::geteuid() };
        let dir = debug_dir("dispatcher", true);
        let id = "com.albox.app.second";
        debug_line_for_uid(
            &dir,
            uid,
            uid,
            "dispatcher",
            "DISPATCHER_OP",
            op_fields("launch", id, "worker", "ok", 3),
        );
        debug_line_for_uid(
            &dir,
            uid,
            uid,
            "dispatcher",
            "DISPATCHER_OP",
            op_fields("stop", id, "worker", "refused", 12),
        );
        let exited = Exited {
            id: AppId::parse(id.as_bytes()).unwrap(),
            pid: 9,
            status: 0,
        };
        debug_line_for_uid(
            &dir,
            uid,
            uid,
            "dispatcher",
            "DISPATCHER_APP_EXIT",
            app_exit_fields(&exited),
        );
        let text = std::fs::read_to_string(dir.join("dispatcher.log")).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3, "{text}");
        assert!(lines[0].starts_with("DISPATCHER_OP op=launch id=com.albox.app.second stage=worker result=ok ms_since_received=3 t_ms="));
        assert!(lines[1].starts_with("DISPATCHER_OP op=stop id=com.albox.app.second stage=worker result=refused ms_since_received=12 t_ms="));
        assert!(lines[2]
            .starts_with("DISPATCHER_APP_EXIT id=com.albox.app.second pid=9 status=0 t_ms="));
    }

    #[test]
    fn debug_closure_not_called_when_file_absent() {
        use albox_ipc::debuglog::debug_line_for_uid;
        // SAFETY: geteuid has no preconditions.
        let uid = unsafe { libc::geteuid() };
        let dir = debug_dir("dispatcher", false);
        let mut called = false;
        debug_line_for_uid(&dir, uid, uid, "dispatcher", "DISPATCHER_OP", |_| {
            called = true
        });
        assert!(!called);
        assert!(!dir.join("dispatcher.log").exists());
    }

    #[test]
    fn dispatcher_wire_contract_raw_json() {
        use albox_ipc::BusClient;

        fn sorted_keys(v: &Value) -> Vec<String> {
            let mut keys: Vec<String> = v
                .as_object()
                .expect("expected json object")
                .keys()
                .cloned()
                .collect();
            keys.sort();
            keys
        }

        fn send_req(
            bus: &mut BusClient,
            to: &str,
            op: &str,
            payload: Value,
        ) -> Result<Message, IpcError> {
            bus.request(to, op, payload, Duration::from_secs(2))
        }

        fn assert_err(
            reply: Result<Message, IpcError>,
            expected_code: &str,
            expected_msg_prefix: &str,
        ) {
            match reply {
                Err(IpcError::Remote { code, message }) => {
                    assert_eq!(code, expected_code, "unexpected error code");
                    assert!(
                        message.starts_with(expected_msg_prefix),
                        "expected message starting with {expected_msg_prefix:?}, got {message:?}"
                    );
                }
                other => panic!(
                    "expected Remote error {expected_code}/{expected_msg_prefix}, got {other:?}"
                ),
            }
        }

        let fixture = broker_fixture(0);
        let cat_both = catalog_for_ids(&["com.albox.app.launcher", "com.albox.app.second"]);
        let cat_arc = Arc::new(cat_both.clone());
        let self_pid = std::process::id() as i32;
        let spawn = FakeSpawn {
            pid_override: Some(self_pid),
            ..Default::default()
        };
        let state = Arc::new(Mutex::new(DispatcherState::new(cat_both, spawn)));
        let start_time = read_proc_starttime(self_pid).expect("proc starttime");
        {
            let mut s = state.lock().unwrap();
            s.control = Some(FakeControl {
                fail_create: false,
                fail_error: None,
                calls: vec![],
                ready: VecDeque::new(),
                poll_count: None,
            });
            s.pids.lock().unwrap().insert(
                self_pid,
                PidIdentity {
                    app_id: AppId::parse(b"com.albox.app.launcher").unwrap(),
                    start_time,
                },
            );
            let mut reg = FakeRegistry {
                values: VecDeque::new(),
                calls: 0,
            };
            restart_launcher_state(&mut s, &mut reg, Duration::from_secs(1), Duration::from_secs(1))
                .expect("start launcher");
        }

        let stop_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let disp_bus = connect_bus(
            &fixture.socket,
            Duration::from_secs(2),
            unsafe { libc::geteuid() },
        )
        .expect("disp bus");
        let disp_stop = stop_flag.clone();
        let disp = Dispatcher {
            state: state.clone(),
            pids: state.lock().unwrap().pids.clone(),
            catalog: Arc::new(RwLock::new((*cat_arc).clone())),
            scan: || Ok(catalog_for_ids(&["com.albox.app.launcher", "com.albox.app.second"])),
        };
        let server = std::thread::spawn(move || serve_bus(disp_bus, disp, disp_stop));

        let reg_stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reg_launcher = Arc::new(Mutex::new("com.albox.app.launcher".to_owned()));
        let reg_thread = {
            let socket = fixture.socket.clone();
            let stop = reg_stop.clone();
            let value = reg_launcher.clone();
            std::thread::spawn(move || {
                let mut peer = connect(
                    &socket,
                    "com.albox.system.registry",
                    Duration::from_secs(2),
                )
                .expect("registry connect");
                while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                    match peer.recv(Duration::from_millis(80)) {
                        Ok(req) if req.kind == Kind::Request && req.op == "get" => {
                            let val = value.lock().unwrap().clone();
                            let _ = peer.reply(&req, json!({"value": val}));
                        }
                        Err(IpcError::Timeout) => (),
                        Err(_) => break,
                        _ => (),
                    }
                }
            })
        };
        std::thread::sleep(Duration::from_millis(50));

        let mut launcher = connect(
            &fixture.socket,
            "com.albox.app.launcher",
            Duration::from_secs(2),
        )
        .expect("launcher connect");

        {
            let mut d = Dispatcher::new(state.clone(), cat_arc.clone());
            let ident = d.identify_pid(self_pid).expect("identify_pid");
            assert_eq!(sorted_keys(&ident), vec!["app_id", "start_time"]);
        }

        let mut root = connect(&fixture.socket, "root", Duration::from_secs(2))
            .expect("root bus");

        let list_msg = send_req(&mut root, DISPATCHER_ID, "list", json!({})).expect("list");
        assert_eq!(list_msg.kind, Kind::Reply, "{list_msg:?}");
        assert_eq!(sorted_keys(&list_msg.payload), vec!["apps"]);
        for app in list_msg.payload["apps"].as_array().unwrap() {
            assert_eq!(sorted_keys(app), vec!["icon", "id", "name"]);
        }

        let snap_msg = send_req(&mut root, DISPATCHER_ID, "snapshot", json!({})).expect("snapshot");
        assert_eq!(snap_msg.kind, Kind::Reply, "{snap_msg:?}");
        assert_eq!(sorted_keys(&snap_msg.payload), vec!["apps", "cursor", "running"]);
        assert_eq!(sorted_keys(&snap_msg.payload["cursor"]), vec!["epoch", "seq"]);
        let cursor = snap_msg.payload["cursor"].clone();

        let sub_msg = launcher
            .request(DISPATCHER_ID, "subscribe", cursor.clone(), Duration::from_secs(2))
            .expect("subscribe");
        assert_eq!(sub_msg.kind, Kind::Reply, "{sub_msg:?}");
        assert_eq!(sorted_keys(&sub_msg.payload), vec!["cursor"]);
        assert_eq!(sorted_keys(&sub_msg.payload["cursor"]), vec!["epoch", "seq"]);

        for (op, payload) in [
            ("list", json!({"extra": true})),
            ("list", json!(["x"])),
            ("list", json!(null)),
            ("list", json!(1)),
            ("snapshot", json!({"extra": true})),
            ("snapshot", json!([])),
            ("subscribe", json!({"epoch": 1, "seq": 0, "extra": true})),
            ("launch", json!({"id": "com.albox.app.second", "extra": true})),
            ("launch", json!(["com.albox.app.second"])),
            ("stop", json!({"id": "../bad"})),
            ("activate", json!({"id": ""})),
            ("reload", json!({"extra": true})),
        ] {
            let reply = send_req(&mut root, DISPATCHER_ID, op, payload);
            assert_err(reply, "refused", "BadRequest");
        }
        let unk = send_req(&mut root, DISPATCHER_ID, "no_such_op", json!({}));
        assert_err(unk, "refused", "UnknownOp");

        assert_err(
            send_req(&mut root, DISPATCHER_ID, "identify_pid", json!({"pid": 1})),
            "permission_denied",
            "permission_denied",
        );
        assert_err(
            launcher.request(DISPATCHER_ID, "identify_pid", json!({"pid": 1}), Duration::from_secs(2)),
            "permission_denied",
            "permission_denied",
        );
        assert_err(
            launcher.request(DISPATCHER_ID, "reload", json!({}), Duration::from_secs(2)),
            "permission_denied",
            "permission_denied",
        );
        for op in ["launch", "stop", "activate"] {
            assert_err(
                launcher.request(
                    DISPATCHER_ID,
                    op,
                    json!({"id": "com.albox.app.launcher"}),
                    Duration::from_secs(2),
                ),
                "refused",
                "launcher_self_control",
            );
        }
        for bad_pid in [0i64, -1i64, 2147483648i64] {
            let mut m = Message::new(Kind::Request, 1, "identify_pid", json!({"pid": bad_pid}));
            m.from = Some(albox_ipc::broker::BROKER_ID.into());
            assert_eq!(crate::ipc::parse_request(&m), Err(crate::ipc::Refusal::BadRequest));
        }

        let launch_msg = send_req(
            &mut root,
            DISPATCHER_ID,
            "launch",
            json!({"id": "com.albox.app.second"}),
        )
        .expect("launch");
        assert_eq!(launch_msg.kind, Kind::Reply, "{launch_msg:?}");
        assert_eq!(sorted_keys(&launch_msg.payload), vec!["id"]);

        let activate_msg = send_req(
            &mut root,
            DISPATCHER_ID,
            "activate",
            json!({"id": "com.albox.app.second"}),
        )
        .expect("activate");
        assert_eq!(activate_msg.kind, Kind::Reply, "{activate_msg:?}");
        assert_eq!(sorted_keys(&activate_msg.payload), vec!["id"]);

        let stop_msg = send_req(
            &mut root,
            DISPATCHER_ID,
            "stop",
            json!({"id": "com.albox.app.second"}),
        )
        .expect("stop");
        assert_eq!(stop_msg.kind, Kind::Reply, "{stop_msg:?}");
        assert_eq!(sorted_keys(&stop_msg.payload), vec!["id"]);

        let started_ev = launcher.recv(Duration::from_secs(2)).expect("started event");
        assert_eq!(started_ev.kind, Kind::Event);
        assert_eq!(started_ev.op, "app_state");
        assert_eq!(sorted_keys(&started_ev.payload), vec!["data", "epoch", "seq"]);
        assert_eq!(sorted_keys(&started_ev.payload["data"]), vec!["id", "pid", "type"]);
        assert_eq!(started_ev.payload["data"]["type"], "started");

        let stopped_ev = launcher.recv(Duration::from_secs(2)).expect("stopped event");
        assert_eq!(stopped_ev.kind, Kind::Event);
        assert_eq!(stopped_ev.op, "app_state");
        assert_eq!(sorted_keys(&stopped_ev.payload), vec!["data", "epoch", "seq"]);
        assert_eq!(sorted_keys(&stopped_ev.payload["data"]), vec!["id", "pid", "type"]);
        assert_eq!(stopped_ev.payload["data"]["type"], "stopped");

        {
            let mut s = state.lock().unwrap();
            let ev_data = json!({"type": "exited", "id": "com.albox.app.second", "pid": 42, "status": 0});
            s.events.push(ev_data);
        }
        let exited_ev = launcher.recv(Duration::from_secs(2)).expect("exited event");
        assert_eq!(exited_ev.kind, Kind::Event);
        assert_eq!(exited_ev.op, "app_state");
        assert_eq!(sorted_keys(&exited_ev.payload), vec!["data", "epoch", "seq"]);
        assert_eq!(
            sorted_keys(&exited_ev.payload["data"]),
            vec!["id", "pid", "status", "type"]
        );
        assert_eq!(exited_ev.payload["data"]["type"], "exited");

        let reload_msg = send_req(&mut root, DISPATCHER_ID, "reload", json!({})).expect("reload");
        assert_eq!(reload_msg.kind, Kind::Reply, "{reload_msg:?}");
        assert_eq!(sorted_keys(&reload_msg.payload), Vec::<String>::new());

        {
            let mut s = state.lock().unwrap();
            for i in 0..140 {
                let ev_data = json!({"type": "started", "id": "com.albox.app.second", "pid": i});
                s.events.push(ev_data);
            }
        }
        let gap_ev = loop {
            let ev = launcher.recv(Duration::from_secs(2)).expect("gap event");
            if ev.op == "app_state_gap" {
                break ev;
            }
        };
        assert_eq!(sorted_keys(&gap_ev.payload), vec!["epoch", "seq"]);

        let gap_reply = launcher.request(DISPATCHER_ID, "subscribe", cursor, Duration::from_secs(2));
        assert_err(gap_reply, "gap", "gap ");

        let head_cursor = send_req(&mut root, DISPATCHER_ID, "snapshot", json!({}))
            .expect("head snapshot")
            .payload["cursor"]
            .clone();
        let resub = launcher
            .request(DISPATCHER_ID, "subscribe", head_cursor, Duration::from_secs(2))
            .expect("resub");
        assert_eq!(resub.kind, Kind::Reply, "{resub:?}");
        *reg_launcher.lock().unwrap() = "com.albox.app.other".to_owned();
        let denied_reply =
            launcher.request(DISPATCHER_ID, "no_such_op", json!({}), Duration::from_secs(2));
        assert_err(denied_reply, "permission_denied", "permission_denied");
        {
            let mut s = state.lock().unwrap();
            let ev_data = json!({"type": "apps_changed"});
            s.events.push(ev_data);
        }
        assert!(
            launcher.recv(Duration::from_millis(120)).is_err(),
            "revoked launcher must not receive app_state before re-subscribe"
        );

        reg_stop.store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = reg_thread.join();
        stop_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = server.join();
        let _ = std::fs::remove_dir_all(&fixture.root);
        println!("DISPATCHER_INTERFACE_CONTRACT PASS");
    }

    #[test]
    fn unknown_op_with_null_payload_returns_unknown_op() {
        let (cat_arc, state) = dispatcher_state(FakeSpawn::default());
        let cat = Arc::new(RwLock::new((*cat_arc).clone()));
        let mut reg = FakeRegistry {
            values: VecDeque::new(),
            calls: 0,
        };
        let mut worker = Dispatcher {
            state,
            pids: Arc::new(Mutex::new(HashMap::new())),
            catalog: cat,
            scan: || Ok(catalog()),
        };
        let mut subscriber = None;
        let mut req = Message::new(Kind::Request, 1, "no_such_op", json!(null));
        req.from = Some("root".into());
        assert_eq!(
            execute_worker_request(&req, &mut worker, &mut reg, &mut subscriber, &mut |_| {})
                .unwrap_err(),
            "UnknownOp"
        );
    }

    #[test]
    fn connect_bus_rejects_unexpected_broker_uid() {
        let fixture = broker_fixture(0);
        let wrong_uid = unsafe { libc::geteuid() }.wrapping_add(1);
        let start = Instant::now();
        let err = connect_bus(&fixture.socket, Duration::from_secs(5), wrong_uid)
            .err()
            .expect("expected peer uid mismatch");
        let elapsed = start.elapsed();
        assert!(
            err.contains("unexpected peer uid"),
            "unexpected error: {err}"
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "expected immediate fail-closed error, took {elapsed:?}"
        );
        fixture.broker.shutdown();
        let _ = std::fs::remove_dir_all(&fixture.root);
    }

    #[test]
    fn bus_reconnect_backoff_and_stale_generation_guards() {
        assert!(is_fatal_connect_error(&IpcError::PathTooLong));
        assert!(!is_fatal_connect_error(&IpcError::UnexpectedPeerUid {
            expected: 1,
            got: 2
        }));
        assert!(!is_fatal_connect_error(&IpcError::Timeout));
        assert!(!is_fatal_connect_error(&IpcError::Closed));
        assert!(!is_fatal_connect_error(&IpcError::Io(
            std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "refused")
        )));

        let stop = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let start = Instant::now();
        assert!(!sleep_interruptible(Duration::from_secs(5), &stop));
        assert!(start.elapsed() < Duration::from_millis(100));

        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_bg = stop.clone();
        let flipper = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(40));
            stop_bg.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        let start = Instant::now();
        assert!(!sleep_interruptible(Duration::from_secs(5), &stop));
        assert!(start.elapsed() < Duration::from_secs(1));
        flipper.join().unwrap();

        let uid = unsafe { libc::geteuid() };
        let mut disconnected_reg = IpcRegistry::new(Bus::disconnected("/nonexistent", uid));
        assert_eq!(disconnected_reg.launcher_id(), Err("bus_closed".into()));

        let too_long = format!("/{}", "a".repeat(200));
        let (catalog, state) = dispatcher_state(FakeSpawn::default());
        let dispatcher = Dispatcher::new(state, catalog);
        let start = Instant::now();
        let err = serve_bus_reconnecting(
            Bus::disconnected(&too_long, uid),
            dispatcher,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .unwrap_err();
        assert!(
            err.contains("socket path too long"),
            "unexpected fatal error: {err}"
        );
        assert!(start.elapsed() < Duration::from_secs(1));

        let BrokerFixture {
            root,
            socket,
            ids,
            broker: broker1,
        } = broker_fixture(0);
        let bus = connect_bus(&socket, BUS_WAIT, uid).unwrap();
        let old_gen = bus.current_gen().unwrap();
        broker1.shutdown();
        bus.0.lock().unwrap().client.disconnect();
        assert!(!bus.is_connected());

        let broker2 = start_broker(&socket, &ids);
        let new_gen = loop {
            match bus.ensure_connected_step() {
                ReconnectStep::Connected { generation, .. } => break generation,
                ReconnectStep::Backoff(rem) => std::thread::sleep(rem),
                ReconnectStep::Retry { wait, .. } => std::thread::sleep(wait),
                ReconnectStep::Fatal(e) => panic!("unexpected fatal reconnect: {e}"),
            }
        };
        assert_ne!(new_gen, old_gen);
        assert!(bus.is_connected());
        assert_eq!(bus.current_gen(), Some(new_gen));

        let dummy_req = Message::new(Kind::Request, 1, "snapshot", json!({}));
        assert!(matches!(
            bus.reply_for_gen(old_gen, &dummy_req, json!({})),
            Err(BusSendError::Stale)
        ));
        assert!(matches!(
            bus.send_event_for_gen(old_gen, "com.albox.system.probe", "app_state", json!({})),
            Err(BusSendError::Stale)
        ));
        assert!(bus.is_connected());
        assert_eq!(bus.current_gen(), Some(new_gen));

        broker2.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn bus_reconnect_unexpected_peer_uid_retries_at_max_delay_and_stops() {
        use std::io::Read;
        use std::os::unix::net::UnixListener;

        let root = std::env::temp_dir().join(format!(
            "dispatcher-uid-mismatch-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let socket = root.join("bus.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop_accept = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_accept_bg = stop_accept.clone();
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let accepted_bg = accepted.clone();
        let bytes_read = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let bytes_read_bg = bytes_read.clone();
        let acceptor = std::thread::spawn(move || {
            while !stop_accept_bg.load(std::sync::atomic::Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        accepted_bg.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let _ = stream.set_read_timeout(Some(Duration::from_millis(50)));
                        let mut buf = [0u8; 64];
                        if let Ok(n) = stream.read(&mut buf) {
                            bytes_read_bg.fetch_add(n, std::sync::atomic::Ordering::SeqCst);
                        }
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        let wrong_uid = unsafe { libc::geteuid() }.wrapping_add(1);
        let bus = Bus::disconnected_with_policy(
            &socket,
            wrong_uid,
            ReconnectPolicy {
                initial_delay: Duration::from_millis(20),
                max_delay: Duration::from_millis(150),
                connect_timeout: Duration::from_millis(200),
            },
        );
        let (catalog, state) = dispatcher_state(FakeSpawn::default());
        let dispatcher = Dispatcher::new(state.clone(), catalog);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let logs = Arc::new(Mutex::new(Vec::<String>::new()));
        let logs_bg = logs.clone();
        let server_stop = stop.clone();
        let server = std::thread::spawn(move || {
            serve_bus_reconnecting_with_hooks(bus, dispatcher, server_stop, None, move |line| {
                logs_bg.lock().unwrap().push(line.to_owned());
            })
        });

        std::thread::sleep(Duration::from_millis(380));
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        let res = server.join().unwrap();
        assert_eq!(res, Ok(()));
        stop_accept.store(true, std::sync::atomic::Ordering::SeqCst);
        acceptor.join().unwrap();

        let count = accepted.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            (2..=4).contains(&count),
            "expected bounded retry count in 2..=4, got {count}"
        );
        assert_eq!(bytes_read.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(logs
            .lock()
            .unwrap()
            .iter()
            .any(|l| l.contains("DISPATCHER_BUS_RECONNECT_UID_MISMATCH")));
        assert!(state.lock().unwrap().spawn.calls.is_empty());
        assert!(state.lock().unwrap().control.is_some());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn serve_bus_reconnecting_honors_stop_while_broker_down() {
        let uid = unsafe { libc::geteuid() };
        let missing = std::env::temp_dir().join(format!(
            "dispatcher-missing-{}-{}.sock",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let bus = Bus::disconnected_with_policy(
            &missing,
            uid,
            ReconnectPolicy {
                initial_delay: Duration::from_secs(5),
                max_delay: Duration::from_secs(5),
                connect_timeout: Duration::from_millis(200),
            },
        );
        let (catalog, state) = dispatcher_state(FakeSpawn::default());
        let dispatcher = Dispatcher::new(state, catalog);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let server_stop = stop.clone();
        let server =
            std::thread::spawn(move || serve_bus_reconnecting(bus, dispatcher, server_stop));
        std::thread::sleep(Duration::from_millis(50));
        let start = Instant::now();
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(server.join().unwrap(), Ok(()));
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "stop took {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn bus_closed_restart_and_start_wait_for_reconnect() {
        let (_catalog, state) = dispatcher_state(FakeSpawn::default());
        {
            let mut s = state.lock().unwrap();
            s.restart_at = Some(Instant::now() - Duration::from_millis(1));
        }
        let mut reg = FakeRegistry {
            values: VecDeque::from(vec![
                Err("bus_closed".into()),
                Err("bus_closed".into()),
                Err("bus_closed".into()),
                Err("bus_closed".into()),
                Ok("com.albox.app.launcher".into()),
            ]),
            calls: 0,
        };
        let mut last_log = None;
        for _ in 0..4 {
            let mut s = state.lock().unwrap();
            s.restart_at = Some(Instant::now() - Duration::from_millis(1));
            assert_eq!(
                try_scheduled_restart(
                    &mut s,
                    &mut reg,
                    Duration::from_millis(50),
                    Duration::from_secs(1),
                    Duration::from_secs(1),
                    |_| {},
                    &mut last_log,
                ),
                RestartOutcome::RetryAfter
            );
            assert!(s.supervisor.enabled());
            assert!(s.restart_at.is_some());
        }
        {
            let mut s = state.lock().unwrap();
            s.restart_at = Some(Instant::now() - Duration::from_millis(1));
            assert_eq!(
                try_scheduled_restart(
                    &mut s,
                    &mut reg,
                    Duration::from_millis(50),
                    Duration::from_secs(1),
                    Duration::from_secs(1),
                    |_| {},
                    &mut last_log,
                ),
                RestartOutcome::Started
            );
            assert!(s
                .spawn
                .calls
                .contains(&"spawn:com.albox.app.launcher".to_string()));
        }

        let (_catalog, state2) = dispatcher_state(FakeSpawn::default());
        let mut reg2 = FakeRegistry {
            values: VecDeque::from(vec![
                Err("bus_closed".into()),
                Ok("com.albox.app.launcher".into()),
            ]),
            calls: 0,
        };
        let state2_check = state2.clone();
        let stop_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_flag_poll = stop_flag.clone();
        let deadline = Instant::now() + Duration::from_secs(3);
        let (_notice_tx, notice_rx) = mpsc::channel();
        run_until(
            &state2,
            || {
                Ok(FakeControl {
                    fail_create: false,
                    fail_error: None,
                    calls: vec![],
                    ready: VecDeque::from([Ok(Some(1))]),
                    poll_count: None,
                })
            },
            || Ok((true, 1)),
            notice_rx,
            &mut reg2,
            Duration::from_millis(50),
            Duration::from_secs(1),
            move || {
                if state2_check
                    .lock()
                    .unwrap()
                    .spawn
                    .calls
                    .contains(&"spawn:com.albox.app.launcher".to_string())
                    || Instant::now() >= deadline
                {
                    stop_flag_poll.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                stop_flag_poll.load(std::sync::atomic::Ordering::SeqCst)
            },
            |_| {},
        );
        let guard = state2.lock().unwrap();
        assert!(guard.supervisor.enabled());
        assert!(guard
            .spawn
            .calls
            .contains(&"spawn:com.albox.app.launcher".to_string()));
    }

    #[test]
    fn broker_restart_preserves_control_and_apps_and_resumes_all_ops() {
        use std::process::{Command, Stdio};

        let BrokerFixture {
            root,
            socket,
            ids,
            broker: broker1,
        } = broker_fixture(0);
        let uid = unsafe { libc::geteuid() };
        let catalog = Arc::new(catalog_for_ids(&[
            "com.albox.app.launcher",
            "com.albox.app.second",
        ]));
        let spawn = FakeSpawn {
            pid_override: Some(std::process::id() as i32),
            ..FakeSpawn::default()
        };
        let state: SharedState<FakeControl, FakeSpawn> =
            Arc::new(Mutex::new(DispatcherState::new((*catalog).clone(), spawn)));
        let bus = connect_bus(&socket, BUS_WAIT, uid).unwrap();

        let start_registry = |sock: &Path| {
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let stop_bg = stop.clone();
            let sock = sock.to_path_buf();
            let handle = std::thread::spawn(move || {
                let mut reg = connect(&sock, "com.albox.system.registry", BUS_WAIT).unwrap();
                while !stop_bg.load(std::sync::atomic::Ordering::SeqCst) {
                    if let Ok(req) = reg.recv(Duration::from_millis(20)) {
                        if req.kind == Kind::Request {
                            let _ = reg.reply(&req, json!({"value": "com.albox.app.launcher"}));
                        }
                    }
                }
            });
            (stop, handle)
        };

        let (reg1_stop, reg1_handle) = start_registry(&socket);

        let control_connect_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let control_connect_count_bg = control_connect_count.clone();
        let run_stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let run_stop_bg = run_stop.clone();
        let run_state = state.clone();
        let run_bus = bus.clone();
        let run_handle = std::thread::spawn(move || {
            let mut reg = IpcRegistry::new(run_bus);
            run(
                &run_state,
                move || {
                    control_connect_count_bg.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(FakeControl {
                        fail_create: false,
                        fail_error: None,
                        calls: vec![],
                        ready: VecDeque::from([Ok(Some(1))]),
                        poll_count: None,
                    })
                },
                || Ok((true, 1)),
                mpsc::channel().1,
                &mut reg,
                Duration::from_secs(2),
                Duration::from_secs(1),
                move || run_stop_bg.load(std::sync::atomic::Ordering::SeqCst),
            );
        });

        let bus_stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let bus_stop_bg = bus_stop.clone();
        let server_bus = bus.clone();
        let server_dispatcher = Dispatcher::new(state.clone(), catalog.clone());
        let bus_handle = std::thread::spawn(move || {
            serve_bus_reconnecting(server_bus, server_dispatcher, bus_stop_bg)
        });

        let wait_until = |msg: &str, mut f: Box<dyn FnMut() -> bool>| {
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if f() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            panic!("timed out waiting for: {msg}");
        };

        let stop_all_count = || {
            state
                .lock()
                .unwrap()
                .spawn
                .calls
                .iter()
                .filter(|c| c.as_str() == "stop_all")
                .count()
        };
        wait_until(
            "launcher start",
            Box::new(|| {
                stop_all_count() == 0
                    && control_connect_count.load(std::sync::atomic::Ordering::SeqCst) == 1
                    && state
                        .lock()
                        .unwrap()
                        .live_launcher
                        .lock()
                        .unwrap()
                        .as_ref()
                        .map(|id| id.as_str())
                        == Some("com.albox.app.launcher")
            }),
        );

        let mut launcher = connect(&socket, "com.albox.app.launcher", BUS_WAIT).unwrap();
        let snap1 = launcher
            .request(DISPATCHER_ID, "snapshot", json!({}), Duration::from_secs(2))
            .unwrap();
        let epoch_before = snap1.payload["cursor"]["epoch"].as_u64().unwrap();
        let sub1 = launcher
            .request(
                DISPATCHER_ID,
                "subscribe",
                json!({"epoch": epoch_before, "seq": snap1.payload["cursor"]["seq"].as_u64().unwrap()}),
                Duration::from_secs(2),
            )
            .unwrap();
        assert_eq!(sub1.kind, Kind::Reply);

        struct ChildGuard(Option<std::process::Child>);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                if let Some(mut c) = self.0.take() {
                    let _ = c.kill();
                    let _ = c.wait();
                }
            }
        }
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "runtime::tests::broker_other_app_probe",
                "--nocapture",
            ])
            .env("T857_BROKER_PROBE_SOCKET", &socket)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let child_pid = child.id() as i32;
        let _child_guard = ChildGuard(Some(child));
        state.lock().unwrap().spawn.pid_override = Some(child_pid);

        let launch_res = launcher
            .request(
                DISPATCHER_ID,
                "launch",
                json!({"id": "com.albox.app.second"}),
                Duration::from_secs(2),
            )
            .unwrap();
        assert_eq!(launch_res.kind, Kind::Reply);

        let started_ev = {
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                match launcher.recv(Duration::from_millis(50)) {
                    Ok(ev) if ev.kind == Kind::Event && ev.op == "app_state" => break ev,
                    Ok(_) => {}
                    Err(IpcError::Timeout) if Instant::now() < deadline => {}
                    Err(e) => panic!("expected started event: {e}"),
                }
            }
        };
        assert_eq!(started_ev.payload["data"]["type"], "started");
        let saved_epoch = started_ev.payload["epoch"].as_u64().unwrap();
        let saved_seq = started_ev.payload["seq"].as_u64().unwrap();

        let self_pid = std::process::id() as i32;
        let old_gen = bus.current_gen().unwrap();
        reg1_stop.store(true, std::sync::atomic::Ordering::SeqCst);
        reg1_handle.join().unwrap();
        drop(launcher);
        broker1.shutdown();

        wait_until("bus disconnect", Box::new(|| !bus.is_connected()));
        assert_eq!(
            IpcRegistry::new(bus.clone()).launcher_id(),
            Err("bus_closed".into())
        );
        {
            let guard = state.lock().unwrap();
            assert!(guard.control.is_some());
            assert_eq!(
                guard
                    .spawn
                    .calls
                    .iter()
                    .filter(|c| c.as_str() == "stop_all")
                    .count(),
                0
            );
            assert_eq!(
                control_connect_count.load(std::sync::atomic::Ordering::SeqCst),
                1
            );
            assert!(guard
                .slots
                .iter()
                .any(|id| id.as_str() == "com.albox.app.launcher"));
            assert!(guard
                .slots
                .iter()
                .any(|id| id.as_str() == "com.albox.app.second"));
            assert_eq!(
                guard
                    .live_launcher
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|id| id.as_str()),
                Some("com.albox.app.launcher")
            );
        }
        {
            let pids = server_dispatcher_slot_pids(&state);
            assert_eq!(pids.get(&self_pid).map(String::as_str), Some("com.albox.app.launcher"));
            assert_eq!(pids.get(&child_pid).map(String::as_str), Some("com.albox.app.second"));
        }

        let broker2 = start_broker(&socket, &ids);
        let (reg2_stop, reg2_handle) = start_registry(&socket);
        wait_until(
            "bus reconnect",
            Box::new(|| bus.is_connected() && bus.current_gen().is_some_and(|g| g != old_gen)),
        );
        assert_eq!(
            IpcRegistry::new(bus.clone()).launcher_id(),
            Ok("com.albox.app.launcher".into())
        );

        let mut launcher2 = connect(&socket, "com.albox.app.launcher", BUS_WAIT).unwrap();
        let snap2 = launcher2
            .request(DISPATCHER_ID, "snapshot", json!({}), Duration::from_secs(2))
            .unwrap();
        assert_eq!(snap2.payload["cursor"]["epoch"].as_u64().unwrap(), epoch_before);
        let apps: Vec<&str> = snap2.payload["apps"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|a| a["id"].as_str())
            .collect();
        assert!(apps.contains(&"com.albox.app.launcher"));
        assert!(apps.contains(&"com.albox.app.second"));

        let stop_res = launcher2
            .request(
                DISPATCHER_ID,
                "stop",
                json!({"id": "com.albox.app.second"}),
                Duration::from_secs(2),
            )
            .unwrap();
        assert_eq!(stop_res.kind, Kind::Reply);
        assert!(matches!(
            launcher2.recv(Duration::from_millis(250)),
            Err(IpcError::Timeout)
        ));

        let sub2 = launcher2
            .request(
                DISPATCHER_ID,
                "subscribe",
                json!({"epoch": saved_epoch, "seq": saved_seq}),
                Duration::from_secs(2),
            )
            .unwrap();
        assert_eq!(sub2.kind, Kind::Reply);
        let stopped_ev = {
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                match launcher2.recv(Duration::from_millis(50)) {
                    Ok(ev) if ev.kind == Kind::Event && ev.op == "app_state" => break ev,
                    Ok(_) => {}
                    Err(IpcError::Timeout) if Instant::now() < deadline => {}
                    Err(e) => panic!("expected stopped event: {e}"),
                }
            }
        };
        assert_eq!(stopped_ev.payload["data"]["type"], "stopped");

        let relaunch = launcher2
            .request(
                DISPATCHER_ID,
                "launch",
                json!({"id": "com.albox.app.second"}),
                Duration::from_secs(2),
            )
            .unwrap();
        assert_eq!(relaunch.kind, Kind::Reply);
        let restarted_ev = {
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                match launcher2.recv(Duration::from_millis(50)) {
                    Ok(ev) if ev.kind == Kind::Event && ev.op == "app_state" => break ev,
                    Ok(_) => {}
                    Err(IpcError::Timeout) if Instant::now() < deadline => {}
                    Err(e) => panic!("expected restarted event: {e}"),
                }
            }
        };
        assert_eq!(restarted_ev.payload["data"]["type"], "started");

        let activate_before = state
            .lock()
            .unwrap()
            .control
            .as_ref()
            .unwrap()
            .calls
            .iter()
            .filter(|c| c.as_str() == "activate:com.albox.app.second")
            .count();
        let act_res = launcher2
            .request(
                DISPATCHER_ID,
                "activate",
                json!({"id": "com.albox.app.second"}),
                Duration::from_secs(2),
            )
            .unwrap();
        assert_eq!(act_res.kind, Kind::Reply);
        let activate_after = state
            .lock()
            .unwrap()
            .control
            .as_ref()
            .unwrap()
            .calls
            .iter()
            .filter(|c| c.as_str() == "activate:com.albox.app.second")
            .count();
        assert_eq!(activate_after, activate_before + 1);
        assert_eq!(stop_all_count(), 0);
        assert_eq!(
            control_connect_count.load(std::sync::atomic::Ordering::SeqCst),
            1
        );

        run_stop.store(true, std::sync::atomic::Ordering::SeqCst);
        run_handle.join().unwrap();
        bus_stop.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(bus_handle.join().unwrap(), Ok(()));
        reg2_stop.store(true, std::sync::atomic::Ordering::SeqCst);
        reg2_handle.join().unwrap();
        drop(launcher2);
        broker2.shutdown();
        let _ = std::fs::remove_dir_all(&root);
        println!("DISPATCHER_BROKER_RECONNECT PASS");
    }

    fn server_dispatcher_slot_pids(
        state: &SharedState<FakeControl, FakeSpawn>,
    ) -> HashMap<i32, String> {
        state
            .lock()
            .unwrap()
            .slot_pids
            .iter()
            .map(|(id, pid)| (*pid, id.as_str().to_owned()))
            .collect()
    }

    #[test]
    fn reconnect_guards_cover_fatal_serve_and_registry_errors() {
        // M12: registry error mapping treats non-Remote transport errors as bus_closed.
        assert_eq!(map_registry_error(IpcError::Timeout), "registry_unavailable");
        assert_eq!(map_registry_error(IpcError::Closed), "bus_closed");
        assert_eq!(
            map_registry_error(IpcError::Remote {
                code: "target_unavailable".into(),
                message: "gone".into(),
            }),
            "registry_unavailable"
        );
        assert_eq!(
            map_registry_error(IpcError::Remote {
                code: "denied".into(),
                message: "no".into(),
            }),
            "denied"
        );
        assert_eq!(
            map_registry_error(IpcError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "broken pipe"
            ))),
            "bus_closed"
        );

        let fixture = broker_fixture(0);
        let uid = unsafe { libc::geteuid() };

        // M11: non-"bus closed:" session error terminates serve_bus_reconnecting_with_hooks.
        let bus2 = connect_bus(&fixture.socket, BUS_WAIT, uid).unwrap();
        let (catalog, state) = dispatcher_state(FakeSpawn::default());
        let dispatcher = Dispatcher::new(state.clone(), catalog);
        let state_to_poison = state.clone();
        let _ = std::thread::spawn(move || {
            let _g = state_to_poison.lock().unwrap();
            panic!("poison state for M11 test");
        })
        .join();
        let logs = Arc::new(Mutex::new(Vec::<String>::new()));
        let logs_bg = logs.clone();
        let err = serve_bus_reconnecting_with_hooks(
            bus2,
            dispatcher,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            None,
            move |line| logs_bg.lock().unwrap().push(line.to_owned()),
        )
        .unwrap_err();
        assert_eq!(err, "dispatcher state poisoned");
        assert!(logs
            .lock()
            .unwrap()
            .iter()
            .any(|l| l.contains("DISPATCHER_BUS_SERVE_FATAL")));

        fixture.broker.shutdown();
        let _ = std::fs::remove_dir_all(&fixture.root);
    }

    #[test]
    fn serve_bus_joins_worker_and_skips_queued_stale_request() {
        let fixture = broker_fixture(0);
        let uid = unsafe { libc::geteuid() };
        let catalog = Arc::new(catalog_for_ids(&[
            "com.albox.app.second",
            "com.albox.app.third",
        ]));
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let spawn = FakeSpawn {
            spawn_gate: Some(SpawnGate {
                entered: entered_tx,
                release: release_rx,
            }),
            ..Default::default()
        };
        let state: SharedState<FakeControl, FakeSpawn> =
            Arc::new(Mutex::new(DispatcherState::new((*catalog).clone(), spawn)));
        state.lock().unwrap().control = Some(FakeControl {
            fail_create: false,
            fail_error: None,
            calls: vec![],
            ready: VecDeque::new(),
            poll_count: None,
        });
        let bus = connect_bus(&fixture.socket, BUS_WAIT, uid).unwrap();
        let bus_poll = bus.clone();
        let dispatcher = Dispatcher::new(state.clone(), catalog);
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done_bg = done.clone();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_bg = stop.clone();
        let (ingress_tx, ingress_rx) = mpsc::channel();
        let server = std::thread::spawn(move || {
            let res = serve_bus_with_hooks(
                bus,
                dispatcher,
                stop_bg,
                None,
                |_| {},
                |_| {},
                move |from, op, outcome| {
                    let _ = ingress_tx.send((from.to_owned(), op.to_owned(), outcome));
                },
            );
            done_bg.store(true, std::sync::atomic::Ordering::SeqCst);
            res
        });

        let root = connect_raw_root(&fixture.socket);
        // Send request 1 (launch second) and wait until the worker enters FakeSpawn::spawn.
        send_routed_request(&root, 101, "launch", json!({"id": "com.albox.app.second"}));
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("worker entered request 1 spawn");

        // Send request 2 (launch third) and wait until it is enqueued on the worker channel.
        send_routed_request(&root, 102, "launch", json!({"id": "com.albox.app.third"}));
        loop {
            let (from, op, outcome) = ingress_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("request 2 enqueued");
            if from == "root" && op == "launch" && outcome == "enqueued" {
                break;
            }
        }

        // Shut down the broker while request 1 is parked inside FakeSpawn::spawn.
        fixture.broker.shutdown();
        let eof_deadline = Instant::now() + Duration::from_secs(5);
        while bus_poll.is_connected() {
            assert!(
                Instant::now() < eof_deadline,
                "timed out waiting for bus disconnect"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(100));
        // M9: serve_bus must not return until its worker thread has finished and joined.
        assert!(
            !done.load(std::sync::atomic::Ordering::SeqCst),
            "serve_bus returned before worker exited"
        );

        release_tx.send(()).expect("release worker");
        let res = server.join().unwrap();
        assert!(res.is_err(), "expected bus closed error, got {res:?}");
        // M7: request 2 was queued from the dead session and must be skipped.
        assert_eq!(
            state.lock().unwrap().spawn.calls,
            vec!["spawn:com.albox.app.second"]
        );
        let _ = std::fs::remove_dir_all(&fixture.root);
    }

    fn policy_broker(
        tag: &str,
        extra_ifaces: &[(&str, &str)],
        extra_acls: &[(&str, &str)],
        ids_list: &[&str],
    ) -> (PathBuf, PathBuf, albox_ipc::broker::Broker) {
        use albox_ipc::broker::{Broker, BrokerConfig};
        use std::os::unix::fs::PermissionsExt;
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "dispatcher-policy-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let ids = root.join("ids");
        let ifaces = root.join("interfaces");
        let acls = root.join("acls");
        for d in [&root, &ids, &ifaces, &acls] {
            std::fs::create_dir_all(d).unwrap();
            std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let exe = std::env::current_exe().unwrap();
        let uid = unsafe { libc::geteuid() };
        for id in ids_list {
            let f = ids.join(format!("{id}.toml"));
            std::fs::write(&f, format!("id='{id}'\nexe='{}'\nuid={uid}\n", exe.display())).unwrap();
            std::fs::set_permissions(f, std::fs::Permissions::from_mode(0o644)).unwrap();
        }
        for (name, content) in extra_ifaces {
            let f = ifaces.join(name);
            std::fs::write(&f, content).unwrap();
            std::fs::set_permissions(f, std::fs::Permissions::from_mode(0o644)).unwrap();
        }
        for (name, content) in extra_acls {
            let f = acls.join(name);
            std::fs::write(&f, content).unwrap();
            std::fs::set_permissions(f, std::fs::Permissions::from_mode(0o644)).unwrap();
        }
        let socket = root.join("bus.sock");
        let mut cfg = BrokerConfig::new(&socket, &ids);
        cfg.root_uid = uid;
        cfg.trusted_owner = uid;
        cfg.interface_dir = Some(ifaces);
        cfg.acl_dir = Some(acls);
        let broker = Broker::start(cfg).unwrap();
        (root, socket, broker)
    }

    #[test]
    fn bus_control_lists_activates_and_retries_create_client_fd_limit_once() {
        let comp_iface = r#"
schema = 1
service = "com.albox.system.compositor"
version = 2

[requests.list_clients]
payload = {}
reply = {}

[requests.create_client]
payload = { label = { type = "string" }, kind = { type = "string" } }
reply = {}
reply_fd = true

[requests.activate_app]
payload = { label = { type = "string" } }
reply = {}
"#;
        let comp_acl = r#"
schema = 1
service = "com.albox.system.compositor"

[requests]
list_clients = ["com.albox.system.dispatcher"]
create_client = ["com.albox.system.dispatcher"]
activate_app = ["com.albox.system.dispatcher"]
"#;
        let (root, socket, mut broker) = policy_broker(
            "busctl",
            &[("com.albox.system.compositor.interface.toml", comp_iface)],
            &[("com.albox.system.compositor.acl.toml", comp_acl)],
            &[DISPATCHER_ID, COMPOSITOR_ID],
        );
        let uid = unsafe { libc::geteuid() };
        let create_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let create_calls_bg = create_calls.clone();
        let comp_socket = socket.clone();
        let comp = std::thread::spawn(move || {
            let mut client = connect(&comp_socket, COMPOSITOR_ID, BUS_WAIT).unwrap();
            let mut list_n = 0;
            loop {
                let req = match client.recv(Duration::from_secs(2)) {
                    Ok(r) => r,
                    Err(IpcError::Timeout) => continue,
                    Err(_) => break,
                };
                match req.op.as_str() {
                    "create_client" => {
                        let n =
                            create_calls_bg.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                        if n == 1 || n == 3 || n == 4 {
                            client.reply_error(&req, "fd_limit", "fd limit").unwrap();
                        } else {
                            let (fd, _peer) = UnixStream::pair().unwrap();
                            client.reply_with_fd(&req, json!({}), Some(fd.as_fd())).unwrap();
                        }
                    }
                    "list_clients" => {
                        list_n += 1;
                        if list_n == 1 {
                            client
                                .reply(
                                    &req,
                                    json!({"epoch": 7, "clients": [{"label": "com.albox.app.launcher", "kind": "launcher"}]}),
                                )
                                .unwrap();
                        } else {
                            client
                                .reply(
                                    &req,
                                    json!({"epoch": 1, "clients": [{"label": "a", "kind": "app"}, {"label": 123}]}),
                                )
                                .unwrap();
                        }
                    }
                    "activate_app" => {
                        client.reply(&req, json!({})).unwrap();
                        break;
                    }
                    _ => break,
                }
            }
        });

        let bus = connect_bus(&socket, BUS_WAIT, uid).unwrap();
        let mut ctl = BusControl::new(bus, Duration::from_secs(2));
        // 1st create_client hits fd_limit, retry succeeds -> 2 calls total.
        let _fd = ctl.create_client("com.albox.app.launcher", "launcher").unwrap();
        assert_eq!(create_calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        // 3rd + 4th create_client both hit fd_limit -> returns Err("fd_limit") after 1 retry.
        assert_eq!(
            ctl.create_client("com.albox.app.a", "app").unwrap_err(),
            "fd_limit"
        );
        assert_eq!(create_calls.load(std::sync::atomic::Ordering::SeqCst), 4);
        // Valid list_clients.
        let clients = ctl.list_clients().unwrap();
        assert_eq!(clients.epoch, 7);
        assert_eq!(clients.clients.len(), 1);
        // Malformed entry alongside valid entry -> error, never skipped.
        assert_eq!(ctl.list_clients().unwrap_err(), "compositor_bad_reply");
        // activate_app succeeds.
        ctl.activate_app("com.albox.app.launcher").unwrap();

        comp.join().unwrap();
        broker.shutdown();
        let _ = std::fs::remove_dir_all(&root);

        // Direct parse_compositor_clients rejection checks.
        assert_eq!(
            parse_compositor_clients(&json!({"clients": []})).unwrap_err(),
            "compositor_bad_reply"
        );
        assert_eq!(
            parse_compositor_clients(&json!({"epoch": 1, "clients": {}})).unwrap_err(),
            "compositor_bad_reply"
        );
        assert_eq!(
            parse_compositor_clients(&json!({"epoch": 1, "clients": [{"label": "a"}]})).unwrap_err(),
            "compositor_bad_reply"
        );
        assert_eq!(
            parse_compositor_clients(&json!({"epoch": 1, "clients": [{"label": 1, "kind": "app"}]}))
                .unwrap_err(),
            "compositor_bad_reply"
        );
    }

    #[test]
    fn serve_bus_forwards_broker_peer_state_and_ignores_spoofed() {
        let (root, socket, mut broker) = {
            use albox_ipc::broker::{Broker, BrokerConfig};
            use std::os::unix::fs::PermissionsExt;
            let root = std::env::temp_dir().join(format!(
                "dispatcher-peerstate-{}",
                std::process::id()
            ));
            let ids = root.join("ids");
            std::fs::create_dir_all(&ids).unwrap();
            std::fs::set_permissions(&ids, std::fs::Permissions::from_mode(0o755)).unwrap();
            let exe = std::env::current_exe().unwrap();
            let uid = unsafe { libc::geteuid() };
            for id in [DISPATCHER_ID, COMPOSITOR_ID] {
                let f = ids.join(format!("{id}.toml"));
                std::fs::write(&f, format!("id='{id}'\nexe='{}'\nuid={uid}\n", exe.display()))
                    .unwrap();
                std::fs::set_permissions(f, std::fs::Permissions::from_mode(0o644)).unwrap();
            }
            let socket = root.join("bus.sock");
            let mut cfg = BrokerConfig::new(&socket, &ids);
            cfg.root_uid = uid;
            cfg.trusted_owner = uid;
            let broker = Broker::start(cfg).unwrap();
            (root, socket, broker)
        };
        let uid = unsafe { libc::geteuid() };
        let bus = connect_bus(&socket, BUS_WAIT, uid).unwrap();
        let (catalog, state) = dispatcher_state(FakeSpawn::default());
        let dispatcher = Dispatcher::new(state, catalog);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (notice_tx, notice_rx) = mpsc::channel();
        let server_stop = stop.clone();
        let server_bus = bus.clone();
        let server = std::thread::spawn(move || {
            serve_bus_reconnecting_with_notices(server_bus, dispatcher, server_stop, Some(notice_tx))
        });

        assert_eq!(bus.watch_peer(COMPOSITOR_ID, BUS_WAIT).unwrap(), (false, 0));

        // Send spoofed peer_state from root, then round-trip to flush it ahead of real connect.
        let mut spoof_client = connect(&socket, "root", BUS_WAIT).unwrap();
        let _ = spoof_client.send_event(
            DISPATCHER_ID,
            "peer_state",
            json!({"id": COMPOSITOR_ID, "present": true, "instance_id": 999}),
        );
        let _ = spoof_client.request(
            albox_ipc::broker::BROKER_ID,
            "watch_peer",
            json!({"id": COMPOSITOR_ID}),
            Duration::from_secs(2),
        );

        let comp = connect(&socket, COMPOSITOR_ID, BUS_WAIT).unwrap();
        let first = notice_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let real_instance = match first {
            BusNotice::PeerState {
                id,
                present: true,
                instance_id,
            } => {
                assert_eq!(id, COMPOSITOR_ID);
                assert_ne!(instance_id, 999, "spoofed peer_state must be ignored");
                assert!(instance_id >= 1);
                instance_id
            }
            other => panic!("expected real PeerState(true), got {other:?}"),
        };

        drop(comp);
        let second = notice_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(
            second,
            BusNotice::PeerState {
                id: COMPOSITOR_ID.to_owned(),
                present: false,
                instance_id: real_instance,
            }
        );

        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = server.join().unwrap();
        broker.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn run_until_readopts_on_connected_peer_state_and_poll_exited_error() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let cat = catalog_for_ids(&["com.albox.app.launcher"]);
        let my_pid = std::process::id() as i32;
        let my_start = read_proc_starttime(my_pid).unwrap();
        let list_calls = Arc::new(AtomicUsize::new(0));
        let stop_all_calls = Arc::new(AtomicUsize::new(0));
        let fail_poll_once = Arc::new(AtomicBool::new(false));
        let fail_list = Arc::new(AtomicBool::new(false));

        struct LiveSpawn {
            pid: i32,
            start: u64,
            list_calls: Arc<AtomicUsize>,
            stop_all_calls: Arc<AtomicUsize>,
            fail_poll_once: Arc<AtomicBool>,
            fail_list: Arc<AtomicBool>,
        }
        impl SpawnPeer for LiveSpawn {
            fn list(&mut self) -> Result<Vec<SpawnProc>, String> {
                self.list_calls.fetch_add(1, Ordering::SeqCst);
                if self.fail_list.load(Ordering::SeqCst) {
                    return Err("spawn_down".into());
                }
                Ok(vec![SpawnProc {
                    id: AppId::parse(b"com.albox.app.launcher").unwrap(),
                    pid: self.pid,
                    start_time: self.start,
                }])
            }
            fn stop(&mut self, _: &AppId) -> Result<(), String> {
                Ok(())
            }
            fn stop_all(&mut self) -> Result<(), String> {
                self.stop_all_calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
            fn spawn(&mut self, _: &AppId, _: &OwnedFd) -> Result<i32, String> {
                panic!("must not spawn when launcher is adopted");
            }
            fn poll_exited(&mut self) -> Result<Vec<Exited>, String> {
                if self.fail_poll_once.swap(false, Ordering::SeqCst) {
                    return Err("spawn_disconnected".into());
                }
                Ok(vec![])
            }
        }

        struct LiveControl;
        impl ControlPeer for LiveControl {
            fn list_clients(&mut self) -> Result<CompositorClients, String> {
                Ok(CompositorClients {
                    epoch: 1,
                    clients: vec![CompositorClient {
                        label: "com.albox.app.launcher".into(),
                        kind: "launcher".into(),
                    }],
                })
            }
            fn create_client(&mut self, _: &str, _: &str) -> Result<OwnedFd, String> {
                panic!("must not create a client when launcher is adopted");
            }
        }
        let state: SharedState<LiveControl, LiveSpawn> = Arc::new(Mutex::new(DispatcherState::new(
            cat,
            LiveSpawn {
                pid: my_pid,
                start: my_start,
                list_calls: list_calls.clone(),
                stop_all_calls: stop_all_calls.clone(),
                fail_poll_once: fail_poll_once.clone(),
                fail_list: fail_list.clone(),
            },
        )));
        let watch_calls = Arc::new(AtomicUsize::new(0));
        let watch_calls_bg = watch_calls.clone();
        let (notice_tx, notice_rx) = mpsc::channel();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = stop.clone();
        let logs = Arc::new(Mutex::new(Vec::<String>::new()));
        let logs_bg = logs.clone();
        let run_state = state.clone();
        let handle = std::thread::spawn(move || {
            let mut reg = registry(Ok("com.albox.app.launcher".into()));
            run_until(
                &run_state,
                || Ok(LiveControl),
                || {
                    watch_calls_bg.fetch_add(1, Ordering::SeqCst);
                    Ok((false, 0))
                },
                notice_rx,
                &mut reg,
                Duration::from_secs(1),
                Duration::from_secs(1),
                || stop_bg.load(Ordering::SeqCst),
                |l| logs_bg.lock().unwrap().push(l.to_owned()),
            );
        });

        let wait_for = |target: usize, counter: &AtomicUsize, label: &str| {
            let dl = Instant::now() + Duration::from_secs(3);
            while counter.load(Ordering::SeqCst) < target {
                assert!(Instant::now() < dl, "timed out waiting for {label}");
                std::thread::sleep(Duration::from_millis(10));
            }
        };

        wait_for(1, &watch_calls, "startup watch");
        wait_for(1, &list_calls, "startup adopt");

        notice_tx.send(BusNotice::Connected { generation: 2 }).unwrap();
        wait_for(2, &watch_calls, "reconnect watch");
        wait_for(2, &list_calls, "reconnect adopt");

        notice_tx
            .send(BusNotice::PeerState {
                id: COMPOSITOR_ID.to_owned(),
                present: true,
                instance_id: 2,
            })
            .unwrap();
        wait_for(3, &list_calls, "peer_state adopt");

        // Inject poll_exited error while spawn.list() is down -> must keep state, no crash.
        fail_list.store(true, Ordering::SeqCst);
        fail_poll_once.store(true, Ordering::SeqCst);
        wait_for(4, &list_calls, "poll_exited error adopt");
        {
            let g = state.lock().unwrap();
            assert!(g.restart_at.is_none());
        }
        let logged = logs.lock().unwrap().clone();
        assert!(!logged.iter().any(|l| {
            l.contains("DISPATCHER_LAUNCHER_EXIT")
                || l.contains("DISPATCHER_LAUNCHER_RESTART")
                || l.contains("DISPATCHER_LAUNCHER_CRASH_LOOP")
        }));

        stop.store(true, Ordering::SeqCst);
        handle.join().unwrap();
        assert_eq!(stop_all_calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn compositor_denied_launch_and_stop_by_broker_acl_and_ingress() {
        // 1. Policy-on broker ACL path (no dispatcher serving).
        let iface = include_str!(
            "../../albox-dispatcher-api/files/albox-ipc/com.albox.system.dispatcher.interface.toml"
        );
        let acl = include_str!("../../files/albox-ipc/com.albox.system.dispatcher.acl.toml");
        let (root, socket, mut broker) = policy_broker(
            "comp-acl",
            &[("com.albox.system.dispatcher.interface.toml", iface)],
            &[("com.albox.system.dispatcher.acl.toml", acl)],
            &[DISPATCHER_ID, COMPOSITOR_ID],
        );
        let mut comp = connect(&socket, COMPOSITOR_ID, BUS_WAIT).unwrap();
        for op in ["launch", "stop"] {
            let res = comp.request(
                DISPATCHER_ID,
                op,
                json!({"id": "com.albox.app.launcher"}),
                Duration::from_secs(1),
            );
            assert!(
                matches!(res, Err(IpcError::Remote { ref code, .. }) if code == "permission_denied"),
                "ACL {op} got {res:?}"
            );
        }
        drop(comp);
        broker.shutdown();
        let _ = std::fs::remove_dir_all(&root);

        // 2. Policy-off ingress gate path (serve_bus_with_hooks).
        let (root2, socket2, mut broker2) = {
            use albox_ipc::broker::{Broker, BrokerConfig};
            use std::os::unix::fs::PermissionsExt;
            let root = std::env::temp_dir().join(format!(
                "dispatcher-comp-ingress-{}",
                std::process::id()
            ));
            let ids = root.join("ids");
            std::fs::create_dir_all(&ids).unwrap();
            std::fs::set_permissions(&ids, std::fs::Permissions::from_mode(0o755)).unwrap();
            let exe = std::env::current_exe().unwrap();
            let uid = unsafe { libc::geteuid() };
            for id in [DISPATCHER_ID, COMPOSITOR_ID] {
                let f = ids.join(format!("{id}.toml"));
                std::fs::write(&f, format!("id='{id}'\nexe='{}'\nuid={uid}\n", exe.display()))
                    .unwrap();
                std::fs::set_permissions(f, std::fs::Permissions::from_mode(0o644)).unwrap();
            }
            let socket = root.join("bus.sock");
            let mut cfg = BrokerConfig::new(&socket, &ids);
            cfg.root_uid = uid;
            cfg.trusted_owner = uid;
            let broker = Broker::start(cfg).unwrap();
            (root, socket, broker)
        };
        let (catalog, state) = dispatcher_state(FakeSpawn::default());
        let (_bus, server) = run_dispatcher_bus(&socket2, catalog, state);
        let mut comp2 = connect(&socket2, COMPOSITOR_ID, BUS_WAIT).unwrap();
        for op in ["launch", "stop"] {
            let res = comp2.request(
                DISPATCHER_ID,
                op,
                json!({"id": "com.albox.app.launcher"}),
                Duration::from_secs(1),
            );
            assert!(
                matches!(res, Err(IpcError::Remote { ref code, .. }) if code == "permission_denied"),
                "ingress {op} got {res:?}"
            );
        }
        drop(comp2);
        broker2.shutdown();
        let _ = server.join();
        let _ = std::fs::remove_dir_all(&root2);
    }

    #[test]
    fn compositor_outage_does_not_burn_crash_budget() {
        // Sub-case A: target_unavailable on create_client
        struct FlakyControl(Option<String>);
        impl ControlPeer for FlakyControl {
            fn list_clients(&mut self) -> Result<CompositorClients, String> {
                Ok(CompositorClients {
                    epoch: 1,
                    clients: vec![],
                })
            }
            fn create_client(&mut self, _: &str, _: &str) -> Result<OwnedFd, String> {
                if let Some(err) = &self.0 {
                    return Err(err.clone());
                }
                let (fd, _p) = UnixStream::pair().unwrap();
                Ok(fd.into())
            }
        }
        let mut state: DispatcherState<FlakyControl, FakeSpawn> =
            DispatcherState::new(catalog(), FakeSpawn::default());
        state.control = Some(FlakyControl(Some("target_unavailable".into())));
        let mut reg = registry(Ok("com.albox.app.launcher".into()));
        let mut last_log = None;
        for _ in 0..=LAUNCHER_CRASH_LIMIT {
            state.restart_at = Some(Instant::now());
            state.restart_is_crash_retry = true;
            assert_eq!(
                try_scheduled_restart(
                    &mut state,
                    &mut reg,
                    Duration::from_millis(1),
                    Duration::from_secs(1),
                    Duration::from_secs(1),
                    |_| {},
                    &mut last_log,
                ),
                RestartOutcome::NeedsAdopt(ADOPT_RETRY_DELAY)
            );
            assert!(state.supervisor.enabled());
        }
        state.control.as_mut().unwrap().0 = None;
        state.restart_at = Some(Instant::now());
        assert_eq!(
            try_scheduled_restart(
                &mut state,
                &mut reg,
                Duration::from_millis(1),
                Duration::from_secs(1),
                Duration::from_secs(1),
                |_| {},
                &mut last_log,
            ),
            RestartOutcome::Started
        );
        assert!(state.launcher.is_some());
        assert!(state.supervisor.enabled());

        // Sub-case B: already_running on spawn
        struct AlreadyRunningSpawn;
        impl SpawnPeer for AlreadyRunningSpawn {
            fn list(&mut self) -> Result<Vec<SpawnProc>, String> {
                Ok(vec![])
            }
            fn stop(&mut self, _: &AppId) -> Result<(), String> {
                Ok(())
            }
            fn stop_all(&mut self) -> Result<(), String> {
                Ok(())
            }
            fn spawn(&mut self, _: &AppId, _: &OwnedFd) -> Result<i32, String> {
                Err("already_running".into())
            }
        }
        let mut state2: DispatcherState<FlakyControl, AlreadyRunningSpawn> =
            DispatcherState::new(catalog(), AlreadyRunningSpawn);
        state2.control = Some(FlakyControl(None));
        let mut last_log2 = None;
        for _ in 0..=LAUNCHER_CRASH_LIMIT {
            state2.restart_at = Some(Instant::now());
            state2.restart_is_crash_retry = true;
            assert_eq!(
                try_scheduled_restart(
                    &mut state2,
                    &mut reg,
                    Duration::from_millis(1),
                    Duration::from_secs(1),
                    Duration::from_secs(1),
                    |_| {},
                    &mut last_log2,
                ),
                RestartOutcome::NeedsAdopt(ADOPT_RETRY_DELAY)
            );
            assert!(state2.supervisor.enabled());
        }
    }
}
