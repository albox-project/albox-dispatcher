//! Launcher startup orchestration and injectable control seams.
use crate::ipc::AppControl;
use crate::Catalog;
use albox_ipc::{Client, Connection, Error as IpcError, Kind, Message, Server};
use serde_json::{json, Value};
use spawn_core::AppId;
use std::os::fd::{AsFd, OwnedFd};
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
pub trait SpawnPeer {
    fn stop_all(&mut self) -> Result<(), String>;
    fn spawn(&mut self, id: &AppId, fd: &OwnedFd) -> Result<(), String>;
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
            .request("get", json!({"key":"launcher_id"}))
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
}
impl IpcSpawn {
    pub fn new(path: PathBuf, timeout: Duration) -> Self {
        Self { path, timeout }
    }
    fn connect(&self) -> Result<Client, String> {
        Client::connect(&self.path, self.timeout).map_err(|e| e.to_string())
    }
}
impl SpawnPeer for IpcSpawn {
    fn stop_all(&mut self) -> Result<(), String> {
        let reply = self
            .connect()?
            .request("stop_all", json!({}))
            .map_err(|e| e.to_string())?;
        if reply.message.kind == Kind::Reply {
            Ok(())
        } else {
            Err(error_code(&reply.message))
        }
    }
    fn spawn(&mut self, id: &AppId, fd: &OwnedFd) -> Result<(), String> {
        let mut client = self.connect()?;
        let reply = client
            .request_with_fd("spawn", json!({"id":id.as_str()}), Some(fd.as_fd()))
            .map_err(|e| e.to_string())?;
        if reply.message.kind == Kind::Reply {
            Ok(())
        } else {
            Err(error_code(&reply.message))
        }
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

/// Shared dispatcher state: the single compositor connection is never duplicated.
pub struct DispatcherState<C, S> {
    pub catalog: Catalog,
    pub control: Option<C>,
    pub spawn: S,
    pub slots: Vec<AppId>,
}
pub type SharedState<C, S> = Arc<Mutex<DispatcherState<C, S>>>;
impl<C, S> DispatcherState<C, S> {
    pub fn new(catalog: Catalog, spawn: S) -> Self {
        Self {
            catalog,
            control: None,
            spawn,
            slots: Vec::new(),
        }
    }
}
impl<C: ControlPeer, S: SpawnPeer> AppControl for SharedState<C, S> {
    fn launch(&mut self, id: &AppId) -> Result<Value, String> {
        let mut state = self.lock().map_err(|_| "dispatcher state poisoned")?;
        let control = state.control.as_mut().ok_or("control_disconnected")?;
        let fd = control.mint_client(id.as_str(), "app")?;
        state.spawn.spawn(id, &fd)?;
        if !state.slots.contains(id) {
            state.slots.push(id.clone());
        }
        Ok(json!({"id":id.as_str()}))
    }
    fn stop(&mut self, id: &AppId) -> Result<Value, String> {
        let mut state = self.lock().map_err(|_| "dispatcher state poisoned")?;
        state.slots.retain(|slot| slot != id);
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
}

fn start_launcher_state<C: ControlPeer, S: SpawnPeer, R: RegistryPeer>(
    state: &mut DispatcherState<C, S>,
    registry: &mut R,
    registry_budget: Duration,
    spawn_timeout: Duration,
) -> Result<AppId, String> {
    state
        .spawn
        .stop_all()
        .map_err(|_| "stop_all_failed".to_owned())?;
    state.slots.clear();
    let id_text = registry_id(registry, registry_budget)?;
    let id = AppId::parse(id_text.as_bytes()).map_err(|_| "registry_corrupt".to_owned())?;
    if state.catalog.find(id.as_str()).is_none() {
        return Err("unknown_launcher_id".into());
    }
    let control = state.control.as_mut().ok_or("control_disconnected")?;
    let fd = control
        .mint_client(id.as_str(), "launcher")
        .map_err(|_| "mint_client_failed".to_owned())?;
    let started = Instant::now();
    state.spawn.spawn(&id, &fd).map_err(|e| {
        if started.elapsed() >= spawn_timeout {
            "spawn_timeout".into()
        } else {
            e
        }
    })?;
    if started.elapsed() > spawn_timeout {
        return Err("spawn_timeout".into());
    }
    state
        .control
        .as_mut()
        .ok_or("control_disconnected")?
        .clear_error()
        .map_err(|_| "clear_error_failed".to_owned())?;
    Ok(id)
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
                if let Err(reason) =
                    start_launcher_state(&mut guard, registry, registry_budget, spawn_timeout)
                {
                    let line = format!("DISPATCHER_LAUNCHER_FAILED reason={reason}");
                    on_log(&line);
                    if let Some(control) = guard.control.as_mut() {
                        let _ = control.show_error(&reason);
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
}

/// Production reconnect loop.
pub fn run<C, S, R, F>(
    state: &SharedState<C, S>,
    connect: F,
    registry: &mut R,
    registry_budget: Duration,
    spawn_timeout: Duration,
) -> !
where
    C: ControlPeer,
    S: SpawnPeer,
    R: RegistryPeer,
    F: FnMut() -> Result<C, String>,
{
    run_until(
        state,
        connect,
        registry,
        registry_budget,
        spawn_timeout,
        || false,
        |line| eprintln!("{line}"),
    );
    loop {
        std::thread::sleep(Duration::from_secs(3600));
    }
}

/// Bind and serve dispatcher requests until the caller terminates this thread.
pub fn serve_dispatcher<C, S>(path: &Path, state: SharedState<C, S>) -> Result<(), String>
where
    C: ControlPeer,
    S: SpawnPeer,
{
    if let Err(e) = std::fs::remove_file(path) {
        if e.kind() != std::io::ErrorKind::NotFound {
            return Err(e.to_string());
        }
    }
    let server = Server::bind(path, SERVER_TIMEOUT).map_err(|e| e.to_string())?;
    loop {
        let connection = match server.accept(Duration::from_millis(100)) {
            Ok(c) => c,
            Err(IpcError::Timeout) => continue,
            Err(e) => return Err(e.to_string()),
        };
        loop {
            let result = serve_one(&connection, &state);
            if !result {
                break;
            }
        }
    }
}
fn serve_one<C, S>(connection: &Connection, state: &SharedState<C, S>) -> bool
where
    C: ControlPeer,
    S: SpawnPeer,
{
    let received = match connection.receive() {
        Ok(r) => r,
        Err(_) => return false,
    };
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
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "dispatcher-runtime-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let app = root.join("launcher");
        std::fs::create_dir_all(&app).unwrap();
        let command = app.join("run");
        std::fs::write(&command, "#!/bin/sh\n").unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&command, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(
            app.join("app.toml"),
            format!(
                "id='launcher'\nname='Launcher'\nicon='i'\ncommand='{}'\n",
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
    }
    impl SpawnPeer for FakeSpawn {
        fn stop_all(&mut self) -> Result<(), String> {
            self.calls.push("stop_all".into());
            self.live = 0;
            Ok(())
        }
        fn spawn(&mut self, id: &AppId, _fd: &OwnedFd) -> Result<(), String> {
            self.calls.push(format!("spawn:{}", id.as_str()));
            if !self.delay.is_zero() {
                std::thread::sleep(self.delay);
            }
            if self.fail {
                return Err("spawn_failed".into());
            }
            self.live += 1;
            Ok(())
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
            ["stop_all", "spawn:launcher", "stop_all", "spawn:launcher"]
        );
        assert_eq!(g.spawn.live, 1);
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
            ["stop_all", "spawn:launcher", "stop_all", "spawn:launcher"]
        );
        assert_eq!(g.spawn.live, 1);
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
