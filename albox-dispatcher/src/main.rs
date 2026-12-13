//! albox-dispatcher runtime entry point.
use albox_dispatcher::{
    runtime::{
        self, DispatcherState, IpcControl, IpcRegistry, IpcSpawn, SharedState, REGISTRY_BUDGET,
        SPAWN_ACK_TIMEOUT,
    },
    Catalog,
};
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

static STOP: AtomicBool = AtomicBool::new(false);
extern "C" fn request_stop(_: libc::c_int) {
    STOP.store(true, Ordering::SeqCst);
}

fn main() {
    // SAFETY: handler only sets an atomic flag and uses no non-signal-safe APIs.
    unsafe {
        libc::signal(
            libc::SIGTERM,
            request_stop as *const () as libc::sighandler_t,
        );
        libc::signal(
            libc::SIGINT,
            request_stop as *const () as libc::sighandler_t,
        );
    }
    let control_path = env_path("ALBOX_COMPOSITOR_CONTROL", runtime::CONTROL_SOCKET);
    let registry_path = env_path("ALBOX_REGISTRY_SOCKET", runtime::REGISTRY_SOCKET);
    let spawn_path = env_path("ALBOX_SPAWN_SOCKET", runtime::SPAWN_SOCKET);
    let dispatcher_path = env_path("ALBOX_DISPATCHER_SOCKET", runtime::DISPATCHER_SOCKET);
    let registry_budget = duration_env("ALBOX_REGISTRY_BUDGET_MS", REGISTRY_BUDGET);
    let spawn_timeout = duration_env("ALBOX_SPAWN_ACK_TIMEOUT_MS", SPAWN_ACK_TIMEOUT);
    let catalog = match Catalog::system() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("albox-dispatcher: catalog: {e:?}");
            std::process::exit(1)
        }
    };
    let state: SharedState<IpcControl, IpcSpawn> = Arc::new(Mutex::new(DispatcherState::new(
        catalog,
        IpcSpawn::new(spawn_path, spawn_timeout),
    )));
    let server_state = state.clone();
    std::thread::spawn(move || {
        if let Err(e) = runtime::serve_dispatcher(&dispatcher_path, server_state) {
            eprintln!("dispatcher IPC server: {e}")
        }
    });
    let mut registry = IpcRegistry::new(registry_path);
    runtime::run(
        &state,
        || IpcControl::connect(&control_path),
        &mut registry,
        registry_budget,
        spawn_timeout,
        || STOP.load(Ordering::SeqCst),
    );
}
fn env_path(name: &str, fallback: &str) -> PathBuf {
    std::env::var_os(name)
        .map(PathBuf::from)
        .unwrap_or_else(|| fallback.into())
}
fn duration_env(name: &str, fallback: Duration) -> Duration {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(fallback)
}
