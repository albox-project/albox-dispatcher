//! albox-dispatcher runtime entry point.
use albox_dispatcher::{
    runtime::{
        self, BusControl, DispatcherState, IpcRegistry, IpcSpawn, SharedState, REGISTRY_BUDGET,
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
    let mut args = std::env::args().skip(1);
    let mut bus_path = PathBuf::from(runtime::BUS_SOCKET);
    while let Some(arg) = args.next() {
        if arg == "--bus" {
            if let Some(path) = args.next() {
                bus_path = path.into();
            } else {
                eprintln!("usage: albox-dispatcher [--bus PATH]");
                std::process::exit(2);
            }
        } else {
            eprintln!("usage: albox-dispatcher [--bus PATH]");
            std::process::exit(2);
        }
    }
    let spawn_path = env_path("ALBOX_SPAWN_SOCKET", runtime::SPAWN_SOCKET);
    let registry_budget = duration_env("ALBOX_REGISTRY_BUDGET_MS", REGISTRY_BUDGET);
    let spawn_timeout = duration_env("ALBOX_SPAWN_ACK_TIMEOUT_MS", SPAWN_ACK_TIMEOUT);
    let catalog = match Catalog::system() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("albox-dispatcher: catalog: {e:?}");
            std::process::exit(1)
        }
    };
    let broker_uid = match albox_ipc::broker::read_broker_uid(
        albox_ipc::broker::BROKER_UID_FILE,
        0,
    ) {
        Ok(uid) => uid,
        Err(e) => {
            eprintln!("DISPATCHER_BUS_UNAVAILABLE {e}");
            std::process::exit(1);
        }
    };
    let bus = match runtime::connect_bus(&bus_path, runtime::BUS_WAIT, broker_uid) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("DISPATCHER_BUS_UNAVAILABLE {e}");
            std::process::exit(1)
        }
    };
    let catalog = Arc::new(catalog);
    let state: SharedState<BusControl, IpcSpawn> = Arc::new(Mutex::new(DispatcherState::new(
        (*catalog).clone(),
        IpcSpawn::new(spawn_path, spawn_timeout),
    )));
    let server_state = state.clone();
    let server_catalog = catalog.clone();
    let bus_stop = Arc::new(AtomicBool::new(false));
    let server_stop = bus_stop.clone();
    let server_bus = bus.clone();
    let (notice_tx, notice_rx) = std::sync::mpsc::channel::<runtime::BusNotice>();
    let bus_thread = std::thread::spawn(move || {
        let dispatcher = runtime::Dispatcher::new(server_state, server_catalog);
        let _ = runtime::serve_bus_reconnecting_with_notices(
            server_bus,
            dispatcher,
            server_stop,
            Some(notice_tx),
        );
    });
    let control_bus = bus.clone();
    let watch_bus = bus.clone();
    let mut registry = IpcRegistry::new(bus);
    runtime::run(
        &state,
        || Ok(BusControl::new(control_bus.clone(), runtime::IO_TIMEOUT)),
        || watch_bus.watch_peer(runtime::COMPOSITOR_ID, runtime::IO_TIMEOUT),
        notice_rx,
        &mut registry,
        registry_budget,
        spawn_timeout,
        || STOP.load(Ordering::SeqCst),
    );
    bus_stop.store(true, Ordering::SeqCst);
    let _ = bus_thread.join();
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
