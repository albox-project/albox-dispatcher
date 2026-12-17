use albox_ipc::{Connection, Kind, Message, Server};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Normal,
    Corrupt,
    Locked,
    Unknown,
}

impl Mode {
    fn parse(value: &str) -> Result<Self, String> {
        match value {
            "normal" => Ok(Self::Normal),
            "corrupt" => Ok(Self::Corrupt),
            "locked" => Ok(Self::Locked),
            "unknown" => Ok(Self::Unknown),
            _ => Err(format!(
                "invalid mode {value:?}; expected normal|corrupt|locked|unknown"
            )),
        }
    }
}

struct Config {
    socket: PathBuf,
    mode: Mode,
    launcher_id: String,
}

fn parse_args() -> Result<Config, String> {
    let mut config = Config {
        socket: "/tmp/fake-registry.sock".into(),
        mode: Mode::Normal,
        launcher_id: "albox".into(),
    };
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--socket" => {
                config.socket = args.next().ok_or("--socket needs a path")?.into();
            }
            "--mode" => {
                config.mode = Mode::parse(&args.next().ok_or("--mode needs a value")?)?;
            }
            "--launcher-id" => {
                config.launcher_id = args.next().ok_or("--launcher-id needs a value")?;
                if config.launcher_id.is_empty() {
                    return Err("--launcher-id cannot be empty".into());
                }
            }
            "--help" | "-h" => {
                println!("fake-registry [--socket PATH] [--mode normal|corrupt|locked|unknown] [--launcher-id ID]");
                std::process::exit(0);
            }
            _ => return Err(format!("unknown argument {arg:?}")),
        }
    }
    Ok(config)
}

fn response(request: &Message, mode: Mode, launcher_id: &str) -> Message {
    let payload = request.payload.as_object();
    if request.op != "get"
        || payload.is_none_or(|object| {
            object.len() != 1
                || object.get("key").and_then(Value::as_str) != Some("session.launcher_id")
        })
    {
        return Message::new(
            Kind::Error,
            request.id,
            &request.op,
            json!({"code": "bad_request", "message": "expected get for session.launcher_id"}),
        );
    }

    match mode {
        Mode::Normal => Message::new(
            Kind::Reply,
            request.id,
            &request.op,
            json!({"value": launcher_id}),
        ),
        // Deliberately violate the expected string-valued registry response.
        Mode::Corrupt => Message::new(
            Kind::Reply,
            request.id,
            &request.op,
            json!({"value": {"not": "a launcher id"}}),
        ),
        Mode::Locked => Message::new(
            Kind::Error,
            request.id,
            &request.op,
            json!({"code": "registry_locked", "message": "registry is locked"}),
        ),
        Mode::Unknown => Message::new(
            Kind::Error,
            request.id,
            &request.op,
            json!({"code": "unknown_key", "message": "session.launcher_id is not present"}),
        ),
    }
}

fn serve(connection: &Connection, mode: Mode, launcher_id: &str) -> Result<(), albox_ipc::Error> {
    let request = connection.receive()?;
    let reply = response(&request.message, mode, launcher_id);
    match reply.kind {
        Kind::Reply => connection.reply(reply.id, &reply.op, reply.payload, None),
        Kind::Error => connection.reply_error(
            reply.id,
            &reply.op,
            reply.payload["code"].as_str().unwrap_or("error"),
            reply.payload["message"]
                .as_str()
                .unwrap_or("registry error"),
        ),
        _ => unreachable!("response only creates reply or error"),
    }
}

fn run(config: Config) -> Result<(), Box<dyn std::error::Error>> {
    let server = Server::bind(&config.socket, Duration::from_secs(2))?;
    eprintln!(
        "fake-registry listening at {} ({:?})",
        config.socket.display(),
        config.mode
    );
    loop {
        match server.accept(Duration::from_secs(86_400)) {
            Ok(connection) => {
                if let Err(error) = serve(&connection, config.mode, &config.launcher_id) {
                    eprintln!("fake-registry request failed: {error}");
                }
            }
            Err(albox_ipc::Error::Timeout) => continue,
            Err(error) => return Err(error.into()),
        }
    }
}

fn main() {
    let config = parse_args().unwrap_or_else(|error| {
        eprintln!("{error}");
        std::process::exit(2);
    });
    if let Err(error) = run(config) {
        eprintln!("fake-registry: {error}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use albox_ipc::Client;
    use std::fs;
    use std::os::unix::net::UnixListener;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_SOCKET: AtomicU64 = AtomicU64::new(0);

    fn send_request(mode: Mode, op: &str, payload: Value) -> Message {
        let path = std::env::temp_dir().join(format!(
            "fake-registry-{}-{}.sock",
            std::process::id(),
            NEXT_SOCKET.fetch_add(1, Ordering::Relaxed)
        ));
        let listener = UnixListener::bind(&path).unwrap();
        let server = Server::from_listener(listener, Duration::from_secs(2));
        let server_thread = std::thread::spawn(move || {
            let connection = server.accept(Duration::from_secs(2)).unwrap();
            serve(&connection, mode, "test-launcher").unwrap();
        });
        let mut client = Client::connect(&path, Duration::from_secs(2)).unwrap();
        let received = client.request(op, payload).unwrap();
        server_thread.join().unwrap();
        fs::remove_file(path).unwrap();
        received.message
    }

    fn request_mode(mode: Mode) -> Message {
        send_request(mode, "get", json!({"key": "session.launcher_id"}))
    }

    #[test]
    fn all_registry_modes_work_over_albox_ipc() {
        let normal = request_mode(Mode::Normal);
        assert_eq!(normal.kind, Kind::Reply);
        assert_eq!(normal.payload["value"], "test-launcher");

        let corrupt = request_mode(Mode::Corrupt);
        assert_eq!(corrupt.kind, Kind::Reply);
        assert_eq!(corrupt.payload["value"], json!({"not": "a launcher id"}));

        let locked = request_mode(Mode::Locked);
        assert_eq!(locked.kind, Kind::Error);
        assert_eq!(locked.payload["code"], "registry_locked");
        assert_eq!(locked.payload["message"], "registry is locked");

        let unknown = request_mode(Mode::Unknown);
        assert_eq!(unknown.kind, Kind::Error);
        assert_eq!(unknown.payload["code"], "unknown_key");
        assert_eq!(
            unknown.payload["message"],
            "session.launcher_id is not present"
        );

        println!("FAKE_REGISTRY_MODES PASS");
        println!("DISPATCHER_REGISTRY_KEY PASS");
    }

    #[test]
    fn invalid_requests_are_refused_over_albox_ipc() {
        let invalid_requests = [
            ("set", json!({"key": "session.launcher_id"})),
            ("get", json!(null)),
            ("get", json!({"key": "other"})),
            ("get", json!({"key": "session.launcher_id", "extra": 1})),
        ];

        for (op, payload) in invalid_requests {
            let reply = send_request(Mode::Normal, op, payload);
            assert_eq!(reply.kind, Kind::Error, "operation {op}");
            assert_eq!(reply.payload["code"], "bad_request", "operation {op}");
            assert_eq!(
                reply.payload["message"], "expected get for session.launcher_id",
                "operation {op}"
            );
        }
    }

    #[test]
    fn dev_crate_is_unpublished_and_absent_from_deployment_metadata() {
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let manifest = fs::read_to_string(manifest_dir.join("Cargo.toml")).unwrap();
        assert!(manifest
            .lines()
            .any(|line| line.trim() == "publish = false"));

        let repository = manifest_dir.parent().unwrap().parent().unwrap();
        let mut deployment_files = Vec::new();
        collect_deployment_files(repository, &mut deployment_files).unwrap();
        for file in deployment_files {
            let content = fs::read_to_string(&file).unwrap_or_default();
            assert!(
                !content.contains("fake-registry"),
                "fake-registry unexpectedly appears in deployment metadata: {}",
                file.display()
            );
        }
    }

    fn collect_deployment_files(
        directory: &std::path::Path,
        files: &mut Vec<PathBuf>,
    ) -> std::io::Result<()> {
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let path = entry.path();
            let name = entry.file_name();
            if name == ".git" || name == "target" {
                continue;
            }
            if path.is_dir() {
                collect_deployment_files(&path, files)?;
            } else if matches!(
                path.extension().and_then(|extension| extension.to_str()),
                Some("bb" | "bbappend" | "bbclass" | "inc" | "install" | "service")
            ) {
                files.push(path);
            }
        }
        Ok(())
    }
}
