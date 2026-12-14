use std::{fs::File, io::Write, os::fd::AsFd, os::unix::fs::FileExt};

use wayland_client::{
    backend::WaylandError,
    protocol::{wl_buffer, wl_compositor, wl_registry, wl_shm, wl_shm_pool, wl_surface},
    Connection, Dispatch, DispatchError, QueueHandle,
};
use wayland_protocols::xdg::shell::client::{xdg_surface, xdg_toplevel, xdg_wm_base};

const WIDTH: u32 = 64;
const HEIGHT: u32 = 64;
const STRIDE: u32 = WIDTH * 4;
const BYTE_LEN: u32 = STRIDE * HEIGHT;
const COLOR: u32 = 0xff20_4060;

const ERROR_LOG: &str = "/tmp/launcher-fixture.err";

fn main() {
    if let Err(failure) = run() {
        eprintln!(
            "launcher fixture {} failed: {}",
            failure.phase, failure.error
        );
        write_error_log(ERROR_LOG, failure.code, failure.phase, &failure.error);
        std::process::exit(failure.code);
    }
}

fn run() -> Result<(), FixtureFailure> {
    let connection =
        Connection::connect_to_env().map_err(|error| FixtureFailure::new(2, "connect", error))?;
    run_with_connection(connection, &mut std::io::stdout())
}

#[derive(Debug)]
struct FixtureFailure {
    code: i32,
    phase: &'static str,
    error: String,
}
impl FixtureFailure {
    fn new(code: i32, phase: &'static str, error: impl std::fmt::Display) -> Self {
        Self {
            code,
            phase,
            error: error.to_string(),
        }
    }
}

fn write_error_log(path: &str, code: i32, phase: &str, error: &str) {
    if let Ok(mut file) = File::create(path) {
        let _ = writeln!(file, "FIXTURE_ERR code={code} phase={phase} error={error}");
    }
}

fn run_with_connection(connection: Connection, out: &mut impl Write) -> Result<(), FixtureFailure> {
    run_with_buffer_factory(connection, out, create_shared_buffer)
}

fn run_with_buffer_factory(
    connection: Connection,
    out: &mut impl Write,
    buffer_factory: fn() -> Result<File, std::io::Error>,
) -> Result<(), FixtureFailure> {
    let mut queue = connection.new_event_queue();
    let qh = queue.handle();
    connection.display().get_registry(&qh, ());

    let mut state = State {
        running: true,
        buffer_factory: Some(buffer_factory),
        ..State::default()
    };
    while state.running {
        queue
            .blocking_dispatch(&mut state)
            .map_err(|error| match error {
                DispatchError::Backend(WaylandError::Protocol(error)) => {
                    FixtureFailure::new(4, "dispatch_protocol", error)
                }
                DispatchError::Backend(WaylandError::Io(error)) => {
                    FixtureFailure::new(5, "dispatch_io", error)
                }
                other => FixtureFailure::new(6, "dispatch", other),
            })?;
        if let Some(error) = state.initialize_error.take() {
            return Err(initialization_failure(error));
        }
        connection
            .flush()
            .map_err(|error| FixtureFailure::new(7, "flush", error))?;
        if state.commit_pending {
            writeln!(out, "FIXTURE_FIRST_BUFFER")
                .map_err(|error| FixtureFailure::new(8, "stdout", error))?;
            out.flush()
                .map_err(|error| FixtureFailure::new(8, "stdout", error))?;
            state.announced = true;
            state.commit_pending = false;
        }
    }
    Ok(())
}

fn initialization_failure(error: impl std::fmt::Display) -> FixtureFailure {
    FixtureFailure::new(3, "initialize", error)
}

#[derive(Default)]
struct State {
    running: bool,
    compositor: Option<wl_compositor::WlCompositor>,
    shm: Option<wl_shm::WlShm>,
    surface: Option<wl_surface::WlSurface>,
    buffer: Option<wl_buffer::WlBuffer>,
    wm_base: Option<xdg_wm_base::XdgWmBase>,
    xdg_surface: Option<xdg_surface::XdgSurface>,
    configured: bool,
    announced: bool,
    commit_pending: bool,
    initialize_error: Option<String>,
    buffer_factory: Option<fn() -> Result<File, std::io::Error>>,
}

impl State {
    fn initialize(&mut self, qh: &QueueHandle<Self>) -> Result<(), std::io::Error> {
        if self.surface.is_some() {
            return Ok(());
        }
        let (Some(compositor), Some(shm), Some(wm_base)) =
            (&self.compositor, &self.shm, &self.wm_base)
        else {
            return Ok(());
        };

        let surface = compositor.create_surface(qh, ());
        let xdg_surface = wm_base.get_xdg_surface(&surface, qh, ());
        let toplevel = xdg_surface.get_toplevel(qh, ());
        toplevel.set_title("Albox launcher fixture".into());
        toplevel.set_fullscreen(None);
        surface.commit();

        let file = match self.buffer_factory {
            Some(factory) => factory()?,
            None => create_shared_buffer()?,
        };
        let pool = shm.create_pool(file.as_fd(), BYTE_LEN as i32, qh, ());
        let buffer = pool.create_buffer(
            0,
            WIDTH as i32,
            HEIGHT as i32,
            STRIDE as i32,
            wl_shm::Format::Argb8888,
            qh,
            (),
        );
        pool.destroy();

        self.surface = Some(surface);
        self.xdg_surface = Some(xdg_surface);
        self.buffer = Some(buffer);
        self.running = true;
        Ok(())
    }

    fn commit_buffer(&mut self) {
        if !self.configured {
            return;
        }
        if let (Some(surface), Some(buffer)) = (&self.surface, &self.buffer) {
            surface.attach(Some(buffer), 0, 0);
            surface.damage(0, 0, WIDTH as i32, HEIGHT as i32);
            surface.commit();
            if !self.announced {
                self.commit_pending = true;
            }
        }
    }
}

fn create_shared_buffer() -> Result<File, std::io::Error> {
    let fd = rustix::fs::memfd_create(
        "launcher-fixture",
        rustix::fs::MemfdFlags::CLOEXEC | rustix::fs::MemfdFlags::ALLOW_SEALING,
    )?;
    let file = File::from(fd);
    file.set_len(BYTE_LEN as u64)?;
    let pixel = COLOR.to_ne_bytes();
    let mut row = Vec::with_capacity(STRIDE as usize);
    for _ in 0..WIDTH {
        row.extend_from_slice(&pixel);
    }
    for y in 0..HEIGHT {
        let offset = u64::from(y * STRIDE);
        let written = file.write_at(&row, offset)?;
        if written != row.len() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "short shared-memory buffer write",
            ));
        }
    }
    rustix::fs::fcntl_add_seals(
        &file,
        rustix::fs::SealFlags::GROW | rustix::fs::SealFlags::SHRINK,
    )?;
    Ok(file)
}

impl Dispatch<wl_registry::WlRegistry, ()> for State {
    fn event(
        state: &mut Self,
        registry: &wl_registry::WlRegistry,
        event: wl_registry::Event,
        _: &(),
        _: &Connection,
        qh: &QueueHandle<Self>,
    ) {
        if let wl_registry::Event::Global {
            name, interface, ..
        } = event
        {
            match interface.as_str() {
                "wl_compositor" => state.compositor = Some(registry.bind(name, 1, qh, ())),
                "wl_shm" => state.shm = Some(registry.bind(name, 1, qh, ())),
                "xdg_wm_base" => state.wm_base = Some(registry.bind(name, 1, qh, ())),
                _ => return,
            }
            if let Err(error) = state.initialize(qh) {
                state.initialize_error = Some(error.to_string());
                state.running = false;
            }
        }
    }
}

impl Dispatch<xdg_wm_base::XdgWmBase, ()> for State {
    fn event(
        _: &mut Self,
        base: &xdg_wm_base::XdgWmBase,
        event: xdg_wm_base::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        if let xdg_wm_base::Event::Ping { serial } = event {
            base.pong(serial);
        }
    }
}

impl Dispatch<xdg_surface::XdgSurface, ()> for State {
    fn event(
        state: &mut Self,
        surface: &xdg_surface::XdgSurface,
        event: xdg_surface::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        if let xdg_surface::Event::Configure { serial } = event {
            surface.ack_configure(serial);
            state.configured = true;
            state.commit_buffer();
        }
    }
}

impl Dispatch<xdg_toplevel::XdgToplevel, ()> for State {
    fn event(
        state: &mut Self,
        _: &xdg_toplevel::XdgToplevel,
        event: xdg_toplevel::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        if matches!(event, xdg_toplevel::Event::Close) {
            state.running = false;
        }
    }
}

impl Dispatch<wl_shm::WlShm, ()> for State {
    fn event(
        _: &mut Self,
        _: &wl_shm::WlShm,
        _: wl_shm::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
    }
}
impl Dispatch<wl_compositor::WlCompositor, ()> for State {
    fn event(
        _: &mut Self,
        _: &wl_compositor::WlCompositor,
        _: wl_compositor::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
    }
}
impl Dispatch<wl_surface::WlSurface, ()> for State {
    fn event(
        _: &mut Self,
        _: &wl_surface::WlSurface,
        _: wl_surface::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
    }
}
impl Dispatch<wl_shm_pool::WlShmPool, ()> for State {
    fn event(
        _: &mut Self,
        _: &wl_shm_pool::WlShmPool,
        _: wl_shm_pool::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
    }
}
impl Dispatch<wl_buffer::WlBuffer, ()> for State {
    fn event(
        _: &mut Self,
        _: &wl_buffer::WlBuffer,
        _: wl_buffer::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustix::{
        cmsg_space,
        fs::{fcntl_get_seals, SealFlags},
        io::{IoSlice, IoSliceMut},
        net::{
            recvmsg, sendmsg, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags,
            SendAncillaryBuffer, SendAncillaryMessage,
        },
    };
    use std::{
        io::{Read, Write},
        os::{fd::AsRawFd, unix::net::UnixStream},
        sync::{Arc, Mutex},
        thread,
        time::Duration,
    };

    fn injected_buffer_failure() -> Result<File, std::io::Error> {
        Err(std::io::Error::other("injected memfd failure"))
    }

    fn run_failure_case(
        factory: fn() -> Result<File, std::io::Error>,
        send_events: impl FnOnce(&mut UnixStream),
    ) -> FixtureFailure {
        let (client, mut server) = UnixStream::pair().unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let connection = Connection::from_socket(client).unwrap();
        let client_thread = thread::spawn(move || {
            run_with_buffer_factory(connection, &mut std::io::sink(), factory)
        });
        let (display, opcode, body) = read_message(&mut server);
        assert_eq!((display, opcode), (1, 1)); // wl_display.get_registry
        assert_eq!(read_u32(&body, 0), 2);
        send_events(&mut server);
        client_thread
            .join()
            .unwrap()
            .expect_err("fixture should fail")
    }

    #[test]
    fn initialize_failure_returns_exit_code_and_phase() {
        let failure = run_failure_case(injected_buffer_failure, |server| {
            send_global(server, 1, "wl_compositor");
            send_global(server, 2, "wl_shm");
            send_global(server, 3, "xdg_wm_base");
        });
        assert_eq!((failure.code, failure.phase), (3, "initialize"));
        assert!(failure.error.contains("injected memfd failure"));
    }

    #[test]
    fn protocol_failure_returns_exit_code_phase_and_error_record() {
        let failure = run_failure_case(create_shared_buffer, |server| {
            let mut body = Vec::new();
            push_u32(&mut body, 1); // wl_display object
            push_u32(&mut body, 1); // protocol error code
            push_string(&mut body, "injected protocol failure");
            send_message(server, 1, 0, &body); // wl_display.error
        });
        assert_eq!((failure.code, failure.phase), (4, "dispatch_protocol"));
        let path = std::env::temp_dir().join(format!(
            "launcher-fixture-protocol-{}.err",
            std::process::id()
        ));
        write_error_log(
            path.to_str().unwrap(),
            failure.code,
            failure.phase,
            &failure.error,
        );
        let record = std::fs::read_to_string(&path).unwrap();
        assert!(
            record.starts_with("FIXTURE_ERR code=4 phase=dispatch_protocol error="),
            "{record}"
        );
        assert!(record.contains("injected protocol failure"), "{record}");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn writes_fixture_failure_record() {
        let path =
            std::env::temp_dir().join(format!("launcher-fixture-err-{}", std::process::id()));
        write_error_log(
            path.to_str().unwrap(),
            4,
            "dispatch_protocol",
            "server rejected request",
        );
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "FIXTURE_ERR code=4 phase=dispatch_protocol error=server rejected request\n"
        );
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn shared_buffer_fd_mmaps_read_write_shared_over_unix_socket() {
        let file = create_shared_buffer().unwrap();
        let (sender, receiver) = UnixStream::pair().unwrap();
        let fds = [file.as_fd()];
        let mut send_space = [0; cmsg_space!(ScmRights(1))];
        let mut send_control = SendAncillaryBuffer::new(&mut send_space);
        assert!(send_control.push(SendAncillaryMessage::ScmRights(&fds)));
        let payload = [0u8];
        sendmsg(
            &sender,
            &[IoSlice::new(&payload)],
            &mut send_control,
            rustix::net::SendFlags::empty(),
        )
        .unwrap();

        let mut received_byte = [0u8];
        let mut iov = [IoSliceMut::new(&mut received_byte)];
        let mut recv_space = [0; cmsg_space!(ScmRights(1))];
        let mut recv_control = RecvAncillaryBuffer::new(&mut recv_space);
        recvmsg(
            &receiver,
            &mut iov,
            &mut recv_control,
            RecvFlags::CMSG_CLOEXEC,
        )
        .unwrap();
        let received = recv_control
            .drain()
            .find_map(|message| match message {
                RecvAncillaryMessage::ScmRights(mut fds) => fds.next(),
                _ => None,
            })
            .expect("receive shared buffer fd over Unix socket");
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                BYTE_LEN as usize,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                received.as_raw_fd(),
                0,
            )
        };
        assert_ne!(ptr, libc::MAP_FAILED, "Smithay-style shared mmap failed");
        let pixels =
            unsafe { std::slice::from_raw_parts(ptr.cast::<u32>(), (BYTE_LEN / 4) as usize) };
        assert!(pixels.iter().all(|pixel| *pixel == COLOR));
        assert_eq!(unsafe { libc::munmap(ptr, BYTE_LEN as usize) }, 0);
    }

    #[test]
    fn shared_buffer_contains_one_immutable_solid_color() {
        let file = create_shared_buffer().unwrap();
        assert_eq!(file.metadata().unwrap().len(), BYTE_LEN as u64);
        let mut contents = Vec::new();
        std::io::Read::read_to_end(&mut &file, &mut contents).unwrap();
        assert_eq!(contents.len(), BYTE_LEN as usize);
        assert!(contents
            .chunks_exact(4)
            .all(|pixel| pixel == COLOR.to_ne_bytes()));
        let seals = fcntl_get_seals(&file).unwrap();
        assert!(
            seals.contains(SealFlags::GROW | SealFlags::SHRINK)
                && !seals.contains(SealFlags::WRITE)
        );
    }

    #[derive(Clone, Default)]
    struct SharedOutput(Arc<Mutex<Vec<u8>>>);

    impl Write for SharedOutput {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn read_message(stream: &mut UnixStream) -> (u32, u16, Vec<u8>) {
        let mut header = [0; 8];
        stream.read_exact(&mut header).unwrap();
        let object = u32::from_ne_bytes(header[..4].try_into().unwrap());
        let word = u32::from_ne_bytes(header[4..8].try_into().unwrap());
        let opcode = (word & 0xffff) as u16;
        let size = (word >> 16) as usize;
        assert!(size >= 8 && size.is_multiple_of(4));
        let mut body = vec![0; size - 8];
        stream.read_exact(&mut body).unwrap();
        (object, opcode, body)
    }

    fn send_message(stream: &mut UnixStream, object: u32, opcode: u16, body: &[u8]) {
        assert_eq!(body.len() % 4, 0);
        let size = u32::try_from(body.len() + 8).unwrap();
        stream.write_all(&object.to_ne_bytes()).unwrap();
        stream
            .write_all(&((size << 16) | u32::from(opcode)).to_ne_bytes())
            .unwrap();
        stream.write_all(body).unwrap();
    }

    fn push_u32(body: &mut Vec<u8>, value: u32) {
        body.extend_from_slice(&value.to_ne_bytes());
    }

    fn push_string(body: &mut Vec<u8>, value: &str) {
        push_u32(body, u32::try_from(value.len() + 1).unwrap());
        body.extend_from_slice(value.as_bytes());
        body.push(0);
        while !body.len().is_multiple_of(4) {
            body.push(0);
        }
    }

    fn read_u32(body: &[u8], offset: usize) -> u32 {
        u32::from_ne_bytes(body[offset..offset + 4].try_into().unwrap())
    }

    fn send_global(stream: &mut UnixStream, name: u32, interface: &str) {
        let mut body = Vec::new();
        push_u32(&mut body, name);
        push_string(&mut body, interface);
        push_u32(&mut body, 1);
        send_message(stream, 2, 0, &body);
    }

    fn read_client_request(stream: &mut UnixStream, object: u32, opcode: u16) -> Vec<u8> {
        let (actual_object, actual_opcode, body) = read_message(stream);
        assert_eq!((actual_object, actual_opcode), (object, opcode));
        body
    }

    #[test]
    fn configured_surface_commits_buffer_and_prints_marker_once() {
        let (client, mut server) = UnixStream::pair().unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let connection = Connection::from_socket(client).unwrap();
        let output = SharedOutput::default();
        let observed_output = output.clone();
        let client_thread = thread::spawn(move || {
            let mut output = output;
            run_with_connection(connection, &mut output).unwrap();
            let bytes = output.0.lock().unwrap().clone();
            bytes
        });

        let (display, opcode, body) = read_message(&mut server);
        assert_eq!((display, opcode), (1, 1)); // wl_display.get_registry
        let registry = read_u32(&body, 0);
        assert_eq!(registry, 2);

        send_global(&mut server, 1, "wl_compositor");
        send_global(&mut server, 2, "wl_shm");
        send_global(&mut server, 3, "xdg_wm_base");

        let mut globals = Vec::new();
        for _ in 0..3 {
            let body = read_client_request(&mut server, registry, 0);
            let name = read_u32(&body, 0);
            let length = read_u32(&body, 4) as usize;
            let interface = std::str::from_utf8(&body[8..8 + length - 1]).unwrap();
            let new_id = read_u32(&body, body.len() - 4);
            globals.push((name, interface.to_owned(), new_id));
        }
        let compositor = globals
            .iter()
            .find(|(_, n, _)| n == "wl_compositor")
            .unwrap()
            .2;
        let shm = globals.iter().find(|(_, n, _)| n == "wl_shm").unwrap().2;
        let wm_base = globals
            .iter()
            .find(|(_, n, _)| n == "xdg_wm_base")
            .unwrap()
            .2;

        let surface = read_client_request(&mut server, compositor, 0);
        let surface_id = read_u32(&surface, 0);
        let xdg = read_client_request(&mut server, wm_base, 2);
        let xdg_surface_id = read_u32(&xdg, 0);
        assert_eq!(read_u32(&xdg, 4), surface_id);
        let toplevel = read_client_request(&mut server, xdg_surface_id, 1);
        let toplevel_id = read_u32(&toplevel, 0);
        let title = read_client_request(&mut server, toplevel_id, 2);
        assert!(!title.is_empty());
        read_client_request(&mut server, toplevel_id, 11); // set_fullscreen
        read_client_request(&mut server, surface_id, 6); // initial commit

        let pool = read_client_request(&mut server, shm, 0); // create_pool, fd is ancillary
        let pool_id = read_u32(&pool, 0);
        assert_eq!(read_u32(&pool, 4), BYTE_LEN);
        let buffer_request = read_client_request(&mut server, pool_id, 0);
        let buffer_id = read_u32(&buffer_request, 0);
        assert_eq!(read_u32(&buffer_request, 4), 0);
        assert_eq!(read_u32(&buffer_request, 8), WIDTH);
        assert_eq!(read_u32(&buffer_request, 12), HEIGHT);
        assert_eq!(read_u32(&buffer_request, 16), STRIDE);
        read_client_request(&mut server, pool_id, 1); // destroy pool
        assert!(observed_output.0.lock().unwrap().is_empty());
        server.set_nonblocking(true).unwrap();
        let mut unexpected = [0; 1];
        assert_eq!(
            server.read(&mut unexpected).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock,
            "client sent a request before the initial configure"
        );
        server.set_nonblocking(false).unwrap();

        let mut configure = Vec::new();
        push_u32(&mut configure, 1);
        send_message(&mut server, xdg_surface_id, 0, &configure);
        let ack = read_client_request(&mut server, xdg_surface_id, 4);
        assert_eq!(read_u32(&ack, 0), 1);
        let attach = read_client_request(&mut server, surface_id, 1);
        assert_eq!(read_u32(&attach, 0), buffer_id);
        assert_eq!(read_u32(&attach, 4), 0);
        assert_eq!(read_u32(&attach, 8), 0);
        read_client_request(&mut server, surface_id, 2); // damage
        read_client_request(&mut server, surface_id, 6); // commit
        assert_eq!(
            observed_output.0.lock().unwrap().as_slice(),
            b"FIXTURE_FIRST_BUFFER\n"
        );

        let mut configure = Vec::new();
        push_u32(&mut configure, 2);
        send_message(&mut server, xdg_surface_id, 0, &configure);
        let ack = read_client_request(&mut server, xdg_surface_id, 4);
        assert_eq!(read_u32(&ack, 0), 2);
        let attach = read_client_request(&mut server, surface_id, 1);
        assert_eq!(read_u32(&attach, 0), buffer_id);
        read_client_request(&mut server, surface_id, 2);
        read_client_request(&mut server, surface_id, 6);
        assert_eq!(
            observed_output.0.lock().unwrap().as_slice(),
            b"FIXTURE_FIRST_BUFFER\n"
        );

        send_message(&mut server, toplevel_id, 1, &[]); // close
        assert_eq!(client_thread.join().unwrap(), b"FIXTURE_FIRST_BUFFER\n");
    }
}
