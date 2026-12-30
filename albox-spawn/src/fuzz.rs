//! Deterministic mutation tests for the three untrusted-input parsers that
//! feed the root helper: the request reader (wire framing, fd count, envelope,
//! id), the `spawn.table` parser and the path checker.
//!
//! This is not cargo-fuzz (not installed; no system paths touched). A seeded
//! xorshift generator mutates the checked-in corpus in `fuzz/corpus/<target>/`.
//! Corpus file names say what the unmodified seed must do:
//! `ok.*` is accepted, `bad.*` is refused. The request corpus names also carry
//! the number of fds sent with the frame (`ok.fd1.spawn_a`).
//!
//! * `fuzz_regression` replays the corpus exactly, then 150 seeded mutations of
//!   every seed. Any panic, hang or accepted-but-forbidden input fails it.
//! * `fuzz_soak` (ignored) is the long run:
//!   `SPAWN_FUZZ_SECS=60 cargo test --release -p albox-spawn fuzz_soak -- --ignored --nocapture`.

use crate::daemon::{parse_request, Request};
use albox_ipc::{Connection, Error};
use spawn_core::{
    check_path, FileKind, FileMeta, PathStat, RealStat, Table, MAX_ID_LEN, MAX_TABLE_BYTES,
};
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static EXECS: AtomicU64 = AtomicU64::new(0);
/// No single input may take longer than this (the reader's own I/O deadline
/// is 200 ms here, so a hang shows up as `Error::Timeout` first).
const CASE_LIMIT: Duration = Duration::from_secs(2);
/// Mutated request frames stay small enough for one socket buffer.
const MAX_WIRE: usize = 8 * 1024;
const MAX_MUTANT: usize = 80 * 1024;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
    fn chance(&mut self, num: usize, den: usize) -> bool {
        self.below(den) < num
    }
}

struct Seed {
    name: String,
    data: Vec<u8>,
}

impl Seed {
    fn must_accept(&self) -> bool {
        self.name.starts_with("ok.")
    }
    /// `ok.fd1.name` -> 1
    fn fds(&self) -> usize {
        self.name
            .split('.')
            .nth(1)
            .and_then(|s| s.strip_prefix("fd"))
            .and_then(|n| n.parse().ok())
            .expect("request seed name needs .fdN")
    }
}

fn load(target: &str) -> Vec<Seed> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fuzz/corpus")
        .join(target);
    let mut v: Vec<Seed> = fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
        .map(|e| {
            let e = e.unwrap();
            Seed {
                name: e.file_name().into_string().unwrap(),
                data: fs::read(e.path()).unwrap(),
            }
        })
        .collect();
    v.sort_by(|a, b| a.name.cmp(&b.name));
    assert!(!v.is_empty(), "empty corpus {target}");
    v
}

const TOKENS: &[&[u8]] = &[
    b"..",
    b".",
    b"/",
    b"//",
    b"\0",
    b"\t",
    b"\n",
    b"\r",
    b"\x1b",
    b"\xff",
    b"\xc0\xaf",
    "\u{e9}".as_bytes(),
    "\u{202e}".as_bytes(),
    "\u{ff0f}".as_bytes(),
    b"/usr/apps/",
    b"/usr/apps/../",
    b"\"id\"",
    b"\\u0000",
    b"{",
    b"}",
    b"#",
];
const U32S: &[u32] = &[
    0,
    1,
    4095,
    4096,
    4097,
    0x7FFF_FFFF,
    0x8000_0000,
    0xFFFF_FFFF,
];

fn mutate(rng: &mut Rng, seed: &[u8], pool: &[Seed], cap: usize) -> Vec<u8> {
    let mut v = seed.to_vec();
    for _ in 0..1 + rng.below(4) {
        let n = v.len();
        match rng.below(10) {
            0 if n > 0 => {
                let i = rng.below(n);
                v[i] ^= rng.next() as u8 | 1;
            }
            1 if n > 0 => {
                let i = rng.below(n);
                v[i] ^= 1 << rng.below(8);
            }
            2 => v.truncate(rng.below(n + 1)),
            3 => {
                let i = rng.below(n + 1);
                v.insert(i, rng.next() as u8);
            }
            4 if n > 0 => {
                let (a, b) = (rng.below(n), rng.below(n));
                v.drain(a.min(b)..a.max(b));
            }
            5 if n > 0 => {
                let (a, b) = (rng.below(n), rng.below(n));
                let chunk = v[a.min(b)..a.max(b)].to_vec();
                let at = rng.below(v.len() + 1);
                v.splice(at..at, chunk);
            }
            6 => {
                let other = &pool[rng.below(pool.len())].data;
                let (a, b) = (rng.below(other.len() + 1), rng.below(other.len() + 1));
                let at = rng.below(v.len() + 1);
                v.splice(at..at, other[a.min(b)..a.max(b)].iter().copied());
            }
            7 | 8 => {
                let t = TOKENS[rng.below(TOKENS.len())];
                let at = rng.below(v.len() + 1);
                v.splice(at..at, t.iter().copied());
            }
            _ => {
                // Huge or off-by-one length prefix.
                let w = U32S[rng.below(U32S.len())].to_le_bytes();
                let at = if rng.chance(1, 2) {
                    0
                } else {
                    rng.below(n + 1)
                };
                for (k, b) in w.iter().enumerate() {
                    if at + k < v.len() {
                        v[at + k] = *b;
                    } else {
                        v.push(*b);
                    }
                }
            }
        }
        v.truncate(cap);
    }
    v
}

enum Budget {
    PerSeed(usize),
    Until(Instant),
}

/// Replay every seed unmodified, then mutate. `case` gets the seed, the input
/// and whether the input is the unmodified seed.
fn campaign(
    seeds: &[Seed],
    rng: &mut Rng,
    cap: usize,
    budget: Budget,
    case: &mut dyn FnMut(&Seed, &[u8], bool),
) {
    let mut run = |s: &Seed, d: &[u8], pristine: bool| {
        let t = Instant::now();
        case(s, d, pristine);
        EXECS.fetch_add(1, Ordering::Relaxed);
        assert!(
            t.elapsed() < CASE_LIMIT,
            "hang on {} ({} bytes)",
            s.name,
            d.len()
        );
    };
    for s in seeds {
        run(s, &s.data, true);
    }
    match budget {
        Budget::PerSeed(n) => {
            for s in seeds {
                for _ in 0..n {
                    let m = mutate(rng, &s.data, seeds, cap);
                    run(s, &m, false);
                }
            }
        }
        Budget::Until(end) => {
            while Instant::now() < end {
                for _ in 0..64 {
                    let s = &seeds[rng.below(seeds.len())];
                    let m = mutate(rng, &s.data, seeds, cap);
                    run(s, &m, false);
                }
            }
        }
    }
}

// ---- request reader -------------------------------------------------------

fn send_with_fds(sock: &UnixStream, data: &[u8], fds: &[RawFd]) {
    if data.is_empty() {
        return;
    }
    let mut iov = libc::iovec {
        iov_base: data.as_ptr() as *mut libc::c_void,
        iov_len: data.len(),
    };
    let mut ctrl = [0u64; 16];
    // SAFETY: zeroed msghdr is valid; iov and ctrl outlive the sendmsg call and
    // ctrl is aligned and large enough for two fds.
    let n = unsafe {
        let mut msg: libc::msghdr = std::mem::zeroed();
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        if !fds.is_empty() {
            let bytes = std::mem::size_of_val(fds) as u32;
            msg.msg_control = ctrl.as_mut_ptr() as *mut libc::c_void;
            msg.msg_controllen = libc::CMSG_SPACE(bytes) as _;
            let c = libc::CMSG_FIRSTHDR(&msg);
            (*c).cmsg_level = libc::SOL_SOCKET;
            (*c).cmsg_type = libc::SCM_RIGHTS;
            (*c).cmsg_len = libc::CMSG_LEN(bytes) as _;
            std::ptr::copy_nonoverlapping(
                fds.as_ptr(),
                libc::CMSG_DATA(c) as *mut RawFd,
                fds.len(),
            );
        }
        libc::sendmsg(sock.as_raw_fd(), &msg, libc::MSG_NOSIGNAL)
    };
    assert!(n >= 0, "sendmsg: {}", io::Error::last_os_error());
    let n = n as usize;
    if n < data.len() {
        (&*sock).write_all(&data[n..]).unwrap();
    }
}

/// Feed raw bytes plus `nfds` fds through the real framing and `parse_request`.
/// Returns whether the FIRST frame produced a request. Every later frame is
/// only held to the invariants.
fn request_case(wire: &[u8], nfds: usize) -> bool {
    let (client, server) = UnixStream::pair().unwrap();
    let nulls: Vec<File> = (0..nfds)
        .map(|_| File::open("/dev/null").unwrap())
        .collect();
    let raw: Vec<RawFd> = nulls.iter().map(|f| f.as_raw_fd()).collect();
    send_with_fds(&client, wire, &raw);
    client.shutdown(std::net::Shutdown::Write).unwrap();
    let conn = Connection::new(server, Duration::from_millis(200)).unwrap();
    let mut first = None;
    for _ in 0..8 {
        let accepted = match conn.receive() {
            Ok(r) => {
                let has_fd = r.fd.is_some();
                match parse_request(&r.message, has_fd) {
                    Ok(Request::Spawn(id)) => {
                        assert!(has_fd, "spawn accepted without an fd");
                        let p = r.message.payload.as_object().expect("payload is an object");
                        assert_eq!(p.len(), 1, "spawn accepted with extra keys: {p:?}");
                        assert_eq!(p["id"].as_str(), Some(id.as_str()));
                        assert_eq!(r.message.op, "spawn");
                        assert!(!id.as_str().is_empty() && id.as_str().len() <= MAX_ID_LEN);
                        assert!(id
                            .as_str()
                            .bytes()
                            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-')));
                        assert!(id.as_str().bytes().any(|b| b != b'.'));
                        true
                    }
                    Ok(Request::Stop(id)) => {
                        assert!(!has_fd, "stop accepted with an fd");
                        assert_eq!(r.message.op, "stop");
                        let p = r.message.payload.as_object().expect("payload is an object");
                        assert_eq!(p.len(), 1);
                        assert_eq!(p["id"].as_str(), Some(id.as_str()));
                        true
                    }
                    Ok(Request::StopAll) => {
                        assert!(!has_fd, "stop_all accepted with an fd");
                        assert_eq!(r.message.op, "stop_all");
                        assert!(r.message.payload.as_object().is_some_and(|o| o.is_empty()));
                        true
                    }
                    Ok(Request::List) => {
                        assert!(!has_fd, "list accepted with an fd");
                        assert_eq!(r.message.op, "list");
                        assert!(r.message.payload.as_object().is_some_and(|o| o.is_empty()));
                        true
                    }
                    Err(_) => false,
                }
            }
            Err(Error::Timeout) => panic!("request reader hung on {} bytes", wire.len()),
            Err(_) => {
                first.get_or_insert(false);
                break;
            }
        };
        first.get_or_insert(accepted);
    }
    first.unwrap_or(false)
}

fn fuzz_requests(rng: &mut Rng, budget: Budget) {
    let seeds = load("request");
    campaign(&seeds, rng, MAX_WIRE, budget, &mut |s, d, pristine| {
        let fds = if pristine || rng_fd_keep(d) {
            s.fds()
        } else {
            d.len() % 3
        };
        let got = request_case(d, fds);
        if pristine {
            assert_eq!(got, s.must_accept(), "request seed {}", s.name);
        }
    });
}

/// Mutants keep the seed's fd count for most inputs; derive the rest from the
/// bytes so the run stays deterministic without a second generator.
fn rng_fd_keep(d: &[u8]) -> bool {
    d.iter().fold(0u8, |a, b| a.wrapping_add(*b)) % 4 != 0
}

// ---- table parser ---------------------------------------------------------

/// Independent statement of the table rules. `Some` means the bytes must parse
/// to exactly these (id, path, args) lines.
fn table_oracle(b: &[u8]) -> Option<Vec<(String, String, Vec<String>)>> {
    if b.len() > MAX_TABLE_BYTES {
        return None;
    }
    let text = std::str::from_utf8(b).ok()?;
    let mut out: Vec<(String, String, Vec<String>)> = Vec::new();
    for line in text.split('\n') {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut f = line.split('\t');
        let id = f.next()?;
        let id_ok = !id.is_empty()
            && id.len() <= MAX_ID_LEN
            && id
                .bytes()
                .all(|c| matches!(c, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-'))
            && id.bytes().any(|c| c != b'.');
        if !id_ok {
            return None;
        }
        let path = f.next()?;
        if path.chars().any(char::is_control) {
            return None;
        }
        let rest = path.strip_prefix("/usr/apps/")?;
        if rest
            .split('/')
            .any(|s| s.is_empty() || s == "." || s == "..")
        {
            return None;
        }
        let args: Vec<String> = f.map(str::to_owned).collect();
        if args.iter().any(|a| a.chars().any(char::is_control)) || out.iter().any(|e| e.0 == id) {
            return None;
        }
        out.push((id.to_owned(), path.to_owned(), args));
    }
    Some(out)
}

fn table_case(d: &[u8]) -> bool {
    let got = Table::parse(d);
    let want = table_oracle(d);
    assert_eq!(
        got.is_ok(),
        want.is_some(),
        "table verdict differs from the rules for {d:?}: {:?}",
        got.as_ref().err()
    );
    if let (Ok(t), Some(lines)) = (&got, &want) {
        assert_eq!(t.len(), lines.len());
        for (id, path, args) in lines {
            let id = spawn_core::AppId::parse(id.as_bytes()).unwrap();
            let e = t.get(&id).expect("oracle line missing from table");
            assert_eq!(e.path, Path::new(path));
            assert_eq!(&e.args, args);
        }
    }
    got.is_ok()
}

fn fuzz_tables(rng: &mut Rng, budget: Budget) {
    let seeds = load("table");
    campaign(&seeds, rng, MAX_MUTANT, budget, &mut |s, d, pristine| {
        let ok = table_case(d);
        if pristine {
            assert_eq!(ok, s.must_accept(), "table seed {}", s.name);
        }
    });
}

// ---- path checker ---------------------------------------------------------

struct MapFs(HashMap<PathBuf, FileMeta>);

impl PathStat for MapFs {
    fn lstat(&self, p: &Path) -> io::Result<FileMeta> {
        self.0
            .get(p)
            .copied()
            .ok_or_else(|| io::ErrorKind::NotFound.into())
    }
}

fn meta(kind: FileKind, uid: u32, mode: u32) -> FileMeta {
    FileMeta { kind, uid, mode }
}

/// Root-owned tree plus one broken sibling per rule. Only the two `GOOD`
/// paths may pass.
fn fixture_fs() -> MapFs {
    use FileKind::*;
    let mut m = HashMap::new();
    let mut put = |p: &str, k, uid, mode| {
        m.insert(PathBuf::from(p), meta(k, uid, mode));
    };
    for d in [
        "/",
        "/usr",
        "/usr/apps",
        "/usr/apps/a",
        "/usr/apps/a/bin",
        "/usr/apps/s",
        "/usr/apps/sg",
        "/usr/apps/st",
        "/usr/apps/n",
        "/usr/apps/f",
        "/usr/apps/o",
    ] {
        put(d, Dir, 0, 0o755);
    }
    // A perfectly clean root-owned executable outside /usr/apps: only the
    // /usr/apps rule can refuse it.
    put("/bin", Dir, 0, 0o755);
    put("/bin/sh", File, 0, 0o755);
    put("/usr/apps/a/run", File, 0, 0o755);
    put("/usr/apps/a/bin/run", File, 0, 0o755);
    put("/usr/apps/a/link", Symlink, 0, 0o777);
    put("/usr/apps/l", Symlink, 0, 0o777);
    put("/usr/apps/l/run", File, 0, 0o755);
    put("/usr/apps/w", Dir, 0, 0o775);
    put("/usr/apps/w/run", File, 0, 0o755);
    put("/usr/apps/ww", Dir, 0, 0o777);
    put("/usr/apps/ww/run", File, 0, 0o755);
    put("/usr/apps/o/run", File, 1000, 0o755);
    put("/usr/apps/od", Dir, 1000, 0o755);
    put("/usr/apps/od/run", File, 0, 0o755);
    put("/usr/apps/s/run", File, 0, 0o4755);
    put("/usr/apps/sg/run", File, 0, 0o2755);
    put("/usr/apps/st/run", File, 0, 0o1755);
    put("/usr/apps/n/run", File, 0, 0o644);
    put("/usr/apps/f/run", Other, 0, 0o755);
    MapFs(m)
}

const GOOD: &[&[u8]] = &[b"/usr/apps/a/run", b"/usr/apps/a/bin/run"];

/// Random metadata along one fixed path against an independent statement of
/// the rule. Returns whether the checker accepted.
fn random_fs_case(rng: &mut Rng) -> bool {
    const KINDS: [FileKind; 4] = [
        FileKind::File,
        FileKind::Dir,
        FileKind::Symlink,
        FileKind::Other,
    ];
    const MODES: [u32; 12] = [
        0o755, 0o755, 0o755, 0o644, 0o775, 0o757, 0o4755, 0o2755, 0o1755, 0o700, 0o111, 0,
    ];
    let chain = ["/", "/usr", "/usr/apps", "/usr/apps/a", "/usr/apps/a/run"];
    let mut m = HashMap::new();
    let mut want = true;
    for (i, p) in chain.iter().enumerate() {
        let last = i == chain.len() - 1;
        let good = meta(if last { FileKind::File } else { FileKind::Dir }, 0, 0o755);
        let x = if rng.chance(7, 10) {
            good
        } else {
            meta(
                KINDS[rng.below(4)],
                [0, 0, 1000, u32::MAX][rng.below(4)],
                if rng.chance(1, 4) {
                    rng.next() as u32 & 0o7777
                } else {
                    MODES[rng.below(MODES.len())]
                },
            )
        };
        if rng.chance(1, 12) {
            want = false; // component missing
        } else {
            m.insert(PathBuf::from(p), x);
        }
        let kind_ok = x.kind == good.kind;
        let mode_ok =
            x.mode & 0o022 == 0 && (!last || (x.mode & 0o111 != 0 && x.mode & 0o7000 == 0));
        want &= kind_ok && x.uid == 0 && mode_ok;
    }
    let got = check_path(Path::new("/usr/apps/a/run"), &MapFs(m));
    assert_eq!(got.is_ok(), want, "random fs verdict differs: {got:?}");
    got.is_ok()
}

fn path_case(d: &[u8], fs: &MapFs) -> bool {
    let p = Path::new(std::ffi::OsStr::from_bytes(d));
    let ok = check_path(p, fs).is_ok();
    assert_eq!(
        ok,
        GOOD.contains(&d),
        "path verdict for {:?}",
        String::from_utf8_lossy(d)
    );
    // The real lstat must not panic on any bytes either.
    let _ = check_path(p, &RealStat);
    ok
}

fn fuzz_paths(rng: &mut Rng, budget: Budget) {
    let seeds = load("path");
    let fs = fixture_fs();
    let mut accepted_random = 0u64;
    let mut total_random = 0u64;
    let mut r2 = Rng(rng.next() | 1);
    campaign(&seeds, rng, 4096, budget, &mut |s, d, pristine| {
        let ok = path_case(d, &fs);
        if pristine {
            assert_eq!(ok, s.must_accept(), "path seed {}", s.name);
        }
        total_random += 1;
        accepted_random += u64::from(random_fs_case(&mut r2));
    });
    // The random-fs oracle must exercise both outcomes or it proves nothing.
    assert!(
        accepted_random > 0 && accepted_random < total_random,
        "{accepted_random}/{total_random}"
    );
}

fn run_all(budget: impl Fn() -> Budget) {
    fuzz_requests(&mut Rng(0x5eed_0001), budget());
    fuzz_tables(&mut Rng(0x5eed_0002), budget());
    fuzz_paths(&mut Rng(0x5eed_0003), budget());
}

#[test]
fn fuzz_regression() {
    let before = EXECS.load(Ordering::Relaxed);
    run_all(|| Budget::PerSeed(150));
    let n = EXECS.load(Ordering::Relaxed) - before;
    println!(
        "SPAWN_FUZZ_CORPUS PASS ({n} executions: corpus replay + 150 seeded mutations per seed)"
    );
}

#[test]
#[ignore = "long run; see module docs"]
fn fuzz_soak() {
    let secs: u64 = std::env::var("SPAWN_FUZZ_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(60);
    let t = Instant::now();
    let before = EXECS.load(Ordering::Relaxed);
    let mut rng = Rng(secs ^ 0xA5A5_5A5A);
    for (i, f) in [fuzz_requests, fuzz_tables, fuzz_paths]
        .into_iter()
        .enumerate()
    {
        let end = t + Duration::from_secs(secs) * (i as u32 + 1) / 3;
        f(&mut Rng(rng.next() | 1), Budget::Until(end));
    }
    let n = EXECS.load(Ordering::Relaxed) - before;
    println!(
        "SPAWN_FUZZ_SOAK PASS executions={n} secs={:.1} crashes=0 hangs=0",
        t.elapsed().as_secs_f64()
    );
}
