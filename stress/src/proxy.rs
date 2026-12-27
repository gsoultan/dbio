//! A TCP proxy between the driver and its server that breaks connections.
//!
//! Each connection draws its fate when it is accepted: to pass everything
//! on, to be cut after so many bytes one way or the other (an orderly close
//! or a reset), to go silent with the socket left open, or to pass bytes on
//! a few at a time. The bytes themselves are never changed, so whatever a
//! driver reads is what the server sent, up to a point: a `Protocol` error
//! is always the driver's mistake.

use crate::rng::Rng;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What happens to one direction of a connection.
#[derive(Clone, Copy, Debug)]
enum Fate {
    /// Everything is passed on.
    Clean,
    /// Closed after this many bytes.
    Cut { after: u64, reset: bool },
    /// Nothing more is passed on after this many bytes; the socket stays.
    Silent { after: u64 },
    /// Passed on in pieces of at most `piece` bytes.
    Chop { piece: usize },
}

struct Shared {
    /// Whether new connections may draw a fault.
    faults: AtomicBool,
    /// Connections with a fault still ahead of them, to be cut at once when
    /// the faults end.
    live: Mutex<HashMap<u64, (bool, TcpStream, TcpStream)>>,
    next: AtomicU64,
    accepted: AtomicU64,
    broken: AtomicU64,
}

/// The proxy; it runs until the process ends.
#[derive(Clone)]
pub struct Proxy {
    port: u16,
    shared: Arc<Shared>,
}

impl Proxy {
    pub fn start(target: String, seed: u64) -> Proxy {
        let l = TcpListener::bind("127.0.0.1:0").expect("a local port");
        let port = l.local_addr().expect("its address").port();
        let shared = Arc::new(Shared {
            faults: AtomicBool::new(false),
            live: Mutex::new(HashMap::new()),
            next: AtomicU64::new(0),
            accepted: AtomicU64::new(0),
            broken: AtomicU64::new(0),
        });
        let sh = shared.clone();
        spawn(move || {
            let mut rng = Rng::new(seed ^ 0x9e37);
            for client in l.incoming() {
                let Ok(client) = client else {
                    std::thread::sleep(Duration::from_millis(10));
                    continue;
                };
                sh.accepted.fetch_add(1, Relaxed);
                let (up, down) = if sh.faults.load(Relaxed) { fates(&mut rng) } else { (Fate::Clean, Fate::Clean) };
                let (sh, target) = (sh.clone(), target.clone());
                spawn(move || serve(sh, client, &target, up, down));
            }
        });
        Proxy { port, shared }
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    /// Turns the faults on or off. Off, every connection with one still to
    /// come is cut there and then, so none surprises the calm.
    pub fn faults(&self, on: bool) {
        self.shared.faults.store(on, Relaxed);
        if !on {
            for (_, a, b) in self.live().values().filter(|(faulty, ..)| *faulty) {
                let _ = a.shutdown(Shutdown::Both);
                let _ = b.shutdown(Shutdown::Both);
            }
        }
    }

    /// Cuts every connection at once.
    pub fn cut_all(&self) {
        for (_, a, b) in self.live().values() {
            reset(a);
            reset(b);
        }
    }

    fn live(&self) -> std::sync::MutexGuard<'_, HashMap<u64, (bool, TcpStream, TcpStream)>> {
        self.shared.live.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Connections accepted, broken on purpose, and open now.
    pub fn counts(&self) -> (u64, u64, usize) {
        (self.shared.accepted.load(Relaxed), self.shared.broken.load(Relaxed), self.live().len())
    }
}

fn spawn(f: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new().stack_size(256 << 10).spawn(f).expect("a thread");
}

/// The fates of the bytes to the server and of those from it.
fn fates(rng: &mut Rng) -> (Fate, Fate) {
    // Small counts land in the login and the first statements, large ones
    // in long results.
    let after = match rng.below(4) {
        0 => rng.below(300),
        1 => rng.below(5_000),
        2 => rng.below(200_000),
        _ => rng.below(5_000_000),
    };
    let reset = rng.below(2) == 0;
    match rng.below(20) {
        0..=5 => (Fate::Clean, Fate::Clean),
        6..=11 => (Fate::Clean, Fate::Cut { after, reset }),
        12..=14 => (Fate::Cut { after, reset }, Fate::Clean),
        15 => (Fate::Clean, Fate::Silent { after }),
        16 => (Fate::Silent { after }, Fate::Clean),
        17 => (Fate::Chop { piece: 1 + rng.below(7) as usize }, Fate::Chop { piece: 1 + rng.below(7) as usize }),
        _ => (Fate::Clean, Fate::Chop { piece: 1 + rng.below(1500) as usize }),
    }
}

fn reset(s: &TcpStream) {
    let s = socket2::SockRef::from(s);
    let _ = s.set_linger(Some(Duration::ZERO));
    let _ = s.shutdown(Shutdown::Both);
}

fn serve(sh: Arc<Shared>, client: TcpStream, target: &str, up: Fate, down: Fate) {
    let Ok(server) = TcpStream::connect(target) else {
        // The server is down: refused, as nearly as a proxy can.
        reset(&client);
        return;
    };
    let _ = client.set_nodelay(true);
    let _ = server.set_nodelay(true);
    let (Ok(c2), Ok(s2)) = (client.try_clone(), server.try_clone()) else { return };
    let (Ok(c3), Ok(s3)) = (client.try_clone(), server.try_clone()) else { return };
    let id = sh.next.fetch_add(1, Relaxed);
    let faulty = !matches!((up, down), (Fate::Clean, Fate::Clean));
    sh.live.lock().unwrap_or_else(|e| e.into_inner()).insert(id, (faulty, c3, s3));
    let sh2 = sh.clone();
    let t = std::thread::Builder::new().stack_size(256 << 10).spawn(move || pump(&sh2, c2, s2, up));
    pump(&sh, server, client, down);
    if let Ok(t) = t {
        let _ = t.join();
    }
    sh.live.lock().unwrap_or_else(|e| e.into_inner()).remove(&id);
}

/// Passes bytes from one socket to the other until either ends.
fn pump(sh: &Shared, mut from: TcpStream, mut to: TcpStream, fate: Fate) {
    let mut buf = vec![0u8; 64 << 10];
    let mut done = 0u64;
    loop {
        let n = match from.read(&mut buf) {
            Ok(n @ 1..) => n,
            _ => break,
        };
        let data = &buf[..n];
        let sent = match fate {
            Fate::Clean => to.write_all(data),
            Fate::Cut { after, reset: hard } => {
                let left = after.saturating_sub(done) as usize;
                if left < n {
                    sh.broken.fetch_add(1, Relaxed);
                    let _ = to.write_all(&data[..left]);
                    if hard {
                        reset(&to);
                        reset(&from);
                    }
                    break;
                }
                to.write_all(data)
            }
            Fate::Silent { after } => {
                let left = after.saturating_sub(done) as usize;
                if left < n {
                    sh.broken.fetch_add(1, Relaxed);
                    let _ = to.write_all(&data[..left]);
                    // Swallows the rest until the other end gives up.
                    while matches!(from.read(&mut buf), Ok(1..)) {}
                    break;
                }
                to.write_all(data)
            }
            Fate::Chop { piece } => {
                // Pieces a few at a time, then the rest: a large result must
                // still end within the driver's timeouts.
                let mut r = Ok(());
                let mut at = 0;
                for _ in 0..200 {
                    if at == n || r.is_err() {
                        break;
                    }
                    let end = (at + piece).min(n);
                    r = to.write_all(&data[at..end]);
                    at = end;
                    std::thread::yield_now();
                }
                r.and_then(|()| to.write_all(&data[at..]))
            }
        };
        if sent.is_err() {
            break;
        }
        done += n as u64;
    }
    let _ = to.shutdown(Shutdown::Both);
    let _ = from.shutdown(Shutdown::Both);
}
