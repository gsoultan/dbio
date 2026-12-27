//! Hours of load on a dbio driver: `cargo run --release -p dbio-stress -- postgres --secs 3600`.
//! See README.md beside this crate.

mod drivers;
mod lab;
mod proxy;
mod rng;

fn main() {
    let mut args = std::env::args().skip(1);
    let Some(name) = args.next().filter(|a| !a.starts_with('-')) else { usage() };
    let mut o = lab::Options {
        secs: 60,
        seed: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(1, |d| d.as_nanos() as u64 % 1_000_000),
        threads: 8,
        tasks: 12,
        restart: None,
        restart_every: 120,
        calm: 20,
        trouble: 30,
    };
    let mut port = None;
    while let Some(a) = args.next() {
        let Some(v) = args.next() else { usage() };
        let n = || v.parse::<u64>().unwrap_or_else(|_| usage());
        match a.as_str() {
            "--secs" => o.secs = n(),
            "--seed" => o.seed = n(),
            "--threads" => o.threads = n() as usize,
            "--tasks" => o.tasks = n() as usize,
            "--calm" => o.calm = n(),
            "--trouble" => o.trouble = n(),
            "--restart" => o.restart = Some(v.clone()),
            "--restart-every" => o.restart_every = n(),
            "--port" => port = Some(n() as u16),
            _ => usage(),
        }
    }
    let Some(bad) = drivers::run(&name, port, o) else { usage() };
    std::process::exit(i32::from(bad != 0));
}

fn usage() -> ! {
    eprintln!(
        "dbio-stress <driver> [--secs N] [--port P] [--seed N] [--threads N] [--tasks N]\n\
         \x20   [--trouble SECS] [--calm SECS] [--restart COMMAND] [--restart-every SECS]\n\
         drivers: {}",
        drivers::NAMES.join(" ")
    );
    std::process::exit(2);
}
