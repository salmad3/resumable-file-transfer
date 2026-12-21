mod auth;
#[cfg(feature = "postgres")]
mod postgres;
mod server;
mod service;
mod wire;

use auth::Manifest;
use service::Service;
use signal_hook::{
    consts::{SIGINT, SIGTERM},
    flag,
};
use std::{
    env, io,
    path::Path,
    process::ExitCode,
    sync::{Arc, atomic::AtomicBool},
};
use wire::{Request, decimal, hex_valid, name_valid};

fn run(port: u16, path: &Path, root: &Path, limit: usize) -> io::Result<()> {
    let stop = Arc::new(AtomicBool::new(false));
    for signal in [SIGTERM, SIGINT] {
        flag::register(signal, Arc::clone(&stop))?;
    }
    let manifest = Manifest::load(path)?;
    let service = Service::new(root, manifest.tenants, limit)?;
    server::serve(port, &manifest, &service, &stop)
}

fn main() -> ExitCode {
    rustix::process::umask(rustix::fs::Mode::from_raw_mode(0o077));
    let args: Vec<_> = env::args_os().collect();
    let port = args
        .get(1)
        .and_then(|s| decimal(s.to_str()?, u16::MAX as usize));
    let limit = args
        .get(4)
        .and_then(|s| decimal(s.to_str()?, 4096))
        .filter(|n| *n > 0);
    let (Some(port), Some(limit), 5) = (port, limit, args.len()) else {
        eprintln!("usage: server PORT MANIFEST ROOT LIMIT");
        return ExitCode::from(2);
    };
    if run(port as u16, Path::new(&args[2]), Path::new(&args[3]), limit).is_err() {
        eprintln!("server failed: check manifest, local resources and port");
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
