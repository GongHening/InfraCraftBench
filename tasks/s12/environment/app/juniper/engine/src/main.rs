// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! juniper-engine: serves sim-7b-v1 and its adapters on one SimAccel device.
//!
//! The scheduler thread owns the device; one thread per connection speaks HTTP with the router.

mod adapters;
mod config;
mod device;
mod http;
mod json;
mod metrics;
mod registry;
mod scheduler;
mod server;
mod usage;

use std::net::TcpListener;
use std::process;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;

fn main() {
    let config = match config::Config::from_env() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("juniper-engine: configuration: {}", error);
            process::exit(2);
        }
    };
    let shared = Arc::new(scheduler::Shared::new(&config));
    let (jobs, queue) = mpsc::channel::<scheduler::Job>();
    let (ready_tx, ready_rx) = mpsc::channel::<Result<(), String>>();
    {
        let shared = shared.clone();
        let config = config.clone();
        thread::Builder::new()
            .name("scheduler".to_string())
            .spawn(move || scheduler::run(config, shared, queue, ready_tx))
            .expect("spawning the scheduler thread");
    }
    match ready_rx.recv() {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            eprintln!("juniper-engine: device initialisation failed: {}", error);
            process::exit(3);
        }
        Err(_) => {
            eprintln!("juniper-engine: scheduler stopped during start-up");
            process::exit(3);
        }
    }
    let listener = match TcpListener::bind(&config.listen) {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("juniper-engine: cannot listen on {}: {}", config.listen, error);
            process::exit(2);
        }
    };
    eprintln!("juniper-engine: node {} listening on {}", config.node, config.listen);
    for connection in listener.incoming() {
        match connection {
            Ok(stream) => {
                let jobs = jobs.clone();
                let shared = shared.clone();
                thread::spawn(move || {
                    if let Err(error) = server::serve(stream, jobs, shared) {
                        eprintln!("juniper-engine: connection: {}", error);
                    }
                });
            }
            Err(error) => eprintln!("juniper-engine: accept: {}", error),
        }
    }
}
