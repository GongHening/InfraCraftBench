// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! wren-worker: tokenizer/packer node of the Wren training data service.
//!
//! Usage:
//!   wren-worker --listen 0.0.0.0:7410 --advertise http://HOST:7410 --node-id data-0 \
//!               --dataset /datasets/wren-corpus-v1 --coordinator http://COORD:7400 \
//!               --state-dir /data/wren/worker [--threads 4]

mod coord;
mod http;
mod json;
mod metrics;
mod normalize;
mod packer;
mod sha256;
mod shard;
mod stream;
mod tokenizer;

use http::{Request, Response};
use std::fs;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

pub struct Config {
    listen: String,
    advertise: String,
    node_id: String,
    dataset: PathBuf,
    coordinator: String,
    state_dir: PathBuf,
    threads: usize,
    sources: Vec<String>,
    vocab_sha256: String,
}

struct Service {
    config: Arc<Config>,
    normalizer: Arc<normalize::Normalizer>,
    vocab: Arc<tokenizer::Vocab>,
    streams: Arc<stream::Streams>,
    metrics: Arc<metrics::Metrics>,
}

fn usage(message: &str) -> ! {
    eprintln!("wren-worker: {}", message);
    eprintln!("usage: wren-worker --listen ADDR --advertise URL --node-id ID --dataset DIR --coordinator URL --state-dir DIR [--threads N]");
    std::process::exit(2);
}

fn parse_args() -> (String, String, String, PathBuf, String, PathBuf, usize) {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut listen = "0.0.0.0:7410".to_string();
    let mut advertise = String::new();
    let mut node_id = String::new();
    let mut dataset = PathBuf::from("/datasets/wren-corpus-v1");
    let mut coordinator = String::new();
    let mut state_dir = PathBuf::from("/data/wren/worker");
    let mut threads = 4usize;
    let mut i = 0;
    while i < args.len() {
        let value = args.get(i + 1).cloned().unwrap_or_else(|| usage(&format!("missing value for {}", args[i])));
        match args[i].as_str() {
            "--listen" => listen = value,
            "--advertise" => advertise = value,
            "--node-id" => node_id = value,
            "--dataset" => dataset = PathBuf::from(value),
            "--coordinator" => coordinator = value,
            "--state-dir" => state_dir = PathBuf::from(value),
            "--threads" => threads = value.parse().unwrap_or_else(|_| usage("--threads must be a number")),
            other => usage(&format!("unknown option {}", other)),
        }
        i += 2;
    }
    if node_id.is_empty() || coordinator.is_empty() {
        usage("--node-id and --coordinator are required");
    }
    if advertise.is_empty() {
        advertise = format!("http://{}", listen);
    }
    (listen, advertise, node_id, dataset, coordinator, state_dir, threads)
}

/// Reads the source list and vocabulary location from dataset.json.
fn load_manifest(dataset: &PathBuf) -> Result<(Vec<String>, PathBuf, String), String> {
    let text = fs::read_to_string(dataset.join("dataset.json")).map_err(|e| format!("dataset.json: {}", e))?;
    let manifest = json::parse(&text)?;
    if manifest.get("format").and_then(|v| v.as_str()) != Some("wren-corpus-v1") {
        return Err("unsupported dataset format".to_string());
    }
    let tokenizer = manifest.get("tokenizer").ok_or("manifest has no tokenizer section")?;
    let vocab = tokenizer.get("vocab").and_then(|v| v.as_str()).ok_or("manifest has no vocabulary path")?;
    let digest = tokenizer.get("vocab_sha256").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let mut sources = Vec::new();
    for source in manifest.get("sources").and_then(|v| v.as_array()).ok_or("manifest has no sources")? {
        sources.push(source.get("name").and_then(|v| v.as_str()).ok_or("source without name")?.to_string());
    }
    Ok((sources, dataset.join(vocab), digest))
}

fn tokenize(service: &Service, request: &Request) -> Response {
    let text = service.normalizer.normalize(&request.body);
    let tokens: Vec<String> = service.vocab.encode(text.as_bytes()).iter().map(|t| t.to_string()).collect();
    Response::json(
        200,
        format!("{{\"tokens\":[{}],\"vocab_sha256\":{}}}", tokens.join(","), json::quote(&service.config.vocab_sha256)),
    )
}

fn stream_samples(service: &Service, request: &Request) -> Response {
    let source = match request.param("source").and_then(|name| service.config.sources.iter().position(|s| s == name)) {
        Some(index) => index,
        None => return Response::error(404, "UNKNOWN_SOURCE", "unknown source"),
    };
    let max = request.param("max").and_then(|v| v.parse::<usize>().ok()).unwrap_or(64).min(256);
    let samples = service.streams.pop(source, max, Duration::from_millis(500));
    service.metrics.served(source, samples.len());
    Response::binary(200, "application/x-wren-samples", stream::encode_v1(&samples))
}

fn route(service: &Service, request: &Request) -> Response {
    let response = match (request.method.as_str(), request.path.as_str()) {
        ("GET", "/healthz") => Response::text(200, "ok\n"),
        ("GET", "/metrics") => Response::text(200, &service.metrics.render()),
        ("POST", "/v1/tokenize") => tokenize(service, request),
        ("GET", "/v1/stream") => stream_samples(service, request),
        (_, "/healthz") | (_, "/metrics") | (_, "/v1/tokenize") | (_, "/v1/stream") => {
            Response::error(405, "METHOD_NOT_ALLOWED", "method not allowed")
        }
        _ => Response::error(404, "NOT_FOUND", "no such endpoint"),
    };
    service.metrics.request(response.status);
    response
}

fn main() {
    let (listen, advertise, node_id, dataset, coordinator, state_dir, threads) = parse_args();
    let (sources, vocab_path, vocab_sha256) = match load_manifest(&dataset) {
        Ok(found) => found,
        Err(error) => {
            eprintln!("wren-worker: {}", error);
            std::process::exit(1);
        }
    };
    let vocab = match fs::read_to_string(&vocab_path).map_err(|e| e.to_string()).and_then(|t| tokenizer::Vocab::parse(&t)) {
        Ok(vocab) => Arc::new(vocab),
        Err(error) => {
            eprintln!("wren-worker: vocabulary {}: {}", vocab_path.display(), error);
            std::process::exit(1);
        }
    };
    if let Err(error) = fs::create_dir_all(&state_dir) {
        eprintln!("wren-worker: state dir {}: {}", state_dir.display(), error);
        std::process::exit(1);
    }
    let config = Arc::new(Config {
        listen,
        advertise,
        node_id,
        dataset,
        coordinator,
        state_dir,
        threads,
        sources: sources.clone(),
        vocab_sha256,
    });
    let normalizer = Arc::new(normalize::Normalizer::builtin());
    let packer = Arc::new(packer::Packer::new(
        Arc::clone(&normalizer),
        Arc::clone(&vocab),
        config.threads,
        Some(config.state_dir.join("cache")),
        config.vocab_sha256.clone(),
    ));
    let streams = Arc::new(stream::Streams::new(sources.len()));
    let metrics = Arc::new(metrics::Metrics::new(sources));
    let listener = match TcpListener::bind(&config.listen) {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("wren-worker: cannot listen on {}: {}", config.listen, error);
            std::process::exit(1);
        }
    };
    {
        let (config, packer, streams, metrics) =
            (Arc::clone(&config), Arc::clone(&packer), Arc::clone(&streams), Arc::clone(&metrics));
        thread::spawn(move || coord::run(config, packer, streams, metrics));
    }
    eprintln!("wren-worker {} listening on {}", config.node_id, config.listen);
    let service = Service { config, normalizer, vocab, streams, metrics };
    http::serve(listener, Arc::new(move |request: &Request| route(&service, request)));
}
