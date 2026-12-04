use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use bytes::Bytes;
use futures_util::{stream, StreamExt};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Empty, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::header::{
    HeaderValue, ACCEPT_RANGES, CONNECTION, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, RANGE,
};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde::Serialize;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, watch, Semaphore};

/// 1 MiB chunk size: fast initial playback & seeking while saturating concurrent TCP windows.
pub const CHUNK_SIZE: u64 = 1024 * 1024;
/// Global RAM budget for chunk cache: 64 chunks * 1 MiB = 64 MiB max.
const MAX_CACHE_CHUNKS: usize = 64;
/// Max registered streams retained before evicting oldest entries.
const MAX_STREAMS: usize = 128;
/// Max concurrent upstream chunk fetches across all streams.
const MAX_GLOBAL_UPSTREAM_FETCHES: usize = 16;

type RespBody = UnsyncBoxBody<Bytes, io::Error>;

fn empty_body() -> RespBody {
    Empty::<Bytes>::new()
        .map_err(|never| match never {})
        .boxed_unsync()
}

fn full_body(data: impl Into<Bytes>) -> RespBody {
    Full::new(data.into())
        .map_err(|never| match never {})
        .boxed_unsync()
}

struct StreamEntry {
    urls: Vec<String>,
    headers: Vec<(String, String)>,
    total_size: AtomicU64,
    content_type: RwLock<String>,
    active_url_idx: AtomicUsize,
}

impl StreamEntry {
    fn new(urls: Vec<String>, headers: Vec<(String, String)>) -> Self {
        Self {
            urls,
            headers,
            total_size: AtomicU64::new(0),
            content_type: RwLock::new("application/octet-stream".to_string()),
            active_url_idx: AtomicUsize::new(0),
        }
    }
}

struct StreamRegistry {
    map: HashMap<u64, Arc<StreamEntry>>,
    order: VecDeque<u64>,
}

impl StreamRegistry {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn insert(&mut self, id: u64, entry: Arc<StreamEntry>) {
        self.map.insert(id, entry);
        self.order.push_back(id);
        while self.order.len() > MAX_STREAMS {
            if let Some(old_id) = self.order.pop_front() {
                self.map.remove(&old_id);
            }
        }
    }

    fn get(&self, id: u64) -> Option<Arc<StreamEntry>> {
        self.map.get(&id).cloned()
    }

    fn len(&self) -> usize {
        self.map.len()
    }
}

struct ChunkCache {
    map: HashMap<(u64, u64), Bytes>,
    order: VecDeque<(u64, u64)>,
    max_entries: usize,
}

impl ChunkCache {
    fn new(max_entries: usize) -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            max_entries,
        }
    }

    fn get(&mut self, key: (u64, u64)) -> Option<Bytes> {
        let val = self.map.get(&key).cloned()?;
        if let Some(pos) = self.order.iter().position(|k| *k == key) {
            self.order.remove(pos);
            self.order.push_back(key);
        }
        Some(val)
    }

    fn contains(&self, key: &(u64, u64)) -> bool {
        self.map.contains_key(key)
    }

    fn insert(&mut self, key: (u64, u64), data: Bytes) {
        if self.map.contains_key(&key) {
            if let Some(pos) = self.order.iter().position(|k| *k == key) {
                self.order.remove(pos);
            }
        }
        self.map.insert(key, data);
        self.order.push_back(key);
        while self.order.len() > self.max_entries {
            if let Some(oldest) = self.order.pop_front() {
                self.map.remove(&oldest);
            }
        }
    }
}

type InFlightRx = watch::Receiver<Option<Result<Bytes, String>>>;

#[derive(Serialize)]
pub struct ProxyStats {
    pub port: u16,
    pub concurrency: usize,
    pub active_streams: usize,
    pub bytes_served: u64,
    pub cache_hits: u64,
    pub failovers: u64,
}

struct ProxyState {
    port: u16,
    concurrency: AtomicUsize,
    next_id: AtomicU64,
    streams: RwLock<StreamRegistry>,
    cache: Mutex<ChunkCache>,
    in_flight: Mutex<HashMap<(u64, u64), InFlightRx>>,
    fetch_sem: Semaphore,
    client: reqwest::Client,
    bytes_served: AtomicU64,
    cache_hits: AtomicU64,
    failovers: AtomicU64,
}

pub struct ProxyHandle {
    _runtime: Runtime,
    state: Arc<ProxyState>,
}

impl ProxyHandle {
    pub fn start(concurrency: usize) -> io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .thread_name("pili-core-proxy")
            .build()?;

        let client = reqwest::Client::builder()
            .http1_only()
            .pool_max_idle_per_host(16)
            .connect_timeout(Duration::from_secs(6))
            .build()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;

        let (listener, port) = runtime.block_on(async {
            let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
            let port = listener.local_addr()?.port();
            Ok::<_, io::Error>((listener, port))
        })?;

        let state = Arc::new(ProxyState {
            port,
            concurrency: AtomicUsize::new(concurrency.clamp(1, 8)),
            next_id: AtomicU64::new(1),
            streams: RwLock::new(StreamRegistry::new()),
            cache: Mutex::new(ChunkCache::new(MAX_CACHE_CHUNKS)),
            in_flight: Mutex::new(HashMap::new()),
            fetch_sem: Semaphore::new(MAX_GLOBAL_UPSTREAM_FETCHES),
            client,
            bytes_served: AtomicU64::new(0),
            cache_hits: AtomicU64::new(0),
            failovers: AtomicU64::new(0),
        });

        let accept_state = Arc::clone(&state);
        runtime.spawn(async move {
            loop {
                let Ok((stream, _peer)) = listener.accept().await else {
                    continue;
                };
                let _ = stream.set_nodelay(true);
                let io = TokioIo::new(stream);
                let conn_state = Arc::clone(&accept_state);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let req_state = Arc::clone(&conn_state);
                        async move {
                            Ok::<Response<RespBody>, Infallible>(
                                handle_request(req_state, req).await,
                            )
                        }
                    });
                    let _ = http1::Builder::new()
                        .keep_alive(true)
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });

        Ok(Self {
            _runtime: runtime,
            state,
        })
    }

    pub fn port(&self) -> u16 {
        self.state.port
    }

    pub fn set_concurrency(&self, concurrency: usize) {
        self.state
            .concurrency
            .store(concurrency.clamp(1, 8), Ordering::Relaxed);
    }

    pub fn register_stream(&self, urls: Vec<String>, headers: Vec<(String, String)>) -> u64 {
        let mut deduped = Vec::new();
        for u in urls {
            let trimmed = u.trim();
            if (trimmed.starts_with("http://") || trimmed.starts_with("https://"))
                && !deduped.iter().any(|existing: &String| existing == trimmed)
            {
                deduped.push(trimmed.to_string());
            }
        }
        if deduped.is_empty() {
            return 0;
        }
        let id = self.state.next_id.fetch_add(1, Ordering::Relaxed);
        let entry = Arc::new(StreamEntry::new(deduped, headers));
        if let Ok(mut reg) = self.state.streams.write() {
            reg.insert(id, entry);
        }
        id
    }

    pub fn stats(&self) -> ProxyStats {
        let active_streams = self.state.streams.read().map(|r| r.len()).unwrap_or(0);
        ProxyStats {
            port: self.state.port,
            concurrency: self.state.concurrency.load(Ordering::Relaxed),
            active_streams,
            bytes_served: self.state.bytes_served.load(Ordering::Relaxed),
            cache_hits: self.state.cache_hits.load(Ordering::Relaxed),
            failovers: self.state.failovers.load(Ordering::Relaxed),
        }
    }

    pub fn stats_json(&self) -> String {
        serde_json::to_string(&self.stats()).unwrap_or_else(|_| "{}".to_string())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParsedRange {
    FromTo(u64, u64),
    From(u64),
    Suffix(u64),
}

fn parse_range_header(val: &str) -> Option<ParsedRange> {
    let val = val.trim();
    let rest = val.strip_prefix("bytes=")?;
    let first_spec = rest.split(',').next()?.trim();
    let (start_s, end_s) = first_spec.split_once('-')?;
    if start_s.is_empty() {
        let suffix: u64 = end_s.trim().parse().ok()?;
        if suffix == 0 {
            return None;
        }
        Some(ParsedRange::Suffix(suffix))
    } else if end_s.is_empty() {
        let start: u64 = start_s.trim().parse().ok()?;
        Some(ParsedRange::From(start))
    } else {
        let start: u64 = start_s.trim().parse().ok()?;
        let end: u64 = end_s.trim().parse().ok()?;
        if end < start {
            return None;
        }
        Some(ParsedRange::FromTo(start, end))
    }
}

fn parse_content_range_total(val: &str) -> Option<u64> {
    let (_, total_s) = val.rsplit_once('/')?;
    let total_s = total_s.trim();
    if total_s == "*" {
        return None;
    }
    total_s.parse::<u64>().ok()
}

fn build_upstream_headers(entry: &StreamEntry) -> reqwest::header::HeaderMap {
    let mut map = reqwest::header::HeaderMap::new();
    for (k, v) in &entry.headers {
        if let (Ok(name), Ok(value)) = (
            reqwest::header::HeaderName::from_bytes(k.as_bytes()),
            reqwest::header::HeaderValue::from_str(v),
        ) {
            map.insert(name, value);
        }
    }
    map
}

/// Spawn or join an upstream chunk fetch, storing the resulting Bytes in the LRU cache.
fn spawn_or_join_chunk(
    state: Arc<ProxyState>,
    stream_id: u64,
    entry: Arc<StreamEntry>,
    chunk_idx: u64,
) -> Option<InFlightRx> {
    let key = (stream_id, chunk_idx);
    {
        if let Ok(cache) = state.cache.lock() {
            if cache.contains(&key) {
                return None;
            }
        }
    }
    {
        let mut inflight = state.in_flight.lock().unwrap();
        if let Some(rx) = inflight.get(&key) {
            return Some(rx.clone());
        }
        let (tx, rx) = watch::channel(None);
        inflight.insert(key, rx.clone());

        let state_bg = Arc::clone(&state);
        tokio::spawn(async move {
            let res = fetch_chunk_with_failover(&state_bg, stream_id, &entry, chunk_idx).await;
            if let Ok(ref data) = res {
                if !data.is_empty() {
                    if let Ok(mut cache) = state_bg.cache.lock() {
                        cache.insert(key, data.clone());
                    }
                }
            }
            if let Ok(mut map) = state_bg.in_flight.lock() {
                map.remove(&key);
            }
            let _ = tx.send(Some(res));
        });

        Some(rx)
    }
}

async fn get_or_fetch_chunk(
    state: &Arc<ProxyState>,
    stream_id: u64,
    entry: &Arc<StreamEntry>,
    chunk_idx: u64,
) -> Result<Bytes, String> {
    let key = (stream_id, chunk_idx);
    if let Ok(mut cache) = state.cache.lock() {
        if let Some(hit) = cache.get(key) {
            state.cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(hit);
        }
    }

    let rx_opt = spawn_or_join_chunk(Arc::clone(state), stream_id, Arc::clone(entry), chunk_idx);
    match rx_opt {
        None => {
            if let Ok(mut cache) = state.cache.lock() {
                if let Some(hit) = cache.get(key) {
                    state.cache_hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(hit);
                }
            }
            fetch_chunk_with_failover(state, stream_id, entry, chunk_idx).await
        }
        Some(mut rx) => loop {
            if let Some(res) = rx.borrow().clone() {
                return res;
            }
            if rx.changed().await.is_err() {
                if let Ok(mut cache) = state.cache.lock() {
                    if let Some(hit) = cache.get(key) {
                        return Ok(hit);
                    }
                }
                return Err("in-flight chunk fetch cancelled".to_string());
            }
        },
    }
}

async fn fetch_chunk_with_failover(
    state: &Arc<ProxyState>,
    stream_id: u64,
    entry: &Arc<StreamEntry>,
    chunk_idx: u64,
) -> Result<Bytes, String> {
    let _permit = state
        .fetch_sem
        .acquire()
        .await
        .map_err(|_| "proxy semaphore closed".to_string())?;

    let start = chunk_idx * CHUNK_SIZE;
    let known_total = entry.total_size.load(Ordering::Acquire);
    if known_total > 0 && start >= known_total {
        return Ok(Bytes::new());
    }
    let end = if known_total > 0 {
        (start + CHUNK_SIZE - 1).min(known_total - 1)
    } else {
        start + CHUNK_SIZE - 1
    };

    let url_count = entry.urls.len();
    let base_idx = entry.active_url_idx.load(Ordering::Relaxed) % url_count;
    let base_headers = build_upstream_headers(entry);
    let mut last_err = String::from("no candidate CDN URLs");

    for attempt in 0..url_count {
        let url_idx = (base_idx + attempt) % url_count;
        let url = &entry.urls[url_idx];
        let range_val = format!("bytes={start}-{end}");

        let req_fut = state
            .client
            .get(url)
            .headers(base_headers.clone())
            .header(reqwest::header::RANGE, &range_val)
            .send();

        let resp = match tokio::time::timeout(Duration::from_secs(8), req_fut).await {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => {
                last_err = format!("CDN[{url_idx}] request error: {e}");
                state.failovers.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            Err(_) => {
                last_err = format!("CDN[{url_idx}] response timeout");
                state.failovers.fetch_add(1, Ordering::Relaxed);
                continue;
            }
        };

        let status = resp.status();
        if status == reqwest::StatusCode::PARTIAL_CONTENT {
            let cr_total = resp
                .headers()
                .get(reqwest::header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(parse_content_range_total);

            if let Some(total) = cr_total {
                if known_total > 0 && total != known_total {
                    last_err = format!(
                        "CDN[{url_idx}] total size mismatch: got {total}, expected {known_total}"
                    );
                    state.failovers.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                if known_total == 0 && total > 0 {
                    entry.total_size.store(total, Ordering::Release);
                }
            }

            if let Some(ct) = resp
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
            {
                if let Ok(mut w) = entry.content_type.write() {
                    *w = ct.to_string();
                }
            }

            match tokio::time::timeout(Duration::from_secs(15), resp.bytes()).await {
                Ok(Ok(data)) => {
                    if attempt > 0 {
                        entry.active_url_idx.store(url_idx, Ordering::Relaxed);
                    }
                    return Ok(data);
                }
                Ok(Err(e)) => {
                    last_err = format!("CDN[{url_idx}] body read error: {e}");
                    state.failovers.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                Err(_) => {
                    last_err = format!("CDN[{url_idx}] body read timeout");
                    state.failovers.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
            }
        } else if status == reqwest::StatusCode::OK && start == 0 {
            if let Some(ct) = resp
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
            {
                if let Ok(mut w) = entry.content_type.write() {
                    *w = ct.to_string();
                }
            }
            // Only buffer full 200 OK response if content-length is reasonably small (<= 8 MiB);
            // otherwise let direct passthrough handle non-Range servers.
            let cl = resp.content_length().unwrap_or(u64::MAX);
            if cl <= CHUNK_SIZE * 8 {
                if let Ok(Ok(data)) =
                    tokio::time::timeout(Duration::from_secs(15), resp.bytes()).await
                {
                    let total = data.len() as u64;
                    entry.total_size.store(total, Ordering::Release);
                    let first_end = (CHUNK_SIZE as usize).min(data.len());
                    if data.len() > CHUNK_SIZE as usize {
                        if let Ok(mut cache) = state.cache.lock() {
                            let mut idx = 1u64;
                            let mut pos = CHUNK_SIZE as usize;
                            while pos < data.len() {
                                let next = (pos + CHUNK_SIZE as usize).min(data.len());
                                cache.insert((stream_id, idx), data.slice(pos..next));
                                pos = next;
                                idx += 1;
                            }
                        }
                    }
                    return Ok(data.slice(0..first_end));
                }
            }
            return Err("upstream does not support byte ranges".to_string());
        } else if status == reqwest::StatusCode::RANGE_NOT_SATISFIABLE {
            if let Some(total) = resp
                .headers()
                .get(reqwest::header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(parse_content_range_total)
            {
                entry.total_size.store(total, Ordering::Release);
                if start >= total {
                    return Ok(Bytes::new());
                }
            }
            last_err = format!("CDN[{url_idx}] returned 416");
            state.failovers.fetch_add(1, Ordering::Relaxed);
            continue;
        } else {
            last_err = format!("CDN[{url_idx}] HTTP status {status}");
            state.failovers.fetch_add(1, Ordering::Relaxed);
            continue;
        }
    }

    Err(last_err)
}

async fn direct_passthrough(
    state: &Arc<ProxyState>,
    entry: &Arc<StreamEntry>,
    req_range: Option<String>,
    is_head: bool,
) -> Response<RespBody> {
    let base_headers = build_upstream_headers(entry);
    let url_count = entry.urls.len();
    let base_idx = entry.active_url_idx.load(Ordering::Relaxed) % url_count;

    for attempt in 0..url_count {
        let url_idx = (base_idx + attempt) % url_count;
        let url = &entry.urls[url_idx];
        let mut builder = if is_head {
            state.client.head(url)
        } else {
            state.client.get(url)
        };
        builder = builder.headers(base_headers.clone());
        if let Some(ref r) = req_range {
            builder = builder.header(reqwest::header::RANGE, r);
        }
        if let Ok(Ok(resp)) = tokio::time::timeout(Duration::from_secs(10), builder.send()).await {
            if resp.status().is_success() {
                let mut out = Response::builder().status(resp.status().as_u16());
                for h in [
                    reqwest::header::CONTENT_TYPE,
                    reqwest::header::CONTENT_LENGTH,
                    reqwest::header::CONTENT_RANGE,
                    reqwest::header::ACCEPT_RANGES,
                ] {
                    if let Some(v) = resp.headers().get(&h) {
                        if let Ok(hv) = HeaderValue::from_bytes(v.as_bytes()) {
                            out = out.header(h.as_str(), hv);
                        }
                    }
                }
                if is_head {
                    return out.body(empty_body()).unwrap();
                }
                let bytes_counter = Arc::clone(state);
                let stream = resp.bytes_stream().map(move |item| match item {
                    Ok(chunk) => {
                        bytes_counter
                            .bytes_served
                            .fetch_add(chunk.len() as u64, Ordering::Relaxed);
                        Ok(Frame::data(chunk))
                    }
                    Err(e) => Err(io::Error::new(io::ErrorKind::Other, e)),
                });
                let body = StreamBody::new(Box::pin(stream)).boxed_unsync();
                return out.body(body).unwrap();
            }
        }
        state.failovers.fetch_add(1, Ordering::Relaxed);
    }

    Response::builder()
        .status(StatusCode::BAD_GATEWAY)
        .body(full_body("all upstream CDNs failed"))
        .unwrap()
}

async fn handle_request(state: Arc<ProxyState>, req: Request<Incoming>) -> Response<RespBody> {
    let path = req.uri().path();
    if path == "/health" {
        let active_streams = state.streams.read().map(|r| r.len()).unwrap_or(0);
        let payload = serde_json::to_string(&ProxyStats {
            port: state.port,
            concurrency: state.concurrency.load(Ordering::Relaxed),
            active_streams,
            bytes_served: state.bytes_served.load(Ordering::Relaxed),
            cache_hits: state.cache_hits.load(Ordering::Relaxed),
            failovers: state.failovers.load(Ordering::Relaxed),
        })
        .unwrap_or_else(|_| "{}".to_string());
        return Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/json")
            .body(full_body(payload))
            .unwrap();
    }

    let is_head = *req.method() == Method::HEAD;
    if !is_head && *req.method() != Method::GET {
        return Response::builder()
            .status(StatusCode::METHOD_NOT_ALLOWED)
            .body(empty_body())
            .unwrap();
    }

    let stream_id = match path.strip_prefix("/stream/").and_then(|s| s.parse::<u64>().ok()) {
        Some(id) => id,
        None => {
            return Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(full_body("stream not found"))
                .unwrap();
        }
    };

    let entry = match state.streams.read().ok().and_then(|r| r.get(stream_id)) {
        Some(e) => e,
        None => {
            return Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(full_body("unknown stream id"))
                .unwrap();
        }
    };

    let raw_range = req
        .headers()
        .get(RANGE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let parsed_range = raw_range.as_deref().and_then(parse_range_header);

    // Ensure total_size is known by fetching chunk 0 (1 MiB) once — warms ftyp/moov/sidx simultaneously.
    if entry.total_size.load(Ordering::Acquire) == 0 {
        if get_or_fetch_chunk(&state, stream_id, &entry, 0).await.is_err()
            || entry.total_size.load(Ordering::Acquire) == 0
        {
            return direct_passthrough(&state, &entry, raw_range, is_head).await;
        }
    }

    let total_size = entry.total_size.load(Ordering::Acquire);
    if total_size == 0 {
        return direct_passthrough(&state, &entry, raw_range, is_head).await;
    }

    let (req_start, req_end, is_partial) = match parsed_range {
        None => (0, total_size - 1, false),
        Some(ParsedRange::From(start)) => {
            if start >= total_size {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(CONTENT_RANGE, format!("bytes */{total_size}"))
                    .body(empty_body())
                    .unwrap();
            }
            (start, total_size - 1, true)
        }
        Some(ParsedRange::FromTo(start, end)) => {
            if start >= total_size {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(CONTENT_RANGE, format!("bytes */{total_size}"))
                    .body(empty_body())
                    .unwrap();
            }
            (start, end.min(total_size - 1), true)
        }
        Some(ParsedRange::Suffix(suffix)) => {
            let start = total_size.saturating_sub(suffix);
            (start, total_size - 1, true)
        }
    };

    let content_len = req_end - req_start + 1;
    let content_type = entry
        .content_type
        .read()
        .map(|s| s.clone())
        .unwrap_or_else(|_| "application/octet-stream".to_string());

    let mut resp_builder = Response::builder()
        .status(if is_partial {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        })
        .header(ACCEPT_RANGES, "bytes")
        .header(CONTENT_TYPE, content_type)
        .header(CONTENT_LENGTH, content_len.to_string())
        .header(CONNECTION, "keep-alive");

    if is_partial {
        resp_builder = resp_builder.header(
            CONTENT_RANGE,
            format!("bytes {req_start}-{req_end}/{total_size}"),
        );
    }

    if is_head {
        return resp_builder.body(empty_body()).unwrap();
    }

    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, io::Error>>(2);
    let stream_state = Arc::clone(&state);
    let stream_entry = Arc::clone(&entry);

    tokio::spawn(async move {
        let mut cursor = req_start;
        let last_chunk = req_end / CHUNK_SIZE;

        while cursor <= req_end {
            let chunk_idx = cursor / CHUNK_SIZE;
            let prefetch_n = stream_state.concurrency.load(Ordering::Relaxed).clamp(1, 8) as u64;
            let prefetch_end = (chunk_idx + prefetch_n).min(last_chunk);

            // Launch concurrent prefetch tasks across the sliding window
            for idx in chunk_idx..=prefetch_end {
                let _ = spawn_or_join_chunk(
                    Arc::clone(&stream_state),
                    stream_id,
                    Arc::clone(&stream_entry),
                    idx,
                );
            }

            let chunk_data =
                match get_or_fetch_chunk(&stream_state, stream_id, &stream_entry, chunk_idx).await {
                    Ok(d) => d,
                    Err(e) => {
                        let _ = tx.send(Err(io::Error::new(io::ErrorKind::Other, e))).await;
                        return;
                    }
                };

            let chunk_start = chunk_idx * CHUNK_SIZE;
            let slice_start = (cursor - chunk_start) as usize;
            if slice_start >= chunk_data.len() {
                break;
            }
            let remaining = (req_end - cursor + 1) as usize;
            let slice_end = (slice_start + remaining).min(chunk_data.len());
            let slice = chunk_data.slice(slice_start..slice_end);
            let sent_len = slice.len() as u64;

            if tx.send(Ok(Frame::data(slice))).await.is_err() {
                // Client (libmpv) disconnected / sought elsewhere — stop immediately.
                return;
            }
            stream_state
                .bytes_served
                .fetch_add(sent_len, Ordering::Relaxed);
            cursor += sent_len;
        }
    });

    let body_stream = Box::pin(stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    }));
    let body = StreamBody::new(body_stream).boxed_unsync();
    resp_builder.body(body).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;

    async fn spawn_mock_cdn(data: Arc<Vec<u8>>, always_fail: bool) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let io = TokioIo::new(stream);
                let payload = Arc::clone(&data);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let payload = Arc::clone(&payload);
                        async move {
                            if always_fail {
                                return Ok::<Response<RespBody>, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::SERVICE_UNAVAILABLE)
                                        .body(full_body("cdn down"))
                                        .unwrap(),
                                );
                            }
                            let total = payload.len() as u64;
                            let range_hdr = req
                                .headers()
                                .get(RANGE)
                                .and_then(|v| v.to_str().ok())
                                .and_then(parse_range_header);
                            let (start, end, partial) = match range_hdr {
                                Some(ParsedRange::FromTo(s, e)) => (s, e.min(total - 1), true),
                                Some(ParsedRange::From(s)) => (s, total - 1, true),
                                Some(ParsedRange::Suffix(n)) => {
                                    (total.saturating_sub(n), total - 1, true)
                                }
                                None => (0, total - 1, false),
                            };
                            let slice = Bytes::copy_from_slice(
                                &payload[start as usize..=end as usize],
                            );
                            let mut b = Response::builder()
                                .status(if partial {
                                    StatusCode::PARTIAL_CONTENT
                                } else {
                                    StatusCode::OK
                                })
                                .header(ACCEPT_RANGES, "bytes")
                                .header(CONTENT_TYPE, "video/mp4")
                                .header(CONTENT_LENGTH, slice.len().to_string());
                            if partial {
                                b = b.header(
                                    CONTENT_RANGE,
                                    format!("bytes {start}-{end}/{total}"),
                                );
                            }
                            Ok(b.body(full_body(slice)).unwrap())
                        }
                    });
                    let _ = http1::Builder::new().serve_connection(io, svc).await;
                });
            }
        });
        port
    }

    fn make_pattern_bytes(len: usize) -> Vec<u8> {
        (0..len).map(|i| ((i * 31 + 17) % 251) as u8).collect()
    }

    #[test]
    fn test_range_206_and_full_body_integrity() {
        let data = Arc::new(make_pattern_bytes(3 * 1024 * 1024 + 321_000)); // ~3.3 MiB
        let test_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let cdn_port = test_rt.block_on(spawn_mock_cdn(Arc::clone(&data), false));

        let handle = ProxyHandle::start(4).unwrap();
        let id = handle.register_stream(
            vec![format!("http://127.0.0.1:{cdn_port}/video.m4s")],
            vec![("Referer".into(), "https://www.bilibili.com/".into())],
        );
        assert!(id > 0);

        let proxy_url = format!("http://127.0.0.1:{}/stream/{id}", handle.port());
        test_rt.block_on(async {
            let client = reqwest::Client::new();

            // 1. Full GET
            let full = client.get(&proxy_url).send().await.unwrap();
            assert_eq!(full.status(), reqwest::StatusCode::OK);
            let full_bytes = full.bytes().await.unwrap();
            assert_eq!(full_bytes.as_ref(), data.as_slice());

            // 2. Cross-chunk Range GET (spanning chunk 0 -> chunk 2)
            let r_start = 500_000usize;
            let r_end = 2_300_000usize;
            let partial = client
                .get(&proxy_url)
                .header(reqwest::header::RANGE, format!("bytes={r_start}-{r_end}"))
                .send()
                .await
                .unwrap();
            assert_eq!(partial.status(), reqwest::StatusCode::PARTIAL_CONTENT);
            let partial_bytes = partial.bytes().await.unwrap();
            assert_eq!(partial_bytes.as_ref(), &data[r_start..=r_end]);
        });

        // Second request should have hit LRU cache
        assert!(handle.stats().cache_hits >= 1);
        drop(test_rt);
        drop(handle);
    }

    #[test]
    fn test_multi_cdn_failover() {
        let data = Arc::new(make_pattern_bytes(2 * 1024 * 1024 + 50_000));
        let test_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (bad_port, good_port) = test_rt.block_on(async {
            let bad = spawn_mock_cdn(Arc::clone(&data), true).await;
            let good = spawn_mock_cdn(Arc::clone(&data), false).await;
            (bad, good)
        });

        let handle = ProxyHandle::start(4).unwrap();
        let id = handle.register_stream(
            vec![
                format!("http://127.0.0.1:{bad_port}/video.m4s"),
                format!("http://127.0.0.1:{good_port}/video.m4s"),
            ],
            vec![],
        );

        let proxy_url = format!("http://127.0.0.1:{}/stream/{id}", handle.port());
        test_rt.block_on(async {
            let client = reqwest::Client::new();
            let resp = client.get(&proxy_url).send().await.unwrap();
            assert_eq!(resp.status(), reqwest::StatusCode::OK);
            let body = resp.bytes().await.unwrap();
            assert_eq!(body.as_ref(), data.as_slice());
        });
        assert!(handle.stats().failovers >= 1);
        drop(test_rt);
        drop(handle);
    }

    #[test]
    fn test_ffi_exports() {
        let port = crate::pili_core_start_proxy(4);
        assert!(port > 0);
        crate::pili_core_set_concurrency(6);
        let urls = CString::new(r#"["https://example.com/a.m4s","https://example.org/b.m4s"]"#)
            .unwrap();
        let hdrs = CString::new(r#"{"Referer":"https://www.bilibili.com/"}"#).unwrap();
        let id = unsafe { crate::pili_core_register_stream(urls.as_ptr(), hdrs.as_ptr()) };
        assert!(id > 0);
        let mut buf = vec![0u8; 512];
        let n = unsafe { crate::pili_core_get_stats(buf.as_mut_ptr(), buf.len()) };
        assert!(n > 0);
        let json_str = std::str::from_utf8(&buf[..n]).unwrap();
        assert!(json_str.contains("\"concurrency\":6"));
    }
}
