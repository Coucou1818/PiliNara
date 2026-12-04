use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, Semaphore};

fn default_probe_concurrency() -> usize {
    6
}
fn default_max_bytes() -> u64 {
    2 * 1024 * 1024
}
fn default_timeout_ms() -> u64 {
    5000
}

#[derive(Debug, Clone, Deserialize)]
pub struct ProbeTarget {
    pub id: String,
    pub url: String,
}

#[derive(Debug, Deserialize)]
pub struct ProbeRequest {
    pub targets: Vec<ProbeTarget>,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(default = "default_probe_concurrency")]
    pub concurrency: usize,
    #[serde(default = "default_max_bytes")]
    pub max_bytes: u64,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProbeItemResult {
    pub id: String,
    pub ok: bool,
    pub ttfb_ms: u64,
    pub speed_mbps: f64,
    pub bytes: u64,
    pub status: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ProbePollResponse {
    pub done: bool,
    pub completed: usize,
    pub total: usize,
    pub results: Vec<ProbeItemResult>,
}

struct ProbeJob {
    total: usize,
    completed: AtomicUsize,
    done: AtomicBool,
    cancelled: AtomicBool,
    cancel_notify: Notify,
    results: Mutex<Vec<ProbeItemResult>>,
}

struct ProbeRegistry {
    next_id: AtomicU64,
    jobs: Mutex<HashMap<u64, Arc<ProbeJob>>>,
    client: reqwest::Client,
}

impl ProbeRegistry {
    fn new() -> Self {
        let client = reqwest::Client::builder()
            .http1_only()
            .pool_max_idle_per_host(4)
            .connect_timeout(Duration::from_secs(5))
            .build()
            .expect("failed to build cdn probe reqwest client");
        Self {
            next_id: AtomicU64::new(1),
            jobs: Mutex::new(HashMap::new()),
            client,
        }
    }
}

static PROBE_REGISTRY: OnceLock<ProbeRegistry> = OnceLock::new();

fn registry() -> &'static ProbeRegistry {
    PROBE_REGISTRY.get_or_init(ProbeRegistry::new)
}

pub fn start_probe(rt: &tokio::runtime::Runtime, req: ProbeRequest) -> u64 {
    if req.targets.is_empty() {
        return 0;
    }
    let reg = registry();
    let job_id = reg.next_id.fetch_add(1, Ordering::Relaxed);
    let total = req.targets.len();
    let job = Arc::new(ProbeJob {
        total,
        completed: AtomicUsize::new(0),
        done: AtomicBool::new(false),
        cancelled: AtomicBool::new(false),
        cancel_notify: Notify::new(),
        results: Mutex::new(Vec::with_capacity(total)),
    });
    if let Ok(mut map) = reg.jobs.lock() {
        map.insert(job_id, Arc::clone(&job));
    }

    let client = reg.client.clone();
    let concurrency = req.concurrency.clamp(1, 12);
    let max_bytes = req.max_bytes.clamp(64 * 1024, 8 * 1024 * 1024);
    let timeout_ms = req.timeout_ms.clamp(1000, 15_000);

    let mut hdr_map = reqwest::header::HeaderMap::new();
    for (k, v) in req.headers {
        if let (Ok(name), Ok(val)) = (
            reqwest::header::HeaderName::from_bytes(k.as_bytes()),
            reqwest::header::HeaderValue::from_str(&v),
        ) {
            hdr_map.insert(name, val);
        }
    }
    let hdr_arc = Arc::new(hdr_map);

    rt.spawn(async move {
        let sem = Arc::new(Semaphore::new(concurrency));
        let mut handles = Vec::with_capacity(req.targets.len());

        for target in req.targets {
            let sem = Arc::clone(&sem);
            let job = Arc::clone(&job);
            let client = client.clone();
            let headers = Arc::clone(&hdr_arc);
            handles.push(tokio::spawn(async move {
                let permit = tokio::select! {
                    _ = job.cancel_notify.notified() => return,
                    p = sem.acquire_owned() => match p {
                        Ok(p) => p,
                        Err(_) => return,
                    }
                };
                if job.cancelled.load(Ordering::Acquire) {
                    return;
                }
                let res = probe_one(&client, &job, &target, &headers, max_bytes, timeout_ms).await;
                drop(permit);
                if !job.cancelled.load(Ordering::Acquire) {
                    if let Ok(mut guard) = job.results.lock() {
                        guard.push(res);
                    }
                    job.completed.fetch_add(1, Ordering::Relaxed);
                }
            }));
        }

        for h in handles {
            let _ = h.await;
        }
        job.done.store(true, Ordering::Release);
    });

    job_id
}

async fn probe_one(
    client: &reqwest::Client,
    job: &Arc<ProbeJob>,
    target: &ProbeTarget,
    headers: &reqwest::header::HeaderMap,
    max_bytes: u64,
    timeout_ms: u64,
) -> ProbeItemResult {
    let req_start = Instant::now();
    let deadline = req_start + Duration::from_millis(timeout_ms);
    let range_hdr = format!("bytes=0-{}", max_bytes.saturating_sub(1));

    let send_fut = client
        .get(&target.url)
        .headers(headers.clone())
        .header(reqwest::header::RANGE, &range_hdr)
        .send();

    let remaining = deadline.saturating_duration_since(Instant::now());
    let resp = tokio::select! {
        _ = job.cancel_notify.notified() => {
            return ProbeItemResult {
                id: target.id.clone(),
                ok: false,
                ttfb_ms: 0,
                speed_mbps: 0.0,
                bytes: 0,
                status: 0,
                error: Some("cancelled".to_string()),
            };
        }
        r = tokio::time::timeout(remaining, send_fut) => r,
    };

    let resp = match resp {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => {
            return ProbeItemResult {
                id: target.id.clone(),
                ok: false,
                ttfb_ms: req_start.elapsed().as_millis() as u64,
                speed_mbps: 0.0,
                bytes: 0,
                status: 0,
                error: Some(format!("{e}")),
            };
        }
        Err(_) => {
            return ProbeItemResult {
                id: target.id.clone(),
                ok: false,
                ttfb_ms: timeout_ms,
                speed_mbps: 0.0,
                bytes: 0,
                status: 0,
                error: Some("测速超时".to_string()),
            };
        }
    };

    let ttfb_ms = req_start.elapsed().as_millis() as u64;
    let status = resp.status().as_u16();
    if !resp.status().is_success() {
        let err = if (400..500).contains(&status) {
            "此视频可能无法替换为该CDN".to_string()
        } else {
            format!("HTTP {status}")
        };
        return ProbeItemResult {
            id: target.id.clone(),
            ok: false,
            ttfb_ms,
            speed_mbps: 0.0,
            bytes: 0,
            status,
            error: Some(err),
        };
    }

    let mut stream = resp.bytes_stream();
    let mut received: u64 = 0;
    let mut baseline: u64 = 0;
    let mut data_start: Option<Instant> = None;

    loop {
        let now = Instant::now();
        if now >= deadline || received >= max_bytes {
            break;
        }
        let rem = deadline.saturating_duration_since(now);
        let item = tokio::select! {
            _ = job.cancel_notify.notified() => break,
            next = tokio::time::timeout(rem, stream.next()) => next,
        };
        match item {
            Ok(Some(Ok(chunk))) => {
                let n = chunk.len() as u64;
                if data_start.is_none() {
                    data_start = Some(Instant::now());
                    baseline = n;
                    received = n;
                } else {
                    received += n;
                }
                if received.saturating_sub(baseline) >= max_bytes {
                    break;
                }
            }
            Ok(Some(Err(e))) => {
                if received == 0 {
                    return ProbeItemResult {
                        id: target.id.clone(),
                        ok: false,
                        ttfb_ms,
                        speed_mbps: 0.0,
                        bytes: 0,
                        status,
                        error: Some(format!("{e}")),
                    };
                }
                break;
            }
            Ok(None) | Err(_) => break,
        }
    }

    let end = Instant::now();
    let delta_bytes = received.saturating_sub(baseline);
    let speed_mbps = if let Some(ds) = data_start {
        let dt_us = end.duration_since(ds).as_micros() as f64;
        if delta_bytes > 0 && dt_us > 1.0 {
            delta_bytes as f64 / dt_us
        } else {
            let total_us = end.duration_since(req_start).as_micros().max(1) as f64;
            received as f64 / total_us
        }
    } else {
        0.0
    };

    if received == 0 || speed_mbps <= 0.0 {
        ProbeItemResult {
            id: target.id.clone(),
            ok: false,
            ttfb_ms,
            speed_mbps: 0.0,
            bytes: received,
            status,
            error: Some("测速失败".to_string()),
        }
    } else {
        ProbeItemResult {
            id: target.id.clone(),
            ok: true,
            ttfb_ms,
            speed_mbps,
            bytes: received,
            status,
            error: None,
        }
    }
}

pub fn poll_probe(job_id: u64) -> Option<ProbePollResponse> {
    let job = registry().jobs.lock().ok()?.get(&job_id).cloned()?;
    let results = job.results.lock().ok()?.clone();
    Some(ProbePollResponse {
        done: job.done.load(Ordering::Acquire),
        completed: job.completed.load(Ordering::Relaxed),
        total: job.total,
        results,
    })
}

pub fn cancel_probe(job_id: u64) {
    if let Ok(map) = registry().jobs.lock() {
        if let Some(job) = map.get(&job_id) {
            job.cancelled.store(true, Ordering::Release);
            job.cancel_notify.notify_waiters();
        }
    }
}

pub fn remove_probe(job_id: u64) {
    if let Ok(mut map) = registry().jobs.lock() {
        if let Some(job) = map.remove(&job_id) {
            job.cancelled.store(true, Ordering::Release);
            job.cancel_notify.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper::body::Incoming;
    use hyper::header::{ACCEPT_RANGES, CONTENT_LENGTH};
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use std::convert::Infallible;
    use tokio::net::TcpListener;

    async fn spawn_mock_cdn(delay_ms: u64, fail: bool) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let payload = Arc::new(vec![0x5Au8; 256 * 1024]);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let io = TokioIo::new(stream);
                let data = Arc::clone(&payload);
                tokio::spawn(async move {
                    let svc = service_fn(move |_req: Request<Incoming>| {
                        let data = Arc::clone(&data);
                        async move {
                            if delay_ms > 0 {
                                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                            }
                            if fail {
                                return Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::FORBIDDEN)
                                        .body(
                                            Full::new(Bytes::from_static(b"403"))
                                                .map_err(|n| match n {}),
                                        )
                                        .unwrap(),
                                );
                            }
                            let b = Bytes::copy_from_slice(&data);
                            Ok(Response::builder()
                                .status(StatusCode::OK)
                                .header(ACCEPT_RANGES, "bytes")
                                .header(CONTENT_LENGTH, b.len().to_string())
                                .body(Full::new(b).map_err(|n| match n {}))
                                .unwrap())
                        }
                    });
                    let _ = http1::Builder::new().serve_connection(io, svc).await;
                });
            }
        });
        port
    }

    #[test]
    fn test_concurrent_cdn_probe_ranking() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();

        let (fast_p, slow_p, bad_p) = rt.block_on(async {
            (
                spawn_mock_cdn(0, false).await,
                spawn_mock_cdn(120, false).await,
                spawn_mock_cdn(0, true).await,
            )
        });

        let job_id = start_probe(
            &rt,
            ProbeRequest {
                targets: vec![
                    ProbeTarget {
                        id: "fast".into(),
                        url: format!("http://127.0.0.1:{fast_p}/v.m4s"),
                    },
                    ProbeTarget {
                        id: "slow".into(),
                        url: format!("http://127.0.0.1:{slow_p}/v.m4s"),
                    },
                    ProbeTarget {
                        id: "bad".into(),
                        url: format!("http://127.0.0.1:{bad_p}/v.m4s"),
                    },
                ],
                headers: HashMap::new(),
                concurrency: 3,
                max_bytes: 256 * 1024,
                timeout_ms: 4000,
            },
        );
        assert!(job_id > 0);

        let deadline = Instant::now() + Duration::from_secs(10);
        let resp = loop {
            let p = poll_probe(job_id).unwrap();
            if p.done {
                break p;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(15));
        };

        assert_eq!(resp.completed, 3);
        let fast = resp.results.iter().find(|r| r.id == "fast").unwrap();
        let slow = resp.results.iter().find(|r| r.id == "slow").unwrap();
        let bad = resp.results.iter().find(|r| r.id == "bad").unwrap();
        assert!(fast.ok && fast.speed_mbps > 0.0);
        assert!(slow.ok && slow.ttfb_ms >= 100);
        assert!(!bad.ok && bad.status == 403);

        remove_probe(job_id);
        drop(rt);
    }
}
