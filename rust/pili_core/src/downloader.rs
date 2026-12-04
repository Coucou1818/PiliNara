use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

const DL_CHUNK_SIZE: u64 = 2 * 1024 * 1024; // 2 MiB per Range chunk

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ResumeMeta {
    total: u64,
    chunk_size: u64,
    done: Vec<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DownloadProgress {
    pub state: String,
    pub downloaded: u64,
    pub total: u64,
    pub speed_bps: u64,
    pub active_url_idx: usize,
    pub error: Option<String>,
}

struct DownloadTask {
    state: Mutex<String>,
    error: Mutex<Option<String>>,
    downloaded: AtomicU64,
    total: AtomicU64,
    speed_bps: AtomicU64,
    active_url_idx: AtomicUsize,
    cancelled: AtomicBool,
    delete_on_cancel: AtomicBool,
    cancel_notify: Notify,
}

impl DownloadTask {
    fn new() -> Self {
        Self {
            state: Mutex::new("running".to_string()),
            error: Mutex::new(None),
            downloaded: AtomicU64::new(0),
            total: AtomicU64::new(0),
            speed_bps: AtomicU64::new(0),
            active_url_idx: AtomicUsize::new(0),
            cancelled: AtomicBool::new(false),
            delete_on_cancel: AtomicBool::new(false),
            cancel_notify: Notify::new(),
        }
    }

    fn set_state(&self, s: &str) {
        if let Ok(mut g) = self.state.lock() {
            *g = s.to_string();
        }
    }

    fn set_error(&self, msg: String) {
        if let Ok(mut g) = self.error.lock() {
            *g = Some(msg);
        }
    }

    fn snapshot(&self) -> DownloadProgress {
        let state = self
            .state
            .lock()
            .map(|g| g.clone())
            .unwrap_or_else(|_| "failed".to_string());
        let error = self.error.lock().ok().and_then(|g| g.clone());
        DownloadProgress {
            state,
            downloaded: self.downloaded.load(Ordering::Relaxed),
            total: self.total.load(Ordering::Relaxed),
            speed_bps: self.speed_bps.load(Ordering::Relaxed),
            active_url_idx: self.active_url_idx.load(Ordering::Relaxed),
            error,
        }
    }
}

struct DownloadRegistry {
    next_id: AtomicU64,
    tasks: Mutex<HashMap<u64, Arc<DownloadTask>>>,
    client: reqwest::Client,
}

impl DownloadRegistry {
    fn new() -> Self {
        let client = reqwest::Client::builder()
            .http1_only()
            .pool_max_idle_per_host(16)
            .connect_timeout(Duration::from_secs(10))
            .build()
            .expect("failed to build download reqwest client");
        Self {
            next_id: AtomicU64::new(1),
            tasks: Mutex::new(HashMap::new()),
            client,
        }
    }
}

static DOWNLOAD_REGISTRY: OnceLock<DownloadRegistry> = OnceLock::new();

fn registry() -> &'static DownloadRegistry {
    DOWNLOAD_REGISTRY.get_or_init(DownloadRegistry::new)
}

fn meta_path_for(dest: &Path) -> PathBuf {
    PathBuf::from(format!("{}.pili_dl", dest.display()))
}

fn load_resume_meta(dest: &Path, expected_total: u64) -> Option<BTreeSet<u64>> {
    if !dest.exists() {
        return None;
    }
    let raw = fs::read_to_string(meta_path_for(dest)).ok()?;
    let meta: ResumeMeta = serde_json::from_str(&raw).ok()?;
    if meta.total == expected_total && meta.chunk_size == DL_CHUNK_SIZE {
        Some(meta.done.into_iter().collect())
    } else {
        None
    }
}

fn save_resume_meta(dest: &Path, total: u64, done: &BTreeSet<u64>) {
    let meta = ResumeMeta {
        total,
        chunk_size: DL_CHUNK_SIZE,
        done: done.iter().copied().collect(),
    };
    if let Ok(json) = serde_json::to_string(&meta) {
        let mp = meta_path_for(dest);
        let _ = fs::write(mp, json);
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

fn build_headers(headers: &[(String, String)]) -> reqwest::header::HeaderMap {
    let mut map = reqwest::header::HeaderMap::new();
    for (k, v) in headers {
        if let (Ok(name), Ok(value)) = (
            reqwest::header::HeaderName::from_bytes(k.as_bytes()),
            reqwest::header::HeaderValue::from_str(v),
        ) {
            map.insert(name, value);
        }
    }
    map
}

pub fn start_download(
    rt: &tokio::runtime::Runtime,
    urls: Vec<String>,
    headers: Vec<(String, String)>,
    dest_path: String,
    concurrency: usize,
) -> u64 {
    let mut deduped = Vec::new();
    for u in urls {
        let trimmed = u.trim();
        if (trimmed.starts_with("http://") || trimmed.starts_with("https://"))
            && !deduped.iter().any(|e: &String| e == trimmed)
        {
            deduped.push(trimmed.to_string());
        }
    }
    if deduped.is_empty() || dest_path.trim().is_empty() {
        return 0;
    }

    let reg = registry();
    let task_id = reg.next_id.fetch_add(1, Ordering::Relaxed);
    let task = Arc::new(DownloadTask::new());
    if let Ok(mut map) = reg.tasks.lock() {
        map.insert(task_id, Arc::clone(&task));
    }

    let client = reg.client.clone();
    let dest = PathBuf::from(dest_path);
    let workers = concurrency.clamp(1, 8);

    rt.spawn(async move {
        run_download(client, task, deduped, headers, dest, workers).await;
    });

    task_id
}

pub fn poll_download(task_id: u64) -> Option<DownloadProgress> {
    let reg = registry();
    let task = reg.tasks.lock().ok()?.get(&task_id).cloned()?;
    Some(task.snapshot())
}

pub fn cancel_download(task_id: u64, delete_file: bool) {
    if let Ok(map) = registry().tasks.lock() {
        if let Some(task) = map.get(&task_id) {
            if delete_file {
                task.delete_on_cancel.store(true, Ordering::Release);
            }
            task.cancelled.store(true, Ordering::Release);
            task.cancel_notify.notify_waiters();
        }
    }
}

pub fn remove_download(task_id: u64) {
    if let Ok(mut map) = registry().tasks.lock() {
        map.remove(&task_id);
    }
}

struct ProbeResult {
    supports_range: bool,
    total_size: Option<u64>,
    preferred_url_idx: usize,
}

async fn probe_urls(
    client: &reqwest::Client,
    task: &Arc<DownloadTask>,
    urls: &[String],
    base_headers: &reqwest::header::HeaderMap,
) -> Result<ProbeResult, String> {
    let mut last_err = String::from("no candidate URLs");
    for (idx, url) in urls.iter().enumerate() {
        if task.cancelled.load(Ordering::Acquire) {
            return Err("cancelled".to_string());
        }
        let req = client
            .get(url)
            .headers(base_headers.clone())
            .header(reqwest::header::RANGE, "bytes=0-0")
            .send();
        let resp = tokio::select! {
            _ = task.cancel_notify.notified() => return Err("cancelled".to_string()),
            r = tokio::time::timeout(Duration::from_secs(10), req) => r,
        };
        match resp {
            Ok(Ok(r)) => {
                let status = r.status();
                if status == reqwest::StatusCode::PARTIAL_CONTENT {
                    let total = r
                        .headers()
                        .get(reqwest::header::CONTENT_RANGE)
                        .and_then(|v| v.to_str().ok())
                        .and_then(parse_content_range_total);
                    task.active_url_idx.store(idx, Ordering::Relaxed);
                    return Ok(ProbeResult {
                        supports_range: total.is_some(),
                        total_size: total,
                        preferred_url_idx: idx,
                    });
                } else if status == reqwest::StatusCode::OK {
                    let total = r.content_length();
                    task.active_url_idx.store(idx, Ordering::Relaxed);
                    return Ok(ProbeResult {
                        supports_range: false,
                        total_size: total,
                        preferred_url_idx: idx,
                    });
                } else {
                    last_err = format!("CDN[{idx}] probe HTTP {status}");
                }
            }
            Ok(Err(e)) => last_err = format!("CDN[{idx}] probe error: {e}"),
            Err(_) => last_err = format!("CDN[{idx}] probe timeout"),
        }
    }
    Err(last_err)
}

async fn run_download(
    client: reqwest::Client,
    task: Arc<DownloadTask>,
    urls: Vec<String>,
    headers: Vec<(String, String)>,
    dest: PathBuf,
    concurrency: usize,
) {
    if let Some(parent) = dest.parent() {
        if !parent.as_os_str().is_empty() {
            if let Err(e) = fs::create_dir_all(parent) {
                task.set_error(format!("create dir failed: {e}"));
                task.set_state("failed");
                return;
            }
        }
    }

    let base_headers = build_headers(&headers);

    let speed_done = Arc::new(AtomicBool::new(false));
    let speed_done_bg = Arc::clone(&speed_done);
    let task_bg = Arc::clone(&task);
    let speed_handle = tokio::spawn(async move {
        let mut last_bytes = task_bg.downloaded.load(Ordering::Relaxed);
        let mut last_time = Instant::now();
        let mut ewma = 0.0f64;
        while !speed_done_bg.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(500)).await;
            if speed_done_bg.load(Ordering::Acquire) {
                break;
            }
            let now = Instant::now();
            let cur = task_bg.downloaded.load(Ordering::Relaxed);
            let dt = now.duration_since(last_time).as_secs_f64();
            if dt > 0.05 {
                let inst = cur.saturating_sub(last_bytes) as f64 / dt;
                ewma = if ewma <= 0.1 {
                    inst
                } else {
                    ewma * 0.45 + inst * 0.55
                };
                task_bg.speed_bps.store(ewma as u64, Ordering::Relaxed);
                last_bytes = cur;
                last_time = now;
            }
        }
        task_bg.speed_bps.store(0, Ordering::Relaxed);
    });

    let result = match probe_urls(&client, &task, &urls, &base_headers).await {
        Ok(probe) => {
            if let Some(t) = probe.total_size {
                task.total.store(t, Ordering::Release);
            }
            if probe.supports_range {
                if let Some(total) = probe.total_size {
                    if total > DL_CHUNK_SIZE && concurrency > 1 {
                        run_chunked_download(
                            &client,
                            &task,
                            &urls,
                            &base_headers,
                            &dest,
                            total,
                            concurrency,
                            probe.preferred_url_idx,
                        )
                        .await
                    } else {
                        run_single_stream_download(
                            &client,
                            &task,
                            &urls,
                            &base_headers,
                            &dest,
                            probe.total_size,
                            probe.preferred_url_idx,
                        )
                        .await
                    }
                } else {
                    run_single_stream_download(
                        &client,
                        &task,
                        &urls,
                        &base_headers,
                        &dest,
                        None,
                        probe.preferred_url_idx,
                    )
                    .await
                }
            } else {
                run_single_stream_download(
                    &client,
                    &task,
                    &urls,
                    &base_headers,
                    &dest,
                    probe.total_size,
                    probe.preferred_url_idx,
                )
                .await
            }
        }
        Err(e) => Err(e),
    };

    speed_done.store(true, Ordering::Release);
    speed_handle.abort();

    if task.cancelled.load(Ordering::Acquire) {
        if task.delete_on_cancel.load(Ordering::Acquire) {
            let _ = fs::remove_file(&dest);
            let _ = fs::remove_file(meta_path_for(&dest));
        }
        task.set_state("paused");
    } else {
        match result {
            Ok(()) => {
                let _ = fs::remove_file(meta_path_for(&dest));
                let tot = task.total.load(Ordering::Acquire);
                if tot > 0 {
                    task.downloaded.store(tot, Ordering::Release);
                }
                task.set_state("completed");
            }
            Err(e) => {
                task.set_error(e);
                task.set_state("failed");
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_chunked_download(
    client: &reqwest::Client,
    task: &Arc<DownloadTask>,
    urls: &[String],
    base_headers: &reqwest::header::HeaderMap,
    dest: &Path,
    total: u64,
    concurrency: usize,
    start_url_idx: usize,
) -> Result<(), String> {
    let num_chunks = (total + DL_CHUNK_SIZE - 1) / DL_CHUNK_SIZE;
    let existing_done = load_resume_meta(dest, total);
    let is_resuming = existing_done.is_some();
    let done_set = existing_done.unwrap_or_default();

    let mut already_bytes = 0u64;
    let mut pending = VecDeque::new();
    for idx in 0..num_chunks {
        let chunk_start = idx * DL_CHUNK_SIZE;
        let chunk_end = (chunk_start + DL_CHUNK_SIZE - 1).min(total - 1);
        let chunk_len = chunk_end - chunk_start + 1;
        if done_set.contains(&idx) {
            already_bytes += chunk_len;
        } else {
            pending.push_back(idx);
        }
    }
    task.downloaded.store(already_bytes, Ordering::Release);

    if pending.is_empty() {
        return Ok(());
    }

    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(dest)
        .map_err(|e| format!("open dest failed: {e}"))?;
    if !is_resuming {
        file.set_len(total)
            .map_err(|e| format!("preallocate file failed: {e}"))?;
    }

    let shared_file = Arc::new(Mutex::new(file));
    let shared_pending = Arc::new(Mutex::new(pending));
    let shared_done = Arc::new(Mutex::new(done_set));
    let shared_err: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let abort_all = Arc::new(AtomicBool::new(false));
    let completed_since_save = Arc::new(AtomicUsize::new(0));
    let url_count = urls.len();
    let urls_arc = Arc::new(urls.to_vec());
    let dest_arc = Arc::new(dest.to_path_buf());
    let headers_arc = Arc::new(base_headers.clone());

    let worker_count = concurrency.clamp(1, 8).min(num_chunks as usize);
    let mut handles = Vec::with_capacity(worker_count);

    for worker_id in 0..worker_count {
        let client = client.clone();
        let task = Arc::clone(task);
        let urls = Arc::clone(&urls_arc);
        let headers = Arc::clone(&headers_arc);
        let dest_path = Arc::clone(&dest_arc);
        let file = Arc::clone(&shared_file);
        let pending = Arc::clone(&shared_pending);
        let done = Arc::clone(&shared_done);
        let err_slot = Arc::clone(&shared_err);
        let abort = Arc::clone(&abort_all);
        let save_counter = Arc::clone(&completed_since_save);

        handles.push(tokio::spawn(async move {
            loop {
                if task.cancelled.load(Ordering::Acquire) || abort.load(Ordering::Acquire) {
                    return;
                }
                let next_chunk = {
                    let mut q = pending.lock().unwrap();
                    q.pop_front()
                };
                let Some(chunk_idx) = next_chunk else {
                    return;
                };

                let start = chunk_idx * DL_CHUNK_SIZE;
                let end = (start + DL_CHUNK_SIZE - 1).min(total - 1);
                let expected_len = (end - start + 1) as usize;
                let max_attempts = (url_count * 2).max(4);
                let mut last_err = String::from("chunk failed");
                let mut chunk_ok = false;

                for attempt in 0..max_attempts {
                    if task.cancelled.load(Ordering::Acquire) || abort.load(Ordering::Acquire) {
                        return;
                    }
                    let base = task.active_url_idx.load(Ordering::Relaxed);
                    let url_idx = (base + attempt + (if attempt == 0 { 0 } else { worker_id }))
                        % url_count;
                    let url = &urls[url_idx];
                    let range_hdr = format!("bytes={start}-{end}");

                    let req_fut = client
                        .get(url)
                        .headers((*headers).clone())
                        .header(reqwest::header::RANGE, &range_hdr)
                        .send();

                    let resp = tokio::select! {
                        _ = task.cancel_notify.notified() => return,
                        r = tokio::time::timeout(Duration::from_secs(12), req_fut) => r,
                    };

                    let resp = match resp {
                        Ok(Ok(r)) => r,
                        Ok(Err(e)) => {
                            last_err = format!("CDN[{url_idx}] chunk {chunk_idx} err: {e}");
                            continue;
                        }
                        Err(_) => {
                            last_err = format!("CDN[{url_idx}] chunk {chunk_idx} timeout");
                            continue;
                        }
                    };

                    if resp.status() != reqwest::StatusCode::PARTIAL_CONTENT {
                        last_err =
                            format!("CDN[{url_idx}] chunk {chunk_idx} HTTP {}", resp.status());
                        continue;
                    }

                    let mut buf = Vec::with_capacity(expected_len);
                    let mut added_bytes = 0u64;
                    let mut stream = resp.bytes_stream();
                    let mut read_err: Option<String> = None;

                    loop {
                        let next_item = tokio::select! {
                            _ = task.cancel_notify.notified() => {
                                task.downloaded.fetch_sub(added_bytes, Ordering::Relaxed);
                                return;
                            }
                            item = tokio::time::timeout(Duration::from_secs(15), stream.next()) => item,
                        };
                        match next_item {
                            Ok(Some(Ok(bytes))) => {
                                let n = bytes.len();
                                buf.extend_from_slice(&bytes);
                                added_bytes += n as u64;
                                task.downloaded.fetch_add(n as u64, Ordering::Relaxed);
                                if buf.len() > expected_len {
                                    read_err = Some("chunk overflow".to_string());
                                    break;
                                }
                            }
                            Ok(Some(Err(e))) => {
                                read_err = Some(format!("stream read error: {e}"));
                                break;
                            }
                            Ok(None) => break,
                            Err(_) => {
                                read_err = Some("stream read timeout".to_string());
                                break;
                            }
                        }
                    }

                    if read_err.is_none() && buf.len() == expected_len {
                        let file_clone = Arc::clone(&file);
                        let write_res = tokio::task::spawn_blocking(move || -> io::Result<()> {
                            let mut f = file_clone.lock().unwrap();
                            f.seek(SeekFrom::Start(start))?;
                            f.write_all(&buf)?;
                            Ok(())
                        })
                        .await;

                        match write_res {
                            Ok(Ok(())) => {
                                if attempt > 0 {
                                    task.active_url_idx.store(url_idx, Ordering::Relaxed);
                                }
                                {
                                    let mut d = done.lock().unwrap();
                                    d.insert(chunk_idx);
                                    if save_counter.fetch_add(1, Ordering::Relaxed) % 2 == 0 {
                                        save_resume_meta(&dest_path, total, &d);
                                    }
                                }
                                chunk_ok = true;
                                break;
                            }
                            Ok(Err(e)) => {
                                task.downloaded.fetch_sub(added_bytes, Ordering::Relaxed);
                                last_err = format!("disk write error: {e}");
                                abort.store(true, Ordering::Release);
                                break;
                            }
                            Err(e) => {
                                task.downloaded.fetch_sub(added_bytes, Ordering::Relaxed);
                                last_err = format!("write task join error: {e}");
                                abort.store(true, Ordering::Release);
                                break;
                            }
                        }
                    } else {
                        task.downloaded.fetch_sub(added_bytes, Ordering::Relaxed);
                        last_err = read_err.unwrap_or_else(|| {
                            format!(
                                "CDN[{url_idx}] chunk {chunk_idx} short read {}/{expected_len}",
                                buf.len()
                            )
                        });
                    }
                }

                if !chunk_ok && !task.cancelled.load(Ordering::Acquire) {
                    if let Ok(mut slot) = err_slot.lock() {
                        if slot.is_none() {
                            *slot = Some(last_err);
                        }
                    }
                    abort.store(true, Ordering::Release);
                    return;
                }
            }
        }));
    }

    let _ = start_url_idx;
    for h in handles {
        let _ = h.await;
    }

    if task.cancelled.load(Ordering::Acquire) || abort_all.load(Ordering::Acquire) {
        if let Ok(d) = shared_done.lock() {
            save_resume_meta(dest, total, &d);
        }
        if task.cancelled.load(Ordering::Acquire) {
            return Err("cancelled".to_string());
        }
        let err = shared_err
            .lock()
            .ok()
            .and_then(|g| g.clone())
            .unwrap_or_else(|| "chunked download failed".to_string());
        return Err(err);
    }

    let file_sync = Arc::clone(&shared_file);
    let _ = tokio::task::spawn_blocking(move || {
        if let Ok(f) = file_sync.lock() {
            let _ = f.sync_data();
        }
    })
    .await;

    Ok(())
}

async fn run_single_stream_download(
    client: &reqwest::Client,
    task: &Arc<DownloadTask>,
    urls: &[String],
    base_headers: &reqwest::header::HeaderMap,
    dest: &Path,
    known_total: Option<u64>,
    start_url_idx: usize,
) -> Result<(), String> {
    let mut existing = if dest.exists() && !meta_path_for(dest).exists() {
        fs::metadata(dest).map(|m| m.len()).unwrap_or(0)
    } else {
        0
    };
    if let Some(tot) = known_total {
        if existing > tot {
            existing = 0;
        } else if existing == tot && tot > 0 {
            task.downloaded.store(tot, Ordering::Release);
            return Ok(());
        }
    }

    let url_count = urls.len();
    let mut last_err = String::from("download failed");

    for attempt in 0..url_count.max(1) {
        if task.cancelled.load(Ordering::Acquire) {
            return Err("cancelled".to_string());
        }
        let url_idx = (start_url_idx + attempt) % url_count;
        let url = &urls[url_idx];

        let mut req = client.get(url).headers(base_headers.clone());
        if existing > 0 {
            req = req.header(reqwest::header::RANGE, format!("bytes={existing}-"));
        }

        let resp = tokio::select! {
            _ = task.cancel_notify.notified() => return Err("cancelled".to_string()),
            r = tokio::time::timeout(Duration::from_secs(15), req.send()) => r,
        };
        let resp = match resp {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => {
                last_err = format!("CDN[{url_idx}] err: {e}");
                continue;
            }
            Err(_) => {
                last_err = format!("CDN[{url_idx}] timeout");
                continue;
            }
        };

        let status = resp.status();
        if status == reqwest::StatusCode::RANGE_NOT_SATISFIABLE && existing > 0 {
            task.total.store(existing, Ordering::Release);
            task.downloaded.store(existing, Ordering::Release);
            return Ok(());
        }

        let append = status == reqwest::StatusCode::PARTIAL_CONTENT && existing > 0;
        if !append
            && status != reqwest::StatusCode::OK
            && status != reqwest::StatusCode::PARTIAL_CONTENT
        {
            last_err = format!("CDN[{url_idx}] HTTP {status}");
            continue;
        }

        let start_offset = if append { existing } else { 0 };
        if let Some(cl) = resp.content_length() {
            task.total.store(start_offset + cl, Ordering::Release);
        }
        task.downloaded.store(start_offset, Ordering::Release);
        task.active_url_idx.store(url_idx, Ordering::Relaxed);

        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(!append)
            .append(append)
            .open(dest)
            .map_err(|e| format!("open file error: {e}"))?;

        let mut stream = resp.bytes_stream();
        let mut received = start_offset;
        let mut stream_err: Option<String> = None;

        loop {
            let next_item = tokio::select! {
                _ = task.cancel_notify.notified() => {
                    let _ = file.flush();
                    return Err("cancelled".to_string());
                }
                item = tokio::time::timeout(Duration::from_secs(20), stream.next()) => item,
            };
            match next_item {
                Ok(Some(Ok(chunk))) => {
                    if let Err(e) = file.write_all(&chunk) {
                        return Err(format!("write failed: {e}"));
                    }
                    received += chunk.len() as u64;
                    task.downloaded.store(received, Ordering::Relaxed);
                }
                Ok(Some(Err(e))) => {
                    stream_err = Some(format!("CDN[{url_idx}] stream error: {e}"));
                    break;
                }
                Ok(None) => break,
                Err(_) => {
                    stream_err = Some(format!("CDN[{url_idx}] stream timeout"));
                    break;
                }
            }
        }

        let _ = file.flush();
        if stream_err.is_none() {
            let _ = file.sync_data();
            if task.total.load(Ordering::Acquire) == 0 {
                task.total.store(received, Ordering::Release);
            }
            return Ok(());
        }
        existing = received;
        last_err = stream_err.unwrap();
    }

    Err(last_err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper::body::Incoming;
    use hyper::header::{ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, RANGE};
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use std::convert::Infallible;
    use tokio::net::TcpListener;

    async fn spawn_mock_server(data: Arc<Vec<u8>>, fail: bool) -> u16 {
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
                            if fail {
                                return Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::SERVICE_UNAVAILABLE)
                                        .body(
                                            Full::new(Bytes::from_static(b"down"))
                                                .map_err(|n| match n {}),
                                        )
                                        .unwrap(),
                                );
                            }
                            let total = payload.len() as u64;
                            let range_hdr = req
                                .headers()
                                .get(RANGE)
                                .and_then(|v| v.to_str().ok())
                                .map(|s| s.to_string());
                            if let Some(rh) = range_hdr {
                                if let Some(rest) = rh.strip_prefix("bytes=") {
                                    if let Some((s_str, e_str)) = rest.split_once('-') {
                                        let s: u64 = s_str.parse().unwrap_or(0);
                                        let e: u64 = if e_str.is_empty() {
                                            total - 1
                                        } else {
                                            e_str.parse().unwrap_or(total - 1).min(total - 1)
                                        };
                                        let slice = Bytes::copy_from_slice(
                                            &payload[s as usize..=e as usize],
                                        );
                                        return Ok(Response::builder()
                                            .status(StatusCode::PARTIAL_CONTENT)
                                            .header(ACCEPT_RANGES, "bytes")
                                            .header(CONTENT_LENGTH, slice.len().to_string())
                                            .header(
                                                CONTENT_RANGE,
                                                format!("bytes {s}-{e}/{total}"),
                                            )
                                            .body(Full::new(slice).map_err(|n| match n {}))
                                            .unwrap());
                                    }
                                }
                            }
                            let full = Bytes::copy_from_slice(&payload);
                            Ok(Response::builder()
                                .status(StatusCode::OK)
                                .header(ACCEPT_RANGES, "bytes")
                                .header(CONTENT_LENGTH, full.len().to_string())
                                .body(Full::new(full).map_err(|n| match n {}))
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
    fn test_chunked_download_with_failover_and_integrity() {
        let data: Arc<Vec<u8>> = Arc::new(
            (0..(5 * 1024 * 1024 + 123_456))
                .map(|i| ((i * 29 + 7) % 251) as u8)
                .collect(),
        );
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (bad_port, good_port) = rt.block_on(async {
            let bad = spawn_mock_server(Arc::clone(&data), true).await;
            let good = spawn_mock_server(Arc::clone(&data), false).await;
            (bad, good)
        });

        let tmp = std::env::temp_dir().join(format!("pili_dl_test_{}.bin", std::process::id()));
        let _ = fs::remove_file(&tmp);
        let _ = fs::remove_file(meta_path_for(&tmp));

        let task_id = start_download(
            &rt,
            vec![
                format!("http://127.0.0.1:{bad_port}/video.m4s"),
                format!("http://127.0.0.1:{good_port}/video.m4s"),
            ],
            vec![("Referer".into(), "https://www.bilibili.com/".into())],
            tmp.to_string_lossy().to_string(),
            4,
        );
        assert!(task_id > 0);

        let deadline = Instant::now() + Duration::from_secs(20);
        let final_state = loop {
            let p = poll_download(task_id).unwrap();
            if p.state != "running" {
                break p;
            }
            assert!(Instant::now() < deadline, "download timed out");
            std::thread::sleep(Duration::from_millis(20));
        };

        assert_eq!(final_state.state, "completed", "err={:?}", final_state.error);
        assert_eq!(final_state.downloaded, data.len() as u64);
        let written = fs::read(&tmp).unwrap();
        assert_eq!(written.len(), data.len());
        assert_eq!(written, *data);
        assert!(!meta_path_for(&tmp).exists());

        remove_download(task_id);
        let _ = fs::remove_file(&tmp);
        drop(rt);
    }
}
