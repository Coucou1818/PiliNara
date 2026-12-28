pub mod cdn_probe;
pub mod danmaku_mask;
pub mod danmaku_merge;
pub mod downloader;
pub mod live_danmaku;
pub mod mp4_muxer;
pub mod proxy;

use std::collections::HashMap;
use std::ffi::{c_char, CStr, CString};
use std::sync::OnceLock;

use proxy::ProxyHandle;
use tokio::runtime::Runtime;

static GLOBAL_PROXY: OnceLock<ProxyHandle> = OnceLock::new();
static GLOBAL_RT: OnceLock<Runtime> = OnceLock::new();

fn shared_runtime() -> &'static Runtime {
    GLOBAL_RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .thread_name("pili-core-rt")
            .build()
            .expect("failed to build pili_core shared runtime")
    })
}

fn into_c_string_ptr(s: String) -> *mut c_char {
    match CString::new(s) {
        Ok(cs) => cs.into_raw(),
        Err(_) => CString::new(r#"{"ok":false,"error":"interior nul byte"}"#)
            .unwrap()
            .into_raw(),
    }
}

unsafe fn cstr_to_str<'a>(ptr: *const c_char) -> Option<&'a str> {
    if ptr.is_null() {
        return None;
    }
    CStr::from_ptr(ptr).to_str().ok()
}

/// Free a UTF-8 C string previously returned by any `pili_core_*` FFI function.
#[no_mangle]
pub unsafe extern "C" fn pili_core_free_string(ptr: *mut c_char) {
    if !ptr.is_null() {
        let _ = CString::from_raw(ptr);
    }
}

// ============================================================================
// P0: Multi-CDN Concurrent Range Stream Proxy
// ============================================================================

#[no_mangle]
pub extern "C" fn pili_core_start_proxy(concurrency: u32) -> u16 {
    let clamped = concurrency.clamp(1, 8) as usize;
    if let Some(handle) = GLOBAL_PROXY.get() {
        handle.set_concurrency(clamped);
        return handle.port();
    }
    match ProxyHandle::start(clamped) {
        Ok(handle) => {
            let port = handle.port();
            let _ = GLOBAL_PROXY.set(handle);
            GLOBAL_PROXY.get().map(|h| h.port()).unwrap_or(port)
        }
        Err(_) => 0,
    }
}

#[no_mangle]
pub extern "C" fn pili_core_set_concurrency(concurrency: u32) {
    if let Some(handle) = GLOBAL_PROXY.get() {
        handle.set_concurrency(concurrency.clamp(1, 8) as usize);
    }
}

#[no_mangle]
pub unsafe extern "C" fn pili_core_register_stream(
    urls_json: *const c_char,
    headers_json: *const c_char,
) -> u64 {
    let Some(urls_str) = cstr_to_str(urls_json) else {
        return 0;
    };
    let Some(handle) = GLOBAL_PROXY.get() else {
        return 0;
    };
    let Ok(urls) = serde_json::from_str::<Vec<String>>(urls_str) else {
        return 0;
    };
    let headers: Vec<(String, String)> = cstr_to_str(headers_json)
        .filter(|s| !s.is_empty())
        .and_then(|s| serde_json::from_str::<HashMap<String, String>>(s).ok())
        .map(|m| m.into_iter().collect())
        .unwrap_or_default();

    handle.register_stream(urls, headers)
}

#[no_mangle]
pub unsafe extern "C" fn pili_core_get_stats(out_buf: *mut u8, buf_len: usize) -> usize {
    if out_buf.is_null() || buf_len == 0 {
        return 0;
    }
    let Some(handle) = GLOBAL_PROXY.get() else {
        return 0;
    };
    let json = handle.stats_json();
    let bytes = json.as_bytes();
    let copy_len = bytes.len().min(buf_len);
    std::ptr::copy_nonoverlapping(bytes.as_ptr(), out_buf, copy_len);
    copy_len
}

// ============================================================================
// S1A: Multi-Connection Chunked Multi-CDN Resumable Downloader
// ============================================================================

#[no_mangle]
pub unsafe extern "C" fn pili_core_dl_start(
    urls_json: *const c_char,
    headers_json: *const c_char,
    dest_path: *const c_char,
    concurrency: u32,
) -> u64 {
    let Some(urls_str) = cstr_to_str(urls_json) else {
        return 0;
    };
    let Some(dest_str) = cstr_to_str(dest_path) else {
        return 0;
    };
    let Ok(urls) = serde_json::from_str::<Vec<String>>(urls_str) else {
        return 0;
    };
    let headers: Vec<(String, String)> = cstr_to_str(headers_json)
        .filter(|s| !s.is_empty())
        .and_then(|s| serde_json::from_str::<HashMap<String, String>>(s).ok())
        .map(|m| m.into_iter().collect())
        .unwrap_or_default();

    downloader::start_download(
        shared_runtime(),
        urls,
        headers,
        dest_str.to_string(),
        concurrency.clamp(1, 8) as usize,
    )
}

#[no_mangle]
pub extern "C" fn pili_core_dl_poll(task_id: u64) -> *mut c_char {
    match downloader::poll_download(task_id) {
        Some(p) => into_c_string_ptr(
            serde_json::to_string(&p).unwrap_or_else(|_| "{}".to_string()),
        ),
        None => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn pili_core_dl_cancel(task_id: u64, delete_file: u8) {
    downloader::cancel_download(task_id, delete_file != 0);
}

#[no_mangle]
pub extern "C" fn pili_core_dl_remove(task_id: u64) {
    downloader::remove_download(task_id);
}

// ============================================================================
// S1B: Pure-Rust Zero-Reencode DASH m4s -> MP4 Lossless Remuxer
// ============================================================================

#[no_mangle]
pub unsafe extern "C" fn pili_core_mux_mp4(
    video_path: *const c_char,
    audio_path: *const c_char,
    output_path: *const c_char,
) -> *mut c_char {
    let Some(v_path) = cstr_to_str(video_path) else {
        return into_c_string_ptr(r#"{"ok":false,"error":"invalid video_path"}"#.to_string());
    };
    let Some(o_path) = cstr_to_str(output_path) else {
        return into_c_string_ptr(r#"{"ok":false,"error":"invalid output_path"}"#.to_string());
    };
    let a_path = cstr_to_str(audio_path).filter(|s| !s.is_empty());
    let res = mp4_muxer::mux_to_mp4(v_path, a_path, o_path);
    into_c_string_ptr(serde_json::to_string(&res).unwrap_or_else(|_| "{}".to_string()))
}

// ============================================================================
// S2A: Danmaku Portrait WebMask Fast Binary/GZip/SVG Parser
// ============================================================================

#[no_mangle]
pub unsafe extern "C" fn pili_core_parse_webmask_segment(
    data_ptr: *const u8,
    data_len: usize,
) -> *mut c_char {
    if data_ptr.is_null() || data_len == 0 {
        return into_c_string_ptr(r#"{"ok":false,"error":"empty input"}"#.to_string());
    }
    let slice = std::slice::from_raw_parts(data_ptr, data_len);
    let out = danmaku_mask::parse_webmask_segment(slice);
    into_c_string_ptr(serde_json::to_string(&out).unwrap_or_else(|_| "{}".to_string()))
}

// ============================================================================
// S2B: Pakku-Style Danmaku Smart Merge + Density Trend Engine
// ============================================================================

#[no_mangle]
pub unsafe extern "C" fn pili_core_danmaku_init_pinyin(dict_utf8: *const c_char) -> i32 {
    let Some(content) = cstr_to_str(dict_utf8) else {
        return -1;
    };
    danmaku_merge::init_pinyin_dict(content) as i32
}

#[no_mangle]
pub unsafe extern "C" fn pili_core_danmaku_merge(req_json: *const c_char) -> *mut c_char {
    let Some(s) = cstr_to_str(req_json) else {
        return into_c_string_ptr(r#"{"ok":false,"error":"invalid request"}"#.to_string());
    };
    let resp = match serde_json::from_str::<danmaku_merge::MergeRequest>(s) {
        Ok(req) => danmaku_merge::merge_segment(req),
        Err(e) => danmaku_merge::MergeResponse {
            ok: false,
            items: None,
            tail: Vec::new(),
            error: Some(format!("json parse error: {e}")),
        },
    };
    into_c_string_ptr(serde_json::to_string(&resp).unwrap_or_else(|_| "{}".to_string()))
}

#[no_mangle]
pub unsafe extern "C" fn pili_core_danmaku_merge_submit(req_json: *const c_char) -> u64 {
    let Some(s) = cstr_to_str(req_json) else {
        return 0;
    };
    danmaku_merge::submit_merge_async(shared_runtime(), s.to_string())
}

#[no_mangle]
pub extern "C" fn pili_core_danmaku_merge_poll(job_id: u64) -> *mut c_char {
    match danmaku_merge::poll_merge_async(job_id) {
        Some(json) => into_c_string_ptr(json),
        None => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn pili_core_danmaku_merge_cancel(job_id: u64) {
    danmaku_merge::cancel_merge_async(job_id);
}

#[no_mangle]
pub unsafe extern "C" fn pili_core_danmaku_density(
    progress_ptr: *const i32,
    text_lens_ptr: *const u32,
    font_sizes_ptr: *const i32,
    count: usize,
    duration_ms: i32,
) -> *mut c_char {
    if progress_ptr.is_null() || text_lens_ptr.is_null() || font_sizes_ptr.is_null() || count == 0
    {
        return std::ptr::null_mut();
    }
    let p = std::slice::from_raw_parts(progress_ptr, count);
    let tl = std::slice::from_raw_parts(text_lens_ptr, count);
    let fs = std::slice::from_raw_parts(font_sizes_ptr, count);
    match danmaku_merge::compute_density_trend(p, tl, fs, duration_ms) {
        Some(curve) => into_c_string_ptr(
            serde_json::to_string(&curve).unwrap_or_else(|_| "[]".to_string()),
        ),
        None => std::ptr::null_mut(),
    }
}

// ============================================================================
// A1: Concurrent Multi-CDN Speed Probe & Ranking Engine
// ============================================================================

#[no_mangle]
pub unsafe extern "C" fn pili_core_cdn_probe_start(req_json: *const c_char) -> u64 {
    let Some(s) = cstr_to_str(req_json) else {
        return 0;
    };
    let Ok(req) = serde_json::from_str::<cdn_probe::ProbeRequest>(s) else {
        return 0;
    };
    cdn_probe::start_probe(shared_runtime(), req)
}

#[no_mangle]
pub extern "C" fn pili_core_cdn_probe_poll(job_id: u64) -> *mut c_char {
    match cdn_probe::poll_probe(job_id) {
        Some(resp) => into_c_string_ptr(
            serde_json::to_string(&resp).unwrap_or_else(|_| "{}".to_string()),
        ),
        None => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn pili_core_cdn_probe_cancel(job_id: u64) {
    cdn_probe::cancel_probe(job_id);
}

#[no_mangle]
pub extern "C" fn pili_core_cdn_probe_remove(job_id: u64) {
    cdn_probe::remove_probe(job_id);
}

// ============================================================================
// A2: High-Concurrency Live Room Danmaku WebSocket + Brotli/Zlib Engine
// ============================================================================

#[no_mangle]
pub unsafe extern "C" fn pili_core_live_connect(config_json: *const c_char) -> u64 {
    let Some(s) = cstr_to_str(config_json) else {
        return 0;
    };
    let Ok(cfg) = serde_json::from_str::<live_danmaku::LiveConfig>(s) else {
        return 0;
    };
    live_danmaku::connect_live(shared_runtime(), cfg)
}

#[no_mangle]
pub extern "C" fn pili_core_live_poll(session_id: u64, max_items: u32) -> *mut c_char {
    match live_danmaku::poll_live_json(session_id, max_items as usize) {
        Some(json) => into_c_string_ptr(json),
        None => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn pili_core_live_close(session_id: u64) {
    live_danmaku::close_live(session_id);
}
