pub mod proxy;

use std::collections::HashMap;
use std::ffi::{c_char, CStr};
use std::sync::OnceLock;

use proxy::ProxyHandle;

static GLOBAL_PROXY: OnceLock<ProxyHandle> = OnceLock::new();

/// Start (or update concurrency of) the background Rust multi-CDN HTTP proxy.
/// Returns the bound local TCP port on 127.0.0.1, or 0 on error.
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

/// Dynamically update concurrent prefetch worker count (1..=8).
#[no_mangle]
pub extern "C" fn pili_core_set_concurrency(concurrency: u32) {
    if let Some(handle) = GLOBAL_PROXY.get() {
        handle.set_concurrency(concurrency.clamp(1, 8) as usize);
    }
}

/// Register a media stream with candidate CDN URLs (JSON array) and request headers (JSON object).
/// Returns a positive stream_id (`http://127.0.0.1:{port}/stream/{stream_id}`), or 0 on error.
#[no_mangle]
pub unsafe extern "C" fn pili_core_register_stream(
    urls_json: *const c_char,
    headers_json: *const c_char,
) -> u64 {
    if urls_json.is_null() {
        return 0;
    }
    let handle = match GLOBAL_PROXY.get() {
        Some(h) => h,
        None => return 0,
    };

    let urls_str = match CStr::from_ptr(urls_json).to_str() {
        Ok(s) => s,
        Err(_) => return 0,
    };
    let urls: Vec<String> = match serde_json::from_str(urls_str) {
        Ok(v) => v,
        Err(_) => return 0,
    };

    let headers: Vec<(String, String)> = if headers_json.is_null() {
        Vec::new()
    } else {
        match CStr::from_ptr(headers_json).to_str() {
            Ok(s) if !s.is_empty() => serde_json::from_str::<HashMap<String, String>>(s)
                .map(|m| m.into_iter().collect())
                .unwrap_or_default(),
            _ => Vec::new(),
        }
    };

    handle.register_stream(urls, headers)
}

/// Write a compact JSON statistics payload into caller-provided `out_buf`.
/// Returns number of bytes written (excluding any NUL terminator), or 0 if not started.
#[no_mangle]
pub unsafe extern "C" fn pili_core_get_stats(out_buf: *mut u8, buf_len: usize) -> usize {
    if out_buf.is_null() || buf_len == 0 {
        return 0;
    }
    let handle = match GLOBAL_PROXY.get() {
        Some(h) => h,
        None => return 0,
    };
    let json = handle.stats_json();
    let bytes = json.as_bytes();
    let copy_len = bytes.len().min(buf_len);
    std::ptr::copy_nonoverlapping(bytes.as_ptr(), out_buf, copy_len);
    copy_len
}
