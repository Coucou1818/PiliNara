use std::collections::{HashMap, HashSet, VecDeque};
use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use flate2::read::ZlibDecoder;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

const MAX_QUEUED_MESSAGES: usize = 2000;
const COALESCE_CMDS: &[&str] = &["WATCHED_CHANGE", "ONLINE_RANK_COUNT"];

#[derive(Debug, Deserialize)]
pub struct LiveConfig {
    pub servers: Vec<String>,
    pub room_id: i64,
    pub uid: i64,
    pub token: String,
    #[serde(default)]
    pub allow_cmds: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct CmdPeek {
    cmd: Option<String>,
}

#[derive(Serialize)]
struct AuthBody<'a> {
    roomid: i64,
    uid: i64,
    protover: u8,
    platform: &'static str,
    #[serde(rename = "type")]
    kind: u8,
    key: &'a str,
}

pub fn make_packet(proto_ver: u16, op: u32, seq: u32, body: &[u8]) -> Vec<u8> {
    let total = (16 + body.len()) as u32;
    let mut out = Vec::with_capacity(total as usize);
    out.extend_from_slice(&total.to_be_bytes());
    out.extend_from_slice(&16u16.to_be_bytes());
    out.extend_from_slice(&proto_ver.to_be_bytes());
    out.extend_from_slice(&op.to_be_bytes());
    out.extend_from_slice(&seq.to_be_bytes());
    out.extend_from_slice(body);
    out
}

pub struct LiveSession {
    connected: AtomicBool,
    reconnects: AtomicU32,
    kept: AtomicU64,
    dropped: AtomicU64,
    closed: AtomicBool,
    close_notify: Notify,
    queue: Mutex<VecDeque<(String, String)>>,
}

impl LiveSession {
    fn new() -> Self {
        Self {
            connected: AtomicBool::new(false),
            reconnects: AtomicU32::new(0),
            kept: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            close_notify: Notify::new(),
            queue: Mutex::new(VecDeque::with_capacity(128)),
        }
    }

    fn enqueue(&self, cmd: String, raw_json: String) {
        if let Ok(mut q) = self.queue.lock() {
            if COALESCE_CMDS.contains(&cmd.as_str()) {
                if let Some(pos) = q.iter().rposition(|(c, _)| c == &cmd) {
                    q[pos].1 = raw_json;
                    return;
                }
            }
            while q.len() >= MAX_QUEUED_MESSAGES {
                q.pop_front();
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
            q.push_back((cmd, raw_json));
        }
    }
}

struct LiveRegistry {
    next_id: AtomicU64,
    sessions: Mutex<HashMap<u64, Arc<LiveSession>>>,
}

static LIVE_REGISTRY: OnceLock<LiveRegistry> = OnceLock::new();

fn registry() -> &'static LiveRegistry {
    LIVE_REGISTRY.get_or_init(|| LiveRegistry {
        next_id: AtomicU64::new(1),
        sessions: Mutex::new(HashMap::new()),
    })
}

pub fn connect_live(rt: &tokio::runtime::Runtime, cfg: LiveConfig) -> u64 {
    if cfg.servers.is_empty() || cfg.room_id <= 0 {
        return 0;
    }
    let reg = registry();
    let session_id = reg.next_id.fetch_add(1, Ordering::Relaxed);
    let session = Arc::new(LiveSession::new());
    if let Ok(mut map) = reg.sessions.lock() {
        map.insert(session_id, Arc::clone(&session));
    }

    let allow_set: HashSet<String> = cfg.allow_cmds.into_iter().collect();
    let servers = cfg.servers;
    let room_id = cfg.room_id;
    let uid = cfg.uid;
    let token = cfg.token;

    rt.spawn(async move {
        run_live_loop(session, servers, room_id, uid, token, allow_set).await;
    });

    session_id
}

pub fn poll_live_json(session_id: u64, max_items: usize) -> Option<String> {
    let session = registry().sessions.lock().ok()?.get(&session_id).cloned()?;
    let limit = max_items.clamp(1, 500);
    let mut drained = Vec::new();
    if let Ok(mut q) = session.queue.lock() {
        while drained.len() < limit {
            match q.pop_front() {
                Some((_, raw)) => drained.push(raw),
                None => break,
            }
        }
    }
    let connected = session.connected.load(Ordering::Relaxed);
    let reconnects = session.reconnects.load(Ordering::Relaxed);
    let kept = session.kept.load(Ordering::Relaxed);
    let dropped = session.dropped.load(Ordering::Relaxed);

    let total_cap: usize = 128 + drained.iter().map(|s| s.len() + 1).sum::<usize>();
    let mut out = String::with_capacity(total_cap);
    use std::fmt::Write as _;
    let _ = write!(
        out,
        r#"{{"connected":{connected},"reconnects":{reconnects},"kept":{kept},"dropped":{dropped},"messages":["#
    );
    for (i, item) in drained.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(item);
    }
    out.push_str("]}");
    Some(out)
}

pub fn close_live(session_id: u64) {
    if let Ok(mut map) = registry().sessions.lock() {
        if let Some(session) = map.remove(&session_id) {
            session.closed.store(true, Ordering::Release);
            session.connected.store(false, Ordering::Release);
            session.close_notify.notify_waiters();
        }
    }
}

async fn run_live_loop(
    session: Arc<LiveSession>,
    servers: Vec<String>,
    room_id: i64,
    uid: i64,
    token: String,
    allow_set: HashSet<String>,
) {
    let auth_body = serde_json::to_vec(&AuthBody {
        roomid: room_id,
        uid,
        protover: 3,
        platform: "web",
        kind: 2,
        key: &token,
    })
    .unwrap_or_default();
    let auth_packet = make_packet(1, 7, 1, &auth_body);

    let mut server_cursor = 0usize;
    let mut backoff_secs = 1u64;
    let mut ever_connected = false;

    while !session.closed.load(Ordering::Acquire) {
        let mut connected_ws = None;
        for _ in 0..servers.len() {
            if session.closed.load(Ordering::Acquire) {
                return;
            }
            let url = &servers[server_cursor % servers.len()];
            server_cursor = server_cursor.wrapping_add(1);

            let connect_res = tokio::select! {
                _ = session.close_notify.notified() => return,
                r = tokio::time::timeout(Duration::from_secs(10), connect_async(url.as_str())) => r,
            };
            if let Ok(Ok((ws, _))) = connect_res {
                connected_ws = Some(ws);
                break;
            }
        }

        let Some(ws) = connected_ws else {
            tokio::select! {
                _ = session.close_notify.notified() => return,
                _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
            }
            backoff_secs = (backoff_secs * 2).min(15);
            continue;
        };

        if ever_connected {
            session.reconnects.fetch_add(1, Ordering::Relaxed);
        }
        ever_connected = true;
        backoff_secs = 1;
        session.connected.store(true, Ordering::Release);

        let (mut write, mut read) = ws.split();
        if write.send(Message::Binary(auth_packet.clone())).await.is_err() {
            session.connected.store(false, Ordering::Release);
            continue;
        }

        let mut auth_ok = false;
        let mut hb_seq = 1u32;
        let mut hb_interval = tokio::time::interval(Duration::from_secs(30));
        hb_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        hb_interval.tick().await;

        loop {
            tokio::select! {
                _ = session.close_notify.notified() => {
                    let _ = write.send(Message::Close(None)).await;
                    session.connected.store(false, Ordering::Release);
                    return;
                }
                _ = hb_interval.tick(), if auth_ok => {
                    let hb = make_packet(1, 2, hb_seq, &[]);
                    hb_seq = hb_seq.wrapping_add(1);
                    if write.send(Message::Binary(hb)).await.is_err() {
                        break;
                    }
                }
                msg = read.next() => {
                    match msg {
                        Some(Ok(Message::Binary(data))) => {
                            if handle_ws_frame(&data, &session, &allow_set) {
                                auth_ok = true;
                            }
                        }
                        Some(Ok(Message::Ping(p))) => {
                            if write.send(Message::Pong(p)).await.is_err() {
                                break;
                            }
                        }
                        Some(Ok(Message::Pong(_))) | Some(Ok(Message::Text(_))) => {}
                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        session.connected.store(false, Ordering::Release);
        if session.closed.load(Ordering::Acquire) {
            return;
        }
        tokio::select! {
            _ = session.close_notify.notified() => return,
            _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
        }
        backoff_secs = (backoff_secs * 2).min(15);
    }
}

pub fn handle_ws_frame(data: &[u8], session: &LiveSession, allow_set: &HashSet<String>) -> bool {
    if data.len() < 16 {
        return false;
    }
    let header_size = u16::from_be_bytes([data[4], data[5]]) as usize;
    let proto_ver = u16::from_be_bytes([data[6], data[7]]);
    let op = u32::from_be_bytes([data[8], data[9], data[10], data[11]]);

    if op == 3 {
        return false;
    }
    if op == 8 {
        return true;
    }
    if header_size < 16 || header_size > data.len() {
        return false;
    }

    match proto_ver {
        0 | 1 => {
            split_subpackets(data, session, allow_set);
        }
        2 => {
            let mut dec = ZlibDecoder::new(&data[16..]);
            let mut out = Vec::new();
            if dec.read_to_end(&mut out).is_ok() {
                split_subpackets(&out, session, allow_set);
            }
        }
        3 => {
            let mut dec = brotli::Decompressor::new(&data[16..], 4096);
            let mut out = Vec::new();
            if dec.read_to_end(&mut out).is_ok() {
                split_subpackets(&out, session, allow_set);
            }
        }
        _ => {}
    }
    false
}

fn split_subpackets(buf: &[u8], session: &LiveSession, allow_set: &HashSet<String>) {
    let mut offset = 0usize;
    while offset + 16 <= buf.len() {
        let total_size = u32::from_be_bytes([
            buf[offset],
            buf[offset + 1],
            buf[offset + 2],
            buf[offset + 3],
        ]) as usize;
        let header_size = u16::from_be_bytes([buf[offset + 4], buf[offset + 5]]) as usize;
        let op = u32::from_be_bytes([
            buf[offset + 8],
            buf[offset + 9],
            buf[offset + 10],
            buf[offset + 11],
        ]);
        if total_size < header_size || header_size < 16 || offset + total_size > buf.len() {
            break;
        }
        let body = &buf[offset + header_size..offset + total_size];
        offset += total_size;

        if op == 3 || op == 8 || body.is_empty() {
            continue;
        }
        if let Ok(peek) = serde_json::from_slice::<CmdPeek>(body) {
            let cmd = peek.cmd.unwrap_or_default();
            if allow_set.is_empty() || allow_set.contains(&cmd) {
                if let Ok(raw_str) = std::str::from_utf8(body) {
                    session.kept.fetch_add(1, Ordering::Relaxed);
                    session.enqueue(cmd, raw_str.to_string());
                }
            } else {
                session.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    #[test]
    fn test_brotli_and_zlib_filtering_and_ws_e2e() {
        let session = LiveSession::new();
        let allow: HashSet<String> = [
            "DANMU_MSG",
            "SUPER_CHAT_MESSAGE",
            "WATCHED_CHANGE",
            "ONLINE_RANK_COUNT",
            "ROOM_CHANGE",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();

        let p1 = make_packet(0, 5, 0, br#"{"cmd":"DANMU_MSG","info":[1,"hello"]}"#);
        let p2 = make_packet(0, 5, 0, br#"{"cmd":"INTERACT_WORD","data":{}}"#);
        let p3 = make_packet(
            0,
            5,
            0,
            br#"{"cmd":"WATCHED_CHANGE","data":{"text_large":"100"}}"#,
        );
        let p4 = make_packet(
            0,
            5,
            0,
            br#"{"cmd":"WATCHED_CHANGE","data":{"text_large":"200"}}"#,
        );

        let mut concat = Vec::new();
        concat.extend_from_slice(&p1);
        concat.extend_from_slice(&p2);
        concat.extend_from_slice(&p3);
        concat.extend_from_slice(&p4);

        let mut compressed_br = Vec::new();
        {
            let mut br_writer = brotli::CompressorWriter::new(&mut compressed_br, 4096, 4, 22);
            br_writer.write_all(&concat).unwrap();
        }
        let outer_br = make_packet(3, 5, 1, &compressed_br);

        handle_ws_frame(&outer_br, &session, &allow);
        assert_eq!(session.dropped.load(Ordering::Relaxed), 1);
        assert_eq!(session.kept.load(Ordering::Relaxed), 3);
        let q = session.queue.lock().unwrap();
        assert_eq!(q.len(), 2);
        assert!(q[1].1.contains("\"200\""));
        drop(q);

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();

        let port = rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::spawn(async move {
                if let Ok((stream, _)) = listener.accept().await {
                    if let Ok(mut ws) = accept_async(stream).await {
                        if let Some(Ok(Message::Binary(auth))) = ws.next().await {
                            let op = u32::from_be_bytes([auth[8], auth[9], auth[10], auth[11]]);
                            assert_eq!(op, 7);
                            let _ = ws
                                .send(Message::Binary(make_packet(1, 8, 1, br#"{"code":0}"#)))
                                .await;
                            let _ = ws.send(Message::Binary(outer_br)).await;
                            tokio::time::sleep(Duration::from_secs(2)).await;
                        }
                    }
                }
            });
            port
        });

        let sid = connect_live(
            &rt,
            LiveConfig {
                servers: vec![format!("ws://127.0.0.1:{port}/sub")],
                room_id: 12345,
                uid: 67890,
                token: "test_token".into(),
                allow_cmds: vec!["DANMU_MSG".into(), "WATCHED_CHANGE".into()],
            },
        );
        assert!(sid > 0);

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut received_msgs = Vec::new();
        while std::time::Instant::now() < deadline {
            if let Some(json_str) = poll_live_json(sid, 100) {
                let v: serde_json::Value = serde_json::from_str(&json_str).unwrap();
                if let Some(arr) = v["messages"].as_array() {
                    received_msgs.extend(arr.iter().cloned());
                }
                if received_msgs.len() >= 2 {
                    break;
                }
            }
            std::thread::sleep(Duration::from_millis(25));
        }

        assert_eq!(received_msgs.len(), 2);
        assert_eq!(received_msgs[0]["cmd"], "DANMU_MSG");
        assert_eq!(received_msgs[1]["cmd"], "WATCHED_CHANGE");
        assert_eq!(received_msgs[1]["data"]["text_large"], "200");

        close_live(sid);
        drop(rt);
    }
}
