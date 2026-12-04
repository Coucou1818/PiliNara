use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;

use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct MuxResult {
    pub ok: bool,
    pub bytes: u64,
    pub duration_ms: u64,
    pub mode: String,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Copy)]
struct BoxHeader {
    start: u64,
    size: u64,
    header_size: u64,
    kind: [u8; 4],
}

impl BoxHeader {
    fn payload_start(&self) -> u64 {
        self.start + self.header_size
    }
    fn payload_size(&self) -> u64 {
        self.size - self.header_size
    }
}

#[derive(Debug, Clone, Copy)]
struct MemBox {
    start: usize,
    header_size: usize,
    end: usize,
    kind: [u8; 4],
}

impl MemBox {
    fn payload<'a>(&self, buf: &'a [u8]) -> &'a [u8] {
        &buf[self.start + self.header_size..self.end]
    }
    fn full<'a>(&self, buf: &'a [u8]) -> &'a [u8] {
        &buf[self.start..self.end]
    }
}

fn read_u32_be(b: &[u8], off: usize) -> Option<u32> {
    let s = b.get(off..off + 4)?;
    Some(u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
}

fn read_u64_be(b: &[u8], off: usize) -> Option<u64> {
    let s = b.get(off..off + 8)?;
    Some(u64::from_be_bytes([
        s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
    ]))
}

fn write_u32_be(b: &mut [u8], off: usize, v: u32) {
    if let Some(s) = b.get_mut(off..off + 4) {
        s.copy_from_slice(&v.to_be_bytes());
    }
}

fn write_u64_be(b: &mut [u8], off: usize, v: u64) {
    if let Some(s) = b.get_mut(off..off + 8) {
        s.copy_from_slice(&v.to_be_bytes());
    }
}

fn read_top_boxes<R: Read + Seek>(reader: &mut R, file_len: u64) -> io::Result<Vec<BoxHeader>> {
    let mut out = Vec::new();
    let mut pos = 0u64;
    let mut hdr8 = [0u8; 8];
    let mut ext8 = [0u8; 8];
    while pos + 8 <= file_len {
        reader.seek(SeekFrom::Start(pos))?;
        reader.read_exact(&mut hdr8)?;
        let size32 = u32::from_be_bytes([hdr8[0], hdr8[1], hdr8[2], hdr8[3]]) as u64;
        let kind = [hdr8[4], hdr8[5], hdr8[6], hdr8[7]];
        let (size, header_size) = if size32 == 1 {
            if pos + 16 > file_len {
                break;
            }
            reader.read_exact(&mut ext8)?;
            (u64::from_be_bytes(ext8), 16u64)
        } else if size32 == 0 {
            (file_len - pos, 8u64)
        } else {
            (size32, 8u64)
        };
        if size < header_size || pos + size > file_len {
            break;
        }
        out.push(BoxHeader {
            start: pos,
            size,
            header_size,
            kind,
        });
        pos += size;
    }
    Ok(out)
}

fn read_exact_at<R: Read + Seek>(reader: &mut R, offset: u64, len: usize) -> io::Result<Vec<u8>> {
    reader.seek(SeekFrom::Start(offset))?;
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf)?;
    Ok(buf)
}

fn parse_mem_boxes(buf: &[u8]) -> Vec<MemBox> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos + 8 <= buf.len() {
        let size32 = read_u32_be(buf, pos).unwrap_or(0) as usize;
        let kind = [buf[pos + 4], buf[pos + 5], buf[pos + 6], buf[pos + 7]];
        let (size, header_size) = if size32 == 1 {
            if pos + 16 > buf.len() {
                break;
            }
            let sz64 = read_u64_be(buf, pos + 8).unwrap_or(0);
            if sz64 > buf.len() as u64 {
                break;
            }
            (sz64 as usize, 16usize)
        } else if size32 == 0 {
            (buf.len() - pos, 8usize)
        } else {
            (size32, 8usize)
        };
        if size < header_size || pos + size > buf.len() {
            break;
        }
        out.push(MemBox {
            start: pos,
            header_size,
            end: pos + size,
            kind,
        });
        pos += size;
    }
    out
}

fn wrap_box(kind: [u8; 4], payload: &[u8]) -> Vec<u8> {
    let total = 8u64 + payload.len() as u64;
    let mut out = Vec::with_capacity(total as usize);
    if total <= u32::MAX as u64 {
        out.extend_from_slice(&(total as u32).to_be_bytes());
        out.extend_from_slice(&kind);
    } else {
        let total64 = 16u64 + payload.len() as u64;
        out.extend_from_slice(&1u32.to_be_bytes());
        out.extend_from_slice(&kind);
        out.extend_from_slice(&total64.to_be_bytes());
    }
    out.extend_from_slice(payload);
    out
}

fn copy_range<R: Read + Seek, W: Write>(
    src: &mut R,
    dst: &mut W,
    offset: u64,
    mut len: u64,
) -> io::Result<()> {
    src.seek(SeekFrom::Start(offset))?;
    let mut buf = [0u8; 64 * 1024];
    while len > 0 {
        let to_read = (len as usize).min(buf.len());
        let n = src.read(&mut buf[..to_read])?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "unexpected EOF while copying mdat",
            ));
        }
        dst.write_all(&buf[..n])?;
        len -= n as u64;
    }
    Ok(())
}

fn parse_mvhd_info(mvhd_payload: &[u8]) -> Option<(u32, u64)> {
    let version = *mvhd_payload.first()?;
    if version == 0 {
        Some((
            read_u32_be(mvhd_payload, 12)?,
            read_u32_be(mvhd_payload, 16)? as u64,
        ))
    } else if version == 1 {
        Some((read_u32_be(mvhd_payload, 20)?, read_u64_be(mvhd_payload, 24)?))
    } else {
        None
    }
}

fn build_patched_mvhd(
    mvhd_payload: &[u8],
    new_duration: u64,
    next_track_id: u32,
) -> Result<Vec<u8>, String> {
    if mvhd_payload.len() < 100 {
        return Err("invalid mvhd payload".to_string());
    }
    let version = mvhd_payload[0];
    let mut payload = mvhd_payload.to_vec();
    if version == 0 {
        if new_duration <= u32::MAX as u64 {
            write_u32_be(&mut payload, 16, new_duration as u32);
            write_u32_be(&mut payload, 96, next_track_id);
        } else {
            let mut v1 = Vec::with_capacity(112);
            v1.push(1);
            v1.extend_from_slice(&payload[1..4]);
            v1.extend_from_slice(&(read_u32_be(&payload, 4).unwrap_or(0) as u64).to_be_bytes());
            v1.extend_from_slice(&(read_u32_be(&payload, 8).unwrap_or(0) as u64).to_be_bytes());
            v1.extend_from_slice(&payload[12..16]);
            v1.extend_from_slice(&new_duration.to_be_bytes());
            v1.extend_from_slice(&payload[20..96]);
            v1.extend_from_slice(&next_track_id.to_be_bytes());
            payload = v1;
        }
    } else if version == 1 && payload.len() >= 112 {
        write_u64_be(&mut payload, 24, new_duration);
        write_u32_be(&mut payload, 108, next_track_id);
    } else {
        return Err("unsupported mvhd version".to_string());
    }
    Ok(wrap_box(*b"mvhd", &payload))
}

fn extract_trak_mdhd_timescale_duration(trak_payload: &[u8]) -> (u32, u64) {
    for child in parse_mem_boxes(trak_payload) {
        if &child.kind == b"mdia" {
            for mchild in parse_mem_boxes(child.payload(trak_payload)) {
                if &mchild.kind == b"mdhd" {
                    let p = mchild.payload(child.payload(trak_payload));
                    if let Some(&v) = p.first() {
                        if v == 0 && p.len() >= 20 {
                            let ts = read_u32_be(p, 12).unwrap_or(1000).max(1);
                            let dur = read_u32_be(p, 16).unwrap_or(0) as u64;
                            return (ts, dur);
                        } else if v == 1 && p.len() >= 32 {
                            let ts = read_u32_be(p, 20).unwrap_or(1000).max(1);
                            let dur = read_u64_be(p, 24).unwrap_or(0);
                            return (ts, dur);
                        }
                    }
                }
            }
        }
    }
    (1000, 0)
}

fn patch_trak_box(
    trak_payload: &[u8],
    new_track_id: u32,
    new_tkhd_duration: Option<u64>,
) -> Vec<u8> {
    let mut out_payload = Vec::with_capacity(trak_payload.len());
    for child in parse_mem_boxes(trak_payload) {
        if &child.kind == b"tkhd" {
            let mut p = child.payload(trak_payload).to_vec();
            if let Some(&v) = p.first() {
                if v == 0 && p.len() >= 24 {
                    write_u32_be(&mut p, 12, new_track_id);
                    if let Some(d) = new_tkhd_duration {
                        write_u32_be(&mut p, 20, d.min(u32::MAX as u64) as u32);
                    }
                } else if v == 1 && p.len() >= 36 {
                    write_u32_be(&mut p, 20, new_track_id);
                    if let Some(d) = new_tkhd_duration {
                        write_u64_be(&mut p, 28, d);
                    }
                }
            }
            out_payload.extend_from_slice(&wrap_box(*b"tkhd", &p));
        } else {
            out_payload.extend_from_slice(child.full(trak_payload));
        }
    }
    wrap_box(*b"trak", &out_payload)
}

fn extract_or_build_trex(moov_payload: &[u8], new_track_id: u32) -> (Vec<u8>, u32) {
    for child in parse_mem_boxes(moov_payload) {
        if &child.kind == b"mvex" {
            let mp = child.payload(moov_payload);
            for mc in parse_mem_boxes(mp) {
                if &mc.kind == b"trex" {
                    let mut p = mc.payload(mp).to_vec();
                    if p.len() >= 24 {
                        write_u32_be(&mut p, 4, new_track_id);
                        let def_dur = read_u32_be(&p, 12).unwrap_or(0);
                        return (wrap_box(*b"trex", &p), def_dur);
                    }
                }
            }
        }
    }
    let mut p = vec![0u8; 24];
    write_u32_be(&mut p, 4, new_track_id);
    write_u32_be(&mut p, 8, 1);
    (wrap_box(*b"trex", &p), 0)
}

fn build_mehd(fragment_duration: u64) -> Vec<u8> {
    let mut p = Vec::with_capacity(12);
    p.push(1);
    p.extend_from_slice(&[0, 0, 0]);
    p.extend_from_slice(&fragment_duration.to_be_bytes());
    wrap_box(*b"mehd", &p)
}

fn build_ftyp() -> Vec<u8> {
    let mut p = Vec::with_capacity(32);
    p.extend_from_slice(b"iso5");
    p.extend_from_slice(&512u32.to_be_bytes());
    p.extend_from_slice(b"isom");
    p.extend_from_slice(b"iso5");
    p.extend_from_slice(b"iso6");
    p.extend_from_slice(b"mp41");
    p.extend_from_slice(b"dash");
    wrap_box(*b"ftyp", &p)
}

struct FragmentRef {
    track_id: u32,
    is_audio: bool,
    moof_offset: u64,
    moof_size: u64,
    mdat_offset: u64,
    mdat_size: u64,
    decode_time_raw: u64,
    decode_time_sec: f64,
}

fn inspect_moof_timing(moof_bytes: &[u8], trex_default_dur: u32) -> (u64, u64) {
    let mut decode_time = 0u64;
    let mut total_dur = 0u64;
    if moof_bytes.len() < 8 {
        return (0, 0);
    }
    let moof_payload = &moof_bytes[8..];
    for child in parse_mem_boxes(moof_payload) {
        if &child.kind == b"traf" {
            let tp = child.payload(moof_payload);
            let mut default_sample_dur = trex_default_dur;
            for tc in parse_mem_boxes(tp) {
                let p = tc.payload(tp);
                match &tc.kind {
                    b"tfhd" if p.len() >= 8 => {
                        let flags = u32::from_be_bytes([0, p[1], p[2], p[3]]);
                        let mut cur = 8usize;
                        if flags & 0x000001 != 0 {
                            cur += 8;
                        }
                        if flags & 0x000002 != 0 {
                            cur += 4;
                        }
                        if flags & 0x000008 != 0 {
                            if let Some(d) = read_u32_be(p, cur) {
                                default_sample_dur = d;
                            }
                        }
                    }
                    b"tfdt" if p.len() >= 8 => {
                        let v = p[0];
                        if v == 0 {
                            decode_time = read_u32_be(p, 4).unwrap_or(0) as u64;
                        } else if v == 1 && p.len() >= 12 {
                            decode_time = read_u64_be(p, 4).unwrap_or(0);
                        }
                    }
                    b"trun" if p.len() >= 8 => {
                        let flags = u32::from_be_bytes([0, p[1], p[2], p[3]]);
                        let sample_count = read_u32_be(p, 4).unwrap_or(0);
                        let mut cur = 8usize;
                        if flags & 0x000001 != 0 {
                            cur += 4;
                        }
                        if flags & 0x000004 != 0 {
                            cur += 4;
                        }
                        let has_dur = flags & 0x000100 != 0;
                        let has_size = flags & 0x000200 != 0;
                        let has_flags = flags & 0x000400 != 0;
                        let has_cto = flags & 0x000800 != 0;
                        if !has_dur {
                            total_dur += sample_count as u64 * default_sample_dur as u64;
                        } else {
                            let stride = 4
                                + if has_size { 4 } else { 0 }
                                + if has_flags { 4 } else { 0 }
                                + if has_cto { 4 } else { 0 };
                            for _ in 0..sample_count {
                                if cur + 4 > p.len() {
                                    break;
                                }
                                total_dur += read_u32_be(p, cur).unwrap_or(0) as u64;
                                cur += stride;
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    (decode_time, total_dur)
}

fn patch_moof_in_place(
    moof_bytes: &mut [u8],
    new_seq: u32,
    new_track_id: u32,
    orig_moof_offset: u64,
    new_moof_offset: u64,
) {
    if moof_bytes.len() < 8 {
        return;
    }
    let header_len = if read_u32_be(moof_bytes, 0) == Some(1) {
        16
    } else {
        8
    };
    if moof_bytes.len() <= header_len {
        return;
    }
    let children = parse_mem_boxes(&moof_bytes[header_len..]);
    for child in children {
        let abs_start = header_len + child.start;
        let payload_start = abs_start + child.header_size;
        let abs_end = header_len + child.end;
        if &child.kind == b"mfhd" {
            if abs_end >= payload_start + 8 {
                write_u32_be(moof_bytes, payload_start + 4, new_seq);
            }
        } else if &child.kind == b"traf" {
            let traf_children = parse_mem_boxes(&moof_bytes[payload_start..abs_end]);
            for tc in traf_children {
                if &tc.kind == b"tfhd" {
                    let tfhd_p = payload_start + tc.start + tc.header_size;
                    let tfhd_end = payload_start + tc.end;
                    if tfhd_end >= tfhd_p + 8 {
                        let flags = u32::from_be_bytes([
                            0,
                            moof_bytes[tfhd_p + 1],
                            moof_bytes[tfhd_p + 2],
                            moof_bytes[tfhd_p + 3],
                        ]);
                        write_u32_be(moof_bytes, tfhd_p + 4, new_track_id);
                        if (flags & 0x000001 != 0) && tfhd_end >= tfhd_p + 16 {
                            if let Some(orig_base) = read_u64_be(moof_bytes, tfhd_p + 8) {
                                let new_base = if orig_base >= orig_moof_offset {
                                    new_moof_offset + (orig_base - orig_moof_offset)
                                } else {
                                    new_moof_offset
                                };
                                write_u64_be(moof_bytes, tfhd_p + 8, new_base);
                            }
                        }
                    }
                }
            }
        }
    }
}

fn build_tfra(track_id: u32, entries: &[(u64, u64)]) -> Vec<u8> {
    let mut p = Vec::with_capacity(16 + entries.len() * 19);
    p.push(1);
    p.extend_from_slice(&[0, 0, 0]);
    p.extend_from_slice(&track_id.to_be_bytes());
    p.extend_from_slice(&0u32.to_be_bytes());
    p.extend_from_slice(&(entries.len() as u32).to_be_bytes());
    for &(time, moof_offset) in entries {
        p.extend_from_slice(&time.to_be_bytes());
        p.extend_from_slice(&moof_offset.to_be_bytes());
        p.push(1);
        p.push(1);
        p.push(1);
    }
    wrap_box(*b"tfra", &p)
}

fn build_mfra(video_entries: &[(u64, u64)], audio_entries: &[(u64, u64)]) -> Vec<u8> {
    let v_tfra = build_tfra(1, video_entries);
    let a_tfra = build_tfra(2, audio_entries);
    let total_mfra_size = (8 + v_tfra.len() + a_tfra.len() + 16) as u32;
    let mut mfro_p = Vec::with_capacity(8);
    mfro_p.extend_from_slice(&0u32.to_be_bytes());
    mfro_p.extend_from_slice(&total_mfra_size.to_be_bytes());
    let mfro = wrap_box(*b"mfro", &mfro_p);

    let mut payload = Vec::with_capacity(v_tfra.len() + a_tfra.len() + mfro.len());
    payload.extend_from_slice(&v_tfra);
    payload.extend_from_slice(&a_tfra);
    payload.extend_from_slice(&mfro);
    wrap_box(*b"mfra", &payload)
}

fn collect_fragments<R: Read + Seek>(
    reader: &mut R,
    top_boxes: &[BoxHeader],
    track_id: u32,
    is_audio: bool,
    timescale: u32,
    trex_default_dur: u32,
) -> io::Result<(Vec<FragmentRef>, u64)> {
    let mut frags = Vec::new();
    let mut max_end_raw = 0u64;
    let mut i = 0;
    while i < top_boxes.len() {
        if &top_boxes[i].kind == b"moof" {
            let moof = top_boxes[i];
            if i + 1 < top_boxes.len() && &top_boxes[i + 1].kind == b"mdat" {
                let mdat = top_boxes[i + 1];
                let moof_bytes = read_exact_at(reader, moof.start, moof.size as usize)?;
                let (decode_raw, dur_raw) = inspect_moof_timing(&moof_bytes, trex_default_dur);
                let end_raw = decode_raw.saturating_add(dur_raw);
                if end_raw > max_end_raw {
                    max_end_raw = end_raw;
                }
                frags.push(FragmentRef {
                    track_id,
                    is_audio,
                    moof_offset: moof.start,
                    moof_size: moof.size,
                    mdat_offset: mdat.start,
                    mdat_size: mdat.size,
                    decode_time_raw: decode_raw,
                    decode_time_sec: decode_raw as f64 / timescale.max(1) as f64,
                });
                i += 2;
                continue;
            }
        }
        i += 1;
    }
    Ok((frags, max_end_raw))
}

fn shift_trak_chunk_offsets(box_bytes: &[u8], delta: i64) -> Vec<u8> {
    if box_bytes.len() < 8 {
        return box_bytes.to_vec();
    }
    let header_len = if read_u32_be(box_bytes, 0) == Some(1) {
        16
    } else {
        8
    };
    let kind = [box_bytes[4], box_bytes[5], box_bytes[6], box_bytes[7]];
    let payload = &box_bytes[header_len..];

    match &kind {
        b"trak" | b"mdia" | b"minf" | b"stbl" => {
            let mut out_p = Vec::with_capacity(payload.len());
            for child in parse_mem_boxes(payload) {
                let shifted = shift_trak_chunk_offsets(child.full(payload), delta);
                out_p.extend_from_slice(&shifted);
            }
            wrap_box(kind, &out_p)
        }
        b"stco" if payload.len() >= 8 => {
            let count = read_u32_be(payload, 4).unwrap_or(0) as usize;
            let mut need_co64 = false;
            let mut offsets = Vec::with_capacity(count);
            for i in 0..count {
                if let Some(orig) = read_u32_be(payload, 8 + i * 4) {
                    let shifted = (orig as i64 + delta).max(0) as u64;
                    if shifted > u32::MAX as u64 {
                        need_co64 = true;
                    }
                    offsets.push(shifted);
                }
            }
            if !need_co64 {
                let mut p = Vec::with_capacity(8 + offsets.len() * 4);
                p.extend_from_slice(&payload[0..4]);
                p.extend_from_slice(&(offsets.len() as u32).to_be_bytes());
                for o in offsets {
                    p.extend_from_slice(&(o as u32).to_be_bytes());
                }
                wrap_box(*b"stco", &p)
            } else {
                let mut p = Vec::with_capacity(8 + offsets.len() * 8);
                p.extend_from_slice(&payload[0..4]);
                p.extend_from_slice(&(offsets.len() as u32).to_be_bytes());
                for o in offsets {
                    p.extend_from_slice(&o.to_be_bytes());
                }
                wrap_box(*b"co64", &p)
            }
        }
        b"co64" if payload.len() >= 8 => {
            let count = read_u32_be(payload, 4).unwrap_or(0) as usize;
            let mut p = Vec::with_capacity(8 + count * 8);
            p.extend_from_slice(&payload[0..4]);
            p.extend_from_slice(&(count as u32).to_be_bytes());
            for i in 0..count {
                if let Some(orig) = read_u64_be(payload, 8 + i * 8) {
                    let shifted = (orig as i128 + delta as i128).max(0) as u64;
                    p.extend_from_slice(&shifted.to_be_bytes());
                }
            }
            wrap_box(*b"co64", &p)
        }
        _ => box_bytes.to_vec(),
    }
}

pub fn mux_to_mp4(video_path: &str, audio_path: Option<&str>, output_path: &str) -> MuxResult {
    match mux_to_mp4_inner(video_path, audio_path, output_path) {
        Ok((bytes, duration_ms, mode)) => MuxResult {
            ok: true,
            bytes,
            duration_ms,
            mode,
            error: None,
        },
        Err(e) => MuxResult {
            ok: false,
            bytes: 0,
            duration_ms: 0,
            mode: String::new(),
            error: Some(e),
        },
    }
}

fn mux_to_mp4_inner(
    video_path: &str,
    audio_path: Option<&str>,
    output_path: &str,
) -> Result<(u64, u64, String), String> {
    let out_p = Path::new(output_path);
    if let Some(parent) = out_p.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).map_err(|e| format!("create output dir failed: {e}"))?;
        }
    }
    let tmp_path = out_p.with_extension("mp4.tmp");

    let audio_valid = audio_path
        .map(str::trim)
        .filter(|s| !s.is_empty() && Path::new(s).exists());

    let res = match audio_valid {
        None => {
            let mut src = BufReader::new(
                File::open(video_path).map_err(|e| format!("open video failed: {e}"))?,
            );
            let mut dst = BufWriter::new(
                File::create(&tmp_path).map_err(|e| format!("create tmp failed: {e}"))?,
            );
            let bytes = io::copy(&mut src, &mut dst).map_err(|e| format!("copy failed: {e}"))?;
            dst.flush().map_err(|e| format!("flush failed: {e}"))?;
            Ok((bytes, 0u64, "copy".to_string()))
        }
        Some(a_path) => mux_two_tracks(video_path, a_path, &tmp_path),
    };

    match res {
        Ok(tuple) => {
            if out_p.exists() {
                let _ = fs::remove_file(out_p);
            }
            fs::rename(&tmp_path, out_p).map_err(|e| {
                let _ = fs::remove_file(&tmp_path);
                format!("rename output failed: {e}")
            })?;
            Ok(tuple)
        }
        Err(e) => {
            let _ = fs::remove_file(&tmp_path);
            Err(e)
        }
    }
}

fn mux_two_tracks(
    video_path: &str,
    audio_path: &str,
    tmp_out: &Path,
) -> Result<(u64, u64, String), String> {
    let mut v_file =
        BufReader::new(File::open(video_path).map_err(|e| format!("open video failed: {e}"))?);
    let mut a_file =
        BufReader::new(File::open(audio_path).map_err(|e| format!("open audio failed: {e}"))?);

    let v_len = v_file
        .get_ref()
        .metadata()
        .map_err(|e| format!("stat video failed: {e}"))?
        .len();
    let a_len = a_file
        .get_ref()
        .metadata()
        .map_err(|e| format!("stat audio failed: {e}"))?
        .len();

    let v_boxes =
        read_top_boxes(&mut v_file, v_len).map_err(|e| format!("parse video boxes: {e}"))?;
    let a_boxes =
        read_top_boxes(&mut a_file, a_len).map_err(|e| format!("parse audio boxes: {e}"))?;

    let v_moov_hdr = v_boxes
        .iter()
        .find(|b| &b.kind == b"moov")
        .copied()
        .ok_or_else(|| "video missing moov box".to_string())?;
    let a_moov_hdr = a_boxes
        .iter()
        .find(|b| &b.kind == b"moov")
        .copied()
        .ok_or_else(|| "audio missing moov box".to_string())?;

    let v_moov_payload = read_exact_at(
        &mut v_file,
        v_moov_hdr.payload_start(),
        v_moov_hdr.payload_size() as usize,
    )
    .map_err(|e| format!("read video moov: {e}"))?;
    let a_moov_payload = read_exact_at(
        &mut a_file,
        a_moov_hdr.payload_start(),
        a_moov_hdr.payload_size() as usize,
    )
    .map_err(|e| format!("read audio moov: {e}"))?;

    let v_moov_children = parse_mem_boxes(&v_moov_payload);
    let a_moov_children = parse_mem_boxes(&a_moov_payload);

    let v_mvhd = v_moov_children
        .iter()
        .find(|b| &b.kind == b"mvhd")
        .ok_or_else(|| "video moov missing mvhd".to_string())?;
    let v_trak = v_moov_children
        .iter()
        .find(|b| &b.kind == b"trak")
        .ok_or_else(|| "video moov missing trak".to_string())?;
    let a_trak = a_moov_children
        .iter()
        .find(|b| &b.kind == b"trak")
        .ok_or_else(|| "audio moov missing trak".to_string())?;

    let (mvhd_ts, mvhd_dur) = parse_mvhd_info(v_mvhd.payload(&v_moov_payload)).unwrap_or((1000, 0));
    let mvhd_ts = mvhd_ts.max(1);
    let (v_ts, v_mdhd_dur) = extract_trak_mdhd_timescale_duration(v_trak.payload(&v_moov_payload));
    let (a_ts, a_mdhd_dur) = extract_trak_mdhd_timescale_duration(a_trak.payload(&a_moov_payload));

    let v_has_moof = v_boxes.iter().any(|b| &b.kind == b"moof");
    let a_has_moof = a_boxes.iter().any(|b| &b.kind == b"moof");

    if v_has_moof && a_has_moof {
        let (v_trex, v_trex_dur) = extract_or_build_trex(&v_moov_payload, 1);
        let (a_trex, a_trex_dur) = extract_or_build_trex(&a_moov_payload, 2);

        let (v_frags, v_frag_end) =
            collect_fragments(&mut v_file, &v_boxes, 1, false, v_ts, v_trex_dur)
                .map_err(|e| format!("scan video fragments: {e}"))?;
        let (a_frags, a_frag_end) =
            collect_fragments(&mut a_file, &a_boxes, 2, true, a_ts, a_trex_dur)
                .map_err(|e| format!("scan audio fragments: {e}"))?;

        let v_sec = (v_frag_end.max(v_mdhd_dur) as f64) / (v_ts as f64);
        let a_sec = (a_frag_end.max(a_mdhd_dur) as f64) / (a_ts as f64);
        let mvhd_sec = (mvhd_dur as f64) / (mvhd_ts as f64);
        let total_sec = v_sec.max(a_sec).max(mvhd_sec);
        let total_mvhd_dur = (total_sec * mvhd_ts as f64).round() as u64;
        let duration_ms = (total_sec * 1000.0).round() as u64;

        let new_mvhd = build_patched_mvhd(v_mvhd.payload(&v_moov_payload), total_mvhd_dur, 3)?;
        let new_v_trak = patch_trak_box(v_trak.payload(&v_moov_payload), 1, Some(total_mvhd_dur));
        let new_a_trak = patch_trak_box(a_trak.payload(&a_moov_payload), 2, Some(total_mvhd_dur));

        let mut mvex_payload = Vec::new();
        if total_mvhd_dur > 0 {
            mvex_payload.extend_from_slice(&build_mehd(total_mvhd_dur));
        }
        mvex_payload.extend_from_slice(&v_trex);
        mvex_payload.extend_from_slice(&a_trex);
        let new_mvex = wrap_box(*b"mvex", &mvex_payload);

        let mut moov_payload = Vec::with_capacity(
            new_mvhd.len() + new_v_trak.len() + new_a_trak.len() + new_mvex.len(),
        );
        moov_payload.extend_from_slice(&new_mvhd);
        moov_payload.extend_from_slice(&new_v_trak);
        moov_payload.extend_from_slice(&new_a_trak);
        moov_payload.extend_from_slice(&new_mvex);
        let new_moov = wrap_box(*b"moov", &moov_payload);
        let ftyp = build_ftyp();

        let mut all_frags = Vec::with_capacity(v_frags.len() + a_frags.len());
        all_frags.extend(v_frags);
        all_frags.extend(a_frags);
        all_frags.sort_by(|a, b| {
            a.decode_time_sec
                .total_cmp(&b.decode_time_sec)
                .then_with(|| a.track_id.cmp(&b.track_id))
        });

        let mut out = BufWriter::with_capacity(
            256 * 1024,
            File::create(tmp_out).map_err(|e| format!("create tmp mp4: {e}"))?,
        );
        let mut cursor = 0u64;
        out.write_all(&ftyp).map_err(|e| format!("write ftyp: {e}"))?;
        cursor += ftyp.len() as u64;
        out.write_all(&new_moov)
            .map_err(|e| format!("write moov: {e}"))?;
        cursor += new_moov.len() as u64;

        let mut v_tfra_entries = Vec::new();
        let mut a_tfra_entries = Vec::new();
        let mut seq = 1u32;

        for frag in &all_frags {
            let new_moof_offset = cursor;
            let src = if frag.is_audio { &mut a_file } else { &mut v_file };
            let mut moof_bytes = read_exact_at(src, frag.moof_offset, frag.moof_size as usize)
                .map_err(|e| format!("read moof: {e}"))?;
            patch_moof_in_place(
                &mut moof_bytes,
                seq,
                frag.track_id,
                frag.moof_offset,
                new_moof_offset,
            );
            seq = seq.wrapping_add(1);

            if frag.is_audio {
                a_tfra_entries.push((frag.decode_time_raw, new_moof_offset));
            } else {
                v_tfra_entries.push((frag.decode_time_raw, new_moof_offset));
            }

            out.write_all(&moof_bytes)
                .map_err(|e| format!("write moof: {e}"))?;
            cursor += moof_bytes.len() as u64;

            copy_range(src, &mut out, frag.mdat_offset, frag.mdat_size)
                .map_err(|e| format!("copy mdat: {e}"))?;
            cursor += frag.mdat_size;
        }

        let mfra = build_mfra(&v_tfra_entries, &a_tfra_entries);
        out.write_all(&mfra).map_err(|e| format!("write mfra: {e}"))?;
        cursor += mfra.len() as u64;
        out.flush().map_err(|e| format!("flush output: {e}"))?;
        let _ = out.get_ref().sync_data();

        return Ok((cursor, duration_ms, "fmp4".to_string()));
    }

    let v_mdat = v_boxes
        .iter()
        .find(|b| &b.kind == b"mdat")
        .copied()
        .ok_or_else(|| "video missing mdat".to_string())?;
    let a_mdat = a_boxes
        .iter()
        .find(|b| &b.kind == b"mdat")
        .copied()
        .ok_or_else(|| "audio missing mdat".to_string())?;

    let v_sec = (v_mdhd_dur as f64) / (v_ts as f64);
    let a_sec = (a_mdhd_dur as f64) / (a_ts as f64);
    let mvhd_sec = (mvhd_dur as f64) / (mvhd_ts as f64);
    let total_sec = v_sec.max(a_sec).max(mvhd_sec);
    let total_mvhd_dur = (total_sec * mvhd_ts as f64).round() as u64;
    let duration_ms = (total_sec * 1000.0).round() as u64;

    let ftyp = build_ftyp();
    let new_mvhd = build_patched_mvhd(v_mvhd.payload(&v_moov_payload), total_mvhd_dur, 3)?;
    let v_trak_base = patch_trak_box(v_trak.payload(&v_moov_payload), 1, None);
    let a_trak_base = patch_trak_box(a_trak.payload(&a_moov_payload), 2, None);

    let mut v_trak_final = v_trak_base.clone();
    let mut a_trak_final = a_trak_base.clone();
    let moov_final;
    loop {
        let moov_len = 8 + new_mvhd.len() + v_trak_final.len() + a_trak_final.len();
        let new_v_mdat_offset = ftyp.len() as u64 + moov_len as u64;
        let new_a_mdat_offset = new_v_mdat_offset + v_mdat.size;
        let v_delta = new_v_mdat_offset as i64 - v_mdat.start as i64;
        let a_delta = new_a_mdat_offset as i64 - a_mdat.start as i64;

        let next_v = shift_trak_chunk_offsets(&v_trak_base, v_delta);
        let next_a = shift_trak_chunk_offsets(&a_trak_base, a_delta);
        if next_v.len() == v_trak_final.len() && next_a.len() == a_trak_final.len() {
            v_trak_final = next_v;
            a_trak_final = next_a;
            let mut mp =
                Vec::with_capacity(new_mvhd.len() + v_trak_final.len() + a_trak_final.len());
            mp.extend_from_slice(&new_mvhd);
            mp.extend_from_slice(&v_trak_final);
            mp.extend_from_slice(&a_trak_final);
            moov_final = wrap_box(*b"moov", &mp);
            break;
        }
        v_trak_final = next_v;
        a_trak_final = next_a;
    }

    let mut out = BufWriter::with_capacity(
        256 * 1024,
        File::create(tmp_out).map_err(|e| format!("create tmp mp4: {e}"))?,
    );
    out.write_all(&ftyp).map_err(|e| format!("write ftyp: {e}"))?;
    out.write_all(&moov_final)
        .map_err(|e| format!("write moov: {e}"))?;
    copy_range(&mut v_file, &mut out, v_mdat.start, v_mdat.size)
        .map_err(|e| format!("copy video mdat: {e}"))?;
    copy_range(&mut a_file, &mut out, a_mdat.start, a_mdat.size)
        .map_err(|e| format!("copy audio mdat: {e}"))?;
    out.flush().map_err(|e| format!("flush output: {e}"))?;
    let total_bytes = ftyp.len() as u64 + moov_final.len() as u64 + v_mdat.size + a_mdat.size;
    Ok((total_bytes, duration_ms, "mp4".to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_mvhd_v0(timescale: u32, duration: u32, next_track_id: u32) -> Vec<u8> {
        let mut p = vec![0u8; 100];
        write_u32_be(&mut p, 12, timescale);
        write_u32_be(&mut p, 16, duration);
        write_u32_be(&mut p, 20, 0x00010000);
        p[24] = 1;
        write_u32_be(&mut p, 96, next_track_id);
        wrap_box(*b"mvhd", &p)
    }

    fn make_tkhd_v0(track_id: u32, duration: u32) -> Vec<u8> {
        let mut p = vec![0u8; 84];
        p[3] = 3;
        write_u32_be(&mut p, 12, track_id);
        write_u32_be(&mut p, 20, duration);
        wrap_box(*b"tkhd", &p)
    }

    fn make_mdhd_v0(timescale: u32, duration: u32) -> Vec<u8> {
        let mut p = vec![0u8; 24];
        write_u32_be(&mut p, 12, timescale);
        write_u32_be(&mut p, 16, duration);
        wrap_box(*b"mdhd", &p)
    }

    fn make_trex(track_id: u32, def_dur: u32) -> Vec<u8> {
        let mut p = vec![0u8; 24];
        write_u32_be(&mut p, 4, track_id);
        write_u32_be(&mut p, 8, 1);
        write_u32_be(&mut p, 12, def_dur);
        wrap_box(*b"trex", &p)
    }

    fn make_moof(
        seq: u32,
        track_id: u32,
        tfdt_time: u64,
        sample_count: u32,
        data_len: u32,
    ) -> Vec<u8> {
        let mut mfhd_p = vec![0u8; 8];
        write_u32_be(&mut mfhd_p, 4, seq);
        let mfhd = wrap_box(*b"mfhd", &mfhd_p);

        let mut tfhd_p = vec![0u8; 8];
        tfhd_p[1] = 0x02;
        write_u32_be(&mut tfhd_p, 4, track_id);
        let tfhd = wrap_box(*b"tfhd", &tfhd_p);

        let mut tfdt_p = vec![0u8; 12];
        tfdt_p[0] = 1;
        write_u64_be(&mut tfdt_p, 4, tfdt_time);
        let tfdt = wrap_box(*b"tfdt", &tfdt_p);

        let mut trun_p = vec![0u8; 12 + sample_count as usize * 4];
        trun_p[2] = 0x02;
        trun_p[3] = 0x01;
        write_u32_be(&mut trun_p, 4, sample_count);
        write_u32_be(&mut trun_p, 8, 0);
        for i in 0..sample_count as usize {
            write_u32_be(&mut trun_p, 12 + i * 4, data_len / sample_count);
        }
        let trun = wrap_box(*b"trun", &trun_p);

        let mut traf_p = Vec::new();
        traf_p.extend_from_slice(&tfhd);
        traf_p.extend_from_slice(&tfdt);
        traf_p.extend_from_slice(&trun);
        let traf = wrap_box(*b"traf", &traf_p);

        let mut moof_p = Vec::new();
        moof_p.extend_from_slice(&mfhd);
        moof_p.extend_from_slice(&traf);
        wrap_box(*b"moof", &moof_p)
    }

    fn synth_fmp4(timescale: u32, def_dur: u32, frags: &[(u64, &[u8])]) -> Vec<u8> {
        let mut out = build_ftyp();
        let mvhd = make_mvhd_v0(1000, 0, 2);
        let mdia = wrap_box(*b"mdia", &make_mdhd_v0(timescale, 0));
        let mut trak_p = make_tkhd_v0(1, 0);
        trak_p.extend_from_slice(&mdia);
        let trak = wrap_box(*b"trak", &trak_p);
        let mvex = wrap_box(*b"mvex", &make_trex(1, def_dur));
        let mut moov_p = Vec::new();
        moov_p.extend_from_slice(&mvhd);
        moov_p.extend_from_slice(&trak);
        moov_p.extend_from_slice(&mvex);
        out.extend_from_slice(&wrap_box(*b"moov", &moov_p));
        for (i, &(t, data)) in frags.iter().enumerate() {
            let moof = make_moof((i + 1) as u32, 1, t, 2, data.len() as u32);
            let mdat = wrap_box(*b"mdat", data);
            out.extend_from_slice(&moof);
            out.extend_from_slice(&mdat);
        }
        out
    }

    #[test]
    fn test_fmp4_dash_remux_interleaved_and_mfra() {
        let dir = std::env::temp_dir();
        let pid = std::process::id();
        let v_path = dir.join(format!("pili_mux_v_{pid}.m4s"));
        let a_path = dir.join(format!("pili_mux_a_{pid}.m4s"));
        let out_path = dir.join(format!("pili_mux_out_{pid}.mp4"));

        let v_bytes = synth_fmp4(30000, 15000, &[(0, b"VVVV1111"), (60000, b"VVVV2222")]);
        let a_bytes = synth_fmp4(48000, 24000, &[(48000, b"AAAA1111"), (144000, b"AAAA2222")]);

        fs::write(&v_path, &v_bytes).unwrap();
        fs::write(&a_path, &a_bytes).unwrap();

        let res = mux_to_mp4(
            v_path.to_str().unwrap(),
            Some(a_path.to_str().unwrap()),
            out_path.to_str().unwrap(),
        );
        assert!(res.ok, "mux failed: {:?}", res.error);
        assert_eq!(res.mode, "fmp4");
        assert_eq!(res.duration_ms, 4000);

        let out_bytes = fs::read(&out_path).unwrap();
        let top = parse_mem_boxes(&out_bytes);
        assert_eq!(&top[0].kind, b"ftyp");
        assert_eq!(&top[1].kind, b"moov");
        assert_eq!(&top.last().unwrap().kind, b"mfra");

        let moov_children = parse_mem_boxes(top[1].payload(&out_bytes));
        let traks: Vec<_> = moov_children.iter().filter(|b| &b.kind == b"trak").collect();
        assert_eq!(traks.len(), 2);

        let mut mdat_payloads = Vec::new();
        let mut moof_track_ids = Vec::new();
        let mut moof_seqs = Vec::new();
        for b in &top {
            if &b.kind == b"mdat" {
                mdat_payloads.push(b.payload(&out_bytes).to_vec());
            } else if &b.kind == b"moof" {
                let mp = b.payload(&out_bytes);
                for c in parse_mem_boxes(mp) {
                    if &c.kind == b"mfhd" {
                        moof_seqs.push(read_u32_be(c.payload(mp), 4).unwrap());
                    } else if &c.kind == b"traf" {
                        for tc in parse_mem_boxes(c.payload(mp)) {
                            if &tc.kind == b"tfhd" {
                                moof_track_ids
                                    .push(read_u32_be(tc.payload(c.payload(mp)), 4).unwrap());
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(moof_seqs, vec![1, 2, 3, 4]);
        assert_eq!(moof_track_ids, vec![1, 2, 1, 2]);
        assert_eq!(
            mdat_payloads,
            vec![
                b"VVVV1111".to_vec(),
                b"AAAA1111".to_vec(),
                b"VVVV2222".to_vec(),
                b"AAAA2222".to_vec(),
            ]
        );

        let mfra_box = top.last().unwrap();
        let mfro_size = read_u32_be(&out_bytes, out_bytes.len() - 4).unwrap() as usize;
        assert_eq!(mfro_size, mfra_box.end - mfra_box.start);

        let _ = fs::remove_file(&v_path);
        let _ = fs::remove_file(&a_path);
        let _ = fs::remove_file(&out_path);
    }
}
