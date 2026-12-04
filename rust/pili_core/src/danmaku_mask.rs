use std::io::Read;

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use flate2::read::GzDecoder;
use serde::Serialize;

const DATA_URI_PREFIX: &[u8] = b"data:image/svg+xml;base64,";
const IDENTITY: [f64; 6] = [1.0, 0.0, 0.0, 1.0, 0.0, 0.0];

#[derive(Debug, Serialize)]
pub struct MaskPathOut {
    pub d: String,
    pub m: [f64; 6],
}

#[derive(Debug, Serialize)]
pub struct MaskFrameOut {
    pub t: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub v: Option<[f64; 4]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p: Option<Vec<MaskPathOut>>,
}

#[derive(Debug, Serialize)]
pub struct MaskSegmentOut {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub frames: Option<Vec<MaskFrameOut>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

pub fn parse_webmask_segment(compressed: &[u8]) -> MaskSegmentOut {
    match parse_webmask_segment_inner(compressed) {
        Ok(frames) => MaskSegmentOut {
            ok: true,
            frames: Some(frames),
            error: None,
        },
        Err(e) => MaskSegmentOut {
            ok: false,
            frames: None,
            error: Some(e),
        },
    }
}

fn parse_webmask_segment_inner(compressed: &[u8]) -> Result<Vec<MaskFrameOut>, String> {
    let mut decoder = GzDecoder::new(compressed);
    let mut decoded = Vec::new();
    decoder
        .read_to_end(&mut decoded)
        .map_err(|e| format!("gzip decode failed: {e}"))?;

    let mut frames = Vec::new();
    let mut b64_buf = Vec::new();
    let mut offset = 0usize;
    let mut last_time_ms = -1i32;

    while offset < decoded.len() {
        if decoded.len() - offset < 12 {
            return Err("Truncated webmask frame header".to_string());
        }
        let length = i32::from_be_bytes([
            decoded[offset],
            decoded[offset + 1],
            decoded[offset + 2],
            decoded[offset + 3],
        ]);
        let time_ms = i32::from_be_bytes([
            decoded[offset + 8],
            decoded[offset + 9],
            decoded[offset + 10],
            decoded[offset + 11],
        ]);
        if length < DATA_URI_PREFIX.len() as i32 || time_ms < last_time_ms {
            return Err("Invalid webmask frame".to_string());
        }
        let end = offset + 12 + length as usize;
        if end > decoded.len() {
            return Err("Invalid webmask frame".to_string());
        }

        let slice = &decoded[offset + 12..end];
        let parsed = parse_frame_slice(slice, time_ms, &mut b64_buf);
        match parsed {
            Ok(frame) => frames.push(frame),
            Err(_) => frames.push(MaskFrameOut {
                t: time_ms,
                v: None,
                p: None,
            }),
        }

        last_time_ms = time_ms;
        offset = end;
    }

    if frames.is_empty() {
        return Err("Empty webmask segment".to_string());
    }
    Ok(frames)
}

fn parse_frame_slice(
    uri_bytes: &[u8],
    time_ms: i32,
    b64_buf: &mut Vec<u8>,
) -> Result<MaskFrameOut, String> {
    if !uri_bytes.starts_with(DATA_URI_PREFIX) {
        return Err("Invalid webmask SVG data URI".to_string());
    }
    b64_buf.clear();
    for &b in &uri_bytes[DATA_URI_PREFIX.len()..] {
        if !b.is_ascii_whitespace() {
            b64_buf.push(b);
        }
    }
    let svg_bytes = BASE64_STANDARD
        .decode(&*b64_buf)
        .map_err(|_| "Invalid base64".to_string())?;
    let svg = std::str::from_utf8(&svg_bytes).map_err(|_| "Invalid UTF-8 SVG".to_string())?;
    parse_svg_frame(time_ms, svg)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TagKind {
    Svg,
    G,
    Path,
}

fn parse_svg_frame(time_ms: i32, source: &str) -> Result<MaskFrameOut, String> {
    let bytes = source.as_bytes();
    let len = bytes.len();
    let mut pos = 0usize;

    let mut found_svg = false;
    let mut in_svg = false;
    let mut view_box: Option<[f64; 4]> = None;
    let mut paths: Vec<MaskPathOut> = Vec::new();
    let mut stack: Vec<(TagKind, [f64; 6])> = Vec::with_capacity(8);

    while pos < len {
        let Some(lt_rel) = bytes[pos..].iter().position(|&b| b == b'<') else {
            break;
        };
        pos += lt_rel;

        if pos + 1 >= len {
            break;
        }

        if bytes[pos..].starts_with(b"<!--") {
            if let Some(end_rel) = find_bytes(&bytes[pos + 4..], b"-->") {
                pos = pos + 4 + end_rel + 3;
                continue;
            } else {
                break;
            }
        }
        if bytes[pos + 1] == b'?' {
            if let Some(end_rel) = find_bytes(&bytes[pos + 2..], b"?>") {
                pos = pos + 2 + end_rel + 2;
                continue;
            } else {
                break;
            }
        }
        if bytes[pos + 1] == b'!' {
            if let Some(end_rel) = bytes[pos + 2..].iter().position(|&b| b == b'>') {
                pos = pos + 2 + end_rel + 1;
                continue;
            } else {
                break;
            }
        }

        let Some(tag_end) = find_tag_end(bytes, pos + 1) else {
            break;
        };
        let tag_inner = &source[pos + 1..tag_end];
        pos = tag_end + 1;

        let trimmed = tag_inner.trim();
        if trimmed.is_empty() {
            continue;
        }

        if let Some(close_rest) = trimmed.strip_prefix('/') {
            let name = close_rest.trim();
            if in_svg {
                let kind = if name.eq_ignore_ascii_case("svg") {
                    Some(TagKind::Svg)
                } else if name.eq_ignore_ascii_case("g") {
                    Some(TagKind::G)
                } else if name.eq_ignore_ascii_case("path") {
                    Some(TagKind::Path)
                } else {
                    None
                };
                if let Some(k) = kind {
                    if let Some(idx) = stack.iter().rposition(|&(sk, _)| sk == k) {
                        stack.truncate(idx);
                    }
                    if k == TagKind::Svg {
                        in_svg = false;
                    }
                }
            }
            continue;
        }

        let self_closing = trimmed.ends_with('/');
        let body = if self_closing {
            trimmed[..trimmed.len() - 1].trim_end()
        } else {
            trimmed
        };

        let name_end = body
            .find(|c: char| c.is_ascii_whitespace())
            .unwrap_or(body.len());
        let tag_name = &body[..name_end];
        let attrs_str = &body[name_end..];

        if !in_svg {
            if !found_svg && tag_name.eq_ignore_ascii_case("svg") {
                found_svg = true;
                let mut vb_raw: Option<&str> = None;
                let mut tf_raw: Option<&str> = None;
                for (k, v) in iter_attrs(attrs_str) {
                    if k.eq_ignore_ascii_case("viewbox") {
                        vb_raw = Some(v);
                    } else if k.eq_ignore_ascii_case("transform") {
                        tf_raw = Some(v);
                    }
                }
                let vb_nums = parse_numbers(vb_raw.unwrap_or(""))?;
                if vb_nums.len() != 4 || vb_nums[2] <= 0.0 || vb_nums[3] <= 0.0 {
                    return Err("Invalid SVG viewBox".to_string());
                }
                view_box = Some([vb_nums[0], vb_nums[1], vb_nums[2], vb_nums[3]]);
                let tf = match tf_raw {
                    Some(t) if !t.is_empty() => parse_transform(t)?,
                    _ => IDENTITY,
                };
                if !self_closing {
                    in_svg = true;
                    stack.push((TagKind::Svg, tf));
                }
            }
            continue;
        }

        let parent_tf = stack.last().map(|&(_, m)| m).unwrap_or(IDENTITY);
        if tag_name.eq_ignore_ascii_case("g") {
            let mut tf_raw: Option<&str> = None;
            for (k, v) in iter_attrs(attrs_str) {
                if k.eq_ignore_ascii_case("transform") {
                    tf_raw = Some(v);
                }
            }
            let combined = match tf_raw {
                Some(t) if !t.is_empty() => multiply(parent_tf, parse_transform(t)?),
                _ => parent_tf,
            };
            if !self_closing {
                stack.push((TagKind::G, combined));
            }
        } else if tag_name.eq_ignore_ascii_case("path") {
            let mut d_raw: Option<&str> = None;
            let mut tf_raw: Option<&str> = None;
            for (k, v) in iter_attrs(attrs_str) {
                if k.eq_ignore_ascii_case("d") {
                    d_raw = Some(v);
                } else if k.eq_ignore_ascii_case("transform") {
                    tf_raw = Some(v);
                }
            }
            let combined = match tf_raw {
                Some(t) if !t.is_empty() => multiply(parent_tf, parse_transform(t)?),
                _ => parent_tf,
            };
            if let Some(d) = d_raw {
                if !d.is_empty() {
                    paths.push(MaskPathOut {
                        d: d.to_string(),
                        m: combined,
                    });
                }
            }
            if !self_closing {
                stack.push((TagKind::Path, combined));
            }
        } else {
            return Err("Unsupported SVG element".to_string());
        }
    }

    let Some(vb) = view_box else {
        return Err("Missing SVG root".to_string());
    };
    if paths.is_empty() {
        return Err("Empty SVG mask".to_string());
    }
    Ok(MaskFrameOut {
        t: time_ms,
        v: Some(vb),
        p: Some(paths),
    })
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn find_tag_end(bytes: &[u8], start: usize) -> Option<usize> {
    let mut i = start;
    let mut quote: u8 = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if quote != 0 {
            if b == quote {
                quote = 0;
            }
        } else if b == b'"' || b == b'\'' {
            quote = b;
        } else if b == b'>' {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn iter_attrs(s: &str) -> Vec<(&str, &str)> {
    let mut res = Vec::new();
    let bytes = s.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;

    while i < len {
        while i < len && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= len {
            break;
        }
        let name_start = i;
        while i < len && !bytes[i].is_ascii_whitespace() && bytes[i] != b'=' {
            i += 1;
        }
        let name = &s[name_start..i];
        while i < len && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= len || bytes[i] != b'=' {
            continue;
        }
        i += 1;
        while i < len && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= len {
            break;
        }
        let val = if bytes[i] == b'"' || bytes[i] == b'\'' {
            let q = bytes[i];
            i += 1;
            let val_start = i;
            while i < len && bytes[i] != q {
                i += 1;
            }
            let v = &s[val_start..i];
            if i < len {
                i += 1;
            }
            v
        } else {
            let val_start = i;
            while i < len && !bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            &s[val_start..i]
        };
        res.push((name, val));
    }
    res
}

fn parse_numbers(source: &str) -> Result<Vec<f64>, String> {
    let mut out = Vec::new();
    for tok in source.split(|c: char| c.is_ascii_whitespace() || c == ',') {
        if tok.is_empty() {
            continue;
        }
        let val = tok
            .parse::<f64>()
            .map_err(|_| "Invalid number in SVG".to_string())?;
        if !val.is_finite() {
            return Err("Non-finite SVG number".to_string());
        }
        out.push(val);
    }
    Ok(out)
}

fn parse_transform(source: &str) -> Result<[f64; 6], String> {
    let mut result = IDENTITY;
    let bytes = source.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut matched_any = false;

    while i < len {
        while i < len && (bytes[i].is_ascii_whitespace() || bytes[i] == b',') {
            i += 1;
        }
        if i >= len {
            break;
        }
        let name_start = i;
        while i < len && bytes[i].is_ascii_alphabetic() {
            i += 1;
        }
        if i == name_start {
            return Err("Invalid SVG transform".to_string());
        }
        let name = &source[name_start..i];
        while i < len && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= len || bytes[i] != b'(' {
            return Err("Invalid SVG transform".to_string());
        }
        i += 1;
        let args_start = i;
        while i < len && bytes[i] != b')' {
            i += 1;
        }
        if i >= len {
            return Err("Invalid SVG transform".to_string());
        }
        let args = &source[args_start..i];
        i += 1;

        let v = parse_numbers(args)?;
        let mat: [f64; 6] = match (name, v.len()) {
            ("matrix", 6) => [v[0], v[1], v[2], v[3], v[4], v[5]],
            ("translate", 1) => [1.0, 0.0, 0.0, 1.0, v[0], 0.0],
            ("translate", 2) => [1.0, 0.0, 0.0, 1.0, v[0], v[1]],
            ("scale", 1) => [v[0], 0.0, 0.0, v[0], 0.0, 0.0],
            ("scale", 2) => [v[0], 0.0, 0.0, v[1], 0.0, 0.0],
            ("rotate", 1) => rotation(v[0]),
            ("rotate", 3) => multiply(
                multiply([1.0, 0.0, 0.0, 1.0, v[1], v[2]], rotation(v[0])),
                [1.0, 0.0, 0.0, 1.0, -v[1], -v[2]],
            ),
            ("skewX", 1) => [
                1.0,
                0.0,
                (v[0] * std::f64::consts::PI / 180.0).tan(),
                1.0,
                0.0,
                0.0,
            ],
            ("skewY", 1) => [
                1.0,
                (v[0] * std::f64::consts::PI / 180.0).tan(),
                0.0,
                1.0,
                0.0,
                0.0,
            ],
            _ => return Err("Unsupported SVG transform".to_string()),
        };
        result = multiply(result, mat);
        matched_any = true;
    }

    if !matched_any {
        return Err("Invalid SVG transform".to_string());
    }
    Ok(result)
}

fn rotation(degrees: f64) -> [f64; 6] {
    let rad = degrees * std::f64::consts::PI / 180.0;
    let c = rad.cos();
    let s = rad.sin();
    [c, s, -s, c, 0.0, 0.0]
}

fn multiply(l: [f64; 6], r: [f64; 6]) -> [f64; 6] {
    [
        l[0] * r[0] + l[2] * r[1],
        l[1] * r[0] + l[3] * r[1],
        l[0] * r[2] + l[2] * r[3],
        l[1] * r[2] + l[3] * r[3],
        l[0] * r[4] + l[2] * r[5] + l[4],
        l[1] * r[4] + l[3] * r[5] + l[5],
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::io::Write;

    fn pack_frame(time_ms: i32, svg: &str) -> Vec<u8> {
        let uri = format!(
            "data:image/svg+xml;base64,{}",
            BASE64_STANDARD.encode(svg.as_bytes())
        );
        let uri_bytes = uri.as_bytes();
        let mut out = Vec::with_capacity(12 + uri_bytes.len());
        out.extend_from_slice(&(uri_bytes.len() as i32).to_be_bytes());
        out.extend_from_slice(&0i32.to_be_bytes());
        out.extend_from_slice(&time_ms.to_be_bytes());
        out.extend_from_slice(uri_bytes);
        out
    }

    #[test]
    fn test_parse_webmask_segment_valid_and_invalid_frames() {
        let svg1 = r#"<svg viewBox="0 0 640 360" transform="translate(10, 20)"><g transform="scale(2)"><path d="M0 0L10 10Z" transform="translate(5 0)"/></g></svg>"#;
        let svg2_bad = r#"<svg viewBox="0 0 640 360"><rect width="10" height="10"/></svg>"#;

        let mut raw = Vec::new();
        raw.extend_from_slice(&pack_frame(1000, svg1));
        raw.extend_from_slice(&pack_frame(1040, svg2_bad));

        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(&raw).unwrap();
        let compressed = enc.finish().unwrap();

        let res = parse_webmask_segment(&compressed);
        assert!(res.ok, "err={:?}", res.error);
        let frames = res.frames.unwrap();
        assert_eq!(frames.len(), 2);

        assert_eq!(frames[0].t, 1000);
        assert_eq!(frames[0].v.unwrap(), [0.0, 0.0, 640.0, 360.0]);
        let p = frames[0].p.as_ref().unwrap();
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].d, "M0 0L10 10Z");
        assert!((p[0].m[0] - 2.0).abs() < 1e-9);
        assert!((p[0].m[3] - 2.0).abs() < 1e-9);
        assert!((p[0].m[4] - 20.0).abs() < 1e-9);
        assert!((p[0].m[5] - 20.0).abs() < 1e-9);

        assert_eq!(frames[1].t, 1040);
        assert!(frames[1].v.is_none());
        assert!(frames[1].p.is_none());
    }
}
