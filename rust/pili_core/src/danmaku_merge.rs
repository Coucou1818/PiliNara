use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use serde::{Deserialize, Serialize};

const HASH_MOD: u32 = 1007;
const PINYIN_TOKEN_BASE: u32 = 0xE000;

static PINYIN_DICT: OnceLock<RwLock<HashMap<u32, (u32, u32)>>> = OnceLock::new();

fn pinyin_dict() -> &'static RwLock<HashMap<u32, (u32, u32)>> {
    PINYIN_DICT.get_or_init(|| RwLock::new(HashMap::new()))
}

pub fn init_pinyin_dict(content: &str) -> usize {
    let mut map = HashMap::with_capacity(21_000);
    for raw_line in content.lines() {
        let line = raw_line.trim().trim_end_matches(',');
        let Some(inner) = line.strip_prefix('{').and_then(|s| s.strip_suffix('}')) else {
            continue;
        };
        let Some((hex_part, rest)) = inner.split_once(',') else {
            continue;
        };
        let Some(hex_str) = hex_part
            .trim()
            .strip_prefix("0x")
            .or_else(|| hex_part.trim().strip_prefix("0X"))
        else {
            continue;
        };
        let Ok(code_point) = u32::from_str_radix(hex_str, 16) else {
            continue;
        };
        let rest_trimmed = rest.trim();
        let Some(pair_str) = rest_trimmed
            .strip_prefix('{')
            .and_then(|s| s.strip_suffix('}'))
        else {
            continue;
        };
        let Some((p_str, s_str)) = pair_str.split_once(',') else {
            continue;
        };
        let Ok(primary) = p_str.trim().parse::<u32>() else {
            continue;
        };
        let Ok(secondary) = s_str.trim().parse::<u32>() else {
            continue;
        };
        map.insert(code_point, (primary, secondary));
    }
    let count = map.len();
    if let Ok(mut w) = pinyin_dict().write() {
        *w = map;
    }
    count
}

fn is_ending_char(c: char) -> bool {
    matches!(
        c,
        '.' | '。'
            | ','
            | '，'
            | '/'
            | '?'
            | '？'
            | '!'
            | '！'
            | '…'
            | '~'
            | '～'
            | '@'
            | '^'
            | '、'
            | '+'
            | '='
            | '-'
            | '_'
            | '♂'
            | '♀'
            | ' '
    )
}

fn fold_width_char(c: char) -> char {
    match c {
        '　' => ' ',
        '１' => '1',
        '２' => '2',
        '３' => '3',
        '４' => '4',
        '５' => '5',
        '６' => '6',
        '７' => '7',
        '８' => '8',
        '９' => '9',
        '０' => '0',
        '!' => '！',
        '＠' => '@',
        '＃' => '#',
        '＄' => '$',
        '％' => '%',
        '＾' => '^',
        '＆' => '&',
        '＊' => '*',
        '（' => '(',
        '）' => ')',
        '－' => '-',
        '＝' => '=',
        '＿' => '_',
        '＋' => '+',
        '［' => '[',
        '］' => ']',
        '｛' => '{',
        '｝' => '}',
        ';' => '；',
        '＇' => '\'',
        ':' => '：',
        '＂' => '"',
        ',' => '，',
        '．' => '.',
        '／' => '/',
        '＜' => '<',
        '＞' => '>',
        '?' => '？',
        '＼' => '\\',
        '｜' => '|',
        '｀' => '`',
        '～' => '~',
        'ｑ' => 'q',
        'ｗ' => 'w',
        'ｅ' => 'e',
        'ｒ' => 'r',
        'ｔ' => 't',
        'ｙ' => 'y',
        'ｕ' => 'u',
        'ｉ' => 'i',
        'ｏ' => 'o',
        'ｐ' => 'p',
        'ａ' => 'a',
        'ｓ' => 's',
        'ｄ' => 'd',
        'ｆ' => 'f',
        'ｇ' => 'g',
        'ｈ' => 'h',
        'ｊ' => 'j',
        'ｋ' => 'k',
        'ｌ' => 'l',
        'ｚ' => 'z',
        'ｘ' => 'x',
        'ｃ' => 'c',
        'ｖ' => 'v',
        'ｂ' => 'b',
        'ｎ' => 'n',
        'ｍ' => 'm',
        'Ｑ' => 'Q',
        'Ｗ' => 'W',
        'Ｅ' => 'E',
        'Ｒ' => 'R',
        'Ｔ' => 'T',
        'Ｙ' => 'Y',
        'Ｕ' => 'U',
        'Ｉ' => 'I',
        'Ｏ' => 'O',
        'Ｐ' => 'P',
        'Ａ' => 'A',
        'Ｓ' => 'S',
        'Ｄ' => 'D',
        'Ｆ' => 'F',
        'Ｇ' => 'G',
        'Ｈ' => 'H',
        'Ｊ' => 'J',
        'Ｋ' => 'K',
        'Ｌ' => 'L',
        'Ｚ' => 'Z',
        'Ｘ' => 'X',
        'Ｃ' => 'C',
        'Ｖ' => 'V',
        'Ｂ' => 'B',
        'Ｎ' => 'N',
        'Ｍ' => 'M',
        other => other,
    }
}

fn is_cjk_or_fullwidth(c: char) -> bool {
    let cp = c as u32;
    (0x3000..=0x9FFF).contains(&cp) || (0xFF00..=0xFFEF).contains(&cp)
}

pub fn normalize_text(input: &str) -> String {
    let stripped: String = input
        .chars()
        .filter(|&c| c != '\r' && c != '\n' && c != '\t')
        .collect();
    let trimmed = stripped.trim();
    if trimmed.is_empty() {
        return String::new();
    }

    let chars: Vec<char> = trimmed.chars().collect();
    let mut end = chars.len();
    while end > 0 && is_ending_char(chars[end - 1]) {
        end -= 1;
    }
    if end == 0 {
        end = chars.len();
    }

    let mut folded = Vec::with_capacity(end);
    let mut prev_space = false;
    for &c in &chars[..end] {
        let fc = fold_width_char(c);
        if fc == ' ' || fc == '\u{3000}' {
            if !prev_space {
                folded.push(' ');
                prev_space = true;
            }
        } else {
            folded.push(fc);
            prev_space = false;
        }
    }

    let mut out = String::with_capacity(folded.len() * 3);
    for i in 0..folded.len() {
        let c = folded[i];
        if c == ' '
            && i > 0
            && i + 1 < folded.len()
            && is_cjk_or_fullwidth(folded[i - 1])
            && is_cjk_or_fullwidth(folded[i + 1])
        {
            continue;
        }
        out.push(c);
    }

    let bytes = out.as_bytes();
    if bytes.len() >= 3 {
        if bytes[0] == b'2' && bytes[1..].iter().all(|&b| b == b'3') {
            return "23333".to_string();
        }
        if bytes.iter().all(|&b| b == b'6') {
            return "66666".to_string();
        }
    }
    out
}

fn count_sorted(mut tokens: Vec<u32>) -> Vec<(u32, i32)> {
    if tokens.is_empty() {
        return Vec::new();
    }
    tokens.sort_unstable();
    let mut counts = Vec::with_capacity(tokens.len());
    let mut prev = tokens[0];
    let mut cnt = 1i32;
    for &tok in &tokens[1..] {
        if tok == prev {
            cnt += 1;
        } else {
            counts.push((prev, cnt));
            prev = tok;
            cnt = 1;
        }
    }
    counts.push((prev, cnt));
    counts
}

fn bag_distance(a: &[(u32, i32)], b: &[(u32, i32)]) -> i32 {
    let mut i = 0;
    let mut j = 0;
    let mut dist = 0i32;
    while i < a.len() && j < b.len() {
        let (ka, va) = a[i];
        let (kb, vb) = b[j];
        if ka == kb {
            dist += (va - vb).abs();
            i += 1;
            j += 1;
        } else if ka < kb {
            dist += va;
            i += 1;
        } else {
            dist += vb;
            j += 1;
        }
    }
    while i < a.len() {
        dist += a[i].1;
        i += 1;
    }
    while j < b.len() {
        dist += b[j].1;
        j += 1;
    }
    dist
}

fn dot_product(a: &[(u32, i32)], b: &[(u32, i32)]) -> i64 {
    let mut i = 0;
    let mut j = 0;
    let mut dot = 0i64;
    while i < a.len() && j < b.len() {
        let (ka, va) = a[i];
        let (kb, vb) = b[j];
        if ka == kb {
            dot += va as i64 * vb as i64;
            i += 1;
            j += 1;
        } else if ka < kb {
            i += 1;
        } else {
            j += 1;
        }
    }
    dot
}

struct PreparedText {
    normalized: String,
    char_len: i32,
    char_counts: Vec<(u32, i32)>,
    gram_counts: Vec<(u32, i32)>,
    gram_self_dot: i64,
    pinyin_len: i32,
    pinyin_counts: Vec<(u32, i32)>,
}

fn prepare_text(raw: &str, dict: &HashMap<u32, (u32, u32)>, use_pinyin: bool) -> PreparedText {
    let normalized = normalize_text(raw);
    let runes: Vec<u32> = normalized.chars().map(|c| c as u32).collect();
    let char_len = runes.len() as i32;
    let char_counts = count_sorted(runes.clone());

    let mut grams = Vec::with_capacity(runes.len());
    if let Some(&last) = runes.last() {
        let mut prev = last % HASH_MOD;
        for &r in &runes {
            let cur = r % HASH_MOD;
            grams.push(prev * HASH_MOD + cur);
            prev = cur;
        }
    }
    let gram_counts = count_sorted(grams);
    let gram_self_dot: i64 = gram_counts
        .iter()
        .map(|&(_, v)| (v as i64) * (v as i64))
        .sum();

    let (pinyin_len, pinyin_counts) = if use_pinyin {
        let mut ptoks = Vec::with_capacity(runes.len() * 2);
        for &r in &runes {
            if let Some(&(p, s)) = dict.get(&r) {
                ptoks.push(PINYIN_TOKEN_BASE + p);
                if s != 0 {
                    ptoks.push(PINYIN_TOKEN_BASE + s);
                }
            } else if (0x41..=0x5A).contains(&r) {
                ptoks.push(r + 32);
            } else {
                ptoks.push(r);
            }
        }
        let plen = ptoks.len() as i32;
        (plen, count_sorted(ptoks))
    } else {
        (0, Vec::new())
    };

    PreparedText {
        normalized,
        char_len,
        char_counts,
        gram_counts,
        gram_self_dot,
        pinyin_len,
        pinyin_counts,
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct MergeConfig {
    pub enabled: bool,
    pub window_ms: i32,
    pub max_distance: i32,
    pub max_cosine: i32,
    pub representative_percent: i32,
    pub use_pinyin: bool,
    pub cross_mode: bool,
    pub skip_subtitle: bool,
    pub skip_advanced: bool,
    pub skip_bottom: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MergeInputElem {
    pub i: usize,
    pub p: i32,
    pub m: i32,
    pub pl: i32,
    pub s: bool,
    pub c: String,
}

#[derive(Debug, Deserialize)]
pub struct MergeRequest {
    pub config: MergeConfig,
    pub current: Vec<MergeInputElem>,
    pub next: Vec<MergeInputElem>,
    #[serde(default)]
    pub cutoff_progress: Option<i32>,
}

#[derive(Debug, Serialize)]
pub struct MergeOutputElem {
    pub src: usize,
    pub p: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub c: Option<String>,
    pub n: usize,
}

#[derive(Debug, Serialize)]
pub struct MergeResponse {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub items: Option<Vec<MergeOutputElem>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tail: Vec<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

struct Candidate {
    src_idx: usize,
    progress: i32,
    mode: i32,
    raw_content: String,
    prepared: Arc<PreparedText>,
}

struct Cluster {
    peers: Vec<Candidate>,
}

impl Cluster {
    fn new(root: Candidate) -> Self {
        Self { peers: vec![root] }
    }
    fn root(&self) -> &Candidate {
        &self.peers[0]
    }
    fn progress(&self) -> i32 {
        self.peers[0].progress
    }
}

fn within_distance(config: &MergeConfig, distance: i32, len_sum: i32) -> bool {
    let min_size = (config.max_distance * 2).max(1);
    if len_sum < min_size {
        (distance as f64) < (config.max_distance as f64) * (len_sum as f64) / (min_size as f64)
    } else {
        distance <= config.max_distance
    }
}

fn is_similar(config: &MergeConfig, src: &Candidate, target: &Candidate) -> bool {
    if !config.cross_mode && src.mode != target.mode {
        return false;
    }
    let st = &src.prepared;
    let tt = &target.prepared;
    if st.normalized == tt.normalized {
        return true;
    }
    let len_sum = st.char_len + tt.char_len;
    let mut char_dist: Option<i32> = None;
    if (st.char_len - tt.char_len).abs() <= config.max_distance {
        let d = bag_distance(&st.char_counts, &tt.char_counts);
        char_dist = Some(d);
        if within_distance(config, d, len_sum) {
            return true;
        }
    }

    if config.use_pinyin && (st.pinyin_len - tt.pinyin_len).abs() <= config.max_distance {
        let pd = bag_distance(&st.pinyin_counts, &tt.pinyin_counts);
        if within_distance(config, pd, st.pinyin_len + tt.pinyin_len) {
            return true;
        }
    }

    if config.max_cosine <= 100 {
        let no_common = char_dist.map(|d| d >= len_sum).unwrap_or(false);
        if !no_common && st.gram_self_dot > 0 && tt.gram_self_dot > 0 {
            let x = dot_product(&st.gram_counts, &tt.gram_counts);
            if x > 0 {
                let score = ((100.0 * (x as f64) * (x as f64))
                    / ((st.gram_self_dot as f64) * (tt.gram_self_dot as f64)))
                    .floor() as i32;
                if score >= config.max_cosine {
                    return true;
                }
            }
        }
    }
    false
}

fn is_mergeable(config: &MergeConfig, elem: &MergeInputElem) -> bool {
    if elem.s {
        return false;
    }
    if elem.m == 8 || elem.m == 9 {
        return false;
    }
    if config.skip_subtitle && elem.pl == 1 {
        return false;
    }
    if config.skip_advanced && elem.m == 7 {
        return false;
    }
    if config.skip_bottom && elem.m == 4 {
        return false;
    }
    true
}

fn build_representative(config: &MergeConfig, cluster: &Cluster) -> MergeOutputElem {
    let count = cluster.peers.len();
    if count == 1 {
        let r = cluster.root();
        return MergeOutputElem {
            src: r.src_idx,
            p: r.progress,
            c: None,
            n: 1,
        };
    }

    let mut text_counts: HashMap<&str, usize> = HashMap::new();
    let mut best_count = 0usize;
    let mut best_texts: Vec<&str> = Vec::new();
    for peer in &cluster.peers {
        let cnt = text_counts
            .entry(peer.prepared.normalized.as_str())
            .and_modify(|v| *v += 1)
            .or_insert(1);
        if *cnt > best_count {
            best_count = *cnt;
            best_texts.clear();
            best_texts.push(peer.raw_content.as_str());
        } else if *cnt == best_count {
            best_texts.push(peer.raw_content.as_str());
        }
    }
    best_texts.sort_by_key(|s| s.chars().count());
    let chosen_text = best_texts[best_texts.len() / 2].to_string();

    let rep_idx = (((count as f64) * (config.representative_percent as f64)) / 100.0)
        .floor()
        .clamp(0.0, (count - 1) as f64) as usize;
    let rep = &cluster.peers[rep_idx];

    MergeOutputElem {
        src: rep.src_idx,
        p: rep.progress,
        c: Some(chosen_text),
        n: count,
    }
}

fn make_exact_key(c: &Candidate, cross_mode: bool) -> (i32, String) {
    (
        if cross_mode { 0 } else { c.mode },
        c.prepared.normalized.clone(),
    )
}

fn remove_cluster_slot(
    config: &MergeConfig,
    cid: usize,
    current_len: usize,
    cutoff_progress: Option<i32>,
    clusters: &mut [Option<Cluster>],
    exact_map: &mut HashMap<(i32, String), usize>,
    output: &mut Vec<MergeOutputElem>,
    tail_indices: &mut Vec<usize>,
) {
    if let Some(cluster) = clusters[cid].take() {
        for peer in &cluster.peers {
            let k = make_exact_key(peer, config.cross_mode);
            if exact_map.get(&k) == Some(&cid) {
                exact_map.remove(&k);
            }
        }
        if let Some(cutoff) = cutoff_progress {
            if cluster.progress() >= cutoff {
                for peer in &cluster.peers {
                    if peer.src_idx < current_len {
                        tail_indices.push(peer.src_idx);
                    }
                }
                return;
            }
        }
        output.push(build_representative(config, &cluster));
    }
}

fn flush_expired_clusters(
    config: &MergeConfig,
    current_progress: i32,
    current_len: usize,
    cutoff_progress: Option<i32>,
    active_flat: &mut VecDeque<usize>,
    active_by_mode: &mut HashMap<i32, VecDeque<usize>>,
    clusters: &mut [Option<Cluster>],
    exact_map: &mut HashMap<(i32, String), usize>,
    output: &mut Vec<MergeOutputElem>,
    tail_indices: &mut Vec<usize>,
) {
    if config.cross_mode {
        while let Some(&cid) = active_flat.front() {
            if let Some(ref cl) = clusters[cid] {
                if current_progress - cl.progress() > config.window_ms {
                    active_flat.pop_front();
                    remove_cluster_slot(
                        config,
                        cid,
                        current_len,
                        cutoff_progress,
                        clusters,
                        exact_map,
                        output,
                        tail_indices,
                    );
                    continue;
                }
            } else {
                active_flat.pop_front();
                continue;
            }
            break;
        }
    } else {
        for q in active_by_mode.values_mut() {
            while let Some(&cid) = q.front() {
                if let Some(ref cl) = clusters[cid] {
                    if current_progress - cl.progress() > config.window_ms {
                        q.pop_front();
                        remove_cluster_slot(
                            config,
                            cid,
                            current_len,
                            cutoff_progress,
                            clusters,
                            exact_map,
                            output,
                            tail_indices,
                        );
                        continue;
                    }
                } else {
                    q.pop_front();
                    continue;
                }
                break;
            }
        }
    }
}

pub fn merge_segment(req: MergeRequest) -> MergeResponse {
    let config = &req.config;
    if !config.enabled || req.current.is_empty() {
        let items = req
            .current
            .iter()
            .map(|e| MergeOutputElem {
                src: e.i,
                p: e.p,
                c: None,
                n: 1,
            })
            .collect();
        return MergeResponse {
            ok: true,
            items: Some(items),
            tail: Vec::new(),
            error: None,
        };
    }

    let dict_guard = pinyin_dict().read().unwrap();
    let mut prepared_cache: HashMap<String, Arc<PreparedText>> = HashMap::new();

    let current_len = req.current.len();
    let cutoff_progress = req.cutoff_progress;
    let mut current = req.current;
    current.sort_by_key(|e| e.p);
    let mut next = req.next;
    next.sort_by_key(|e| e.p);

    let mut output: Vec<MergeOutputElem> = Vec::with_capacity(current.len());
    let mut tail_indices: Vec<usize> = Vec::new();
    let mut clusters: Vec<Option<Cluster>> = Vec::with_capacity(current.len());
    let mut active_flat: VecDeque<usize> = VecDeque::new();
    let mut active_by_mode: HashMap<i32, VecDeque<usize>> = HashMap::new();
    let mut exact_map: HashMap<(i32, String), usize> = HashMap::new();

    for elem in current {
        flush_expired_clusters(
            config,
            elem.p,
            current_len,
            cutoff_progress,
            &mut active_flat,
            &mut active_by_mode,
            &mut clusters,
            &mut exact_map,
            &mut output,
            &mut tail_indices,
        );
        if !is_mergeable(config, &elem) {
            output.push(MergeOutputElem {
                src: elem.i,
                p: elem.p,
                c: None,
                n: 1,
            });
            continue;
        }
        let prepared = prepared_cache
            .entry(elem.c.clone())
            .or_insert_with(|| Arc::new(prepare_text(&elem.c, &dict_guard, config.use_pinyin)))
            .clone();
        let candidate = Candidate {
            src_idx: elem.i,
            progress: elem.p,
            mode: elem.m,
            raw_content: elem.c,
            prepared,
        };
        let ek = make_exact_key(&candidate, config.cross_mode);
        if let Some(&cid) = exact_map.get(&ek) {
            if let Some(ref mut cl) = clusters[cid] {
                cl.peers.push(candidate);
                continue;
            }
        }

        let matched_cid = if config.cross_mode {
            active_flat.iter().copied().find(|&cid| {
                clusters[cid]
                    .as_ref()
                    .map(|cl| is_similar(config, &candidate, cl.root()))
                    .unwrap_or(false)
            })
        } else {
            active_by_mode.get(&candidate.mode).and_then(|q| {
                q.iter().copied().find(|&cid| {
                    clusters[cid]
                        .as_ref()
                        .map(|cl| is_similar(config, &candidate, cl.root()))
                        .unwrap_or(false)
                })
            })
        };

        if let Some(cid) = matched_cid {
            if let Some(ref mut cl) = clusters[cid] {
                cl.peers.push(candidate);
                exact_map.insert(ek, cid);
            }
        } else {
            let mode = candidate.mode;
            let cid = clusters.len();
            clusters.push(Some(Cluster::new(candidate)));
            exact_map.insert(ek, cid);
            if config.cross_mode {
                active_flat.push_back(cid);
            } else {
                active_by_mode.entry(mode).or_default().push_back(cid);
            }
        }
    }

    for elem in next {
        flush_expired_clusters(
            config,
            elem.p,
            current_len,
            cutoff_progress,
            &mut active_flat,
            &mut active_by_mode,
            &mut clusters,
            &mut exact_map,
            &mut output,
            &mut tail_indices,
        );
        if !is_mergeable(config, &elem) {
            continue;
        }
        let prepared = prepared_cache
            .entry(elem.c.clone())
            .or_insert_with(|| Arc::new(prepare_text(&elem.c, &dict_guard, config.use_pinyin)))
            .clone();
        let candidate = Candidate {
            src_idx: current_len + elem.i,
            progress: elem.p,
            mode: elem.m,
            raw_content: elem.c,
            prepared,
        };
        let ek = make_exact_key(&candidate, config.cross_mode);
        if let Some(&cid) = exact_map.get(&ek) {
            if let Some(ref mut cl) = clusters[cid] {
                cl.peers.push(candidate);
                continue;
            }
        }
        let matched_cid = if config.cross_mode {
            active_flat.iter().copied().find(|&cid| {
                clusters[cid]
                    .as_ref()
                    .map(|cl| is_similar(config, &candidate, cl.root()))
                    .unwrap_or(false)
            })
        } else {
            active_by_mode.get(&candidate.mode).and_then(|q| {
                q.iter().copied().find(|&cid| {
                    clusters[cid]
                        .as_ref()
                        .map(|cl| is_similar(config, &candidate, cl.root()))
                        .unwrap_or(false)
                })
            })
        };
        if let Some(cid) = matched_cid {
            if let Some(ref mut cl) = clusters[cid] {
                cl.peers.push(candidate);
                exact_map.insert(ek, cid);
            }
        }
    }

    if config.cross_mode {
        while let Some(cid) = active_flat.pop_front() {
            remove_cluster_slot(
                config,
                cid,
                current_len,
                cutoff_progress,
                &mut clusters,
                &mut exact_map,
                &mut output,
                &mut tail_indices,
            );
        }
    } else {
        for q in active_by_mode.values_mut() {
            while let Some(cid) = q.pop_front() {
                remove_cluster_slot(
                    config,
                    cid,
                    current_len,
                    cutoff_progress,
                    &mut clusters,
                    &mut exact_map,
                    &mut output,
                    &mut tail_indices,
                );
            }
        }
    }

    output.sort_by_key(|e| e.p);
    MergeResponse {
        ok: true,
        items: Some(output),
        tail: tail_indices,
        error: None,
    }
}

struct MergeJobRegistry {
    next_id: AtomicU64,
    jobs: Mutex<HashMap<u64, Option<String>>>,
}

static MERGE_JOBS: OnceLock<MergeJobRegistry> = OnceLock::new();

fn merge_jobs() -> &'static MergeJobRegistry {
    MERGE_JOBS.get_or_init(|| MergeJobRegistry {
        next_id: AtomicU64::new(1),
        jobs: Mutex::new(HashMap::new()),
    })
}

pub fn submit_merge_async(rt: &tokio::runtime::Runtime, req_json: String) -> u64 {
    let reg = merge_jobs();
    let job_id = reg.next_id.fetch_add(1, Ordering::Relaxed);
    if let Ok(mut map) = reg.jobs.lock() {
        map.insert(job_id, None);
    }
    rt.spawn_blocking(move || {
        let resp = match serde_json::from_str::<MergeRequest>(&req_json) {
            Ok(req) => merge_segment(req),
            Err(e) => MergeResponse {
                ok: false,
                items: None,
                tail: Vec::new(),
                error: Some(format!("invalid merge request JSON: {e}")),
            },
        };
        let out = serde_json::to_string(&resp)
            .unwrap_or_else(|_| r#"{"ok":false,"error":"serialize failed"}"#.to_string());
        if let Ok(mut map) = merge_jobs().jobs.lock() {
            if map.contains_key(&job_id) {
                map.insert(job_id, Some(out));
            }
        }
    });
    job_id
}

pub fn poll_merge_async(job_id: u64) -> Option<String> {
    let mut map = merge_jobs().jobs.lock().ok()?;
    let ready = map.get(&job_id)?.is_some();
    if ready {
        map.remove(&job_id).flatten()
    } else {
        None
    }
}

pub fn cancel_merge_async(job_id: u64) {
    if let Ok(mut map) = merge_jobs().jobs.lock() {
        map.remove(&job_id);
    }
}

pub fn compute_density_trend(
    progresses: &[i32],
    text_lens: &[u32],
    font_sizes: &[i32],
    duration_ms: i32,
) -> Option<Vec<f64>> {
    const TARGET_POINT_COUNT: i32 = 400;
    const MIN_STEP_MS: i32 = 1000;
    const DEFAULT_FONT_SIZE: f64 = 25.0;
    const DENSITY_POWER: f64 = 0.8;
    const BASE_WINDOW_MS: f64 = 8000.0;
    const BASE_DENSITY_PER_MIN: f64 = 10.0;
    const MIN_WINDOW_MS: f64 = 2000.0;
    const MAX_WINDOW_MS: f64 = 20000.0;

    if duration_ms <= 0 || progresses.is_empty() {
        return None;
    }
    let n = progresses.len().min(text_lens.len()).min(font_sizes.len());
    if n == 0 {
        return None;
    }

    let step_ms = MIN_STEP_MS.max(duration_ms / TARGET_POINT_COUNT);
    let point_count = ((duration_ms as f64) / (step_ms as f64)).ceil() as usize + 1;
    if point_count <= 1 {
        return None;
    }

    let duration_min = (duration_ms as f64) / 60_000.0;
    let density = (n as f64) / duration_min;
    let density_factor = (density / BASE_DENSITY_PER_MIN).max(1.0).sqrt();
    let max_allowed = (duration_ms as f64) * 0.12;
    let density_window_ms = (BASE_WINDOW_MS / density_factor)
        .clamp(MIN_WINDOW_MS, MAX_WINDOW_MS)
        .clamp(0.0, max_allowed);

    let sigma = density_window_ms / 3.0;
    if sigma <= 0.0 {
        return None;
    }
    let range = 3.0 * sigma;
    let two_sigma_sq = 2.0 * sigma * sigma;

    let mut result = vec![0.0f64; point_count];
    for idx in 0..n {
        let p = progresses[idx];
        if p < 0 || p > duration_ms {
            continue;
        }
        let tl = text_lens[idx];
        if tl == 0 {
            continue;
        }
        let fs = if font_sizes[idx] > 0 {
            font_sizes[idx] as f64
        } else {
            DEFAULT_FONT_SIZE
        };
        let size_factor = (fs / DEFAULT_FONT_SIZE).clamp(0.7, 2.5);
        let weight = (tl as f64).sqrt() * size_factor.powf(1.5);
        if weight <= 0.0 {
            continue;
        }

        let start_i = (((p as f64 - range) / (step_ms as f64)).floor() as isize)
            .clamp(0, (point_count - 1) as isize) as usize;
        let end_i = (((p as f64 + range) / (step_ms as f64)).ceil() as isize)
            .clamp(0, (point_count - 1) as isize) as usize;

        for i in start_i..=end_i {
            let ti = (i as i32) * step_ms;
            let dt = (ti - p) as f64;
            result[i] += weight * (-(dt * dt) / two_sigma_sq).exp();
        }
    }

    let mut max_val = 0.0f64;
    for v in &mut result {
        *v = v.powf(DENSITY_POWER);
        if *v > max_val {
            max_val = *v;
        }
    }
    if max_val <= 0.0 {
        return None;
    }

    let smooth_count = if density > 50.0 {
        3
    } else if density > 20.0 {
        1
    } else {
        0
    };
    for _ in 0..smooth_count {
        let mut next_buf = vec![0.0f64; point_count];
        next_buf[0] = result[0];
        next_buf[point_count - 1] = result[point_count - 1];
        for i in 1..point_count - 1 {
            next_buf[i] = result[i - 1] * 0.25 + result[i] * 0.5 + result[i + 1] * 0.25;
        }
        result = next_buf;
    }

    Some(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_normalizer_and_pinyin_clusterer() {
        assert_eq!(normalize_text("２３３３３！！！"), "23333");
        assert_eq!(normalize_text("666666..."), "66666");
        assert_eq!(normalize_text("你 好 世 界！"), "你好世界");

        let sample_dict =
            "{0x54c8, {101, 0}},\n{0x5566, {102, 0}},\n{0x597d, {103, 0}},\n{0x53f7, {103, 0}},";
        assert_eq!(init_pinyin_dict(sample_dict), 4);

        let req = MergeRequest {
            config: MergeConfig {
                enabled: true,
                window_ms: 20_000,
                max_distance: 2,
                max_cosine: 45,
                representative_percent: 20,
                use_pinyin: true,
                cross_mode: false,
                skip_subtitle: true,
                skip_advanced: true,
                skip_bottom: false,
            },
            current: vec![
                MergeInputElem { i: 0, p: 1000, m: 1, pl: 0, s: false, c: "哈哈哈！".into() },
                MergeInputElem { i: 1, p: 2000, m: 1, pl: 0, s: false, c: "哈哈哈哈".into() },
                MergeInputElem { i: 2, p: 3000, m: 1, pl: 0, s: false, c: "2333".into() },
                MergeInputElem { i: 3, p: 4000, m: 1, pl: 0, s: false, c: "2333333!".into() },
                MergeInputElem { i: 4, p: 5000, m: 1, pl: 0, s: true, c: "哈哈哈".into() },
            ],
            next: vec![MergeInputElem {
                i: 0,
                p: 6000,
                m: 1,
                pl: 0,
                s: false,
                c: "哈哈哈".into(),
            }],
            cutoff_progress: None,
        };

        let resp = merge_segment(req);
        assert!(resp.ok);
        let items = resp.items.unwrap();
        assert_eq!(items.len(), 3);
        assert_eq!(items[0].n, 3);
        assert_eq!(items[1].n, 2);
        assert_eq!(items[2].src, 4);
        assert_eq!(items[2].n, 1);
        assert!(resp.tail.is_empty());
    }

    #[test]
    fn test_cutoff_deferred_tail() {
        let req = MergeRequest {
            config: MergeConfig {
                enabled: true,
                window_ms: 20_000,
                max_distance: 2,
                max_cosine: 45,
                representative_percent: 20,
                use_pinyin: false,
                cross_mode: false,
                skip_subtitle: true,
                skip_advanced: true,
                skip_bottom: false,
            },
            current: vec![
                MergeInputElem { i: 0, p: 10_000, m: 1, pl: 0, s: false, c: "前排".into() },
                MergeInputElem { i: 1, p: 345_000, m: 1, pl: 0, s: false, c: "尾巴".into() },
                MergeInputElem { i: 2, p: 350_000, m: 1, pl: 0, s: false, c: "尾巴!".into() },
                MergeInputElem { i: 3, p: 355_000, m: 1, pl: 0, s: true, c: "我的弹幕".into() },
            ],
            next: Vec::new(),
            cutoff_progress: Some(340_000),
        };
        let resp = merge_segment(req);
        assert!(resp.ok);
        let items = resp.items.unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].src, 0);
        assert_eq!(items[1].src, 3);
        assert_eq!(resp.tail, vec![1, 2]);
    }

    #[test]
    fn test_density_trend_gaussian() {
        let p = vec![1000, 1500, 2000, 50_000];
        let lens = vec![4, 5, 6, 3];
        let fs = vec![25, 25, 25, 25];
        let curve = compute_density_trend(&p, &lens, &fs, 60_000).unwrap();
        assert!(curve.len() > 50);
        assert!(curve[1] > curve[30]);
    }
}
