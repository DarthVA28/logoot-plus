use std::fs;
use std::path::Path;
use std::time::Instant;
use std::panic::{AssertUnwindSafe, catch_unwind};

use crate::document::Document;
use crate::delta::{WireDelta};
use crate::sync::{DlsReplica, LogEntry, encode_delta};
use std::sync::Arc;

#[derive(Clone, Debug, serde::Deserialize)]
pub struct TraceFile {
    pub kind: String,
    #[serde(rename = "endContent")]
    pub end_content: String,
    #[serde(rename = "numAgents")]
    pub num_agents: usize,
    pub txns: Vec<TraceTxn>,
}

#[derive(Clone, Debug, serde::Deserialize)]
pub struct TraceTxn {
    pub parents: Vec<usize>,
    #[serde(rename = "numChildren")]
    pub num_children: usize,
    pub agent: usize,
    pub time: String,
    pub patches: Vec<Patch>,
}

#[derive(Clone, Debug, serde::Deserialize)]
pub struct Patch(pub usize, pub usize, pub String);

#[derive(Clone, Debug, serde::Serialize)]
pub struct TraceStats {
    pub txn_count: usize,
    pub patch_count: usize,
    pub op_count: usize,
}

#[derive(Clone, Debug)]
pub struct GeneratedTrace {
    pub trace: TraceFile,
    pub local_ops: Vec<Vec<WireDelta>>,
    pub remote_ops: Vec<Vec<WireDelta>>,
    pub all_ops: Vec<WireDelta>,
    pub stats: TraceStats,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct TimingStats {
    pub iterations: usize,
    pub min_ns: u128,
    pub max_ns: u128,
    pub mean_ns: u128,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct ContentCheck {
    pub expected_end_content: String,
    pub observed_content: String,
    pub matches: bool,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct RssStats {
    pub start_bytes: Option<u64>,
    pub peak_bytes: Option<u64>,
    pub end_bytes: Option<u64>,
}

pub fn load_trace_file(path: &Path) -> Result<TraceFile, String> {
    let bytes = fs::read(path).map_err(|e| format!("failed to read trace file {}: {e}", path.display()))?;
    serde_json::from_slice::<TraceFile>(&bytes)
        .map_err(|e| format!("failed to parse trace json {}: {e}", path.display()))
}

pub fn generate_operations(trace: TraceFile) -> Result<GeneratedTrace, String> {
    generate_operations_with_checks(trace, None)
}

pub fn generate_operations_for_targets_with_checks(
    trace: TraceFile,
    check_every_txns: Option<usize>,
    interested_targets: &[usize],
) -> Result<GeneratedTrace, String> {
    generate_operations_impl(trace, check_every_txns, Some(interested_targets))
}

pub fn generate_operations_with_checks(
    trace: TraceFile,
    check_every_txns: Option<usize>,
) -> Result<GeneratedTrace, String> {
    generate_operations_impl(trace, check_every_txns, None)
}

/// Replace every non-ASCII char with a single '?'. Trace positions count Unicode code
/// points, so each char must stay exactly one position wide (a supplementary char like an
/// emoji is still one position, not two UTF-16 units).
fn ascii_replace_per_char(s: &str) -> String {
    s.chars().map(|c| if c.is_ascii() { c } else { '?' }).collect()
}

fn sanitize_to_ascii(trace: &mut TraceFile) {
    for txn in &mut trace.txns {
        for patch in &mut txn.patches {
            if !patch.2.is_ascii() {
                patch.2 = ascii_replace_per_char(&patch.2);
            }
        }
    }
    if !trace.end_content.is_ascii() {
        trace.end_content = ascii_replace_per_char(&trace.end_content);
    }
}

fn generate_operations_impl(
    mut trace: TraceFile,
    check_every_txns: Option<usize>,
    interested_targets: Option<&[usize]>,
) -> Result<GeneratedTrace, String> {
    sanitize_to_ascii(&mut trace);
    if trace.num_agents == 0 {
        return Err("numAgents must be > 0".to_string());
    }

    if let Some(n) = check_every_txns
        && n == 0
    {
        return Err("check_every_txns must be > 0 when provided".to_string());
    }

    let mut target_mask = vec![true; trace.num_agents];
    if let Some(targets) = interested_targets {
        target_mask.fill(false);
        for target in targets {
            if *target >= trace.num_agents {
                return Err(format!(
                    "interested target {} out of bounds for numAgents {}",
                    target, trace.num_agents
                ));
            }
            target_mask[*target] = true;
        }
    }

    let mut docs: Vec<Document> = (0..trace.num_agents as u32).map(Document::new).collect();

    let mut local_ops = vec![Vec::<WireDelta>::new(); trace.num_agents];
    let mut remote_ops = vec![Vec::<WireDelta>::new(); trace.num_agents];
    let mut all_ops = Vec::<WireDelta>::new();

    let mut patch_count = 0usize;
    let order = schedule_txns(&trace)?;
    let mut processed_txns = 0usize;
    let mut delivery = Delivery::new(&trace, &order);

    for &txn_idx in &order {
        let txn = &trace.txns[txn_idx];
        if txn.agent >= trace.num_agents {
            return Err(format!(
                "txn agent index {} out of bounds for numAgents {}",
                txn.agent, trace.num_agents
            ));
        }

        let sender = txn.agent;

        // Bring the sender to exactly this txn's causal past: deliver the ancestor txns it
        // has not applied yet, and nothing else. Concurrent ops must not be delivered, or
        // the txn's positions would be interpreted against the wrong document state.
        let missing = delivery.take_unseen_ancestors(sender, &txn.parents, &trace);
        deliver_txns(&mut docs[sender], &missing, &delivery, &all_ops, txn_idx)?;

        let ops_start = all_ops.len();
        for patch in &txn.patches {
            patch_count += 1;
            apply_patch_to_sender(
                &mut docs[sender],
                txn_idx,
                sender,
                patch,
                &target_mask,
                &mut local_ops,
                &mut remote_ops,
                &mut all_ops,
            )?;
        }

        delivery.op_range[txn_idx] = (ops_start, all_ops.len());
        delivery.mark_seen(sender, txn_idx);

        processed_txns += 1;
        if let Some(n) = check_every_txns
            && processed_txns % n == 0
        {
            run_periodic_sync_all_check(&docs, &delivery, &all_ops, processed_txns, txn_idx)?;
        }
    }

    let stats = TraceStats {
        txn_count: trace.txns.len(),
        patch_count,
        op_count: all_ops.len(),
    };

    // Final convergence check: deliver every txn each replica has not seen yet.
    let num_agents = docs.len();
    for (agent, doc) in docs.iter_mut().enumerate() {
        let missing = delivery.unseen(agent);
        deliver_txns(doc, &missing, &delivery, &all_ops, usize::MAX)?;
    }
    let expected = docs[0].read();
    for i in 1..num_agents {
        let content = docs[i].read();
        assert_eq!(content, expected,
            "convergence check failed: replica {} diverged from replica 0", i);
    }

    println!("convergence check passed!");

    // The per-target op lists were cloned op by op during generation, so each op's heap
    // parts (ids, identifier, payload) are scattered among the replicas' allocations.
    // Reading them in the merge benchmark then costs a cache miss per op that has nothing
    // to do with the CRDT. Re-copy the lists so they are laid out in apply order, as ops
    // deserialized from the wire would be.
    //
    // Copy every list before freeing anything: if the replicas or the original lists were
    // freed first, malloc would place the copies into the holes they leave and scatter
    // them again. The originals and replicas are freed when this function returns.
    let compact = |lists: &[Vec<WireDelta>]| -> Vec<Vec<WireDelta>> {
        lists.iter().map(|ops| ops.clone()).collect()
    };
    let (local_ops, remote_ops) = (compact(&local_ops), compact(&remote_ops));

    Ok(GeneratedTrace {
        trace,
        local_ops,
        remote_ops,
        all_ops,
        stats,
    })
}

/// Exact causal delivery bookkeeping for trace replay.
struct Delivery {
    /// Per agent: bitset over txn indices of the txns applied at that replica. Always
    /// ancestor-closed, so ancestor walks can stop at the first seen txn.
    seen: Vec<Vec<u64>>,
    /// Position of each txn in the schedule (a topological order).
    rank: Vec<usize>,
    /// Per txn: the range of its ops in `all_ops` (empty until the txn is executed).
    op_range: Vec<(usize, usize)>,
    /// Txns in schedule order.
    order: Vec<usize>,
}

impl Delivery {
    fn new(trace: &TraceFile, order: &[usize]) -> Self {
        let n = trace.txns.len();
        let mut rank = vec![0usize; n];
        for (r, &t) in order.iter().enumerate() {
            rank[t] = r;
        }
        Delivery {
            seen: vec![vec![0u64; n.div_ceil(64)]; trace.num_agents],
            rank,
            op_range: vec![(0, 0); n],
            order: order.to_vec(),
        }
    }

    fn is_seen(&self, agent: usize, txn: usize) -> bool {
        self.seen[agent][txn / 64] & (1u64 << (txn % 64)) != 0
    }

    fn mark_seen(&mut self, agent: usize, txn: usize) {
        self.seen[agent][txn / 64] |= 1u64 << (txn % 64);
    }

    /// The ancestors of a txn with `parents` that `agent` has not applied, in schedule
    /// order. Marks them seen.
    fn take_unseen_ancestors(&mut self, agent: usize, parents: &[usize], trace: &TraceFile) -> Vec<usize> {
        let mut out = Vec::new();
        let mut stack: Vec<usize> = parents.to_vec();
        while let Some(t) = stack.pop() {
            if self.is_seen(agent, t) {
                continue;
            }
            self.mark_seen(agent, t);
            out.push(t);
            stack.extend_from_slice(&trace.txns[t].parents);
        }
        out.sort_unstable_by_key(|&t| self.rank[t]);
        out
    }

    /// Every executed txn `agent` has not applied, in schedule order (does not mark them).
    fn unseen(&self, agent: usize) -> Vec<usize> {
        self.order.iter().copied().filter(|&t| !self.is_seen(agent, t)).collect()
    }
}

fn deliver_txns(
    doc: &mut Document,
    txns: &[usize],
    delivery: &Delivery,
    all_ops: &[WireDelta],
    for_txn: usize,
) -> Result<(), String> {
    for &t in txns {
        let (lo, hi) = delivery.op_range[t];
        let result = catch_unwind(AssertUnwindSafe(|| {
            for op in &all_ops[lo..hi] {
                doc.apply_remote_op(op);
            }
        }));
        if result.is_err() {
            let context = if for_txn == usize::MAX {
                "during final sync".to_string()
            } else {
                format!("while preparing txn {}", for_txn)
            };
            return Err(format!(
                "merge panic: delivering txn {} to replica {} {}",
                t, doc.site_id(), context
            ));
        }
    }
    Ok(())
}

fn run_periodic_sync_all_check(
    docs: &[Document],
    delivery: &Delivery,
    all_ops: &[WireDelta],
    processed_txns: usize,
    last_txn_idx: usize,
) -> Result<(), String> {
    let mut expected = None::<String>;
    let mut expected_site = None::<u32>;

    for (agent, doc) in docs.iter().enumerate() {
        let mut doc = doc.clone();
        deliver_txns(&mut doc, &delivery.unseen(agent), delivery, all_ops, last_txn_idx)?;
        let site = doc.site_id();
        let content = doc.read();

        if let Some(ref exp) = expected {
            // use assert equal to get a diff on mismatch, but provide a custom error message with more context
            assert_eq!(&content, exp, "periodic sync_all check failed after {} txns (last scheduled txn {}): replica {} diverged from replica {}", processed_txns, last_txn_idx, site, expected_site.unwrap_or(site));
        } else {
            expected_site = Some(site);
            expected = Some(content);
        }
    }

    Ok(())
}

pub fn merge_remote_cpu_once(generated: &GeneratedTrace, target: usize) -> Result<ContentCheck, String> {
    let (_, check) = merge_remote_cpu_timed_once(generated, target)?;
    Ok(check)
}

pub fn merge_remote_cpu_timed_once(
    generated: &GeneratedTrace,
    target: usize,
) -> Result<(u128, ContentCheck), String> {
    let start = Instant::now();
    let mut doc = build_local_state(generated, target)?;
    for op in &generated.remote_ops[target] {
        doc.apply_remote_op(op);
    }
    let elapsed = start.elapsed().as_nanos();

    let observed = doc.read();
    Ok((elapsed, ContentCheck {
        expected_end_content: generated.trace.end_content.clone(),
        matches: observed == generated.trace.end_content,
        observed_content: observed,
    }))
}

/// The target's ops for the DLS benchmark, tagged with delta ids: per origin site, a
/// counter in the order the target applies that site's ops (its own, then the remote ones
/// in causal order, which is each origin's own order). Built outside the timed region, as
/// the plain benchmark's ops are.
pub fn dls_entries(generated: &GeneratedTrace, target: usize) -> Result<(Vec<LogEntry>, Vec<LogEntry>), String> {
    validate_target(generated, target)?;
    let mut next: std::collections::HashMap<u32, u32> = std::collections::HashMap::new();
    let mut tag = |ops: &[WireDelta]| -> Vec<LogEntry> {
        // Clone first, then wrap: the Arc blocks are then allocated back to back, in replay
        // order, as the plain benchmark's ops sit in one Vec.
        let cloned: Vec<WireDelta> = ops.to_vec();
        cloned.into_iter().map(|op| {
            let c = next.entry(op.site).or_insert(0);
            let e = LogEntry { n: *c, op: Arc::new(op) };
            *c += 1;
            e
        }).collect()
    };
    let local = tag(&generated.local_ops[target]);
    let remote = tag(&generated.remote_ops[target]);
    Ok((local, remote))
}

/// `merge_remote_cpu_timed_once` through the DLS sync layer: the same replay (the target's
/// own ops, then every remote op), each delta joined by `DlsReplica::receive` (duplicate
/// check by id, version vector, delta buffer). No peer ever acks here, so the buffer keeps
/// every delta.
pub fn merge_remote_dls_timed_once(
    generated: &GeneratedTrace,
    target: usize,
    local: &[LogEntry],
    remote: &[LogEntry],
) -> Result<(u128, ContentCheck), String> {
    // Deltas arrive with their wire messages, already decoded (decoding is outside the timed
    // region, as in the plain benchmark): the buffer keeps each message as received.
    let msgs: Vec<Vec<u8>> = local.iter().chain(remote).map(encode_delta).collect();
    let start = Instant::now();
    let mut r = DlsReplica::new(target as u32);
    for (e, m) in local.iter().chain(remote).zip(&msgs) { r.receive_encoded(e, m); }
    let elapsed = start.elapsed().as_nanos();

    let observed = r.read();
    Ok((elapsed, ContentCheck {
        expected_end_content: generated.trace.end_content.clone(),
        matches: observed == generated.trace.end_content,
        observed_content: observed,
    }))
}

pub fn measure_merge_remote_cpu(
    generated: &GeneratedTrace,
    target: usize,
    iterations: usize,
) -> Result<(TimingStats, ContentCheck), String> {
    if iterations == 0 {
        return Err("iterations must be > 0".to_string());
    }

    validate_target(generated, target)?;

    let mut min_ns = u128::MAX;
    let mut max_ns = 0u128;
    let mut total_ns = 0u128;

    let mut content_check = None;

    for _ in 0..iterations {
        let (elapsed, check) = merge_remote_cpu_timed_once(generated, target)?;

        if elapsed < min_ns {
            min_ns = elapsed;
        }
        if elapsed > max_ns {
            max_ns = elapsed;
        }
        total_ns += elapsed;

        if content_check.is_none() {
            content_check = Some(check);
        }
    }

    Ok((
        TimingStats {
            iterations,
            min_ns,
            max_ns,
            mean_ns: total_ns / (iterations as u128),
        },
        content_check.expect("content check set"),
    ))
}

pub fn write_oplog(path: &Path, ops: &[WireDelta]) -> Result<(), String> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create directory {}: {e}", parent.display()))?;
    }

    let bytes = serde_json::to_vec_pretty(ops)
        .map_err(|e| format!("failed to serialize operation log: {e}"))?;
    fs::write(path, bytes)
        .map_err(|e| format!("failed to write operation log {}: {e}", path.display()))
}

pub fn measure_reload_from_disk_cpu(
    generated: &GeneratedTrace,
    ops_path: &Path,
    target: usize,
    iterations: usize,
) -> Result<(TimingStats, ContentCheck), String> {
    if iterations == 0 {
        return Err("iterations must be > 0".to_string());
    }

    validate_target(generated, target)?;

    let mut min_ns = u128::MAX;
    let mut max_ns = 0u128;
    let mut total_ns = 0u128;

    let mut content_check = None;

    for _ in 0..iterations {
        let (elapsed, check) = reload_from_disk_cpu_once(generated, ops_path, target)?;

        if elapsed < min_ns {
            min_ns = elapsed;
        }
        if elapsed > max_ns {
            max_ns = elapsed;
        }
        total_ns += elapsed;

        if content_check.is_none() {
            content_check = Some(check);
        }
    }

    Ok((
        TimingStats {
            iterations,
            min_ns,
            max_ns,
            mean_ns: total_ns / (iterations as u128),
        },
        content_check.expect("content check set"),
    ))
}

pub fn reload_from_disk_cpu_once(
    generated: &GeneratedTrace,
    ops_path: &Path,
    target: usize,
) -> Result<(u128, ContentCheck), String> {
    validate_target(generated, target)?;

    let start = Instant::now();
    let bytes = fs::read(ops_path)
        .map_err(|e| format!("failed to read operation log {}: {e}", ops_path.display()))?;
    let ops = serde_json::from_slice::<Vec<WireDelta>>(&bytes)
        .map_err(|e| format!("failed to deserialize operation log {}: {e}", ops_path.display()))?;

    let mut doc = Document::new(target as u32);
    for op in &ops {
        doc.apply_remote_op(op);
    }

    let elapsed = start.elapsed().as_nanos();
    let observed = doc.read();
    let check = ContentCheck {
        expected_end_content: generated.trace.end_content.clone(),
        matches: observed == generated.trace.end_content,
        observed_content: observed,
    };

    Ok((elapsed, check))
}

pub fn measure_merge_rss(generated: &GeneratedTrace, target: usize) -> Result<(RssStats, ContentCheck), String> {
    validate_target(generated, target)?;

    let mut doc = build_local_state(generated, target)?;

    let start = read_rss_bytes();
    let mut peak = start;

    for op in &generated.remote_ops[target] {
        doc.apply_remote_op(op);
        let current = read_rss_bytes();
        if let (Some(cur), Some(p)) = (current, peak)
            && cur > p
        {
            peak = Some(cur);
        }
        if peak.is_none() {
            peak = current;
        }
    }

    let end = read_rss_bytes();

    let observed = doc.read();
    let check = ContentCheck {
        expected_end_content: generated.trace.end_content.clone(),
        matches: observed == generated.trace.end_content,
        observed_content: observed,
    };

    Ok((
        RssStats {
            start_bytes: start,
            peak_bytes: peak,
            end_bytes: end,
        },
        check,
    ))
}

fn apply_patch_to_sender(
    doc: &mut Document,
    txn_idx: usize,
    sender: usize,
    patch: &Patch,
    target_mask: &[bool],
    local_ops: &mut [Vec<WireDelta>],
    remote_ops: &mut [Vec<WireDelta>],
    all_ops: &mut Vec<WireDelta>,
) -> Result<(), String> {
    let pos_utf16 = patch.0;
    let del_len_utf16 = patch.1;
    let ins = &patch.2;
    let mut pos = pos_utf16;
    let mut del_len = del_len_utf16;

    // Fast path: most traces already use Rust-char-compatible coordinates.
    // Fallback to UTF-16 conversion only when bounds are invalid.
    let doc_size_before = doc.blocks.tree_size();
    let mut to = pos.saturating_add(del_len);
    let mut converted_from_utf16 = false;
    if pos > doc_size_before || to > doc_size_before {
        let (from, conv_to) = {
            let content = doc.read();
            let from = utf16_to_char_index(&content, pos_utf16);
            let conv_to = utf16_to_char_index(&content, pos_utf16.saturating_add(del_len_utf16));
            (from, conv_to)
        };
        pos = from;
        del_len = conv_to.saturating_sub(from);
        to = pos.saturating_add(del_len);
        converted_from_utf16 = true;
    }

    if del_len > 0 {
        if pos > doc_size_before || to > doc_size_before {
            return Err(format!(
                "invalid delete range in txn {} (agent={}): {}..{} while doc size is {} (raw utf16 {}..{}, utf16_conversion_attempted={})",
                txn_idx,
                sender,
                pos,
                to,
                doc_size_before,
                pos_utf16,
                pos_utf16.saturating_add(del_len_utf16),
                converted_from_utf16
            ));
        }
        let op = doc.del(pos, to);
        record_op(op, sender, target_mask, local_ops, remote_ops, all_ops);
    }

    if !ins.is_empty() {
        if let Some(op) = doc.ins(pos, ins.clone()) {
            record_op(op, sender, target_mask, local_ops, remote_ops, all_ops);
        }
    }

    Ok(())
}

fn utf16_to_char_index(text: &str, utf16_index: usize) -> usize {
    let mut utf16_count = 0usize;
    let mut char_count = 0usize;

    for ch in text.chars() {
        let next = utf16_count + ch.len_utf16();
        if next > utf16_index {
            break;
        }
        utf16_count = next;
        char_count += 1;
    }

    char_count
}

fn record_op(
    op: WireDelta,
    sender: usize,
    target_mask: &[bool],
    local_ops: &mut [Vec<WireDelta>],
    remote_ops: &mut [Vec<WireDelta>],
    all_ops: &mut Vec<WireDelta>,
) {
    if target_mask[sender] {
        local_ops[sender].push(op.clone());
    }
    for (target, ops) in remote_ops.iter_mut().enumerate() {
        if target != sender && target_mask[target] {
            ops.push(op.clone());
        }
    }
    all_ops.push(op);
}

fn build_local_state(generated: &GeneratedTrace, target: usize) -> Result<Document, String> {
    validate_target(generated, target)?;

    let mut doc = Document::new(target as u32);
    for op in &generated.local_ops[target] {
        doc.apply_remote_op(op);
    }
    Ok(doc)
}

fn schedule_txns(trace: &TraceFile) -> Result<Vec<usize>, String> {
    let n = trace.txns.len();
    let mut in_degree = vec![0usize; n];
    let mut dependents: Vec<Vec<usize>> = vec![vec![]; n];

    for (idx, txn) in trace.txns.iter().enumerate() {
        for &parent in &txn.parents {
            in_degree[idx] += 1;
            dependents[parent].push(idx);
        }
    }

    let mut queue: std::collections::VecDeque<usize> = 
        (0..n).filter(|&i| in_degree[i] == 0).collect();
    let mut order = Vec::with_capacity(n);

    while let Some(idx) = queue.pop_front() {
        order.push(idx);
        for &dep in &dependents[idx] {
            in_degree[dep] -= 1;
            if in_degree[dep] == 0 {
                queue.push_back(dep);
            }
        }
    }

    if order.len() != n {
        return Err("cyclic or unsatisfied parents".to_string());
    }
    Ok(order)
}

fn validate_target(generated: &GeneratedTrace, target: usize) -> Result<(), String> {
    if target >= generated.trace.num_agents {
        return Err(format!(
            "target {} out of bounds for numAgents {}",
            target, generated.trace.num_agents
        ));
    }
    Ok(())
}

fn read_rss_bytes() -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if !line.starts_with("VmRSS:") {
            continue;
        }

        let parts = line.split_whitespace().collect::<Vec<_>>();
        if parts.len() < 2 {
            return None;
        }

        let kb = parts[1].parse::<u64>().ok()?;
        return Some(kb.saturating_mul(1024));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::{
        Patch, TraceFile, TraceTxn, ascii_replace_per_char, generate_operations,
        merge_remote_cpu_once, schedule_txns, utf16_to_char_index,
    };

    fn txn(parents: Vec<usize>, agent: usize, patches: Vec<Patch>) -> TraceTxn {
        TraceTxn { parents, num_children: 0, agent, time: String::new(), patches }
    }

    fn p(pos: usize, del: usize, ins: &str) -> Patch {
        Patch(pos, del, ins.to_string())
    }

    #[test]
    fn delivers_only_causal_past() {
        // txn 3 (agent 2) only knows txns 0 and 1. Agent 0's concurrent txn 2 must not be
        // delivered before it runs, or its delete at pos 3 would hit 'c' instead of 'Z'.
        let trace = TraceFile {
            kind: "concurrent".to_string(),
            end_content: "Yabc".to_string(),
            num_agents: 3,
            txns: vec![
                txn(vec![], 0, vec![p(0, 0, "abc")]),
                txn(vec![0], 1, vec![p(3, 0, "Z")]),
                txn(vec![0], 0, vec![p(0, 0, "Y")]),
                txn(vec![1], 2, vec![p(3, 1, "")]),
            ],
        };
        let generated = generate_operations(trace).expect("generation should succeed");
        for target in 0..3 {
            let check = merge_remote_cpu_once(&generated, target).expect("merge should succeed");
            assert!(check.matches, "target {target}: got {:?}", check.observed_content);
        }
    }

    #[test]
    fn sanitize_keeps_one_position_per_char() {
        assert_eq!(ascii_replace_per_char("a😀é b"), "a?? b");
        let trace = TraceFile {
            kind: "sequential".to_string(),
            end_content: "x😀y".to_string(),
            num_agents: 1,
            txns: vec![
                txn(vec![], 0, vec![p(0, 0, "x😀😀y")]),
                txn(vec![0], 0, vec![p(2, 1, "")]),
            ],
        };
        let generated = generate_operations(trace).expect("generation should succeed");
        let check = merge_remote_cpu_once(&generated, 0).expect("merge should succeed");
        assert!(check.matches, "got {:?}", check.observed_content);
    }

    #[test]
    fn schedules_txns_by_parents() {
        let trace = TraceFile {
            kind: "concurrent".to_string(),
            end_content: "abc".to_string(),
            num_agents: 2,
            txns: vec![
                TraceTxn {
                    parents: vec![1],
                    num_children: 0,
                    agent: 1,
                    time: "t2".to_string(),
                    patches: vec![Patch(1, 0, "b".to_string())],
                },
                TraceTxn {
                    parents: vec![],
                    num_children: 1,
                    agent: 0,
                    time: "t1".to_string(),
                    patches: vec![Patch(0, 0, "a".to_string())],
                },
            ],
        };

        let order = schedule_txns(&trace).expect("scheduler should succeed");
        assert_eq!(order, vec![1, 0]);
    }

    #[test]
    fn utf16_index_conversion_handles_surrogates() {
        let s = "a😀b";
        assert_eq!(utf16_to_char_index(s, 0), 0);
        assert_eq!(utf16_to_char_index(s, 1), 1);
        assert_eq!(utf16_to_char_index(s, 2), 1);
        assert_eq!(utf16_to_char_index(s, 3), 2);
        assert_eq!(utf16_to_char_index(s, 4), 3);
    }
}
