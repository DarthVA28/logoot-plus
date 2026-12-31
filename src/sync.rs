//! The anti-entropy (sync) layer of delta-state LogootSplit (DLS): bringing a replica
//! that missed deltas, was offline, or joins up to date.
//!
//! Edits travel as deltas (`WireDelta`), sent to every replica as soon as they are made,
//! best effort, and joined on arrival. `DlsReplica` adds what lets replicas converge anyway:
//! delta ids and a version vector, a buffer of recent deltas freed by acks, and the minimal
//! state delta as the fallback. See its docs.
//!
//! Sessions: `pull` (2 messages: digest, reply) and `anti_entropy` (3 messages: digest,
//! reply plus the replier's digest, counter-reply).
//!
//! The layer is optional: a `Document` alone applies deltas as before. Benchmarks that
//! compare with other CRDTs leave it out, as they leave out the delivery layer of op-based
//! CRDTs (`trace_bench --sync none`, the default).

use std::collections::VecDeque;
use std::sync::Arc;

use ahash::AHashMap;

use crate::codec::{Dec, Enc, OpDecoder, OpEncoder, frame, unframe};
use crate::delta::{OperationType, WireDelta};
use crate::document::Document;
use crate::dotstore::{Dot, iv_gaps, iv_insert, iv_intersect, iv_subtract};

/// Per site, sorted disjoint intervals. Sites ascending.
pub type Intervals = Vec<(u32, Vec<(u32, u32)>)>;

fn lookup(ivs: &Intervals, site: u32) -> Option<&[(u32, u32)]> {
    ivs.binary_search_by_key(&site, |(s, _)| *s).ok().map(|i| ivs[i].1.as_slice())
}

/// A delta and its id: (origin site `op.site`, per-origin counter `n`).
#[derive(Clone, Debug)]
pub struct LogEntry {
    pub n: u32,
    pub op: Arc<WireDelta>,
}

/// Give each delta of a stream (say, a trace's ops in the order they were made) its id:
/// per origin, counters 0, 1, 2, ...
pub fn tag_ops(ops: &[WireDelta]) -> Vec<LogEntry> {
    let mut next: AHashMap<u32, u32> = AHashMap::new();
    ops.iter().map(|op| {
        let n = next.entry(op.site).or_insert(0);
        let e = LogEntry { n: *n, op: Arc::new(op.clone()) };
        *n += 1;
        e
    }).collect()
}

/// One replica's side of an anti-entropy session; messages are bytes. `DlsReplica`
/// implements it, and so does the op-based baseline (`opsync`), so that experiments run
/// both through the same sessions.
pub trait Peer {
    /// What this replica holds, for the peer to work out what it lacks.
    fn digest(&self) -> Vec<u8>;
    /// What a peer with `peer_digest` lacks: the payload and its item count.
    fn reply(&mut self, peer_digest: &[u8]) -> (Vec<u8>, usize);
    /// Join a peer's reply.
    fn absorb(&mut self, payload: &[u8]);
}

/// Element flags in a STATE reply: how the fragment's left origin is given, and whether its
/// base id is the previous element's.
const ORIGIN_NONE: u8 = 0;
const ORIGIN_PREV: u8 = 1;
const ORIGIN_DOT: u8 = 2;
const E_SAME_BASE: u8 = 4;

// ─── DLS anti-entropy: delta buffer and version vector, with state as the fallback ──────

/// The anti-entropy layer of delta-state LogootSplit (DLS), after Almeida et al., "Delta
/// state replicated data types" (delta buffer, acks, state as the fallback), and Enes et
/// al., "Efficient synchronization of state-based CRDTs" (digest-driven sync: reply with the
/// minimal delta that brings the peer up to date).
///
/// Edits travel as deltas, sent to every replica as soon as they are made, with no delivery
/// guarantee. Applying a delta is a join: idempotent, and in any order (a delete that comes
/// before its insert waits). Anti-entropy repairs whatever live delivery missed: lost
/// messages, replicas that were offline, replicas that join.
///
/// A replica keeps:
///   - X, the CRDT state (`state`): the live fragments and the causal context C, every dot
///     ever seen (live or deleted), so deletes need no tombstones;
///   - V, a version vector of delta ids (`seen`): every delta gets an id (origin, counter),
///     and X is the join of the deltas in V, so equal V means equal X;
///   - B, a buffer of recent deltas (`meta`, `bytes`), in the order they were joined, each
///     kept as its wire message;
///   - per peer, per origin, how many of the origin's first deltas it is known to have
///     (`peer_prefix`).
///
/// A round between replicas i and j (`pull`: one way; `anti_entropy`: both ways):
///   1. j sends its digest: (V_j, C_j). It doubles as an ack: i notes, per origin, how many
///      of the origin's first deltas j has.
///   2. i replies with one of:
///      - EMPTY, if j has every delta i has;
///      - DELTAS, the deltas j lacks, if B still holds them all and they are few (fewer than
///        `state_per_fragment` per live fragment: past that, state is cheaper);
///      - STATE, the minimal delta from X_i to X_j: the live fragments with dots j has not
///        seen, the dots j has seen that are deleted at i, C_i and V_i.
///   3. j joins the reply into its state.
///
/// A buffered delta is dropped once every peer's digest shows it has it and every earlier
/// delta of the same origin (a few at a time, as new deltas arrive), except the newest
/// `retain`, which stay so that a peer only slightly behind still gets DELTAS. With `cap`,
/// the oldest are dropped past that length even if a peer lacks them: that peer then gets
/// STATE.
#[derive(Clone, Debug)]
pub struct DlsReplica {
    /// X: the document. Its dot store holds the causal context C: every dot ever seen,
    /// live or deleted.
    pub doc: Document,
    /// V: per origin (sorted), the ids of the deltas joined into `state`.
    seen: Intervals,
    /// B: recent deltas, oldest first, as their wire messages (`encode_delta`) back to back.
    /// Buffering a delta copies its message; dropping the oldest only moves the start, and
    /// the dropped bytes are reclaimed in bulk. A DELTAS reply copies messages.
    bytes: Vec<u8>,
    /// The offset of `bytes[0]`, counted over every byte ever buffered.
    bytes_base: u64,
    /// Per buffered delta, oldest first: its id and where its message starts.
    meta: VecDeque<Buffered>,
    /// Deltas dropped so far: the absolute position of `meta[0]`.
    popped: u64,
    next_n: u32,
    /// The other replicas. Empty: drop buffered deltas only past `cap`.
    peers: Vec<u32>,
    /// Per peer, from its last digest: per origin (sorted), how many of the origin's first
    /// deltas it has (the run of its V from counter 0).
    peer_prefix: AHashMap<u32, Vec<(u32, u32)>>,
    /// Per origin (sorted): the least of `peer_prefix` over `peers`. Every peer has the
    /// origin's deltas below it, so buffered ones may be dropped. Recomputed only when a
    /// digest has come since (`stable_dirty`) and the oldest buffered delta is not below it.
    stable: Vec<(u32, u32)>,
    stable_dirty: bool,
    /// Most deltas kept; `None`: no limit beyond acks.
    pub cap: Option<usize>,
    /// The newest deltas kept even once every peer has them (bounded by `cap`).
    pub retain: usize,
    /// Reply with state when the peer lacks more deltas than this many per live fragment.
    pub state_per_fragment: f64,
    /// What a peer gets when the deltas it lacks are no longer buffered.
    pub catch_up: CatchUp,
    /// Largest buffer length reached.
    pub max_buffered: usize,
    /// Replies sent, by kind.
    pub stats: DlsStats,
}

/// What a peer gets when the deltas it lacks are no longer all buffered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatchUp {
    /// DLS: the minimal state delta, joined into whatever the peer holds.
    StateDelta,
    /// The op-based baseline with a truncated log: a snapshot of the whole state, which
    /// replaces the peer's (an op-based CRDT has no join). So it may only go to a peer that
    /// holds nothing this replica lacks. It is sent when the log no longer holds what the
    /// peer lacks, and, like state, when the peer lacks more than `state_per_fragment` ops
    /// per live fragment; otherwise the peer gets the logged ops.
    Snapshot,
}

/// Replies a replica sent, by kind.
#[derive(Clone, Copy, Debug, Default)]
pub struct DlsStats {
    pub empty: u64,
    pub deltas: u64,
    pub state: u64,
}

/// Calibrated on the catch-up sweep: across traces, a state reply overtakes shipping deltas
/// once the missing deltas reach 0.2 to 0.45 times the number of live fragments.
pub const DEFAULT_STATE_PER_FRAGMENT: f64 = 0.33;


/// Buffered deltas dropped (at most) per new delta. Above one, the buffer drains while
/// deltas keep arriving. Dropping a little at a time, not in bulk after a round, matters for
/// speed: a burst of frees leaves the allocator handing out scattered, cold memory to the
/// deltas the next rounds apply (in cluster runs, bulk drops made rounds up to 1.5x slower).
const DROPS_PER_DELTA: usize = 2;

/// A buffered delta: its id, and where its message starts in `DlsReplica::bytes` (an
/// absolute offset).
#[derive(Clone, Copy, Debug)]
struct Buffered {
    site: u32,
    n: u32,
    start: u64,
}

/// Dropped bytes are reclaimed once at least this many, and at least half the buffer.
const COMPACT_MIN: usize = 4096;

/// A delta's wire message, as sent live and kept in the buffer: its counter, then the op
/// encoded on its own.
pub fn encode_delta(e: &LogEntry) -> Vec<u8> {
    let mut enc = Enc::new();
    write_delta(&mut enc, e.n, &e.op);
    enc.buf
}

fn write_delta(enc: &mut Enc, n: u32, op: &WireDelta) {
    enc.u32(n);
    OpEncoder::new().op(enc, op);
}

const R_EMPTY: u8 = 0;
const R_DELTAS: u8 = 1;
const R_STATE: u8 = 2;
const R_SNAPSHOT: u8 = 3;

fn iv_contains(ivs: &[(u32, u32)], v: u32) -> bool {
    let i = ivs.partition_point(|&(_, hi)| hi <= v);
    i < ivs.len() && ivs[i].0 <= v
}

fn iv_len(ivs: &[(u32, u32)]) -> usize {
    ivs.iter().map(|&(lo, hi)| (hi - lo) as usize).sum()
}

fn iv_union_into(dst: &mut Vec<(u32, u32)>, src: &[(u32, u32)]) {
    if dst.is_empty() {
        dst.extend_from_slice(src);
        return;
    }
    for &(lo, hi) in src { iv_insert(dst, lo, hi); }
}

impl DlsReplica {
    pub fn new(site: u32) -> Self {
        DlsReplica {
            doc: Document::new(site),
            seen: Vec::new(),
            bytes: Vec::new(),
            bytes_base: 0,
            meta: VecDeque::new(),
            popped: 0,
            next_n: 0,
            peers: Vec::new(),
            peer_prefix: AHashMap::new(),
            stable: Vec::new(),
            stable_dirty: false,
            cap: None,
            retain: 0,
            state_per_fragment: DEFAULT_STATE_PER_FRAGMENT,
            catch_up: CatchUp::StateDelta,
            max_buffered: 0,
            stats: DlsStats::default(),
        }
    }

    pub fn site(&self) -> u32 { self.doc.site_id() }

    /// The replicas whose acks a buffered delta waits for (this replica's own site is
    /// ignored). A peer not heard from yet holds every delta back until its first digest.
    pub fn set_members(&mut self, members: Vec<u32>) {
        let me = self.site();
        self.peers = members.into_iter().filter(|&m| m != me).collect();
        self.stable_dirty = true;
    }

    pub fn buffered(&self) -> usize { self.meta.len() }

    /// Bytes of the buffered deltas' messages.
    pub fn buffered_bytes(&self) -> usize {
        self.meta.front().map_or(0, |m| (self.end_offset() - m.start) as usize)
    }

    /// How many deltas this replica has joined.
    pub fn known(&self) -> usize { self.seen.iter().map(|(_, v)| iv_len(v)).sum() }

    pub fn has(&self, site: u32, n: u32) -> bool {
        lookup(&self.seen, site).is_some_and(|v| iv_contains(v, n))
    }

    /// V: per origin (sorted), the ids of the deltas this replica has joined.
    pub fn seen(&self) -> &Intervals { &self.seen }

    fn seen_at(&mut self, site: u32) -> &mut Vec<(u32, u32)> {
        let i = match self.seen.binary_search_by_key(&site, |(s, _)| *s) {
            Ok(i) => i,
            Err(i) => { self.seen.insert(i, (site, Vec::new())); i }
        };
        &mut self.seen[i].1
    }

    /// Buffer a delta whose message is in `bytes` from `start` on (just appended).
    fn push_at(&mut self, site: u32, n: u32, start: u64) {
        iv_insert(self.seen_at(site), n, n + 1);
        self.meta.push_back(Buffered { site, n, start });
        if self.cap.is_some_and(|c| self.meta.len() > c) { self.pop(); }
        self.max_buffered = self.max_buffered.max(self.meta.len());
        self.collect_upto(DROPS_PER_DELTA);
    }

    fn end_offset(&self) -> u64 { self.bytes_base + self.bytes.len() as u64 }

    /// Buffer a delta with its message.
    fn push_msg(&mut self, site: u32, n: u32, msg: &[u8]) {
        let start = self.end_offset();
        self.bytes.extend_from_slice(msg);
        self.push_at(site, n, start);
    }

    /// Buffer a delta, encoding its message in place.
    fn push_op(&mut self, n: u32, op: &WireDelta) {
        let start = self.end_offset();
        let mut enc = Enc { buf: std::mem::take(&mut self.bytes) };
        write_delta(&mut enc, n, op);
        self.bytes = enc.buf;
        self.push_at(op.site, n, start);
    }

    /// Drop the oldest buffered delta. Its bytes stay until enough have been dropped: then
    /// the rest moves to the front, which moves no more bytes than were dropped.
    fn pop(&mut self) {
        if self.meta.pop_front().is_none() { return; }
        self.popped += 1;
        let head = match self.meta.front() {
            Some(m) => (m.start - self.bytes_base) as usize,
            None => self.bytes.len(),
        };
        if self.meta.is_empty() || (head >= COMPACT_MIN && head * 2 >= self.bytes.len()) {
            self.bytes.drain(..head);
            self.bytes_base += head as u64;
        }
    }

    /// The message of the buffered delta at index `i` of `meta`.
    fn msg(&self, i: usize) -> &[u8] {
        let start = (self.meta[i].start - self.bytes_base) as usize;
        let end = self.meta.get(i + 1).map_or(self.bytes.len(), |m| (m.start - self.bytes_base) as usize);
        &self.bytes[start..end]
    }

    fn record_local(&mut self, op: WireDelta) -> LogEntry {
        let e = LogEntry { n: self.next_n, op: Arc::new(op) };
        self.next_n += 1;
        self.push_op(e.n, &e.op);
        e
    }

    /// Local edits: apply, buffer, and return the delta to broadcast.
    pub fn ins(&mut self, pos: usize, text: String) -> Option<LogEntry> {
        let op = self.doc.ins(pos, text)?;
        Some(self.record_local(op))
    }

    pub fn del(&mut self, from: usize, to: usize) -> LogEntry {
        let op = self.doc.del(from, to);
        self.record_local(op)
    }

    /// Join a delta delivered live or by anti-entropy; duplicates are dropped.
    /// The delta's message is encoded for the buffer: when it came off the wire, use
    /// `receive_encoded` or `receive_msg`, which keep the message as received.
    pub fn receive(&mut self, e: &LogEntry) -> bool {
        if self.has(e.op.site, e.n) { return false; }
        self.doc.apply_remote_op(&e.op);
        self.push_op(e.n, &e.op);
        true
    }

    /// `receive` for an owned delta.
    pub fn receive_owned(&mut self, e: LogEntry) -> bool { self.receive(&e) }

    /// `receive` for a delta that came with its wire message (`encode_delta`), already
    /// decoded into `e`: the buffer keeps `msg` as is.
    pub fn receive_encoded(&mut self, e: &LogEntry, msg: &[u8]) -> bool {
        self.join(e.n, &e.op, msg)
    }

    /// `receive` for a wire message (`encode_delta`): decode, join, and buffer it as is.
    pub fn receive_msg(&mut self, msg: &[u8]) -> bool {
        let mut d = Dec::new(msg);
        let n = d.u32();
        let op = OpDecoder::new().op(&mut d);
        self.join(n, &op, msg)
    }

    fn join(&mut self, n: u32, op: &WireDelta, msg: &[u8]) -> bool {
        if self.has(op.site, n) { return false; }
        self.doc.apply_remote_op(op);
        self.push_msg(op.site, n, msg);
        true
    }

    /// A digest from `peer` acks the deltas its V holds. Only each origin's run from counter
    /// 0 is kept: the oldest buffered delta goes first, and a delta past a gap in the run
    /// mostly sits behind the gap's own delta in the buffer anyway.
    fn note_digest(&mut self, peer: u32, peer_seen: &Intervals) {
        if !self.peers.contains(&peer) { return; }
        let p = self.peer_prefix.entry(peer).or_default();
        p.clear();
        p.extend(peer_seen.iter().filter_map(|(site, ivs)| match ivs.first() {
            Some(&(0, hi)) => Some((*site, hi)),
            _ => None,
        }));
        self.stable_dirty = true;
    }

    fn refresh_stable(&mut self) {
        self.stable_dirty = false;
        self.stable.clear();
        let mut peers = self.peers.iter();
        let Some(p) = peers.next().and_then(|q| self.peer_prefix.get(q)) else { return };
        self.stable.extend_from_slice(p);
        for q in peers {
            let Some(p) = self.peer_prefix.get(q) else { self.stable.clear(); return };
            // The origins both have, at the lesser prefix.
            let mut j = 0;
            self.stable.retain_mut(|(site, hi)| {
                while j < p.len() && p[j].0 < *site { j += 1; }
                if j < p.len() && p[j].0 == *site { *hi = (*hi).min(p[j].1); true } else { false }
            });
        }
    }

    fn is_stable(&self, site: u32, n: u32) -> bool {
        self.stable.binary_search_by_key(&site, |(s, _)| *s).is_ok_and(|i| n < self.stable[i].1)
    }

    /// Drop every buffered delta that every peer has, but the newest `retain`; returns how many. Replicas do this on
    /// their own a few at a time (`DROPS_PER_DELTA` per new delta); a caller may also run
    /// it, say on an idle replica.
    pub fn collect(&mut self) -> usize { self.collect_upto(usize::MAX) }

    fn collect_upto(&mut self, max: usize) -> usize {
        let mut n = 0;
        while n < max && self.meta.len() > self.retain {
            let Some(&m) = self.meta.front() else { break };
            if !self.is_stable(m.site, m.n) {
                if !self.stable_dirty { break; }
                self.refresh_stable();
                if !self.is_stable(m.site, m.n) { break; }
            }
            self.pop();
            n += 1;
        }
        n
    }

    fn merge_seen(&mut self, other: &Intervals) {
        for (site, ivs) in other {
            let dst = self.seen_at(*site);
            iv_union_into(dst, ivs);
        }
    }

    /// The minimal delta from this state to a peer with context `peer_ctx`.
    fn state_reply(&self, peer_ctx: &Intervals) -> (Vec<u8>, usize) {
        let ctx = self.context();
        let (elems, n_elems, mut live) = self.encode_elements(peer_ctx);
        let removed = dead_seen_by(&ctx, &mut live, peer_ctx);
        let n_removed: usize = removed.iter().map(|(_, r)| r.len()).sum();
        let mut e = Enc::with_capacity(elems.len() + 64);
        e.u8(R_STATE);
        e.intervals(&ctx);
        e.bytes(&elems);
        e.intervals(&removed);
        e.intervals(&self.seen);
        (e.buf, n_elems + n_removed)
    }
}

impl DlsReplica {
    /// The digest: (site, V, C).
    pub fn digest(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u32(self.site());
        e.intervals(&self.seen);
        e.intervals(&self.context());
        e.buf
    }

    /// What a peer with digest `peer_digest` lacks: EMPTY, DELTAS or STATE (see the type's
    /// docs). Returns the payload and its item count (deltas, or fragments plus removed
    /// intervals).
    pub fn reply(&mut self, peer_digest: &[u8]) -> (Vec<u8>, usize) {
        let mut d = Dec::new(peer_digest);
        let peer = d.u32();
        let peer_seen = d.intervals();
        let peer_ctx = d.intervals();
        self.note_digest(peer, &peer_seen);
        if peer_seen == self.seen {
            self.stats.empty += 1;
            return (vec![R_EMPTY], 0);
        }

        // The ids the peer lacks; are they all still buffered?
        let mut missing: Vec<(u32, Vec<(u32, u32)>)> = Vec::new();
        let mut n_missing = 0usize;
        for (site, have) in &self.seen {
            let m = match lookup(&peer_seen, *site) {
                Some(p) => iv_subtract(have, p),
                None => have.clone(),
            };
            if !m.is_empty() {
                n_missing += iv_len(&m);
                missing.push((*site, m));
            }
        }
        if n_missing == 0 {
            self.stats.empty += 1;
            return (vec![R_EMPTY], 0);
        }
        // A snapshot replaces the peer's state: only for a peer that has nothing we lack.
        let peer_within = self.catch_up == CatchUp::Snapshot && peer_seen.iter().all(|(site, ivs)| {
            lookup(&self.seen, *site).is_some_and(|mine| iv_subtract(ivs, mine).is_empty())
        });
        let many = (self.catch_up == CatchUp::StateDelta || peer_within)
            && n_missing as f64 > self.state_per_fragment * self.doc.blocks.node_count() as f64;
        let mut picked: Vec<usize> = Vec::new();
        if !many {
            picked.reserve(n_missing);
            // Find the missing deltas in the buffer, newest first: a peer mostly lacks recent
            // deltas, so the scan stops early. Per origin in `missing`, a cursor into its
            // intervals: back along the buffer an origin's counters mostly descend, so the
            // cursor only moves down and a delta costs a comparison or two; one out of order
            // falls back to a search.
            let mut cursor: Vec<usize> = missing.iter().map(|(_, ivs)| ivs.len()).collect();
            let (mut c_site, mut c_idx) = (u32::MAX, None);
            for (k, m) in self.meta.iter().enumerate().rev() {
                if picked.len() == n_missing { break; }
                if m.site != c_site {
                    c_site = m.site;
                    c_idx = missing.binary_search_by_key(&m.site, |(s, _)| *s).ok();
                }
                let Some(si) = c_idx else { continue };
                let ivs = &missing[si].1;
                let c = &mut cursor[si];
                let hit = if *c < ivs.len() && ivs[*c].0 <= m.n {
                    iv_contains(ivs, m.n)
                } else {
                    while *c > 0 && ivs[*c - 1].0 > m.n { *c -= 1; }
                    *c > 0 && m.n < ivs[*c - 1].1
                };
                if hit { picked.push(k); }
            }
            picked.reverse();
        }
        if many || picked.len() < n_missing {
            self.stats.state += 1;
            return match self.catch_up {
                CatchUp::StateDelta => self.state_reply(&peer_ctx),
                CatchUp::Snapshot => {
                    assert!(peer_within, "a snapshot would discard ops the peer holds and this replica lacks");
                    // The whole state: the state delta to a peer that has nothing.
                    let (mut buf, n) = self.state_reply(&Vec::new());
                    buf[0] = R_SNAPSHOT;
                    (buf, n)
                }
            };
        }
        self.stats.deltas += 1;
        // The messages, copied as they are: runs of consecutive deltas in one copy.
        let mut e = Enc::with_capacity(8 + picked.iter().map(|&i| self.msg(i).len()).sum::<usize>());
        e.u8(R_DELTAS);
        e.u32(picked.len() as u32);
        let mut k = 0;
        while k < picked.len() {
            let mut j = k + 1;
            while j < picked.len() && picked[j] == picked[j - 1] + 1 { j += 1; }
            let start = (self.meta[picked[k]].start - self.bytes_base) as usize;
            let last = picked[j - 1];
            let end = self.meta.get(last + 1).map_or(self.bytes.len(), |m| (m.start - self.bytes_base) as usize);
            e.bytes(&self.bytes[start..end]);
            k = j;
        }
        (e.buf, picked.len())
    }

    /// Join a peer's reply.
    pub fn absorb(&mut self, payload: &[u8]) {
        let mut d = Dec::new(payload);
        match d.u8() {
            R_EMPTY => {}
            R_DELTAS => {
                // Each delta is its wire message: decode it, and buffer the message as is.
                let count = d.u32();
                for _ in 0..count {
                    let start = d.pos();
                    let n = d.u32();
                    let op = OpDecoder::new().op(&mut d);
                    self.join(n, &op, &payload[start..d.pos()]);
                }
            }
            R_SNAPSHOT => {
                // Replace the state: start from an empty document and take the snapshot in.
                // Sound only if this replica holds nothing the snapshot lacks (say, ops of
                // its own not yet sent), which the experiments ensure.
                let before = std::mem::take(&mut self.seen);
                self.doc = Document::new(self.site());
                self.absorb_state(&mut d);
                assert!(before.iter().all(|(site, ivs)| {
                    lookup(&self.seen, *site).is_some_and(|now| iv_subtract(ivs, now).is_empty())
                }), "snapshot lacks deltas the replica holds");
            }
            _ => self.absorb_state(&mut d),
        }
    }

    /// Join a STATE reply (or a snapshot, into an empty state).
    fn absorb_state(&mut self, d: &mut Dec) {
        // The sender's context goes in last: marking it before the elements are inserted
        // would make those inserts no-ops.
        let ctx = d.intervals();
        self.absorb_elements(d);
        for (site, ivs) in d.intervals() {
            self.doc.delete_dot_intervals(site, &ivs);
        }
        self.absorb_context(&ctx);
        // Now X here includes X there, so V there is ours too.
        let their_seen = d.intervals();
        self.merge_seen(&their_seen);
    }

    pub fn read(&mut self) -> String { self.doc.read() }

    /// The number of live fragments: what a STATE reply is proportional to.
    pub fn fragments(&self) -> usize { self.doc.blocks.node_count() }
}

impl Peer for DlsReplica {
    fn digest(&self) -> Vec<u8> { DlsReplica::digest(self) }
    fn reply(&mut self, peer_digest: &[u8]) -> (Vec<u8>, usize) { DlsReplica::reply(self, peer_digest) }
    fn absorb(&mut self, payload: &[u8]) { DlsReplica::absorb(self, payload) }
}

// ─── State deltas: the minimal delta from this state to a peer's ─────────────────────

impl DlsReplica {
    /// Every dot this replica has seen: received inserts, plus the dots of deletes that
    /// are waiting for their insert (those dots are known to be dead).
    fn context(&self) -> Intervals {
        let pending = &self.doc.dotstore.pending;
        if pending.values().all(|ops| ops.is_empty()) {
            // The usual case: nothing pending, the context is what was received.
            let mut out: Intervals = self.doc.dotstore.received_sites()
                .filter(|(_, v)| !v.is_empty())
                .map(|(s, v)| (s, v.to_vec()))
                .collect();
            out.sort_unstable_by_key(|(s, _)| *s);
            return out;
        }
        let mut ctx: AHashMap<u32, Vec<(u32, u32)>> = self.doc.dotstore.received_sites()
            .map(|(s, v)| (s, v.to_vec()))
            .collect();
        for ops in self.doc.dotstore.pending.values() {
            for op in ops {
                for (dot, _, lo, hi) in &op.ids {
                    iv_insert(ctx.entry(dot.site).or_default(), *lo, *hi);
                }
            }
        }
        let mut out: Intervals = ctx.into_iter().filter(|(_, v)| !v.is_empty()).collect();
        out.sort_unstable_by_key(|(s, _)| *s);
        out
    }

    /// One pass over the document, in order: encode the live fragments whose dots are not
    /// in `peer` (count, then elements; see `absorb_elements`), and collect this replica's
    /// live dots per site, sorted.
    fn encode_elements(&self, peer: &Intervals) -> (Vec<u8>, usize, AHashMap<u32, Vec<(u32, u32)>>) {
        let doc = &self.doc;
        let mut elems = Enc::new();
        let mut n_elems = 0usize;
        let mut live: AHashMap<u32, Vec<(u32, u32)>> = AHashMap::new();
        let mut left: Option<Dot> = None; // the char before the current node, here
        let mut last_emitted: Option<Dot> = None;
        let mut last_base: Option<&[u32]> = None;
        for node in doc.blocks.inorder_iter() {
            let (lo, hi) = (node.offset, node.offset + node.size as u32);
            let site = node.creator;
            live.entry(site).or_default().push((lo, hi));
            let gaps = match lookup(peer, site) {
                Some(p) => iv_gaps(p, lo, hi),
                None => smallvec::smallvec![(lo, hi)],
            };
            for (g_lo, g_hi) in gaps {
                // Placement hint: the char left of the fragment here. The peer has it if it
                // is live there or was emitted just before; else it falls back to a search.
                let origin = if g_lo == lo { left } else { Some(Dot { site, b_idx: node.block_idx, seq: g_lo - 1 }) };
                let base = doc.id_arena.get_slice_unchecked(node.base_id);
                let mut flags = match origin {
                    None => ORIGIN_NONE,
                    Some(o) if Some(o) == last_emitted => ORIGIN_PREV,
                    Some(_) => ORIGIN_DOT,
                };
                let same_base = last_base == Some(base);
                if same_base { flags |= E_SAME_BASE; }
                elems.u8(flags);
                elems.u32(site);
                elems.u32(node.block_idx);
                elems.u32(g_lo);
                elems.u32(g_hi - g_lo);
                if !same_base { elems.path(base); }
                elems.bytes(&node.content.as_bytes()[(g_lo - lo) as usize..(g_hi - lo) as usize]);
                if flags & 3 == ORIGIN_DOT { elems.dot(origin.as_ref().unwrap()); }
                last_emitted = Some(Dot { site, b_idx: node.block_idx, seq: g_hi - 1 });
                last_base = Some(base);
                n_elems += 1;
            }
            left = Some(Dot { site, b_idx: node.block_idx, seq: hi - 1 });
        }
        for v in live.values_mut() { v.sort_unstable(); }
        let mut out = Enc::with_capacity(elems.buf.len() + 5);
        out.u32(n_elems as u32);
        out.bytes(&elems.buf);
        (out.buf, n_elems, live)
    }

    /// Insert the elements written by `encode_elements`. The caller marks the sender's
    /// context received afterwards (`absorb_context`).
    fn absorb_elements(&mut self, d: &mut Dec) {
        let n = d.u32();
        let mut last_emitted: Option<Dot> = None;
        let mut last_base: Vec<u32> = Vec::new();
        for _ in 0..n {
            let flags = d.u8();
            let site = d.u32();
            let b_idx = d.u32();
            let lo = d.u32();
            let len = d.u32();
            if flags & E_SAME_BASE == 0 { last_base = d.path(); }
            let content = d.str(len as usize);
            let origin_left = match flags & 3 {
                ORIGIN_NONE => None,
                ORIGIN_PREV => last_emitted,
                _ => Some(d.dot()),
            };
            let op = WireDelta {
                op_type: OperationType::Insert,
                ids: vec![(Dot { site, b_idx, seq: lo }, last_base.clone(), lo, lo + len)],
                origin_left,
                payload: Some(content),
                site,
            };
            // Fragments come in document order, so their seqs are out of order per site:
            // check for duplicates read-only and mark the context in one merge below.
            let unseen = self.doc.dotstore.unreceived(site, lo, lo + len);
            if unseen.len() == 1 && unseen[0] == (lo, lo + len) {
                self.doc.insert_unreceived_fragment(&op);
            } else if !unseen.is_empty() {
                self.doc.apply_remote_op(&op);
            }
            last_emitted = Some(Dot { site, b_idx, seq: lo + len - 1 });
        }
    }

    /// Mark a state sender's context received. Last: marking it before the elements are
    /// inserted would make those inserts no-ops. It covers every fragment inserted: they
    /// are live at the sender.
    fn absorb_context(&mut self, ctx: &Intervals) {
        for (site, ivs) in ctx {
            self.doc.dotstore.merge_received(*site, ivs);
        }
        self.doc.dotstore.prune_pending();
    }
}

/// Per site: the dots of `ctx` (this replica's context) that are not in `live` (this
/// replica's live dots) and are in `peer`. Sites with none are left out.
fn dead_seen_by(ctx: &Intervals, live: &mut AHashMap<u32, Vec<(u32, u32)>>, peer: &Intervals) -> Intervals {
    let mut out = Vec::new();
    for (site, seen) in ctx {
        let Some(peer_seen) = lookup(peer, *site) else { continue };
        let dead = match live.get(site) {
            Some(l) => iv_subtract(seen, l),
            None => seen.clone(),
        };
        let r = iv_intersect(&dead, peer_seen);
        if !r.is_empty() { out.push((*site, r)); }
    }
    out
}

// ─── Sessions ──────────────────────────────────────────────────────────────────────

/// What a session sent.
#[derive(Clone, Debug, Default)]
pub struct SyncReport {
    /// Size of each message, in order.
    pub message_bytes: Vec<usize>,
    /// Deltas, or fragments plus removed intervals, shipped.
    pub items: usize,
}

impl SyncReport {
    pub fn messages(&self) -> usize { self.message_bytes.len() }
    pub fn total_bytes(&self) -> usize { self.message_bytes.iter().sum() }
}

/// `receiver` catches up with `sender` (one direction): digest, then reply.
pub fn pull<R: Peer>(receiver: &mut R, sender: &mut R) -> SyncReport {
    let digest = receiver.digest();
    let (payload, items) = sender.reply(&digest);
    receiver.absorb(&payload);
    SyncReport { message_bytes: vec![digest.len(), payload.len()], items }
}

/// Two-way anti-entropy between `a` and `b`, started by `b`:
/// b -> a: digest; a -> b: reply + a's digest; b -> a: counter-reply.
pub fn anti_entropy<R: Peer>(a: &mut R, b: &mut R) -> SyncReport {
    let m1 = b.digest();
    let (payload, items_a) = a.reply(&m1);
    let m2 = frame(&a.digest(), &payload);
    // b answers a's digest before absorbing a's reply, so it does not echo back what a sent.
    let (a_digest, a_payload) = unframe(&m2);
    let (m3, items_b) = b.reply(a_digest);
    b.absorb(a_payload);
    a.absorb(&m3);
    SyncReport { message_bytes: vec![m1.len(), m2.len(), m3.len()], items: items_a + items_b }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{RngExt, SeedableRng};
    use rand::rngs::StdRng;

    /// A cluster of DLS replicas: lossy live delivery, replicas going offline, joins.
    struct Cluster {
        reps: Vec<DlsReplica>,
        online: Vec<bool>,
        /// Every delta made, in the order made (which is causal).
        made: Vec<LogEntry>,
    }

    impl Cluster {
        /// Mix variants across replicas: no cap; no buffer at all (every catch-up is a
        /// state reply, even for a gap of one delta); a tiny buffer with every catch-up a
        /// state reply; deltas whenever buffered; GC by acks on even sites.
        fn replica(site: u32) -> DlsReplica {
            let mut r = DlsReplica::new(site);
            let v = site as usize % 5;
            r.cap = [None, Some(0), Some(4), None, Some(16)][v];
            r.state_per_fragment = [DEFAULT_STATE_PER_FRAGMENT, f64::INFINITY, 0.0, 1.0, DEFAULT_STATE_PER_FRAGMENT][v];
            r
        }

        fn set_members(&mut self) {
            let all: Vec<u32> = (0..self.reps.len() as u32).collect();
            for (i, r) in self.reps.iter_mut().enumerate() {
                if i % 2 == 0 { r.set_members(all.clone()); }
            }
        }

        fn new(n: usize) -> Self {
            let mut c = Cluster { reps: (0..n as u32).map(Self::replica).collect(), online: vec![true; n], made: Vec::new() };
            c.set_members();
            c
        }

        fn join(&mut self) -> usize {
            let site = self.reps.len();
            self.reps.push(Self::replica(site as u32));
            self.online.push(true);
            self.set_members();
            site
        }

        /// A local edit at `i`, broadcast live; each online peer gets it unless it is lost.
        fn edit(&mut self, rng: &mut StdRng, i: usize, loss: f64) {
            let len = self.reps[i].read().len();
            let e = if len > 0 && rng.random_range(0..10) < 3 {
                let from = rng.random_range(0..len);
                let to = rng.random_range(from + 1..=len.min(from + 6));
                self.reps[i].del(from, to)
            } else {
                let pos = rng.random_range(0..=len);
                let n = rng.random_range(1..4);
                let text: String = (0..n).map(|_| (b'a' + rng.random_range(0..26u8)) as char).collect();
                self.reps[i].ins(pos, text).unwrap()
            };
            self.made.push(e.clone());
            if !self.online[i] { return; }
            for j in 0..self.reps.len() {
                if j != i && self.online[j] && !rng.random_bool(loss) {
                    self.reps[j].receive(&e);
                }
            }
        }

        fn pair(&mut self, a: usize, b: usize) -> (&mut DlsReplica, &mut DlsReplica) {
            assert_ne!(a, b);
            if a < b {
                let (l, h) = self.reps.split_at_mut(b);
                (&mut l[a], &mut h[0])
            } else {
                let (l, h) = self.reps.split_at_mut(a);
                (&mut h[0], &mut l[b])
            }
        }

        /// Two-way anti-entropy, or `b` pulling from `a`.
        fn sync(&mut self, a: usize, b: usize, two_way: bool) {
            let (ra, rb) = self.pair(a, b);
            if two_way { anti_entropy(ra, rb); } else { pull(rb, ra); }
        }

        /// The text every replica must reach: every delta made, applied in order.
        fn expected(&self) -> String {
            let mut d = Document::new(u32::MAX);
            for e in &self.made { d.apply_remote_op(&e.op); }
            d.read()
        }
    }

    fn run_cluster(seed: u64) {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut c = Cluster::new(3);
        for _ in 0..300 {
            let n = c.reps.len();
            match rng.random_range(0..100) {
                0..70 => {
                    let i = rng.random_range(0..n);
                    c.edit(&mut rng, i, 0.2);
                }
                70..80 => {
                    let i = rng.random_range(0..n);
                    c.online[i] = !c.online[i];
                }
                80..97 => {
                    let a = rng.random_range(0..n);
                    let b = (a + rng.random_range(1..n)) % n;
                    let two_way = rng.random_bool(0.7);
                    c.sync(a, b, two_way);
                }
                _ if n < 7 => {
                    let new = c.join();
                    let peer = rng.random_range(0..new);
                    c.sync(peer, new, false);
                }
                _ => {}
            }
        }
        // Heal: two rounds of a ring of anti-entropy reach everyone.
        let n = c.reps.len();
        for _ in 0..2 {
            for i in 0..n { c.sync(i, (i + 1) % n, true); }
        }
        let expected = c.expected();
        for i in 0..n {
            assert_eq!(c.reps[i].read(), expected, "seed {seed}: replica {i} diverged");
            assert_eq!(c.reps[i].known(), c.made.len(), "seed {seed}: replica {i} lacks delta ids");
            assert!(c.reps[i].doc.dotstore.pending.is_empty(), "seed {seed}: replica {i} has pending deletes");
            assert!(c.reps[i].buffered() <= c.reps[i].max_buffered);
        }
        // Converged means the same delta ids, so a round ships nothing.
        for i in 0..n {
            for j in 0..n {
                if i == j { continue; }
                let mut a = c.reps[i].clone();
                let mut b = c.reps[j].clone();
                let r = anti_entropy(&mut a, &mut b);
                assert_eq!((r.items, r.messages()), (0, 3), "seed {seed}: converged {i} <-> {j}");
            }
        }
    }

    #[test]
    fn lossy_cluster_with_outages_and_joins_converges() {
        for seed in 0..300 {
            run_cluster(seed);
        }
    }

    #[test]
    fn fresh_join_copies_document() {
        let mut a = DlsReplica::new(0);
        a.ins(0, "hello world".into());
        a.del(2, 4);
        a.ins(5, "XYZ".into());
        let mut n = DlsReplica::new(1);
        let r = pull(&mut n, &mut a);
        assert_eq!(n.read(), a.read());
        assert_eq!(r.messages(), 2);
        // The newcomer got state, and with it every id: nothing left to send either way.
        let r = anti_entropy(&mut a, &mut n);
        assert_eq!((r.items, r.messages()), (0, 3));
    }

    #[test]
    fn state_reply_conveys_deletes_of_unseen_and_seen_chars() {
        // b saw "abcdef" then went offline; a deleted "cd" and typed and deleted "zz".
        let mut a = DlsReplica::new(0);
        a.cap = Some(0); // no buffer: b gets state
        let op = a.ins(0, "abcdef".into()).unwrap();
        let mut b = DlsReplica::new(1);
        b.receive(&op);
        a.del(2, 4);
        let zz = a.ins(2, "zz".into()).unwrap();
        a.del(2, 4);
        assert_eq!(reply_kind(&mut a, &b), R_STATE);
        pull(&mut b, &mut a);
        assert_eq!(b.read(), "abef");
        // The "zz" insert turning up late is a duplicate by id ...
        assert!(!b.receive(&zz));
        // ... and by dots: the context says they were seen, so they do not come back.
        b.doc.apply_remote_op(&zz.op);
        assert_eq!(b.read(), "abef");
    }

    #[test]
    fn state_reply_resolves_pending_delete() {
        // c deletes a char of a's insert; b gets the delete before the insert.
        let mut a = DlsReplica::new(0);
        let ins = a.ins(0, "abc".into()).unwrap();
        let mut c = DlsReplica::new(2);
        c.receive(&ins);
        let del = c.del(1, 2);
        let mut b = DlsReplica::new(1);
        b.receive(&del);
        assert_eq!(b.doc.dotstore.pending.len(), 1);
        // b and a sync by state both ways (a never saw the delete): b keeps 'b' deleted ...
        a.cap = Some(0);
        b.cap = Some(0);
        let r = anti_entropy(&mut a, &mut b);
        assert_eq!(r.messages(), 3);
        assert_eq!(b.read(), "ac");
        assert!(b.doc.dotstore.pending.is_empty());
        // ... and a learns the delete from b.
        assert_eq!(a.read(), "ac");
        assert_eq!((a.known(), b.known()), (2, 2));
    }

    /// A replica that saw "base" text, then a peer that made `edits` more edits.
    fn diverged(edits: usize, cap: Option<usize>) -> (DlsReplica, DlsReplica) {
        let mut a = DlsReplica::new(0);
        a.cap = cap;
        let mut b = DlsReplica::new(1);
        for i in 0..40 {
            let e = a.ins(i * 3, "abc".into()).unwrap();
            b.receive(&e);
        }
        let mut rng = StdRng::seed_from_u64(1);
        for _ in 0..edits {
            let len = a.read().len();
            if rng.random_bool(0.5) && len > 2 {
                let from = rng.random_range(0..len - 1);
                a.del(from, from + 1);
            } else {
                a.ins(rng.random_range(0..=len), "q".into());
            }
        }
        (a, b)
    }

    fn reply_kind(a: &mut DlsReplica, b: &DlsReplica) -> u8 {
        a.clone().reply(&b.digest()).0[0]
    }

    #[test]
    fn dls_small_gap_ships_deltas_large_gap_ships_state() {
        // The test document is a single fragment: count by deltas instead.
        let (mut a, mut b) = diverged(5, None);
        a.state_per_fragment = f64::INFINITY;
        assert_eq!(reply_kind(&mut a, &b), R_DELTAS);
        let r = pull(&mut b, &mut a);
        assert_eq!(b.read(), a.read());
        assert_eq!((r.messages(), r.items), (2, 5));

        // A large gap: state, in one round trip too.
        let (mut a, mut b) = diverged(200, None);
        assert_eq!(reply_kind(&mut a, &b), R_STATE);
        let r = pull(&mut b, &mut a);
        assert_eq!(r.messages(), 2);
        assert_eq!(b.read(), a.read());
        let r = anti_entropy(&mut a, &mut b);
        assert_eq!((r.items, r.messages()), (0, 3));
        assert_eq!((a.stats.state, a.stats.empty, b.stats.empty), (1, 1, 1));
    }

    #[test]
    fn dls_state_reply_conveys_deletes_without_buffer() {
        // No buffer: a small gap still has to go as state, deletes included.
        let (mut a, mut b) = diverged(60, Some(0));
        a.state_per_fragment = f64::INFINITY;
        assert_eq!(reply_kind(&mut a, &b), R_STATE);
        let r = pull(&mut b, &mut a);
        assert_eq!(r.messages(), 2);
        assert_eq!(b.read(), a.read());
        assert_eq!(b.known(), a.known());
        let r = anti_entropy(&mut a, &mut b);
        assert_eq!((r.items, r.messages()), (0, 3));
    }

    #[test]
    fn snapshot_catch_up_replaces_state() {
        // The truncated op-based baseline: a peer whose missing ops are no longer logged
        // gets the whole state, which replaces its own; one whose are logged gets the ops.
        for (edits, cap) in [(60, Some(0)), (60, None)] {
            let (mut a, mut b) = diverged(edits, cap);
            a.catch_up = CatchUp::Snapshot;
            // The test document is a single fragment: count by ops, so ops go while logged.
            a.state_per_fragment = f64::INFINITY;
            let expected = if cap.is_some() { R_SNAPSHOT } else { R_DELTAS };
            assert_eq!(reply_kind(&mut a, &b), expected);
            pull(&mut b, &mut a);
            assert_eq!(b.read(), a.read());
            assert_eq!(b.known(), a.known());
            // A replica with nothing at all, too.
            let mut c = DlsReplica::new(9);
            pull(&mut c, &mut a);
            assert_eq!(c.read(), a.read());
        }
    }

    #[test]
    fn dls_gc_waits_for_every_peer_digest() {
        let mut a = DlsReplica::new(0);
        let mut b = DlsReplica::new(1);
        let mut c = DlsReplica::new(2);
        for r in [&mut a, &mut b, &mut c] { r.set_members(vec![0, 1, 2]); }
        for i in 0..10 {
            let e = a.ins(i, "x".into()).unwrap();
            b.receive(&e);
        }
        // b's digest shows it has everything; c has not been heard from.
        anti_entropy(&mut a, &mut b);
        assert_eq!(a.collect(), 0);
        // A round with c brings c up to date, but a only knows once c's next digest says so.
        anti_entropy(&mut a, &mut c);
        assert_eq!(c.read(), a.read());
        assert_eq!(a.collect(), 0);
        anti_entropy(&mut a, &mut c);
        assert_eq!(a.buffered(), 10, "rounds that bring no delta drop nothing by themselves");
        assert_eq!(a.collect(), 10);
        // Later edits are buffered again, and served from the buffer.
        a.state_per_fragment = f64::INFINITY;
        let e = a.ins(0, "y".into()).unwrap();
        b.receive(&e);
        assert_eq!(reply_kind(&mut a, &c), R_DELTAS);
    }

    #[test]
    fn dls_retain_keeps_newest_deltas_after_acks() {
        let mut a = DlsReplica::new(0);
        let mut b = DlsReplica::new(1);
        let mut c = DlsReplica::new(2);
        a.set_members(vec![0, 2]);
        a.retain = 4;
        a.state_per_fragment = f64::INFINITY;
        for i in 0..10 {
            let e = a.ins(i, "x".into()).unwrap();
            c.receive(&e);
            if i < 7 { b.receive(&e); }
        }
        anti_entropy(&mut a, &mut c);
        assert_eq!(a.collect(), 6);
        assert_eq!(a.buffered(), 4);
        assert!(a.buffered_bytes() > 0);
        // b is not a member and lacks the last 3 deltas, all within the newest 4.
        assert_eq!(reply_kind(&mut a, &b), R_DELTAS);
        pull(&mut b, &mut a);
        assert_eq!(b.read(), a.read());
        // A peer lacking more than the newest 4 gets state.
        let d = DlsReplica::new(3);
        assert_eq!(reply_kind(&mut a, &d), R_STATE);
    }

    #[test]
    fn dls_lost_reply_never_drops_what_a_peer_lacks() {
        // Acks come from digests, not from sending: a reply that never arrives acks nothing.
        let mut a = DlsReplica::new(0);
        let mut b = DlsReplica::new(1);
        a.set_members(vec![0, 1]);
        for i in 0..10 { a.ins(i, "x".into()); }
        let _lost = a.reply(&b.digest());
        assert_eq!(a.collect(), 0);
        a.state_per_fragment = f64::INFINITY;
        assert_eq!(reply_kind(&mut a, &b), R_DELTAS);
        pull(&mut b, &mut a);
        assert_eq!(b.read(), a.read());
    }
}
