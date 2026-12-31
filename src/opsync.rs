//! The op-based baseline for the synchronization experiments (`sync_bench`): the same
//! LogootSplit document as DLS, with the delivery layer an op-based CRDT needs instead.
//!
//! An op-based CRDT has no state to join, so the only way to bring a replica that joins or
//! fell behind up to date is to replay the ops it lacks. Every replica therefore keeps the
//! log of every op it generated or received, each with an id (origin, per-origin counter),
//! and can never drop any of it: a replica may join at any time and need the whole log.
//! Anti-entropy exchanges version sets (per origin, the ids held, as intervals) and replies
//! with the logged ops the peer lacks, in log order. This is the log-based anti-entropy of
//! Bayou and of Golding's timestamped anti-entropy, without log truncation.
//!
//! Edits travel live as in DLS: broadcast when made, best effort, and the anti-entropy
//! repairs what was lost. DLS does not depend on this module.

use std::sync::Arc;

use ahash::AHashMap;

use crate::codec::{Dec, Enc, OpDecoder, OpEncoder};
use crate::delta::WireDelta;
use crate::document::Document;
use crate::dotstore::{iv_insert, iv_subtract};
use crate::sync::{Intervals, LogEntry, Peer};

/// Every op a replica holds, in the order it got them, indexed by id.
#[derive(Clone, Debug, Default)]
pub struct OpLog {
    entries: Vec<LogEntry>,
    /// Per origin: counter -> index in `entries` (`u32::MAX`: not held).
    by_site: AHashMap<u32, Vec<u32>>,
    /// Per origin: the counters held, as intervals.
    present: AHashMap<u32, Vec<(u32, u32)>>,
}

impl OpLog {
    pub fn len(&self) -> usize { self.entries.len() }

    pub fn is_empty(&self) -> bool { self.entries.is_empty() }

    pub fn contains(&self, site: u32, n: u32) -> bool {
        self.by_site.get(&site)
            .and_then(|v| v.get(n as usize))
            .is_some_and(|&i| i != u32::MAX)
    }

    /// Append an op; false if it is already held.
    pub fn push(&mut self, e: LogEntry) -> bool {
        let site = e.op.site;
        let slots = self.by_site.entry(site).or_default();
        let n = e.n as usize;
        if slots.len() <= n {
            slots.resize(n + 1, u32::MAX);
        } else if slots[n] != u32::MAX {
            return false;
        }
        slots[n] = self.entries.len() as u32;
        iv_insert(self.present.entry(site).or_default(), e.n, e.n + 1);
        self.entries.push(e);
        true
    }

    /// The version set: per origin (sorted), the counters held.
    pub fn summary(&self) -> Intervals {
        let mut out: Intervals = self.present.iter().map(|(s, v)| (*s, v.clone())).collect();
        out.sort_unstable_by_key(|(s, _)| *s);
        out
    }

    /// Indices, in log order, of the ops a replica holding `peer` lacks.
    fn missing_for(&self, peer: &Intervals) -> Vec<u32> {
        let mut out = Vec::new();
        for (site, have) in &self.present {
            let missing = match peer.binary_search_by_key(site, |(s, _)| *s) {
                Ok(i) => iv_subtract(have, &peer[i].1),
                Err(_) => have.clone(),
            };
            let slots = &self.by_site[site];
            for (lo, hi) in missing {
                out.extend((lo..hi).map(|n| slots[n as usize]));
            }
        }
        out.sort_unstable();
        out
    }
}

/// A replica of op-based LogootSplit: the document and the log of every op.
#[derive(Clone, Debug)]
pub struct OpReplica {
    pub doc: Document,
    pub log: OpLog,
    next_n: u32,
}

impl OpReplica {
    pub fn new(site: u32) -> Self {
        OpReplica { doc: Document::new(site), log: OpLog::default(), next_n: 0 }
    }

    fn record_local(&mut self, op: WireDelta) -> LogEntry {
        let e = LogEntry { n: self.next_n, op: Arc::new(op) };
        self.next_n += 1;
        self.log.push(e.clone());
        e
    }

    /// Local edits: apply, log, and return the op to broadcast.
    pub fn ins(&mut self, pos: usize, text: String) -> Option<LogEntry> {
        let op = self.doc.ins(pos, text)?;
        Some(self.record_local(op))
    }

    pub fn del(&mut self, from: usize, to: usize) -> LogEntry {
        let op = self.doc.del(from, to);
        self.record_local(op)
    }

    /// Apply an op delivered live or by anti-entropy; duplicates are dropped.
    pub fn receive(&mut self, e: &LogEntry) -> bool {
        if self.log.contains(e.op.site, e.n) { return false; }
        self.doc.apply_remote_op(&e.op);
        self.log.push(e.clone());
        true
    }

    /// `receive` for an op this replica owns (just decoded).
    pub fn receive_owned(&mut self, e: LogEntry) -> bool {
        if self.log.contains(e.op.site, e.n) { return false; }
        self.doc.apply_remote_op(&e.op);
        self.log.push(e);
        true
    }

    pub fn read(&mut self) -> String { self.doc.read() }
}

impl Peer for OpReplica {
    fn digest(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.intervals(&self.log.summary());
        e.buf
    }

    fn reply(&mut self, peer_digest: &[u8]) -> (Vec<u8>, usize) {
        let peer = Dec::new(peer_digest).intervals();
        let idxs = self.log.missing_for(&peer);
        let mut e = Enc::with_capacity(idxs.len() * 24);
        e.u32(idxs.len() as u32);
        let mut enc = OpEncoder::new();
        for &i in &idxs {
            let entry = &self.log.entries[i as usize];
            e.u32(entry.n);
            enc.op(&mut e, &entry.op);
        }
        (e.buf, idxs.len())
    }

    fn absorb(&mut self, payload: &[u8]) {
        let mut d = Dec::new(payload);
        let count = d.u32();
        let mut dec = OpDecoder::new();
        for _ in 0..count {
            let n = d.u32();
            let op = dec.op(&mut d);
            self.receive_owned(LogEntry { n, op: Arc::new(op) });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::{anti_entropy, pull};

    #[test]
    fn join_and_two_way_sync_converge() {
        let mut a = OpReplica::new(1);
        let mut b = OpReplica::new(2);
        a.ins(0, "hello world".into());
        a.del(0, 6);
        let mut c = OpReplica::new(3);
        pull(&mut c, &mut a);
        assert_eq!(c.read(), "world");
        // Concurrent edits on both sides, then one two-way session.
        c.ins(5, "!".into());
        b.ins(0, "hi ".into());
        anti_entropy(&mut b, &mut c);
        let (tb, tc) = (b.read(), c.read());
        assert_eq!(tb, tc);
        assert_eq!(c.log.len(), 4);
        // Nothing left to send: the reply is empty.
        let (payload, items) = b.reply(&c.digest());
        assert_eq!(items, 0);
        c.absorb(&payload);
        assert_eq!(c.read(), tc);
    }
}
