//! A small binary wire codec (LEB128 varints) used by the sync protocols, so that message
//! sizes and timings include real encoding and decoding. Both protocols share it.

use crate::delta::{OperationType, WireDelta};
use crate::dotstore::Dot;

#[derive(Default)]
pub struct Enc {
    pub buf: Vec<u8>,
}

impl Enc {
    pub fn new() -> Self { Enc { buf: Vec::new() } }

    pub fn with_capacity(n: usize) -> Self { Enc { buf: Vec::with_capacity(n) } }

    #[inline]
    pub fn u8(&mut self, v: u8) { self.buf.push(v); }

    #[inline]
    pub fn u32(&mut self, mut v: u32) {
        while v >= 0x80 {
            self.buf.push((v as u8) | 0x80);
            v >>= 7;
        }
        self.buf.push(v as u8);
    }

    #[inline]
    pub fn bytes(&mut self, b: &[u8]) { self.buf.extend_from_slice(b); }

    pub fn path(&mut self, p: &[u32]) {
        self.u32(p.len() as u32);
        for &x in p { self.u32(x); }
    }

    pub fn dot(&mut self, d: &Dot) {
        self.u32(d.site);
        self.u32(d.b_idx);
        self.u32(d.seq);
    }

    /// A per-site interval set: sites ascending, intervals as (gap from previous hi, length).
    pub fn intervals(&mut self, sites: &[(u32, Vec<(u32, u32)>)]) {
        self.u32(sites.len() as u32);
        for (site, ivs) in sites {
            self.u32(*site);
            self.u32(ivs.len() as u32);
            let mut prev = 0;
            for &(lo, hi) in ivs {
                self.u32(lo - prev);
                self.u32(hi - lo);
                prev = hi;
            }
        }
    }
}

pub struct Dec<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Dec<'a> {
    pub fn new(buf: &'a [u8]) -> Self { Dec { buf, pos: 0 } }

    pub fn is_empty(&self) -> bool { self.pos >= self.buf.len() }

    /// Bytes read so far.
    pub fn pos(&self) -> usize { self.pos }

    #[inline]
    pub fn u8(&mut self) -> u8 {
        let v = *self.buf.get(self.pos).expect("malformed message: truncated");
        self.pos += 1;
        v
    }

    #[inline]
    pub fn u32(&mut self) -> u32 {
        let mut v = 0u32;
        let mut shift = 0;
        loop {
            let b = self.u8();
            v |= ((b & 0x7f) as u32) << shift;
            if b & 0x80 == 0 { return v; }
            shift += 7;
        }
    }

    #[inline]
    pub fn bytes(&mut self, n: usize) -> &'a [u8] {
        let end = self.pos + n;
        let s = self.buf.get(self.pos..end).expect("malformed message: truncated");
        self.pos = end;
        s
    }

    pub fn str(&mut self, n: usize) -> String {
        String::from_utf8(self.bytes(n).to_vec()).expect("malformed message: invalid utf-8")
    }

    pub fn path(&mut self) -> Vec<u32> {
        let n = self.u32() as usize;
        (0..n).map(|_| self.u32()).collect()
    }

    pub fn dot(&mut self) -> Dot {
        let site = self.u32();
        let b_idx = self.u32();
        let seq = self.u32();
        Dot { site, b_idx, seq }
    }

    pub fn intervals(&mut self) -> Vec<(u32, Vec<(u32, u32)>)> {
        let n = self.u32() as usize;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            let site = self.u32();
            let k = self.u32() as usize;
            let mut ivs = Vec::with_capacity(k);
            let mut prev = 0;
            for _ in 0..k {
                let lo = prev + self.u32();
                let hi = lo + self.u32();
                ivs.push((lo, hi));
                prev = hi;
            }
            out.push((site, ivs));
        }
        out
    }
}

const F_DELETE: u8 = 1;
const F_ORIGIN: u8 = 2;
const F_PAYLOAD: u8 = 4;
const F_SAME_BASE: u8 = 8;

/// Encodes a stream of ops. Consecutive ops that carry the same base identifier (a run of
/// typing extends one block) send it once.
pub struct OpEncoder {
    last_base: Vec<u32>,
}

impl OpEncoder {
    pub fn new() -> Self { OpEncoder { last_base: Vec::new() } }

    pub fn op(&mut self, e: &mut Enc, op: &WireDelta) {
        let is_delete = op.op_type == OperationType::Delete;
        let same_base = !is_delete && !op.ids.is_empty() && op.ids[0].1 == self.last_base;
        let mut flags = 0;
        if is_delete { flags |= F_DELETE; }
        if op.origin_left.is_some() { flags |= F_ORIGIN; }
        if op.payload.is_some() { flags |= F_PAYLOAD; }
        if same_base { flags |= F_SAME_BASE; }
        e.u8(flags);
        e.u32(op.site);
        e.u32(op.ids.len() as u32);
        for (i, (dot, path, lo, hi)) in op.ids.iter().enumerate() {
            e.u32(dot.site);
            e.u32(dot.b_idx);
            e.u32(*lo);
            e.u32(lo.wrapping_sub(dot.seq));
            e.u32(hi - lo);
            if !(i == 0 && same_base) {
                e.path(path);
            }
        }
        if !is_delete && !same_base && !op.ids.is_empty() {
            self.last_base.clone_from(&op.ids[0].1);
        }
        if let Some(o) = &op.origin_left { e.dot(o); }
        if let Some(p) = &op.payload {
            e.u32(p.len() as u32);
            e.bytes(p.as_bytes());
        }
    }
}

pub struct OpDecoder {
    last_base: Vec<u32>,
}

impl OpDecoder {
    pub fn new() -> Self { OpDecoder { last_base: Vec::new() } }

    pub fn op(&mut self, d: &mut Dec) -> WireDelta {
        let flags = d.u8();
        let is_delete = flags & F_DELETE != 0;
        let site = d.u32();
        let n = d.u32() as usize;
        let mut ids = Vec::with_capacity(n);
        for i in 0..n {
            let dsite = d.u32();
            let b_idx = d.u32();
            let lo = d.u32();
            let seq = lo.wrapping_sub(d.u32());
            let hi = lo + d.u32();
            let path = if i == 0 && flags & F_SAME_BASE != 0 {
                self.last_base.clone()
            } else {
                d.path()
            };
            if i == 0 && !is_delete && flags & F_SAME_BASE == 0 {
                self.last_base.clone_from(&path);
            }
            ids.push((Dot { site: dsite, b_idx, seq }, path, lo, hi));
        }
        let origin_left = if flags & F_ORIGIN != 0 { Some(d.dot()) } else { None };
        let payload = if flags & F_PAYLOAD != 0 {
            let len = d.u32() as usize;
            Some(d.str(len))
        } else {
            None
        };
        WireDelta {
            op_type: if is_delete { OperationType::Delete } else { OperationType::Insert },
            ids,
            origin_left,
            payload,
            site,
        }
    }
}

/// Bidirectional frame: the sender's digest followed by its payload.
pub fn frame(digest: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut e = Enc::with_capacity(digest.len() + payload.len() + 5);
    e.u32(digest.len() as u32);
    e.bytes(digest);
    e.bytes(payload);
    e.buf
}

pub fn unframe(msg: &[u8]) -> (&[u8], &[u8]) {
    let mut d = Dec::new(msg);
    let n = d.u32() as usize;
    let digest = d.bytes(n);
    (digest, &msg[d.pos..])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varint_roundtrip() {
        let mut e = Enc::new();
        for v in [0u32, 1, 127, 128, 300, 16384, u32::MAX] { e.u32(v); }
        let mut d = Dec::new(&e.buf);
        for v in [0u32, 1, 127, 128, 300, 16384, u32::MAX] { assert_eq!(d.u32(), v); }
        assert!(d.is_empty());
    }

    #[test]
    fn op_roundtrip() {
        let ops = vec![
            WireDelta {
                op_type: OperationType::Insert,
                ids: vec![(Dot { site: 3, b_idx: 2, seq: 10 }, vec![5, 1 << 30, 7], 10, 13)],
                origin_left: Some(Dot { site: 1, b_idx: 0, seq: 4 }),
                payload: Some("abc".into()),
                site: 3,
            },
            WireDelta {
                op_type: OperationType::Insert,
                ids: vec![(Dot { site: 3, b_idx: 2, seq: 13 }, vec![5, 1 << 30, 7], 13, 14)],
                origin_left: None,
                payload: Some("d".into()),
                site: 3,
            },
            WireDelta {
                op_type: OperationType::Delete,
                ids: vec![
                    (Dot { site: 3, b_idx: 2, seq: 10 }, vec![], 11, 12),
                    (Dot { site: 1, b_idx: 0, seq: 0 }, vec![], 2, 4),
                ],
                origin_left: None,
                payload: None,
                site: 1,
            },
        ];
        let mut e = Enc::new();
        let mut enc = OpEncoder::new();
        for op in &ops { enc.op(&mut e, op); }
        let mut d = Dec::new(&e.buf);
        let mut dec = OpDecoder::new();
        for op in &ops { assert_eq!(&dec.op(&mut d), op); }
        assert!(d.is_empty());
    }

    #[test]
    fn intervals_and_frame_roundtrip() {
        let sites = vec![(0, vec![(1, 5), (9, 12)]), (7, vec![(0, 1)])];
        let mut e = Enc::new();
        e.intervals(&sites);
        assert_eq!(Dec::new(&e.buf).intervals(), sites);
        let f = frame(&[1, 2, 3], &[9, 9]);
        assert_eq!(unframe(&f), (&[1u8, 2, 3][..], &[9u8, 9][..]));
    }
}
