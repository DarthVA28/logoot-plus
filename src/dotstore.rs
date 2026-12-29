use ahash::{AHashMap as HashMap, AHashSet as HashSet};

use ahash::AHashMap;
use smallvec::SmallVec;

use crate::{delta::{Delta, WireDelta}};

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Dot { 
    pub site: u32,
    pub b_idx: u32,
    pub seq: u32
}

#[derive(Clone, Debug)]
pub struct DotStore { 
    pub versions: HashMap<u32, u32>,
    pub missing: HashMap<u32, HashSet<u32>>,
    pub pending: AHashMap<(u32, u32), Vec<WireDelta>>,
    /// Per origin site: the insert seqs applied at this replica, as sorted, disjoint,
    /// non-adjacent half-open intervals. With per-sender FIFO delivery this stays a
    /// single interval per site.
    received: AHashMap<u32, Vec<(u32, u32)>>,
}

impl DotStore {
    pub fn new() -> Self {
        DotStore { versions: HashMap::new(), missing: HashMap::new(), pending: AHashMap::new(), received: AHashMap::new() }
    }

    /// Record that insert seqs [lo, hi) from `site` have been applied.
    pub fn mark_received(&mut self, site: u32, lo: u32, hi: u32) {
        iv_insert(self.received.entry(site).or_default(), lo, hi);
    }

    /// Mark insert seqs [lo, hi) from `site` as received and return the parts of it that
    /// were not received before (empty: a duplicate; `[(lo, hi)]`: entirely new). This is
    /// the dedup check for remote inserts, so the in-order case must stay one hash lookup.
    #[inline]
    pub fn claim(&mut self, site: u32, lo: u32, hi: u32) -> SmallVec<[(u32, u32); 2]> {
        let mut out = SmallVec::new();
        if lo >= hi { return out; }
        let ivs = self.received.entry(site).or_default();
        match ivs.last_mut() {
            None => { ivs.push((lo, hi)); out.push((lo, hi)); return out; }
            Some(last) if lo == last.1 => { last.1 = hi; out.push((lo, hi)); return out; }
            Some(last) if lo > last.1 => { ivs.push((lo, hi)); out.push((lo, hi)); return out; }
            _ => {}
        }
        out = iv_gaps(ivs, lo, hi);
        if !out.is_empty() {
            iv_insert(ivs, lo, hi);
        }
        out
    }

    /// The parts of [lo, hi) from `site` whose inserts have not been applied yet.
    pub fn unreceived(&self, site: u32, lo: u32, hi: u32) -> SmallVec<[(u32, u32); 2]> {
        match self.received.get(&site) {
            Some(ivs) => iv_gaps(ivs, lo, hi),
            None if lo < hi => smallvec::smallvec![(lo, hi)],
            None => SmallVec::new(),
        }
    }

    /// Mark every interval of the sorted list `ivs` as received: one linear merge, where
    /// marking them one by one out of order would shift the list for each.
    pub fn merge_received(&mut self, site: u32, ivs: &[(u32, u32)]) {
        if ivs.is_empty() { return; }
        let cur = self.received.entry(site).or_default();
        if cur.is_empty() {
            cur.extend_from_slice(ivs);
            return;
        }
        let mut out: Vec<(u32, u32)> = Vec::with_capacity(cur.len() + ivs.len());
        let (mut i, mut j) = (0, 0);
        while i < cur.len() || j < ivs.len() {
            let next = if j >= ivs.len() || (i < cur.len() && cur[i].0 <= ivs[j].0) {
                i += 1; cur[i - 1]
            } else {
                j += 1; ivs[j - 1]
            };
            match out.last_mut() {
                Some(last) if next.0 <= last.1 => last.1 = last.1.max(next.1),
                _ => out.push(next),
            }
        }
        *cur = out;
    }

    /// Per origin site, the insert seqs received here (sorted, disjoint intervals).
    pub fn received_sites(&self) -> impl Iterator<Item = (u32, &[(u32, u32)])> {
        self.received.iter().map(|(s, v)| (*s, v.as_slice()))
    }

    /// Drop the parts of pending deletes whose inserts are now known (received or known
    /// dead): nothing will ever drain them.
    pub fn prune_pending(&mut self) {
        if self.pending.is_empty() { return; }
        let received = &self.received;
        self.pending.retain(|_, ops| {
            ops.retain_mut(|op| {
                let mut ids = Vec::with_capacity(op.ids.len());
                for (dot, id, lo, hi) in op.ids.drain(..) {
                    let gaps = match received.get(&dot.site) {
                        Some(ivs) => iv_gaps(ivs, lo, hi),
                        None => smallvec::smallvec![(lo, hi)],
                    };
                    for (g_lo, g_hi) in gaps {
                        ids.push((dot, id.clone(), g_lo, g_hi));
                    }
                }
                op.ids = ids;
                !op.ids.is_empty()
            });
            !ops.is_empty()
        });
    }

    pub fn record_delta(&mut self, op: &Delta) {
        // Update versions and missing for each dot in the delta
        // Note: The dot for each operation is the dot for the *first* ID in the operation. 
        // We need to increment by # of ids in the operation
        for (dot, _id, lo, hi) in &op.ids {
            self.mark_received(dot.site, *lo, *hi);
            let site_version = self.versions.entry(dot.site).or_insert(0);
            if dot.seq > *site_version + 1 {
                // There are missing dots
                let missing_set = self.missing.entry(dot.site).or_insert_with(HashSet::new);
                for seq in (*site_version + 1)..dot.seq {
                    missing_set.insert(seq);
                }
            }
            // Update the version to the highest seen dot
            *site_version = (*site_version).max(dot.seq + (hi - lo));
        }
    }

    pub fn is_recorded(&self, dot: &Dot) -> bool {
        // check if dot is <= versions[dot.site] AND not in missing[dot.site]
        let site_version = self.versions.get(&dot.site).copied().unwrap_or(0);
        if dot.seq <= site_version {
            if let Some(missing_set) = self.missing.get(&dot.site) {
                return !missing_set.contains(&dot.seq);
            } else {
                return true;
            }
        }
        false
    }

    pub fn add_to_pending(&mut self, dot: &Dot, op: WireDelta) {
        let key = (dot.site, dot.b_idx);
        self.pending.entry(key).or_default().push(op);
    }

    // pub fn get_pending_for_id(&mut self, id: &[u32]) -> Vec<WireDelta> {
    //     self.pending.remove(id).unwrap_or_default()
    // }

    pub fn get_pending_for_block(&mut self, site: u32, block_idx: u32) -> Vec<WireDelta> {
        // Called after every remote insert; the map is almost always empty.
        if self.pending.is_empty() {
            return Vec::new();
        }
        let key = (site, block_idx);
        self.pending.remove(&key).unwrap_or_default()
    }

    pub fn clear(&mut self) {
        self.versions.clear();
        self.missing.clear();
        self.pending.clear();
        self.received.clear();
    }

}

/// Insert [lo, hi) into a sorted, disjoint, non-adjacent interval list.
pub fn iv_insert(ivs: &mut Vec<(u32, u32)>, lo: u32, hi: u32) {
    if lo >= hi { return; }
    // Fast path: in-order arrival extends or follows the last interval.
    match ivs.last_mut() {
        None => { ivs.push((lo, hi)); return; }
        Some(last) if lo == last.1 => { last.1 = hi; return; }
        Some(last) if lo > last.1 => { ivs.push((lo, hi)); return; }
        _ => {}
    }
    // General case: merge [lo, hi) with every interval it overlaps or touches.
    let first = ivs.partition_point(|&(_, h)| h < lo);
    let end = ivs.partition_point(|&(l, _)| l <= hi);
    if first == end {
        ivs.insert(first, (lo, hi));
    } else {
        let merged = (lo.min(ivs[first].0), hi.max(ivs[end - 1].1));
        ivs.splice(first..end, std::iter::once(merged));
    }
}

/// The parts of [lo, hi) not covered by the sorted interval list `ivs`.
pub fn iv_gaps(ivs: &[(u32, u32)], lo: u32, hi: u32) -> SmallVec<[(u32, u32); 2]> {
    let mut out = SmallVec::new();
    if lo >= hi { return out; }
    let mut cursor = lo;
    for &(r_lo, r_hi) in &ivs[ivs.partition_point(|&(_, h)| h <= lo)..] {
        if r_lo >= hi { break; }
        if r_lo > cursor { out.push((cursor, r_lo)); }
        cursor = cursor.max(r_hi);
        if cursor >= hi { return out; }
    }
    out.push((cursor, hi));
    out
}

/// a \ b for sorted, disjoint interval lists.
pub fn iv_subtract(a: &[(u32, u32)], b: &[(u32, u32)]) -> Vec<(u32, u32)> {
    let mut out = Vec::new();
    let mut j = 0;
    for &(lo, hi) in a {
        while j < b.len() && b[j].1 <= lo { j += 1; }
        let mut cursor = lo;
        let mut k = j;
        while k < b.len() && b[k].0 < hi {
            if b[k].0 > cursor { out.push((cursor, b[k].0)); }
            cursor = cursor.max(b[k].1);
            k += 1;
        }
        if cursor < hi { out.push((cursor, hi)); }
    }
    out
}

/// a ∩ b for sorted, disjoint interval lists.
pub fn iv_intersect(a: &[(u32, u32)], b: &[(u32, u32)]) -> Vec<(u32, u32)> {
    let mut out = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        let lo = a[i].0.max(b[j].0);
        let hi = a[i].1.min(b[j].1);
        if lo < hi { out.push((lo, hi)); }
        if a[i].1 < b[j].1 { i += 1; } else { j += 1; }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ivs(ds: &DotStore, site: u32) -> Vec<(u32, u32)> {
        ds.received.get(&site).cloned().unwrap_or_default()
    }

    #[test]
    fn received_intervals_merge() {
        let mut ds = DotStore::new();
        ds.mark_received(0, 1, 4);
        ds.mark_received(0, 4, 6);          // in-order extend
        assert_eq!(ivs(&ds, 0), vec![(1, 6)]);
        ds.mark_received(0, 10, 12);        // gap
        ds.mark_received(0, 20, 22);
        assert_eq!(ivs(&ds, 0), vec![(1, 6), (10, 12), (20, 22)]);
        ds.mark_received(0, 7, 8);          // out of order, isolated
        assert_eq!(ivs(&ds, 0), vec![(1, 6), (7, 8), (10, 12), (20, 22)]);
        ds.mark_received(0, 6, 10);         // bridges three intervals
        assert_eq!(ivs(&ds, 0), vec![(1, 12), (20, 22)]);
        ds.mark_received(0, 0, 1);          // touches the front
        assert_eq!(ivs(&ds, 0), vec![(0, 12), (20, 22)]);
        assert_eq!(ivs(&ds, 1), vec![]);
    }

    #[test]
    fn unreceived_gaps() {
        let mut ds = DotStore::new();
        let v = |s: SmallVec<[(u32, u32); 2]>| s.to_vec();
        assert_eq!(v(ds.unreceived(0, 1, 5)), vec![(1, 5)]);
        ds.mark_received(0, 1, 6);
        ds.mark_received(0, 10, 12);
        assert_eq!(v(ds.unreceived(0, 2, 5)), vec![]);
        assert_eq!(v(ds.unreceived(0, 1, 6)), vec![]);
        assert_eq!(v(ds.unreceived(0, 4, 11)), vec![(6, 10)]);
        assert_eq!(v(ds.unreceived(0, 0, 15)), vec![(0, 1), (6, 10), (12, 15)]);
        assert_eq!(v(ds.unreceived(0, 7, 9)), vec![(7, 9)]);
        assert_eq!(v(ds.unreceived(0, 12, 14)), vec![(12, 14)]);
        assert_eq!(v(ds.unreceived(1, 1, 3)), vec![(1, 3)]);
    }

    #[test]
    fn claim_reports_new_parts() {
        let mut ds = DotStore::new();
        let v = |s: SmallVec<[(u32, u32); 2]>| s.to_vec();
        assert_eq!(v(ds.claim(0, 1, 5)), vec![(1, 5)]);
        assert_eq!(v(ds.claim(0, 5, 7)), vec![(5, 7)]);
        assert_eq!(v(ds.claim(0, 2, 4)), vec![]);
        assert_eq!(v(ds.claim(0, 10, 12)), vec![(10, 12)]);
        assert_eq!(v(ds.claim(0, 6, 14)), vec![(7, 10), (12, 14)]);
        assert_eq!(ivs(&ds, 0), vec![(1, 14)]);
    }

    #[test]
    fn merge_received_unions() {
        let mut ds = DotStore::new();
        ds.mark_received(0, 1, 4);
        ds.mark_received(0, 10, 12);
        ds.mark_received(0, 20, 22);
        ds.merge_received(0, &[(0, 1), (5, 10), (13, 15), (21, 30)]);
        assert_eq!(ivs(&ds, 0), vec![(0, 4), (5, 12), (13, 15), (20, 30)]);
        ds.merge_received(1, &[(2, 3)]);
        assert_eq!(ivs(&ds, 1), vec![(2, 3)]);
    }

    #[test]
    fn interval_set_ops() {
        let a = vec![(0, 10), (20, 30)];
        let b = vec![(2, 4), (8, 22), (25, 26)];
        assert_eq!(iv_subtract(&a, &b), vec![(0, 2), (4, 8), (22, 25), (26, 30)]);
        assert_eq!(iv_intersect(&a, &b), vec![(2, 4), (8, 10), (20, 22), (25, 26)]);
        assert_eq!(iv_subtract(&a, &[]), a);
        assert_eq!(iv_intersect(&a, &[]), vec![]);
    }
}
