use crate::idarena::{IdArena, Identifier, MAX_VALUE, MIN_VALUE, generate_base};
use crate::node::Node;
use crate::tree::{DelLocation, Tree};
use crate::state::State;
use crate::delta::{Delta, OperationType, WireDelta};
use crate::dotstore::{DotStore, Dot};
use crate::dotindex::DotIndex;

#[derive(Clone, Debug)]
pub struct Document { 
    pub blocks: Tree,
    pub id_arena: IdArena,
    state: State,
    snapshot: String,
    pub dot_index: DotIndex,
    pub dotstore: DotStore,
    debug: bool,
    fresh: bool,
}

impl Document {
    pub fn new(id: u32) -> Self {
        Document {
            blocks: Tree::new(),
            id_arena: IdArena::new(),
            state: State::new(id),
            snapshot: String::new(),
            dot_index: DotIndex::new(),
            dotstore: DotStore::new(),
            debug: false,
            fresh: true,
        }
    }

    pub fn set_replica(&mut self, replica_id: u32) {
        self.state.replica = replica_id;
    }

    pub fn site_id(&self) -> u32 {
        self.state.replica
    }

    pub fn ins(&mut self, pos: usize, text: String) -> Option<WireDelta>{
        let text_len = text.len() as u32;
        if text_len == 0 {
            // For empty inserts   
            return None;
        }
        // println!("Inserting '{}' at pos {} at site {}", text, pos, self.state.replica);
        let op = local_insert(self, pos, text);
        if self.debug {
            if !self.blocks.check_tree(&self.id_arena) {
                self.blocks.print_tree(&self.id_arena);
                panic!("Tree structure is invalid after local insert of {} at pos {} at site {}", &op.payload.unwrap().clone(), pos, self.state.replica);
            }
        }
        // println!("After local insert at replica {}", self.state.replica);
        // self.blocks.print_tree(&self.id_arena);

        self.dotstore.record_delta(&op);
        self.state.local_clock += text_len;
        self.fresh = false;
        Some(op.into_wire(&self.id_arena))
    }

    pub fn del(&mut self, from: usize, to: usize) -> WireDelta {
        // println!("Deleting from {} to {} at site {}", from, to, self.state.replica);
        let op = local_delete(self, from, to);
        if self.debug {
            if !self.blocks.check_tree(&self.id_arena) {
                self.blocks.print_tree(&self.id_arena);
                panic!("Tree structure is invalid after local delete from {} to {} at site {}", from, to, self.state.replica);
            }
        }
        // println!("After local delete at replica {}", self.state.replica);
        // self.blocks.print_tree(&self.id_arena);
        self.fresh = false;
        // self.state.local_clock += 1;
        op.into_wire(&self.id_arena)
    }

    pub fn read(&mut self) -> String {
        if self.fresh {
            return self.snapshot.clone();
        }
        let mut res = String::with_capacity(self.blocks.tree_size());
        for block in self.blocks.inorder_iter() {
            res.push_str(&block.content);
        }
        self.snapshot = res.clone();
        self.fresh = true;
        res
    }

    pub fn apply_remote_op(&mut self, wire_op: &WireDelta) {
        // let op = Operation::from_wire(wire_op, &mut self.id_arena);
        self.apply_op(wire_op);
    }

    pub fn apply_op(&mut self, op: &WireDelta) {
        match &op.op_type {
            OperationType::Insert => {
                // Inserts are idempotent: apply only the seqs this replica has not received
                // (or learned are dead) yet. Anti-entropy and live delivery may overlap.
                let (dot, base, lo, hi) = &op.ids[0];
                let fresh = self.dotstore.claim(dot.site, *lo, *hi);
                if fresh.is_empty() {
                    return;
                }
                if fresh.len() == 1 && fresh[0] == (*lo, *hi) {
                    remote_insert(self, &op);
                } else {
                    let text = op.payload.as_ref().expect("No payload for insert operation");
                    for &(g_lo, g_hi) in &fresh {
                        let origin_left = if g_lo == *lo {
                            op.origin_left
                        } else {
                            Some(Dot { site: dot.site, b_idx: dot.b_idx, seq: g_lo - 1 })
                        };
                        let part = WireDelta {
                            op_type: OperationType::Insert,
                            ids: vec![(Dot { seq: g_lo, ..*dot }, base.clone(), g_lo, g_hi)],
                            origin_left,
                            payload: Some(text[(g_lo - lo) as usize..(g_hi - lo) as usize].to_string()),
                            site: op.site,
                        };
                        remote_insert(self, &part);
                    }
                }
            },
            OperationType::Delete => {
                remote_delete(self, &op)
            }
        }
        
        if self.debug {
            if !self.blocks.check_tree(&self.id_arena) {
                self.blocks.print_tree(&self.id_arena);
                panic!("Tree structure is invalid after merging op {:?} from site {} at site {}", op, op.site, self.state.replica);
            }
        }

        // Some operations can now possibly be applied! The seqs were marked received by
        // `claim` above, so a replayed delete sees them as received.
        if op.op_type == OperationType::Insert {
            let dot = &op.ids[0].0;
            let pending_ops = self.dotstore.get_pending_for_block(dot.site, dot.b_idx);
            for op in pending_ops {
                self.apply_op(&op);
            }
        }

        self.fresh = false;
    }

    /// Insert a fragment none of whose seqs has been received, without marking them
    /// received: the caller must mark them afterwards (a state join marks its whole causal
    /// context at the end, in one merge). Pending deletes waiting on the block are replayed.
    pub fn insert_unreceived_fragment(&mut self, op: &WireDelta) {
        debug_assert!(op.op_type == OperationType::Insert);
        remote_insert(self, op);
        let dot = &op.ids[0].0;
        for pending in self.dotstore.get_pending_for_block(dot.site, dot.b_idx) {
            self.apply_op(&pending);
        }
        self.fresh = false;
    }

    /// Delete whatever is live of `site`'s insert seqs in the sorted intervals `ivs`.
    /// Dots that are not live are ignored (already deleted, or never received).
    pub fn delete_dot_intervals(&mut self, site: u32, ivs: &[(u32, u32)]) {
        if ivs.is_empty() { return; }
        let live = self.dot_index.site_ranges(site);
        let mut hits: Vec<(u32, u32, u32)> = Vec::new();
        let mut j = 0;
        for &(lo, hi, b_idx) in &live {
            while j < ivs.len() && ivs[j].1 <= lo { j += 1; }
            let mut k = j;
            while k < ivs.len() && ivs[k].0 < hi {
                let ov_lo = lo.max(ivs[k].0);
                let ov_hi = hi.min(ivs[k].1);
                if ov_lo < ov_hi { hits.push((b_idx, ov_lo, ov_hi)); }
                k += 1;
            }
        }
        for (b_idx, lo, hi) in hits {
            delete_overlapping(self, site, b_idx, lo, hi, |_, _, _| {});
        }
        self.fresh = false;
    }

    pub fn enable_debug(&mut self) {
        self.debug = true;
    }

    pub fn disable_debug(&mut self) {
        self.debug = false;
    }

    /* Public API for benchmarking */
    pub fn reset (&mut self) {
        self.blocks.clear();
        self.id_arena.clear();
        self.snapshot.clear();
        self.dotstore.clear();
        self.dot_index.clear();
        self.state.local_clock = 1;
        self.fresh = true;
    }

}

fn extend_block(doc: &mut Document, text: String, block: usize, site: u32) -> Delta {
    let next = doc.blocks.next(block);
    let insert_base = doc.blocks.node_base_id(block);
    let insert_offsets = doc.blocks.node_ranges(block);
    let text_len = text.len() as u32;
    let seq = doc.state.local_clock;

    let origin_left = Some(Dot {
        site: doc.blocks.node_creator(block),
        b_idx: doc.blocks.node_block_idx(block),
        seq: insert_offsets.1 - 1,
    });
 
    if let Some(nxt_block) = next {
        let next_base = doc.blocks.node_base_id(nxt_block);
        let next_offsets = doc.blocks.node_ranges(nxt_block);
        let n = doc.id_arena.num_insertable(insert_base, insert_offsets.1, next_base, next_offsets.0, text_len);
        if n < text_len {
            // Can't extend, not enough room before the next block.
            let base = generate_base(&mut doc.id_arena, insert_base, insert_offsets.1-1, next_base, next_offsets.0, &mut doc.state);
            let block_idx = doc.state.block_idx;
            doc.state.block_idx += 1;
            let node = Node::new(text.clone(), base, seq, site, block_idx);
            doc.blocks.insert_after(&mut doc.dot_index, block, node);
            return Delta {
                op_type: OperationType::Insert,
                ids: smallvec::smallvec![(Dot{ site, seq: doc.state.local_clock, b_idx: block_idx }, base, seq, seq + text_len)],
                origin_left,
                payload: Some(text),
                site,
            };
        }
    }
 
    doc.blocks.extend_content(&mut doc.dot_index, block, &text);
    Delta {
        op_type: OperationType::Insert,
        ids: smallvec::smallvec![(Dot{ site, seq: doc.state.local_clock, b_idx: doc.blocks.node_block_idx(block) }, insert_base, insert_offsets.1, insert_offsets.1 + text_len)],
        origin_left,
        payload: Some(text),
        site,
    }
}

fn local_insert(doc: &mut Document, pos: usize, text: String) -> Delta {
    let doc_size = doc.blocks.tree_size();
    let text_len = text.len() as u32;
    let pos = if pos > doc_size { doc_size } else { pos };
 
    let (node, covered) = doc.blocks.find_by_pos(pos);
 
    let seq = doc.state.local_clock;
    // ── Empty tree ──────────────────────────────────────────────────────
    if node.is_none() {
        let block_idx = doc.state.block_idx;
        doc.state.block_idx += 1;
        let base = generate_base(&mut doc.id_arena, Identifier::EMPTY, MIN_VALUE, Identifier::EMPTY, MAX_VALUE, &mut doc.state);
        let node = Node::new(text.clone(), base, seq, doc.state.replica, block_idx);
        doc.blocks.insert_first(&mut doc.dot_index, node);
        return Delta {
            op_type: OperationType::Insert,
            ids: smallvec::smallvec![(Dot{ site: doc.state.replica, seq: doc.state.local_clock, b_idx: block_idx }, base, seq, seq + text_len)],
            payload: Some(text),
            site: doc.state.replica,
            origin_left: None,
        };
    }
 
    let block = node.unwrap();
    let block_base  = doc.blocks.node_base_id(block);
    let block_ranges = doc.blocks.node_ranges(block);
    let block_start = covered;
    let block_end   = block_start + doc.blocks.node_size(Some(block));
 
    // ── Insert at end of block ──────────────────────────────────────────
    if pos == block_end {
        // Try extending in-place first.
        if doc.blocks.node_creator(block) == doc.state.replica {
            // let base_ranges = doc.blocks.node_base_offsets(block);
            // CHECK 
            if block_ranges.1 == seq {
                return extend_block(doc, text, block, doc.state.replica);
            }
        }
 
        // Can't extend — create a new block after this one.
        let origin_left = Some(Dot {
            site: doc.blocks.node_creator(block),
            b_idx: doc.blocks.node_block_idx(block),
            seq: block_ranges.1 - 1,
        });

        let base = match doc.blocks.next(block) {
            Some(next_block) => {
                let next_base   = doc.blocks.node_base_id(next_block);
                let next_ranges = doc.blocks.node_ranges(next_block);
                generate_base(&mut doc.id_arena, block_base, block_ranges.1 - 1, next_base, next_ranges.0, &mut doc.state)
            }
            None => generate_base(&mut doc.id_arena, block_base, block_ranges.1 - 1, Identifier::EMPTY, MAX_VALUE, &mut doc.state)
        };
        // let base = generate_base(&mut doc.id_arena, id_low, id_high, &mut doc.state);
        let block_idx = doc.state.block_idx;
        doc.state.block_idx += 1;
        let node = Node::new(text.clone(), base, seq, doc.state.replica, block_idx);
        doc.blocks.insert_after(&mut doc.dot_index, block, node);
 
        return Delta {
            op_type: OperationType::Insert,
            ids: smallvec::smallvec![(Dot{ site: doc.state.replica, seq: doc.state.local_clock, b_idx: block_idx }, base, seq, seq + text_len)],
            payload: Some(text),
            origin_left,
            site: doc.state.replica,
            // clock: doc.state.local_clock,
        };
    }
 
    if pos == block_start {
        let origin_left = doc.blocks.prev(block).map(|prev_block| {
            let prev_ranges = doc.blocks.node_ranges(prev_block);
            Dot {
                site: doc.blocks.node_creator(prev_block),
                b_idx: doc.blocks.node_block_idx(prev_block),
                seq: prev_ranges.1 - 1,
            }
        });
        let base = match doc.blocks.prev(block) {
            Some(prev_block) => {
                let prev_base   = doc.blocks.node_base_id(prev_block);
                let prev_ranges = doc.blocks.node_ranges(prev_block);
                // IdentifierRef::new(prev_base, prev_ranges.1 - 1)
                generate_base(&mut doc.id_arena, prev_base, prev_ranges.1 - 1, block_base, block_ranges.0, &mut doc.state)
            }
            None => generate_base(&mut doc.id_arena, Identifier::EMPTY, MIN_VALUE, block_base, block_ranges.0, &mut doc.state),
        };
        let block_idx = doc.state.block_idx;
        doc.state.block_idx += 1;
        let node = Node::new(text.clone(), base, seq, doc.state.replica, block_idx);
        doc.blocks.insert_before(&mut doc.dot_index, block, node);
        return Delta {
            op_type: OperationType::Insert,
            ids: smallvec::smallvec![(Dot{ site: doc.state.replica, seq: doc.state.local_clock, b_idx: block_idx }, base, seq, seq + text_len)],
            origin_left,
            payload: Some(text),
            site: doc.state.replica,
        };
    }
 
    // ── Insert in the middle of a block (split) ─────────────────────────
    let sp = (pos - block_start) as u32;
    debug_assert!(
        sp > 0 && sp < block_ranges.1 - block_ranges.0,
        "Invalid split point: sp={}, block_size={}",
        sp,
        block_ranges.1 - block_ranges.0
    );

    let origin_left = Some(Dot {
        site: doc.blocks.node_creator(block),
        b_idx: doc.blocks.node_block_idx(block),
        seq: block_ranges.0 + sp - 1,
    });

    let block_idx = doc.state.block_idx;
    doc.state.block_idx += 1;
 
    let base = generate_base(&mut doc.id_arena, block_base, block_ranges.0 + sp - 1, block_base, block_ranges.0 + sp, &mut doc.state);
    let middle = Node::new(text.clone(), base, seq, doc.state.replica, block_idx);
 
    doc.blocks.split_and_insert_middle(&mut doc.dot_index, block, sp as usize, middle);
 
    Delta {
        op_type: OperationType::Insert,
        ids: smallvec::smallvec![(Dot{ site: doc.state.replica, seq: doc.state.local_clock, b_idx: block_idx }, base, seq, seq + text_len)],
        origin_left,
        payload: Some(text),
        site: doc.state.replica,
    }
}

fn remote_insert(doc: &mut Document, op: &WireDelta) -> Identifier {
    let val = &op.ids[0];
    let block_id = val.0.b_idx;
    let base = &val.1;
    let offset = val.2;
    let text = op.payload.as_ref().expect("No payload for insert operation");
    let site = op.site;

    // Find and insert this id 
    doc.blocks.insert_by_id(site, &mut doc.id_arena, &mut doc.dot_index, base, offset, block_id, text, op.origin_left)
}

fn local_delete(doc: &mut Document, from: usize, to: usize) -> Delta {
    let mut num_delete = to - from;
    let mut del_info = smallvec::SmallVec::new();
    let curr = from;
 
    while num_delete > 0 {
        let (node, covered) = doc.blocks.find_by_pos_delete(curr);
        if node.is_none() {
            panic!("Cannot delete from an empty document");
        }
 
        let block = node.unwrap();
        let block_size = doc.blocks.node_size(Some(block));
        let start_del  = curr - covered;
        let end_del    = start_del + num_delete;
        let base_id    = doc.blocks.node_base_id(block);
        let block_ranges = doc.blocks.node_ranges(block);
        let creator = doc.blocks.node_creator(block);
        let block_idx = doc.blocks.node_block_idx(block);
 
        if start_del == 0 && end_del >= block_size {
            // Case 1: delete entire block 
            del_info.push((Dot{ site: creator, seq: block_ranges.0, b_idx: block_idx }, base_id, block_ranges.0, block_ranges.1));
            num_delete -= block_size;

            doc.blocks.delete_target(&mut doc.dot_index, Some(block));
 
        } else if start_del == 0 {
            // Case 2: delete from start of block 
            del_info.push((Dot{ site: creator, seq: block_ranges.0, b_idx: block_idx }, base_id, block_ranges.0, block_ranges.0 + end_del as u32));
            doc.blocks.truncate_content(&mut doc.dot_index, block, num_delete, DelLocation::Start);
            num_delete = 0;
 
        } else if end_del >= block_size {
            let n = block_size - start_del;
            del_info.push((Dot{ site: creator, seq: block_ranges.0, b_idx: block_idx }, base_id, block_ranges.0 + start_del as u32, block_ranges.1));
            doc.blocks.truncate_content(&mut doc.dot_index, block, n, DelLocation::End);
            num_delete -= n;
 
        } else {
            del_info.push((Dot{ site: creator, seq: block_ranges.0, b_idx: block_idx }, base_id, block_ranges.0 + start_del as u32, block_ranges.0 + end_del as u32));
            doc.blocks.delete_middle_at_target(&mut doc.dot_index, block, start_del, num_delete);
            num_delete = 0;
        }
    }
 
    Delta {
        op_type: OperationType::Delete,
        ids: del_info,
        origin_left: None,
        payload: None,
        site: doc.state.replica,
    }
}

fn remote_delete(doc: &mut Document, op: &WireDelta) {
    for (dot, id, start, end) in &op.ids {
        delete_overlapping(doc, dot.site, dot.b_idx, *start, *end, |doc, lo, hi| {
            defer_unreceived(doc, op.site, dot, id, lo, hi)
        });
    }
}

/// Delete the live part of seqs [start, end) of block (`site`, `b_idx`); call `on_gap` for
/// every sub-range that is not live.
#[inline]
fn delete_overlapping(
    doc: &mut Document, site: u32, b_idx: u32, start: u32, end: u32,
    mut on_gap: impl FnMut(&mut Document, u32, u32),
) {
    let ranges = doc.dot_index.overlapping_ranges(site, b_idx, start, end);

    if ranges.is_empty() {
        on_gap(doc, start, end);
        return;
    }

    let mut cursor = end;
    for &(r_lo, r_hi, block) in ranges.iter().rev() {
        if cursor > r_hi {
            on_gap(doc, r_hi, cursor);
        }

        let ov_lo = start.max(r_lo);
        let ov_hi = cursor.min(r_hi);
        cursor = ov_lo;
        if ov_lo >= ov_hi { continue; }

        let block_ranges = doc.blocks.node_ranges(block);
        let block_size = block_ranges.1 - block_ranges.0;
        let n = ov_hi - ov_lo;

        if ov_lo == block_ranges.0 && n >= block_size {
            doc.blocks.delete_target(&mut doc.dot_index, Some(block));
        } else if ov_lo == block_ranges.0 {
            doc.blocks.truncate_content(&mut doc.dot_index, block, n as usize, DelLocation::Start);
        } else if ov_hi >= block_ranges.1 {
            doc.blocks.truncate_content(&mut doc.dot_index, block, n as usize, DelLocation::End);
        } else {
            let sp = (ov_lo - block_ranges.0) as usize;
            doc.blocks.delete_middle_at_target(&mut doc.dot_index, block, sp, n as usize);
        }
    }

    if cursor > start {
        on_gap(doc, start, cursor);
    }
}

/// [lo, hi) of `dot`'s block is not live in this replica. Seqs whose insert was already
/// applied must have been deleted (by a concurrent op or locally), so the delete is a
/// no-op for them. Only seqs whose insert hasn't arrived yet are queued as pending.
fn defer_unreceived(doc: &mut Document, op_site: u32, dot: &Dot, id: &[u32], lo: u32, hi: u32) {
    for (u_lo, u_hi) in doc.dotstore.unreceived(dot.site, lo, hi) {
        doc.dotstore.add_to_pending(dot, WireDelta {
            op_type: OperationType::Delete,
            ids: vec![(*dot, id.to_vec(), u_lo, u_hi)],
            origin_left: None,
            payload: None,
            site: op_site,
        });
    }
}