//! Synchronization experiments: DLS anti-entropy (`sync::DlsReplica`) against two op-based
//! baselines on editing traces: an op log never truncated (`opsync::OpReplica`, "op"), and
//! one truncated once every member has an op, with snapshots to catch up (`OpSnap`, "opsnap").
//!
//!   sync_bench --exp join     --input T.json --output out.csv [--iterations N] [--have 0,0.5,...]
//!                             [--retain F]
//!       An up-to-date replica serves one that holds the first fraction of the ops, in one
//!       pull: 0 is a new replica joining, 1 a replica already in sync. Bytes and time.
//!       `--retain F`: DLS keeps the newest F × ops deltas even once acked. Opsnap keeps the
//!       textbook policy: an op is dropped as soon as every member has it.
//!   sync_bench --exp cluster  --input T.json --output out.csv [--iterations N] [--loss 0,0.01,0.05]
//!       The regular case: the trace replayed on a cluster, every edit broadcast live, and
//!       periodic two-way anti-entropy between random pairs. Bytes, time and memory.
//!   sync_bench --exp converge --input T.json --output out.csv
//!       DLS only: convergence under message loss, churn and a long outage. Also writes
//!       the lag of the replicas over time to out.ts.csv.
//!
//! In every experiment the trace's ops are made by its agents; replica sites are numbered
//! after the agents, so no replica's own edits are confused with the trace's.

use std::env;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use ahash::AHashMap;
use logoot_plus::opsync::OpReplica;
use logoot_plus::sync::{CatchUp, DlsReplica, LogEntry, Peer, anti_entropy, encode_delta, tag_ops};
use logoot_plus::trace_bench::{generate_operations_for_targets_with_checks, load_trace_file};
use rand::{RngExt, SeedableRng};
use rand_chacha::ChaCha8Rng;

struct Args {
    exp: String,
    input: PathBuf,
    output: PathBuf,
    iterations: Option<usize>,
    loss: Option<Vec<f64>>,
    have: Option<Vec<f64>>,
    retain: f64,
}

/// Deltas DLS replicas keep even once every member has them (`--retain`).
static RETAIN: AtomicUsize = AtomicUsize::new(0);

fn parse() -> Result<Args, String> {
    let v: Vec<String> = env::args().skip(1).collect();
    let mut a = Args { exp: String::new(), input: PathBuf::new(), output: PathBuf::new(), iterations: None, loss: None, have: None, retain: 0.0 };
    let mut i = 0;
    while i < v.len() {
        let val = v.get(i + 1).ok_or(format!("missing value for {}", v[i]))?;
        match v[i].as_str() {
            "--exp" => a.exp = val.clone(),
            "--input" => a.input = PathBuf::from(val),
            "--output" => a.output = PathBuf::from(val),
            "--iterations" => a.iterations = Some(val.parse().map_err(|e| format!("--iterations: {e}"))?),
            "--have" => a.have = Some(val.split(',').map(|x| x.parse::<f64>().map_err(|e| format!("--have: {e}")))
                .collect::<Result<_, _>>()?),
            "--loss" => a.loss = Some(val.split(',').map(|x| x.parse::<f64>().map_err(|e| format!("--loss: {e}")))
                .collect::<Result<_, _>>()?),
            "--retain" => a.retain = val.parse().map_err(|e| format!("--retain: {e}"))?,
            other => return Err(format!("unknown argument {other}")),
        }
        i += 2;
    }
    if !["join", "cluster", "converge"].contains(&a.exp.as_str()) { return Err("--exp must be join, cluster or converge".into()); }
    if a.input.as_os_str().is_empty() || a.output.as_os_str().is_empty() { return Err("--input and --output are required".into()); }
    if a.iterations == Some(0) { return Err("--iterations must be > 0".into()); }
    if a.loss.as_ref().is_some_and(|l| l.is_empty() || l.iter().any(|&x| !(0.0..1.0).contains(&x))) {
        return Err("--loss values must be in [0, 1)".into());
    }
    if !(0.0..=1.0).contains(&a.retain) { return Err("--retain must be in [0, 1]".into()); }
    if a.have.as_ref().is_some_and(|h| h.is_empty() || h.iter().any(|&x| !(0.0..=1.0).contains(&x))) {
        return Err("--have values must be in [0, 1]".into());
    }
    Ok(a)
}

/// A trace, as tagged deltas in the order they were made.
struct Ctx {
    trace: String,
    agents: usize,
    entries: Vec<LogEntry>,
    /// The final text: every op applied.
    text: String,
    /// Each entry's wire message, as sent live (`encode_delta`), back to back; entry i is
    /// `msgs[msg_at[i]..msg_at[i + 1]]`.
    msgs: Vec<u8>,
    msg_at: Vec<usize>,
}

impl Ctx {
    fn load(path: &Path) -> Ctx {
        let trace = load_trace_file(path).expect("load trace");
        let agents = trace.num_agents;
        let generated = generate_operations_for_targets_with_checks(trace, None, &[]).expect("generate ops");
        let entries = tag_ops(&generated.all_ops);
        drop(generated);
        let mut r = OpReplica::new(agents as u32);
        for e in &entries { r.receive(e); }
        let (mut msgs, mut msg_at) = (Vec::new(), vec![0]);
        for e in &entries {
            msgs.extend_from_slice(&encode_delta(e));
            msg_at.push(msgs.len());
        }
        Ctx {
            trace: path.file_stem().unwrap().to_string_lossy().into_owned(),
            agents,
            entries,
            text: r.read(),
            msgs,
            msg_at,
        }
    }

    fn site(&self, i: usize) -> u32 { self.agents as u32 + 1 + i as u32 }

    fn msg(&self, i: usize) -> &[u8] { &self.msgs[self.msg_at[i]..self.msg_at[i + 1]] }
}

/// What the experiments need of a replica, in either mode.
trait Mode: Peer + Clone {
    const NAME: &'static str;
    fn make(site: u32, members: &[u32]) -> Self;
    /// Deliver a delta live: decoded (`e`), with its wire message (`msg`).
    fn live(&mut self, e: &LogEntry, msg: &[u8]);
    fn text(&mut self) -> String;
    /// Ops or deltas kept for anti-entropy: now, and the most ever.
    fn kept(&self) -> (usize, usize);
    /// Bytes of the ops or deltas kept now, as wire messages (`c` for the op log).
    fn kept_bytes(&self, c: &Ctx) -> usize;
    /// Replies sent so far: empty, deltas, state (DLS only).
    fn kinds(&self) -> [u64; 3] { [0; 3] }
    /// Drop whatever buffered deltas every peer has acknowledged (DLS only).
    fn collect(&mut self) {}
}

impl Mode for OpReplica {
    const NAME: &'static str = "op";
    fn make(site: u32, _members: &[u32]) -> Self { OpReplica::new(site) }
    fn live(&mut self, e: &LogEntry, _msg: &[u8]) { self.receive(e); }
    fn text(&mut self) -> String { self.read() }
    fn kept(&self) -> (usize, usize) { (self.log.len(), self.log.len()) }
    fn kept_bytes(&self, c: &Ctx) -> usize {
        // The log never drops an op; its size as the first that many trace messages.
        c.msg_at[self.log.len()]
    }
}

impl Mode for DlsReplica {
    const NAME: &'static str = "dls";
    fn make(site: u32, members: &[u32]) -> Self {
        let mut r = DlsReplica::new(site);
        r.retain = RETAIN.load(Ordering::Relaxed);
        r.set_members(members.to_vec());
        r
    }
    fn live(&mut self, e: &LogEntry, msg: &[u8]) { self.receive_encoded(e, msg); }
    fn text(&mut self) -> String { self.read() }
    fn kept(&self) -> (usize, usize) { (self.buffered(), self.max_buffered) }
    fn kept_bytes(&self, _c: &Ctx) -> usize { self.buffered_bytes() }
    fn kinds(&self) -> [u64; 3] { [self.stats.empty, self.stats.deltas, self.stats.state] }
    fn collect(&mut self) { DlsReplica::collect(self); }
}

/// The op-based baseline with a truncated log: the same log machinery as DLS (ids, acks
/// from digests, the oldest entries dropped once every member has them), and when the log
/// no longer holds what a peer lacks, a snapshot of the whole state that replaces the
/// peer's. As op-based log compaction by causal stability, with state transfer to catch up.
#[derive(Clone)]
struct OpSnap(DlsReplica);

impl Peer for OpSnap {
    fn digest(&self) -> Vec<u8> { self.0.digest() }
    fn reply(&mut self, peer_digest: &[u8]) -> (Vec<u8>, usize) { self.0.reply(peer_digest) }
    fn absorb(&mut self, payload: &[u8]) { self.0.absorb(payload) }
}

impl Mode for OpSnap {
    const NAME: &'static str = "opsnap";
    fn make(site: u32, members: &[u32]) -> Self {
        let mut r = DlsReplica::new(site);
        r.catch_up = CatchUp::Snapshot;
        r.set_members(members.to_vec());
        OpSnap(r)
    }
    fn live(&mut self, e: &LogEntry, msg: &[u8]) { self.0.receive_encoded(e, msg); }
    fn text(&mut self) -> String { self.0.read() }
    fn kept(&self) -> (usize, usize) { (self.0.buffered(), self.0.max_buffered) }
    fn kept_bytes(&self, _c: &Ctx) -> usize { self.0.buffered_bytes() }
    fn kinds(&self) -> [u64; 3] { [self.0.stats.empty, self.0.stats.deltas, self.0.stats.state] }
    fn collect(&mut self) { self.0.collect(); }
}

fn median(mut v: Vec<u128>) -> u128 {
    v.sort_unstable();
    v[v.len() / 2]
}

fn two_mut<T>(v: &mut [T], i: usize, j: usize) -> (&mut T, &mut T) {
    assert_ne!(i, j);
    if i < j { let (a, b) = v.split_at_mut(j); (&mut a[i], &mut b[0]) }
    else { let (a, b) = v.split_at_mut(i); (&mut b[0], &mut a[j]) }
}

// ─── Join and catch-up ───────────────────────────────────────────────────────────────

/// Fractions of the ops the stale replica holds: 0 is a new replica, 1 one already in sync.
const HAVE: [f64; 7] = [0.0, 0.5, 0.9, 0.99, 0.999, 0.9999, 1.0];

const JOIN_HEADER: &str = "trace,agents,ops,doc_len,fragments,have,member,missing,mode,reply,digest_bytes,reply_bytes,items,digest_ns,reply_ns,absorb_ns,total_ns,total_min_ns,iterations,retain,kept,kept_bytes";

/// `member`: whether the stale replica was a member while the trace was made. If so, the
/// up-to-date replica kept every delta (or op) it lacks. If not (a replica joining, or one
/// dropped from the members after a long absence), the up-to-date replica's only other
/// member holds every op and has acked them all, so its buffer (or log) is empty.
fn exp_join<R: Mode>(c: &Ctx, iters: usize, fragments: usize, member: bool, haves: &[f64], out: &mut String) {
    let (sa, sb, sc) = (c.site(0), c.site(1), c.site(2));
    let members: Vec<u32> = if member { vec![sa, sb] } else { vec![sa, sc] };
    let mut full = R::make(sa, &members);
    for (i, e) in c.entries.iter().enumerate() { full.live(e, c.msg(i)); }
    let full_digest = full.digest();
    if !member {
        let mut other = R::make(sc, &members);
        for (i, e) in c.entries.iter().enumerate() { other.live(e, c.msg(i)); }
        let _ = full.reply(&other.digest());
        full.collect();
    }
    // The stale replica holds the first k ops, and has heard from the up-to-date one (whose
    // digest acked what it holds), as in a running system. Rebuilt for every measurement:
    // a clone would leave its log or buffer at full capacity, so the first op absorbed
    // would pay for copying all of it.
    let stale = |k: usize| {
        let mut b = R::make(sb, &members);
        for (i, e) in c.entries[..k].iter().enumerate() { b.live(e, c.msg(i)); }
        let _ = b.reply(&full_digest);
        b.collect();
        b
    };
    for &have in haves {
        let k = ((c.entries.len() as f64) * have).round() as usize;
        // Likewise, the up-to-date replica has heard from the stale one and dropped the
        // buffered deltas it acked.
        let mut a0 = full.clone();
        let _ = a0.reply(&stale(k).digest());
        a0.collect();
        let (mut dn, mut rn, mut an, mut tn) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let (mut digest_bytes, mut reply_bytes, mut items, mut kind) = (0, 0, 0, "");
        for it in 0..iters {
            let mut a = a0.clone();
            let mut b = stale(k);
            let before = a.kinds();
            let t0 = Instant::now();
            let d = b.digest();
            let t1 = Instant::now();
            let (payload, n) = a.reply(&d);
            let t2 = Instant::now();
            b.absorb(&payload);
            let t3 = Instant::now();
            dn.push((t1 - t0).as_nanos());
            rn.push((t2 - t1).as_nanos());
            an.push((t3 - t2).as_nanos());
            tn.push((t3 - t0).as_nanos());
            if it == 0 {
                assert_eq!(b.text(), c.text, "{} {} have={have} member={member}: receiver text is wrong", c.trace, R::NAME);
                digest_bytes = d.len();
                reply_bytes = payload.len();
                items = n;
                let after = a.kinds();
                kind = if R::NAME == "op" { if n == 0 { "empty" } else { "ops" } }
                    else if after[2] > before[2] { if R::NAME == "opsnap" { "snapshot" } else { "state" } }
                    else if after[1] > before[1] { "deltas" }
                    else { "empty" };
            }
        }
        let min = *tn.iter().min().unwrap();
        writeln!(out, "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
            c.trace, c.agents, c.entries.len(), c.text.len(), fragments, have, member, c.entries.len() - k, R::NAME, kind,
            digest_bytes, reply_bytes, items, median(dn), median(rn), median(an), median(tn), min, iters,
            if R::NAME == "dls" { RETAIN.load(Ordering::Relaxed) } else { 0 }, a0.kept().0, a0.kept_bytes(c)).unwrap();
    }
}

// ─── The regular case: a cluster with live delivery and periodic anti-entropy ───────

#[derive(Default)]
struct ClusterStats {
    live_msgs: usize,
    live_bytes: usize,
    /// Time spent delivering live messages, all replicas: applying them and the sync
    /// layer's bookkeeping (log, or version vector and buffer).
    live_ns: u128,
    sessions: usize,
    ae_msgs: usize,
    ae_bytes: usize,
    ae_items: usize,
    ae_ns: u128,
    kinds: [u64; 3],
    heal_rounds: usize,
    heal_bytes: usize,
    kept_end: usize,
    kept_max: usize,
}

/// Each op is made at replica (agent mod n) and sent live to every other replica; each copy
/// is lost with probability `loss`. Every `ops / periods` ops, each replica runs two-way
/// anti-entropy with a random peer. After the trace, rounds of anti-entropy run until all
/// replicas hold the final text. The random choices do not depend on the mode, so both
/// modes see the same losses and the same pairs.
fn cluster<R: Mode>(c: &Ctx, n: usize, periods: usize, loss: f64) -> ClusterStats {
    let members: Vec<u32> = (0..n).map(|i| c.site(2 + i)).collect();
    let mut reps: Vec<R> = members.iter().map(|&s| R::make(s, &members)).collect();
    let mut rng = ChaCha8Rng::seed_from_u64(7);
    let period_len = (c.entries.len() / periods).max(1);
    let mut st = ClusterStats::default();
    for (i, e) in c.entries.iter().enumerate() {
        // Timed per op, not per message: reading the clock costs about as much as some
        // deliveries. The loss draws inside cost the same in both modes.
        let origin = e.op.site as usize % n;
        let t = Instant::now();
        let msg = c.msg(i);
        reps[origin].live(e, msg);
        for (j, r) in reps.iter_mut().enumerate() {
            if j == origin || rng.random_bool(loss) { continue; }
            r.live(e, msg);
            st.live_msgs += 1;
            st.live_bytes += msg.len();
        }
        st.live_ns += t.elapsed().as_nanos();
        if (i + 1) % period_len == 0 {
            for r in 0..n {
                let peer = (r + rng.random_range(1..n)) % n;
                let (a, b) = two_mut(&mut reps, peer, r);
                let t = Instant::now();
                let rep = anti_entropy(a, b);
                st.ae_ns += t.elapsed().as_nanos();
                st.sessions += 1;
                st.ae_msgs += rep.messages();
                st.ae_bytes += rep.total_bytes();
                st.ae_items += rep.items;
            }
        }
    }
    while reps.iter_mut().any(|r| r.text() != c.text) {
        assert!(st.heal_rounds < 50, "{} {}: cluster did not converge", c.trace, R::NAME);
        st.heal_rounds += 1;
        for r in 0..n {
            let peer = (r + rng.random_range(1..n)) % n;
            let (a, b) = two_mut(&mut reps, peer, r);
            st.heal_bytes += anti_entropy(a, b).total_bytes();
        }
    }
    for r in &reps {
        for (total, k) in st.kinds.iter_mut().zip(r.kinds()) { *total += k; }
        st.kept_end = st.kept_end.max(r.kept().0);
        st.kept_max = st.kept_max.max(r.kept().1);
    }
    st
}

const CLUSTER_HEADER: &str = "trace,agents,ops,doc_len,mode,replicas,periods,loss,run,live_msgs,live_bytes,live_ns,sessions,ae_msgs,ae_bytes,ae_items,ae_ns,empty,deltas,state,heal_rounds,heal_bytes,kept_end,kept_max";

fn exp_cluster(c: &Ctx, runs: usize, losses: &[f64], out: &mut String) {
    for n in [4usize, 16] {
        for periods in [100usize, 1000] {
            for &loss in losses {
                for run in 0..runs {
                    // Rotate which mode goes first, against drift.
                    let mut order = ["op", "opsnap", "dls"];
                    order.rotate_left(run % 3);
                    for mode in order {
                        eprintln!("[cluster] {} n={n} P={periods} loss={loss} run={run} {mode}", c.trace);
                        let st = match mode {
                            "op" => cluster::<OpReplica>(c, n, periods, loss),
                            "opsnap" => cluster::<OpSnap>(c, n, periods, loss),
                            _ => cluster::<DlsReplica>(c, n, periods, loss),
                        };
                        writeln!(out, "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
                            c.trace, c.agents, c.entries.len(), c.text.len(), mode, n, periods, loss, run,
                            st.live_msgs, st.live_bytes, st.live_ns, st.sessions, st.ae_msgs, st.ae_bytes, st.ae_items, st.ae_ns,
                            st.kinds[0], st.kinds[1], st.kinds[2], st.heal_rounds, st.heal_bytes, st.kept_end, st.kept_max).unwrap();
                    }
                }
            }
        }
    }
}

// ─── Convergence of DLS under loss and disconnections ───────────────────────────────

#[derive(Clone, Copy, PartialEq)]
enum Outages {
    /// Everyone stays online.
    None,
    /// Each period, each online replica goes offline with probability 5%, for 10 periods.
    Churn,
    /// A quarter of the replicas are offline from 25% to 75% of the trace.
    Long,
}

impl Outages {
    fn name(self) -> &'static str {
        match self { Outages::None => "none", Outages::Churn => "churn", Outages::Long => "outage" }
    }
}

type Held = AHashMap<u32, Vec<(u32, u32)>>;

/// The union of the replicas' version vectors.
fn union_of<'a>(reps: impl Iterator<Item = &'a DlsReplica>) -> Held {
    let mut u: Held = AHashMap::new();
    for r in reps {
        for (site, ivs) in r.seen() {
            let dst = u.entry(*site).or_default();
            for &(lo, hi) in ivs { logoot_plus::dotstore::iv_insert(dst, lo, hi); }
        }
    }
    u
}

fn held_count(h: &Held) -> usize { h.values().flatten().map(|&(lo, hi)| (hi - lo) as usize).sum() }

/// Whether `r` has merged every delta in `set`.
fn holds(r: &DlsReplica, set: &Held) -> bool {
    set.iter().all(|(site, ivs)| ivs.iter().all(|&(lo, hi)| (lo..hi).all(|n| r.has(*site, n))))
}

const CONVERGE_HEADER: &str = "trace,agents,ops,doc_len,replicas,loss,outages,periods,sessions,ae_msgs,ae_bytes,live_msgs,live_bytes,empty,deltas,state,lag_online_mean,lag_online_max,lag_offline_max,reconnects,catchup_median,catchup_max,unresolved,heal_rounds,heal_bytes,buffer_max";
const TS_HEADER: &str = "trace,replicas,loss,outages,periods,period,made,online,lag_online_max,lag_online_mean,lag_offline_max";

/// The trace on `n` DLS replicas. Each op is made at replica (agent mod n) and sent live to
/// every online replica; each copy is lost with probability `loss`. An offline replica keeps
/// editing, but nothing reaches it or leaves it. Every period (ops / periods ops), each
/// online replica runs two-way anti-entropy with a random online peer. After the trace,
/// everyone is online and rounds run until every replica holds every delta.
///
/// Recorded every period: the lag of each online replica (deltas some online replica holds
/// that it lacks: what anti-entropy can repair now) and of each offline one (deltas made
/// anywhere that it lacks). For each reconnection: the periods until the replica holds
/// every delta the online replicas held when it came back.
fn converge_run(c: &Ctx, n: usize, loss: f64, outages: Outages, periods: usize, out: &mut String, ts: &mut String) {
    const CHURN: f64 = 0.05;
    const CHURN_OUTAGE: usize = 10;
    let members: Vec<u32> = (0..n).map(|i| c.site(2 + i)).collect();
    let mut reps: Vec<DlsReplica> = members.iter().map(|&s| DlsReplica::make(s, &members)).collect();
    let mut rng = ChaCha8Rng::seed_from_u64(11);
    let mut online = vec![true; n];
    let mut back_at = vec![0usize; n];
    let period_len = (c.entries.len() / periods).max(1);
    let long_off: Vec<usize> = (0..n.div_ceil(4)).map(|i| n - 1 - i).collect();
    let mut made = 0usize;
    let mut pending: Vec<(usize, usize, Held)> = Vec::new();
    let mut catchups: Vec<usize> = Vec::new();
    let (mut sessions, mut msgs, mut ae_bytes, mut live_msgs, mut live_bytes, mut reconnects) = (0, 0, 0, 0, 0, 0);
    let (mut max_lag_online, mut sum_lag_online, mut lag_samples, mut max_lag_offline) = (0usize, 0f64, 0usize, 0usize);
    let mut period = 0;
    for (i, e) in c.entries.iter().enumerate() {
        let origin = e.op.site as usize % n;
        reps[origin].receive_encoded(e, c.msg(i));
        made += 1;
        if online[origin] {
            for j in 0..n {
                if j == origin || !online[j] || rng.random_bool(loss) { continue; }
                reps[j].receive_encoded(e, c.msg(i));
                live_msgs += 1;
                live_bytes += c.msg(i).len();
            }
        }
        if (i + 1) % period_len != 0 { continue; }
        period += 1;
        let mut came_back = Vec::new();
        match outages {
            Outages::None => {}
            Outages::Churn => {
                for r in 0..n {
                    let flip = rng.random_bool(CHURN);
                    if online[r] && flip {
                        online[r] = false;
                        back_at[r] = period + CHURN_OUTAGE;
                    } else if !online[r] && period >= back_at[r] {
                        online[r] = true;
                        came_back.push(r);
                    }
                }
            }
            Outages::Long => {
                let off = period >= periods / 4 && period < periods * 3 / 4;
                for &r in &long_off {
                    if online[r] && off { online[r] = false; }
                    else if !online[r] && !off { online[r] = true; came_back.push(r); }
                }
            }
        }
        for r in came_back {
            reconnects += 1;
            let others = (0..n).filter(|&j| j != r && online[j]).map(|j| &reps[j]);
            pending.push((r, period, union_of(others)));
        }
        for r in 0..n {
            let peer = (r + rng.random_range(1..n)) % n;
            if !online[r] || !online[peer] { continue; }
            let (a, b) = two_mut(&mut reps, peer, r);
            let rep = anti_entropy(a, b);
            sessions += 1;
            msgs += rep.messages();
            ae_bytes += rep.total_bytes();
        }
        pending.retain(|(r, at, snap)| {
            if holds(&reps[*r], snap) { catchups.push(period - at); false } else { true }
        });
        let reachable = held_count(&union_of((0..n).filter(|&j| online[j]).map(|j| &reps[j])));
        let (mut lo_max, mut lo_sum, mut lo_n, mut lf_max) = (0usize, 0usize, 0usize, 0usize);
        for r in 0..n {
            if online[r] {
                let lag = reachable - reps[r].known();
                lo_max = lo_max.max(lag);
                lo_sum += lag;
                lo_n += 1;
            } else {
                lf_max = lf_max.max(made - reps[r].known());
            }
        }
        max_lag_online = max_lag_online.max(lo_max);
        max_lag_offline = max_lag_offline.max(lf_max);
        let lo_mean = if lo_n > 0 { lo_sum as f64 / lo_n as f64 } else { 0.0 };
        if lo_n > 0 { sum_lag_online += lo_mean; lag_samples += 1; }
        writeln!(ts, "{},{},{},{},{},{},{},{},{},{:.2},{}", c.trace, n, loss, outages.name(), periods, period, made,
            online.iter().filter(|&&o| o).count(), lo_max, lo_mean, lf_max).unwrap();
    }
    let unresolved = pending.len();
    let (mut rounds, mut heal_bytes) = (0, 0);
    while reps.iter().any(|r| r.known() < made) {
        assert!(rounds < 100, "{}: DLS replicas did not converge", c.trace);
        rounds += 1;
        for r in 0..n {
            let peer = (r + rng.random_range(1..n)) % n;
            let (a, b) = two_mut(&mut reps, peer, r);
            heal_bytes += anti_entropy(a, b).total_bytes();
        }
    }
    for r in reps.iter_mut() {
        assert_eq!(r.read(), c.text, "{}: a DLS replica did not reach the final text", c.trace);
    }
    let (empty, deltas, state) = reps.iter().fold((0, 0, 0), |a, r| (a.0 + r.stats.empty, a.1 + r.stats.deltas, a.2 + r.stats.state));
    let buffer_max = reps.iter().map(|r| r.max_buffered).max().unwrap_or(0);
    catchups.sort_unstable();
    let med = if catchups.is_empty() { -1.0 } else { catchups[catchups.len() / 2] as f64 };
    writeln!(out, "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{:.2},{},{},{},{},{},{},{},{},{}",
        c.trace, c.agents, c.entries.len(), c.text.len(), n, loss, outages.name(), periods,
        sessions, msgs, ae_bytes, live_msgs, live_bytes, empty, deltas, state,
        if lag_samples > 0 { sum_lag_online / lag_samples as f64 } else { 0.0 }, max_lag_online, max_lag_offline,
        reconnects, med, catchups.last().map_or(-1, |&x| x as i64), unresolved, rounds, heal_bytes, buffer_max).unwrap();
}

fn exp_converge(c: &Ctx, out: &mut String, ts: &mut String) {
    for n in [4usize, 16] {
        for loss in [0.0, 0.05, 0.2] {
            for outages in [Outages::None, Outages::Churn, Outages::Long] {
                for periods in [100usize, 1000] {
                    eprintln!("[converge] {} n={n} loss={loss} {} P={periods}", c.trace, outages.name());
                    converge_run(c, n, loss, outages, periods, out, ts);
                }
            }
        }
    }
}

fn main() {
    let a = match parse() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}\nusage: sync_bench --exp join|cluster|converge --input T.json --output out.csv [--iterations N] [--loss L1,L2,...]");
            std::process::exit(2);
        }
    };
    let c = Ctx::load(&a.input);
    RETAIN.store((a.retain * c.entries.len() as f64).round() as usize, Ordering::Relaxed);
    let mut out = String::new();
    match a.exp.as_str() {
        "join" => {
            let iters = a.iterations.unwrap_or(10);
            let mut probe = DlsReplica::new(c.site(0));
            for e in &c.entries { probe.receive(e); }
            let fragments = probe.fragments();
            drop(probe);
            writeln!(out, "{JOIN_HEADER}").unwrap();
            let haves = a.have.as_deref().unwrap_or(&HAVE);
            for member in [true, false] {
                exp_join::<OpReplica>(&c, iters, fragments, member, haves, &mut out);
                exp_join::<OpSnap>(&c, iters, fragments, member, haves, &mut out);
                exp_join::<DlsReplica>(&c, iters, fragments, member, haves, &mut out);
            }
        }
        "cluster" => {
            writeln!(out, "{CLUSTER_HEADER}").unwrap();
            exp_cluster(&c, a.iterations.unwrap_or(3), a.loss.as_deref().unwrap_or(&[0.0, 0.01, 0.05]), &mut out);
        }
        _ => {
            let mut ts = String::new();
            writeln!(out, "{CONVERGE_HEADER}").unwrap();
            writeln!(ts, "{TS_HEADER}").unwrap();
            exp_converge(&c, &mut out, &mut ts);
            fs::write(a.output.with_extension("ts.csv"), ts).expect("write time series");
        }
    }
    fs::write(&a.output, out).expect("write output");
}
