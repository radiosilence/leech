//! Which blocks to ask which connection for.
//!
//! Pieces in progress are finished before new ones start, so partly written
//! pieces stay few. New pieces come in index order ([`Order::Sequential`],
//! for private transfers, so files complete and can be moved into place
//! early) or rarest first (for swarms). A block can be requested from two
//! connections at once, but only near the end, or when the first request has
//! gone unanswered for long enough that the connection looks stuck.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use muzamana_torrent::Info;
use rand::Rng;

use crate::bitfield::Bitfield;
use crate::wire::{BLOCK, BlockRef};

pub type ConnId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Order {
    Sequential,
    RarestFirst,
}

#[derive(Debug, Clone, Copy)]
enum Block {
    Free,
    Requested {
        first: ConnId,
        second: Option<ConnId>,
        at: Instant,
    },
    Received,
}

#[derive(Debug)]
struct Partial {
    blocks: Vec<Block>,
    received: u32,
    /// Leading blocks that hold data; the rest are all padding.
    payload_blocks: u32,
    writes_pending: u32,
    contributors: Vec<ConnId>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum BlockOutcome {
    /// Keep it. `cancel` also requested it and should be told not to send.
    Accepted { cancel: Option<ConnId> },
    /// Already have this block.
    Duplicate,
    /// Not a block of a piece in progress, or the wrong size.
    Unexpected,
}

pub struct Picker {
    info: Arc<Info>,
    have: Bitfield,
    /// Pieces given up on: never requested, and not needed for completion.
    unwanted: Bitfield,
    partial: BTreeMap<u32, Partial>,
    availability: Vec<u16>,
    order: Order,
    cursor: u32,
    /// Wanted pieces neither had nor in progress.
    unstarted: u32,
    /// Wanted pieces not yet had.
    missing: u32,
}

impl Picker {
    pub fn new(info: Arc<Info>, have: Bitfield, order: Order) -> Picker {
        let n = info.num_pieces();
        Picker {
            unstarted: n - have.count(),
            missing: n - have.count(),
            availability: vec![0; n as usize],
            unwanted: Bitfield::new(n),
            info,
            have,
            partial: BTreeMap::new(),
            order,
            cursor: 0,
        }
    }

    pub fn have(&self) -> &Bitfield {
        &self.have
    }

    /// Whether every piece still wanted has been verified.
    pub fn is_complete(&self) -> bool {
        self.missing == 0
    }

    fn wanted(&self, piece: u32) -> bool {
        !self.have.get(piece) && !self.unwanted.get(piece)
    }

    /// Stops asking for `piece`. Work in progress on it is dropped; blocks
    /// still in flight arrive as unexpected.
    pub fn unwant(&mut self, piece: u32) {
        if piece >= self.info.num_pieces() || !self.wanted(piece) {
            return;
        }
        self.unwanted.set(piece);
        self.missing -= 1;
        if self.partial.remove(&piece).is_none() {
            self.unstarted -= 1;
        }
    }

    pub fn partial_count(&self) -> usize {
        self.partial.len()
    }

    /// Pieces in progress, with the bytes of each received so far.
    pub fn received(&self) -> impl Iterator<Item = (u32, u64)> + '_ {
        self.partial.iter().map(|(&piece, p)| {
            let bytes = (p.received as u64 * BLOCK as u64).min(self.info.piece_size(piece));
            (piece, bytes)
        })
    }

    fn blocks_in(&self, piece: u32) -> u32 {
        (self.info.piece_size(piece) as u32).div_ceil(BLOCK)
    }

    fn block_len(&self, piece: u32, idx: u32) -> u32 {
        let size = self.info.piece_size(piece) as u32;
        (size - idx * BLOCK).min(BLOCK)
    }

    /// Blocks before the piece's trailing padding, which never travels.
    fn payload_blocks(&self, piece: u32) -> u32 {
        let range = self.info.piece_range(piece);
        let mut payload_end = 0u64;
        for span in self.info.spans(range.start, range.end - range.start) {
            if !self.info.files[span.file].attr.pad {
                payload_end = span.buf_offset + span.len;
            }
        }
        (payload_end as u32).div_ceil(BLOCK)
    }

    pub fn peer_has(&mut self, piece: u32) {
        if let Some(a) = self.availability.get_mut(piece as usize) {
            *a = a.saturating_add(1);
        }
    }

    pub fn peer_bitfield(&mut self, bits: &Bitfield) {
        for p in bits.ones() {
            self.peer_has(p);
        }
    }

    pub fn peer_gone(&mut self, bits: &Bitfield) {
        for p in bits.ones() {
            if let Some(a) = self.availability.get_mut(p as usize) {
                *a = a.saturating_sub(1);
            }
        }
    }

    /// Whether `bits` holds a piece we lack and want.
    pub fn wants_from(&self, bits: &Bitfield) -> bool {
        if self.is_complete() {
            return false;
        }
        if bits.is_full() && self.unwanted.count() == 0 {
            return true;
        }
        bits.ones().any(|p| self.wanted(p))
    }

    /// Picks up to `max` blocks for connection `conn`, whose peer has
    /// `peer`. A block requested elsewhere is requested again once it is
    /// `stale_after` old, or near the end of the torrent.
    pub fn pick(
        &mut self,
        conn: ConnId,
        peer: &Bitfield,
        max: usize,
        now: Instant,
        stale_after: Duration,
        out: &mut Vec<BlockRef>,
    ) {
        let start = out.len();
        let full = |out: &Vec<BlockRef>| out.len() - start >= max;

        for (&piece, p) in self.partial.iter_mut() {
            if full(out) {
                return;
            }
            if !peer.get(piece) {
                continue;
            }
            take_free(piece, p, conn, now, max - (out.len() - start), out, &self.info);
        }

        while !full(out) {
            let Some(piece) = self.next_new(peer) else { break };
            let payload_blocks = self.payload_blocks(piece);
            let n = self.blocks_in(piece);
            let mut blocks = vec![Block::Free; n as usize];
            for b in &mut blocks[payload_blocks as usize..] {
                *b = Block::Received;
            }
            let mut p = Partial {
                blocks,
                received: n - payload_blocks,
                payload_blocks,
                writes_pending: 0,
                contributors: Vec::new(),
            };
            self.unstarted -= 1;
            take_free(piece, &mut p, conn, now, max - (out.len() - start), out, &self.info);
            self.partial.insert(piece, p);
        }

        if full(out) {
            return;
        }
        // Blocks another connection holds. In the endgame, the most recently
        // requested first: they sit furthest back in that connection's queue
        // at the peer, so asking again here is the likeliest to win, and the
        // cancel that follows still reaches the first request before it is
        // served. Otherwise only blocks held long enough to look stuck.
        let endgame = self.unstarted == 0;
        let mut held: Vec<(Instant, u32, u32)> = Vec::new();
        for (&piece, p) in &self.partial {
            if !peer.get(piece) {
                continue;
            }
            for (i, b) in p.blocks.iter().enumerate() {
                if let Block::Requested {
                    first,
                    second: None,
                    at,
                } = *b
                    && first != conn
                    && (endgame || now.duration_since(at) >= stale_after)
                {
                    held.push((at, piece, i as u32));
                }
            }
        }
        if endgame {
            held.sort_by_key(|h| std::cmp::Reverse(h.0));
        } else {
            held.sort_by_key(|h| h.0);
        }
        for (_, piece, i) in held.into_iter().take(max - (out.len() - start)) {
            if let Some(p) = self.partial.get_mut(&piece)
                && let Block::Requested { second, .. } = &mut p.blocks[i as usize]
            {
                *second = Some(conn);
                out.push(block_ref(&self.info, piece, i));
            }
        }
    }

    fn next_new(&mut self, peer: &Bitfield) -> Option<u32> {
        if self.unstarted == 0 {
            return None;
        }
        let n = self.info.num_pieces();
        let fresh = |p: u32, s: &Picker| s.wanted(p) && !s.partial.contains_key(&p);
        match self.order {
            Order::Sequential => {
                while self.cursor < n && !fresh(self.cursor, self) {
                    self.cursor += 1;
                }
                (self.cursor..n).find(|&p| peer.get(p) && fresh(p, self))
            }
            Order::RarestFirst => {
                let offset = rand::rng().random_range(0..n);
                let mut best: Option<(u16, u32)> = None;
                for k in 0..n {
                    let p = (offset + k) % n;
                    if !peer.get(p) || !fresh(p, self) {
                        continue;
                    }
                    let a = self.availability[p as usize];
                    if best.is_none_or(|(b, _)| a < b) {
                        best = Some((a, p));
                        if a <= 1 {
                            break;
                        }
                    }
                }
                best.map(|(_, p)| p)
            }
        }
    }

    /// Records a block arriving from `conn`.
    pub fn on_block(&mut self, conn: ConnId, b: BlockRef) -> BlockOutcome {
        if self.have.get(b.piece) {
            return BlockOutcome::Duplicate;
        }
        let expected_len = if b.offset.is_multiple_of(BLOCK) && b.piece < self.info.num_pieces() {
            let idx = b.offset / BLOCK;
            (idx < self.blocks_in(b.piece)).then(|| self.block_len(b.piece, idx))
        } else {
            None
        };
        if expected_len != Some(b.len) {
            return BlockOutcome::Unexpected;
        }
        let Some(p) = self.partial.get_mut(&b.piece) else {
            return BlockOutcome::Unexpected;
        };
        let idx = (b.offset / BLOCK) as usize;
        let cancel = match p.blocks[idx] {
            Block::Received => return BlockOutcome::Duplicate,
            Block::Free => None,
            Block::Requested { first, second, .. } => [Some(first), second].into_iter().flatten().find(|&c| c != conn),
        };
        p.blocks[idx] = Block::Received;
        p.received += 1;
        p.writes_pending += 1;
        if !p.contributors.contains(&conn) {
            p.contributors.push(conn);
        }
        BlockOutcome::Accepted { cancel }
    }

    /// A block's write finished. Returns true when the piece is complete on
    /// storage and can be verified.
    pub fn write_done(&mut self, piece: u32) -> bool {
        match self.partial.get_mut(&piece) {
            Some(p) => {
                p.writes_pending -= 1;
                p.writes_pending == 0 && p.received as usize == p.blocks.len()
            }
            None => false,
        }
    }

    /// A block write failed: it has to be fetched again.
    pub fn write_failed(&mut self, b: BlockRef) {
        if let Some(p) = self.partial.get_mut(&b.piece) {
            p.writes_pending -= 1;
            let idx = (b.offset / BLOCK) as usize;
            if matches!(p.blocks[idx], Block::Received) {
                p.blocks[idx] = Block::Free;
                p.received -= 1;
            }
        }
    }

    /// Records a hash check. On failure the piece starts over and the
    /// connections that sent it are returned.
    pub fn on_verified(&mut self, piece: u32, ok: bool) -> Vec<ConnId> {
        if ok {
            if self.partial.remove(&piece).is_some() && !self.unwanted.get(piece) {
                self.missing -= 1;
            }
            self.have.set(piece);
            return Vec::new();
        }
        let Some(p) = self.partial.get_mut(&piece) else {
            return Vec::new();
        };
        for b in &mut p.blocks[..p.payload_blocks as usize] {
            *b = Block::Free;
        }
        p.received = p.blocks.len() as u32 - p.payload_blocks;
        std::mem::take(&mut p.contributors)
    }

    /// `conn` will not answer its request for `b` (choked, rejected,
    /// disconnected or timed out).
    pub fn release(&mut self, conn: ConnId, b: BlockRef) {
        let Some(p) = self.partial.get_mut(&b.piece) else {
            return;
        };
        let Some(block) = p.blocks.get_mut((b.offset / BLOCK) as usize) else {
            return;
        };
        if let Block::Requested { first, second, at } = *block {
            *block = match (first == conn, second) {
                (true, None) => Block::Free,
                (true, Some(s)) => Block::Requested {
                    first: s,
                    second: None,
                    at,
                },
                (false, Some(s)) if s == conn => Block::Requested {
                    first,
                    second: None,
                    at,
                },
                _ => *block,
            };
        }
    }
}

fn block_ref(info: &Info, piece: u32, idx: u32) -> BlockRef {
    let size = info.piece_size(piece) as u32;
    BlockRef {
        piece,
        offset: idx * BLOCK,
        len: (size - idx * BLOCK).min(BLOCK),
    }
}

fn take_free(
    piece: u32,
    p: &mut Partial,
    conn: ConnId,
    now: Instant,
    max: usize,
    out: &mut Vec<BlockRef>,
    info: &Info,
) {
    let mut taken = 0;
    for (i, b) in p.blocks.iter_mut().enumerate() {
        if taken >= max {
            return;
        }
        if matches!(b, Block::Free) {
            *b = Block::Requested {
                first: conn,
                second: None,
                at: now,
            };
            out.push(block_ref(info, piece, i as u32));
            taken += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use muzamana_torrent::bencode::Value;

    use super::*;

    fn info(len: u64, piece_length: u64) -> Arc<Info> {
        let n = len.div_ceil(piece_length) as usize;
        let v = Value::dict([
            ("name", Value::bytes("t")),
            ("piece length", Value::Int(piece_length as i64)),
            ("pieces", Value::Bytes(vec![0; n * 20])),
            ("length", Value::Int(len as i64)),
        ]);
        Arc::new(Info::from_bytes(&v.encode()).unwrap())
    }

    const SECOND: Duration = Duration::from_secs(1);

    #[test]
    fn sequential_picks_in_order_and_completes() {
        let info = info(3 * 32768 + 100, 32768);
        let mut p = Picker::new(info.clone(), Bitfield::new(4), Order::Sequential);
        let all = Bitfield::full(4);
        let now = Instant::now();
        let mut out = Vec::new();
        p.pick(1, &all, 3, now, SECOND * 60, &mut out);
        assert_eq!(
            out.iter().map(|b| (b.piece, b.offset)).collect::<Vec<_>>(),
            vec![(0, 0), (0, BLOCK), (1, 0)]
        );
        // The rest of the new blocks, then, with every piece started, the
        // endgame: connection 1's blocks again.
        let mut out2 = Vec::new();
        p.pick(2, &all, 10, now, SECOND * 60, &mut out2);
        assert_eq!(
            out2.iter().map(|b| (b.piece, b.offset, b.len)).collect::<Vec<_>>(),
            vec![
                (1, BLOCK, BLOCK),
                (2, 0, BLOCK),
                (2, BLOCK, BLOCK),
                (3, 0, 100),
                (0, 0, BLOCK),
                (0, BLOCK, BLOCK),
                (1, 0, BLOCK)
            ]
        );

        let unique: Vec<BlockRef> = out.iter().chain(&out2[..4]).copied().collect();
        assert_eq!(p.received().filter(|r| r.1 > 0).count(), 0);
        for b in &unique {
            assert!(matches!(p.on_block(1, *b), BlockOutcome::Accepted { .. }));
        }
        // Received in full, the last piece's short block included, but not
        // yet verified.
        assert_eq!(
            p.received().collect::<Vec<_>>(),
            vec![(0, 32768), (1, 32768), (2, 32768), (3, 100)]
        );
        for b in &unique {
            if p.write_done(b.piece) {
                assert!(p.on_verified(b.piece, true).is_empty());
            }
        }
        assert!(p.is_complete());
    }

    #[test]
    fn failed_pieces_start_over_and_blame_senders() {
        let info = info(32768, 32768);
        let mut p = Picker::new(info, Bitfield::new(1), Order::Sequential);
        let all = Bitfield::full(1);
        let mut out = Vec::new();
        p.pick(7, &all, 10, Instant::now(), SECOND, &mut out);
        for b in &out {
            p.on_block(7, *b);
        }
        assert!(!p.write_done(0));
        assert!(p.write_done(0));
        assert_eq!(p.on_verified(0, false), vec![7]);
        let mut again = Vec::new();
        p.pick(8, &all, 10, Instant::now(), SECOND, &mut again);
        assert_eq!(again, out);
    }

    #[test]
    fn duplicates_only_in_endgame_or_when_stale() {
        let info = info(4 * BLOCK as u64, 2 * BLOCK as u64);
        let mut p = Picker::new(info, Bitfield::new(2), Order::Sequential);
        let all = Bitfield::full(2);
        let t0 = Instant::now();
        let mut a = Vec::new();
        p.pick(1, &all, 2, t0, SECOND * 30, &mut a);
        // Piece 1 is still unstarted, so connection 2 starts it rather than
        // duplicating connection 1's blocks.
        let mut b = Vec::new();
        p.pick(2, &all, 4, t0, SECOND * 30, &mut b);
        assert_eq!(b.iter().map(|x| x.piece).collect::<Vec<_>>(), vec![1, 1, 0, 0]);
        // Only piece 1's blocks have a single requester left.
        let mut c = Vec::new();
        p.pick(3, &all, 4, t0, SECOND * 30, &mut c);
        assert_eq!(c.iter().map(|x| x.piece).collect::<Vec<_>>(), vec![1, 1]);
        let mut d = Vec::new();
        p.pick(4, &all, 4, t0, SECOND * 30, &mut d);
        assert!(d.is_empty());

        // The first copy to arrive wins; the other requester is cancelled.
        assert_eq!(p.on_block(2, a[0]), BlockOutcome::Accepted { cancel: Some(1) });
        assert_eq!(p.on_block(1, a[0]), BlockOutcome::Duplicate);
    }

    #[test]
    fn stale_requests_are_reissued() {
        let info = info(8 * BLOCK as u64, 2 * BLOCK as u64);
        let mut p = Picker::new(info, Bitfield::new(4), Order::Sequential);
        let only0 = {
            let mut b = Bitfield::new(4);
            b.set(0);
            b
        };
        let t0 = Instant::now();
        let mut a = Vec::new();
        p.pick(1, &only0, 8, t0, SECOND * 5, &mut a);
        assert_eq!(a.len(), 2);
        let mut b = Vec::new();
        p.pick(2, &only0, 8, t0 + SECOND, SECOND * 5, &mut b);
        assert!(b.is_empty());
        p.pick(2, &only0, 8, t0 + SECOND * 6, SECOND * 5, &mut b);
        assert_eq!(b, a);
    }

    #[test]
    fn unwanted_pieces_are_skipped_and_do_not_block_completion() {
        let info = info(4 * BLOCK as u64, BLOCK as u64);
        let mut p = Picker::new(info, Bitfield::new(4), Order::Sequential);
        let all = Bitfield::full(4);
        let mut a = Vec::new();
        p.pick(1, &all, 1, Instant::now(), SECOND, &mut a);
        assert_eq!(a[0].piece, 0);
        p.unwant(0);
        p.unwant(2);
        assert_eq!(p.on_block(1, a[0]), BlockOutcome::Unexpected);
        let mut b = Vec::new();
        p.pick(1, &all, 10, Instant::now(), SECOND * 100, &mut b);
        assert_eq!(b.iter().map(|x| x.piece).collect::<Vec<_>>(), vec![1, 3]);
        for x in &b {
            p.on_block(1, *x);
            assert!(p.write_done(x.piece));
            p.on_verified(x.piece, true);
        }
        assert!(p.is_complete());
        assert!(!p.wants_from(&all));
    }

    #[test]
    fn releases_return_blocks() {
        let info = info(BLOCK as u64, BLOCK as u64);
        let mut p = Picker::new(info, Bitfield::new(1), Order::RarestFirst);
        let all = Bitfield::full(1);
        let mut a = Vec::new();
        p.pick(1, &all, 1, Instant::now(), SECOND, &mut a);
        p.release(1, a[0]);
        let mut b = Vec::new();
        p.pick(2, &all, 1, Instant::now(), SECOND * 100, &mut b);
        assert_eq!(a, b);
        assert_eq!(p.on_block(2, BlockRef { len: 5, ..a[0] }), BlockOutcome::Unexpected);
    }
}
