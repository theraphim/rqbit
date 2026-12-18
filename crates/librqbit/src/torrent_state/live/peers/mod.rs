use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::Arc,
};

use dashmap::DashMap;
use librqbit_core::{hash_id::Id20, lengths::ValidPieceIndex};
use parking_lot::{Mutex, RwLock};

use crate::{
    Error,
    torrent_state::utils::{TimedExistence, atomic_inc},
    type_aliases::{BF, PeerHandle},
};

use self::stats::{AggregatePeerStats, AggregatePeerStatsAtomic};

use super::peer::{LivePeerState, Peer, PeerRx, PeerState, PeerTx};

pub mod stats;

pub(crate) struct PeerStates {
    pub session_stats: Arc<AggregatePeerStatsAtomic>,

    // This keeps track of live addresses we connected to, for PEX.
    pub live_outgoing_peers: RwLock<HashSet<PeerHandle>>,
    // Maps non-zero live peer_ids to the active handle owning them.
    // Strict leaf lock: never acquire `states`, `live_outgoing_peers`, or
    // `_locked` while holding this mutex.
    pub live_peer_ids: Mutex<HashMap<Id20, PeerHandle>>,
    pub stats: AggregatePeerStatsAtomic,
    pub states: DashMap<PeerHandle, Peer>,
}

impl Drop for PeerStates {
    fn drop(&mut self) {
        for (_, p) in std::mem::take(&mut self.states).into_iter() {
            p.destroy(self);
        }
    }
}

impl PeerStates {
    pub fn stats(&self) -> AggregatePeerStats {
        self.stats.snapshot()
    }

    pub fn add_if_not_seen(&self, addr: SocketAddr) -> Option<PeerHandle> {
        use dashmap::mapref::entry::Entry;
        match self.states.entry(addr) {
            Entry::Occupied(_) => None,
            Entry::Vacant(vac) => {
                vac.insert(Peer::new_with_outgoing_address(addr));
                atomic_inc(&self.stats.queued);
                atomic_inc(&self.session_stats.queued);

                atomic_inc(&self.stats.seen);
                atomic_inc(&self.session_stats.seen);
                Some(addr)
            }
        }
    }
    pub fn with_peer<R>(&self, addr: PeerHandle, f: impl FnOnce(&Peer) -> R) -> Option<R> {
        self.states.get(&addr).map(|e| f(e.value()))
    }

    pub fn with_peer_mut<R>(
        &self,
        addr: PeerHandle,
        reason: &'static str,
        f: impl FnOnce(&mut Peer) -> R,
    ) -> Option<R> {
        use crate::torrent_state::utils::timeit;
        timeit(reason, || self.states.get_mut(&addr))
            .map(|e| f(TimedExistence::new(e, reason).value_mut()))
    }

    pub fn with_live<R>(&self, addr: PeerHandle, f: impl FnOnce(&LivePeerState) -> R) -> Option<R> {
        self.with_peer(addr, |peer| peer.get_live().map(f))
            .flatten()
    }

    pub fn with_live_mut<R>(
        &self,
        addr: PeerHandle,
        reason: &'static str,
        f: impl FnOnce(&mut LivePeerState) -> R,
    ) -> Option<R> {
        self.with_peer_mut(addr, reason, |peer| peer.get_live_mut().map(f))
            .flatten()
    }

    /// Claims a live `peer_id` for `handle`. All-zero `peer_id` is exempt.
    /// Returns `Err(existing)` if another handle currently owns `peer_id`.
    pub(crate) fn try_claim_live_peer_id(
        &self,
        peer_id: Id20,
        handle: PeerHandle,
    ) -> Result<(), PeerHandle> {
        if peer_id == Id20::default() {
            return Ok(());
        }
        use std::collections::hash_map::Entry;
        let mut live_ids = self.live_peer_ids.lock();
        match live_ids.entry(peer_id) {
            Entry::Vacant(vac) => {
                vac.insert(handle);
                Ok(())
            }
            Entry::Occupied(occ) => Err(*occ.get()),
        }
    }

    /// Releases `peer_id` only if it is currently owned by `handle`.
    pub(crate) fn release_live_peer_id(&self, peer_id: Id20, handle: PeerHandle) {
        if peer_id == Id20::default() {
            return;
        }
        use std::collections::hash_map::Entry;
        let mut live_ids = self.live_peer_ids.lock();
        if let Entry::Occupied(occ) = live_ids.entry(peer_id)
            && *occ.get() == handle
        {
            occ.remove();
        }
    }

    pub fn drop_peer(&self, handle: PeerHandle) -> Option<Peer> {
        let p = self.states.remove(&handle).map(|r| r.1)?;
        let s = p.get_state();
        self.stats.dec(s);
        self.session_stats.dec(s);
        if let PeerState::Live(live) = s {
            self.release_live_peer_id(live.peer_id, handle);
            if let Some(addr) = p.outgoing_address {
                self.live_outgoing_peers.write().remove(&addr);
            }
        }

        Some(p)
    }

    pub fn is_peer_not_interested_and_has_full_torrent(
        &self,
        handle: PeerHandle,
        total_pieces: usize,
    ) -> bool {
        self.with_live(handle, |live| {
            !live.peer_interested && live.has_full_torrent(total_pieces)
        })
        .unwrap_or(false)
    }

    pub fn mark_peer_interested(&self, handle: PeerHandle, is_interested: bool) -> Option<bool> {
        self.with_live_mut(handle, "mark_peer_interested", |live| {
            let prev = live.peer_interested;
            live.peer_interested = is_interested;
            prev
        })
    }

    pub fn update_bitfield(
        &self,
        handle: PeerHandle,
        bitfield: BF,
        total_pieces: usize,
    ) -> Option<()> {
        self.with_live_mut(handle, "update_bitfield", |live| {
            live.bitfield = bitfield;
            self.update_seeder_flag(live, total_pieces);
        })
    }

    // Recompute the cached "this peer has the full torrent" flag after its bitfield
    // changed, keeping the aggregate seeder counters in sync. Must be called on every
    // bitfield change of a live peer.
    pub fn update_seeder_flag(&self, live: &mut LivePeerState, total_pieces: usize) {
        let seeder = live.has_full_torrent(total_pieces);
        if seeder == live.seeder {
            return;
        }
        live.seeder = seeder;
        self.stats.seeder_flag_changed(seeder);
        self.session_stats.seeder_flag_changed(seeder);
    }

    pub fn mark_peer_connecting(&self, h: PeerHandle) -> crate::Result<(PeerRx, PeerTx)> {
        let rx = self
            .with_peer_mut(h, "mark_peer_connecting", |peer| {
                peer.idle_to_connecting(self)
                    .ok_or(Error::BugInvalidPeerState)
            })
            .ok_or(Error::BugPeerNotFound)??;
        Ok(rx)
    }

    pub fn reset_peer_backoff(&self, handle: PeerHandle) {
        self.with_peer_mut(handle, "reset_peer_backoff", |p| {
            p.stats.reset_backoff();
        });
    }

    pub fn mark_peer_not_needed(&self, handle: PeerHandle) -> Option<PeerState> {
        let prev = self.with_peer_mut(handle, "mark_peer_not_needed", |peer| {
            peer.set_not_needed(self)
        })?;
        Some(prev)
    }

    pub(crate) fn on_steal(
        &self,
        from_peer: SocketAddr,
        to_peer: SocketAddr,
        stolen_idx: ValidPieceIndex,
    ) {
        self.with_peer(to_peer, |p| {
            atomic_inc(&p.stats.counters.times_i_stole);
        });
        self.with_peer(from_peer, |p| {
            atomic_inc(&p.stats.counters.times_stolen_from_me);
        });
        self.stats.inc_steals();
        self.session_stats.inc_steals();

        self.with_live_mut(from_peer, "send_cancellations", |live| {
            live.cancel_inflight_requests_for_piece(stolen_idx);
        });
    }
}

#[cfg(test)]
mod tests {
    use librqbit_core::hash_id::Id20;

    use super::*;
    use crate::stream_connect::ConnectionKind;

    const TOTAL_PIECES: usize = 8;

    fn full_bitfield() -> BF {
        BF::from_boxed_slice(vec![0xffu8; 1].into_boxed_slice())
    }

    fn empty_bitfield() -> BF {
        BF::from_boxed_slice(vec![0u8; 1].into_boxed_slice())
    }

    fn make_peer_states() -> PeerStates {
        PeerStates {
            session_stats: Default::default(),
            live_outgoing_peers: Default::default(),
            live_peer_ids: Default::default(),
            stats: Default::default(),
            states: Default::default(),
        }
    }

    fn make_peer_id(byte: u8) -> Id20 {
        Id20::new([byte; 20])
    }

    // Returns the peer handle, keeping the receiving end of the peer channel alive.
    fn add_live_peer(peers: &PeerStates, addr: &str) -> (PeerHandle, PeerRx) {
        add_live_peer_with_id(peers, addr, Id20::default())
    }

    fn add_live_peer_with_id(peers: &PeerStates, addr: &str, peer_id: Id20) -> (PeerHandle, PeerRx) {
        let addr: SocketAddr = addr.parse().unwrap();
        peers.add_if_not_seen(addr).unwrap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        peers
            .with_peer_mut(addr, "test", |peer| {
                peer.incoming_connection(peer_id, tx, peers, ConnectionKind::Tcp)
            })
            .unwrap()
            .unwrap();
        (addr, rx)
    }

    fn live_seeders(peers: &PeerStates) -> (u32, u32) {
        (
            peers.stats().live_seeders,
            peers.session_stats.snapshot().live_seeders,
        )
    }

    #[test]
    fn full_bitfield_counts_as_seeder_and_is_uncounted_on_disconnect() {
        let peers = make_peer_states();
        let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        assert_eq!(live_seeders(&peers), (0, 0));

        peers
            .update_bitfield(addr, empty_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (0, 0));

        peers
            .update_bitfield(addr, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        // Repeated updates must not double-count.
        peers
            .update_bitfield(addr, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        peers.drop_peer(addr).unwrap();
        assert_eq!(live_seeders(&peers), (0, 0));
    }

    #[test]
    fn bitfield_completed_piece_by_piece_counts_as_seeder() {
        let peers = make_peer_states();
        let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        peers
            .update_bitfield(addr, empty_bitfield(), TOTAL_PIECES)
            .unwrap();

        for piece in 0..TOTAL_PIECES {
            peers
                .with_live_mut(addr, "test", |live| {
                    *live.bitfield.get_mut(piece).unwrap() = true;
                    peers.update_seeder_flag(live, TOTAL_PIECES);
                })
                .unwrap();
            let expected = u32::from(piece == TOTAL_PIECES - 1);
            assert_eq!(live_seeders(&peers), (expected, expected));
        }
    }

    #[test]
    fn seeder_is_uncounted_when_peer_leaves_live_state() {
        let peers = make_peer_states();
        let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        peers
            .update_bitfield(addr, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        peers.mark_peer_not_needed(addr).unwrap();
        assert_eq!(live_seeders(&peers), (0, 0));
    }

    #[test]
    fn seeders_are_counted_per_peer() {
        let peers = make_peer_states();
        let (a, _rx_a) = add_live_peer_with_id(&peers, "127.0.0.1:1234", make_peer_id(1));
        let (b, _rx_b) = add_live_peer_with_id(&peers, "127.0.0.1:1235", make_peer_id(2));

        peers
            .update_bitfield(a, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        peers
            .update_bitfield(b, empty_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        peers
            .update_bitfield(b, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (2, 2));

        peers.drop_peer(a).unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));
    }

    #[test]
    fn duplicate_nonzero_peer_id_is_rejected_and_zero_is_exempt() {
        let peers = make_peer_states();
        let a: SocketAddr = "127.0.0.1:1234".parse().unwrap();
        let b: SocketAddr = "127.0.0.1:1235".parse().unwrap();
        let id = make_peer_id(42);

        assert_eq!(peers.try_claim_live_peer_id(id, a), Ok(()));
        assert_eq!(peers.try_claim_live_peer_id(id, b), Err(a));
        assert_eq!(peers.try_claim_live_peer_id(id, a), Err(a));

        // Releasing with a mismatched handle must not drop owner's claim.
        peers.release_live_peer_id(id, b);
        assert_eq!(peers.try_claim_live_peer_id(id, b), Err(a));

        // Releasing with the owning handle frees the peer_id for reuse.
        peers.release_live_peer_id(id, a);
        assert_eq!(peers.try_claim_live_peer_id(id, b), Ok(()));

        // All-zero peer_id is exempt and can be claimed by multiple handles simultaneously.
        let zero = Id20::default();
        assert_eq!(peers.try_claim_live_peer_id(zero, a), Ok(()));
        assert_eq!(peers.try_claim_live_peer_id(zero, b), Ok(()));
        peers.release_live_peer_id(zero, a);
        assert!(peers.live_peer_ids.lock().contains_key(&id));
        assert!(!peers.live_peer_ids.lock().contains_key(&zero));
    }

    #[test]
    fn live_peer_id_released_by_set_state_destroy_and_drop_peer() {
        let peers = make_peer_states();
        let id1 = make_peer_id(1);
        let id2 = make_peer_id(2);
        let id3 = make_peer_id(3);

        // Released via set_state (mark_peer_not_needed)
        let (a, _rx_a) = add_live_peer_with_id(&peers, "127.0.0.1:1234", id1);
        assert!(peers.live_peer_ids.lock().get(&id1) == Some(&a));
        peers.mark_peer_not_needed(a).unwrap();
        assert!(!peers.live_peer_ids.lock().contains_key(&id1));

        // Released via destroy
        let (b, _rx_b) = add_live_peer_with_id(&peers, "127.0.0.1:1235", id2);
        let peer_b = peers.states.remove(&b).unwrap().1;
        assert!(peers.live_peer_ids.lock().get(&id2) == Some(&b));
        peer_b.destroy(&peers);
        assert!(!peers.live_peer_ids.lock().contains_key(&id2));

        // Released via drop_peer (and outgoing_address removed from live_outgoing_peers)
        let (c, _rx_c) = add_live_peer_with_id(&peers, "127.0.0.1:1236", id3);
        peers.live_outgoing_peers.write().insert(c);
        assert!(peers.live_peer_ids.lock().get(&id3) == Some(&c));
        peers.drop_peer(c).unwrap();
        assert!(!peers.live_peer_ids.lock().contains_key(&id3));
        assert!(!peers.live_outgoing_peers.read().contains(&c));
    }
}
