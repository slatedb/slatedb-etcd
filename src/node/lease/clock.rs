//! Keep the in-memory lease deadlines of the leader and the Expire proposals that wait to apply.

use std::collections::{btree_map, BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::lease::LeaseRecord;

type Leases = Arc<BTreeMap<i64, LeaseRecord>>;

/// The lease deadlines of one leader term.
///
/// Followers keep no deadlines. A leader builds them from the applied lease set at `P`, its first
/// build in the term, and gives each lease the extension `E`: `max(now, P + E) + TTL`. A lease
/// that an entry of this term grants gets `now + TTL`, as in etcd. Each deadline holds the lease
/// generation, so an Expire proposal names the grant or renewal that it removes. `Node` gives the
/// Raft term and role, the applied leases, and the lease entries of each applied batch.
pub(in crate::node) struct LeaseClock {
    /// The Raft term of the deadlines.
    term: u64,
    /// The generation and deadline of each lease.
    deadlines: BTreeMap<i64, (u64, Instant)>,
    /// The Expire proposals of this term that did not apply.
    expiring: BTreeSet<(i64, u64)>,
    /// The lease set that the deadlines follow.
    view: Option<Leases>,
    /// When this leader term first built its lease deadlines.
    promoted: Option<Instant>,
}

/// A lease entry that apply accepted: a Grant, or a KeepAlive in the log of an earlier
/// release, which wrote one when Auth was on.
pub(in crate::node) struct Refresh {
    pub(in crate::node) id: i64,
    /// The index of the entry, which becomes the lease generation.
    pub(in crate::node) index: u64,
    /// The stored TTL in seconds.
    pub(in crate::node) ttl: i64,
    pub(in crate::node) grant: bool,
    /// Whether the entry is of the current term, so no earlier leader applied it.
    pub(in crate::node) fresh: bool,
}

/// The leases past their deadline that have no Expire proposal. See `LeaseClock::due`.
pub(in crate::node) struct Due<'a> {
    deadlines: btree_map::Iter<'a, i64, (u64, Instant)>,
    expiring: &'a mut BTreeSet<(i64, u64)>,
    now: Instant,
}

impl LeaseClock {
    pub(in crate::node) fn new() -> Self {
        Self {
            term: 0,
            deadlines: BTreeMap::new(),
            expiring: BTreeSet::new(),
            view: None,
            promoted: None,
        }
    }

    /// Clear the deadlines when the term changes or this member is not the leader. Return
    /// whether the leader must call `rebuild` because the lease set changed.
    pub(in crate::node) fn sync_term(&mut self, term: u64, leader: bool, leases: &Leases) -> bool {
        if !leader || self.term != term {
            self.deadlines.clear();
            self.expiring.clear();
            self.view = None;
            self.promoted = None;
            self.term = term;
        }
        if !leader {
            return false;
        }
        // The clock holds the previous map, so apply must copy it before a change.
        // An equal pointer therefore proves that the lease set did not change.
        !self
            .view
            .as_ref()
            .is_some_and(|view| Arc::ptr_eq(view, leases))
    }

    /// Make the deadlines follow the lease set and the lease entries of the batch that produced
    /// it, in log order. A lease shorter than `min_ttl` seconds, such as one granted under a
    /// shorter election timeout, gets `min_ttl`, as etcd's lessor raises it on recovery.
    ///
    /// The first build is at `P`. Each lease that it finds is inherited and gets
    /// `max(now, P + E) + TTL`, like etcd's Promote. So does a lease that an entry of an earlier
    /// term grants or renews after `P`: the old leader may have applied it and renewed the lease
    /// in memory. An entry of this term gives `now + TTL` for a Grant, which starts a new lease
    /// even when the batch revoked the ID before, and moves the deadline to `now + TTL` but never
    /// earlier for a KeepAlive. A lease that the batch changed without such an entry, as when the
    /// leader adopts a state, gets the extension, which can only make it longer.
    pub(in crate::node) fn rebuild(
        &mut self,
        leases: &Leases,
        refreshed: &[Refresh],
        extend: Duration,
        min_ttl: i64,
    ) {
        self.deadlines.retain(|id, _| leases.contains_key(id));
        let now = Instant::now();
        let promoted = *self.promoted.get_or_insert(now);
        let inherited = now.max(promoted + extend);
        let ttl = |ttl: i64| Duration::from_secs(ttl.max(min_ttl) as u64);
        let touched: BTreeSet<i64> = refreshed.iter().map(|refresh| refresh.id).collect();
        for (&id, lease) in leases.iter() {
            if touched.contains(&id) {
                continue;
            }
            let entry = self.deadlines.entry(id).or_insert((0, now));
            if entry.0 != lease.generation {
                *entry = (lease.generation, inherited + ttl(lease.ttl));
            }
        }
        for refresh in refreshed {
            if !leases.contains_key(&refresh.id) {
                continue;
            }
            let ttl = ttl(refresh.ttl);
            let held = self
                .deadlines
                .get(&refresh.id)
                .map(|&(_, deadline)| deadline);
            let deadline = match (refresh.fresh, refresh.grant, held) {
                (true, true, _) => now + ttl,
                (true, false, Some(held)) => held.max(now + ttl),
                // A KeepAlive of this term for a lease that the first build has not seen.
                (true, false, None) | (false, ..) => inherited + ttl,
            };
            self.deadlines.insert(refresh.id, (refresh.index, deadline));
        }
        self.view = Some(leases.clone());
    }

    /// The leases past their deadline at `now` that have no Expire proposal, in id order.
    pub(in crate::node) fn due(&mut self, now: Instant) -> Due<'_> {
        Due {
            deadlines: self.deadlines.iter(),
            expiring: &mut self.expiring,
            now,
        }
    }

    /// The Expire entry of this lease generation applied, so it no longer waits.
    pub(in crate::node) fn expired(&mut self, id: i64, generation: u64) {
        self.expiring.remove(&(id, generation));
    }

    /// The whole seconds before the deadline of a lease. `None` when this leader has no
    /// deadline for it.
    pub(in crate::node) fn remaining_secs(&self, id: i64) -> Option<i64> {
        let (_, deadline) = self.deadlines.get(&id)?;
        Some(deadline.saturating_duration_since(Instant::now()).as_secs() as i64)
    }

    /// Move the deadline of a lease to `ttl` seconds after `now`, but never earlier, so an
    /// inherited lease keeps its extension. A lease past its deadline is not renewed, so an
    /// Expire proposal from this term stays valid. Return whether it renewed.
    pub(in crate::node) fn renew(&mut self, id: i64, ttl: i64, now: Instant) -> bool {
        let Some((_, deadline)) = self.deadlines.get_mut(&id) else {
            return false;
        };
        if *deadline <= now {
            return false;
        }
        *deadline = (*deadline).max(now + Duration::from_secs(ttl as u64));
        true
    }
}

impl Due<'_> {
    /// Record the Expire proposal of a due lease, so the next tick does not propose it again.
    pub(in crate::node) fn proposed(&mut self, id: i64, generation: u64) {
        self.expiring.insert((id, generation));
    }
}

impl Iterator for Due<'_> {
    type Item = (i64, u64);

    fn next(&mut self) -> Option<(i64, u64)> {
        for (&id, &(generation, deadline)) in self.deadlines.by_ref() {
            if deadline > self.now || self.expiring.contains(&(id, generation)) {
                continue;
            }
            return Some((id, generation));
        }
        None
    }
}

#[cfg(test)]
impl LeaseClock {
    /// The deadline of a lease. It panics when the lease has none.
    pub(in crate::node) fn deadline(&self, id: i64) -> Instant {
        self.deadlines[&id].1
    }

    pub(in crate::node) fn set_deadline(&mut self, id: i64, deadline: Instant) {
        self.deadlines.get_mut(&id).unwrap().1 = deadline;
    }

    /// The number of Expire proposals that did not apply.
    pub(in crate::node) fn expiring(&self) -> usize {
        self.expiring.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A long extension, so a test step cannot outlast it.
    const EXTEND: Duration = Duration::from_secs(100);

    fn leases(records: &[(i64, i64, u64)]) -> Leases {
        Arc::new(
            records
                .iter()
                .map(|&(id, ttl, generation)| (id, LeaseRecord { ttl, generation }))
                .collect(),
        )
    }

    fn refresh(id: i64, index: u64, ttl: i64, grant: bool, fresh: bool) -> Refresh {
        Refresh {
            id,
            index,
            ttl,
            grant,
            fresh,
        }
    }

    fn secs(secs: u64) -> Duration {
        Duration::from_secs(secs)
    }

    /// Leases that may have been renewed by an earlier leader get `max(now, P + E) + TTL`; a
    /// lease that this term grants gets `now + TTL`, as in etcd; a renewal never moves a
    /// deadline earlier.
    #[test]
    fn deadlines_follow_the_promotion_rule() {
        let mut clock = LeaseClock::new();
        // Lease 4 is stored below the minimum TTL.
        let first = leases(&[(1, 10, 5), (4, 1, 6)]);
        assert!(clock.sync_term(2, true, &first));
        clock.rebuild(&first, &[], EXTEND, 2);
        let promoted = clock.promoted.unwrap();
        let inherited = promoted + EXTEND + secs(10);
        assert_eq!(clock.deadline(1), inherited);
        assert_eq!(clock.deadline(4), promoted + EXTEND + secs(2));

        // A renewal within the extension keeps it.
        assert!(clock.renew(1, 10, Instant::now()));
        assert_eq!(clock.deadline(1), inherited);

        // One batch: a Grant of this term, a Grant of an earlier term that applies late, and a
        // logged KeepAlive of this term on the inherited lease.
        let batch = leases(&[(1, 10, 21), (2, 10, 20), (3, 10, 8), (4, 1, 6)]);
        assert!(clock.sync_term(2, true, &batch));
        let before = Instant::now();
        clock.rebuild(
            &batch,
            &[
                refresh(3, 8, 10, true, false),
                refresh(2, 20, 10, true, true),
                refresh(1, 21, 10, false, true),
            ],
            EXTEND,
            2,
        );
        let after = Instant::now();
        assert!(clock.deadline(2) >= before + secs(10) && clock.deadline(2) <= after + secs(10));
        assert_eq!(clock.deadline(3), promoted + EXTEND + secs(10));
        assert_eq!(clock.deadline(1), inherited);
        assert_eq!(
            clock.deadlines[&1].0, 21,
            "the generation follows the entry"
        );

        // The new lease renews exactly, in memory and through the log.
        let now = Instant::now();
        assert!(clock.renew(2, 10, now));
        assert_eq!(clock.deadline(2), now + secs(10));
        let logged = leases(&[(1, 10, 21), (2, 10, 22), (3, 10, 8), (4, 1, 6)]);
        assert!(clock.sync_term(2, true, &logged));
        let before = Instant::now();
        clock.rebuild(&logged, &[refresh(2, 22, 10, false, true)], EXTEND, 2);
        assert!(clock.deadline(2) >= before + secs(10));
        assert!(clock.deadline(2) <= Instant::now() + secs(10));

        // A new term builds again from its own promotion.
        assert!(clock.sync_term(3, true, &logged));
        clock.rebuild(&logged, &[], EXTEND, 2);
        assert!(clock.promoted.unwrap() > promoted);
        assert_eq!(
            clock.deadline(2),
            clock.promoted.unwrap() + EXTEND + secs(10)
        );
    }

    /// A batch that revokes an inherited lease and grants its ID again ends with a lease of a
    /// new generation. The clock cannot tell it from a logged KeepAlive by the lease set alone;
    /// the Grant entry makes it a new lease, which does not take the old deadline.
    #[test]
    fn a_revoke_and_grant_of_one_id_in_one_batch_starts_a_new_lease() {
        let mut clock = LeaseClock::new();
        let first = leases(&[(1, 60, 5)]);
        assert!(clock.sync_term(2, true, &first));
        clock.rebuild(&first, &[], EXTEND, 2);
        assert!(clock.deadline(1) > Instant::now() + EXTEND);

        let regranted = leases(&[(1, 5, 30)]);
        assert!(clock.sync_term(2, true, &regranted));
        clock.rebuild(&regranted, &[refresh(1, 30, 5, true, true)], EXTEND, 2);
        assert!(clock.deadline(1) <= Instant::now() + secs(5));
        assert_eq!(clock.deadlines[&1].0, 30);
    }
}
