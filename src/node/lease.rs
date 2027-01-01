use super::*;
pub(super) mod clock;

/// Bound the renewals that wait for one leadership proof.
pub(super) const MAX_RENEWALS: usize = 4096;
const RENEWAL_CANCELLED: &str = "lease renewal cancelled: leadership changed or request timed out";

pub(super) struct Renewal {
    pub(super) id: i64,
    pub(super) credentials: Option<crate::auth::Credentials>,
    pub(super) response: ClientResponse,
    pub(super) started: Instant,
}

/// A group of renewals that share one ReadIndex proof.
pub(super) struct RenewBatch {
    pub(super) context: u64,
    /// When this leader first asked the quorum for the proof.
    pub(super) issued: Instant,
    pub(super) term: u64,
    pub(super) index: Option<u64>,
    pub(super) retry_ticks: u8,
    pub(super) renewals: Vec<Renewal>,
}

/// Renew requests that the leader serves without a Raft entry.
///
/// A renewal waits for a ReadIndex proof in the current term. It then waits until the applied
/// index reaches the proof index. Only then does the leader extend its in-memory deadline.
#[derive(Default)]
pub(super) struct Renewals {
    pub(super) waiting: Vec<Renewal>,
    pub(super) batches: VecDeque<RenewBatch>,
}

impl Renewals {
    pub fn len(&self) -> usize {
        self.waiting.len() + self.batches.iter().map(|b| b.renewals.len()).sum::<usize>()
    }

    pub fn is_empty(&self) -> bool {
        self.waiting.is_empty() && self.batches.is_empty()
    }
}

impl Node {
    pub(super) fn sync_lease_deadlines(&mut self) {
        self.sync_lease_deadlines_after(&[]);
    }

    /// Like `sync_lease_deadlines`, after apply accepted the lease entries `refreshed` of the
    /// batch that produced the current lease set.
    pub(super) fn sync_lease_deadlines_after(&mut self, refreshed: &[clock::Refresh]) {
        let leader = self.raw.raft.state == StateRole::Leader;
        if self
            .lease_clock
            .sync_term(self.raw.raft.term, leader, &self.state.leases)
        {
            let extend = self.promote_extend();
            let min_ttl = self.options.raft_timing.min_lease_ttl();
            self.lease_clock
                .rebuild(&self.state.leases, refreshed, extend, min_ttl);
        }
    }

    /// The extension `E` that a new leader gives the leases of earlier terms, and the longest
    /// time from the request of a renewal's ReadIndex proof to the renewal: one election timeout,
    /// as etcd's `Promote(ElectionTimeout())`.
    ///
    /// A leader renews in memory, so the next leader does not see the renewal. One value bounds
    /// both sides. Let leader A ask for a proof at `t0` and renew a lease at `t1`, with
    /// `t1 - t0 <= E` (see `finish_renewals`). A's deadline is then `t1 + TTL <= t0 + E + TTL`,
    /// where `TTL` is the stored TTL raised to the minimum. The quorum that elects any later
    /// leader B shares a member with the quorum that acknowledged the proof heartbeat, which A
    /// sent after `t0`. That member acknowledged before it voted: after its vote it is in a
    /// higher term and rejects A. So B takes office after `t0`, and builds its deadlines at a
    /// later time `P`. Every deadline that B sets for a lease of an earlier term is at least
    /// `P + E + TTL`, which is later than A's deadline (see `LeaseClock`):
    ///
    /// - the first build gives `P + E + TTL`;
    /// - a Grant or KeepAlive entry of an earlier term that B applies later gives
    ///   `max(now, P + E) + TTL`, since A may have applied it and renewed the lease;
    /// - a renewal, in memory or through the log, never moves a deadline earlier.
    ///
    /// A lease that an entry of B's term grants gets `now + TTL` and renews to `now + TTL`, as in
    /// etcd: no earlier leader can hold a renewal of it. The clock takes the Grant and KeepAlive
    /// entries of each applied batch in log order, so a Revoke and a Grant of one ID in one batch
    /// start a new lease. A lease set that changes without such entries, as when a member adopts
    /// a state, gets the extension, which only makes the lease longer.
    ///
    /// The bound uses only this causal order. It does not depend on the leader lease of
    /// check_quorum, which a transfer (`MsgTimeoutNow`) skips, on tick timing, or on the
    /// randomized election timeout. It assumes that the monotonic clocks of the members run at
    /// the same rate, and that all members have the same timing flags.
    ///
    /// The bound covers the deadline that A sets for an in-memory renewal, not a full TTL from
    /// when the client receives the reply, which the network can delay. A Grant, or a KeepAlive
    /// through the log when Auth is on, is acknowledged when A applies it, with no limit, so a
    /// cut-off A that applies late can acknowledge past B's deadline. etcd 3.5.15 is no stronger
    /// there, and its Renew even moves a promoted deadline earlier (`lease/lessor.go:432` and
    /// `889-893`). The cost of the extension is that a lease of an earlier term can live up to
    /// `E` longer than its TTL.
    pub(super) fn promote_extend(&self) -> Duration {
        self.options.raft_timing.tick() * self.raw.raft.election_timeout() as u32
    }

    pub(super) fn expire_leases(&mut self) -> Result<()> {
        self.sync_lease_deadlines();
        if self.backlogged() {
            return Ok(());
        }
        let mut due = self.lease_clock.due(Instant::now());
        while let Some((id, generation)) = due.next() {
            let command = RaftCommand::Lease {
                origin: self.options.id,
                id: uuid::Uuid::new_v4().to_string(),
                lease: LeaseCommand::Expire { id, generation },
            };
            let data = command.encode()?;
            if !self.raw.store().admits(
                self.raw.raft.raft_log.unstable_entries(),
                &[],
                data.len() + cache::ENTRY_OVERHEAD + 64,
            ) {
                break;
            }
            if self.raw.propose(vec![], data).is_ok() {
                due.proposed(id, generation);
                self.metrics.expired_leases.inc();
            }
        }
        Ok(())
    }

    /// Queue a KeepAlive request. A follower returns `not leader`, so the caller forwards it.
    pub(super) fn keep_alive(
        &mut self,
        id: i64,
        credentials: Option<crate::auth::Credentials>,
        response: impl Into<ClientResponse>,
    ) -> Result<()> {
        let response = response.into();
        if self.raw.raft.state != StateRole::Leader {
            response.error(self.error("not leader"));
        } else if self.state.auth.enabled {
            self.propose_keep_alive(id, credentials, response)?;
        } else if self.renewals.len() >= MAX_RENEWALS {
            response.error(self.error("too many pending lease renewals"));
        } else {
            self.renewals.waiting.push(Renewal {
                id,
                credentials,
                response,
                started: Instant::now(),
            });
        }
        Ok(())
    }

    /// Use the Raft path when Auth is enabled. Apply checks write permission on attached keys.
    fn propose_keep_alive(
        &mut self,
        id: i64,
        credentials: Option<crate::auth::Credentials>,
        response: ClientResponse,
    ) -> Result<()> {
        self.propose(
            RaftCommand::Lease {
                origin: self.options.id,
                id: uuid::Uuid::new_v4().to_string(),
                lease: LeaseCommand::KeepAlive { id },
            }
            .secure(credentials),
            response,
        )
    }

    /// Ask the quorum to confirm leadership for all waiting renewals.
    pub(super) fn issue_renewals(&mut self) {
        if self.renewals.waiting.is_empty()
            || self.renewals.batches.iter().any(|b| b.index.is_none())
        {
            return;
        }
        if self.raw.raft.state != StateRole::Leader {
            for renewal in std::mem::take(&mut self.renewals.waiting) {
                renewal.response.error(self.error("not leader"));
            }
            return;
        }
        let Some(context) = self.reads.next_id() else {
            for renewal in std::mem::take(&mut self.renewals.waiting) {
                renewal
                    .response
                    .error(self.error("read sequence exhausted"));
            }
            return;
        };
        self.renewals.batches.push_back(RenewBatch {
            context,
            issued: Instant::now(),
            term: self.raw.raft.term,
            index: None,
            retry_ticks: 2,
            renewals: std::mem::take(&mut self.renewals.waiting),
        });
        self.raw.read_index(self.reads.context(context));
    }

    pub(super) fn retry_renewals(&mut self) {
        let mut retry = vec![];
        for batch in &mut self.renewals.batches {
            if batch.index.is_some() {
                continue;
            }
            batch.retry_ticks -= 1;
            if batch.retry_ticks == 0 {
                // Raft can drop reads before the new leader commits its first entry.
                retry.push(batch.context);
                batch.retry_ticks = 2;
            }
        }
        for context in retry {
            self.raw.read_index(self.reads.context(context));
        }
    }

    pub(super) fn confirm_renewal(&mut self, context: u64, index: u64) {
        let term = self.raw.raft.term;
        let leader = self.raw.raft.state == StateRole::Leader;
        for batch in &mut self.renewals.batches {
            if batch.context == context && batch.index.is_none() && batch.term == term && leader {
                batch.index = Some(index);
            }
        }
    }

    /// Cancel renewals after a leadership change, a timeout, or a closed client.
    pub(super) fn expire_renewals(&mut self) {
        if self.renewals.is_empty() {
            return;
        }
        let now = Instant::now();
        let term = self.raw.raft.term;
        let leader = self.raw.raft.state == StateRole::Leader;
        let mut cancelled = vec![];
        let mut keep = |renewals: Vec<Renewal>, stale: bool| {
            let mut kept = Vec::with_capacity(renewals.len());
            for renewal in renewals {
                if renewal.response.is_closed() {
                    continue;
                }
                if stale || now.duration_since(renewal.started) > Duration::from_secs(5) {
                    cancelled.push(renewal.response);
                } else {
                    kept.push(renewal);
                }
            }
            kept
        };
        self.renewals.waiting = keep(std::mem::take(&mut self.renewals.waiting), false);
        for mut batch in std::mem::take(&mut self.renewals.batches) {
            batch.renewals = keep(batch.renewals, !leader || batch.term != term);
            if !batch.renewals.is_empty() {
                self.renewals.batches.push_back(batch);
            }
        }
        for response in cancelled {
            response.error(self.error(RENEWAL_CANCELLED));
        }
    }

    /// Renew leases whose leadership proof the local state has applied.
    pub(super) fn finish_renewals(&mut self) -> Result<()> {
        while self
            .renewals
            .batches
            .front()
            .and_then(|batch| batch.index)
            .is_some_and(|index| index <= self.state.applied)
        {
            let batch = self.renewals.batches.pop_front().unwrap();
            // A renewal more than the extension after its proof request could outlive the
            // deadline of the next leader. See `promote_extend`. Each renewal of the batch uses
            // this `now`, so the work after the check does not move a deadline past the bound.
            let now = Instant::now();
            let stale = now.saturating_duration_since(batch.issued) > self.promote_extend();
            if stale || batch.term != self.raw.raft.term || self.raw.raft.state != StateRole::Leader
            {
                if stale {
                    self.metrics
                        .late_renewals
                        .inc_by(batch.renewals.len() as u64);
                }
                for renewal in batch.renewals {
                    renewal.response.error(self.error(RENEWAL_CANCELLED));
                }
                continue;
            }
            // Every reply in the batch reports the same applied revision and member.
            let mut header = crate::mvcc::header(self.state.revision);
            self.fill_header(header.as_mut());
            for renewal in batch.renewals {
                if renewal.response.is_closed() {
                    continue;
                }
                if self.state.auth.enabled {
                    self.propose_keep_alive(renewal.id, renewal.credentials, renewal.response)?;
                    continue;
                }
                let ttl = self.renew_lease(renewal.id, now);
                let reply = crate::mvcc::Outcome {
                    result: Ok(LeaseReply::KeepAlive(
                        crate::proto::etcdserverpb::LeaseKeepAliveResponse {
                            header,
                            id: renewal.id,
                            ttl,
                        },
                    )),
                };
                renewal.response.lease(reply)?;
            }
        }
        Ok(())
    }

    /// Move one lease deadline on the current leader to `ttl` after `now`, and return the TTL. A
    /// lease stored with a TTL below the minimum of this member's timing renews for the minimum.
    ///
    /// A lease past its deadline is not renewed, so an Expire proposal from this term stays
    /// valid. The reply then reports TTL 0, as etcd does for a missing lease.
    pub(super) fn renew_lease(&mut self, id: i64, now: Instant) -> i64 {
        self.sync_lease_deadlines();
        let Some(lease) = self.state.leases.get(&id) else {
            return 0;
        };
        let ttl = lease.ttl.max(self.options.raft_timing.min_lease_ttl());
        if !self.lease_clock.renew(id, ttl, now) {
            return 0;
        }
        self.metrics.renewed_leases.inc();
        ttl
    }
}
