//! The Raft tick and step of the node.

use super::*;

/// The longest wait for active peers before the initial election tick advance: etcd's
/// `rafthttp.ConnReadTimeout`.
const TICK_ADVANCE_WAIT: Duration = Duration::from_secs(5);

impl Node {
    /// Tick Raft. Between an accepted snapshot and its install, Raft scans the unapplied entries
    /// from its applied index at a campaign. The log starts above that index, so the scan fails
    /// and Raft stops the process. The install is local, so the member waits for it.
    pub(super) fn tick_raft(&mut self) -> Result<()> {
        self.check_replica()?;
        if self.installing() {
            self.hold_campaign();
        }
        if self.raw.raft.state == StateRole::Leader {
            self.learner_beats = self
                .raw
                .raft
                .prs()
                .conf()
                .learners()
                .iter()
                .copied()
                .collect();
        }
        if !self.lone_voter_writing() {
            self.raw.tick();
        }
        if self.raw.raft.state != StateRole::Follower {
            // A campaign started. The initial election tick advance no longer applies.
            self.tick_advance_until = None;
        }
        // A lone voter would elect itself at once, before its write ends, so it stays.
        if self.raw.raft.state == StateRole::Leader
            && self.log_stalled()
            && !self.raw.raft.prs().is_singleton()
        {
            // Append responses would keep a stalled leader in its quorum check, while its own
            // write holds up every later Ready. Stepping down in its term changes no persisted
            // state.
            tracing::warn!(node = self.options.id, stall = ?self.stall_limit(),
                "a log write is stalled; stepping down");
            let term = self.raw.raft.term;
            self.raw.raft.become_follower(term, raft::INVALID_ID);
        }
        self.propose_term_start()
    }

    /// Start etcd's initial election tick advance (`EtcdServer.adjustTicks`,
    /// server/etcdserver/server.go). A member of more than one voter waits up to
    /// `TICK_ADVANCE_WAIT` for active peers, then advances its election timer. A lone voter
    /// campaigns at once instead (`campaign_alone`). A member that joins with an empty Raft
    /// directory does not advance: in etcd its Raft starts with no voters, so ticks cannot start
    /// a campaign.
    pub(super) fn start_tick_advance(&mut self) {
        if !self.options.initial_election_tick_advance
            || self.fresh_join
            || self.raw.raft.prs().is_singleton()
            || !self.raw.raft.promotable()
        {
            return;
        }
        let until = Instant::now() + TICK_ADVANCE_WAIT;
        self.tick_advance_until = Some(until);
        if !self.manual_transport {
            let transport = self.options.transport.clone();
            self.links
                .probe(&self.peer, &self.events, &transport, until);
        }
        self.advance_election_ticks();
    }

    /// Once more than one peer is active, move the election timer to the election timeout less
    /// two ticks, as etcd's `advanceTicks`. The timeout that Raft draws is at least one election
    /// timeout, so a follower still has two ticks to hear from a leader. Pre-vote and
    /// check-quorum keep a member that misses them from disrupting a live leader. The member
    /// decides once: a late report after that, or after `TICK_ADVANCE_WAIT`, does nothing.
    ///
    /// Two differences from etcd, which adds the full `ElectionTicks - 2`:
    /// - The advance stops at two ticks before the shortest timeout. A late report, after
    ///   normal ticks, would otherwise end the timer at once and campaign inside this call.
    /// - Only a follower that knows no leader and has not campaigned advances. Heartbeats reset
    ///   the timer of a follower with a leader, a campaign has its own timer, and an advanced
    ///   leader would run its quorum check early. A role change ends the advance (`run_loop`).
    pub(super) fn advance_election_ticks(&mut self) {
        let Some(until) = self.tick_advance_until else {
            return;
        };
        if Instant::now() >= until {
            self.tick_advance_until = None;
            return;
        }
        let active = self.links.active();
        if active <= 1 {
            return;
        }
        self.tick_advance_until = None;
        let raft = &self.raw.raft;
        if raft.state != StateRole::Follower
            || raft.leader_id != raft::INVALID_ID
            || !raft.promotable()
            || self.installing()
        {
            return;
        }
        let target = raft.election_timeout() - 2;
        let ticks = target.saturating_sub(raft.election_elapsed);
        tracing::info!(
            node = self.options.id,
            active,
            ticks,
            "initialized peer connections; fast-forwarding election ticks"
        );
        // The same as `ticks` calls of `RawNode::tick` on a follower: the timer stays below the
        // shortest timeout, so no campaign starts.
        self.raw.raft.election_elapsed += ticks;
        self.tick_advances
            .push((ticks, self.raw.raft.election_elapsed));
    }

    /// How long one log job may run before this member counts as stalled: `log::STALL`, or
    /// the longest randomized election timeout if that is longer, so a stall never ends a
    /// leadership that the election timeout would keep.
    pub(super) fn stall_limit(&self) -> Duration {
        let election =
            self.options.raft_timing.tick() * 2 * self.raw.raft.election_timeout() as u32;
        log::STALL.max(election)
    }

    fn log_stalled(&self) -> bool {
        self.log.stalled(self.stall_limit())
    }

    /// This member is the only voter, does not lead, and has writes that are not durable. A lone
    /// voter wins its own vote at once, and raft-rs starts a leader only on a durable log, so it
    /// campaigns after its writes end. It can get here when a stalled leader steps down and a
    /// membership change then removes the other voters.
    pub(super) fn lone_voter_writing(&self) -> bool {
        let raft = &self.raw.raft;
        raft.state != StateRole::Leader
            && raft.prs().is_singleton()
            && raft.raft_log.persisted < raft.raft_log.last_index()
    }

    /// Stop a read replica that the membership lists as a voter. It must not vote or lead.
    pub(super) fn check_replica(&self) -> Result<()> {
        ensure!(
            !self.options.replica || !self.raw.raft.promotable(),
            "member {} is a voter and cannot run as a read replica (--replica). Restart it without \
             the flag",
            self.options.id
        );
        Ok(())
    }

    /// Step a peer message. A member that waits for a snapshot install ignores a leadership
    /// transfer.
    pub(super) fn step_peer(&mut self, message: Message) -> raft::Result<()> {
        if message.get_msg_type() == MessageType::MsgTimeoutNow && self.installing() {
            tracing::info!(
                from = message.from,
                "ignore a leadership transfer before a snapshot"
            );
            return Ok(());
        }
        self.raw.step(message)?;
        if let Err(error) = self.propose_term_start() {
            tracing::warn!(%error, "cannot propose the term-start entries");
        }
        Ok(())
    }

    /// Send the heartbeats and heartbeat responses that Raft has queued, ahead of its next
    /// Ready. They acknowledge no entry and no vote, so they need no log write, as in etcd's Raft.
    /// In a Ready they would wait for room in the log queue, and a follower's responses also for
    /// the write. Then a disk write longer than the election timeout would step the leader down
    /// in its quorum check. A member whose log worker is stalled sends none: it cannot keep up,
    /// and each response would let the leader resend its probe. See `stall_limit`.
    pub(super) fn send_heartbeats(&mut self) {
        let mut messages = std::mem::take(&mut self.raw.raft.msgs);
        // While the owner takes no Ready, each heartbeat response queues the probe of its
        // follower again. A later probe with the same start holds the earlier one's entries and
        // a commit index at least as high, so only the last one stays.
        let mut probes = std::collections::HashSet::new();
        messages.reverse();
        messages.retain(|message| {
            message.get_msg_type() != MessageType::MsgAppend
                || probes.insert((message.to, message.term, message.index, message.log_term))
        });
        messages.reverse();
        let (beats, rest) = messages.into_iter().partition(|message| {
            matches!(
                message.get_msg_type(),
                MessageType::MsgHeartbeat | MessageType::MsgHeartbeatResponse
            )
        });
        self.raw.raft.msgs = rest;
        if !self.log_stalled() {
            self.send(beats);
        }
    }

    /// Return true when this member leads.
    pub(super) fn acts_as_leader(&mut self) -> bool {
        self.raw.raft.state == StateRole::Leader
    }
}
