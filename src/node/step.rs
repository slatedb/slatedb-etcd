//! The Raft tick and step of the node.

use super::*;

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
        self.raw.tick();
        self.propose_term_start()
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
        let beat = message.get_msg_type() == MessageType::MsgHeartbeat
            && message.term >= self.raw.raft.term;
        self.raw.step(message)?;
        if beat {
            self.hb_steps.push_back(std::time::Instant::now());
        }
        if let Err(error) = self.propose_term_start() {
            tracing::warn!(%error, "cannot propose the term-start entries");
        }
        Ok(())
    }

    /// Send the heartbeats and heartbeat responses that Raft has queued, ahead of its next
    /// Ready. They acknowledge no entry and no vote, so they need no log write, as in etcd's Raft.
    /// In a Ready they would wait for room in the log queue, and a follower's responses also for
    /// the write. Then a disk write longer than the election timeout would step the leader down
    /// in its quorum check.
    pub(super) fn send_heartbeats(&mut self) {
        let (beats, rest) = std::mem::take(&mut self.raw.raft.msgs)
            .into_iter()
            .partition(|message| {
                matches!(
                    message.get_msg_type(),
                    MessageType::MsgHeartbeat | MessageType::MsgHeartbeatResponse
                )
            });
        self.raw.raft.msgs = rest;
        self.send(beats);
    }

    /// Return true when this member leads.
    pub(super) fn acts_as_leader(&mut self) -> bool {
        self.raw.raft.state == StateRole::Leader
    }
}
