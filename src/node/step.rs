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
        if let Some(tail) = &self.tail {
            tail.set_leader(self.raw.raft.leader_id, self.raw.raft.term);
        }
        if self.raw.raft.state != StateRole::Leader {
            // A former leader cannot prove these reads; the observers ask the new leader.
            self.observer_read_replies.clear();
        }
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
        self.check_observer(&self.state.members)
    }

    /// Stop an observer that `members` lists in the Raft configuration (a voter's or a
    /// learner's ID), or that it removed: it must not serve reads or Watch of a cluster it does
    /// not observe. Apply checks the membership of a completion before it publishes any of it.
    pub(super) fn check_observer(&self, members: &crate::cluster::Store) -> Result<()> {
        if !self.options.observer {
            return Ok(());
        }
        let id = self.options.id;
        ensure!(
            !members.members.contains_key(&id),
            "member {id} is in the cluster's Raft configuration and cannot run as an observer \
             (--observe-from)"
        );
        ensure!(
            !members.removed_observers.contains(&id),
            "observer {id} was removed from the cluster"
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

    /// Return true when this member leads.
    pub(super) fn acts_as_leader(&mut self) -> bool {
        self.raw.raft.state == StateRole::Leader
    }
}
