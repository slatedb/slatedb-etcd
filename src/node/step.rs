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
        let before = (self.raw.raft.state == raft::StateRole::Leader).then(|| {
            self.raw
                .raft
                .prs()
                .iter()
                .map(|(id, pr)| {
                    format!(
                        "{id}:match={} next={} state={:?} active={} paused={} inflight_full={}",
                        pr.matched,
                        pr.next_idx,
                        pr.state,
                        pr.recent_active,
                        pr.is_paused(),
                        pr.ins.full()
                    )
                })
                .collect::<Vec<_>>()
        });
        self.raw.tick();
        if let Some(progress) = before {
            if self.raw.raft.state != raft::StateRole::Leader {
                tracing::info!(target: "s3r", ?progress, last = self.raw.raft.raft_log.last_index(),
                    "leader progress before the quorum check stepped it down");
            }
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
