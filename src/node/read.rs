use super::*;
pub(super) mod executor;
#[cfg(test)]
pub(super) mod fault_tests;
pub(super) mod peer;
pub(super) mod table;

impl Node {
    pub(super) fn wait_revision(&mut self, revision: i64, response: Response) {
        self.reads.wait_revision(
            revision,
            response,
            self.state.revision,
            self.raw.raft.leader_id,
        );
    }

    pub(super) fn finish_revision_waiters(&mut self) {
        self.reads
            .finish_revision_waiters(self.state.revision, self.raw.raft.leader_id);
    }

    #[cfg(test)]
    pub(super) fn linear_read(&mut self, request: RequestOp, response: Response) {
        self.linear_read_auth(request, None, response);
    }

    pub(super) fn linear_read_auth(
        &mut self,
        request: RequestOp,
        credentials: Option<crate::auth::Credentials>,
        response: impl Into<ClientResponse>,
    ) {
        let response = response.into();
        if !crate::mvcc::read_only(&request, false) {
            response.error(self.error("read index request contains a write"));
        } else if self.raw.raft.leader_id == 0 {
            response.error(self.error("not leader"));
        } else {
            self.reads.add(
                request,
                credentials,
                response,
                self.raw.raft.term,
                self.raw.raft.leader_id,
                self.raw.raft.state,
            );
        }
    }

    pub(super) fn issue_reads(&mut self) {
        let leads = self.raw.raft.state == StateRole::Leader;
        // Freeze the batch before asking the quorum. Later requests need a new proof.
        if let Some(context) = self.reads.issue() {
            if leads {
                self.peer_reads.board(context);
            }
            self.raw.read_index(self.reads.context(context));
        } else if leads && self.peer_reads.has_waiting() && !self.peer_reads.in_flight() {
            // Forwarded requests without a local read start a round of their own.
            if let Some(round) = self.reads.next_id() {
                self.peer_reads.board(round);
                self.raw.read_index(self.reads.context(round));
            }
        }
    }

    pub(super) fn retry_reads(&mut self) {
        self.expire_reads();
        // A round that carries both local and forwarded requests is asked once.
        let mut retry = self.reads.retry();
        retry.extend(self.peer_reads.tick());
        for context in retry {
            self.raw.read_index(self.reads.context(context));
        }
        self.retry_renewals();
    }

    /// Hold a ReadIndex request that a member forwarded to this leader for the next round, see
    /// `read::peer`. Return false if raft-rs must answer it.
    pub(super) fn hold_peer_read(&mut self, message: &Message) -> bool {
        let raft = &self.raw.raft;
        message.get_msg_type() == MessageType::MsgReadIndex
            && raft.state == StateRole::Leader
            && message.from != 0
            && message.from != raft.id
            && message.entries.len() == 1
            && !raft.prs().is_singleton()
            && self
                .peer_reads
                .add(message.from, message.entries[0].data.to_vec(), raft.term)
    }

    /// Answer the forwarded requests of the rounds in `reads` when the leader takes their proof
    /// from Ready. `confirm_reads` later finds nothing left for them.
    pub(super) fn answer_peer_rounds(&mut self, reads: &[raft::ReadState]) {
        for state in reads {
            if let Some(id) = self.reads.context_id(state.request_ctx.as_ref()) {
                self.answer_peer_reads(id, state.index);
            }
        }
    }

    pub(super) fn confirm_reads(&mut self, reads: Vec<raft::ReadState>) {
        for state in reads {
            let Some(id) = self.reads.context_id(state.request_ctx.as_ref()) else {
                continue;
            };
            self.confirm_renewal(id, state.index);
            let raft = &self.raw.raft;
            self.reads
                .confirm(id, state.index, raft.term, raft.leader_id, raft.state);
            self.answer_peer_reads(id, state.index);
        }
        self.fence_reads();
    }

    /// The round `round` proved the leadership at `index`. Answer the forwarded requests that it
    /// carried, as raft-rs answers a request after its own round. The replies need no durable
    /// state, so they leave at once: a confirmation can arrive after this turn took its Ready.
    fn answer_peer_reads(&mut self, round: u64, index: u64) {
        let raft = &self.raw.raft;
        if raft.state != StateRole::Leader {
            return;
        }
        let (id, term) = (raft.id, raft.term);
        let replies: Vec<Message> = self
            .peer_reads
            .confirm(round, term)
            .into_iter()
            .map(|read| {
                let mut reply = Message::default();
                reply.set_msg_type(MessageType::MsgReadIndexResp);
                reply.from = id;
                reply.to = read.from;
                reply.term = term;
                reply.index = index;
                reply.entries = vec![raft::eraftpb::Entry {
                    data: read.context,
                    ..Default::default()
                }];
                reply
            })
            .collect();
        if !replies.is_empty() {
            self.send(replies);
        }
    }

    pub(super) fn schedule_reads(&mut self) {
        if !self.early_puts.unblock_reads(self.state.applied) {
            return;
        }
        self.reads.queue_confirmed(self.state.applied);
        while self.read_executor.has_capacity() {
            let Some(queries) = self.reads.next_batch(&self.read_executor) else {
                break;
            };
            self.read_executor.submit(self.state.read.clone(), queries);
        }
    }

    /// Answer a read executor result. The header takes the current term, as etcd fills it
    /// after Range returns. The revision stays that of the pinned view.
    pub(super) fn complete_read(&mut self, mut output: Output) -> Result<()> {
        self.expire_reads();
        fill_headers(&mut output, self.header());
        self.finish_output(output)
    }

    /// Run the next manual read job, with the live callers of the read table.
    #[cfg(test)]
    pub(super) async fn step_read(&mut self) -> Result<Option<Output>> {
        let reads = &self.reads;
        self.read_executor.step(|query| reads.live(query)).await
    }

    pub(super) fn expire_reads(&mut self) {
        let raft = &self.raw.raft;
        self.peer_reads
            .expire(raft.term, raft.state == StateRole::Leader);
        let failed = self.reads.expire(raft.term, raft.leader_id, raft.state);
        if failed > 0 {
            self.metrics.failed_read_indexes.inc_by(failed as u64);
        }
    }
}

fn fill_headers(output: &mut Output, header: Header) {
    match output {
        Output::Reads(reads) => {
            for read in reads {
                fill_headers(read, header);
            }
        }
        Output::Read { outcome, .. }
        | Output::Linear { outcome, .. }
        | Output::SharedLinear(_, outcome) => header.outcome(outcome),
        _ => {}
    }
}
