//! The observer task: a read replica outside the Raft configuration.
//!
//! An observer runs a normal node, but no member sends it Raft messages: the leader keeps no
//! progress for it (see `cluster::Store::observers`). This task feeds its Raft instead:
//!
//! - **Bootstrap.** It asks the upstream member for its snapshot record
//!   (`/raft/observer-record`), opens the named checkpoint, and steps the record into Raft as a
//!   `MsgSnapshot` from the leader. The record's configuration gets this observer as a learner,
//!   in the local copy only, so raft-rs accepts the snapshot; a learner never campaigns.
//! - **Tail.** It asks the upstream for the committed entries above its last index
//!   (`/raft/tail`) and steps them as a `MsgAppend` from the leader, with `commit` at the last
//!   one. They are committed on the upstream, so they are the leader's entries at those indexes.
//!   When the upstream no longer holds them, it bootstraps again from a newer record.
//! - **ReadIndex.** The node sends no Raft message (`Node::send`), except that it hands each
//!   `MsgReadIndex` to this task. The task posts it to the leader (`/raft/read-index`), which
//!   answers after a Safe ReadIndex round that started after the request arrived, and steps the
//!   reply into Raft. The node then serves the read once it applied that index, as on a learner.
//!
//! The observer never writes Raft messages to members, never votes, and never counts toward a
//! quorum. Its log holds only committed entries.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use prost::Message as _;
use raft::eraftpb::{Message, MessageType};
use tokio::sync::{mpsc, oneshot, watch};

use std::sync::atomic::Ordering::Relaxed;

use crate::node::{Event, ObserverPosition};

/// The peer route of the snapshot record that an observer starts from.
pub(crate) const RECORD_ROUTE: &str = "/raft/observer-record";
/// The header in which an observer names its ID. A member serves its tail and its record only
/// to the observers of its applied membership.
pub(crate) const OBSERVER_HEADER: &str = "x-observer-id";
/// The peer route of an observer ReadIndex request on the leader.
pub(crate) const READ_INDEX_ROUTE: &str = "/raft/read-index";
/// The wait after a failed request.
const BACKOFF: Duration = Duration::from_millis(200);
/// The longest wait for a reply. A tail request itself waits up to a second for new entries.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// Empty tail replies in a row after which the observer also tries the next upstream: one that
/// is cut off from the cluster serves nothing but answers.
const EMPTY_TAILS: u32 = 10;

pub(crate) struct Observer {
    pub id: u64,
    /// The peer URLs of the members to follow. The observer follows one and moves to the next
    /// after a failed request.
    pub upstreams: Vec<String>,
    /// The node's peer event queue.
    pub events: mpsc::Sender<Event>,
    pub shared: Arc<crate::state::shared::Source>,
    pub transport: crate::tls::Transport,
    pub identity: crate::peer::Identity,
    /// The index in `upstreams` of the member it follows now.
    pub current: std::sync::atomic::AtomicUsize,
    /// The highest index that a leader's ReadIndex reply named. An upstream that serves nothing
    /// while a read waits for an index above the observer's log is behind (it can be cut off
    /// from the cluster), so the observer moves to the next one.
    pub wanted: std::sync::atomic::AtomicU64,
    /// Empty tail replies in a row from the current upstream.
    pub empty: std::sync::atomic::AtomicU32,
    /// The most charged entry bytes in one tail reply: a part of the node's pending log quota,
    /// so one reply always fits it.
    pub max_tail_bytes: usize,
    /// Tests: while set, the observer does not tail, so it falls behind.
    #[cfg(test)]
    pub paused: Arc<std::sync::atomic::AtomicBool>,
    /// Tests: set by the observer while paused, with no tail request outstanding.
    #[cfg(test)]
    pub pause_seen: Arc<std::sync::atomic::AtomicBool>,
}

impl Observer {
    /// Follow the upstream until `stop`. `reads` carries the node's ReadIndex requests.
    pub(crate) async fn run(
        self,
        reads: mpsc::UnboundedReceiver<Message>,
        mut stop: watch::Receiver<bool>,
    ) -> Result<()> {
        let this = Arc::new(self);
        let reading = tokio::spawn(this.clone().read_indexes(reads));
        loop {
            tokio::select! {
                _ = stop.changed() => break,
                result = this.follow_once() => {
                    if let Err(error) = result {
                        if error.is::<Fatal>() {
                            reading.abort();
                            return Err(error);
                        }
                        tracing::debug!(%error, upstream = this.upstream(), "observer tail");
                        this.current.fetch_add(1, Relaxed);
                        this.empty.store(0, Relaxed);
                        tokio::time::sleep(BACKOFF).await;
                    }
                }
            }
        }
        reading.abort();
        Ok(())
    }

    /// One tail request, or a bootstrap when the observer has no log or the upstream no longer
    /// holds the next entry.
    async fn follow_once(&self) -> Result<()> {
        #[cfg(test)]
        if self.paused.load(std::sync::atomic::Ordering::Relaxed) {
            // Requests run one at a time, so none is outstanding here.
            self.pause_seen.store(true, Relaxed);
            tokio::time::sleep(Duration::from_millis(50)).await;
            return Ok(());
        }
        let position = self.position().await?;
        if position.last_index == 0 {
            return self.bootstrap(&position).await;
        }
        let from = position.last_index + 1;
        let url = format!(
            "{}{}?from={from}&max_bytes={}",
            crate::cluster::url(self.upstream()),
            crate::node::TAIL_ROUTE,
            self.max_tail_bytes
        );
        let response = self.get(&url).await?;
        if response.status() == reqwest::StatusCode::GONE {
            return self.bootstrap(&position).await;
        }
        let response = conflict(response, self.id).await?;
        let body = response.error_for_status()?.bytes().await?;
        let mut message = Message::decode(body)?;
        let Some(leader) = leader(&message, &position) else {
            bail!("the upstream knows no leader yet");
        };
        message.from = leader;
        message.to = self.id;
        message.term = message.term.max(position.term);
        message.index = position.last_index;
        if message.entries.is_empty() {
            if self.empty.fetch_add(1, Relaxed) + 1 >= EMPTY_TAILS
                || self.wanted.load(Relaxed) > position.last_index
            {
                bail!("the upstream serves nothing new");
            }
            if leader != position.leader || message.term > position.term {
                // A leader or term the local Raft does not know yet, as after a restart on an
                // idle cluster: an empty append teaches it. It commits nothing.
                message.log_term = position.last_term;
                message.commit = 0;
                self.step(message).await?;
            }
            return Ok(());
        }
        self.empty.store(0, Relaxed);
        // `log_term` is the upstream's term at our last index: Raft's prefix check compares it
        // with ours, so a log that differs from the committed log takes nothing.
        let last = message.entries.last().map_or(0, |entry| entry.index);
        if !self.step(message).await? {
            // The pending log is full while apply catches up: ask for the same page later.
            tokio::time::sleep(BACKOFF).await;
            return Ok(());
        }
        if self.position().await?.last_index < last {
            bail!("the upstream's log does not continue this log");
        }
        Ok(())
    }

    /// Install the upstream's snapshot record.
    async fn bootstrap(&self, position: &ObserverPosition) -> Result<()> {
        let url = format!("{}{RECORD_ROUTE}", crate::cluster::url(self.upstream()));
        let response = self.get(&url).await?;
        let response = conflict(response, self.id).await?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            bail!("the upstream has no snapshot record yet");
        }
        let body = response.error_for_status()?.bytes().await?;
        let mut message = Message::decode(body)?;
        let Some(leader) = leader(&message, position) else {
            bail!("the upstream knows no leader yet");
        };
        let snapshot = message
            .snapshot
            .as_mut()
            .context("record without snapshot")?;
        let metadata = snapshot.metadata.get_or_insert_with(Default::default);
        if metadata.index <= position.last_index {
            // This upstream has no record newer than this log; another one may.
            bail!("the upstream has no newer record");
        }
        let conf = metadata.conf_state.get_or_insert_with(Default::default);
        let listed = [
            &conf.voters,
            &conf.learners,
            &conf.voters_outgoing,
            &conf.learners_next,
        ]
        .into_iter()
        .any(|ids| ids.contains(&self.id));
        if listed {
            return Err(Fatal(format!(
                "member {} is in the cluster's Raft configuration and cannot run as an observer",
                self.id
            ))
            .into());
        }
        // Only in this local copy: raft-rs takes a snapshot only for a member it lists.
        conf.learners.push(self.id);
        let view = crate::state::transfer::ViewDescriptor::decode(&snapshot.data)?
            .context("the record names no checkpoint")?;
        self.shared.receive(view.checkpoint()?).await?;
        message.from = leader;
        message.to = self.id;
        message.term = message.term.max(position.term).max(metadata.term);
        tracing::info!(
            index = metadata.index,
            "observer installs a snapshot record"
        );
        self.step(message).await?;
        Ok(())
    }

    /// Post each ReadIndex request of the node to the leader, and step the replies.
    async fn read_indexes(self: Arc<Self>, mut reads: mpsc::UnboundedReceiver<Message>) {
        while let Some(request) = reads.recv().await {
            let this = self.clone();
            tokio::spawn(async move {
                if let Err(error) = this.read_index(request).await {
                    // The node's read table asks again after two ticks. The leader that the
                    // upstream named may be cut off and still believe it leads, so follow the
                    // next upstream, which can name the current leader.
                    tracing::debug!(%error, upstream = this.upstream(), "observer ReadIndex");
                    this.current
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            });
        }
    }

    async fn read_index(&self, mut request: Message) -> Result<()> {
        let position = self.position().await?;
        let url = position
            .leader_url
            .clone()
            .context("the observer knows no leader")?;
        request.from = self.id;
        request.to = position.leader;
        let url = format!("{}{READ_INDEX_ROUTE}", crate::cluster::url(&url));
        let http = self.transport.http().await;
        let response = self
            .identity
            .headers(http.post(url))
            .timeout(REQUEST_TIMEOUT)
            .body(request.encode_to_vec())
            .send()
            .await?
            .error_for_status()?;
        let mut reply = Message::decode(response.bytes().await?)?;
        if reply.get_msg_type() != MessageType::MsgReadIndexResp {
            bail!("unexpected ReadIndex reply {:?}", reply.get_msg_type());
        }
        self.wanted
            .fetch_max(reply.index, std::sync::atomic::Ordering::Relaxed);
        // The reply only bounds the index that the read waits for, so the local term suffices.
        let position = self.position().await?;
        reply.from = position.leader;
        reply.to = self.id;
        reply.term = position.term;
        self.step(reply).await?;
        Ok(())
    }

    /// The peer URL of the member that the observer follows now.
    fn upstream(&self) -> &str {
        let n = self.current.load(std::sync::atomic::Ordering::Relaxed);
        &self.upstreams[n % self.upstreams.len()]
    }

    async fn position(&self) -> Result<ObserverPosition> {
        let (tx, rx) = oneshot::channel();
        self.events
            .send(Event::ObserverPosition(tx))
            .await
            .context("node stopped")?;
        Ok(rx.await?)
    }

    /// Step `message` into the node. Return false when the node refused it: before its first
    /// record, or while its pending log is full (apply lags).
    async fn step(&self, message: Message) -> Result<bool> {
        let (tx, rx) = oneshot::channel();
        self.events
            .send(Event::ObserverStep(message, tx))
            .await
            .context("node stopped")?;
        let reply = rx
            .await?
            .map_err(|error| anyhow::anyhow!("{}", error.error))?;
        Ok(reply["accepted"] == true)
    }

    async fn get(&self, url: &str) -> Result<reqwest::Response> {
        let http = self.transport.http().await;
        Ok(self
            .identity
            .headers(http.get(url))
            .header(OBSERVER_HEADER, self.id.to_string())
            .timeout(REQUEST_TIMEOUT)
            .send()
            .await?)
    }
}

/// An error that ends the observer, and with it the server.
#[derive(Debug)]
struct Fatal(String);

impl std::fmt::Display for Fatal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Fatal {}

/// A 409 reply: the upstream's membership has this ID in the Raft configuration, or removed
/// it. Either way this process must not run as an observer.
async fn conflict(response: reqwest::Response, id: u64) -> Result<reqwest::Response> {
    if response.status() != reqwest::StatusCode::CONFLICT {
        return Ok(response);
    }
    let reason = response.text().await.unwrap_or_default();
    Err(Fatal(format!("observer {id} stops: {reason}")).into())
}

/// The peer URLs of `--observe-from`: comma-separated, empty items dropped.
pub(crate) fn upstreams(list: &str) -> Vec<String> {
    list.split(',')
        .map(|url| url.trim().to_owned())
        .filter(|url| !url.is_empty())
        .collect()
}

/// The leader that a reply names, or the one the observer knows.
fn leader(message: &Message, position: &ObserverPosition) -> Option<u64> {
    [message.from, position.leader]
        .into_iter()
        .find(|&leader| leader != 0)
}
