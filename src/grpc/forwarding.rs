//! Resolve current peer routes and fence local reads after forwarded writes.

use super::*;
use crate::lock::{Name, RwLock};
use crate::node::ForwardView;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::OnceCell;
use tonic::transport::Channel;

/// The header fields that a member fills from its own state, like etcd's header filler, when it
/// returns a reply that it forwarded.
#[derive(Clone, Copy, Debug)]
pub(super) struct LocalHeader {
    pub(super) revision: i64,
    pub(super) term: u64,
}

impl LocalHeader {
    /// Replace the revision and Raft term of a reply from another member.
    pub(super) fn fill(self, header: Option<&mut ResponseHeader>) {
        if let Some(header) = header {
            header.revision = self.revision;
            header.raft_term = self.term;
        }
    }
}

/// The cached client channel of one peer.
struct Peer {
    /// The route that the channel dials.
    address: String,
    channel: Channel,
    /// The channel failed. The next request dials the current route.
    failed: AtomicBool,
    /// A request timed out. The connection can be silent, as after a partition that sent no
    /// reset, so the next request dials again also on the same route.
    silent: AtomicBool,
}

/// The cached channel that one forwarded request uses. A failure of the request marks only this
/// channel, never a later channel of the same peer.
#[derive(Clone)]
pub(crate) struct PeerChannel(Arc<Peer>);

impl PeerChannel {
    pub(crate) fn channel(&self) -> Channel {
        self.0.channel.clone()
    }
}

impl std::fmt::Debug for PeerChannel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("PeerChannel").field(&self.0.address).finish()
    }
}

impl Peer {
    fn new(address: String, channel: Channel) -> Arc<Self> {
        Arc::new(Self {
            address,
            channel,
            failed: AtomicBool::new(false),
            silent: AtomicBool::new(false),
        })
    }
}

pub(super) struct Forwarding {
    view: OnceCell<ForwardView>,
    /// Like etcd, a changed peer URL applies when the connection fails. A cached channel can
    /// therefore use an older address than the current route.
    ///
    /// Each forwarded request reads this map. Only a new or changed channel writes it.
    channels: RwLock<BTreeMap<u64, Arc<Peer>>>,
    transport: crate::tls::Transport,
}

impl Forwarding {
    pub(super) fn new(
        peers: &BTreeMap<u64, String>,
        transport: crate::tls::Transport,
    ) -> anyhow::Result<Self> {
        let channels = peers
            .iter()
            .map(|(&id, url)| {
                Ok((
                    id,
                    Peer::new(crate::cluster::url(url), transport.channel(url)?),
                ))
            })
            .collect::<anyhow::Result<_>>()?;
        Ok(Self {
            view: OnceCell::new(),
            channels: RwLock::new(Name::ForwardChannels, channels),
            transport,
        })
    }

    /// The view of the node, once a request asked for it.
    pub(super) fn view(&self) -> Option<&ForwardView> {
        self.view.get()
    }

    /// The channel to peer `id` at its route in `routes`. A cached channel stays in use until
    /// it fails. Then the next request dials the current route.
    fn channel(&self, id: u64, routes: &BTreeMap<u64, String>) -> Result<PeerChannel, Status> {
        let cached = self.channels.read_sampled().get(&id).cloned();
        let Some(address) = routes.get(&id) else {
            if cached.is_some() {
                self.channels.write().remove(&id);
            }
            return Err(Status::unavailable("etcdserver: no leader"));
        };
        // A silent channel never comes back. So a request that clears `failed` on the same
        // route cannot hide a timeout.
        if let Some(peer) = cached
            .as_ref()
            .filter(|peer| !peer.silent.load(Ordering::Relaxed))
        {
            if !peer.failed.load(Ordering::Relaxed) {
                return Ok(PeerChannel(peer.clone()));
            }
            if peer.address == *address {
                peer.failed.store(false, Ordering::Relaxed);
                return Ok(PeerChannel(peer.clone()));
            }
        }
        // Build the channel outside the lock. This is endpoint setup, and with TLS a client
        // configuration. Requests to other peers do not wait for it.
        let channel = self
            .transport
            .channel(address)
            .map_err(|e| Status::internal(e.to_string()))?;
        let mut channels = self.channels.write();
        if let Some(current) = channels.get(&id) {
            // Another request replaced the same channel in the meantime. Keep its new channel.
            let replaced = cached.as_ref().is_none_or(|old| !Arc::ptr_eq(old, current));
            if replaced && current.address == *address && !current.silent.load(Ordering::Relaxed) {
                return Ok(PeerChannel(current.clone()));
            }
        }
        channels.retain(|peer, _| routes.contains_key(peer));
        let peer = Peer::new(address.clone(), channel);
        channels.insert(id, peer.clone());
        Ok(PeerChannel(peer))
    }

    /// Mark the channel that a request used as failed, and as `silent` after a timeout. A
    /// channel that a later request already replaced stays replaced, and its successor stays.
    fn fail(used: &PeerChannel, silent: bool) {
        used.0.silent.fetch_or(silent, Ordering::Relaxed);
        used.0.failed.store(true, Ordering::Relaxed);
    }
}

/// A current single-key Range that may read stale but applied state, like the owner's
/// point-read slot.
fn local_point_read(request: &RequestOp) -> bool {
    matches!(
        &request.request,
        Some(Op::RequestRange(range))
            if range.serializable && range.range_end.is_empty() && range.revision <= 0
    )
}

impl Service {
    /// Serve a serializable point read from the latest published applied view, as etcd reads
    /// its local backend. `None` sends the read through the Raft owner: no view is published
    /// (a prepared Put reply is ahead of the local apply, or the owner stopped), or too many
    /// local reads run.
    pub(super) async fn local_read(
        &self,
        request: &RequestOp,
        credentials: &crate::auth::Credentials,
    ) -> Result<Option<ResponseOp>, Status> {
        if !local_point_read(request) || self.events.is_closed() {
            return Ok(None);
        }
        let Some(local) = self.forward_view().await?.local_read() else {
            return Ok(None);
        };
        let Ok(_permit) = self.local_reads.try_acquire() else {
            return Ok(None);
        };
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            local.read(request, Some(credentials)),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("etcdserver: read execution timed out"))?
        .map_err(|e| Status::unavailable(format!("etcdserver: {e}")))?;
        outcome.result.map(Some).map_err(|e| e.status())
    }

    pub(super) fn cached_remote_leader(&self) -> Option<u64> {
        let leader = self.forwarding.view.get()?.leader();
        (leader != 0 && leader != self.member).then_some(leader)
    }

    pub(super) async fn forward_kv(
        &self,
        leader: u64,
        op: Op,
        credentials: &crate::auth::Credentials,
    ) -> Result<ResponseOp, Status> {
        let used = self.peer_channel(leader).await?;
        let mut client = KvClient::new(used.channel())
            .max_decoding_message_size(super::MAX_RANGE_RESPONSE_BYTES);
        let response = self.forwarded(
            &used,
            async {
                Ok(match op {
                    Op::RequestRange(r) => Resp::ResponseRange(
                        client
                            .range(forward_auth(r, credentials))
                            .await?
                            .into_inner(),
                    ),
                    Op::RequestPut(r) => Resp::ResponsePut(
                        client.put(forward_auth(r, credentials)).await?.into_inner(),
                    ),
                    Op::RequestDeleteRange(r) => Resp::ResponseDeleteRange(
                        client
                            .delete_range(forward_auth(r, credentials))
                            .await?
                            .into_inner(),
                    ),
                    Op::RequestTxn(r) => Resp::ResponseTxn(
                        client.txn(forward_auth(r, credentials)).await?.into_inner(),
                    ),
                })
            }
            .await,
        )?;
        let mut response = ResponseOp {
            response: Some(response),
        };
        let revision = mvcc::response_header(&mut response)
            .ok_or_else(|| Status::internal("forwarded KV response has no header"))?
            .revision;
        // The leader already confirmed this result. Only local MVCC progress is missing.
        self.wait_revision(revision).await?;
        if let Some(header) = mvcc::response_header(&mut response) {
            header.member_id = self.member;
        }
        Ok(response)
    }

    /// This member's applied revision and Raft term, for the header of a forwarded reply.
    pub(super) async fn local_header(&self) -> Result<LocalHeader, Status> {
        let view = self.forward_view().await?;
        Ok(LocalHeader {
            revision: view.revision(),
            term: view.term(),
        })
    }

    pub(super) async fn forward_view(&self) -> Result<&ForwardView, Status> {
        let unavailable = || Status::unavailable("etcdserver: node unavailable");
        if self.events.is_closed() {
            return Err(unavailable());
        }
        self.forwarding
            .view
            .get_or_try_init(|| async {
                let (tx, rx) = oneshot::channel();
                self.events
                    .send(Event::SubscribeForwarding(tx))
                    .await
                    .map_err(|_| unavailable())?;
                rx.await.map_err(|_| unavailable())
            })
            .await
    }

    pub(crate) async fn peer_channel(&self, id: u64) -> Result<PeerChannel, Status> {
        let view = self.forward_view().await?;
        let routes = view.peers.borrow().clone();
        self.forwarding.channel(id, &routes)
    }

    /// Record the result of a forwarded call. A connection failure makes the next call dial the
    /// current route of that peer. A Tonic channel dials again by itself after a connection
    /// error. A timeout of the channel, which Tonic reports as `Cancelled`, closes no connection.
    /// So the next call dials again also on the same route.
    pub(crate) fn forwarded<T>(
        &self,
        used: &PeerChannel,
        result: Result<T, Status>,
    ) -> Result<T, Status> {
        if let Err(status) = &result {
            match status.code() {
                tonic::Code::Unavailable => Forwarding::fail(used, false),
                tonic::Code::Cancelled => Forwarding::fail(used, true),
                _ => {}
            }
        }
        result
    }

    pub(super) async fn wait_compaction(&self, revision: i64) -> Result<(), Status> {
        let mut durable = self.forward_view().await?.compact.clone();
        tokio::time::timeout(
            Duration::from_secs(10),
            durable.wait_for(|r| *r >= revision),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("local compaction flush timed out"))?
        .map_err(|_| Status::unavailable("etcdserver: node unavailable"))?;
        Ok(())
    }

    pub(crate) async fn wait_revision(&self, revision: i64) -> Result<(), Status> {
        let view = self.forward_view().await?;
        if view.applied(revision) {
            return Ok(());
        }
        let _permit = self.revision_admission.acquire().await?;
        if view.applied(revision) {
            return Ok(());
        }
        let (tx, rx) = oneshot::channel();
        self.submit(Event::WaitRevision(revision, tx))?;
        let timed_out = "etcdserver: local apply timed out";
        wait_reply(rx, Duration::from_secs(10), timed_out)
            .await?
            .map_err(|e| Status::unavailable(e.error))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A forwarded reply keeps the leader's answer but never its revision or term: a term change
    /// during forwarding must not mix the leader's later term with this member's revision.
    #[test]
    fn a_forwarded_reply_takes_the_local_revision_and_term() {
        let mut reply = LeaseKeepAliveResponse {
            header: Some(ResponseHeader {
                cluster_id: 11,
                member_id: 2,
                revision: 900,
                raft_term: 9,
            }),
            id: 5,
            ttl: 60,
        };
        LocalHeader {
            revision: 700,
            term: 8,
        }
        .fill(reply.header.as_mut());
        let header = reply.header.unwrap();
        assert_eq!((header.revision, header.raft_term), (700, 8));
        assert_eq!((header.cluster_id, reply.id, reply.ttl), (11, 5, 60));
        LocalHeader {
            revision: 1,
            term: 1,
        }
        .fill(None);
    }

    /// A cached channel stays in use after a route change until it fails. A failure then dials
    /// the new route once, and a failure on an unchanged route keeps the channel. A timeout dials
    /// again also on an unchanged route.
    #[tokio::test]
    async fn a_failed_channel_dials_only_a_changed_route() {
        let old = BTreeMap::from([(2, "http://127.0.0.1:2380".to_owned())]);
        let new = BTreeMap::from([(2, "http://127.0.0.1:2381".to_owned())]);
        let forwarding = Forwarding::new(&old, crate::tls::Transport::default()).unwrap();
        let cached = || forwarding.channels.read().get(&2).cloned().unwrap();
        let first = cached();
        forwarding.channel(2, &old).unwrap();
        forwarding.channel(2, &new).unwrap();
        assert!(Arc::ptr_eq(&cached(), &first), "a working channel stays");

        Forwarding::fail(&PeerChannel(cached()), false);
        forwarding.channel(2, &new).unwrap();
        let second = cached();
        assert!(!Arc::ptr_eq(&second, &first));
        assert_eq!(second.address, "http://127.0.0.1:2381");
        assert!(!second.failed.load(Ordering::Relaxed));

        Forwarding::fail(&PeerChannel(cached()), false);
        forwarding.channel(2, &new).unwrap();
        assert!(
            Arc::ptr_eq(&cached(), &second),
            "the same route keeps its channel"
        );
        assert!(!second.failed.load(Ordering::Relaxed));

        Forwarding::fail(&PeerChannel(cached()), true);
        forwarding.channel(2, &new).unwrap();
        let third = cached();
        assert!(!Arc::ptr_eq(&third, &second), "a timeout dials again");
        assert_eq!(third.address, "http://127.0.0.1:2381");
        assert!(!third.failed.load(Ordering::Relaxed) && !third.silent.load(Ordering::Relaxed));

        let code = |result: Result<PeerChannel, Status>| result.unwrap_err().code();
        assert_eq!(
            code(forwarding.channel(2, &BTreeMap::new())),
            tonic::Code::Unavailable
        );
        assert!(forwarding.channels.read().is_empty());
        forwarding.channel(2, &new).unwrap();
        assert_eq!(cached().address, "http://127.0.0.1:2381");
    }
    /// Two requests use channel A. The first times out, and the next request replaces A with B.
    /// The late timeout of the second request marks only A. B stays, with no other dial. A
    /// request that clears `failed` on the same route does not hide a timeout.
    #[tokio::test]
    async fn a_late_timeout_of_a_replaced_channel_keeps_its_successor() {
        let routes = BTreeMap::from([(2, "http://127.0.0.1:2380".to_owned())]);
        let forwarding = Forwarding::new(&routes, crate::tls::Transport::default()).unwrap();
        let cached = || forwarding.channels.read().get(&2).cloned().unwrap();
        let first = forwarding.channel(2, &routes).unwrap();
        let second = forwarding.channel(2, &routes).unwrap();
        assert!(Arc::ptr_eq(&first.0, &second.0));

        Forwarding::fail(&first, true);
        let next = forwarding.channel(2, &routes).unwrap();
        assert!(!Arc::ptr_eq(&next.0, &first.0), "the timeout dials again");
        Forwarding::fail(&second, true);
        let later = forwarding.channel(2, &routes).unwrap();
        assert!(
            Arc::ptr_eq(&later.0, &next.0),
            "the late timeout dials again"
        );
        assert!(Arc::ptr_eq(&cached(), &next.0));
        assert!(!next.0.failed.load(Ordering::Relaxed) && !next.0.silent.load(Ordering::Relaxed));

        // A connection error and a timeout on the same channel: the timeout still dials again.
        Forwarding::fail(&later, true);
        Forwarding::fail(&later, false);
        assert!(!Arc::ptr_eq(
            &forwarding.channel(2, &routes).unwrap().0,
            &later.0
        ));
    }
}
