//! A TCP proxy for tests that can stop forwarding in both directions without closing a socket,
//! like a network partition that drops every packet and sends no reset.
//!
//! The proxy keeps the bytes that it does not forward, as TCP keeps unacknowledged data. After
//! the heal, a connection that the partition cut resumes after a wait as long as the cut. This
//! models TCP retransmission backoff: the retransmission timeout doubles while the peer is
//! silent, so the next try after a heal comes about as late as the silence lasted. A connection
//! opened after the heal forwards at once.
//!
//! The proxy can also pace each direction of each connection, like a slow link that drops no
//! packet.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::Instant;

/// When the partition started and when it healed.
#[derive(Clone, Copy, Default)]
struct Partition {
    down: Option<Instant>,
    up: Option<Instant>,
}

pub(super) struct Proxy {
    /// The address that the proxy listens on.
    pub address: String,
    partition: watch::Sender<Partition>,
    accepted: Arc<AtomicUsize>,
    /// The pace of each direction of each connection in bytes per second, or zero for none.
    rate: Arc<AtomicU64>,
    task: tokio::task::JoinHandle<()>,
}

impl Proxy {
    /// Forward each connection to `target`.
    pub async fn start(target: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (partition, link) = watch::channel(Partition::default());
        let accepted = Arc::new(AtomicUsize::new(0));
        let count = accepted.clone();
        let rate = Arc::new(AtomicU64::new(0));
        let pace = rate.clone();
        let task = tokio::spawn(async move {
            // The connections end with the accept loop.
            let mut connections = tokio::task::JoinSet::new();
            while let Ok((client, _)) = listener.accept().await {
                count.fetch_add(1, Ordering::Relaxed);
                let (link, target, rate) = (link.clone(), target.clone(), pace.clone());
                connections.spawn(async move {
                    let opened = Instant::now();
                    let Ok(server) = TcpStream::connect(&target).await else {
                        return;
                    };
                    let (client_read, client_write) = client.into_split();
                    let (server_read, server_write) = server.into_split();
                    tokio::join!(
                        pipe(
                            client_read,
                            server_write,
                            link.clone(),
                            opened,
                            rate.clone()
                        ),
                        pipe(server_read, client_write, link, opened, rate),
                    );
                });
            }
        });
        Self {
            address,
            partition,
            accepted,
            rate,
            task,
        }
    }

    /// Stop forwarding on all connections, also on new ones.
    pub fn partition(&self) {
        self.partition.send_replace(Partition {
            down: Some(Instant::now()),
            up: None,
        });
    }

    /// End the partition.
    pub fn heal(&self) {
        self.partition
            .send_modify(|partition| partition.up = Some(Instant::now()));
    }

    /// Pace each direction of each connection to `rate` bytes per second, or remove the pace.
    pub fn pace(&self, rate: Option<u64>) {
        self.rate.store(rate.unwrap_or(0), Ordering::Relaxed);
    }

    /// The number of connections that the proxy accepted.
    pub fn accepted(&self) -> usize {
        self.accepted.load(Ordering::Relaxed)
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Copy bytes from `from` to `to` while `link` lets them pass, at the pace in `rate`.
async fn pipe(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    mut link: watch::Receiver<Partition>,
    opened: Instant,
    rate: Arc<AtomicU64>,
) {
    let mut buffer = vec![0; 64 * 1024];
    // The pace counts from the start of a burst, so a late wake-up does not slow the later
    // bytes. An idle pipe starts a new burst and earns no credit.
    let (mut start, mut sent) = (Instant::now(), 0_u64);
    let due = |sent: u64, rate: u64| Duration::from_micros(sent * 1_000_000 / rate);
    loop {
        // A paced pipe reads at most 1/16 s of bytes at a time.
        let limit = match rate.load(Ordering::Relaxed) {
            0 => buffer.len(),
            rate => (rate as usize / 16).clamp(1, buffer.len()),
        };
        let read = from.read(&mut buffer[..limit]).await.unwrap_or(0);
        pass(&mut link, opened).await;
        let rate = rate.load(Ordering::Relaxed);
        if rate > 0 {
            let now = Instant::now();
            if start + due(sent, rate) < now {
                (start, sent) = (now, 0);
            }
            sent += read as u64;
            tokio::time::sleep_until(start + due(sent, rate)).await;
        }
        if read == 0 || to.write_all(&buffer[..read]).await.is_err() {
            break;
        }
    }
    let _ = to.shutdown().await;
}

/// Wait until `link` lets the bytes of a connection opened at `opened` pass.
async fn pass(link: &mut watch::Receiver<Partition>, opened: Instant) {
    loop {
        let partition = *link.borrow_and_update();
        match (partition.down, partition.up) {
            (None, _) => return,
            (Some(_), None) => {
                if link.changed().await.is_err() {
                    return;
                }
            }
            (Some(_), Some(up)) if opened >= up => return,
            (Some(down), Some(up)) => {
                let cut = down.max(opened);
                tokio::time::sleep_until(up + (up - cut)).await;
                return;
            }
        }
    }
}
