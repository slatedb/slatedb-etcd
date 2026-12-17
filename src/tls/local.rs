//! Run the HTTP/2 streams of one connection inside that connection's task.
//!
//! hyper spawns one task for each HTTP/2 stream. All streams of a connection share one h2
//! state mutex. When runtime workers poll these tasks in parallel, they wait on that mutex.
//! In a macOS profile of one-member Range load at concurrency 32, 68% of busy thread samples
//! waited on or released that mutex. The etcd client uses one connection for each endpoint.
//!
//! `Local` gives hyper an executor that queues each stream future for the connection task.
//! That task polls the connection and its streams in turn, so the mutex has no contention.
//! Ready streams run before the connection is polled again, so their replies share a flush.
//! Request work that waits for Raft or a read job still runs in other tasks.
//!
//! One poll of the task is a turn: it polls the streams and the connection again while they
//! wake each other, and flushes the connection's writes once at the end (`coalesce::Turn`).
//! A wake from inside the turn is not passed to the runtime. Before turns, each request
//! woke the task from inside its own poll at least once: the connection when it read the
//! DATA, `FuturesUnordered` when it had polled all of its streams, and the stream when it
//! wrote the reply. Tokio queues a task that wakes itself as a yield, behind other tasks, and
//! wakes an idle worker to steal it.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use futures::stream::{FuturesUnordered, StreamExt};
use futures::task::AtomicWaker;
use tokio::sync::mpsc;

use super::coalesce::Turn;

type Task = Pin<Box<dyn Future<Output = ()> + Send>>;

/// An executor that sends stream futures to their connection task.
#[derive(Clone)]
pub(crate) struct Local {
    tasks: mpsc::UnboundedSender<Task>,
}

impl<F> hyper::rt::Executor<F> for Local
where
    F: Future<Output = ()> + Send + 'static,
{
    fn execute(&self, future: F) {
        // A failed send means that the connection task stopped. The stream stops with it.
        let _ = self.tasks.send(Box::pin(future));
    }
}

/// Create an executor and the receiver that `drive` polls.
pub(crate) fn executor() -> (Local, mpsc::UnboundedReceiver<Task>) {
    let (tasks, receiver) = mpsc::unbounded_channel();
    (Local { tasks }, receiver)
}

/// The most rounds of one turn, so a connection that keeps waking itself still lets other
/// tasks run. Tokio's task budget ends a turn sooner when the I/O has used it.
const MAX_ROUNDS: u32 = 16;

/// Set while a turn polls.
const POLLING: u8 = 1;
/// Set by a wake since the turn last looked.
const WOKEN: u8 = 2;

/// The waker that the connection and its streams see. A wake during a turn makes the turn poll
/// again. Any other wake goes to the task.
#[derive(Default)]
struct TurnWaker {
    state: AtomicU8,
    task: AtomicWaker,
}

impl Wake for TurnWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if self.state.fetch_or(WOKEN, Ordering::AcqRel) & POLLING == 0 {
            self.task.wake();
        }
    }
}

/// Poll `connection` and the streams that it starts until all of them complete. `turn` must be
/// the one of the connection's `Coalesce`.
pub(crate) async fn drive<C: Future>(
    connection: C,
    mut receiver: mpsc::UnboundedReceiver<Task>,
    turn: Arc<Turn>,
) -> C::Output {
    let wakes = Arc::new(TurnWaker::default());
    let waker = Waker::from(wakes.clone());
    let mut streams = FuturesUnordered::new();
    tokio::pin!(connection);
    let output = std::future::poll_fn(|cx| {
        wakes.task.register(cx.waker());
        wakes.state.store(POLLING, Ordering::Release);
        let mut inner = Context::from_waker(&waker);
        turn.open();
        let mut rounds = 0;
        loop {
            while let Poll::Ready(Some(task)) = receiver.poll_recv(&mut inner) {
                streams.push(task);
            }
            while let Poll::Ready(Some(())) = streams.poll_next_unpin(&mut inner) {}
            if let Poll::Ready(output) = connection.as_mut().poll(&mut inner) {
                turn.close();
                return Poll::Ready(output);
            }
            rounds += 1;
            let woken = wakes.state.swap(POLLING, Ordering::AcqRel) & WOKEN != 0;
            if woken && rounds < MAX_ROUNDS && tokio::task::coop::has_budget_remaining() {
                continue;
            }
            // The end of the turn: send the writes that it held.
            if turn.close() {
                if let Poll::Ready(output) = connection.as_mut().poll(&mut inner) {
                    return Poll::Ready(output);
                }
            }
            // A turn that ends while work is left yields to the runtime.
            if wakes.state.swap(0, Ordering::AcqRel) & WOKEN != 0 || woken {
                cx.waker().wake_by_ref();
            }
            return Poll::Pending;
        }
    })
    .await;
    // hyper can still own a stream after the connection future returns. The connection no
    // longer writes, so nothing is held from here.
    receiver.close();
    while let Some(task) = receiver.recv().await {
        streams.push(task);
    }
    while streams.next().await.is_some() {}
    output
}

#[cfg(test)]
mod tests {
    use super::super::coalesce::Coalesce;
    use super::*;
    use hyper::rt::Executor;
    use std::sync::Mutex;
    use tokio::io::AsyncWrite;

    /// Records each write that reaches the socket.
    #[derive(Clone, Default)]
    struct Recording(Arc<Mutex<Vec<Vec<u8>>>>);

    impl AsyncWrite for Recording {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            self.0.lock().unwrap().push(buf.to_vec());
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    /// A connection that behaves like h2's: it answers a PING at once when it reads a request,
    /// hands the request to its stream, writes the stream's reply, and flushes at the end of
    /// every poll. It ends when `done` fires.
    fn connection(
        socket: Recording,
        turn: Arc<Turn>,
        reply: bool,
        mut done: tokio::sync::oneshot::Receiver<()>,
    ) -> (
        Local,
        mpsc::UnboundedReceiver<Task>,
        impl Future<Output = ()>,
    ) {
        let (local, receiver) = executor();
        let (request_tx, request_rx) = tokio::sync::oneshot::channel::<()>();
        let (reply_tx, mut reply_rx) = mpsc::unbounded_channel::<&'static [u8]>();
        local.execute(async move {
            if request_rx.await.is_ok() && reply {
                let _ = reply_tx.send(b"reply");
            }
        });
        let mut io = Coalesce::new(socket, turn);
        let mut request = Some(request_tx);
        let connection = std::future::poll_fn(move |cx| {
            if let Some(request) = request.take() {
                assert!(Pin::new(&mut io).poll_write(cx, b"ack").is_ready());
                let _ = request.send(());
            }
            if let Poll::Ready(Some(bytes)) = reply_rx.poll_recv(cx) {
                assert!(Pin::new(&mut io).poll_write(cx, bytes).is_ready());
            }
            assert!(Pin::new(&mut io).poll_flush(cx).is_ready());
            Pin::new(&mut done).poll(cx).map(|_| ())
        });
        (local, receiver, connection)
    }

    async fn writes_after_one_turn(reply: bool) -> Vec<Vec<u8>> {
        let socket = Recording::default();
        let turn = Arc::new(Turn::default());
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let (local, receiver, connection) =
            connection(socket.clone(), turn.clone(), reply, done_rx);
        let driver = tokio::spawn(drive(connection, receiver, turn));
        drop(local);
        while socket.0.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        // Later turns would show up as more writes.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        done_tx.send(()).unwrap();
        driver.await.unwrap();
        let writes = socket.0.lock().unwrap().clone();
        writes
    }

    #[tokio::test]
    async fn a_reply_leaves_in_the_write_of_the_ack_before_it() {
        assert_eq!(
            writes_after_one_turn(true).await,
            vec![b"ackreply".to_vec()]
        );
    }

    #[tokio::test]
    async fn held_bytes_leave_at_the_end_of_the_turn_without_a_reply() {
        assert_eq!(writes_after_one_turn(false).await, vec![b"ack".to_vec()]);
    }

    #[tokio::test]
    async fn streams_finish_before_and_after_the_connection() {
        let (local, receiver) = executor();
        let (early_tx, early_rx) = tokio::sync::oneshot::channel();
        let (late_tx, late_rx) = tokio::sync::oneshot::channel::<()>();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        local.execute(async move {
            let _ = early_tx.send(());
        });
        local.execute(async move {
            let _ = late_rx.await;
            let _ = done_tx.send(());
        });
        let connection = async move {
            early_rx.await.unwrap();
            drop(local);
            7
        };
        let driver = tokio::spawn(drive(connection, receiver, Arc::default()));
        tokio::task::yield_now().await;
        assert!(!driver.is_finished());
        late_tx.send(()).unwrap();
        assert_eq!(driver.await.unwrap(), 7);
        done_rx.await.unwrap();
    }
}
