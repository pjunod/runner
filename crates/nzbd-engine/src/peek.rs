//! Single articles read for a release probe, over the download pool's own
//! connections.
//!
//! A provider account allows a fixed number of connections and the pool is
//! configured to use all of them, so a probe that opened its own would be
//! refused whenever anything was downloading. Instead it queues the few
//! articles it needs here, and the server's connection tasks read them
//! between batches, ahead of queued work.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nzbd_nntp::transport::{NntpConnection, TransportError};
use nzbd_probe::fetch::{read_article, ArticlePool, Failure, PooledRead, ReadResult};
use nzbd_types::{ServerDef, ServerId};
use tokio::sync::{oneshot, watch, Notify};

use crate::pool::{connect_and_auth, BudgetEnvelope, ConnCtx};

/// How long an article may wait for a download connection to take it. Past it
/// the probe treats the server as unreachable and asks the next tier. Once
/// taken, the connection's own timeouts apply.
const TAKE_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) struct Peek {
    message_id: String,
    taken: oneshot::Sender<()>,
    reply: oneshot::Sender<ReadResult>,
}

/// One server's waiting probe articles.
#[derive(Default)]
pub(crate) struct PeekQueue {
    waiting: Mutex<VecDeque<Peek>>,
    notify: Notify,
}

impl PeekQueue {
    fn push(&self, peek: Peek) {
        self.waiting.lock().unwrap().push_back(peek);
        self.notify.notify_one();
    }

    /// The next article somebody still waits for.
    pub(crate) fn pop(&self) -> Option<Peek> {
        let mut waiting = self.waiting.lock().unwrap();
        while let Some(peek) = waiting.pop_front() {
            if !peek.reply.is_closed() {
                return Some(peek);
            }
        }
        None
    }

    /// Wake another task when articles still wait: called by a task about to
    /// stop serving, which may have been the one woken for them.
    pub(crate) fn hand_on(&self) {
        if !self.waiting.lock().unwrap().is_empty() {
            self.notify.notify_one();
        }
    }

    /// Resolves when an article may be waiting; for tasks with no work.
    pub(crate) async fn arrived(&self) {
        self.notify.notified().await;
    }
}

/// The engine's side of [`ArticlePool`].
pub(crate) struct PeekPool {
    /// The servers the pool was started with: settings saved since may have
    /// renumbered them or changed their login until the restart.
    queues: HashMap<ServerId, (ServerDef, Arc<PeekQueue>)>,
    budgets: watch::Receiver<BudgetEnvelope>,
}

impl PeekPool {
    pub(crate) fn new(servers: &[ServerDef], budgets: watch::Receiver<BudgetEnvelope>) -> Self {
        PeekPool {
            queues: servers
                .iter()
                .filter(|s| s.active)
                .map(|s| (s.id, (s.clone(), Arc::default())))
                .collect(),
            budgets,
        }
    }

    pub(crate) fn queue(&self, server: ServerId) -> Arc<PeekQueue> {
        self.queues
            .get(&server)
            .map(|(_, queue)| queue.clone())
            .unwrap_or_default()
    }
}

impl ArticlePool for PeekPool {
    fn read(&self, server: &ServerDef, message_id: &str) -> Option<PooledRead> {
        let (running, queue) = self.queues.get(&server.id)?;
        if !same_account(running, server) {
            return None;
        }
        // A node with no allowance (a cluster member that is not downloading)
        // has every connection task parked: nobody would serve the queue.
        let allowance = self.budgets.borrow().allowances.get(&server.id).copied();
        if allowance.unwrap_or(0) == 0 {
            return None;
        }
        let (taken, taking) = oneshot::channel();
        let (reply, answer) = oneshot::channel();
        queue.push(Peek {
            message_id: message_id.to_owned(),
            taken,
            reply,
        });
        Some(Box::pin(async move {
            if tokio::time::timeout(TAKE_TIMEOUT, taking).await.is_err() {
                return Err(Failure::Connection(TransportError::Timeout(
                    "wait for a download connection",
                )));
            }
            answer
                .await
                .unwrap_or(Err(Failure::Connection(TransportError::Closed)))
        }))
    }
}

/// Whether two definitions reach the same server with the same login.
fn same_account(a: &ServerDef, b: &ServerDef) -> bool {
    a.host == b.host
        && a.port == b.port
        && a.tls == b.tls
        && a.username == b.username
        && a.password == b.password
}

/// Read one article on a connection task's socket, opening it if the task has
/// none. Returns the socket when it is still usable.
pub(crate) async fn serve(
    conn: Option<NntpConnection>,
    peek: Peek,
    ctx: &ConnCtx,
) -> Option<NntpConnection> {
    let _ = peek.taken.send(());
    let reused = conn.is_some();
    let (mut conn, mut result) = attempt(conn, &peek.message_id, ctx).await;
    // An idle socket may have been closed by the provider since its last
    // batch. That says nothing about the server, so ask once more afresh.
    if reused
        && matches!(&result, Err(Failure::Connection(e)) if !matches!(e, TransportError::Timeout(_)))
    {
        (conn, result) = attempt(None, &peek.message_id, ctx).await;
    }
    let _ = peek.reply.send(result);
    conn
}

async fn attempt(
    conn: Option<NntpConnection>,
    message_id: &str,
    ctx: &ConnCtx,
) -> (Option<NntpConnection>, ReadResult) {
    let mut conn = match conn {
        Some(c) => c,
        None => match connect_and_auth(ctx).await {
            Ok(c) => c,
            Err(e) => return (None, Err(Failure::Connection(e))),
        },
    };
    let result = read_article(&mut conn, message_id).await;
    let usable = !matches!(result, Err(Failure::Connection(_)));
    (usable.then_some(conn), result)
}
