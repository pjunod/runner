//! Connection tasks (ARCHITECTURE.md §8.3): one tokio task per NNTP
//! connection, pull model. Each task asks the owner for up to
//! `pipeline_depth` leases, sends the BODY commands in one write, then
//! streams each response through the incremental yEnc decoder straight into
//! the file's writer channel. Idle connections are closed after the hold
//! time (task stays parked on the work-epoch watch at near-zero cost);
//! reconnect happens lazily when work arrives.

use crate::failover::AttemptOutcome;
use crate::owner::{EngineMsg, Lease};
use crate::peek::{self, PeekQueue};
use crate::rate::{RateLimiter, SpeedMeter};
use crate::writer::WriteCmd;
use nzbd_nntp::transport::{NntpConnection, TerminatorScanner, TlsClientConfig, TransportError};
use nzbd_nntp::Command;
use nzbd_types::{ServerDef, ServerId};
use nzbd_yenc::{Status, YencDecoder, YencError};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot, watch, Notify};
use tokio::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Default)]
pub(crate) struct BudgetEnvelope {
    pub generation: u64,
    pub allowances: HashMap<ServerId, u16>,
}

#[derive(Default)]
pub(crate) struct BudgetTracker {
    expected: usize,
    seen: Mutex<HashMap<u64, HashSet<(ServerId, u16)>>>,
    notify: Notify,
}

impl BudgetTracker {
    pub(crate) fn new(expected: usize) -> Self {
        Self {
            expected,
            ..Self::default()
        }
    }

    fn acknowledge(&self, generation: u64, server: ServerId, index: u16) {
        let mut seen = self.seen.lock().unwrap();
        seen.entry(generation).or_default().insert((server, index));
        seen.retain(|candidate, _| *candidate + 2 >= generation);
        drop(seen);
        self.notify.notify_waiters();
    }

    pub(crate) async fn wait_for(&self, generation: u64, timeout: Duration) -> bool {
        if self.expected == 0 {
            return true;
        }
        let wait = async {
            loop {
                if self
                    .seen
                    .lock()
                    .unwrap()
                    .get(&generation)
                    .is_some_and(|seen| seen.len() >= self.expected)
                {
                    return;
                }
                self.notify.notified().await;
            }
        };
        tokio::time::timeout(timeout, wait).await.is_ok()
    }
}

pub(crate) struct ConnCtx {
    pub server: ServerDef,
    /// This task's index within the server's pool — parked while the
    /// cluster connection budget (CLUSTERING.md §6.3) is below it.
    pub conn_index: u16,
    pub tls: Option<TlsClientConfig>,
    pub engine_tx: mpsc::Sender<EngineMsg>,
    pub epoch: watch::Receiver<u64>,
    pub budgets: watch::Receiver<BudgetEnvelope>,
    pub budget_tracker: Arc<BudgetTracker>,
    /// Articles release probes want from this server, read between batches.
    pub peeks: Arc<PeekQueue>,
    /// Shared by all of this server's connections.
    pub own_cuts: Arc<OwnCuts>,
    pub limiter: Arc<RateLimiter>,
    pub meter: Arc<SpeedMeter>,
    pub cancel: CancellationToken,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
    pub idle_hold: Duration,
}

/// AIMD pipeline-depth controller (phase 5 "per-provider adaptive
/// pipelining"): climb by one after a sustained run of clean articles,
/// halve on any connection-level failure. The configured `pipeline_depth`
/// is the ceiling; the floor is 1. Providers that can't sustain deep
/// pipelines (drops, timeouts) settle low; healthy ones ride the ceiling.
#[derive(Debug)]
pub(crate) struct AdaptiveDepth {
    cur: usize,
    max: usize,
    ok_run: usize,
}

impl AdaptiveDepth {
    pub(crate) fn new(max: usize) -> AdaptiveDepth {
        let max = max.max(1);
        AdaptiveDepth {
            // Start midway: deep enough to be fast out of the gate, shallow
            // enough that a weak provider halves to sane quickly.
            cur: max.div_ceil(2),
            max,
            ok_run: 0,
        }
    }

    pub(crate) fn get(&self) -> usize {
        self.cur
    }

    /// `n` articles completed cleanly on the connection.
    pub(crate) fn on_success(&mut self, n: usize) {
        self.ok_run += n;
        // Additive increase after ~4 clean batches at the current depth.
        if self.cur < self.max && self.ok_run >= self.cur * 4 {
            self.cur += 1;
            self.ok_run = 0;
        }
    }

    /// Connection-level failure (death, timeout): multiplicative decrease.
    pub(crate) fn on_error(&mut self) {
        self.cur = (self.cur / 2).max(1);
        self.ok_run = 0;
    }
}

/// When Runner last cut one of a server's connections itself. For a moment
/// after that the provider may still count the old connection and refuse a
/// login on any of them, which is no reason to block the server.
pub(crate) struct OwnCuts {
    last: Mutex<Option<Instant>>,
    window: Duration,
    first_wait: Duration,
}

impl Default for OwnCuts {
    fn default() -> Self {
        Self {
            last: Mutex::default(),
            window: Duration::from_secs(10),
            first_wait: Duration::from_secs(1),
        }
    }
}

impl OwnCuts {
    fn record(&self) {
        *self.last.lock().unwrap() = Some(Instant::now());
    }

    /// How long to wait before quietly trying again after `refused` refusals
    /// in a row, or `None` if this error must block the server.
    fn quiet_wait(&self, error: &TransportError, refused: u32) -> Option<Duration> {
        // A server that does not answer is down, whoever closed what.
        if matches!(error, TransportError::Timeout(_) | TransportError::Tls(_)) {
            return None;
        }
        let last = (*self.last.lock().unwrap())?;
        (last.elapsed() < self.window).then(|| self.first_wait * (1 << refused.min(2)))
    }
}

/// Why a batch ended with the connection unusable.
#[derive(Debug, PartialEq, Eq)]
enum Dropped {
    /// Runner cut it, to drop an abandoned job's article.
    Interrupted,
    /// The server or the network failed.
    Lost,
}

pub(crate) async fn connection_task(mut ctx: ConnCtx) {
    let mut conn: Option<NntpConnection> = None;
    let mut refused = 0;
    let mut adaptive = AdaptiveDepth::new(ctx.server.pipeline_depth.max(1) as usize);

    loop {
        if ctx.cancel.is_cancelled() {
            break;
        }
        // Cluster connection budget: park (and drop the socket) while this
        // task's index is beyond the server's current allowance.
        let budget = ctx.budgets.borrow_and_update().clone();
        let allowance = budget.allowances.get(&ctx.server.id).copied().unwrap_or(0);
        if ctx.conn_index >= allowance {
            ctx.peeks.hand_on();
            if let Some(c) = conn.take() {
                c.quit().await;
            }
            ctx.budget_tracker
                .acknowledge(budget.generation, ctx.server.id, ctx.conn_index);
            tokio::select! {
                _ = ctx.cancel.cancelled() => break,
                r = ctx.budgets.changed() => { if r.is_err() { break } }
            }
            continue;
        }
        // A task below the allowance has applied the generation once it is
        // between batches. Tasks busy in BODY reads do not acknowledge until
        // the batch ends, so a shrink cannot be mistaken for a drained socket.
        ctx.budget_tracker
            .acknowledge(budget.generation, ctx.server.id, ctx.conn_index);
        if let Some(peek) = ctx.peeks.pop() {
            conn = tokio::select! {
                _ = ctx.cancel.cancelled() => break,
                c = peek::serve(conn.take(), peek, &ctx) => c,
            };
            continue;
        }
        // Mark the epoch seen *before* asking, so a bump that races the
        // request still wakes us.
        ctx.epoch.borrow_and_update();

        let (reply_tx, reply_rx) = oneshot::channel();
        if ctx
            .engine_tx
            .send(EngineMsg::WorkRequest {
                server: ctx.server.id,
                max: adaptive.get(),
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            break; // engine gone
        }
        let leases = match reply_rx.await {
            Ok(l) => l,
            Err(_) => break,
        };

        if leases.is_empty() {
            let idle = tokio::time::sleep(ctx.idle_hold);
            tokio::select! {
                _ = ctx.cancel.cancelled() => break,
                changed = ctx.epoch.changed() => {
                    if changed.is_err() { break }
                }
                _ = ctx.peeks.arrived() => {}
                _ = idle, if conn.is_some() => {
                    if let Some(c) = conn.take() {
                        c.quit().await; // retire the idle connection
                    }
                    // Then park until something changes.
                    tokio::select! {
                        _ = ctx.cancel.cancelled() => break,
                        changed = ctx.epoch.changed() => if changed.is_err() { break },
                        _ = ctx.peeks.arrived() => {}
                    }
                }
            }
            continue;
        }

        if conn.is_none() {
            // Stagger cold reconnects across the pool: after a resume, all
            // tasks wake at once, and a thundering herd of TCP+TLS+AUTH can
            // trip provider connection limits.
            if ctx.conn_index > 0 {
                tokio::select! {
                    _ = ctx.cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(75 * ctx.conn_index as u64)) => {}
                }
            }
            match connect_and_auth(&ctx).await {
                Ok(c) => conn = Some(c),
                Err(e) => {
                    if let Some(wait) = ctx.own_cuts.quiet_wait(&e, refused) {
                        refused += 1;
                        tracing::info!(
                            server = %ctx.server.name,
                            error = %describe(&ctx, &e),
                            retry_ms = wait.as_millis() as u64,
                            "login refused just after dropping an abandoned download — retrying"
                        );
                        fail_leases(&ctx, &leases, AttemptOutcome::Interrupted).await;
                        tokio::select! {
                            _ = ctx.cancel.cancelled() => break,
                            _ = tokio::time::sleep(wait) => {}
                        }
                        continue;
                    }
                    let _ = ctx
                        .engine_tx
                        .send(EngineMsg::ConnectFailed {
                            server: ctx.server.id,
                            error: describe(&ctx, &e),
                        })
                        .await;
                    fail_leases(&ctx, &leases, AttemptOutcome::ConnectionFailed).await;
                    // The owner has blocked the server; wait out our share.
                    tokio::select! {
                        _ = ctx.cancel.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                    }
                    continue;
                }
            }
        }

        refused = 0;
        let c = conn.as_mut().unwrap();
        if let Err(dropped) = run_leases(c, &leases, &ctx).await {
            conn = None; // connection is unusable; leases already reported
            if dropped == Dropped::Interrupted {
                continue; // not the provider's doing: keep the depth
            }
            let before = adaptive.get();
            adaptive.on_error();
            if adaptive.get() != before {
                tracing::debug!(
                    server = %ctx.server.name,
                    depth = adaptive.get(),
                    "pipeline depth halved after connection failure"
                );
            }
        } else {
            let before = adaptive.get();
            adaptive.on_success(leases.len());
            if adaptive.get() != before {
                tracing::debug!(
                    server = %ctx.server.name,
                    depth = adaptive.get(),
                    "pipeline depth raised"
                );
            }
        }
    }

    if let Some(c) = conn {
        c.quit().await;
    }
}

pub(crate) async fn connect_and_auth(ctx: &ConnCtx) -> Result<NntpConnection, TransportError> {
    let (mut conn, _greeting) = NntpConnection::connect(
        &ctx.server,
        ctx.tls.clone(),
        ctx.connect_timeout,
        ctx.read_timeout,
    )
    .await?;
    if let (Some(user), Some(pass)) = (&ctx.server.username, &ctx.server.password) {
        conn.authenticate(user, pass).await?;
    }
    tracing::debug!(server = %ctx.server.name, "connected");
    Ok(conn)
}

/// The error for the log. A provider may repeat the login in its refusal.
fn describe(ctx: &ConnCtx, error: &TransportError) -> String {
    let text = error.to_string();
    [&ctx.server.username, &ctx.server.password]
        .into_iter()
        .flatten()
        .filter(|secret| !secret.is_empty())
        .fold(text, |text, secret| text.replace(secret.as_str(), "***"))
}

/// The connection was lost in use: return every lease, each naming the error
/// first. Scoped like the lease itself, so one whose job is gone says nothing.
async fn report_lost(ctx: &ConnCtx, leases: &[Lease], error: &TransportError) {
    let error = describe(ctx, error);
    for lease in leases {
        let _ = ctx
            .engine_tx
            .send(EngineMsg::ScopedOutcome {
                job: lease.r.job,
                file: lease.r.file,
                generation: lease.generation,
                message: Box::new(EngineMsg::ConnectFailed {
                    server: ctx.server.id,
                    error: error.clone(),
                }),
            })
            .await;
    }
    fail_leases(ctx, leases, AttemptOutcome::ConnectionFailed).await;
}

async fn fail_leases(ctx: &ConnCtx, leases: &[Lease], outcome: AttemptOutcome) {
    for lease in leases {
        let _ = ctx
            .engine_tx
            .send(EngineMsg::ScopedOutcome {
                job: lease.r.job,
                file: lease.r.file,
                generation: lease.generation,
                message: Box::new(EngineMsg::SegmentFailed {
                    job: lease.r.job,
                    file: lease.r.file,
                    seg_number: lease.r.seg_number,
                    server: ctx.server.id,
                    outcome,
                }),
            })
            .await;
    }
}

/// Send BODY for every lease (one write), then read the responses in order.
/// An error means the connection is unusable and every unprocessed lease has
/// been reported back: as `ConnectionFailed` if it was lost, as `Interrupted`
/// if Runner cut it.
async fn run_leases(
    conn: &mut NntpConnection,
    leases: &[Lease],
    ctx: &ConnCtx,
) -> Result<(), Dropped> {
    let cmds: Vec<Command<'_>> = leases
        .iter()
        .map(|l| Command::Body(l.message_id.as_str()))
        .collect();
    if let Err(e) = conn.send_pipelined(&cmds).await {
        report_lost(ctx, leases, &e).await;
        return Err(Dropped::Lost);
    }

    for (i, lease) in leases.iter().enumerate() {
        let result = tokio::select! {
            biased;
            _ = lease.cancel.cancelled() => {
                // A pipelined response cannot be skipped: retire the connection,
                // returning the other jobs' leases for a fresh connection.
                ctx.own_cuts.record();
                fail_leases(ctx, &leases[i..], AttemptOutcome::Interrupted).await;
                return Err(Dropped::Interrupted);
            }
            result = handle_one(conn, lease, ctx) => result,
        };
        match result {
            Ok(()) => {}
            Err(e) => {
                report_lost(ctx, &leases[i..], &e).await;
                return Err(Dropped::Lost);
            }
        }
    }
    Ok(())
}

/// Process a single BODY response. `Err` = connection-level failure (the
/// caller reports this and the remaining leases); article-level outcomes
/// are reported inside.
async fn handle_one(
    conn: &mut NntpConnection,
    lease: &Lease,
    ctx: &ConnCtx,
) -> Result<(), TransportError> {
    let resp = conn.read_response().await?;

    if resp.code == nzbd_nntp::codes::BODY_FOLLOWS {
        return stream_body(conn, lease, ctx).await;
    }

    let outcome = if resp.is_article_missing() {
        AttemptOutcome::ArticleMissing
    } else if resp.code == nzbd_nntp::codes::AUTH_REQUIRED {
        // Session lost its auth. Return a connection-level error: the caller
        // reports this lease (and the rest) as ConnectionFailed and the
        // segment retries on a fresh, re-authenticated connection.
        return Err(TransportError::AuthRejected(resp.code, resp.text));
    } else {
        tracing::debug!(code = resp.code, text = %resp.text, "unexpected BODY response");
        AttemptOutcome::Other
    };
    fail_leases(ctx, std::slice::from_ref(lease), outcome).await;
    Ok(())
}

// Wire framing survives payload errors. The yEnc decoder may reject after
// consuming the terminator and does not report a consumed offset on error.
// Only this persistent transport scanner decides what belongs to this BODY.
struct FramedBodyDecoder {
    framing: TerminatorScanner,
    decoder: YencDecoder,
    failed: bool,
}

impl FramedBodyDecoder {
    fn new() -> Self {
        Self {
            framing: TerminatorScanner::new(),
            decoder: YencDecoder::new(),
            failed: false,
        }
    }

    fn push(&mut self, chunk: &[u8], out: &mut Vec<u8>) -> (usize, bool, Option<YencError>) {
        let (consumed, done) = self.framing.feed(chunk);
        let error = if self.failed {
            None
        } else {
            match self.decoder.push(&chunk[..consumed], out) {
                Ok((status, decoded))
                    if decoded != consumed || (status == Status::Finished && !done) =>
                {
                    Some(YencError::Malformed(
                        "payload and transport framing disagree",
                    ))
                }
                Ok(_) => None,
                Err(error) => Some(error),
            }
        };
        self.failed |= error.is_some();
        (consumed, done, error)
    }
}

async fn stream_body(
    conn: &mut NntpConnection,
    lease: &Lease,
    ctx: &ConnCtx,
) -> Result<(), TransportError> {
    let mut body = FramedBodyDecoder::new();
    let mut out: Vec<u8> = Vec::with_capacity(768 * 1024);

    loop {
        let (consumed, done, error) = {
            let chunk = conn.body_chunk().await?;
            if chunk.is_empty() {
                return Err(TransportError::Closed);
            }
            body.push(chunk, &mut out)
        };
        conn.consume(consumed);
        ctx.meter
            .add_for(lease.r.job.0, ctx.server.id.0, consumed as u64);
        ctx.limiter.debit(consumed).await;
        if let Some(error) = error {
            tracing::debug!(msgid = %lease.message_id, error = %error, "yEnc decode failed");
        }
        if done {
            break;
        }
        // After a payload error, keep framing/discarding with the SAME
        // scanner. Never consume the next pipelined response or wait for a
        // second terminator when this chunk already ended the article.
    }
    if body.failed {
        fail_leases(ctx, std::slice::from_ref(lease), AttemptOutcome::Other).await;
        return Ok(());
    }

    let Some(result) = body.decoder.take_result() else {
        fail_leases(ctx, std::slice::from_ref(lease), AttemptOutcome::Other).await;
        return Ok(());
    };

    if result.crc_ok == Some(false) {
        tracing::debug!(msgid = %lease.message_id, "CRC mismatch");
        fail_leases(ctx, std::slice::from_ref(lease), AttemptOutcome::CrcError).await;
        return Ok(());
    }
    if !result.len_ok {
        tracing::debug!(
            msgid = %lease.message_id,
            got = result.decoded_len,
            "article length mismatch"
        );
        fail_leases(ctx, std::slice::from_ref(lease), AttemptOutcome::Other).await;
        return Ok(());
    }

    let _ = ctx
        .engine_tx
        .send(EngineMsg::ScopedOutcome {
            job: lease.r.job,
            file: lease.r.file,
            generation: lease.generation,
            message: Box::new(EngineMsg::FileMetadata {
                job: lease.r.job,
                file: lease.r.file,
                name: result.header.name.clone(),
                size: result.header.size,
            }),
        })
        .await;
    // Hand the decoded part to the file's writer. A closed writer means the
    // job was deleted mid-flight — nothing to report.
    let _ = lease
        .writer
        .send(WriteCmd::Segment {
            seg_number: lease.r.seg_number,
            offset: result.offset,
            data: out,
            crc: result.crc32,
            file_size: result.header.size,
            server: ctx.server.id,
        })
        .await;
    Ok(())
}

#[cfg(test)]
mod adaptive_tests {
    use super::*;
    use crate::queue::SegRef;
    use nzbd_types::{CertLevel, FileId, JobId, ServerId, TlsMode};

    fn test_server(port: u16) -> ServerDef {
        ServerDef {
            id: ServerId(1),
            name: "pool-test".into(),
            host: "127.0.0.1".into(),
            port,
            tls: TlsMode::None,
            username: None,
            password: None,
            active: true,
            tier: 0,
            group: 0,
            fill: false,
            max_connections: 1,
            pipeline_depth: 1,
            retention_days: 0,
            cert_verification: CertLevel::Strict,
        }
    }

    fn context(
        server: ServerDef,
        engine_tx: mpsc::Sender<EngineMsg>,
        cancel: CancellationToken,
    ) -> (ConnCtx, watch::Sender<u64>, watch::Sender<BudgetEnvelope>) {
        let (epoch_tx, epoch) = watch::channel(0);
        let (budget_tx, budgets) = watch::channel(BudgetEnvelope {
            generation: 0,
            allowances: HashMap::from([(server.id, 1)]),
        });
        (
            ConnCtx {
                server,
                conn_index: 0,
                tls: None,
                engine_tx,
                epoch,
                budgets,
                budget_tracker: Arc::new(BudgetTracker::new(1)),
                peeks: Arc::default(),
                own_cuts: Arc::default(),
                limiter: Arc::new(RateLimiter::new(None)),
                meter: Arc::new(SpeedMeter::new()),
                cancel,
                connect_timeout: Duration::from_secs(1),
                read_timeout: Duration::from_secs(1),
                idle_hold: Duration::from_secs(60),
            },
            epoch_tx,
            budget_tx,
        )
    }

    #[tokio::test]
    async fn canceling_a_lease_interrupts_a_stalled_body_response() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (requested, request) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket.write_all(b"200 ready\r\n").await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut command = String::new();
            socket.read_line(&mut command).await.unwrap();
            requested.send(()).unwrap();
            // No response: cancellation must interrupt the actual network wait.
            let _ = socket.read_line(&mut command).await;
        });
        let (engine_tx, mut engine_rx) = mpsc::channel(8);
        let (ctx, _epoch, _budget) =
            context(test_server(port), engine_tx, CancellationToken::new());
        let mut conn = connect_and_auth(&ctx).await.unwrap();
        let (writer, _written) = mpsc::channel(1);
        let cancel = CancellationToken::new();
        let lease = Lease {
            r: SegRef {
                job: JobId(3),
                file: FileId(4),
                seg_number: 5,
            },
            message_id: "stalled@example".into(),
            writer,
            generation: 7,
            cancel: cancel.clone(),
        };
        let canceler = tokio::spawn(async move {
            request.await.unwrap();
            cancel.cancel();
        });
        // Another job's article shares the pipeline: it must go back to the
        // queue without blaming the server.
        let other = Lease {
            r: SegRef {
                job: JobId(8),
                ..lease.r
            },
            message_id: "other@example".into(),
            writer: lease.writer.clone(),
            generation: 9,
            cancel: CancellationToken::new(),
        };
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            run_leases(&mut conn, &[lease, other], &ctx),
        )
        .await
        .unwrap();
        assert_eq!(result, Err(Dropped::Interrupted));
        for expected in [JobId(3), JobId(8)] {
            match engine_rx.try_recv() {
                Ok(EngineMsg::ScopedOutcome { job, message, .. }) => {
                    assert_eq!(job, expected);
                    assert!(matches!(
                        *message,
                        EngineMsg::SegmentFailed {
                            outcome: AttemptOutcome::Interrupted,
                            ..
                        }
                    ));
                }
                other => panic!("unexpected {other:?}"),
            }
        }
        assert!(engine_rx.try_recv().is_err(), "no connection failure");
        canceler.await.unwrap();
        drop(conn);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn bad_ypart_terminator_does_not_become_a_connection_timeout() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket.write_all(b"200 test ready\r\n").await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut command = String::new();
            socket.read_line(&mut command).await.unwrap();
            assert!(command.starts_with("BODY "));
            // One short write coalesces the malformed control line with the
            // body terminator, matching the observed provider response.
            socket.get_mut().write_all(b"222 body follows\r\n=ybegin part=1 line=128 size=4 name=bad.bin\r\n=ypart begin=0 end=4\r\n.\r\n").await.unwrap();
            command.clear();
            let _ = socket.read_line(&mut command).await;
        });
        let (engine_tx, mut engine_rx) = mpsc::channel(8);
        let (ctx, _epoch, _budget) =
            context(test_server(port), engine_tx, CancellationToken::new());
        let (writer, mut written) = mpsc::channel(1);
        let lease = Lease {
            cancel: CancellationToken::new(),
            r: SegRef {
                job: JobId(3),
                file: FileId(4),
                seg_number: 5,
            },
            message_id: "bad@example".into(),
            generation: 7,
            writer,
        };
        let (mut connection, _) =
            NntpConnection::connect(&ctx.server, None, ctx.connect_timeout, ctx.read_timeout)
                .await
                .unwrap();
        connection
            .send(&Command::Body(&lease.message_id))
            .await
            .unwrap();
        let result = handle_one(&mut connection, &lease, &ctx).await;
        server.abort();
        let _ = server.await;
        assert!(
            result.is_ok(),
            "malformed body was fully terminated; must not wait for another terminator: {result:?}"
        );
        assert!(
            matches!(engine_rx.try_recv(), Ok(EngineMsg::ScopedOutcome { generation: 7, message, .. }) if matches!(*message, EngineMsg::SegmentFailed { outcome: AttemptOutcome::Other, .. }))
        );
        assert!(engine_rx.try_recv().is_err(), "one article failure only");
        assert!(
            written.try_recv().is_err(),
            "malformed payload must never reach the writer"
        );
    }

    #[test]
    fn body_framing_preserves_pipeline_bytes_at_every_split() {
        let payload = [4, 23, 24, 4]; // Encodes leading and mid-line dots.
        let post =
            nzbd_nserv::build_post("framing", &[("good.bin", payload.to_vec())], payload.len());
        let valid = post.files[0].articles[0].wire.as_ref().clone();
        let cases = [
            (valid.as_slice(), false),
            (b"provider text stub\r\n.\r\n".as_slice(), true),
            (b"=ybegin part=1 line=128 size=4 name=bad.bin\r\n=ypart begin=0 end=4\r\ntrailing midline dot.\r\n.\r\n".as_slice(), true),
            (b"=ybegin line=128 name=bad.bin\r\nstray.\r\n.\r\n".as_slice(), true),
            (b"=ybegin line=128 size=4 name=bad.bin\r\nABCD\r\n.\r\n".as_slice(), true),
            (b"plain LF stub\n.\n".as_slice(), true),
        ];
        let following = b"222 next response\r\nfuture body bytes";
        for (article, fails) in cases {
            let wire = [article, following].concat();
            for split in 0..=wire.len() {
                let mut body = FramedBodyDecoder::new();
                let mut out = Vec::new();
                let mut consumed = 0;
                let mut errors = 0;
                let mut done = false;
                for chunk in [&wire[..split], &wire[split..]] {
                    let (used, ended, error) = body.push(chunk, &mut out);
                    consumed += used;
                    errors += usize::from(error.is_some());
                    if ended {
                        done = true;
                        break;
                    }
                }
                assert!(done, "split {split}");
                assert_eq!(
                    consumed,
                    article.len(),
                    "next response over-consumed at split {split}"
                );
                assert_eq!(&wire[consumed..], following);
                assert_eq!(body.failed, fails, "split {split}");
                assert_eq!(
                    errors,
                    usize::from(fails),
                    "one decoder failure per article"
                );
                if !fails {
                    assert_eq!(out, payload);
                    let result = body.decoder.take_result().unwrap();
                    assert_eq!(result.crc_ok, Some(true));
                    assert!(result.len_ok);
                }
            }
        }
    }

    #[test]
    fn body_framing_drains_long_bad_lines_with_the_same_scanner() {
        let mut article = vec![b'x'; 20_000];
        article.extend_from_slice(b"trailing.\r\n.\r\n");
        let next = b"222 untouched\r\n";
        let wire = [article.as_slice(), next].concat();
        // Include a chunk beginning at a mid-line dot: restarting a scanner
        // there would mistake a data suffix for the article terminator.
        for split in [
            1,
            8_192,
            8_193,
            20_008,
            article.len() - 2,
            article.len() - 1,
            article.len(),
        ] {
            let mut body = FramedBodyDecoder::new();
            let mut out = Vec::new();
            let mut consumed = 0;
            let mut errors = 0;
            for chunk in [&wire[..split], &wire[split..]] {
                let (used, done, error) = body.push(chunk, &mut out);
                consumed += used;
                errors += usize::from(error.is_some());
                if done {
                    break;
                }
            }
            assert_eq!(consumed, article.len(), "split {split}");
            assert_eq!(&wire[consumed..], next);
            assert!(body.failed);
            assert_eq!(errors, 1);
        }
    }

    #[tokio::test]
    async fn malformed_body_keeps_a_coalesced_valid_pipeline_reply() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let payload = [4, 23, 24, 4];
        let post =
            nzbd_nserv::build_post("pipeline", &[("good.bin", payload.to_vec())], payload.len());
        let bad = b"=ybegin part=1 line=128 size=4 name=bad.bin\r\n=ypart begin=0 end=4\r\n.\r\n";
        let response = [
            b"222 first\r\n".as_slice(),
            bad.as_slice(),
            b"222 second\r\n".as_slice(),
            post.files[0].articles[0].wire.as_slice(),
        ]
        .concat();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket.write_all(b"200 test ready\r\n").await.unwrap();
            let mut socket = BufReader::new(socket);
            for _ in 0..2 {
                let mut command = String::new();
                socket.read_line(&mut command).await.unwrap();
                assert!(command.starts_with("BODY "));
            }
            socket.get_mut().write_all(&response).await.unwrap();
            let mut command = String::new();
            let _ = socket.read_line(&mut command).await;
        });
        let (engine_tx, mut engine_rx) = mpsc::channel(8);
        let (ctx, _epoch, _budget) =
            context(test_server(port), engine_tx, CancellationToken::new());
        let (writer, mut written) = mpsc::channel(4);
        let lease = |seg_number| Lease {
            cancel: CancellationToken::new(),
            r: SegRef {
                job: JobId(3),
                file: FileId(4),
                seg_number,
            },
            message_id: format!("article-{seg_number}@example"),
            generation: 7,
            writer: writer.clone(),
        };
        let (mut connection, _) =
            NntpConnection::connect(&ctx.server, None, ctx.connect_timeout, ctx.read_timeout)
                .await
                .unwrap();
        let result = run_leases(&mut connection, &[lease(1), lease(2)], &ctx).await;
        server.abort();
        let _ = server.await;
        assert!(
            result.is_ok(),
            "one bad article must not lose its valid pipeline successor"
        );
        assert!(
            matches!(engine_rx.try_recv(),Ok(EngineMsg::ScopedOutcome { generation:7,message,.. }) if matches!(*message,EngineMsg::SegmentFailed { seg_number:1,outcome:AttemptOutcome::Other,.. }))
        );
        assert!(
            matches!(engine_rx.try_recv(),Ok(EngineMsg::ScopedOutcome { generation:7,message,.. }) if matches!(*message,EngineMsg::FileMetadata { .. }))
        );
        assert!(
            engine_rx.try_recv().is_err(),
            "no connection failure or duplicate outcome"
        );
        assert!(
            matches!(written.try_recv(),Ok(WriteCmd::Segment {seg_number:2,data,..}) if data==payload)
        );
        assert!(
            written.try_recv().is_err(),
            "bad bytes never reach the writer"
        );
    }

    #[test]
    fn climbs_on_sustained_success_and_halves_on_error() {
        let mut a = AdaptiveDepth::new(8);
        assert_eq!(a.get(), 4, "starts midway");
        // Sustained clean batches climb one step at a time to the ceiling.
        for _ in 0..200 {
            let d = a.get();
            a.on_success(d);
        }
        assert_eq!(a.get(), 8, "reaches the configured ceiling");
        a.on_error();
        assert_eq!(a.get(), 4);
        a.on_error();
        a.on_error();
        assert_eq!(a.get(), 1, "floor is one");
        // Recovery climbs again.
        for _ in 0..200 {
            let d = a.get();
            a.on_success(d);
        }
        assert_eq!(a.get(), 8);
    }

    #[test]
    fn depth_one_config_disables_adaptivity() {
        let mut a = AdaptiveDepth::new(1);
        assert_eq!(a.get(), 1);
        a.on_success(100);
        assert_eq!(a.get(), 1);
        a.on_error();
        assert_eq!(a.get(), 1);
    }

    #[tokio::test]
    async fn connection_task_stops_when_owner_or_reply_channel_closes() {
        let (engine_tx, engine_rx) = mpsc::channel(1);
        drop(engine_rx);
        let cancel = CancellationToken::new();
        let (ctx, _epoch, _budget) = context(test_server(9), engine_tx, cancel);
        connection_task(ctx).await;

        let (engine_tx, mut engine_rx) = mpsc::channel(1);
        let cancel = CancellationToken::new();
        let (ctx, _epoch, _budget) = context(test_server(9), engine_tx, cancel);
        let task = tokio::spawn(connection_task(ctx));
        match engine_rx.recv().await {
            Some(EngineMsg::WorkRequest { reply, .. }) => drop(reply),
            other => panic!("unexpected {other:?}"),
        }
        task.await.unwrap();
    }

    #[tokio::test]
    async fn empty_work_batch_parks_until_cancellation() {
        let (engine_tx, mut engine_rx) = mpsc::channel(1);
        let cancel = CancellationToken::new();
        let (ctx, _epoch, _budget) = context(test_server(9), engine_tx, cancel.clone());
        let task = tokio::spawn(connection_task(ctx));
        match engine_rx.recv().await {
            Some(EngineMsg::WorkRequest { reply, .. }) => reply.send(Vec::new()).unwrap(),
            other => panic!("unexpected {other:?}"),
        }
        cancel.cancel();
        task.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn connect_failure_reports_server_and_releases_every_lease() {
        // Accept the TCP connection and close it without an NNTP greeting.
        // This deterministically fails authentication setup without relying
        // on a magic supposedly-unused port.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            drop(socket);
        });
        let (engine_tx, mut engine_rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let (ctx, _epoch, _budget) = context(test_server(port), engine_tx, cancel.clone());
        let (writer, _writer_rx) = mpsc::channel(1);
        let lease = Lease {
            cancel: CancellationToken::new(),
            r: SegRef {
                job: JobId(3),
                file: FileId(4),
                seg_number: 5,
            },
            message_id: "article@example".into(),
            generation: 7,
            writer,
        };
        let task = tokio::spawn(connection_task(ctx));
        match engine_rx.recv().await {
            Some(EngineMsg::WorkRequest { reply, .. }) => reply.send(vec![lease]).unwrap(),
            other => panic!("unexpected {other:?}"),
        }
        assert!(matches!(
            engine_rx.recv().await,
            Some(EngineMsg::ConnectFailed {
                server: ServerId(1),
                ..
            })
        ));
        assert!(matches!(
            engine_rx.recv().await,
            Some(EngineMsg::ScopedOutcome {generation:7,message,..}) if matches!(*message,
                EngineMsg::SegmentFailed {job:JobId(3),file:FileId(4),seg_number:5,server:ServerId(1),outcome:AttemptOutcome::ConnectionFailed})
        ));
        cancel.cancel();
        task.await.unwrap();
        server.join().unwrap();
    }

    /// A provider that accepts one login, then refuses `refusals` more.
    /// Runs a connection task whose first article is abandoned mid-response,
    /// and returns what it told the owner, up to `until`.
    async fn after_an_abandoned_article(
        refusals: usize,
        window: Duration,
        until: impl Fn(&[String]) -> bool,
    ) -> Vec<String> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (requested, mut request) = mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let mut held = Vec::new();
            for login in 0.. {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                if (1..=refusals).contains(&login) {
                    let refusal = b"502 too many connections for someone\r\n";
                    socket.get_mut().write_all(refusal).await.unwrap();
                    continue;
                }
                socket.get_mut().write_all(b"200 ready\r\n").await.unwrap();
                let requested = requested.clone();
                held.push(tokio::spawn(async move {
                    let mut command = String::new();
                    while socket.read_line(&mut command).await.is_ok_and(|n| n > 0) {
                        let _ = requested.send(login); // and never answer
                        command.clear();
                    }
                }));
            }
        });
        let (engine_tx, mut engine_rx) = mpsc::channel(64);
        let stop = CancellationToken::new();
        let mut definition = test_server(port);
        definition.username = Some("someone".into());
        let (mut ctx, _epoch, _budget) = context(definition, engine_tx, stop.clone());
        ctx.read_timeout = Duration::from_secs(30);
        ctx.own_cuts = Arc::new(OwnCuts {
            last: Mutex::default(),
            window,
            first_wait: Duration::from_millis(1),
        });
        let task = tokio::spawn(connection_task(ctx));
        let (writer, _written) = mpsc::channel(1);
        let abandoned = CancellationToken::new();
        let mut log: Vec<String> = Vec::new();
        let drive = async {
            while !until(&log) {
                tokio::select! {
                    Some(login) = request.recv() => {
                        log.push(format!("article requested on login {login}"));
                        abandoned.cancel();
                    }
                    message = engine_rx.recv() => match message.unwrap() {
                        EngineMsg::WorkRequest { reply, .. } => {
                            let first = log.is_empty();
                            let _ = reply.send(vec![Lease {
                                r: SegRef { job: JobId(3), file: FileId(4), seg_number: 5 },
                                message_id: "article@example".into(),
                                writer: writer.clone(),
                                generation: 7,
                                cancel: if first { abandoned.clone() } else { CancellationToken::new() },
                            }]);
                        }
                        EngineMsg::ConnectFailed { error, .. } => log.push(format!("blocked: {error}")),
                        EngineMsg::ScopedOutcome { message, .. } => match *message {
                            EngineMsg::SegmentFailed { outcome, .. } => log.push(format!("{outcome:?}")),
                            other => panic!("unexpected {other:?}"),
                        },
                        other => panic!("unexpected {other:?}"),
                    },
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(20), drive)
            .await
            .expect("the connection task made no progress");
        stop.cancel();
        task.abort();
        server.abort();
        log
    }

    #[tokio::test]
    async fn refused_reconnects_after_our_own_cut_do_not_block_the_server() {
        let window = Duration::from_secs(60);
        let log = after_an_abandoned_article(4, window, |log| {
            log.contains(&"article requested on login 5".into())
        })
        .await;
        assert!(
            !log.iter().any(|line| line.starts_with("blocked")),
            "{log:?}"
        );
        let interrupted = log.iter().filter(|line| *line == "Interrupted").count();
        assert_eq!(interrupted, 5, "the cut and four refusals: {log:?}");
    }

    #[tokio::test]
    async fn a_lasting_refusal_is_reported_with_the_providers_own_words() {
        let blocked = |log: &[String]| log.iter().any(|line| line.starts_with("blocked"));
        let log = after_an_abandoned_article(usize::MAX, Duration::from_millis(50), blocked).await;
        assert_eq!(
            log.last().unwrap(),
            "blocked: unexpected response: 502 too many connections for ***"
        );
    }

    #[test]
    fn only_a_prompt_refusal_soon_after_a_cut_is_quiet() {
        let refusal = TransportError::AuthRejected(502, "too many connections".into());
        let cuts = OwnCuts::default();
        assert_eq!(cuts.quiet_wait(&refusal, 0), None, "no cut yet");
        cuts.record();
        let waits = [0, 1, 2, 3].map(|n| cuts.quiet_wait(&refusal, n).unwrap().as_secs());
        assert_eq!(waits, [1, 2, 4, 4]);
        assert_eq!(
            cuts.quiet_wait(&TransportError::Timeout("connect"), 0),
            None,
            "a server that does not answer is down"
        );
        *cuts.last.lock().unwrap() = Instant::now().checked_sub(Duration::from_secs(11));
        assert_eq!(cuts.quiet_wait(&refusal, 0), None, "long ago");
    }
}
