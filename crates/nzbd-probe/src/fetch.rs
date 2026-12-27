//! Fetch and decode individual articles outside the job pipeline.
//!
//! A probe reads a handful of articles once. It reads them over the download
//! pool's connections when it is given the pool ([`ArticlePool`]): the
//! provider counts connections per account, and the pool already uses every
//! one it is allowed. For a server the pool does not serve it opens its own
//! connection on demand, through the same transport and the same yEnc
//! decoder downloads use, and closes it when done.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use nzbd_nntp::transport::{tls_client_config, NntpConnection, TerminatorScanner, TransportError};
use nzbd_nntp::{codes, Command};
use nzbd_types::{ServerDef, TlsMode};
use nzbd_yenc::YencDecoder;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const READ_TIMEOUT: Duration = Duration::from_secs(30);

/// One decoded article.
#[derive(Debug, Clone)]
pub struct Decoded {
    /// Where these bytes sit in the file (yEnc `=ypart begin=`, 0-based).
    pub offset: u64,
    pub data: Vec<u8>,
    /// The file name the poster wrote in `=ybegin name=`; the real name of
    /// an obfuscated file.
    pub name: String,
    /// The whole file's size from `=ybegin size=`.
    pub file_size: u64,
}

/// What fetching one article came to.
#[derive(Debug)]
pub enum Article {
    Decoded(Decoded),
    /// Every server said it no longer has the article (430).
    Missing,
    /// The article arrived and did not decode (bad CRC, broken yEnc).
    Corrupt,
    /// No server could be asked: every one failed to connect, log in or
    /// answer during this probe. Says nothing about the release.
    Unreachable,
}

/// Fetches articles from the configured servers in tier order, keeping one
/// lazily-opened connection per server. A server that fails to connect, log
/// in or answer is dead for the rest of the probe: reconnecting per article
/// would spend the probe's deadline on one blackholed host and re-send a
/// refused AUTHINFO until the provider bans the account.
pub struct Fetcher {
    servers: Vec<ServerDef>,
    pool: Option<Arc<dyn ArticlePool>>,
    conns: Vec<Option<NntpConnection>>,
    dead: Vec<bool>,
    /// Why each dead server was given up on, for the probe's answer.
    failures: Vec<String>,
}

impl Fetcher {
    pub fn new(mut servers: Vec<ServerDef>, pool: Option<Arc<dyn ArticlePool>>) -> Self {
        servers.retain(|s| s.active);
        servers.sort_by_key(|s| s.tier);
        let conns = servers.iter().map(|_| None).collect();
        let dead = vec![false; servers.len()];
        Fetcher {
            servers,
            pool,
            conns,
            dead,
            failures: Vec::new(),
        }
    }

    pub fn has_servers(&self) -> bool {
        !self.servers.is_empty()
    }

    /// What went wrong with the servers that did not answer.
    pub fn failures(&self) -> String {
        self.failures.join("; ")
    }

    /// Fetch one article: each server in turn until one serves it.
    pub async fn article(&mut self, message_id: &str) -> Article {
        let (mut corrupt, mut answered) = (false, false);
        for i in 0..self.servers.len() {
            if self.dead[i] {
                continue;
            }
            match self.try_server(i, message_id).await {
                Ok(Some(d)) => return Article::Decoded(d),
                Ok(None) => answered = true, // missing here; the next tier may have it
                Err(Failure::Corrupt) => {
                    answered = true;
                    corrupt = true;
                }
                Err(Failure::Connection(e)) => {
                    tracing::debug!(server = %self.servers[i].name, error = %e, "probe: server dead for this probe");
                    self.failures.push(format!("{}: {e}", self.servers[i].name));
                    self.conns[i] = None;
                    self.dead[i] = true;
                }
            }
        }
        if corrupt {
            Article::Corrupt
        } else if answered {
            Article::Missing
        } else {
            Article::Unreachable
        }
    }

    async fn connection(&mut self, i: usize) -> Result<&mut NntpConnection, TransportError> {
        if self.conns[i].is_none() {
            let server = &self.servers[i];
            let tls = match server.tls {
                TlsMode::Tls => Some(tls_client_config(server.cert_verification)?),
                TlsMode::None => None,
            };
            let (mut conn, _) =
                NntpConnection::connect(server, tls, CONNECT_TIMEOUT, READ_TIMEOUT).await?;
            if let Some(user) = server.username.as_deref().filter(|u| !u.is_empty()) {
                conn.authenticate(user, server.password.as_deref().unwrap_or(""))
                    .await?;
            }
            self.conns[i] = Some(conn);
        }
        Ok(self.conns[i].as_mut().expect("connection just opened"))
    }

    async fn try_server(&mut self, i: usize, message_id: &str) -> ReadResult {
        if let Some(read) = self
            .pool
            .as_ref()
            .and_then(|p| p.read(&self.servers[i], message_id))
        {
            return read.await;
        }
        let conn = self.connection(i).await.map_err(Failure::Connection)?;
        read_article(conn, message_id).await
    }

    /// Say goodbye to every server we opened.
    pub async fn close(mut self) {
        for conn in self.conns.iter_mut().filter_map(Option::take) {
            let _ = conn.quit().await;
        }
    }
}

/// Why one server did not produce an article.
#[derive(Debug)]
pub enum Failure {
    /// The connection failed; it cannot be used again.
    Connection(TransportError),
    /// The article arrived whole and did not decode, or the server refused
    /// this one article; the connection is fine.
    Corrupt,
}

/// Replies about the session rather than the article: out of service, login
/// needed or refused, not permitted (which is how "too many connections"
/// arrives).
fn ends_session(code: u16) -> bool {
    matches!(code, 400 | 480..=483 | 502)
}

/// One server's answer: the article, `None` when it no longer has it, or why
/// it could not say.
pub type ReadResult = Result<Option<Decoded>, Failure>;

/// A read the pool has taken on.
pub type PooledRead = Pin<Box<dyn Future<Output = ReadResult> + Send>>;

/// Connections already open for downloads, which a probe reads through.
pub trait ArticlePool: Send + Sync {
    /// Read one article from a server, or `None` when this pool holds no
    /// connections to it: not to that id, or not to that host and login.
    fn read(&self, server: &ServerDef, message_id: &str) -> Option<PooledRead>;
}

/// Read and decode one article. The connection stays in protocol sync unless
/// the result is [`Failure::Connection`].
pub async fn read_article(conn: &mut NntpConnection, message_id: &str) -> ReadResult {
    conn.send(&Command::Body(message_id))
        .await
        .map_err(|e| match e {
            // A malformed id is rejected before anything is sent.
            TransportError::Protocol(_) => Failure::Corrupt,
            e => Failure::Connection(e),
        })?;
    let resp = conn.read_response().await.map_err(Failure::Connection)?;
    if resp.code != codes::BODY_FOLLOWS {
        if resp.is_article_missing() {
            return Ok(None);
        }
        if !ends_session(resp.code) {
            tracing::debug!(code = resp.code, text = %resp.text, "probe: article refused");
            return Err(Failure::Corrupt);
        }
        return Err(Failure::Connection(TransportError::Unexpected(
            resp.code, resp.text,
        )));
    }
    // The scanner alone decides where the article ends: a decoder that gave
    // up mid-chunk cannot say, and the connection has to outlive a bad body.
    let mut framing = TerminatorScanner::new();
    let mut decoder = YencDecoder::new();
    let mut out = Vec::with_capacity(768 * 1024);
    let mut broken = false;
    loop {
        let chunk = conn.body_chunk().await.map_err(Failure::Connection)?;
        if chunk.is_empty() {
            return Err(Failure::Connection(TransportError::Closed));
        }
        let (consumed, done) = framing.feed(chunk);
        broken = broken || decoder.push(&chunk[..consumed], &mut out).is_err();
        conn.consume(consumed);
        if done {
            break;
        }
    }
    let result = match decoder.take_result() {
        Some(r) if !broken && r.crc_ok != Some(false) && r.len_ok => r,
        _ => return Err(Failure::Corrupt),
    };
    Ok(Some(Decoded {
        offset: result.offset,
        data: out,
        name: result.header.name.clone(),
        file_size: result.header.size,
    }))
}
