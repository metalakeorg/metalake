//! The connections a client of the protocol holds: a pool, whose clients prepare each statement once. It lives in
//! the SDK so that no other crate depends on a Postgres driver (ADR 0003 §3.5).
//!
//! A pool connects as its connection string says, over TLS as [`tls`] reads it. Given a [`Credential`], it connects
//! with the password the credential answers instead, which may last minutes, as a cloud's token does: Postgres checks
//! a password when a connection opens and never again, so a connection outlives the password it opened with, and a
//! new one is opened with a fresh one.

use std::error::Error as _;
use std::fmt;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use deadpool_postgres::{
    ClientWrapper, Connect, Hook, HookError, Manager, ManagerConfig, PoolError, RecyclingMethod, Runtime, TimeoutType,
};
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use metalake_errors::{
    Cause, InvalidConnectionString, PostgresConnectFailed, PostgresConnectionStringParseFailed, PostgresPoolTimeout,
};
use tokio::sync::{Mutex, mpsc};
use tokio_postgres::{AsyncMessage, Client};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::{Error, Result, Window, tls};

/// How long a caller waits for a connection when all are taken.
const WAIT: Duration = Duration::from_secs(60);
/// How long before a password expires a new one is asked for, so that none expires while a connection opens with it.
const MARGIN: Duration = Duration::from_secs(60);

/// How long a connection may take to reach an address, and then to open: a server that resumes from a pause takes
/// seconds to let a session in.
const CONNECT: Duration = Duration::from_secs(5);
const OPEN: Duration = Duration::from_secs(30);
/// How long what was sent may go without the network acknowledging it, on Linux alone.
const UNACKNOWLEDGED: Duration = Duration::from_secs(15);
/// When a silent connection is probed, how often, and how many probes it may miss: it is lost 25 s after its server
/// went without a word. A server that works for long answers the probes, so that no statement has a time limit.
const PROBE_AFTER: Duration = Duration::from_secs(10);
const PROBE_EVERY: Duration = Duration::from_secs(5);
const PROBES: u32 = 3;
/// When the driver probes a connection whose string does not say.
const DRIVER_PROBE_AFTER: Duration = Duration::from_secs(2 * 60 * 60);

/// What each connection runs once opened. The catalog's statements take milliseconds through indexes; Postgres judges
/// them by costs its estimates of set-returning functions inflate, and would compile them to machine code, hundreds of
/// milliseconds for a statement of three rows. Set on the session only: the server and its other clients keep their
/// own, and a connection string's `options=-c jit=on` is read before it, so this one holds.
const NO_JIT: &str = "set jit = off";

/// A pooled connection: a [`Session`](crate::Session) that prepares each statement once.
pub type PooledSession = deadpool_postgres::Client;

/// A password, and when it expires if it does.
#[derive(Clone)]
pub struct Password {
    pub value: String,
    pub expires: Option<Instant>,
}

impl fmt::Debug for Password {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Password")
            .field("expires", &self.expires)
            .finish_non_exhaustive()
    }
}

/// What answers the password a connection opens with: a cloud's token for its identity, minted when one is asked for.
pub trait Credential: Send + Sync + fmt::Debug {
    fn password(&self) -> BoxFuture<'_, Result<Password>>;
}

/// A credential's password, kept until shortly before it expires.
#[derive(Debug)]
struct Fresh {
    credential: Arc<dyn Credential>,
    current: Mutex<Option<Password>>,
}

impl Fresh {
    /// The password, asked for again when there is none or it is about to expire.
    async fn password(&self) -> Result<String> {
        let mut current = self.current.lock().await;
        let stale = match &*current {
            None => true,
            Some(p) => p
                .expires
                .is_some_and(|at| at.saturating_duration_since(Instant::now()) < MARGIN),
        };
        if stale {
            *current = Some(self.credential.password().await?);
        }
        Ok(current.as_ref().map(|p| p.value.clone()).unwrap_or_default())
    }
}

/// Opens a connection with the credential's password of the moment.
struct WithCredential {
    tls: MakeRustlsConnect,
    fresh: Arc<Fresh>,
}

impl Connect for WithCredential {
    fn connect(
        &self,
        config: &tokio_postgres::Config,
    ) -> BoxFuture<'_, Result<(Client, tokio::task::JoinHandle<()>), tokio_postgres::Error>> {
        let (tls, mut config) = (self.tls.clone(), config.clone());
        Box::pin(async move {
            // The pool asked for one before it asked for a connection (`Pool::get`), so this answers it.
            let password = self
                .fresh
                .current
                .lock()
                .await
                .as_ref()
                .map(|p| p.value.clone())
                .unwrap_or_default();
            config.password(password);
            let (client, connection) = config.connect(tls).await?;
            Ok((client, tokio::spawn(async move { drop(connection.await) })))
        })
    }
}

/// Who connects where, as a connection string says: what a cloud's token is minted for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    /// The first host, by name or address.
    pub host: String,
    pub port: u16,
    pub user: String,
}

impl Target {
    /// The target of a libpq connection string or URL.
    pub fn of(url: &str) -> Result<Self> {
        let (rest, tls) = tls::split(url)?;
        let config: tokio_postgres::Config = tls
            .driver_string(&rest)
            .parse()
            .map_err(|e: tokio_postgres::Error| Error::new(PostgresConnectionStringParseFailed::new(Cause::of(e))))?;
        // A socket is a host only on Unix, so that elsewhere every host is one by name or address.
        #[allow(clippy::unnecessary_find_map)]
        let host = config.get_hosts().iter().find_map(|host| match host {
            tokio_postgres::config::Host::Tcp(name) => Some(name.clone()),
            #[cfg(unix)]
            tokio_postgres::config::Host::Unix(_) => None,
        });
        let host = host.ok_or_else(|| {
            Error::new(
                InvalidConnectionString::new(crate::tls::redacted(url))
                    .part("host")
                    .missing_part(),
            )
        })?;
        let user = config
            .get_user()
            .ok_or_else(|| {
                Error::new(
                    InvalidConnectionString::new(crate::tls::redacted(url))
                        .part("user")
                        .missing_part(),
                )
            })?
            .to_string();
        let port = config.get_ports().first().copied().unwrap_or(5432);
        Ok(Self { host, port, user })
    }
}

/// `config`, noticing a server that went silent: what the connection string says of its timeouts stays.
fn noticing_silence(mut config: tokio_postgres::Config) -> tokio_postgres::Config {
    if config.get_connect_timeout().is_none() {
        config.connect_timeout(CONNECT);
    }
    if config.get_tcp_user_timeout().is_none() {
        config.tcp_user_timeout(UNACKNOWLEDGED);
    }
    if config.get_keepalives_idle() == DRIVER_PROBE_AFTER {
        config.keepalives_idle(PROBE_AFTER);
    }
    if config.get_keepalives_interval().is_none() {
        config.keepalives_interval(PROBE_EVERY);
    }
    if config.get_keepalives_retries().is_none() {
        config.keepalives_retries(PROBES);
    }
    config
}

/// Whether a connection that did not open may open later, with nothing changed: its server is down, starting or full,
/// or the network is. A password refused or a database that is not there will be so again.
fn passes(e: &PoolError) -> bool {
    let e = match e {
        PoolError::Timeout(TimeoutType::Create) => return true,
        PoolError::Backend(e) | PoolError::PostCreateHook(HookError::Backend(e)) => e,
        _ => return false,
    };
    if let Some(code) = e.code() {
        return code.code().starts_with("08") || matches!(code.code(), "57P01" | "57P02" | "57P03" | "53300");
    }
    if e.is_closed() {
        return true;
    }
    let mut cause = e.source();
    while let Some(e) = cause {
        if let Some(e) = e.downcast_ref::<io::Error>() {
            // What rustls says of a certificate it refuses.
            return e.kind() != io::ErrorKind::InvalidData;
        }
        cause = e.source();
    }
    false
}

/// How a connection of one's own opens: as the pool's do.
struct Opener {
    config: tokio_postgres::Config,
    tls: MakeRustlsConnect,
}

/// A pool of connections to one Postgres database.
#[derive(Clone)]
pub struct Pool(deadpool_postgres::Pool, Duration, Option<Arc<Fresh>>, Arc<Opener>);

impl fmt::Debug for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pool").field("status", &self.0.status()).finish()
    }
}

impl Pool {
    /// A pool of up to `size` connections to the database of `url`, a libpq connection string or URL. No connection
    /// is opened until one is asked for.
    pub fn new(url: &str, size: usize) -> Result<Self> {
        Self::waiting(url, size, WAIT)
    }

    /// The same, with callers waiting `wait` for a connection, and then refused: nothing was sent, so it is a plain failure.
    pub fn waiting(url: &str, size: usize, wait: Duration) -> Result<Self> {
        Self::connecting(url, size, wait, None)
    }

    /// The same, connecting with `credential`'s password, when one is given, in place of any the string names.
    pub fn connecting(url: &str, size: usize, wait: Duration, credential: Option<Arc<dyn Credential>>) -> Result<Self> {
        let (rest, tls) = tls::split(url)?;
        let config: tokio_postgres::Config = tls
            .driver_string(&rest)
            .parse()
            .map_err(|e: tokio_postgres::Error| Error::new(PostgresConnectionStringParseFailed::new(Cause::of(e))))?;
        let config = noticing_silence(config);
        let open = OPEN.max(config.get_connect_timeout().copied().unwrap_or_default());
        let settings = ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        };
        let fresh = credential.map(|credential| {
            Arc::new(Fresh {
                credential,
                current: Mutex::new(None),
            })
        });
        let opener = Arc::new(Opener {
            config: config.clone(),
            tls: tls.connector()?,
        });
        let manager = match &fresh {
            None => Manager::from_config(config, tls.connector()?, settings),
            Some(fresh) => {
                let connect = WithCredential {
                    tls: tls.connector()?,
                    fresh: fresh.clone(),
                };
                Manager::from_connect(config, connect, settings)
            }
        };
        let pool = deadpool_postgres::Pool::builder(manager)
            .max_size(size)
            .runtime(Runtime::Tokio1)
            .post_create(Hook::async_fn(|client: &mut ClientWrapper, _| {
                Box::pin(async move { client.batch_execute(NO_JIT).await.map_err(HookError::Backend) })
            }))
            .wait_timeout(Some(wait))
            .create_timeout(Some(open))
            .build()
            .map_err(|e| Error::new(PostgresConnectFailed::new(Cause::of(e))))?;
        Ok(Self(pool, wait, fresh, opener))
    }

    /// A connection of its own, outside the pool, listening on `channel`: each notification's payload as it comes. A
    /// pooled connection cannot listen, since the pool drops what its connections receive besides answers.
    pub async fn listen(&self, channel: &str) -> Result<Listener> {
        let mut config = self.3.config.clone();
        if let Some(fresh) = &self.2 {
            config.password(fresh.password().await.map_err(|e| {
                e.attach(metalake_errors_transport::report::FrameKind::operation(
                    "the catalog's credential",
                ))
            })?);
        }
        let (client, mut connection) = config
            .connect(self.3.tls.clone())
            .await
            .map_err(crate::entrada::postgres)?;
        let (send, receive) = mpsc::unbounded_channel();
        // The connection is driven here, so that its notifications are read: they come between answers.
        tokio::spawn(async move {
            let mut messages = futures_util::stream::poll_fn(move |cx| connection.poll_message(cx));
            while let Some(Ok(message)) = messages.next().await {
                if let AsyncMessage::Notification(n) = message
                    && send.send(n.payload().to_string()).is_err()
                {
                    break;
                }
            }
        });
        client
            .batch_execute(&format!("listen {}", crate::quote_ident(channel)))
            .await
            .map_err(crate::entrada::postgres)?;
        Ok(Listener {
            _client: client,
            receive,
        })
    }

    /// Closes the idle connections, and those in use as they come back. The pool opens no more.
    pub fn close(&self) {
        self.0.close();
    }

    /// A connection of the pool, opened if none is free.
    /// With a credential, its password is made fresh first, for a connection this may open. When the credential fails,
    /// an open connection is still given, as it signed in already; only one that must open says why it cannot.
    pub async fn get(&self) -> Result<PooledSession> {
        self.get_within(Duration::ZERO).await
    }

    /// The same, opening it again for as long as `window` while its server is down, starting or full, as while a
    /// managed Postgres fails over. Nothing is sent before a connection opens, so that any call may wait so.
    pub async fn get_within(&self, window: Duration) -> Result<PooledSession> {
        let mut window = Window::new(window);
        loop {
            let unrefreshed = match &self.2 {
                Some(fresh) => fresh.password().await.err(),
                None => None,
            };
            match (self.0.get().await, unrefreshed) {
                (Ok(session), _) => return Ok(session),
                (Err(PoolError::Backend(_)), Some(credential)) => {
                    return Err(
                        credential.attach(metalake_errors_transport::report::FrameKind::operation(
                            "the catalog's credential",
                        )),
                    );
                }
                (Err(e), _) if passes(&e) && window.wait().await => {}
                (Err(e), _) => return Err(self.failure(e)),
            }
        }
    }

    /// The Postgres the pool connects to, as an error names it: its user, first host and port, and database; never a
    /// password.
    fn postgres(&self) -> String {
        let config = &self.3.config;
        let host = match config.get_hosts().first() {
            Some(tokio_postgres::config::Host::Tcp(name)) => name.clone(),
            #[cfg(unix)]
            Some(tokio_postgres::config::Host::Unix(path)) => path.display().to_string(),
            None => String::new(),
        };
        let port = config.get_ports().first().copied().unwrap_or(5432);
        let user = config.get_user().map(|u| format!("{u}@")).unwrap_or_default();
        let database = config.get_dbname().unwrap_or_default();
        format!("postgres://{user}{host}:{port}/{database}")
    }

    fn failure(&self, e: PoolError) -> Error {
        match e {
            // Postgres's own answer (a password refused) is its condition; any other failure here is the connection
            // not opening (TLS, the network), with all it says of why.
            PoolError::Backend(e) if e.as_db_error().is_some() => crate::entrada::postgres(e),
            PoolError::Backend(e) => Error::new(PostgresConnectFailed::new(Cause::of_chain(e))),
            PoolError::Timeout(TimeoutType::Wait) => {
                let size = self.0.status().max_size;
                Error::new(PostgresPoolTimeout::new(
                    self.postgres(),
                    i64::try_from(size).unwrap_or(i64::MAX),
                    self.1,
                ))
            }
            e => Error::new(PostgresConnectFailed::new(Cause::of(e))),
        }
    }
}

/// A connection listening on a channel ([`Pool::listen`]). Dropped, it closes.
pub struct Listener {
    _client: Client,
    receive: mpsc::UnboundedReceiver<String>,
}

impl fmt::Debug for Listener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Listener").finish_non_exhaustive()
    }
}

impl Listener {
    /// The next notification's payload; none once the connection is lost.
    pub async fn next(&mut self) -> Option<String> {
        self.receive.recv().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(string: &str) -> tokio_postgres::Config {
        noticing_silence(string.parse().unwrap())
    }

    #[test]
    fn a_silent_server_is_noticed_unless_the_string_says_otherwise() {
        let ours = config("host=h user=u");
        assert_eq!(ours.get_connect_timeout(), Some(&CONNECT));
        assert_eq!(ours.get_tcp_user_timeout(), Some(&UNACKNOWLEDGED));
        assert_eq!(ours.get_keepalives_idle(), PROBE_AFTER);
        assert_eq!(ours.get_keepalives_interval(), Some(PROBE_EVERY));
        assert_eq!(ours.get_keepalives_retries(), Some(PROBES));

        let theirs = config("host=h user=u connect_timeout=40 keepalives_idle=60");
        assert_eq!(theirs.get_connect_timeout(), Some(&Duration::from_secs(40)));
        assert_eq!(theirs.get_keepalives_idle(), Duration::from_secs(60));
    }
}
