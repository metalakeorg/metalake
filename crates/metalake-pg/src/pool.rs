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

const WAIT: Duration = Duration::from_secs(60);
const MARGIN: Duration = Duration::from_secs(60);

const CONNECT: Duration = Duration::from_secs(5);
const OPEN: Duration = Duration::from_secs(30);
const UNACKNOWLEDGED: Duration = Duration::from_secs(15);
const PROBE_AFTER: Duration = Duration::from_secs(10);
const PROBE_EVERY: Duration = Duration::from_secs(5);
const PROBES: u32 = 3;
const DRIVER_PROBE_AFTER: Duration = Duration::from_secs(2 * 60 * 60);

const NO_JIT: &str = "set jit = off";

pub type PooledSession = deadpool_postgres::Client;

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

pub trait Credential: Send + Sync + fmt::Debug {
    fn password(&self) -> BoxFuture<'_, Result<Password>>;
}

#[derive(Debug)]
struct Fresh {
    credential: Arc<dyn Credential>,
    current: Mutex<Option<Password>>,
}

impl Fresh {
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub host: String,
    pub port: u16,
    pub user: String,
}

impl Target {
    pub fn of(url: &str) -> Result<Self> {
        let (rest, tls) = tls::split(url)?;
        let config: tokio_postgres::Config = tls
            .driver_string(&rest)
            .parse()
            .map_err(|e: tokio_postgres::Error| Error::new(PostgresConnectionStringParseFailed::new(Cause::of(e))))?;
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
            return e.kind() != io::ErrorKind::InvalidData;
        }
        cause = e.source();
    }
    false
}

struct Opener {
    config: tokio_postgres::Config,
    tls: MakeRustlsConnect,
}

#[derive(Clone)]
pub struct Pool(deadpool_postgres::Pool, Duration, Option<Arc<Fresh>>, Arc<Opener>);

impl fmt::Debug for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pool").field("status", &self.0.status()).finish()
    }
}

impl Pool {
    pub fn new(url: &str, size: usize) -> Result<Self> {
        Self::waiting(url, size, WAIT)
    }

    pub fn waiting(url: &str, size: usize, wait: Duration) -> Result<Self> {
        Self::connecting(url, size, wait, None)
    }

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

    pub fn close(&self) {
        self.0.close();
    }

    pub async fn get(&self) -> Result<PooledSession> {
        self.get_within(Duration::ZERO).await
    }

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
