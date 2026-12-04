use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use deadpool_postgres::{ClientWrapper, Connect, Hook, HookError, Manager, ManagerConfig, RecyclingMethod, Runtime};
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use tokio::sync::{Mutex, mpsc};
use tokio_postgres::{AsyncMessage, Client};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::{Error, ErrorKind, Result, tls};

const WAIT: Duration = Duration::from_secs(60);
const MARGIN: Duration = Duration::from_secs(60);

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
            .map_err(|e: tokio_postgres::Error| Error::new(ErrorKind::Postgres, e.to_string()))?;
        // Unix sockets only on Unix; elsewhere hosts are names or addresses
        #[allow(clippy::unnecessary_find_map)]
        let host = config.get_hosts().iter().find_map(|host| match host {
            tokio_postgres::config::Host::Tcp(name) => Some(name.clone()),
            #[cfg(unix)]
            tokio_postgres::config::Host::Unix(_) => None,
        });
        let host = host.ok_or_else(|| Error::new(ErrorKind::Postgres, "the connection string names no host"))?;
        let user = config
            .get_user()
            .ok_or_else(|| Error::new(ErrorKind::Postgres, "the connection string names no user"))?
            .to_string();
        let port = config.get_ports().first().copied().unwrap_or(5432);
        Ok(Self { host, port, user })
    }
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
            .map_err(|e: tokio_postgres::Error| Error::new(ErrorKind::Postgres, e.to_string()))?;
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
            .build()
            .map_err(|e| Error::new(ErrorKind::Postgres, e.to_string()))?;
        Ok(Self(pool, wait, fresh, opener))
    }

    pub async fn listen(&self, channel: &str) -> Result<Listener> {
        let mut config = self.3.config.clone();
        if let Some(fresh) = &self.2 {
            config.password(
                fresh
                    .password()
                    .await
                    .map_err(|e| e.context("the catalog's credential"))?,
            );
        }
        let (client, mut connection) = config.connect(self.3.tls.clone()).await?;
        let (send, receive) = mpsc::unbounded_channel();
        // drive the connection here to read notifications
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
            .await?;
        Ok(Listener {
            _client: client,
            receive,
        })
    }

    pub fn close(&self) {
        self.0.close();
    }

    pub async fn get(&self) -> Result<PooledSession> {
        let unrefreshed = match &self.2 {
            Some(fresh) => fresh.password().await.err(),
            None => None,
        };
        self.0.get().await.map_err(|e| match (e, unrefreshed) {
            (deadpool_postgres::PoolError::Backend(_), Some(credential)) => {
                credential.context("the catalog's credential")
            }
            (e, _) => self.failure(e),
        })
    }

    fn failure(&self, e: deadpool_postgres::PoolError) -> Error {
        match e {
            deadpool_postgres::PoolError::Backend(e) => Error::from(e),
            deadpool_postgres::PoolError::Timeout(_) => {
                let (wait, size) = (self.1.as_secs_f64(), self.0.status().max_size);
                Error::new(
                    ErrorKind::Postgres,
                    format!("no connection of {size} came free in {wait}s"),
                )
            }
            e => Error::new(ErrorKind::Unknown, e.to_string()),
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
