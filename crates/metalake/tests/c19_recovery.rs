//! The core goes on when its Postgres goes away: a proxy stands between the catalog and the server, and cuts what
//! passes, swallows the answers or refuses connections, while a connection of the test's own looks at the catalog.
//! What a proxy cannot do is a network gone silent, since the system below it goes on acknowledging: how long that is
//! waited for is checked in `metalake-pg`'s `pool`.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_schema::{DataType, Field, Schema};
use common::{condition, fresh_schema, refused_as, url};
use futures_util::TryStreamExt;
use metalake::{Catalog, CatalogConfig, NewTable, Outcome, Table};
use metalake_pg::records::FileAdd;
use metalake_pg::{Pool, PooledSession};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Network {
    Up,
    /// What the server answers goes nowhere.
    Mute,
    /// A connection is closed as soon as it opens.
    Down,
}

/// The network between the catalog and its server.
struct Proxy {
    port: u16,
    /// The state, and how many times everything open was cut.
    state: Arc<watch::Sender<(Network, u32)>>,
}

impl Proxy {
    async fn start() -> Result<Self, Error> {
        let (host, port) = (part("host"), part("port").parse::<u16>()?);
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let here = listener.local_addr()?.port();
        let state = Arc::new(watch::channel((Network::Up, 0)).0);
        let seen = state.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let state = seen.subscribe();
                if state.borrow().0 != Network::Down {
                    let host = host.clone();
                    tokio::spawn(async move { relay(client, &host, port, state).await });
                }
            }
        });
        Ok(Self { port: here, state })
    }

    fn set(&self, network: Network) {
        self.state.send_modify(|s| s.0 = network);
    }

    /// Closes every connection open now.
    fn cut(&self) {
        self.state.send_modify(|s| s.1 += 1);
    }

    /// The test's server, through here.
    fn url(&self) -> String {
        url()
            .split_whitespace()
            .map(|pair| match pair.split_once('=') {
                Some(("host", _)) => "host=127.0.0.1".into(),
                Some(("port", _)) => format!("port={}", self.port),
                _ => pair.to_string(),
            })
            .collect::<Vec<_>>()
            .join(" ")
    }
}

async fn relay(mut client: TcpStream, host: &str, port: u16, mut state: watch::Receiver<(Network, u32)>) {
    let Ok(mut server) = TcpStream::connect((host, port)).await else {
        return;
    };
    let cuts = state.borrow().1;
    let (mut asked, mut answered) = (vec![0; 65536], vec![0; 65536]);
    loop {
        tokio::select! {
            n = client.read(&mut asked) => match n {
                Ok(n) if n > 0 && server.write_all(&asked[..n]).await.is_ok() => {}
                _ => return,
            },
            n = server.read(&mut answered) => match n {
                Ok(n) if n > 0 => {
                    if state.borrow().0 == Network::Up && client.write_all(&answered[..n]).await.is_err() {
                        return;
                    }
                }
                _ => return,
            },
            changed = state.changed() => if changed.is_err() || state.borrow().1 != cuts {
                return;
            },
        }
    }
}

/// A value of `DATABASE_URL`, as `sql/test.sh` writes it.
fn part(key: &str) -> String {
    url()
        .split_whitespace()
        .find_map(|pair| pair.strip_prefix(&format!("{key}=")).map(str::to_string))
        .unwrap_or_else(|| panic!("DATABASE_URL names no {key}"))
}

/// A catalog reached through a proxy, with one table of no files, and the test's own way to its server.
struct Lake {
    schema: String,
    proxy: Proxy,
    catalog: Catalog,
    table: Table,
    server: PooledSession,
}

impl Lake {
    async fn new(recovery: Duration) -> Result<Self, Error> {
        let (schema, proxy) = (fresh_schema(), Proxy::start().await?);
        Catalog::init(CatalogConfig::new(url(), &schema).warehouse("memory:///wh"), None).await?;
        let catalog = Catalog::connect(CatalogConfig::new(proxy.url(), &schema).recovery(recovery)).await?;
        let main = catalog.branch("main").await?;
        let keys = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
        let (tx, _) = main.transaction().create_namespace(&["db"]).create_table(NewTable {
            namespace: &["db"],
            name: "t",
            schema: &keys,
            location: None,
            cluster_key: vec!["k"],
            partitioning: vec![],
            properties: vec![],
        })?;
        tx.commit().await?;
        let table = main.table(&["db"], "t").await?;
        let server = Pool::new(&url(), 1)?.get().await?;
        Ok(Self {
            schema,
            proxy,
            catalog,
            table,
            server,
        })
    }

    fn file(&self, name: &str) -> FileAdd {
        FileAdd {
            table_id: self.table.id(),
            file_id: None,
            path: Some(format!("{}/data/{name}.parquet", self.table.location())),
            spec_id: 0,
            partition: json!([]),
            sort_order_id: None,
            record_count: 10,
            file_size: 1000,
            footer_size: 100,
            first_row_id: None,
            stat_field_ids: vec![1],
            lower: vec![Some(metalake::bounds::long(0))],
            upper: vec![Some(metalake::bounds::long(9))],
            null_count: vec![Some(0)],
            nan_count: vec![None],
            value_count: None,
            content: None,
            footer: None,
        }
    }

    /// A commit of one file through the proxy, on a task of its own.
    fn committing(&self, name: &str, key: Option<i64>) -> tokio::task::JoinHandle<metalake::Result<Outcome>> {
        let (catalog, file) = (self.catalog.clone(), self.file(name));
        tokio::spawn(async move {
            let mut tx = catalog.branch("main").await?.transaction().append([file]);
            if let Some(version) = key {
                tx = tx.idempotent("writer", version);
            }
            tx.commit().await
        })
    }

    /// The files the table holds, seen past the proxy.
    async fn files(&self) -> Result<i64, Error> {
        let count = format!("select count(*) from \"{}\".data_file", self.schema);
        Ok(self.server.query_one(&count, &[]).await?.get(0))
    }

    async fn last_commit(&self) -> Result<i64, Error> {
        let last = format!("select max(commit_seq) from \"{}\".commit", self.schema);
        Ok(self.server.query_one(&last, &[]).await?.get(0))
    }

    /// The server's process that a commit of this catalog waits in, once one waits for a lock.
    async fn waiting(&self) -> Result<i32, Error> {
        let blocked = format!(
            "select pid from pg_stat_activity where wait_event_type = 'Lock' and query like '%\"{}\".commit(%'",
            self.schema
        );
        for _ in 0..500 {
            if let Some(row) = self.server.query_opt(&blocked, &[]).await? {
                return Ok(row.get(0));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Err("no commit came to wait".into())
    }

    /// Starts a commit that a lock holds, ends its server's process in the middle, and frees the lock.
    async fn commit_cut_midway(&self, key: Option<i64>) -> Result<metalake::Result<Outcome>, Error> {
        let holder = Pool::new(&url(), 1)?.get().await?;
        holder
            .batch_execute(&format!("begin; select * from \"{}\".head for update", self.schema))
            .await?;
        let commit = self.committing("midway", key);
        let pid = self.waiting().await?;
        self.server
            .query_one("select pg_terminate_backend($1)", &[&pid])
            .await?;
        tokio::time::sleep(Duration::from_millis(200)).await;
        holder.batch_execute("rollback").await?;
        Ok(commit.await?)
    }
}

const RECOVERY: Duration = Duration::from_secs(30);

#[tokio::test]
async fn a_commit_with_a_key_cut_midway_applies_once() -> Result<(), Error> {
    // With no window too: one connection cut does not mean that the server went away.
    for recovery in [RECOVERY, Duration::ZERO] {
        let lake = Lake::new(recovery).await?;
        let outcome = lake.commit_cut_midway(Some(1)).await??;
        assert!(matches!(outcome, Outcome::Committed(_)), "{outcome:?}");
        assert_eq!((lake.files().await?, lake.last_commit().await?), (1, outcome.seq()));
    }
    Ok(())
}

/// A commit that took effect, and whose server does not come back in time to say so, is in doubt: not one that was
/// never sent.
#[tokio::test]
async fn a_commit_that_gives_up_after_it_was_sent_is_in_doubt() -> Result<(), Error> {
    let lake = Lake::new(Duration::from_secs(1)).await?;
    let (main, file) = (lake.catalog.branch("main").await?, lake.file("doubt"));
    let before = lake.last_commit().await?;
    lake.proxy.set(Network::Mute);
    let commit = tokio::spawn(async move { main.transaction().append([file]).idempotent("w", 1).commit().await });
    while lake.last_commit().await? == before {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    lake.proxy.set(Network::Down);
    lake.proxy.cut();
    let refused = refused_as(commit.await?);
    assert_eq!(refused.as_deref(), Some("POSTGRES_CONNECTION_LOST"));
    assert_eq!(lake.files().await?, 1);
    Ok(())
}

#[tokio::test]
async fn a_commit_without_a_key_cut_midway_is_in_doubt_and_not_repeated() -> Result<(), Error> {
    let lake = Lake::new(RECOVERY).await?;
    let refused = refused_as(lake.commit_cut_midway(None).await?);
    assert_eq!(refused.as_deref(), Some("POSTGRES_CONNECTION_LOST"));
    assert_eq!(lake.files().await?, 0);
    Ok(())
}

/// The commit took effect and its answer never came: the repeat answers the first one's sequence.
#[tokio::test]
async fn a_commit_whose_answer_was_lost_is_found_by_its_key() -> Result<(), Error> {
    let lake = Lake::new(RECOVERY).await?;
    let before = lake.last_commit().await?;
    let holder = Pool::new(&url(), 1)?.get().await?;
    holder
        .batch_execute(&format!("begin; select * from \"{}\".head for update", lake.schema))
        .await?;
    let commit = lake.committing("answer", Some(1));
    lake.waiting().await?;
    lake.proxy.set(Network::Mute);
    holder.batch_execute("rollback").await?;
    let applied = loop {
        match lake.last_commit().await? {
            seq if seq > before => break seq,
            _ => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    };
    assert!(!commit.is_finished());
    lake.proxy.set(Network::Up);
    lake.proxy.cut();
    assert_eq!(commit.await??, Outcome::AlreadyApplied(applied));
    assert_eq!(lake.files().await?, 1);
    Ok(())
}

/// As while a managed Postgres fails over: what is asked meanwhile waits, with a key or without one, since nothing
/// was sent.
#[tokio::test]
async fn reads_and_commits_wait_for_a_server_that_is_away() -> Result<(), Error> {
    let lake = Lake::new(RECOVERY).await?;
    lake.proxy.set(Network::Down);
    lake.proxy.cut();
    // The pool sees its connections closed, or the commit without a key would be sent on one, and be in doubt.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let reader = lake.catalog.clone();
    let read = tokio::spawn(async move { reader.refs().await });
    let (keyed, bare) = (lake.committing("keyed", Some(1)), lake.committing("bare", None));
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!read.is_finished() && !keyed.is_finished() && !bare.is_finished());
    lake.proxy.set(Network::Up);
    assert_eq!(read.await??.len(), 1);
    assert!(matches!(keyed.await??, Outcome::Committed(_)));
    assert!(matches!(bare.await??, Outcome::Committed(_)));
    assert_eq!(lake.files().await?, 2);
    Ok(())
}

/// A read sent whose answer does not come is asked again, a plan too while none of its files came.
#[tokio::test]
async fn reads_whose_answer_was_lost_are_repeated() -> Result<(), Error> {
    let lake = Lake::new(RECOVERY).await?;
    lake.committing("one", None).await??;
    let table = lake.catalog.branch("main").await?.table(&["db"], "t").await?;
    lake.proxy.set(Network::Mute);
    let (catalog, scanned) = (lake.catalog.clone(), table.clone());
    let refs = tokio::spawn(async move { catalog.refs().await });
    let catalog = lake.catalog.clone();
    let plan = tokio::spawn(async move {
        let files = metalake::Scan::new(&catalog, &scanned).plan().await?;
        files.try_collect::<Vec<_>>().await
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!refs.is_finished() && !plan.is_finished());
    lake.proxy.set(Network::Up);
    lake.proxy.cut();
    assert_eq!(refs.await??.len(), 1);
    assert_eq!(plan.await??.len(), 1);
    Ok(())
}

/// The window ends, and with none a call fails as the server is found away.
#[tokio::test]
async fn a_call_gives_up_when_its_window_ends() -> Result<(), Error> {
    for (recovery, least, most) in [(0, 0, 1500), (1500, 500, 4000)] {
        let lake = Lake::new(Duration::from_millis(recovery)).await?;
        lake.proxy.set(Network::Down);
        lake.proxy.cut();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let from = Instant::now();
        let refused = lake.catalog.refs().await.unwrap_err();
        let took = from.elapsed().as_millis();
        assert_eq!(condition(&refused).as_deref(), Some("POSTGRES_CONNECT_FAILED"));
        assert!((least..most).contains(&took), "{recovery} ms of window, {took} ms");
    }
    Ok(())
}

/// A database that is not there will not be there later: no window waits for it.
#[tokio::test]
async fn what_waiting_does_not_mend_fails_at_once() -> Result<(), Error> {
    let nowhere = url().replace(&format!("dbname={}", part("dbname")), "dbname=no_such_database");
    let from = Instant::now();
    let refused = Pool::new(&nowhere, 1)?.get_within(RECOVERY).await.unwrap_err();
    assert_eq!(condition(&refused).as_deref(), Some("POSTGRES_CONNECT_FAILED"));
    assert!(from.elapsed() < Duration::from_secs(5), "{:?}", from.elapsed());
    Ok(())
}
