use std::future::Future;

use tokio_postgres::{GenericClient, Statement};

pub trait Session: Sync {
    fn statement(&self, sql: &str) -> impl Future<Output = Result<Statement, tokio_postgres::Error>> + Send;

    fn client(&self) -> &impl GenericClient;
}

impl Session for tokio_postgres::Client {
    fn statement(&self, sql: &str) -> impl Future<Output = Result<Statement, tokio_postgres::Error>> + Send {
        self.prepare(sql)
    }

    fn client(&self) -> &impl GenericClient {
        self
    }
}

impl Session for tokio_postgres::Transaction<'_> {
    fn statement(&self, sql: &str) -> impl Future<Output = Result<Statement, tokio_postgres::Error>> + Send {
        self.prepare(sql)
    }

    fn client(&self) -> &impl GenericClient {
        self
    }
}

impl Session for deadpool_postgres::Client {
    fn statement(&self, sql: &str) -> impl Future<Output = Result<Statement, tokio_postgres::Error>> + Send {
        self.prepare_cached(sql)
    }

    fn client(&self) -> &impl GenericClient {
        &***self
    }
}

impl Session for deadpool_postgres::Transaction<'_> {
    fn statement(&self, sql: &str) -> impl Future<Output = Result<Statement, tokio_postgres::Error>> + Send {
        self.prepare_cached(sql)
    }

    fn client(&self) -> &impl GenericClient {
        &**self
    }
}
