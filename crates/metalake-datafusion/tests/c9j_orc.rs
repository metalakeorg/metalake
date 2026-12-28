#[path = "../../metalake/tests/common/mod.rs"]
mod common;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use bytes::Bytes;
use common::{fresh_schema, url};
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::DFParser;
use metalake::{Catalog, CatalogConfig, Storage};
use metalake_datafusion::MetaLake;
use metalake_errors_transport::report::Report;

const HIVE_ORC: &[u8] = include_bytes!("data/hive_top_clientes.orc");

struct Lake {
    engine: MetaLake,
    context: SessionContext,
}

impl Lake {
    async fn run(&self, sql: &str) -> datafusion::error::Result<Vec<RecordBatch>> {
        let mut statements = DFParser::parse_sql(sql)?;
        let statement = statements.pop_front().expect("a statement");
        self.engine.execute(&self.context, statement).await?.collect().await
    }

    async fn count(&self, sql: &str) -> i64 {
        let batches = self.run(sql).await.unwrap();
        batches[0].column(0).as_primitive::<Int64Type>().value(0)
    }
}

#[tokio::test]
async fn c9j_read_orc_into_a_table() -> Result<(), Box<dyn std::error::Error>> {
    let catalog = Catalog::init(
        CatalogConfig::new(url(), fresh_schema()).warehouse("memory:///wh"),
        None,
    )
    .await?;
    let storage = Storage::in_memory();
    storage
        .put("memory:///hive/top_clientes/000000_0", Bytes::from_static(HIVE_ORC))
        .await?;
    storage
        .put("memory:///hive/top_clientes/_SUCCESS", Bytes::new())
        .await?;
    storage
        .put(
            "memory:///hive/pedidos/delta_0000001_0000001_0000/bucket_00000",
            Bytes::from_static(HIVE_ORC),
        )
        .await?;
    storage
        .put("memory:///hive/part/dt=1/000000_0", Bytes::from_static(HIVE_ORC))
        .await?;
    let engine = MetaLake::new(catalog, storage).await?;
    let context = engine.context()?;
    let lake = Lake { engine, context };

    assert_eq!(
        lake.count("select count(*) from read_orc('/hive/top_clientes')").await,
        100
    );
    assert_eq!(
        lake.count("select min(puesto) + max(puesto) * 1000 from read_orc('/hive/top_clientes')")
            .await,
        100_001
    );

    lake.run("create schema db").await?;
    lake.run("create table db.top as select * from read_orc('/hive/top_clientes')")
        .await?;
    assert_eq!(lake.count("select count(*) from db.top").await, 100);
    assert_eq!(
        lake.count(
            "select count(*) from db.top t join read_orc('/hive/top_clientes') o on t.cliente_id = o.cliente_id"
        )
        .await,
        100
    );

    for (path, condition) in [
        ("/hive/pedidos", "UNSUPPORTED_ORC_LAYOUT.HIVE_ACID"),
        ("/hive/part", "UNSUPPORTED_ORC_LAYOUT.SUBDIRECTORIES"),
        ("/nothing", "REGISTER_FILES_NOT_FOUND"),
    ] {
        let refused = lake
            .run(&format!("select * from read_orc('{path}')"))
            .await
            .unwrap_err();
        let r = Report::downcast(&refused).unwrap_or_else(|| panic!("{path}: {refused}"));
        assert_eq!(r.condition().name(), condition, "{path}");
        assert_eq!(r.param("path").as_deref(), Some(path), "{path}");
    }
    Ok(())
}
