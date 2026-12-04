mod common;

use common::url;
use metalake::{Catalog, CatalogConfig};

const KEPT: &str = "tt1_kept";
const REFUSED: &str = "tt1_refused";

#[tokio::test]
async fn tt1_commit_time_kept_then_lost() {
    match std::env::var("METALAKE_TT1").as_deref() {
        Ok("kept") => kept().await,
        Ok("lost") => lost().await,
        _ => {}
    }
}

async fn kept() {
    let config = CatalogConfig::new(url(), KEPT).warehouse("memory:///tt1");
    let catalog = Catalog::init(config, None).await.unwrap();
    assert!(catalog.keeps_commit_time());
    let main = catalog.branch("main").await.unwrap();
    main.transaction().create_namespace(&["shop"]).commit().await.unwrap();
}

async fn lost() {
    let config = CatalogConfig::new(url(), REFUSED).warehouse("memory:///tt1");
    let refused = Catalog::init(config.clone(), None).await.unwrap_err().to_string();
    assert!(
        refused.starts_with("Unsupported (TT-1): this Postgres keeps no commit timestamps"),
        "{refused}"
    );
    let none = Catalog::connect(config).await.unwrap_err().to_string();
    assert!(none.contains("does not exist"), "{none}");

    let catalog = Catalog::connect(CatalogConfig::new(url(), KEPT)).await.unwrap();
    assert!(!catalog.keeps_commit_time());
    let main = catalog.branch("main").await.unwrap();
    let names =
        |rows: Vec<metalake_pg::records::NamespaceRow>| rows.into_iter().map(|r| r.namespace).collect::<Vec<_>>();
    let before = names(main.namespaces().await.unwrap());
    assert!(before.contains(&vec!["shop".to_string()]), "{before:?}");
    let write = main
        .transaction()
        .create_namespace(&["more"])
        .commit()
        .await
        .unwrap_err()
        .to_string();
    assert!(write.starts_with("Unsupported (TT-1)"), "{write}");
    assert_eq!(names(main.namespaces().await.unwrap()), before);
}
