use metalake_iceberg::vend::azure::Azure;
use metalake_iceberg::vend::{Access, Minter};

type Failure = Box<dyn std::error::Error>;

fn set(name: &str) -> bool {
    std::env::var(name).is_ok_and(|value| !value.is_empty())
}

fn unchecked(request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    request
        .header("x-ms-version", "2026-10-06")
        .header(
            "x-ms-date",
            chrono::Utc::now().format("%a, %d %b %Y %H:%M:%S GMT").to_string(),
        )
        .header("authorization", "SharedKey devstoreaccount1:unchecked")
}

async fn sas(directory: &str, access: Access) -> Result<String, Failure> {
    let prefix = format!("abfss://lake@devstoreaccount1.dfs.core.windows.net/{directory}/");
    let minted = Azure::from_env().mint(&prefix, access).await?;
    Ok(minted.config["adls.sas-token.devstoreaccount1.dfs.core.windows.net"].clone())
}

async fn narrowed(blobs: &str) -> Result<(), Failure> {
    let client = reqwest::Client::new();
    unchecked(client.put(format!("{blobs}/lake?restype=container")))
        .send()
        .await?;
    for blob in ["db/t/a.parquet", "db/t2/a.parquet"] {
        let put = unchecked(client.put(format!("{blobs}/lake/{blob}")))
            .header("x-ms-blob-type", "BlockBlob")
            .body("rows");
        assert!(put.send().await?.status().is_success(), "{blob} written");
    }
    let get = |blob: &str, sas: &str| client.get(format!("{blobs}/lake/{blob}?{sas}")).send();
    let put = |blob: &str, sas: &str| {
        client
            .put(format!("{blobs}/lake/{blob}?{sas}"))
            .header("x-ms-blob-type", "BlockBlob")
            .header("x-ms-version", "2026-10-06")
            .body("rows")
            .send()
    };

    let read = sas("db/t", Access::Read).await?;
    assert_eq!(get("db/t/a.parquet", &read).await?.status(), 200, "its table's file");
    assert_eq!(get("db/t2/a.parquet", &read).await?.status(), 403, "another table's");
    assert_eq!(
        put("db/t/b.parquet", &read).await?.status(),
        403,
        "a reader does not write"
    );
    let write = sas("db/t", Access::ReadWrite).await?;
    assert_eq!(put("db/t/b.parquet", &write).await?.status(), 201, "a writer does");
    assert_eq!(
        put("db/t2/b.parquet", &write).await?.status(),
        403,
        "not into another table"
    );
    Ok(())
}

#[tokio::test]
async fn rest11_azure_sas_narrowed() -> Result<(), Failure> {
    match std::env::var("METALAKE_TEST_AZURE_BLOB_ENDPOINT") {
        Ok(blobs) if set("AZURE_STORAGE_USE_EMULATOR") => narrowed(&blobs).await,
        _ => {
            eprintln!(
                "no emulator signed for by its key: METALAKE_TEST_AZURE_BLOB_ENDPOINT, AZURE_STORAGE_USE_EMULATOR"
            );
            Ok(())
        }
    }
}

#[tokio::test]
async fn rest11_azure_user_delegation_sas_narrowed() -> Result<(), Failure> {
    match std::env::var("METALAKE_TEST_AZURE_BLOB_ENDPOINT") {
        Ok(blobs) if set("AZURE_STORAGE_TOKEN") => {
            let sas = sas("db/t", Access::Read).await?;
            assert!(sas.contains("skoid="), "signed with a delegated key: {sas}");
            narrowed(&blobs).await
        }
        _ => {
            eprintln!("no emulator reached by an identity: METALAKE_TEST_AZURE_BLOB_ENDPOINT, AZURE_STORAGE_TOKEN");
            Ok(())
        }
    }
}
