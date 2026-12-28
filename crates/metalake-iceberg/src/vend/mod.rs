use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

pub mod azure;
pub mod gcs;
pub mod s3;
mod sigv4;

use futures_util::future::BoxFuture;
use metalake_errors::CloudCredentialFailed;
pub use metalake_errors_transport::report::Report;

use crate::wire::credentials::StorageCredential;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Access {
    Read,
    ReadWrite,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Minted {
    pub config: BTreeMap<String, String>,
    pub expires_at_ms: i64,
}

pub type NotMinted = Report;

pub(crate) fn env_var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

pub(crate) fn option_var<'a>(options: &'a [(String, String)]) -> impl Fn(&str) -> Option<String> + 'a {
    move |name: &str| {
        let key = name.to_ascii_lowercase();
        options
            .iter()
            .find(|(k, v)| *k == key && !v.is_empty())
            .map(|(_, v)| v.clone())
    }
}

pub(crate) fn configured<B, K: std::str::FromStr>(
    builder: B,
    options: &[(String, String)],
    with: impl Fn(B, K, &str) -> B,
) -> B {
    options.iter().fold(builder, |b, (k, v)| match k.parse::<K>() {
        Ok(key) => with(b, key, v),
        Err(_) => b,
    })
}

pub(crate) fn not_minted(provider: &str) -> CloudCredentialFailed {
    CloudCredentialFailed::new().provider(provider)
}

pub trait Minter: Send + Sync {
    fn mint<'a>(&'a self, prefix: &'a str, access: Access) -> BoxFuture<'a, Result<Minted, NotMinted>>;
}

const MARGIN_MS: i64 = 5 * 60 * 1000;

#[derive(Clone)]
pub struct Vendor {
    minters: HashMap<String, Arc<dyn Minter>>,
    kept: Arc<Mutex<HashMap<(String, Access), Minted>>>,
    remote: metalake::RemotePaths,
    remote_minter: RemoteMinter,
}

pub type RemoteMinter = Arc<dyn Fn(&str, &[(String, String)]) -> Option<Arc<dyn Minter>> + Send + Sync>;

fn remote_minters() -> RemoteMinter {
    Arc::new(
        |scheme: &str, options: &[(String, String)]| -> Option<Arc<dyn Minter>> {
            match scheme {
                "s3" | "s3a" => Some(Arc::new(s3::S3::from_options(options))),
                "gs" => Some(Arc::new(gcs::Gcs::from_options(options))),
                "abfs" | "abfss" | "az" | "azure" => Some(Arc::new(azure::Azure::from_options(options))),
                _ => None,
            }
        },
    )
}

impl Default for Vendor {
    fn default() -> Self {
        Self {
            minters: HashMap::new(),
            kept: Arc::default(),
            remote: metalake::RemotePaths::default(),
            remote_minter: remote_minters(),
        }
    }
}

impl std::fmt::Debug for Vendor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut schemes: Vec<&String> = self.minters.keys().collect();
        schemes.sort();
        f.debug_struct("Vendor").field("schemes", &schemes).finish()
    }
}

impl Vendor {
    pub fn with(mut self, scheme: &str, minter: Arc<dyn Minter>) -> Self {
        self.minters.insert(scheme.to_string(), minter);
        self
    }

    pub fn with_remote(mut self, remote: metalake::RemotePaths) -> Self {
        self.remote = remote;
        self
    }

    pub fn with_remote_minter(mut self, minter: RemoteMinter) -> Self {
        self.remote_minter = minter;
        self
    }

    pub async fn vend_remote(&self, source: &str, refresh: Option<&str>) -> Result<Vec<StorageCredential>, NotMinted> {
        let Some(path) = self.remote.holding(source) else {
            return Ok(Vec::new());
        };
        let prefix = prefix(source);
        let key = (prefix.clone(), Access::Read);
        let kept = self.kept.lock().expect("kept credentials").get(&key).cloned();
        let minted = match kept.filter(|m| m.expires_at_ms - MARGIN_MS > now_ms()) {
            Some(minted) => minted,
            None => {
                let credential = self.remote.resolve(&path).await?;
                let Some(minter) = scheme(source).and_then(|s| (self.remote_minter)(s, &credential.options)) else {
                    return Ok(Vec::new());
                };
                let minted = minter.mint(&prefix, Access::Read).await?;
                self.kept.lock().expect("kept credentials").insert(key, minted.clone());
                minted
            }
        };
        let mut config = minted.config;
        if let Some(refresh) = refresh {
            config.insert(refresh_key(source).to_string(), refresh.to_string());
        }
        Ok(vec![StorageCredential { prefix, config }])
    }

    pub fn serves_remote(&self, source: &str) -> bool {
        self.remote.holding(source).is_some()
    }

    fn minter(&self, location: &str) -> Option<&Arc<dyn Minter>> {
        self.minters.get(scheme(location)?)
    }

    pub fn serves(&self, location: &str) -> bool {
        self.minter(location).is_some()
    }

    pub async fn vend(
        &self,
        location: &str,
        access: Access,
        refresh: Option<&str>,
    ) -> Result<Vec<StorageCredential>, NotMinted> {
        let Some(minter) = self.minter(location) else {
            return Ok(Vec::new());
        };
        let prefix = prefix(location);
        let key = (prefix.clone(), access);
        let kept = self.kept.lock().expect("kept credentials").get(&key).cloned();
        let minted = match kept.filter(|m| m.expires_at_ms - MARGIN_MS > now_ms()) {
            Some(minted) => minted,
            None => {
                let minted = minter.mint(&prefix, access).await?;
                self.kept.lock().expect("kept credentials").insert(key, minted.clone());
                minted
            }
        };
        let mut config = minted.config;
        if let Some(refresh) = refresh {
            config.insert(refresh_key(location).to_string(), refresh.to_string());
        }
        Ok(vec![StorageCredential { prefix, config }])
    }
}

pub(crate) fn element<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    let open = format!("<{name}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&format!("</{name}>"))? + start;
    Some(xml[start..end].trim())
}

fn scheme(location: &str) -> Option<&str> {
    location.split_once("://").map(|(scheme, _)| scheme)
}

pub fn prefix(location: &str) -> String {
    format!("{}/", location.trim_end_matches('/'))
}

fn refresh_key(location: &str) -> &'static str {
    match scheme(location) {
        Some("gs") => "gcs.oauth2.refresh-credentials-endpoint",
        Some("abfs" | "abfss" | "wasb" | "wasbs") => "adls.refresh-credentials-endpoint",
        _ => "client.refresh-credentials-endpoint",
    }
}

fn now_ms() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
}

pub fn refresh_path(namespace: &str, table: &str) -> String {
    format!(
        "v1/namespaces/{}/tables/{}/credentials",
        encoded(namespace),
        encoded(table)
    )
}

fn encoded(segment: &str) -> String {
    segment
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => (b as char).to_string(),
            other => format!("%{other:02X}"),
        })
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    pub(crate) struct Fake {
        pub(crate) minted: AtomicUsize,
        pub(crate) lasting: i64,
    }

    impl Minter for Fake {
        fn mint<'a>(&'a self, prefix: &'a str, access: Access) -> BoxFuture<'a, Result<Minted, NotMinted>> {
            Box::pin(async move {
                self.minted.fetch_add(1, Ordering::SeqCst);
                let config = BTreeMap::from([
                    ("fake.prefix".to_string(), prefix.to_string()),
                    ("fake.access".to_string(), format!("{access:?}")),
                ]);
                Ok(Minted {
                    config,
                    expires_at_ms: now_ms() + self.lasting,
                })
            })
        }
    }

    fn fake_vendor(lasting: i64) -> (Vendor, Arc<Fake>) {
        let fake = Arc::new(Fake {
            minted: AtomicUsize::new(0),
            lasting,
        });
        (Vendor::default().with("s3", fake.clone()), fake)
    }

    #[tokio::test]
    async fn vend_by_store() {
        let (vendor, _) = fake_vendor(3_600_000);
        assert!(vendor.serves("s3://bucket/lake/db/t"));
        assert!(!vendor.serves("file:///tmp/lake/db/t"), "a local table vends none");
        let none = vendor
            .vend("file:///tmp/lake/db/t", Access::ReadWrite, Some("r"))
            .await
            .unwrap();
        assert!(none.is_empty());

        let vended = vendor
            .vend("s3://bucket/lake/db/t", Access::Read, Some("v1/x"))
            .await
            .unwrap();
        assert_eq!(vended.len(), 1);
        assert_eq!(
            vended[0].prefix, "s3://bucket/lake/db/t/",
            "a directory, not a name's start"
        );
        assert_eq!(vended[0].config["fake.access"], "Read");
        assert_eq!(vended[0].config["client.refresh-credentials-endpoint"], "v1/x");
        let staged = vendor.vend("s3://bucket/lake/db/t", Access::Read, None).await.unwrap();
        assert!(
            !staged[0].config.contains_key("client.refresh-credentials-endpoint"),
            "none to refresh by, for a table not committed"
        );
    }

    #[tokio::test]
    async fn vend_kept_while_lasting() {
        let (vendor, fake) = fake_vendor(3_600_000);
        for _ in 0..3 {
            vendor.vend("s3://b/t", Access::ReadWrite, Some("r")).await.unwrap();
        }
        assert_eq!(fake.minted.load(Ordering::SeqCst), 1, "kept while it lasts");
        vendor.vend("s3://b/t", Access::Read, Some("r")).await.unwrap();
        vendor.vend("s3://b/other", Access::ReadWrite, Some("r")).await.unwrap();
        assert_eq!(fake.minted.load(Ordering::SeqCst), 3, "one per prefix and access");

        let (vendor, fake) = fake_vendor(MARGIN_MS / 2);
        vendor.vend("s3://b/t", Access::ReadWrite, Some("r")).await.unwrap();
        vendor.vend("s3://b/t", Access::ReadWrite, Some("r")).await.unwrap();
        assert_eq!(fake.minted.load(Ordering::SeqCst), 2, "minted again near its expiry");
    }

    #[test]
    fn refresh_key_by_store() {
        assert_eq!(refresh_key("s3://b/t"), "client.refresh-credentials-endpoint");
        assert_eq!(refresh_key("gs://b/t"), "gcs.oauth2.refresh-credentials-endpoint");
        assert_eq!(
            refresh_key("abfss://c@a.dfs.core.windows.net/t"),
            "adls.refresh-credentials-endpoint"
        );
    }

    #[test]
    fn refresh_path_encoded() {
        assert_eq!(refresh_path("db", "t"), "v1/namespaces/db/tables/t/credentials");
        assert_eq!(
            refresh_path("a\u{1f}b", "my table"),
            "v1/namespaces/a%1Fb/tables/my%20table/credentials"
        );
    }

    #[test]
    fn prefix_is_directory() {
        assert_eq!(prefix("s3://b/lake/t"), "s3://b/lake/t/");
        assert_eq!(prefix("s3://b/lake/t/"), "s3://b/lake/t/");
    }
}
