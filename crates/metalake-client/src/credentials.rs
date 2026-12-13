//! A lake's credentials for its remote paths (§13.5), named in its `metalake.toml` as `[credentials.<name>]`: each key
//! an option of `object_store` (`aws_access_key_id`, `aws_region`…), its value given as it is or as
//! `{ env = "VARIABLE" }`, read from the environment when a remote path's store is opened. A remote path's row keeps
//! the name; no secret is written.
//!
//! ```toml
//! [credentials.acme]
//! aws_region = "eu-west-1"
//! aws_access_key_id = { env = "ACME_KEY_ID" }
//! aws_secret_access_key = { env = "ACME_SECRET" }
//! ```

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use metalake::{CredentialResolver, StoreCredential};
use metalake_errors::{Cause, RemotePathCredentialUnresolved};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

/// An option's value: as it is, or the variable of the environment that holds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CredentialValue {
    Given(String),
    Env { env: String },
}

/// One credential: its options, by key.
pub type Credential = BTreeMap<String, CredentialValue>;

/// The credentials a lake's file names, by name.
pub type Credentials = BTreeMap<String, Credential>;

/// Resolves a remote path's credential by its name in the lake's file, reading the file and the environment then: a
/// credential named after a session began serves it.
#[derive(Debug, Clone, Default)]
pub struct TomlResolver {
    credentials: Credentials,
    file: Option<PathBuf>,
}

/// What a lake's file says of credentials, whatever else it says.
#[derive(Deserialize)]
struct FileCredentials {
    #[serde(default)]
    credentials: Credentials,
}

impl TomlResolver {
    /// These credentials, and no file.
    pub fn new(credentials: Credentials) -> Self {
        Self {
            credentials,
            file: None,
        }
    }

    /// The credentials of the lake's file at `file`, read each time one is resolved.
    pub fn of_file(file: PathBuf) -> Self {
        Self {
            credentials: Credentials::new(),
            file: Some(file),
        }
    }

    fn options(&self, credential: &str, url: &str) -> metalake::Result<Vec<(String, String)>> {
        let unresolved = || RemotePathCredentialUnresolved::new(credential, url);
        let read = self.file.as_ref().map(|file| {
            std::fs::read_to_string(file)
                .ok()
                .and_then(|text| toml::from_str::<FileCredentials>(&text).ok())
                .map(|f| f.credentials)
                .unwrap_or_default()
        });
        let credentials = read.as_ref().unwrap_or(&self.credentials);
        let Some(options) = credentials.get(credential) else {
            return Err(metalake::Error::new(unresolved().not_found()));
        };
        options
            .iter()
            .map(|(key, value)| match value {
                CredentialValue::Given(value) => Ok((key.clone(), value.clone())),
                CredentialValue::Env { env } => std::env::var(env).map(|v| (key.clone(), v)).map_err(|_| {
                    let why = format!("{key}: the variable {env} is not set");
                    metalake::Error::new(unresolved().cause(Cause::foreign(why)).not_found())
                }),
            })
            .collect()
    }
}

impl CredentialResolver for TomlResolver {
    fn resolve<'a>(&'a self, credential: &'a str, url: &'a str) -> BoxFuture<'a, metalake::Result<StoreCredential>> {
        let options = self.options(credential, url);
        async move {
            Ok(StoreCredential {
                options: options?,
                expires_at: None,
            })
        }
        .boxed()
    }
}

/// The credentials as rows: each one's name and options, a variable as `$VARIABLE`.
pub fn credential_rows(credentials: &Credentials) -> Result<(SchemaRef, RecordBatch)> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("options", DataType::Utf8, false),
    ]));
    let names: ArrayRef = Arc::new(credentials.keys().map(|n| Some(n.clone())).collect::<StringArray>());
    let options: ArrayRef = Arc::new(
        credentials
            .values()
            .map(|options| {
                let said: Vec<String> = options
                    .iter()
                    .map(|(key, value)| match value {
                        CredentialValue::Given(value) => format!("{key}={value}"),
                        CredentialValue::Env { env } => format!("{key}=${env}"),
                    })
                    .collect();
                Some(said.join(", "))
            })
            .collect::<StringArray>(),
    );
    let batch = RecordBatch::try_new(schema.clone(), vec![names, options])
        .map_err(|e| Error::new(metalake_errors::ArrowBatchBuildFailed::new(Cause::of(e))))?;
    Ok((schema, batch))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolver() -> TomlResolver {
        let credential: Credential = [
            ("aws_region".to_string(), CredentialValue::Given("eu-west-1".into())),
            (
                "aws_access_key_id".to_string(),
                CredentialValue::Env {
                    env: "METALAKE_TEST_ACME_KEY_ID".into(),
                },
            ),
        ]
        .into();
        TomlResolver::new([("acme".to_string(), credential)].into())
    }

    #[tokio::test]
    async fn a_credential_s_options_given_and_from_the_environment() {
        // SAFETY: a variable only this test reads.
        unsafe { std::env::set_var("METALAKE_TEST_ACME_KEY_ID", "AKIA") };
        let resolved = resolver().resolve("acme", "s3://acme/datos/").await.unwrap();
        assert_eq!(
            resolved.options,
            [
                ("aws_access_key_id".to_string(), "AKIA".to_string()),
                ("aws_region".to_string(), "eu-west-1".to_string())
            ]
        );
        assert_eq!(resolved.expires_at, None);
    }

    #[tokio::test]
    async fn a_credential_not_named_or_a_variable_not_set_is_not_found() {
        let refused = resolver().resolve("other", "s3://other/x/").await.unwrap_err();
        assert_eq!(
            refused.condition().name(),
            "REMOTE_PATH_CREDENTIAL_UNRESOLVED.NOT_FOUND"
        );
        let unset = TomlResolver::new(
            [(
                "acme".to_string(),
                [(
                    "aws_secret_access_key".to_string(),
                    CredentialValue::Env {
                        env: "METALAKE_TEST_NEVER_SET".into(),
                    },
                )]
                .into(),
            )]
            .into(),
        );
        let refused = unset.resolve("acme", "s3://acme/datos/").await.unwrap_err();
        assert_eq!(
            refused.condition().name(),
            "REMOTE_PATH_CREDENTIAL_UNRESOLVED.NOT_FOUND"
        );
        assert!(refused.to_string().contains("METALAKE_TEST_NEVER_SET"), "{refused}");
    }

    #[test]
    fn a_credential_reads_from_toml_and_lists_without_secrets() {
        let credentials: Credentials = toml::from_str(
            r#"
            [acme]
            aws_region = "eu-west-1"
            aws_secret_access_key = { env = "ACME_SECRET" }
            "#,
        )
        .unwrap();
        let (_, batch) = credential_rows(&credentials).unwrap();
        let options = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(
            options.value(0),
            "aws_region=eu-west-1, aws_secret_access_key=$ACME_SECRET"
        );
    }
}
