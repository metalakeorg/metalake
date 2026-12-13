//! A lake's remote paths in SQL (§13.5): prefixes of stores outside the warehouse whose files tables register in place
//! and read, each with the name of the credential its reader resolves. Read by the client before DataFusion, as a
//! catalog's verbs are ([`crate::catalogs_sql`]). They are the lake's, not a ref's: each is a commit on main.
//!
//! ```sql
//! CREATE REMOTE PATH acme URL 's3://acme/datos/' CREDENTIAL acme;
//! REGISTER TABLE ventas FROM 's3://acme/datos/ventas';   -- its files stay where they are
//! SHOW REMOTE PATHS;
//! DROP REMOTE PATH acme;                                  -- once no table holds a file under it
//! ```

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use metalake::RemotePath;
use metalake_errors::InvalidStatementSyntax;

use crate::words::Words;
use crate::{Error, Lake, Prepared, Result};

/// A remote path's verb, as a statement says it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemotePathVerb {
    Create {
        name: String,
        url: String,
        credential: String,
    },
    Drop {
        name: String,
    },
    Show,
}

/// The remote path verb a text says, if it says one. `CREATE REMOTE PATH`, `DROP REMOTE PATH` and `SHOW REMOTE PATHS`
/// start no other statement, so a text that starts so is this or is refused.
pub fn remote_path_verb_of(text: &str) -> Result<Option<RemotePathVerb>> {
    let Some(mut words) = Words::of(text) else {
        return Ok(None);
    };
    let (first, second) = (words.keyword(), words.keyword());
    let refused = || Error::new(InvalidStatementSyntax::new().statement(text));
    let verb = match (first.as_deref(), second.as_deref()) {
        (Some("CREATE"), Some("REMOTE")) => {
            if !words.take("PATH") {
                return Err(refused());
            }
            let name = words.name("a remote path")?;
            if !words.take("URL") {
                return Err(refused());
            }
            let url = words.string("URL")?;
            if !words.take("CREDENTIAL") {
                return Err(refused());
            }
            RemotePathVerb::Create {
                name,
                url,
                credential: words.name("CREDENTIAL")?,
            }
        }
        (Some("DROP"), Some("REMOTE")) => {
            if !words.take("PATH") {
                return Err(refused());
            }
            RemotePathVerb::Drop {
                name: words.name("a remote path")?,
            }
        }
        (Some("SHOW"), Some("REMOTE")) => {
            if !words.take("PATHS") {
                return Err(refused());
            }
            RemotePathVerb::Show
        }
        _ => return Ok(None),
    };
    words.end()?;
    Ok(Some(verb))
}

/// Runs a verb on the lake, and answers its rows. After a change, the lake's storages, and its sessions', read under
/// the remote paths as they are now.
pub async fn run(lake: &Lake, verb: RemotePathVerb) -> Result<Prepared> {
    match verb {
        RemotePathVerb::Show => rows(&lake.catalog.remote_paths().await?),
        RemotePathVerb::Create { name, url, credential } => {
            let created = lake.catalog.create_remote_path(&name, &url, &credential).await?;
            lake.reload_remote_paths().await?;
            rows(&[created])
        }
        RemotePathVerb::Drop { name } => {
            let dropped: Vec<RemotePath> = lake
                .catalog
                .remote_paths()
                .await?
                .into_iter()
                .filter(|p| p.name == name)
                .collect();
            lake.catalog.drop_remote_path(&name).await?;
            lake.reload_remote_paths().await?;
            rows(&dropped)
        }
    }
}

fn rows(paths: &[RemotePath]) -> Result<Prepared> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("url", DataType::Utf8, false),
        Field::new("credential", DataType::Utf8, false),
    ]));
    let column = |f: fn(&RemotePath) -> &str| -> ArrayRef {
        Arc::new(paths.iter().map(|p| Some(f(p))).collect::<StringArray>())
    };
    let columns = vec![column(|p| &p.name), column(|p| &p.url), column(|p| &p.credential)];
    let batch = RecordBatch::try_new(schema.clone(), columns).map_err(|e| {
        Error::new(metalake_errors::ArrowBatchBuildFailed::new(metalake_errors::Cause::of(
            e,
        )))
    })?;
    Prepared::from_batches(schema, vec![batch])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn verb(text: &str) -> RemotePathVerb {
        remote_path_verb_of(text).unwrap().unwrap()
    }

    #[test]
    fn remote_path_verbs_read() {
        assert_eq!(
            verb("create remote path Acme url 's3://acme/datos/' credential acme_key;"),
            RemotePathVerb::Create {
                name: "acme".into(),
                url: "s3://acme/datos/".into(),
                credential: "acme_key".into()
            }
        );
        assert_eq!(
            verb("DROP REMOTE PATH acme"),
            RemotePathVerb::Drop { name: "acme".into() }
        );
        assert_eq!(verb("show remote paths"), RemotePathVerb::Show);
        assert_eq!(remote_path_verb_of("create table t (k int)").unwrap(), None);
        for refused in [
            "create remote path acme 's3://acme/'",
            "create remote path acme url 's3://acme/'",
            "drop remote acme",
            "show remote path",
            "create remote path acme url 's3://acme/' credential k extra",
        ] {
            assert!(remote_path_verb_of(refused).is_err(), "{refused}");
        }
    }
}
