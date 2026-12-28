use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use metalake::{NamespaceRow, Ref};
use metalake_errors::{
    CatalogAlreadyExists, CatalogNotEmpty, CatalogNotFound, InvalidCatalogName, InvalidStatementSyntax,
};
use serde_json::json;

use crate::words::Words;
use crate::{Error, Prepared, Result};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogVerb {
    Create { name: String, if_not_exists: bool },
    Drop { name: String, if_exists: bool },
    Show,
}

pub fn catalog_verb_of(text: &str) -> Result<Option<CatalogVerb>> {
    let Some(mut words) = Words::of(text) else {
        return Ok(None);
    };
    let (first, second) = (words.keyword(), words.keyword());
    let verb = match (first.as_deref(), second.as_deref()) {
        (Some("CREATE"), Some("CATALOG")) => {
            let if_not_exists = words.take("IF");
            if if_not_exists && !(words.take("NOT") && words.take("EXISTS")) {
                return Err(Error::new(InvalidStatementSyntax::new().statement(text)));
            }
            CatalogVerb::Create {
                name: words.name("a catalog")?,
                if_not_exists,
            }
        }
        (Some("DROP"), Some("CATALOG")) => {
            let if_exists = words.take("IF");
            if if_exists && !words.take("EXISTS") {
                return Err(Error::new(InvalidStatementSyntax::new().statement(text)));
            }
            CatalogVerb::Drop {
                name: words.name("a catalog")?,
                if_exists,
            }
        }
        (Some("SHOW"), Some("CATALOGS")) => CatalogVerb::Show,
        _ => return Ok(None),
    };
    words.end()?;
    Ok(Some(verb))
}

pub(crate) async fn catalogs(on: &Ref) -> Result<Vec<String>> {
    Ok(catalogs_in(&on.namespaces().await?))
}

pub(crate) fn catalogs_in(rows: &[NamespaceRow]) -> Vec<String> {
    let mut names: Vec<String> = rows
        .iter()
        .filter(|row| row.namespace.len() == 1)
        .map(|row| row.namespace[0].clone())
        .collect();
    names.sort();
    names.dedup();
    names
}

pub async fn run(on: &Ref, verb: CatalogVerb) -> Result<Prepared> {
    match verb {
        CatalogVerb::Show => rows("name", catalogs(on).await?),
        CatalogVerb::Create { name, if_not_exists } => {
            check_name(&name)?;
            if catalogs(on).await?.contains(&name) {
                if if_not_exists {
                    return rows("name", vec![name]);
                }
                return Err(Error::new(CatalogAlreadyExists::new(name).r#ref(on.name().to_string())));
            }
            on.writable()?;
            on.transaction().create_namespace(&[&name]).commit().await?;
            rows("name", vec![name])
        }
        CatalogVerb::Drop { name, if_exists } => {
            if !catalogs(on).await?.contains(&name) {
                if if_exists {
                    return rows("deleted", Vec::new());
                }
                return Err(Error::new(CatalogNotFound::new(name).r#ref(on.name().to_string())));
            }
            let inside = on
                .namespaces()
                .await?
                .into_iter()
                .any(|row| row.namespace.len() > 1 && row.namespace[0] == name);
            if inside {
                return Err(Error::new(CatalogNotEmpty::new(name)));
            }
            on.writable()?;
            let change = json!({"namespace": [name], "drop": true});
            on.transaction().change_namespace(change).commit().await?;
            rows("deleted", vec![name])
        }
    }
}

pub(crate) fn check_name(name: &str) -> Result<()> {
    if name.contains('@') {
        return Err(Error::new(InvalidCatalogName::new(name)));
    }
    Ok(())
}

fn rows(column: &str, names: Vec<String>) -> Result<Prepared> {
    let schema = Arc::new(Schema::new(vec![Field::new(column, DataType::Utf8, false)]));
    let values: ArrayRef = Arc::new(names.into_iter().map(Some).collect::<StringArray>());
    let batch = RecordBatch::try_new(schema.clone(), vec![values]).map_err(|e| {
        metalake_errors_transport::report::Report::new(metalake_errors::ArrowBatchBuildFailed::new(
            metalake_errors::Cause::of(e),
        ))
    })?;
    Prepared::from_batches(schema, vec![batch])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn verb(text: &str) -> CatalogVerb {
        catalog_verb_of(text).unwrap().unwrap()
    }

    #[test]
    fn i7_catalog_verbs_read() {
        assert_eq!(
            verb("create catalog ventas"),
            CatalogVerb::Create {
                name: "ventas".into(),
                if_not_exists: false
            }
        );
        assert_eq!(
            verb("CREATE CATALOG IF NOT EXISTS \"Ventas\";"),
            CatalogVerb::Create {
                name: "Ventas".into(),
                if_not_exists: true
            }
        );
        assert_eq!(
            verb("drop catalog if exists ventas"),
            CatalogVerb::Drop {
                name: "ventas".into(),
                if_exists: true
            }
        );
        assert_eq!(verb("show catalogs"), CatalogVerb::Show);
    }

    #[test]
    fn i7_other_statements_are_not_catalog_verbs() {
        for text in ["create schema demo", "show tables", "drop table t", "select 1"] {
            assert!(catalog_verb_of(text).unwrap().is_none(), "{text}");
        }
        assert!(catalog_verb_of("show catalogs now").is_err());
    }
}
