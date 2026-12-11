//! `metalake engine`: the engines named in the lake's file, answered as the rows `engine list` gives. Nothing is reached
//! but the file.

use std::path::Path;

use metalake_client::{EngineConfig, EngineKind, Engines, Error, LakeFile, Link, Prepared, engine_rows};
use metalake_errors::EngineCheckFailed;

use crate::args::EngineVerb;
use crate::out::Out;

pub async fn run(verb: &EngineVerb, dir: Option<&Path>, out: &Out) -> Result<(), Error> {
    let file = LakeFile::find(dir)?;
    let shown: Engines = match verb {
        EngineVerb::Add(add) => {
            let config = EngineConfig {
                kind: EngineKind::parse(&add.kind)?,
                url: add.url.clone(),
                user: add.user.clone(),
                token_env: add.token_env.clone(),
                password_env: add.password_env.clone(),
                catalog: add.catalog.clone(),
                lake_url: add.lake_url.clone(),
                mode: add
                    .mode
                    .as_deref()
                    .map(metalake_client::RuntimeMode::parse)
                    .transpose()?,
            };
            file.add_engine(&add.name, &config, add.replace)?;
            Engines::from([(add.name.clone(), config)])
        }
        EngineVerb::List => file.engines()?,
        EngineVerb::Remove(engine) => {
            file.remove_engine(&engine.name)?;
            return Ok(());
        }
        EngineVerb::Check(engine) => {
            let checked = file.engine(&engine.name)?.check().await;
            let (schema, batch) = checked.rows(&engine.name)?;
            out.rows(Prepared::from_batches(schema, vec![batch])?.read()?).await?;
            if checked.holds() {
                return Ok(());
            }
            // The first link that fails is the cause; a lake not asked, as the engine names no lake_url, says so.
            let failed = EngineCheckFailed::new(&engine.name);
            return Err(match (&checked.engine, &checked.lake) {
                (Link::Fails(e), _) | (_, Link::Fails(e)) => Error::with_cause(failed, e.clone()),
                _ => Error::new(failed.option("lake_url").lake_not_checked()),
            });
        }
    };
    let (schema, batch) = engine_rows(&shown)?;
    out.rows(Prepared::from_batches(schema, vec![batch])?.read()?).await
}
