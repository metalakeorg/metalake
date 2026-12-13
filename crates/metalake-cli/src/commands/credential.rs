//! `metalake credential`: the credentials of remote paths named in the lake's file, answered as the rows `credential
//! list` gives. Nothing is reached but the file.

use std::path::Path;

use metalake_client::{Credential, CredentialValue, Error, LakeFile, Prepared, credential_rows};
use metalake_errors::InvalidCliArguments;

use crate::args::CredentialVerb;
use crate::out::Out;

pub async fn run(verb: &CredentialVerb, dir: Option<&Path>, out: &Out) -> Result<(), Error> {
    let file = LakeFile::find(dir)?;
    let shown = match verb {
        CredentialVerb::Add(add) => {
            let mut options = Credential::new();
            for (given, env) in add
                .options
                .iter()
                .map(|o| (o, false))
                .chain(add.options_env.iter().map(|o| (o, true)))
            {
                let Some((key, value)) = given.split_once('=') else {
                    let why = format!("{given}: an option is KEY=VALUE");
                    let flag = if env { "option-env" } else { "option" };
                    return Err(Error::new(
                        InvalidCliArguments::new()
                            .argument(flag)
                            .cause(metalake_errors::Cause::foreign(why)),
                    ));
                };
                let value = if env {
                    CredentialValue::Env { env: value.into() }
                } else {
                    CredentialValue::Given(value.into())
                };
                options.insert(key.into(), value);
            }
            file.add_credential(&add.name, &options)?;
            [(add.name.clone(), options)].into()
        }
        CredentialVerb::List => file.credentials()?,
        CredentialVerb::Remove(credential) => {
            file.remove_credential(&credential.name)?;
            return Ok(());
        }
    };
    let (schema, batch) = credential_rows(&shown)?;
    out.rows(Prepared::from_batches(schema, vec![batch])?.read()?).await
}
