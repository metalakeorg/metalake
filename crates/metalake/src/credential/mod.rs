use std::sync::Arc;

use metalake_errors::{
    AmbiguousPostgresCredential, BuildFeatureNotEnabled, CannotSendCredentialToUnverifiedPostgres,
    InvalidCredentialMethod,
};
use metalake_pg::Credential;
use metalake_pg::tls::SslMode;

#[cfg(feature = "s3")]
mod aws;
#[cfg(feature = "azure")]
mod azure;
#[cfg(feature = "gcs")]
mod gcp;
#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
mod http;

#[cfg(feature = "gcs")]
pub fn gcloud_default_file() -> Option<std::path::PathBuf> {
    gcp::default_file()
}

#[cfg(feature = "gcs")]
pub async fn google_id_token(audience: &str) -> crate::Result<String> {
    Ok(gcp::Gcp::from_env().id_token(audience).await?.value)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Auth {
    #[default]
    Password,
    AwsIam,
    GcpIam,
    AzureEntra,
}

impl Auth {
    pub const NAMES: [&str; 4] = ["password", "aws-iam", "gcp-iam", "azure-entra"];

    pub fn parse(name: &str) -> crate::Result<Self> {
        Ok(match name {
            "password" => Self::Password,
            "aws-iam" => Self::AwsIam,
            "gcp-iam" => Self::GcpIam,
            "azure-entra" => Self::AzureEntra,
            other => {
                return Err(metalake_pg::Error::new(InvalidCredentialMethod::new(name, other)));
            }
        })
    }

    pub fn named(name: Option<&str>) -> crate::Result<Self> {
        match name.map(str::trim).filter(|n| !n.is_empty()) {
            Some(name) => Self::parse(name),
            None => Ok(Self::Password),
        }
    }

    pub fn from_env() -> crate::Result<Self> {
        Self::named(std::env::var(crate::environment::POSTGRES_AUTH).ok().as_deref())
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Password => "password",
            Self::AwsIam => "aws-iam",
            Self::GcpIam => "gcp-iam",
            Self::AzureEntra => "azure-entra",
        }
    }

    #[cfg_attr(not(feature = "s3"), allow(unused_variables))]
    pub fn credential(self, postgres: &str) -> crate::Result<Option<Arc<dyn Credential>>> {
        #[allow(unused_variables)]
        let unbuilt = |cloud: &str| metalake_pg::Error::new(BuildFeatureNotEnabled::new(cloud).cloud_credential());
        match self {
            Self::Password => Ok(None),
            #[cfg(feature = "s3")]
            Self::AwsIam => Ok(Some(Arc::new(aws::Aws::new(metalake_pg::Target::of(postgres)?)?))),
            #[cfg(not(feature = "s3"))]
            Self::AwsIam => Err(unbuilt("S3").into()),
            #[cfg(feature = "gcs")]
            Self::GcpIam => Ok(Some(Arc::new(gcp::Gcp::from_env()))),
            #[cfg(not(feature = "gcs"))]
            Self::GcpIam => Err(unbuilt("GCS").into()),
            #[cfg(feature = "azure")]
            Self::AzureEntra => Ok(Some(Arc::new(azure::Azure::from_env()))),
            #[cfg(not(feature = "azure"))]
            Self::AzureEntra => Err(unbuilt("Azure").into()),
        }
    }

    pub fn prepared(self, postgres: &str) -> crate::Result<(String, Option<Arc<dyn Credential>>)> {
        if self == Self::Password {
            return Ok((postgres.to_string(), None));
        }
        let name = self.name();
        if crate::environment::has_password(postgres) {
            return Err(metalake_pg::Error::new(
                AmbiguousPostgresCredential::new(name).connection_string_credential(),
            ));
        }
        let (_, tls) = metalake_pg::tls::split(postgres)?;
        let postgres = match (tls.named, tls.mode) {
            (false, _) => with_mode(postgres, "verify-full"),
            (true, mode) if mode >= SslMode::VerifyCa => postgres.to_string(),
            (true, _) => {
                return Err(metalake_pg::Error::new(CannotSendCredentialToUnverifiedPostgres::new(
                    name,
                )));
            }
        };
        let credential = self.credential(&postgres)?;
        Ok((postgres, credential))
    }
}

fn with_mode(postgres: &str, mode: &str) -> String {
    if crate::environment::is_url(postgres) {
        let joiner = if postgres.contains('?') { '&' } else { '?' };
        format!("{postgres}{joiner}sslmode={mode}")
    } else {
        format!("{postgres} sslmode={mode}")
    }
}

#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
pub(crate) fn error(condition: metalake_errors::CloudCredentialFailed) -> metalake_pg::Error {
    metalake_pg::Error::new(condition)
}

#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
pub(crate) fn failed(provider: &str) -> metalake_errors::CloudCredentialFailed {
    metalake_errors::CloudCredentialFailed::new().provider(provider)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        for name in Auth::NAMES {
            assert_eq!(Auth::parse(name).unwrap().name(), name);
        }
        let refused = Auth::parse("kerberos").unwrap_err();
        let report = &refused;
        assert_eq!(report.condition().name(), "INVALID_CREDENTIAL_METHOD");
        assert_eq!(report.param("value").as_deref(), Some("kerberos"));
        assert!(Auth::Password.credential("host=h user=u").unwrap().is_none());
    }

    #[test]
    fn named_defaults_to_password() {
        assert_eq!(Auth::named(None).unwrap(), Auth::Password);
        assert_eq!(Auth::named(Some("")).unwrap(), Auth::Password);
        assert_eq!(Auth::named(Some(" gcp-iam ")).unwrap(), Auth::GcpIam);
        for name in Auth::NAMES {
            assert_eq!(Auth::named(Some(name)).unwrap().name(), name);
        }
        let refused = Auth::named(Some("kerberos")).unwrap_err();
        assert_eq!(
            Some(&refused).map(|r| r.condition().name()),
            Some("INVALID_CREDENTIAL_METHOD".into())
        );
    }

    #[test]
    fn a_token_only_to_a_checked_server() {
        let (kept, none) = Auth::Password.prepared("host=h user=u sslmode=disable").unwrap();
        assert_eq!((kept.as_str(), none.is_none()), ("host=h user=u sslmode=disable", true));

        for auth in [Auth::AwsIam, Auth::GcpIam, Auth::AzureEntra] {
            for (refused, condition) in [
                (
                    "host=h user=u sslmode=require",
                    "CANNOT_SEND_CREDENTIAL_TO_UNVERIFIED_POSTGRES",
                ),
                (
                    "postgresql://u@h/db?sslmode=prefer",
                    "CANNOT_SEND_CREDENTIAL_TO_UNVERIFIED_POSTGRES",
                ),
                (
                    "host=h user=u password=p sslmode=verify-full",
                    "AMBIGUOUS_POSTGRES_CREDENTIAL.CONNECTION_STRING_CREDENTIAL",
                ),
                (
                    "postgresql://u:p@h/db",
                    "AMBIGUOUS_POSTGRES_CREDENTIAL.CONNECTION_STRING_CREDENTIAL",
                ),
            ] {
                let error = auth.prepared(refused).expect_err(refused);
                let report = &error;
                assert_eq!(report.condition().name(), condition, "{refused}");
                assert_eq!(report.param("credential").as_deref(), Some(auth.name()), "{refused}");
            }
        }
    }

    #[cfg(all(feature = "s3", feature = "gcs", feature = "azure"))]
    #[test]
    fn verify_full_unless_named() {
        let (postgres, credential) = Auth::GcpIam.prepared("postgresql://u@h/db").unwrap();
        assert_eq!(postgres, "postgresql://u@h/db?sslmode=verify-full");
        assert!(credential.is_some());
        let (postgres, _) = Auth::AzureEntra.prepared("host=h user=u sslmode=verify-ca").unwrap();
        assert_eq!(postgres, "host=h user=u sslmode=verify-ca");
        let (postgres, _) = Auth::AwsIam
            .prepared("host=db.x.eu-west-1.rds.amazonaws.com user=u")
            .unwrap();
        assert_eq!(
            postgres,
            "host=db.x.eu-west-1.rds.amazonaws.com user=u sslmode=verify-full"
        );
    }
}
