use std::fmt;
use std::path::PathBuf;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures_util::future::BoxFuture;
use metalake_pg::{Credential, Password};
use ring::rand::SystemRandom;
use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};
use serde::Deserialize;

use super::{error, failed, http};

const SCOPE: &str = "https://www.googleapis.com/auth/sqlservice.login";
const TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
const METADATA: &str = "http://metadata.google.internal";

#[derive(Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Identity {
    ServiceAccount {
        client_email: String,
        private_key: String,
        #[serde(default)]
        private_key_id: String,
        #[serde(default = "token_uri")]
        token_uri: String,
    },
    AuthorizedUser {
        client_id: String,
        client_secret: String,
        refresh_token: String,
        #[serde(default = "token_uri")]
        token_uri: String,
    },
}

fn token_uri() -> String {
    TOKEN_URI.into()
}

impl fmt::Debug for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ServiceAccount { client_email, .. } => f
                .debug_struct("ServiceAccount")
                .field("client_email", client_email)
                .finish_non_exhaustive(),
            Self::AuthorizedUser { client_id, .. } => f
                .debug_struct("AuthorizedUser")
                .field("client_id", client_id)
                .finish_non_exhaustive(),
        }
    }
}

#[derive(Debug)]
pub(crate) struct Gcp {
    identity: Result<Option<Identity>, metalake_pg::Error>,
    metadata: String,
}

impl Gcp {
    pub(crate) fn from_env() -> Self {
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
        let named = var("GOOGLE_SERVICE_ACCOUNT").or_else(|| var("GOOGLE_APPLICATION_CREDENTIALS"));
        let identity = match (var("GOOGLE_SERVICE_ACCOUNT_KEY"), named) {
            (Some(json), _) => read(&json, "GOOGLE_SERVICE_ACCOUNT_KEY").map(Some),
            (None, Some(path)) => std::fs::read_to_string(&path)
                .map_err(|e| {
                    error(
                        failed("gcp-iam")
                            .path(path.as_str())
                            .cause(metalake_errors::Cause::of(e))
                            .own_credential(),
                    )
                })
                .and_then(|json| read(&json, &path))
                .map(Some),
            (None, None) => Ok(gcloud_default().and_then(|(path, json)| read(&json, &path).ok())),
        };
        let metadata = var("GCE_METADATA_HOST").map_or_else(|| METADATA.to_string(), |host| format!("http://{host}"));
        Self { identity, metadata }
    }

    async fn mint(&self) -> metalake_pg::Result<Password> {
        let client = http::client();
        match self.identity.clone()? {
            Some(Identity::ServiceAccount {
                client_email,
                private_key,
                private_key_id,
                token_uri,
            }) => {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                let assertion = jwt(
                    &client_email,
                    &private_key,
                    &private_key_id,
                    &token_uri,
                    now,
                    Asked::Scope(SCOPE),
                )?;
                let form = [
                    ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                    ("assertion", assertion.as_str()),
                ];
                let body = http::json(client.post(&token_uri).form(&form), "gcp-iam", "token-service").await?;
                http::token(&body, "gcp-iam")
            }
            Some(Identity::AuthorizedUser {
                client_id,
                client_secret,
                refresh_token,
                token_uri,
            }) => {
                let form = [
                    ("grant_type", "refresh_token"),
                    ("client_id", client_id.as_str()),
                    ("client_secret", client_secret.as_str()),
                    ("refresh_token", refresh_token.as_str()),
                ];
                let body = http::json(client.post(&token_uri).form(&form), "gcp-iam", "token-service").await?;
                http::token(&body, "gcp-iam")
            }
            None => {
                let url = format!(
                    "{}/computeMetadata/v1/instance/service-accounts/default/token",
                    self.metadata
                );
                let request = client
                    .get(&url)
                    .query(&[("scopes", SCOPE)])
                    .header("Metadata-Flavor", "Google");
                http::token(&http::json(request, "gcp-iam", "metadata-server").await?, "gcp-iam")
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Asked<'a> {
    Scope(&'a str),
    Audience(&'a str),
}

const ID_TOKEN_LIFE: std::time::Duration = std::time::Duration::from_secs(55 * 60);

impl Gcp {
    pub(crate) async fn id_token(&self, audience: &str) -> metalake_pg::Result<Password> {
        let client = http::client();
        let body = match self.identity.clone()? {
            Some(Identity::ServiceAccount {
                client_email,
                private_key,
                private_key_id,
                token_uri,
            }) => {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                let assertion = jwt(
                    &client_email,
                    &private_key,
                    &private_key_id,
                    &token_uri,
                    now,
                    Asked::Audience(audience),
                )?;
                let form = [
                    ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                    ("assertion", assertion.as_str()),
                ];
                http::json(client.post(&token_uri).form(&form), "gcp-iam", "token-service").await?
            }
            Some(Identity::AuthorizedUser {
                client_id,
                client_secret,
                refresh_token,
                token_uri,
            }) => {
                let form = [
                    ("grant_type", "refresh_token"),
                    ("client_id", client_id.as_str()),
                    ("client_secret", client_secret.as_str()),
                    ("refresh_token", refresh_token.as_str()),
                ];
                http::json(client.post(&token_uri).form(&form), "gcp-iam", "token-service").await?
            }
            None => {
                let url = format!(
                    "{}/computeMetadata/v1/instance/service-accounts/default/identity",
                    self.metadata
                );
                let request = client
                    .get(&url)
                    .query(&[("audience", audience), ("format", "full")])
                    .header("Metadata-Flavor", "Google");
                http::json(request, "gcp-iam", "metadata-server").await?
            }
        };
        let value = body["id_token"]
            .as_str()
            .or(body.as_str())
            .filter(|t| !t.is_empty())
            .ok_or_else(|| error(failed("gcp-iam").part("id_token").malformed_answer()))?
            .to_string();
        Ok(Password {
            value,
            expires: Some(std::time::Instant::now() + ID_TOKEN_LIFE),
        })
    }
}

impl Credential for Gcp {
    fn password(&self) -> BoxFuture<'_, metalake_pg::Result<Password>> {
        Box::pin(self.mint())
    }
}

fn read(json: &str, from: &str) -> metalake_pg::Result<Identity> {
    serde_json::from_str(json).map_err(|e| {
        error(
            failed("gcp-iam")
                .path(from)
                .cause(metalake_errors::Cause::of(e))
                .service_account_key(),
        )
    })
}

fn gcloud_default() -> Option<(String, String)> {
    let file = default_file()?;
    let json = std::fs::read_to_string(&file).ok()?;
    Some((file.display().to_string(), json))
}

pub(super) fn default_file() -> Option<PathBuf> {
    let file = gcloud_dir(|name| std::env::var_os(name))?.join("application_default_credentials.json");
    file.is_file().then_some(file)
}

fn gcloud_dir(var: impl Fn(&str) -> Option<std::ffi::OsString>) -> Option<PathBuf> {
    if let Some(dir) = var("CLOUDSDK_CONFIG").filter(|d| !d.is_empty()) {
        return Some(PathBuf::from(dir));
    }
    let base = if cfg!(windows) {
        PathBuf::from(var("APPDATA")?)
    } else {
        PathBuf::from(var("HOME")?).join(".config")
    };
    Some(base.join("gcloud"))
}

fn jwt(
    email: &str,
    key_pem: &str,
    key_id: &str,
    audience: &str,
    now: u64,
    asked: Asked<'_>,
) -> metalake_pg::Result<String> {
    let header = serde_json::json!({"alg": "RS256", "typ": "JWT", "kid": key_id});
    let mut claims = serde_json::json!({"iss": email, "aud": audience, "iat": now, "exp": now + 3600});
    match asked {
        Asked::Scope(scope) => claims["scope"] = scope.into(),
        Asked::Audience(target) => claims["target_audience"] = target.into(),
    }
    let signed = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.to_string()),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    let der = pem_der(key_pem)?;
    let pair = RsaKeyPair::from_pkcs8(&der).map_err(|e| {
        error(
            failed("gcp-iam")
                .part("key")
                .cause(metalake_errors::Cause::of(e))
                .service_account_key(),
        )
    })?;
    let mut signature = vec![0; pair.public().modulus_len()];
    pair.sign(
        &RSA_PKCS1_SHA256,
        &SystemRandom::new(),
        signed.as_bytes(),
        &mut signature,
    )
    .map_err(|_| error(failed("gcp-iam").part("signature").service_account_key()))?;
    Ok(format!("{signed}.{}", URL_SAFE_NO_PAD.encode(signature)))
}

fn pem_der(pem: &str) -> metalake_pg::Result<Vec<u8>> {
    let body: String = pem.lines().filter(|l| !l.starts_with("-----")).collect();
    base64::engine::general_purpose::STANDARD
        .decode(body.trim())
        .map_err(|e| {
            error(
                failed("gcp-iam")
                    .part("pem")
                    .cause(metalake_errors::Cause::of(e))
                    .service_account_key(),
            )
        })
}

#[cfg(test)]
mod tests {
    use ring::signature::{RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};

    use super::*;

    const KEY: &str = include_str!("gcp_test_key.pem");

    fn account(token_uri: &str) -> Gcp {
        Gcp {
            identity: Ok(Some(Identity::ServiceAccount {
                client_email: "lake@p.iam.gserviceaccount.com".into(),
                private_key: KEY.into(),
                private_key_id: "k1".into(),
                token_uri: token_uri.into(),
            })),
            metadata: "http://127.0.0.1:9".into(),
        }
    }

    #[test]
    fn jwt_signed_for_cloud_sql() {
        let token = jwt(
            "a@p.iam.gserviceaccount.com",
            KEY,
            "k1",
            TOKEN_URI,
            1000,
            Asked::Scope(SCOPE),
        )
        .unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        let claims: serde_json::Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
        assert_eq!(claims["scope"], SCOPE);
        assert_eq!(
            (claims["iat"].as_u64(), claims["exp"].as_u64()),
            (Some(1000), Some(4600))
        );
        let pair = RsaKeyPair::from_pkcs8(&pem_der(KEY).unwrap()).unwrap();
        let public = UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, pair.public().as_ref());
        let signed = format!("{}.{}", parts[0], parts[1]);
        public
            .verify(signed.as_bytes(), &URL_SAFE_NO_PAD.decode(parts[2]).unwrap())
            .unwrap();
    }

    #[test]
    fn gcloud_dir_named_by_cloudsdk_config() {
        let vars = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| pairs.iter().find(|(k, _)| *k == name).map(|(_, v)| (*v).into())
        };
        let named = gcloud_dir(vars(&[
            ("CLOUDSDK_CONFIG", "/etc/gcloud"),
            ("HOME", "/h"),
            ("APPDATA", "/a"),
        ]));
        assert_eq!(
            named,
            Some(PathBuf::from("/etc/gcloud")),
            "it names the directory itself"
        );
        let default = gcloud_dir(vars(&[("HOME", "/h"), ("APPDATA", "/a")])).unwrap();
        assert!(default.ends_with("gcloud") && default.starts_with(if cfg!(windows) { "/a" } else { "/h/.config" }));
    }

    #[test]
    fn secrets_not_printed() {
        let printed = format!("{:?}", account("http://t"));
        assert!(printed.contains("lake@p.iam.gserviceaccount.com"), "{printed}");
        assert!(
            !printed.contains("PRIVATE KEY") && !printed.contains(&KEY[40..80]),
            "{printed}"
        );
    }

    #[tokio::test]
    async fn service_account_exchanged() {
        let (address, got) = http::tests::answering(200, r#"{"access_token":"ya29.x","expires_in":3599}"#);
        let password = account(&format!("{address}/token")).mint().await.unwrap();
        assert_eq!(password.value, "ya29.x");
        let request = got.recv().unwrap();
        assert!(request.starts_with("POST /token "), "{request}");
        assert!(request.contains("grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&assertion="));
    }

    #[tokio::test]
    async fn metadata_server_asked_for_the_scope() {
        let (address, got) = http::tests::answering(200, r#"{"access_token":"m","expires_in":"100"}"#);
        let gcp = Gcp {
            identity: Ok(None),
            metadata: address,
        };
        assert_eq!(gcp.mint().await.unwrap().value, "m");
        let request = got.recv().unwrap().to_ascii_lowercase();
        assert!(
            request.contains("service-accounts/default/token?scopes=https%3a%2f%2fwww.googleapis.com"),
            "{request}"
        );
        assert!(request.contains("metadata-flavor: google"));
    }

    #[tokio::test]
    async fn id_token_of_a_service_account_for_an_audience() {
        let (address, got) = http::tests::answering(200, r#"{"id_token":"eyJ.id.t"}"#);
        let token = account(&format!("{address}/token"))
            .id_token("https://pipelines.run.app")
            .await
            .unwrap();
        assert_eq!(token.value, "eyJ.id.t");
        let request = got.recv().unwrap();
        let assertion = request.rsplit("assertion=").next().unwrap();
        let claims: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(assertion.split('.').nth(1).unwrap()).unwrap()).unwrap();
        assert_eq!(claims["target_audience"], "https://pipelines.run.app");
        assert!(claims.get("scope").is_none(), "{claims}");
    }

    #[tokio::test]
    async fn id_token_of_the_metadata_server() {
        let (address, got) = http::tests::answering(200, "eyJ.meta.t");
        let gcp = Gcp {
            identity: Ok(None),
            metadata: address,
        };
        assert_eq!(gcp.id_token("https://p.run.app").await.unwrap().value, "eyJ.meta.t");
        let request = got.recv().unwrap().to_ascii_lowercase();
        assert!(
            request.contains("service-accounts/default/identity?audience=https%3a%2f%2fp.run.app&format=full"),
            "{request}"
        );
        assert!(request.contains("metadata-flavor: google"));
    }

    #[tokio::test]
    async fn refusal_said() {
        let (address, _got) = http::tests::answering(400, r#"{"error":"invalid_grant","error_description":"bad"}"#);
        let refused = account(&address).mint().await.unwrap_err().to_string();
        assert!(
            refused.contains("(token service refused)") && refused.ends_with(": bad"),
            "{refused}"
        );
    }
}
