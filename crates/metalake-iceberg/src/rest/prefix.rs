use axum::extract::{FromRequestParts, Request, State as Shared};
use axum::http::request::Parts;
use axum::http::{StatusCode, Uri};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use metalake::path::DEFAULT_CATALOG;
use metalake::{Error, Ref};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};

use super::errors::Failure;
use crate::state::State;

const REFS: &str = "refs";
const SESSIONS: &str = "sessions";
const CATALOGS: &str = "catalogs";

const SEGMENT: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'.').remove(b'_').remove(b'~');

pub(crate) fn prefix_of(name: &str, catalog: &str) -> String {
    format!("{REFS}/{}{}", utf8_percent_encode(name, SEGMENT), in_catalog(catalog))
}

pub(crate) fn session_prefix(id: &str, catalog: &str) -> String {
    format!("{SESSIONS}/{}{}", utf8_percent_encode(id, SEGMENT), in_catalog(catalog))
}

fn in_catalog(catalog: &str) -> String {
    match catalog == DEFAULT_CATALOG {
        true => String::new(),
        false => format!("/{CATALOGS}/{}", utf8_percent_encode(catalog, SEGMENT)),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Catalog(pub(crate) String);

impl Default for Catalog {
    fn default() -> Self {
        Self(DEFAULT_CATALOG.to_string())
    }
}

impl Catalog {
    pub(crate) fn inside<S: AsRef<str>>(&self, levels: &[S]) -> Vec<String> {
        std::iter::once(self.0.clone())
            .chain(levels.iter().map(|l| l.as_ref().to_string()))
            .collect()
    }

    pub(crate) fn outside<'a>(&self, namespace: &'a [String]) -> Option<&'a [String]> {
        match namespace.split_first() {
            Some((first, rest)) if *first == self.0 && !rest.is_empty() => Some(rest),
            _ => None,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Named {
    Ref(String),
    Session(String),
}

fn decoded(encoded: &str) -> Option<String> {
    if encoded.is_empty() {
        return None;
    }
    Some(percent_decode_str(encoded).decode_utf8().ok()?.into_owned())
}

fn unprefixed(uri: &Uri) -> Option<(Named, Catalog, Uri)> {
    let under = uri.path().strip_prefix("/v1/")?;
    let (kind, under) = under.split_once('/')?;
    let (encoded, mut rest) = under.split_once('/')?;
    let name = decoded(encoded)?;
    let named = match kind {
        REFS => Named::Ref(name),
        SESSIONS => Named::Session(name),
        _ => return None,
    };
    let mut catalog = Catalog::default();
    if let Some(after) = rest.strip_prefix(&format!("{CATALOGS}/")) {
        let (encoded, after) = after.split_once('/')?;
        catalog = Catalog(decoded(encoded)?);
        rest = after;
    }
    if rest.is_empty() {
        return None;
    }
    let path = match uri.query() {
        Some(query) => format!("/v1/{rest}?{query}"),
        None => format!("/v1/{rest}"),
    };
    Some((named, catalog, path.parse().ok()?))
}

#[derive(Debug, Clone)]
pub(crate) struct On(pub(crate) Ref, pub(crate) Catalog);

impl FromRequestParts<State> for On {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, state: &State) -> Result<Self, Self::Rejection> {
        Ok(parts
            .extensions
            .get::<On>()
            .cloned()
            .unwrap_or_else(|| On(state.main().clone(), Catalog::default())))
    }
}

pub(crate) async fn route(Shared(state): Shared<State>, mut request: Request, next: Next) -> Response {
    let Some((named, catalog, path)) = unprefixed(request.uri()) else {
        return next.run(request).await;
    };
    let name = match named {
        Named::Ref(name) => name,
        Named::Session(id) => match state.session(&id) {
            Some(name) => name,
            None => return Failure::no_session(&id, StatusCode::NOT_FOUND).into_response(),
        },
    };
    let on = match state.named(&name).await {
        Ok(on) => on,
        Err(Error::NotFound(_)) => return Failure::no_ref(&name).into_response(),
        Err(e) => return Failure::from(e).into_response(),
    };
    request.extensions_mut().insert(On(on, catalog));
    *request.uri_mut() = path;
    next.run(request).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refs_name_is_one_segment_of_its_prefix() {
        for name in [
            "main",
            "dev",
            "feature/x",
            "with space",
            "acentó",
            "a.b",
            "a@b",
            "a%2Fb",
            "-x_y~z",
        ] {
            let prefix = prefix_of(name, DEFAULT_CATALOG);
            assert_eq!(prefix.matches('/').count(), 1, "{prefix}");
            let uri: Uri = format!("/v1/{prefix}/namespaces/db/tables?pageToken=").parse().unwrap();
            let (back, catalog, path) = unprefixed(&uri).unwrap();
            assert_eq!(back, Named::Ref(name.to_string()));
            assert_eq!(catalog, Catalog::default());
            assert_eq!(path, "/v1/namespaces/db/tables?pageToken=");
        }
        assert_eq!(prefix_of("feature/x", DEFAULT_CATALOG), "refs/feature%2Fx");
        assert_eq!(prefix_of("a%2Fb", DEFAULT_CATALOG), "refs/a%252Fb");
    }

    #[test]
    fn i7_a_catalog_is_a_segment_after_the_ref() {
        for catalog in ["ventas", "a.b", "with space", "x/y"] {
            let prefix = prefix_of("dev", catalog);
            let uri: Uri = format!("/v1/{prefix}/namespaces/eu/tables").parse().unwrap();
            let (named, seen, path) = unprefixed(&uri).unwrap();
            assert_eq!((named, seen), (Named::Ref("dev".into()), Catalog(catalog.into())));
            assert_eq!(path, "/v1/namespaces/eu/tables");
        }
        let uri: Uri = format!("/v1/{}/namespaces", session_prefix("k1", "ventas"))
            .parse()
            .unwrap();
        let (named, seen, _) = unprefixed(&uri).unwrap();
        assert_eq!((named, seen), (Named::Session("k1".into()), Catalog("ventas".into())));
        let ventas = Catalog("ventas".into());
        assert_eq!(ventas.inside(&["eu"]), ["ventas", "eu"]);
        let lake = vec!["ventas".to_string(), "eu".to_string()];
        assert_eq!(ventas.outside(&lake), Some(&lake[1..]));
        assert_eq!(Catalog::default().outside(&lake), None);
        assert_eq!(ventas.outside(&lake[..1]), None, "the catalog itself is no schema");
    }

    #[test]
    fn a_sessions_id_is_one_segment_of_its_prefix() {
        let id = "9f0c/kernel 1";
        let uri: Uri = format!("/v1/{}/namespaces", session_prefix(id, DEFAULT_CATALOG))
            .parse()
            .unwrap();
        let (named, _, path) = unprefixed(&uri).unwrap();
        assert_eq!(named, Named::Session(id.to_string()));
        assert_eq!(path, "/v1/namespaces");
    }

    #[test]
    fn a_path_without_a_prefix_is_left_as_it_is() {
        for path in [
            "/v1/config",
            "/v1/namespaces",
            "/v1/namespaces/refs/tables",
            "/v1/tables/rename",
            "/v1/refs/dev",
            "/v1/refs//namespaces",
            "/v1/sessions/x",
            "/v1/other/x/namespaces",
            "/metalake/shutdown",
        ] {
            assert!(unprefixed(&path.parse().unwrap()).is_none(), "{path}");
        }
    }
}
