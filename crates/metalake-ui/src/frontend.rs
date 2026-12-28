use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::Response;

use crate::assets::{File, Files, INDEX};

const UNBUILT: &str = include_str!("unbuilt.html");

const API: &str = "/api";

const HASHED: &str = "assets/";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cache {
    Forever,
    Revalidate,
    Never,
}

impl Cache {
    fn value(self) -> HeaderValue {
        HeaderValue::from_static(match self {
            Cache::Forever => "public, max-age=31536000, immutable",
            Cache::Revalidate => "no-cache",
            Cache::Never => "no-store",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Coding {
    Brotli,
    Gzip,
    Identity,
}

impl Coding {
    const ALL: [Coding; 3] = [Coding::Brotli, Coding::Gzip, Coding::Identity];

    fn suffix(self) -> &'static str {
        match self {
            Coding::Brotli => ".br",
            Coding::Gzip => ".gz",
            Coding::Identity => "",
        }
    }

    fn name(self) -> Option<&'static str> {
        match self {
            Coding::Brotli => Some("br"),
            Coding::Gzip => Some("gzip"),
            Coding::Identity => None,
        }
    }
}

pub(crate) async fn serve(
    State(files): State<Arc<dyn Files>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let mut response = respond(files.as_ref(), &method, uri.path(), &headers);
    if method == Method::HEAD {
        *response.body_mut() = Body::empty();
    }
    response
}

fn respond(files: &dyn Files, method: &Method, path: &str, headers: &HeaderMap) -> Response {
    if path == API || path.starts_with("/api/") {
        let report = metalake_errors_transport::report::Report::new(metalake_errors::UiRouteNotFound::new(path));
        return answer(
            StatusCode::NOT_FOUND,
            "application/problem+json",
            metalake_errors_transport::codec::problem::wire(&report).as_bytes(),
            Cache::Never,
        );
    }
    if method != Method::GET && method != Method::HEAD {
        let mut response = answer(StatusCode::METHOD_NOT_ALLOWED, TEXT, b"", Cache::Never);
        response
            .headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static("GET, HEAD"));
        return response;
    }
    let relative = path.trim_start_matches('/');
    if relative.split('/').any(|segment| segment == ".." || segment == ".") {
        return not_found(path);
    }
    let last = relative.rsplit('/').next().unwrap_or_default();
    if !last.contains('.') {
        return match files.get(INDEX) {
            Some(page) => found(files, INDEX, page, Cache::Revalidate, headers),
            None => answer(StatusCode::SERVICE_UNAVAILABLE, HTML, UNBUILT.as_bytes(), Cache::Never),
        };
    }
    if Coding::ALL
        .iter()
        .any(|coding| coding.name().is_some() && relative.ends_with(coding.suffix()))
    {
        return not_found(path);
    }
    let cache = if relative.starts_with(HASHED) {
        Cache::Forever
    } else {
        Cache::Revalidate
    };
    match files.get(relative) {
        Some(file) => found(files, relative, file, cache, headers),
        None => not_found(path),
    }
}

const TEXT: &str = "text/plain; charset=utf-8";
const HTML: &str = "text/html; charset=utf-8";

fn found(files: &dyn Files, path: &str, file: File, cache: Cache, headers: &HeaderMap) -> Response {
    let accepted = list(headers, header::ACCEPT_ENCODING);
    let (coding, sent) = codings(accepted.as_deref())
        .into_iter()
        .find_map(|coding| match coding {
            Coding::Identity => Some((coding, file.clone())),
            _ => files
                .get(&format!("{path}{}", coding.suffix()))
                .map(|copy| (coding, copy)),
        })
        .unwrap_or((Coding::Identity, file.clone()));
    let tag = entity_tag(&sent.sha256);
    let held = list(headers, header::IF_NONE_MATCH).is_some_and(|given| matches(&given, &tag));

    let mut response = if held {
        let mut response = Response::new(Body::empty());
        *response.status_mut() = StatusCode::NOT_MODIFIED;
        response
    } else {
        answer(StatusCode::OK, &media_type(&file), &sent.bytes, cache)
    };
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, cache.value());
    headers.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
    if let Ok(value) = HeaderValue::from_str(&tag) {
        headers.insert(header::ETAG, value);
    }
    if let (Some(name), false) = (coding.name(), held) {
        headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static(name));
    }
    response
}

fn list(headers: &HeaderMap, name: header::HeaderName) -> Option<String> {
    let lines: Vec<&str> = headers
        .get_all(name)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .collect();
    (!lines.is_empty()).then(|| lines.join(", "))
}

pub(crate) fn codings(accept_encoding: Option<&str>) -> Vec<Coding> {
    let Some(accept) = accept_encoding else {
        return vec![Coding::Identity];
    };
    let mut named: [Option<f32>; 3] = [None; 3];
    let mut any = None;
    for item in accept.split(',') {
        let mut parts = item.split(';');
        let name = parts.next().unwrap_or_default().trim().to_ascii_lowercase();
        let weight = parts
            .find_map(|parameter| {
                let (key, value) = parameter.split_once('=')?;
                key.trim()
                    .eq_ignore_ascii_case("q")
                    .then(|| value.trim().parse::<f32>().ok())?
            })
            .unwrap_or(1.0);
        match name.as_str() {
            "br" => named[0] = Some(weight),
            "gzip" | "x-gzip" => named[1] = Some(weight),
            "identity" => named[2] = Some(weight),
            "*" => any = Some(weight),
            _ => {}
        }
    }
    let weight = |index: usize| match (named[index], any) {
        (Some(weight), _) => weight,
        (None, Some(weight)) => weight,
        (None, None) => {
            if index == 2 {
                1.0
            } else {
                0.0
            }
        }
    };
    let mut accepted: Vec<(Coding, f32)> = Coding::ALL
        .iter()
        .enumerate()
        .map(|(index, coding)| (*coding, weight(index)))
        .filter(|(_, weight)| *weight > 0.0)
        .collect();
    accepted.sort_by(|a, b| b.1.total_cmp(&a.1));
    if accepted.is_empty() {
        return vec![Coding::Identity];
    }
    accepted.into_iter().map(|(coding, _)| coding).collect()
}

fn entity_tag(sha256: &[u8; 32]) -> String {
    let mut tag = String::with_capacity(66);
    tag.push('"');
    for byte in sha256 {
        tag.push_str(&format!("{byte:02x}"));
    }
    tag.push('"');
    tag
}

pub(crate) fn matches(if_none_match: &str, tag: &str) -> bool {
    let tag = tag.trim_start_matches("W/");
    if_none_match.trim() == "*"
        || if_none_match
            .split(',')
            .any(|given| given.trim().trim_start_matches("W/") == tag)
}

fn media_type(file: &File) -> String {
    match file.media_type.as_ref() {
        text if (text.starts_with("text/") || text == "application/javascript") && !text.contains("charset") => {
            format!("{text}; charset=utf-8")
        }
        other => other.to_owned(),
    }
}

fn not_found(path: &str) -> Response {
    let report = metalake_errors_transport::report::Report::new(metalake_errors::UiRouteNotFound::new(path));
    answer(
        StatusCode::NOT_FOUND,
        "application/problem+json",
        metalake_errors_transport::codec::problem::wire(&report).as_bytes(),
        Cache::Never,
    )
}

fn answer(status: StatusCode, media_type: &str, body: &[u8], cache: Cache) -> Response {
    let mut response = Response::new(Body::from(body.to_vec()));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    if let Ok(value) = HeaderValue::from_str(media_type) {
        headers.insert(header::CONTENT_TYPE, value);
    }
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(body.len()));
    headers.insert(header::CACHE_CONTROL, cache.value());
    response
}
