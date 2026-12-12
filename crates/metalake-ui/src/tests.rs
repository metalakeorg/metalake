//! The router over files of a test's own, built or not, and over the files this crate embedded.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode, header};
use tower::ServiceExt;

use crate::api::Detached;
use crate::assets::{File, Files};
use crate::frontend::{Coding, codings, matches};
use crate::{Token, built, frontend_router, router};

const PAGE: &str = "<!doctype html><title>MetaLake</title>";
const SCRIPT: &str = "console.log('the application')";

/// Files in memory, each with a hash of its own.
struct Memory(HashMap<&'static str, File>);

impl Memory {
    fn new(files: &[(&'static str, &'static str, &[u8])]) -> Self {
        let files = files
            .iter()
            .enumerate()
            .map(|(index, (path, media_type, bytes))| {
                let file = File {
                    bytes: Cow::Owned(bytes.to_vec()),
                    media_type: Cow::Borrowed(media_type),
                    sha256: [index as u8 + 1; 32],
                };
                (*path, file)
            })
            .collect();
        Memory(files)
    }
}

impl Files for Memory {
    fn get(&self, path: &str) -> Option<File> {
        self.0.get(path).cloned()
    }
}

/// A built frontend: its page, a script with both compressed copies, a style with none, and an icon.
fn built_router() -> Router {
    frontend_router(Arc::new(Memory::new(&[
        ("index.html", "text/html", PAGE.as_bytes()),
        ("assets/app-1a2b.js", "text/javascript", SCRIPT.as_bytes()),
        ("assets/app-1a2b.js.br", "application/octet-stream", b"brotli bytes"),
        ("assets/app-1a2b.js.gz", "application/gzip", b"gzip bytes"),
        ("assets/app-1a2b.css", "text/css", b"body{}"),
        ("favicon.svg", "image/svg+xml", b"<svg/>"),
    ])))
}

/// The router a run serves, with the files this crate embedded, on port 4173.
fn embedded() -> Router {
    router(
        Arc::new(Detached),
        Arc::default(),
        Token::given("t".repeat(32)).unwrap(),
        4173,
    )
}

/// The `Host` a browser sends to it.
const HOST: &str = "127.0.0.1:4173";

fn unbuilt_router() -> Router {
    frontend_router(Arc::new(Memory::new(&[])))
}

struct Answer {
    status: StatusCode,
    headers: axum::http::HeaderMap,
    body: Vec<u8>,
}

impl Answer {
    fn header(&self, name: header::HeaderName) -> Option<&str> {
        self.headers.get(name).and_then(|value| value.to_str().ok())
    }
}

async fn send(router: Router, method: Method, path: &str, headers: &[(header::HeaderName, &str)]) -> Answer {
    send_body(router, method, path, headers, "").await
}

async fn send_body(
    router: Router,
    method: Method,
    path: &str,
    headers: &[(header::HeaderName, &str)],
    body: &str,
) -> Answer {
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(name, *value);
    }
    let response = router
        .oneshot(request.body(Body::from(body.to_owned())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap().to_vec();
    Answer { status, headers, body }
}

async fn get(path: &str) -> Answer {
    send(built_router(), Method::GET, path, &[]).await
}

// The routes and the files (2a).

#[tokio::test]
async fn root_serves_page() {
    let answer = get("/").await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(answer.header(header::CONTENT_TYPE), Some("text/html; charset=utf-8"));
    assert_eq!(answer.body, PAGE.as_bytes());
}

#[tokio::test]
async fn route_serves_page() {
    for path in ["/refs", "/refs/main", "/catalog/main/sales/orders"] {
        let answer = get(path).await;
        assert_eq!(answer.status, StatusCode::OK, "{path}");
        assert_eq!(answer.body, PAGE.as_bytes(), "{path}");
    }
}

#[tokio::test]
async fn file_served_with_type() {
    let script = get("/assets/app-1a2b.js").await;
    assert_eq!(script.status, StatusCode::OK);
    assert_eq!(
        script.header(header::CONTENT_TYPE),
        Some("text/javascript; charset=utf-8")
    );
    assert_eq!(script.body, SCRIPT.as_bytes());
    let icon = get("/favicon.svg").await;
    assert_eq!(icon.header(header::CONTENT_TYPE), Some("image/svg+xml"));
}

#[tokio::test]
async fn missing_file_not_found() {
    let answer = get("/assets/gone-9z9z.js").await;
    assert_eq!(answer.status, StatusCode::NOT_FOUND);
    assert_eq!(answer.header(header::CACHE_CONTROL), Some("no-store"));
    assert_eq!(answer.header(header::CONTENT_TYPE), Some("application/problem+json"));
    let body: serde_json::Value = serde_json::from_slice(&answer.body).unwrap();
    assert_eq!(body["condition"], "UI_ROUTE_NOT_FOUND");
}

#[tokio::test]
async fn api_never_falls_back() {
    for path in ["/api", "/api/", "/api/v1/status", "/api/refs/main"] {
        let answer = get(path).await;
        assert_eq!(answer.status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(
            answer.header(header::CONTENT_TYPE),
            Some("application/problem+json"),
            "{path}"
        );
        let body: serde_json::Value = serde_json::from_slice(&answer.body).unwrap();
        assert_eq!(body["condition"], "UI_ROUTE_NOT_FOUND", "{path}");
    }
    let posted = send(built_router(), Method::POST, "/api/v1/sql", &[]).await;
    assert_eq!(posted.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn write_method_refused() {
    for method in [Method::POST, Method::PUT, Method::DELETE, Method::PATCH] {
        let answer = send(built_router(), method.clone(), "/", &[]).await;
        assert_eq!(answer.status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
        assert_eq!(answer.header(header::ALLOW), Some("GET, HEAD"), "{method}");
    }
}

#[tokio::test]
async fn dot_segment_not_found() {
    for path in ["/../Cargo.toml", "/assets/../index.html", "/./index.html"] {
        assert_eq!(get(path).await.status, StatusCode::NOT_FOUND, "{path}");
    }
}

#[tokio::test]
async fn unbuilt_route_says_how_to_build() {
    let answer = send(unbuilt_router(), Method::GET, "/refs/main", &[]).await;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(answer.header(header::CACHE_CONTROL), Some("no-store"));
    assert!(
        String::from_utf8(answer.body)
            .unwrap()
            .contains("pnpm --dir crates/metalake-ui/web build")
    );
    let file = send(unbuilt_router(), Method::GET, "/assets/app-1a2b.js", &[]).await;
    assert_eq!(file.status, StatusCode::NOT_FOUND);
}

/// The files this crate embedded: the application when `pnpm build` ran before it compiled, the page that says how to
/// build it otherwise. CI runs both.
#[tokio::test]
async fn embedded_frontend_matches_built() {
    let answer = send(embedded(), Method::GET, "/", &[(header::HOST, HOST)]).await;
    if built() {
        assert_eq!(answer.status, StatusCode::OK);
        let page = String::from_utf8(answer.body).unwrap();
        assert!(page.contains(r#"<div id="root">"#), "{page}");
        // The page's script, as `pnpm build` wrote it and compressed it.
        let script = page
            .split('"')
            .find(|part| part.starts_with("/assets/") && part.ends_with(".js"))
            .expect("the page names its script");
        let plain = send(embedded(), Method::GET, script, &[(header::HOST, HOST)]).await;
        let brotli = send(
            embedded(),
            Method::GET,
            script,
            &[(header::HOST, HOST), (header::ACCEPT_ENCODING, "gzip, br")],
        )
        .await;
        assert_eq!(
            plain.header(header::CACHE_CONTROL),
            Some("public, max-age=31536000, immutable")
        );
        assert_eq!(brotli.header(header::CONTENT_ENCODING), Some("br"));
        assert!(
            brotli.body.len() < plain.body.len() / 2,
            "{} of {}",
            brotli.body.len(),
            plain.body.len()
        );
    } else {
        assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    }
}

// How a file is served (2b).

#[tokio::test]
async fn hashed_asset_cached_forever() {
    let answer = get("/assets/app-1a2b.css").await;
    assert_eq!(
        answer.header(header::CACHE_CONTROL),
        Some("public, max-age=31536000, immutable")
    );
}

#[tokio::test]
async fn page_and_unhashed_revalidated() {
    for path in ["/", "/refs", "/favicon.svg"] {
        assert_eq!(
            get(path).await.header(header::CACHE_CONTROL),
            Some("no-cache"),
            "{path}"
        );
    }
}

#[tokio::test]
async fn brotli_preferred() {
    let answer = send(
        built_router(),
        Method::GET,
        "/assets/app-1a2b.js",
        &[(header::ACCEPT_ENCODING, "gzip, deflate, br, zstd")],
    )
    .await;
    assert_eq!(answer.header(header::CONTENT_ENCODING), Some("br"));
    assert_eq!(
        answer.header(header::CONTENT_TYPE),
        Some("text/javascript; charset=utf-8")
    );
    assert_eq!(answer.header(header::VARY), Some("Accept-Encoding"));
    assert_eq!(answer.body, b"brotli bytes");
}

#[tokio::test]
async fn gzip_when_brotli_refused() {
    for accept in ["gzip", "br;q=0, gzip", "gzip;q=1, br;q=0.5"] {
        let answer = send(
            built_router(),
            Method::GET,
            "/assets/app-1a2b.js",
            &[(header::ACCEPT_ENCODING, accept)],
        )
        .await;
        assert_eq!(answer.header(header::CONTENT_ENCODING), Some("gzip"), "{accept}");
        assert_eq!(answer.body, b"gzip bytes", "{accept}");
    }
}

#[tokio::test]
async fn identity_when_nothing_accepted() {
    for accept in [None, Some("identity"), Some("*;q=0"), Some("deflate")] {
        let headers: Vec<_> = accept
            .map(|value| (header::ACCEPT_ENCODING, value))
            .into_iter()
            .collect();
        let answer = send(built_router(), Method::GET, "/assets/app-1a2b.js", &headers).await;
        assert_eq!(answer.header(header::CONTENT_ENCODING), None, "{accept:?}");
        assert_eq!(answer.body, SCRIPT.as_bytes(), "{accept:?}");
    }
}

#[tokio::test]
async fn identity_when_no_compressed_copy() {
    let answer = send(
        built_router(),
        Method::GET,
        "/assets/app-1a2b.css",
        &[(header::ACCEPT_ENCODING, "br, gzip")],
    )
    .await;
    assert_eq!(answer.header(header::CONTENT_ENCODING), None);
    assert_eq!(answer.body, b"body{}");
}

#[tokio::test]
async fn compressed_copy_not_served_by_name() {
    for path in ["/assets/app-1a2b.js.br", "/assets/app-1a2b.js.gz"] {
        assert_eq!(get(path).await.status, StatusCode::NOT_FOUND, "{path}");
    }
}

#[tokio::test]
async fn entity_tag_per_coding() {
    let plain = get("/assets/app-1a2b.js").await;
    let brotli = send(
        built_router(),
        Method::GET,
        "/assets/app-1a2b.js",
        &[(header::ACCEPT_ENCODING, "br")],
    )
    .await;
    let plain = plain.header(header::ETAG).unwrap().to_owned();
    let brotli = brotli.header(header::ETAG).unwrap().to_owned();
    assert!(
        plain.starts_with('"') && plain.ends_with('"') && plain.len() == 66,
        "{plain}"
    );
    assert_ne!(plain, brotli);
}

#[tokio::test]
async fn held_entity_not_modified() {
    let first = get("/").await;
    let tag = first.header(header::ETAG).unwrap().to_owned();
    for given in [
        tag.clone(),
        format!("W/{tag}"),
        format!("\"other\", {tag}"),
        "*".to_owned(),
    ] {
        let answer = send(built_router(), Method::GET, "/", &[(header::IF_NONE_MATCH, &given)]).await;
        assert_eq!(answer.status, StatusCode::NOT_MODIFIED, "{given}");
        assert!(answer.body.is_empty(), "{given}");
        assert_eq!(answer.header(header::ETAG), Some(tag.as_str()), "{given}");
        assert_eq!(answer.header(header::CACHE_CONTROL), Some("no-cache"), "{given}");
    }
    let changed = send(
        built_router(),
        Method::GET,
        "/",
        &[(header::IF_NONE_MATCH, "\"other\"")],
    )
    .await;
    assert_eq!(changed.status, StatusCode::OK);
}

#[tokio::test]
async fn list_header_across_field_lines() {
    let split = send(
        built_router(),
        Method::GET,
        "/assets/app-1a2b.js",
        &[(header::ACCEPT_ENCODING, "br;q=0"), (header::ACCEPT_ENCODING, "gzip")],
    )
    .await;
    assert_eq!(split.header(header::CONTENT_ENCODING), Some("gzip"));
    let tag = get("/").await.header(header::ETAG).unwrap().to_owned();
    let held = send(
        built_router(),
        Method::GET,
        "/",
        &[(header::IF_NONE_MATCH, "\"other\""), (header::IF_NONE_MATCH, &tag)],
    )
    .await;
    assert_eq!(held.status, StatusCode::NOT_MODIFIED);
}

#[tokio::test]
async fn head_without_body() {
    let answer = send(built_router(), Method::HEAD, "/assets/app-1a2b.js", &[]).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert!(answer.body.is_empty());
    assert_eq!(
        answer.header(header::CONTENT_LENGTH),
        Some(SCRIPT.len().to_string().as_str())
    );
    assert_eq!(
        answer.header(header::CONTENT_TYPE),
        Some("text/javascript; charset=utf-8")
    );
}

#[test]
fn codings_by_weight_then_preference() {
    use Coding::*;
    assert_eq!(codings(None), [Identity]);
    assert_eq!(codings(Some("gzip, br")), [Brotli, Gzip, Identity]);
    assert_eq!(codings(Some("GZIP;Q=0.9, Br;q=0.5")), [Identity, Gzip, Brotli]);
    assert_eq!(codings(Some("x-gzip")), [Gzip, Identity]);
    assert_eq!(codings(Some("*")), [Brotli, Gzip, Identity]);
    assert_eq!(codings(Some("br, *;q=0")), [Brotli]);
    assert_eq!(codings(Some("identity;q=0")), [Identity]);
}

#[test]
fn if_none_match_weak_comparison() {
    assert!(matches("\"a\"", "\"a\""));
    assert!(matches("W/\"a\"", "\"a\""));
    assert!(matches(" \"b\" , \"a\" ", "\"a\""));
    assert!(matches("*", "\"a\""));
    assert!(!matches("\"b\"", "\"a\""));
}

// The server's life (milestone 3).

mod life {
    use std::time::{Duration, Instant};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;

    use super::built_router;
    use crate::{GRACE, serve_router};

    /// A server of `built_router` with `grace`, its address, and what stops it.
    async fn started(
        grace: Duration,
    ) -> (
        std::net::SocketAddr,
        oneshot::Sender<()>,
        tokio::task::JoinHandle<std::io::Result<()>>,
    ) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let served = tokio::spawn(serve_router(
            listener,
            built_router(),
            async move {
                let _ = stopped.await;
            },
            grace,
        ));
        (address, stop, served)
    }

    #[tokio::test]
    async fn stop_ends_serving_and_frees_port() {
        let (address, stop, served) = started(GRACE).await;
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.unwrap();
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");

        stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), served)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(TcpStream::connect(address).await.is_err(), "the port is free");
    }

    /// A browser's connection that never finishes its request holds the process no longer than the grace.
    #[tokio::test]
    async fn grace_bounds_open_connection() {
        let grace = Duration::from_millis(300);
        let (address, stop, served) = started(grace).await;
        let mut held = TcpStream::connect(address).await.unwrap();
        held.write_all(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n").await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let stopping = Instant::now();
        stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), served)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            stopping.elapsed() < grace + Duration::from_secs(1),
            "{:?}",
            stopping.elapsed()
        );
        drop(held);
    }
}

// Who may use the UI (milestone 4).

mod access {
    use std::sync::Arc;

    use axum::Router;
    use axum::http::{Method, StatusCode, header};

    use super::{Answer, HOST, Memory, PAGE, send};
    use crate::api::Detached;
    use crate::guard::Access;
    use crate::{Token, router_with};

    const SECRET: &str = "0123456789abcdef0123456789abcdef0123456789abcdef";

    /// The guarded router of a run on port 4173, whose token is `SECRET`.
    fn guarded() -> Router {
        let files = Memory::new(&[
            ("index.html", "text/html", PAGE.as_bytes()),
            ("favicon.svg", "image/svg+xml", b"<svg/>"),
        ]);
        let access = Access {
            token: Token::given(SECRET.to_owned()).unwrap(),
            port: 4173,
        };
        router_with(Arc::new(files), Arc::new(Detached), Arc::default(), access)
    }

    fn bearer() -> String {
        format!("Bearer {SECRET}")
    }

    async fn ask(method: Method, path: &str, headers: &[(header::HeaderName, &str)]) -> Answer {
        super::send(guarded(), method, path, headers).await
    }

    #[tokio::test]
    async fn other_host_forbidden_everywhere() {
        let bearer = bearer();
        for host in [
            "evil.example:4173",
            "127.0.0.1.evil.com:4173",
            "127.0.0.1:9999",
            "127.0.0.1",
            "[::1]:4173",
        ] {
            for path in ["/", "/favicon.svg", "/api/v1/version"] {
                let headers = [(header::HOST, host), (header::AUTHORIZATION, bearer.as_str())];
                let answer = ask(Method::GET, path, &headers).await;
                assert_eq!(answer.status, StatusCode::FORBIDDEN, "{host} {path}");
            }
        }
        let none = send(guarded(), Method::GET, "/", &[]).await;
        assert_eq!(none.status, StatusCode::FORBIDDEN, "no Host");
    }

    #[tokio::test]
    async fn own_host_by_address_or_name() {
        for host in [HOST, "localhost:4173", "LOCALHOST:4173"] {
            let answer = ask(Method::GET, "/", &[(header::HOST, host)]).await;
            assert_eq!(answer.status, StatusCode::OK, "{host}");
        }
    }

    #[tokio::test]
    async fn frontend_needs_no_token() {
        let answer = ask(Method::GET, "/refs/main", &[(header::HOST, HOST)]).await;
        assert_eq!(answer.status, StatusCode::OK);
        assert_eq!(answer.body, PAGE.as_bytes());
    }

    #[tokio::test]
    async fn api_without_token_unauthorized() {
        let wrong = format!("Bearer {}", SECRET.replace('0', "1"));
        let basic = format!("Basic {SECRET}");
        let cases = [
            None,
            Some("Bearer"),
            Some(wrong.as_str()),
            Some(basic.as_str()),
            Some(SECRET),
        ];
        for authorization in cases {
            let mut headers = vec![(header::HOST, HOST)];
            headers.extend(authorization.map(|value| (header::AUTHORIZATION, value)));
            let answer = ask(Method::GET, "/api/v1/version", &headers).await;
            assert_eq!(answer.status, StatusCode::UNAUTHORIZED, "{authorization:?}");
            assert_eq!(
                answer.header(header::WWW_AUTHENTICATE),
                Some("Bearer"),
                "{authorization:?}"
            );
            let body: serde_json::Value = serde_json::from_slice(&answer.body).unwrap();
            assert_eq!(
                body["condition"], "UI_ACCESS_DENIED.MISSING_CREDENTIAL",
                "{authorization:?}"
            );
        }
    }

    #[tokio::test]
    async fn api_with_token_answers() {
        for scheme in ["Bearer", "bearer", "BEARER"] {
            let authorization = format!("{scheme} {SECRET}");
            let headers = [(header::HOST, HOST), (header::AUTHORIZATION, authorization.as_str())];
            let answer = ask(Method::GET, "/api/v1/version", &headers).await;
            assert_eq!(answer.status, StatusCode::OK, "{scheme}");
            assert_eq!(answer.body, br#"{"api":1}"#, "{scheme}");
        }
    }

    /// The token's layer wraps the API's whole router: a path that does not exist is 401 without it, telling nothing,
    /// and 404 with it; never the frontend's page.
    #[tokio::test]
    async fn every_api_path_behind_token() {
        for path in ["/api", "/api/", "/api/v1", "/api/v1/nowhere", "/api/v2/version"] {
            let without = ask(Method::GET, path, &[(header::HOST, HOST)]).await;
            assert_eq!(without.status, StatusCode::UNAUTHORIZED, "{path}");
        }
        let bearer = bearer();
        for path in ["/api/v1/nowhere", "/api/v2/version"] {
            let headers = [(header::HOST, HOST), (header::AUTHORIZATION, bearer.as_str())];
            let with = ask(Method::GET, path, &headers).await;
            assert_eq!(with.status, StatusCode::NOT_FOUND, "{path}");
            assert_eq!(
                with.header(header::CONTENT_TYPE),
                Some("application/problem+json"),
                "{path}"
            );
        }
    }

    #[tokio::test]
    async fn write_from_other_origin_forbidden() {
        let bearer = bearer();
        let origins = [
            None,
            Some("http://evil.example"),
            Some("null"),
            Some("http://127.0.0.1:9999"),
            Some("https://127.0.0.1:4173"),
        ];
        for origin in origins {
            let mut headers = vec![(header::HOST, HOST), (header::AUTHORIZATION, bearer.as_str())];
            headers.extend(origin.map(|value| (header::ORIGIN, value)));
            for method in [Method::POST, Method::PUT, Method::DELETE, Method::PATCH] {
                let answer = ask(method.clone(), "/api/v1/version", &headers).await;
                assert_eq!(answer.status, StatusCode::FORBIDDEN, "{method} {origin:?}");
            }
        }
    }

    #[tokio::test]
    async fn write_from_own_origin_passes() {
        let bearer = bearer();
        for origin in ["http://127.0.0.1:4173", "http://localhost:4173"] {
            let headers = [
                (header::HOST, HOST),
                (header::AUTHORIZATION, bearer.as_str()),
                (header::ORIGIN, origin),
            ];
            let answer = ask(Method::POST, "/api/v1/version", &headers).await;
            // Past the guard: the route itself answers, and takes GET alone.
            assert_eq!(answer.status, StatusCode::METHOD_NOT_ALLOWED, "{origin}");
        }
    }

    #[tokio::test]
    async fn every_answer_secured() {
        let requests = [
            ("/", HOST),
            ("/favicon.svg", HOST),
            ("/", "evil.example"),
            ("/api/v1/version", HOST),
            ("/assets/gone.js", HOST),
        ];
        for (path, host) in requests {
            let answer = ask(Method::GET, path, &[(header::HOST, host)]).await;
            let policy = answer.header(header::CONTENT_SECURITY_POLICY).unwrap_or_default();
            assert!(policy.starts_with("default-src 'self'"), "{path} {host}: {policy}");
            assert!(policy.contains("frame-ancestors 'none'"), "{path} {host}: {policy}");
            // Inline styles, for the SQL editor; never an inline script, which `default-src 'self'` refuses.
            assert!(
                policy.contains("style-src 'self' 'unsafe-inline';"),
                "{path} {host}: {policy}"
            );
            assert!(!policy.contains("script-src"), "{path} {host}: {policy}");
            assert_eq!(
                answer.header(header::X_CONTENT_TYPE_OPTIONS),
                Some("nosniff"),
                "{path} {host}"
            );
            assert_eq!(
                answer.header(header::REFERRER_POLICY),
                Some("no-referrer"),
                "{path} {host}"
            );
        }
    }
}

// The API over a lake (milestone 6).

mod api {
    use std::sync::Arc;

    use axum::Router;
    use axum::http::{Method, StatusCode, header};

    use super::{Answer, HOST, Memory, send, send_body};
    use crate::api::{
        self, Backend, Detached, Fault, Mark, Marks, Named, Ref, Rows, Statement, Status, StepAnswer, StepAnswers,
        StepOutcome, Table,
    };
    use crate::guard::Access;
    use crate::{Token, router_with};

    const SECRET: &str = "0123456789abcdef0123456789abcdef0123456789abcdef";

    /// A lake that answers what it is given: its status, or a fault for every path; on `main`, two tables; its marks.
    struct Given(Result<Status, Fault>);

    impl Given {
        fn lake() -> Self {
            Given(Ok(status()))
        }

        fn or<T>(&self, value: T) -> Result<T, Fault> {
            self.0.as_ref().map(|_| value).map_err(Fault::clone)
        }
    }

    impl Backend for Given {
        fn status(&self) -> api::Answer<'_, Status> {
            let answer = self.0.clone();
            Box::pin(async move { answer })
        }

        fn refs(&self) -> api::Answer<'_, Vec<Ref>> {
            let main = Ref {
                name: "main".into(),
                kind: "branch".into(),
                parent: None,
                fork_seq: None,
                created_seq: 1,
                protected: true,
            };
            let dev = Ref {
                name: "dev/1".into(),
                kind: "branch".into(),
                parent: Some("main".into()),
                fork_seq: Some(4),
                created_seq: 5,
                protected: false,
            };
            let answer = self.or(vec![main, dev]);
            Box::pin(async move { answer })
        }

        fn tables<'a>(&'a self, on: &'a str) -> api::Answer<'a, Vec<Table>> {
            // A namespace is the catalog, then the schema (I7).
            let table = |namespace: &str, name: &str| Table {
                namespace: vec!["workspace".into(), namespace.into()],
                name: name.into(),
            };
            let answer = match on {
                "main" => self.or(vec![table("sales", "orders"), table("default", "t")]),
                "dev/1" => self.or(vec![table("default", "t")]),
                _ => Err(Fault::new(metalake_errors::RefNotFound::new(on))),
            };
            Box::pin(async move { answer })
        }

        /// The statement's text, branch and limit, said back as the rows' bytes; `fail` fails as the lake would.
        fn sql(&self, statement: Statement) -> api::Answer<'_, Rows> {
            let answer = if statement.sql == "fail" {
                Err(Fault::new(metalake_errors::TableSnapshotConflict::new("demo.t")))
            } else {
                let said = format!("{}|{:?}|{}", statement.sql, statement.branch, statement.limit());
                self.or(Rows {
                    arrow: said.into_bytes(),
                    rows: 2,
                    truncated: true,
                })
            };
            Box::pin(async move { answer })
        }

        /// A run of four, one of each way a statement ends: rows that say back the branch and the limit, a write, a
        /// failure, and one not run. `fail` cannot be split, as a text the lake cannot read.
        fn run(&self, statement: Statement) -> api::Answer<'_, StepAnswers> {
            let answer = if statement.sql == "fail" {
                Err(Fault::new(
                    metalake_errors::InvalidStatementSyntax::new().statement("fail"),
                ))
            } else {
                let said = format!("{:?}|{}", statement.branch, statement.limit());
                let step = |index: usize, sql: &str, ms: Option<u64>, outcome: StepOutcome| StepAnswer {
                    index,
                    sql: sql.into(),
                    // The second statement as another engine's, the rest the lake's own.
                    engine: (index == 1).then(|| "duckdb".to_string()),
                    ms,
                    // The second statement moved the run to `dev`, as `USE BRANCH dev` does; one not run says none.
                    on: ms.map(|_| if index == 0 { "main" } else { "dev" }.to_string()),
                    outcome,
                };
                let answers = vec![
                    step(
                        0,
                        "select 1",
                        Some(3),
                        StepOutcome::Rows(Rows {
                            arrow: said.into_bytes(),
                            rows: 2,
                            truncated: true,
                        }),
                    ),
                    step(
                        1,
                        "insert into t values (1)",
                        Some(40),
                        StepOutcome::Written {
                            commit: Some(57),
                            rows: 1,
                        },
                    ),
                    step(
                        2,
                        "select nope",
                        Some(1),
                        StepOutcome::Failed(Fault::new(metalake_errors::ColumnNotFound::new("nope").table("t"))),
                    ),
                    step(3, "drop table t", None, StepOutcome::Skipped),
                ];
                self.or(Box::pin(futures_util::stream::iter(answers)) as StepAnswers)
            };
            Box::pin(async move { answer })
        }

        /// One commit, which says back the ref and the limit it was asked with.
        fn commits<'a>(&'a self, on: &'a str, limit: i64) -> api::Answer<'a, Vec<api::Commit>> {
            let answer = self.or(vec![api::Commit {
                seq: 9,
                committed_at: None,
                author: None,
                operation: "append".into(),
                message: Some(format!("{on}|{limit}")),
            }]);
            Box::pin(async move { answer })
        }

        fn watch(&self) -> api::Answer<'_, Marks> {
            let marks = vec![
                Ok(Mark {
                    seq: 7,
                    recent: 7,
                    deleted: 0,
                }),
                Ok(Mark {
                    seq: 9,
                    recent: 9,
                    deleted: 0,
                }),
                Err(Fault::new(metalake_errors::PostgresConnectionLost::new(
                    metalake_errors::Cause::foreign("the connection was lost"),
                ))),
            ];
            let answer = self.or(Box::pin(futures_util::stream::iter(marks)) as Marks);
            Box::pin(async move { answer })
        }
    }

    fn status() -> Status {
        Status {
            postgres: None,
            local: Some("/home/a/lake/postgres".into()),
            schema: "metalake".into(),
            warehouse: Some("file:///home/a/lake/data".into()),
            format_version: "0".into(),
            writer_version: "0.2.0".into(),
            protocol_version: Some("0".into()),
            refs: vec![Named {
                name: "main".into(),
                kind: "branch".into(),
            }],
        }
    }

    fn over(backend: impl Backend) -> Router {
        let access = Access {
            token: Token::given(SECRET.to_owned()).unwrap(),
            port: 4173,
        };
        router_with(Arc::new(Memory::new(&[])), Arc::new(backend), Arc::default(), access)
    }

    async fn ask(router: Router, path: &str) -> Answer {
        let bearer = format!("Bearer {SECRET}");
        let headers = [(header::HOST, HOST), (header::AUTHORIZATION, bearer.as_str())];
        send(router, Method::GET, path, &headers).await
    }

    fn json(answer: &Answer) -> serde_json::Value {
        serde_json::from_slice(&answer.body).unwrap()
    }

    #[tokio::test]
    async fn status_answers_lake() {
        let answer = ask(over(Given::lake()), "/api/v1/status").await;
        assert_eq!(answer.status, StatusCode::OK);
        assert_eq!(answer.header(header::CACHE_CONTROL), Some("no-store"));
        let body = json(&answer);
        assert_eq!(body["schema"], "metalake");
        assert_eq!(body["postgres"], serde_json::Value::Null);
        assert_eq!(body["refs"][0]["name"], "main");
        assert_eq!(body["refs"][0]["kind"], "branch");
    }

    /// A failure answers its condition's status, with its problem (RFC 9457) as the body.
    #[tokio::test]
    async fn fault_by_condition() {
        let cases = [
            (
                Fault::new(metalake_errors::RefNotFound::new("nope")),
                StatusCode::NOT_FOUND,
                "REF_NOT_FOUND",
                "usage",
            ),
            (
                Fault::new(metalake_errors::TableSnapshotConflict::new("demo.t")),
                StatusCode::CONFLICT,
                "TABLE_SNAPSHOT_CONFLICT",
                "conflict",
            ),
            (
                Fault::new(metalake_errors::PostgresConnectionLost::new(
                    metalake_errors::Cause::foreign("the connection was lost"),
                )),
                StatusCode::SERVICE_UNAVAILABLE,
                "POSTGRES_CONNECTION_LOST",
                "unknown",
            ),
            (
                Fault::new(metalake_errors::UiStartFailed::new(metalake_errors::Cause::foreign(
                    "the catalog said no",
                ))),
                StatusCode::INTERNAL_SERVER_ERROR,
                "UI_START_FAILED",
                "failed",
            ),
        ];
        for (fault, code, condition, kind) in cases {
            let answer = ask(over(Given(Err(fault))), "/api/v1/status").await;
            assert_eq!(answer.status, code, "{condition}");
            assert_eq!(
                answer.header(header::CONTENT_TYPE),
                Some("application/problem+json"),
                "{condition}"
            );
            let body = json(&answer);
            assert_eq!(body["type"], format!("urn:metalake:condition:{condition}"));
            assert_eq!(body["condition"], condition);
            assert_eq!(body["kind"], kind);
        }
    }

    /// A ref's history: 50 commits unless asked for others, between 1 and 1,000; a ref's name that holds a `/`
    /// percent-encoded, as for every path of a ref.
    #[tokio::test]
    async fn commits_by_limit() {
        let said = |answer: &Answer| json(answer)[0]["message"].as_str().unwrap().to_owned();
        let answer = ask(over(Given::lake()), "/api/v1/refs/main/commits").await;
        assert_eq!(answer.status, StatusCode::OK);
        assert_eq!(said(&answer), "main|50");
        let answer = ask(over(Given::lake()), "/api/v1/refs/dev%2F1/commits?limit=1000").await;
        assert_eq!(said(&answer), "dev/1|1000");
        for limit in ["0", "1001", "-3", "abc"] {
            let answer = ask(over(Given::lake()), &format!("/api/v1/refs/main/commits?limit={limit}")).await;
            assert_eq!(answer.status, StatusCode::BAD_REQUEST, "{limit}");
            assert_eq!(json(&answer)["kind"], "usage");
        }
    }

    #[tokio::test]
    async fn detached_says_no_lake() {
        for path in [
            "/api/v1/status",
            "/api/v1/refs",
            "/api/v1/refs/main/tables",
            "/api/v1/refs/main",
            "/api/v1/refs/main/commits",
            "/api/v1/refs/main/schemas/sales",
            "/api/v1/refs/main/tables/sales/orders",
            "/api/v1/refs/main/tables/sales/orders/snapshots",
            "/api/v1/events",
        ] {
            let answer = ask(over(Detached), path).await;
            assert_eq!(answer.status, StatusCode::CONFLICT, "{path}");
            assert_eq!(json(&answer)["condition"], "UI_LAKE_NOT_CONFIGURED", "{path}");
        }
    }

    #[tokio::test]
    async fn refs_answers_branches_and_tags() {
        let answer = ask(over(Given::lake()), "/api/v1/refs").await;
        assert_eq!(answer.status, StatusCode::OK);
        let body = json(&answer);
        assert_eq!(body[0]["name"], "main");
        assert_eq!(body[0]["parent"], serde_json::Value::Null);
        assert_eq!(body[1]["parent"], "main");
        assert_eq!(body[1]["fork_seq"], 4);
    }

    /// A ref by its name, percent-encoded as a path's segment: one with a slash is one segment.
    #[tokio::test]
    async fn tables_of_ref() {
        let main = json(&ask(over(Given::lake()), "/api/v1/refs/main/tables").await);
        assert_eq!(main[0]["namespace"], serde_json::json!(["workspace", "sales"]));
        assert_eq!(main[0]["name"], "orders");
        let dev = ask(over(Given::lake()), "/api/v1/refs/dev%2F1/tables").await;
        assert_eq!(dev.status, StatusCode::OK);
        assert_eq!(json(&dev).as_array().unwrap().len(), 1);
        let none = ask(over(Given::lake()), "/api/v1/refs/nope/tables").await;
        assert_eq!(none.status, StatusCode::NOT_FOUND);
        assert_eq!(json(&none)["condition"], "REF_NOT_FOUND");
        assert_eq!(json(&none)["params"]["ref"], "nope");
    }

    /// The marks as server-sent events, each a `mark`; a fault is the last event.
    #[tokio::test]
    async fn events_stream_marks() {
        let answer = ask(over(Given::lake()), "/api/v1/events").await;
        assert_eq!(answer.status, StatusCode::OK);
        assert_eq!(answer.header(header::CONTENT_TYPE), Some("text/event-stream"));
        assert_eq!(answer.header(header::CACHE_CONTROL), Some("no-store"));
        let body = String::from_utf8(answer.body).unwrap();
        let events: Vec<&str> = body.split("\n\n").filter(|e| !e.is_empty()).collect();
        assert_eq!(
            events[..2],
            [
                "event: mark\ndata: {\"seq\":7,\"recent\":7,\"deleted\":0}",
                "event: mark\ndata: {\"seq\":9,\"recent\":9,\"deleted\":0}",
            ]
        );
        assert_eq!(events.len(), 3);
        let fault: serde_json::Value =
            serde_json::from_str(events[2].strip_prefix("event: fault\ndata: ").expect("a fault, last")).unwrap();
        assert_eq!(fault["condition"], "POSTGRES_CONNECTION_LOST");
    }

    /// Every path of the spec is behind the token: the spec and the router are walked together, so that a path added
    /// to one is checked.
    #[tokio::test]
    async fn every_spec_path_behind_token() {
        let spec: serde_json::Value = serde_json::from_str(&api::openapi()).unwrap();
        let paths = spec["paths"].as_object().unwrap();
        assert!(paths.len() >= 6, "{paths:?}");
        let bearer = format!("Bearer {SECRET}");
        for (path, methods) in paths {
            assert!(path.starts_with("/api/v1/"), "{path}");
            let path = &path.replace("{ref}", "main");
            for method in methods.as_object().unwrap().keys() {
                let method = Method::from_bytes(method.to_uppercase().as_bytes()).unwrap();
                let body = if method == Method::POST {
                    r#"{"sql":"select 1"}"#
                } else {
                    ""
                };
                let without = [(header::HOST, HOST), (header::ORIGIN, ORIGIN)];
                let refused = send_body(over(Given::lake()), method.clone(), path, &without, body).await;
                assert_eq!(refused.status, StatusCode::UNAUTHORIZED, "{method} {path}");
                let with = [
                    (header::HOST, HOST),
                    (header::ORIGIN, ORIGIN),
                    (header::AUTHORIZATION, bearer.as_str()),
                ];
                let answered = send_body(over(Given::lake()), method.clone(), path, &with, body).await;
                // Past the token and the origin: what the path answers is its own test's (a Notebook without Python
                // cannot start).
                assert!(
                    ![StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN].contains(&answered.status),
                    "{method} {path}: {}",
                    answered.status
                );
            }
        }
    }

    /// The UI's own origin, which a write must come from.
    const ORIGIN: &str = "http://127.0.0.1:4173";

    async fn run(body: &str, origin: Option<&str>) -> Answer {
        let bearer = format!("Bearer {SECRET}");
        let mut headers = vec![(header::HOST, HOST), (header::AUTHORIZATION, bearer.as_str())];
        headers.extend(origin.map(|origin| (header::ORIGIN, origin)));
        send_body(over(Given::lake()), Method::POST, "/api/v1/sql", &headers, body).await
    }

    #[tokio::test]
    async fn sql_answers_rows_as_arrow() {
        let answer = run(r#"{"sql":"select 1","branch":"dev"}"#, Some(ORIGIN)).await;
        assert_eq!(answer.status, StatusCode::OK);
        assert_eq!(
            answer.header(header::CONTENT_TYPE),
            Some("application/vnd.apache.arrow.stream")
        );
        assert_eq!(answer.header(header::CACHE_CONTROL), Some("no-store"));
        assert_eq!(answer.header("metalake-rows".parse().unwrap()), Some("2"));
        assert_eq!(answer.header("metalake-truncated".parse().unwrap()), Some("true"));
        assert_eq!(answer.body, br#"select 1|Some("dev")|10000"#);
    }

    /// The rows asked for, within the bounds: at least one, at most [`api::MOST`].
    #[tokio::test]
    async fn sql_limit_within_bounds() {
        for (asked, given) in [("0", "1"), ("50", "50"), ("1000000", "100000")] {
            let answer = run(&format!(r#"{{"sql":"s","limit":{asked}}}"#), Some(ORIGIN)).await;
            assert!(answer.body.ends_with(given.as_bytes()), "{asked}: {:?}", answer.body);
        }
    }

    #[tokio::test]
    async fn sql_refuses_what_it_cannot_run() {
        let cases = [
            ("not json", StatusCode::BAD_REQUEST, "MALFORMED_UI_REQUEST"),
            (
                r#"{"sql":"  "}"#,
                StatusCode::BAD_REQUEST,
                "MISSING_STATEMENT.EMPTY_TEXT",
            ),
            (r#"{"sql":"fail"}"#, StatusCode::CONFLICT, "TABLE_SNAPSHOT_CONFLICT"),
        ];
        for (body, code, condition) in cases {
            let answer = run(body, Some(ORIGIN)).await;
            assert_eq!(answer.status, code, "{body}");
            assert_eq!(json(&answer)["condition"], condition, "{body}");
        }
    }

    /// A statement may write: it comes from the UI's own pages alone.
    #[tokio::test]
    async fn sql_from_other_origin_forbidden() {
        for origin in [None, Some("http://evil.example")] {
            let answer = run(r#"{"sql":"select 1"}"#, origin).await;
            assert_eq!(answer.status, StatusCode::FORBIDDEN, "{origin:?}");
        }
    }

    async fn run_all(body: &str, origin: Option<&str>) -> Answer {
        let bearer = format!("Bearer {SECRET}");
        let mut headers = vec![(header::HOST, HOST), (header::AUTHORIZATION, bearer.as_str())];
        headers.extend(origin.map(|origin| (header::ORIGIN, origin)));
        send_body(over(Given::lake()), Method::POST, "/api/v1/sql/run", &headers, body).await
    }

    /// A run answers a line of JSON per statement, in order: each with its text, state and time, and what it came to.
    #[tokio::test]
    async fn run_answers_a_line_per_statement() {
        use base64::Engine;
        let answer = run_all(r#"{"sql":"select 1; …","branch":"dev","limit":5}"#, Some(ORIGIN)).await;
        assert_eq!(answer.status, StatusCode::OK);
        assert_eq!(answer.header(header::CONTENT_TYPE), Some("application/x-ndjson"));
        assert_eq!(answer.header(header::CACHE_CONTROL), Some("no-store"));
        let text = String::from_utf8(answer.body.clone()).unwrap();
        assert!(text.ends_with('\n'));
        let lines: Vec<serde_json::Value> = text.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
        assert_eq!(lines.len(), 4);

        let read = &lines[0];
        assert_eq!(
            (read["index"].as_u64(), read["sql"].as_str()),
            (Some(0), Some("select 1"))
        );
        assert_eq!((read["state"].as_str(), read["ms"].as_u64()), (Some("ok"), Some(3)));
        assert_eq!(
            (read["rows"].as_u64(), read["truncated"].as_bool()),
            (Some(2), Some(true))
        );
        let arrow = base64::engine::general_purpose::STANDARD
            .decode(read["arrow"].as_str().unwrap())
            .unwrap();
        assert_eq!(arrow, br#"Some("dev")|5"#);

        assert!(read.get("engine").is_none(), "the lake's own engine is not said");
        let write = &lines[1];
        assert_eq!(write["engine"], "duckdb");
        assert_eq!(write["state"], "ok");
        assert_eq!(
            (write["written"]["commit"].as_i64(), write["written"]["rows"].as_u64()),
            (Some(57), Some(1))
        );
        assert!(write.get("arrow").is_none() && write.get("rows").is_none());

        let failed = &lines[2];
        assert_eq!(failed["state"], "error");
        assert_eq!(failed["fault"]["condition"], "COLUMN_NOT_FOUND");

        let skipped = &lines[3];
        assert_eq!(
            (skipped["state"].as_str(), skipped["index"].as_u64()),
            (Some("skipped"), Some(3))
        );
        assert!(skipped.get("ms").is_none());

        // The ref the run is on once each ran, which the page's selector follows (I5).
        let on: Vec<Option<&str>> = lines.iter().map(|l| l["ref"].as_str()).collect();
        assert_eq!(on, [Some("main"), Some("dev"), Some("dev"), None]);
    }

    #[tokio::test]
    async fn run_refuses_what_it_cannot_run() {
        let cases = [
            ("not json", "MALFORMED_UI_REQUEST"),
            (r#"{"sql":"  "}"#, "MISSING_STATEMENT.EMPTY_TEXT"),
            (r#"{"sql":"fail"}"#, "INVALID_STATEMENT_SYNTAX"),
        ];
        for (body, condition) in cases {
            let answer = run_all(body, Some(ORIGIN)).await;
            assert_eq!(answer.status, StatusCode::BAD_REQUEST, "{body}");
            assert_eq!(json(&answer)["condition"], condition, "{body}");
        }
    }

    /// A run may write: it comes from the UI's own pages alone.
    #[tokio::test]
    async fn run_from_other_origin_forbidden() {
        for origin in [None, Some("http://evil.example")] {
            let answer = run_all(r#"{"sql":"select 1"}"#, origin).await;
            assert_eq!(answer.status, StatusCode::FORBIDDEN, "{origin:?}");
        }
    }

    /// The spec the frontend's types are generated from is the one the router answers by. Written again with
    /// `cargo run -p metalake-ui --no-default-features --example openapi`.
    #[test]
    fn spec_committed() {
        let committed = include_str!("../web/openapi.json").replace("\r\n", "\n");
        assert!(
            committed == api::openapi(),
            "web/openapi.json is not the router's: cargo run -p metalake-ui --no-default-features --example openapi"
        );
    }
}

// Whether this `metalake` can give a Notebook (ADR 0008, N1).

mod notebook {
    use std::sync::Arc;

    use axum::http::{Method, StatusCode, header};

    use super::{HOST, Memory, send};
    use crate::api::Detached;
    use crate::guard::Access;
    use crate::notebook::Notebook;
    use crate::{Token, router_with};

    const SECRET: &str = "0123456789abcdef0123456789abcdef0123456789abcdef";

    async fn state(notebook: Notebook) -> serde_json::Value {
        let access = Access {
            token: Token::given(SECRET.to_owned()).unwrap(),
            port: 4173,
        };
        let router = router_with(
            Arc::new(Memory::new(&[])),
            Arc::new(Detached),
            Arc::new(notebook),
            access,
        );
        let bearer = format!("Bearer {SECRET}");
        let headers = [(header::HOST, HOST), (header::AUTHORIZATION, bearer.as_str())];
        let answer = send(router, Method::GET, "/api/v1/notebook", &headers).await;
        assert_eq!(answer.status, StatusCode::OK);
        serde_json::from_slice(&answer.body).unwrap()
    }

    #[tokio::test]
    async fn each_case_said() {
        let cases = [
            (Notebook::default(), false, false),
            (Notebook::answering(true, false), true, false),
            (Notebook::answering(true, true), true, true),
        ];
        for (notebook, python, jupyterlab) in cases {
            let said = state(notebook).await;
            assert_eq!(said["python"], python, "{said}");
            assert_eq!(said["jupyterlab"], jupyterlab, "{said}");
            assert_eq!(said["install"], notebook_install(python), "{said}");
        }
    }

    /// The line a test's notebook says, with or without its Python.
    fn notebook_install(python: bool) -> &'static str {
        if python {
            r#""python" -m pip install "metalake[notebook]""#
        } else {
            r#"pip install "metalake[notebook]""#
        }
    }

    /// The line installs into the Python the Notebook runs in, not into whichever `pip` comes first on the PATH.
    #[test]
    fn install_into_own_python() {
        let own = Notebook::with_python(Some("C:/envs/data/python.exe".into()));
        assert_eq!(
            own.install(),
            r#""C:/envs/data/python.exe" -m pip install "metalake[notebook]""#
        );
        assert_eq!(Notebook::default().install(), r#"pip install "metalake[notebook]""#);
    }

    /// A Python that cannot be run has no JupyterLab: it is said, not failed.
    #[tokio::test]
    async fn python_missing_has_none() {
        let gone = Notebook::with_python(Some("no-such-python-of-metalake".into()));
        assert!(gone.python().is_some());
        assert!(!gone.jupyterlab().await);
    }
}

// The Notebook's JupyterLab (ADR 0008, N2), started for real where `METALAKE_TEST_JUPYTER_PYTHON` names a Python that has
// it, as CI does; skipped elsewhere.

mod jupyter {
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    use crate::notebook::{Notebook, asked, fetched};

    fn python() -> Option<PathBuf> {
        std::env::var_os("METALAKE_TEST_JUPYTER_PYTHON").map(PathBuf::from)
    }

    fn notebook(python: PathBuf) -> Notebook {
        let root = std::env::temp_dir().join(format!("metalake-notebooks-{}", std::process::id()));
        Notebook::with_python(Some(python)).keeping(root)
    }

    /// Waits for the JupyterLab at `port` to stop answering.
    async fn gone(port: u16, within: Duration) -> bool {
        let start = Instant::now();
        while start.elapsed() < within {
            if asked(port, "GET", "api/status", "").await.is_none() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        false
    }

    #[tokio::test]
    async fn starts_once_serves_and_stops() {
        let Some(python) = python() else { return };
        let notebook = notebook(python);
        assert!(notebook.jupyterlab().await);
        assert!(!notebook.running().await);
        notebook.start().await.unwrap();
        notebook.start().await.unwrap();
        assert!(notebook.running().await);
        let (port, token) = notebook.reach().await.unwrap();
        assert_eq!(asked(port, "GET", "api/status", &token).await, Some(200));
        // Not without its token.
        assert_eq!(asked(port, "GET", "api/status", "wrong").await, Some(403));
        assert!(notebook.root().join("").is_dir(), "the notebooks' directory is made");
        notebook.stop().await;
        assert!(!notebook.running().await);
        assert!(gone(port, Duration::from_secs(15)).await, "it ended");
    }

    /// The ref selector, where it was built, is among the extensions JupyterLab loads: the run's own, written as it starts.
    #[tokio::test]
    async fn loads_ref_selector() {
        let Some(python) = python() else { return };
        let built = <crate::assets::Selector as rust_embed::RustEmbed>::get("package.json").is_some();
        let notebook = notebook(python);
        notebook.start().await.unwrap();
        let (port, token) = notebook.reach().await.unwrap();
        let (status, page) = fetched(port, "GET", "lab", &token, true).await.unwrap();
        notebook.stop().await;
        assert_eq!(status, 200);
        assert_eq!(
            page.contains(crate::notebook::SELECTOR),
            built,
            "the lab page's extensions"
        );
    }

    /// MetaLake's kernel is the one offered, and the one a notebook starts with; none the user installed is.
    #[tokio::test]
    async fn offers_metalake_kernel_alone() {
        let Some(python) = python() else { return };
        let notebook = notebook(python);
        notebook.start().await.unwrap();
        let (port, token) = notebook.reach().await.unwrap();
        let (status, answer) = fetched(port, "GET", "api/kernelspecs", &token, true).await.unwrap();
        notebook.stop().await;
        assert_eq!(status, 200, "{answer}");
        let body = &answer[answer.find("\r\n\r\n").unwrap() + 4..];
        let body = &body[body.find('{').unwrap()..=body.rfind('}').unwrap()];
        let specs: serde_json::Value = serde_json::from_str(body).unwrap();
        assert_eq!(specs["default"], "metalake", "{specs}");
        let names: Vec<_> = specs["kernelspecs"].as_object().unwrap().keys().cloned().collect();
        assert_eq!(names, ["metalake"]);
        assert_eq!(specs["kernelspecs"]["metalake"]["spec"]["display_name"], "MetaLake");
    }

    /// The kernel's startup binds `lake`: the lake reached, or, where it cannot be, a `lake` that says why when used.
    #[test]
    fn startup_binds_lake() {
        let Some(python) = python() else { return };
        let dir = std::env::temp_dir().join(format!("metalake-kernel-{}", std::process::id()));
        crate::notebook::kernel(&dir, &python, Some(&dir.join("nowhere"))).unwrap();
        let startup = dir
            .join("ipython")
            .join("profile_default")
            .join("startup")
            .join("00-metalake.py");
        let ran = std::process::Command::new(&python)
            .arg("-c")
            .arg("import sys; exec(open(sys.argv[1]).read()); print(repr(lake))")
            .arg(&startup)
            .env(crate::notebook::LAKE, dir.join("nowhere"))
            .output()
            .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        let said = String::from_utf8_lossy(&ran.stdout);
        assert!(ran.status.success(), "{}", String::from_utf8_lossy(&ran.stderr));
        assert!(said.starts_with("<no lake: ") || said.starts_with("Lake("), "{said}");
    }

    /// When `metalake ui` dies, nothing asks JupyterLab to end: it sees that process end, and ends by itself. A process
    /// of the test's stands for the UI, killed as a crash would end it.
    #[tokio::test]
    async fn ends_when_ui_dies() {
        let Some(python) = python() else { return };
        let mut ui = std::process::Command::new(&python)
            .args(["-c", "import time; time.sleep(600)"])
            .spawn()
            .unwrap();
        let notebook = notebook(python).watching(ui.id());
        notebook.start().await.unwrap();
        let port = notebook.abandon().await.unwrap();
        assert!(
            !gone(port, Duration::from_secs(2)).await,
            "it ends with its UI, not before"
        );
        ui.kill().unwrap();
        ui.wait().unwrap();
        assert!(gone(port, Duration::from_secs(20)).await, "it outlived the UI");
    }

    /// The UI ending while JupyterLab starts: the start gives up at once, rather than hold the end.
    #[tokio::test]
    async fn stop_during_start_does_not_wait() {
        let Some(python) = python() else { return };
        let notebook = std::sync::Arc::new(notebook(python));
        let starting = tokio::spawn({
            let notebook = notebook.clone();
            async move { notebook.start().await }
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        let stopping = Instant::now();
        notebook.stop().await;
        let started = starting.await.unwrap();
        assert!(stopping.elapsed() < Duration::from_secs(15), "{:?}", stopping.elapsed());
        assert!(started.is_err() || !notebook.running().await);
    }

    /// Its directory is its user's alone: Jupyter keeps its token in files there.
    #[cfg(unix)]
    #[tokio::test]
    async fn run_directory_private() {
        use std::os::unix::fs::PermissionsExt;
        let Some(python) = python() else { return };
        let notebook = notebook(python);
        notebook.start().await.unwrap();
        let runs = crate::browser::directory().unwrap();
        let mine = std::fs::read_dir(runs)
            .unwrap()
            .flatten()
            .find(|d| {
                d.file_name()
                    .to_string_lossy()
                    .starts_with(&format!("jupyter-{}-", std::process::id()))
            })
            .unwrap();
        assert_eq!(mine.metadata().unwrap().permissions().mode() & 0o777, 0o700);
        notebook.stop().await;
    }

    #[tokio::test]
    async fn without_python_said() {
        let notebook = Notebook::default();
        assert!(
            notebook
                .start()
                .await
                .unwrap_err()
                .is("NOTEBOOK_START_FAILED.PYTHON_NOT_FOUND")
        );
    }
}

// JupyterLab on the UI's origin (ADR 0008, N3), against a server of the test's in its place.

mod proxy {
    use std::sync::Arc;
    use std::time::Duration;

    use axum::http::{Method, StatusCode, header};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;

    use super::{HOST, Memory, send};
    use crate::api::Detached;
    use crate::guard::Access;
    use crate::notebook::Notebook;
    use crate::{GRACE, Token, router_with, serve_router};

    const SECRET: &str = "0123456789abcdef0123456789abcdef0123456789abcdef";

    /// A JupyterLab of the test's: it answers one request with `answer`, then echoes what follows, and says the
    /// request's head it was sent.
    async fn jupyter(answer: &'static str) -> (u16, oneshot::Receiver<String>) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (said, heard) = oneshot::channel();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            let mut byte = [0u8; 1];
            while !head.ends_with(b"\r\n\r\n") {
                stream.read_exact(&mut byte).await.unwrap();
                head.push(byte[0]);
            }
            let _ = said.send(String::from_utf8_lossy(&head).to_lowercase());
            stream.write_all(answer.as_bytes()).await.unwrap();
            let mut echo = [0u8; 64];
            while let Ok(read) = stream.read(&mut echo).await {
                if read == 0 || stream.write_all(&echo[..read]).await.is_err() {
                    break;
                }
            }
        });
        (port, heard)
    }

    fn guarded(notebook: Notebook, port: u16) -> axum::Router {
        let access = Access {
            token: Token::given(SECRET.to_owned()).unwrap(),
            port,
        };
        router_with(
            Arc::new(Memory::new(&[])),
            Arc::new(Detached),
            Arc::new(notebook),
            access,
        )
    }

    const OK: &str =
        "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Security-Policy: frame-ancestors 'self'\r\n\r\nhello";

    #[tokio::test]
    async fn forwards_to_its_own_jupyter_with_host_and_path() {
        let (port, heard) = jupyter(OK).await;
        let bearer = format!("Bearer {SECRET}");
        let headers = [(header::HOST, HOST), (header::AUTHORIZATION, bearer.as_str())];
        let answer = send(
            guarded(Notebook::default().reaching(port), 4173),
            Method::GET,
            "/jupyter/api/contents?type=notebook",
            &headers,
        )
        .await;
        assert_eq!(answer.status, StatusCode::OK);
        assert_eq!(answer.body, b"hello");
        // Jupyter's own policy, not the UI's: JupyterLab in a frame of its origin.
        assert_eq!(
            answer.header(header::CONTENT_SECURITY_POLICY),
            Some("frame-ancestors 'self'")
        );
        let head = heard.await.unwrap();
        assert!(
            head.starts_with("get /jupyter/api/contents?type=notebook http/1.1"),
            "{head}"
        );
        assert!(head.contains("host: 127.0.0.1:4173"), "the browser's host: {head}");
        assert!(
            !head.contains("authorization"),
            "the UI's bearer reached Jupyter: {head}"
        );
    }

    #[tokio::test]
    async fn jupyters_own_token_passes() {
        let (port, heard) = jupyter(OK).await;
        let headers = [(header::HOST, HOST), (header::AUTHORIZATION, "token abc")];
        let notebook = Notebook::default().reaching(port);
        send(guarded(notebook, 4173), Method::GET, "/jupyter/api/status", &headers).await;
        assert!(heard.await.unwrap().contains("authorization: token abc"));
    }

    #[tokio::test]
    async fn without_jupyter_unavailable() {
        let answer = send(
            guarded(Notebook::default(), 4173),
            Method::GET,
            "/jupyter/lab",
            &[(header::HOST, HOST)],
        )
        .await;
        assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(String::from_utf8_lossy(&answer.body).contains("not running"));
    }

    #[tokio::test]
    async fn other_host_refused_own_name_kept() {
        let (port, _) = jupyter(OK).await;
        let notebook = Notebook::default().reaching(port);
        let evil = [(header::HOST, "evil.example:4173")];
        assert_eq!(
            send(guarded(notebook, 4173), Method::GET, "/jupyter/lab", &evil)
                .await
                .status,
            StatusCode::FORBIDDEN
        );
        // `localhost` is kept, as the page's name: the frame then shares its origin, and Jupyter its checks.
        let (port, heard) = jupyter(OK).await;
        let named = [(header::HOST, "localhost:4173")];
        let answer = send(
            guarded(Notebook::default().reaching(port), 4173),
            Method::GET,
            "/jupyter/lab?x=1",
            &named,
        )
        .await;
        assert_eq!(answer.status, StatusCode::OK);
        assert!(heard.await.unwrap().contains("host: localhost:4173"));
    }

    /// The UI's own pages keep the UI's headers.
    #[tokio::test]
    async fn ui_pages_keep_ui_headers() {
        let answer = send(
            guarded(Notebook::default(), 4173),
            Method::GET,
            "/notebook",
            &[(header::HOST, HOST)],
        )
        .await;
        assert!(
            answer
                .header(header::CONTENT_SECURITY_POLICY)
                .unwrap()
                .contains("frame-ancestors 'none'")
        );
    }

    /// A websocket: once Jupyter has switched protocols, the bytes pass both ways, as they come.
    #[tokio::test]
    async fn websocket_tunneled() {
        let (jupyter_port, heard) = jupyter(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n",
        )
        .await;
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (stop, stopped) = oneshot::channel::<()>();
        let router = guarded(Notebook::default().reaching(jupyter_port), port);
        tokio::spawn(serve_router(
            listener,
            router,
            async {
                let _ = stopped.await;
            },
            GRACE,
        ));

        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let request = format!(
            "GET /jupyter/api/kernels/k/channels HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUpgrade: websocket\r\n\
             Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Sec-WebSocket-Protocol: v1.kernel.websocket.jupyter.org\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).await.unwrap();
            head.push(byte[0]);
        }
        assert!(
            String::from_utf8_lossy(&head).starts_with("HTTP/1.1 101"),
            "{}",
            String::from_utf8_lossy(&head)
        );
        let asked = heard.await.unwrap();
        assert!(
            asked.contains("sec-websocket-protocol: v1.kernel.websocket.jupyter.org"),
            "{asked}"
        );
        stream.write_all(b"frames").await.unwrap();
        let mut echoed = [0u8; 6];
        tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut echoed))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&echoed, b"frames");
        let _ = stop.send(());
    }
}

// The real JupyterLab through the proxy (ADR 0008, N3), where `METALAKE_TEST_JUPYTER_PYTHON` names a Python that has it.

mod jupyter_proxied {
    use std::path::PathBuf;
    use std::sync::Arc;

    use axum::http::{Method, StatusCode, header};

    use super::{HOST, Memory, send};
    use crate::api::Detached;
    use crate::guard::Access;
    use crate::notebook::Notebook;
    use crate::{Token, router_with};

    #[tokio::test]
    async fn status_and_lab_through_proxy() {
        let Some(python) = std::env::var_os("METALAKE_TEST_JUPYTER_PYTHON").map(PathBuf::from) else {
            return;
        };
        let root = std::env::temp_dir().join(format!("metalake-notebooks-proxied-{}", std::process::id()));
        let notebook = Arc::new(Notebook::with_python(Some(python)).keeping(root));
        notebook.start().await.unwrap();
        let open = notebook.open().await.unwrap();
        let token = open.split("token=").nth(1).unwrap().to_owned();
        let access = Access {
            token: Token::given("0123456789abcdef0123456789abcdef".to_owned()).unwrap(),
            port: 4173,
        };
        let router = router_with(Arc::new(Memory::new(&[])), Arc::new(Detached), notebook.clone(), access);

        let jupyter_token = format!("token {token}");
        let headers = [(header::HOST, HOST), (header::AUTHORIZATION, jupyter_token.as_str())];
        let status = send(router.clone(), Method::GET, "/jupyter/api/status", &headers).await;
        assert_eq!(
            status.status,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&status.body)
        );
        // On `localhost`, as a page opened by that name sends it: Jupyter answers it as well.
        let named = [
            (header::HOST, "localhost:4173"),
            (header::AUTHORIZATION, jupyter_token.as_str()),
        ];
        let local = send(router.clone(), Method::GET, "/jupyter/api/status", &named).await;
        assert_eq!(local.status, StatusCode::OK, "{}", String::from_utf8_lossy(&local.body));
        // Without its token, Jupyter refuses: the proxy decides nothing for it.
        let refused = send(
            router.clone(),
            Method::GET,
            "/jupyter/api/status",
            &[(header::HOST, HOST)],
        )
        .await;
        assert_eq!(refused.status, StatusCode::FORBIDDEN);
        // The page the iframe opens: JupyterLab, with its token once.
        let lab = send(router, Method::GET, &open, &[(header::HOST, HOST)]).await;
        assert_eq!(lab.status, StatusCode::OK);
        assert!(String::from_utf8_lossy(&lab.body).contains("jupyter-config-data"));
        notebook.stop().await;
    }
}

#[tokio::test]
async fn the_lake_router_serves_the_lake_alone_without_the_run_guard() {
    // What a hosted engine nests: no token is asked, and the Notebook is not there.
    let app = Router::new().nest("/api", crate::api::lake_router(Arc::new(Detached)));
    let version = app
        .clone()
        .oneshot(Request::get("/api/v1/version").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(version.status(), StatusCode::OK);
    let notebook = app
        .oneshot(Request::get("/api/v1/notebook").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(notebook.status(), StatusCode::NOT_FOUND);
}
