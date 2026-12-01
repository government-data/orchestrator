//! The people's web (decision 0011, step 17): the built screens served
//! under the web route, beside the people's API.
//!
//! | Path under `/orchestrator`   | Answers                                       |
//! | ---------------------------- | --------------------------------------------- |
//! | `/` and any screen's path    | `index.html`: the screens route in the page   |
//! | `/assets/…`                  | the built files, kept a year (names hashed)   |
//! | `/api/…` not served          | 404 as JSON, never the page                   |
//!
//! Files are read from one folder (`ORCHESTRATOR_WEB_DIR`); a path with
//! anything but letters, digits, `.`, `-`, `_` and `/`, or with a `..`
//! segment, is never looked up.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{header, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;
use axum::Router;

use crate::people_http::error;
use crate::{auth_router, PeopleClient};

/// The page's policy: its own scripts and styles, calls to its own origin
/// only, framed by its own origin alone (the core's shell opens every
/// module's page in its frame, `/apps/<id>`, on the same domain).
const CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; \
img-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'self'; \
frame-ancestors 'self'; form-action 'self'";

/// Where the built web is.
#[derive(Debug, Clone)]
pub struct WebFiles {
    dir: Arc<PathBuf>,
}

impl WebFiles {
    #[must_use]
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: Arc::new(dir.into()),
        }
    }
}

/// A file's media type, by its extension.
fn media_type(path: &str) -> &'static str {
    match path.rsplit_once('.').map(|(_, ext)| ext) {
        Some("html") => "text/html; charset=utf-8",
        Some("js" | "mjs") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("json" | "map") => "application/json",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("ico") => "image/x-icon",
        Some("woff2") => "font/woff2",
        Some("txt") => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

/// The relative path asked, if it may be looked up.
fn safe_path(rest: &str) -> Option<&str> {
    let ok = rest
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_' | b'/'));
    let traversal = rest.split('/').any(|s| s == ".." || s == ".");
    (ok && !traversal && !rest.starts_with('/')).then_some(rest)
}

async fn read(dir: &Path, rel: &str) -> Option<Vec<u8>> {
    let path = dir.join(rel);
    match tokio::fs::metadata(&path).await {
        Ok(m) if m.is_file() => tokio::fs::read(&path).await.ok(),
        _ => None,
    }
}

fn file(body: Vec<u8>, rel: &str) -> Response {
    let cache = if rel.starts_with("assets/") {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    let mut res = body.into_response();
    let h = res.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(media_type(rel)),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(CSP),
    );
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("same-origin"),
    );
    res
}

/// The people's web: its sign-in and its built files.
#[derive(Debug)]
pub struct Web {
    pub client: Arc<PeopleClient>,
    pub files: WebFiles,
}

/// The web route: the people's API (`people`), the sign-in, and the built
/// web for every other path; `/orchestrator` itself goes to
/// `/orchestrator/`.
pub fn web_router(people: Router, web: Web) -> Router {
    let files = Router::new()
        .fallback(web_files)
        .with_state(web.files.clone());
    let inner = people.merge(auth_router(web.client)).merge(files);
    // A nested catch-all does not match an empty rest: `/orchestrator/`
    // gets its own route.
    Router::new()
        .route(
            crate::WEB_ROUTE,
            get(|| async { Redirect::permanent("/orchestrator/") }),
        )
        .route("/orchestrator/", get(web_files).with_state(web.files))
        .nest(crate::WEB_ROUTE, inner)
}

/// Every path of the web route the API does not serve: a built file, or
/// the page for a screen's path.
pub async fn web_files(State(files): State<WebFiles>, req: Request) -> Response {
    if req.method() != Method::GET && req.method() != Method::HEAD {
        return error(StatusCode::METHOD_NOT_ALLOWED, "not a page");
    }
    let path = req.uri().path();
    let rest = path
        .strip_prefix(crate::WEB_ROUTE)
        .unwrap_or(path)
        .trim_start_matches('/');
    if rest == "api" || rest.starts_with("api/") {
        return error(StatusCode::NOT_FOUND, "no such call");
    }
    if let Some(rel) = safe_path(rest).filter(|r| !r.is_empty()) {
        if let Some(body) = read(&files.dir, rel).await {
            return file(body, rel);
        }
        if rel.starts_with("assets/") {
            return error(StatusCode::NOT_FOUND, "no such file");
        }
    }
    match read(&files.dir, "index.html").await {
        Some(body) => file(body, "index.html"),
        None => error(StatusCode::NOT_FOUND, "the web is not installed"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_plain_relative_paths_are_looked_up() {
        assert_eq!(safe_path("assets/app-1a2B.js"), Some("assets/app-1a2B.js"));
        assert_eq!(safe_path("runs/0f3e"), Some("runs/0f3e"));
        for bad in [
            "../secret",
            "assets/../../x",
            "./x",
            "/etc/passwd",
            "a\\b",
            "a%2e",
        ] {
            assert_eq!(safe_path(bad), None, "{bad}");
        }
    }

    #[test]
    fn types_follow_the_extension() {
        assert_eq!(media_type("index.html"), "text/html; charset=utf-8");
        assert_eq!(media_type("assets/a.js"), "text/javascript; charset=utf-8");
        assert_eq!(media_type("logo.svg"), "image/svg+xml");
        assert_eq!(media_type("blob"), "application/octet-stream");
    }
}
