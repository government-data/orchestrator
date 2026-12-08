//! One id per request (sdk decision 0027's request id): the id a hop of the
//! installation sent in `x-request-id` (a machine calling on the internal
//! entry point, quality forwarding the request it serves), else a new one.
//! The core's Traefik removes a person's own on its public entry point, so
//! a browser's request gets its id here. The request runs in a `request`
//! span carrying it (`request_id` on every line it logs), the answer names
//! it in `x-request-id`, and the calls it makes to the core forward it.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use axum::extract::Request;
use axum::http::{HeaderName, HeaderValue};
use axum::middleware::Next;
use axum::response::Response;
use tracing::Instrument;

/// The header, read and answered.
pub(crate) const REQUEST_ID_HEADER: &str = "x-request-id";

tokio::task_local! {
    static REQUEST_ID: String;
}

/// The id of the request being served, if any.
pub(crate) fn current() -> Option<String> {
    REQUEST_ID.try_with(Clone::clone).ok()
}

/// `fut` run as part of request `id` (the tests' way to serve one).
#[cfg(test)]
pub(crate) async fn in_request<F: std::future::Future>(id: String, fut: F) -> F::Output {
    REQUEST_ID.scope(id, fut).await
}

/// `request` naming the request being served, when there is one.
pub(crate) fn forward(request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    match current() {
        Some(id) => request.header(REQUEST_ID_HEADER, id),
        None => request,
    }
}

/// A new id: the time in nanoseconds mixed with a counter, as the core's.
pub(crate) fn new_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    format!("{:016x}", nanos ^ n.rotate_left(32))
}

/// An inbound id, if it is one: 1 to 128 letters, digits or `-_.:`.
pub(crate) fn inbound_id(value: &str) -> Option<&str> {
    let value = value.trim();
    let ok = (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'));
    ok.then_some(value)
}

/// Outermost middleware: the request's id, its span, its one line (DEBUG
/// when answered, WARN for the client's error, ERROR for the server's: sdk
/// decision 0027, point 4) and the answer's header.
pub(crate) async fn request_context(request: Request, next: Next) -> Response {
    let id = request
        .headers()
        .get(REQUEST_ID_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(inbound_id)
        .map_or_else(new_id, str::to_string);
    let span = tracing::info_span!(
        "request",
        method = %request.method(),
        path = %request.uri().path(),
        request_id = %id,
    );
    let served = async move {
        let start = Instant::now();
        let response = next.run(request).await;
        let status = response.status().as_u16();
        let duration_ms = (start.elapsed().as_secs_f64() * 100_000.0).round() / 100.0;
        match status {
            100..=399 => tracing::debug!(status, duration_ms, "request completed"),
            400..=499 => tracing::warn!(status, duration_ms, "client error"),
            _ => tracing::error!(status, duration_ms, "server error"),
        }
        response
    };
    let mut response = REQUEST_ID.scope(id.clone(), served.instrument(span)).await;
    if let Ok(value) = HeaderValue::from_str(&id) {
        response
            .headers_mut()
            .insert(HeaderName::from_static(REQUEST_ID_HEADER), value);
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::routing::get;
    use axum::Router;
    use tower::ServiceExt;

    fn app() -> Router {
        Router::new()
            .route("/seen", get(|| async { current().unwrap_or_default() }))
            .layer(axum::middleware::from_fn(request_context))
    }

    async fn call(id: Option<&str>) -> (String, String) {
        let mut req = Request::builder().uri("/seen");
        if let Some(id) = id {
            req = req.header(REQUEST_ID_HEADER, id);
        }
        let res = app()
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let header = res.headers()[REQUEST_ID_HEADER]
            .to_str()
            .unwrap()
            .to_string();
        let body = axum::body::to_bytes(res.into_body(), 1024).await.unwrap();
        (header, String::from_utf8(body.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn an_inbound_id_is_kept_and_answered() {
        let (header, seen) = call(Some("abc-123")).await;
        assert_eq!((header.as_str(), seen.as_str()), ("abc-123", "abc-123"));
    }

    #[tokio::test]
    async fn a_request_without_one_or_with_a_strange_one_gets_a_new_id() {
        for sent in [None, Some("a b"), Some("")] {
            let (header, seen) = call(sent).await;
            assert_eq!(header, seen);
            assert_eq!(header.len(), 16);
        }
    }

    #[tokio::test]
    async fn a_call_to_the_core_forwards_it_and_none_outside_a_request() {
        let http = reqwest::Client::new();
        let built =
            |http: &reqwest::Client| forward(http.get("http://core.invalid/v1")).build().unwrap();
        let inside = in_request("abc-123".into(), async { built(&http) }).await;
        assert_eq!(inside.headers()[REQUEST_ID_HEADER], "abc-123");
        assert!(built(&http).headers().get(REQUEST_ID_HEADER).is_none());
    }
}
