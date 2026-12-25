//! `Cache-Control` for every answer. Cloudflare and clients may keep an answer only if its handler
//! says it is complete, with [`complete_if`]. Everything else is `no-store`.
//!
//! An answer with Last.fm data is never complete here. Last.fm's terms cap stored data, and
//! [`crate::lastfm_cap`] can't count or delete a copy that a cache holds.

use std::time::Duration;

use axum::{
    extract::Request,
    http::{header, HeaderValue, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};

use crate::ratelimit::KEY_HEADER;

/// How long a complete answer may be kept.
pub const MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);

/// Lets caches keep the answer for [`MAX_AGE`] if `complete`: nothing is missing, and no caller's
/// request would lead to a better one in that time.
pub fn complete_if(complete: bool, answer: impl IntoResponse) -> Response {
    let mut res = answer.into_response();
    if complete {
        let value = format!("public, max-age={}", MAX_AGE.as_secs());
        res.headers_mut().insert(
            header::CACHE_CONTROL,
            value.parse().expect("a valid header"),
        );
    }
    res
}

/// Sends `no-store` unless a handler called [`complete_if`], and always for errors and for
/// requests with an API key. `Vary` keeps a cache in the client from answering a request with a
/// key from an answer made without one. Cloudflare ignores `Vary` by default and needs a rule (see
/// `deploy/README.md`).
pub async fn middleware(req: Request, next: Next) -> Response {
    let has_key = req.headers().contains_key(KEY_HEADER);
    let mut res = next.run(req).await;
    let complete = res.status() == StatusCode::OK
        && !has_key
        && res.headers().contains_key(header::CACHE_CONTROL);
    let (name, value) = if complete {
        (header::VARY, KEY_HEADER)
    } else {
        (header::CACHE_CONTROL, "no-store")
    };
    res.headers_mut()
        .insert(name, HeaderValue::from_static(value));
    res
}

#[cfg(test)]
mod tests {
    use axum::{body::Body, routing::get, Router};
    use tower::ServiceExt;

    use super::*;

    /// The `Cache-Control` and `Vary` headers of an answer.
    async fn headers(path: &str, key: Option<&str>) -> (String, Option<String>) {
        let app = Router::new()
            .route("/complete", get(|| async { complete_if(true, "a") }))
            .route("/partial", get(|| async { complete_if(false, "a") }))
            .route("/unmarked", get(|| async { "a" }))
            .route(
                "/error",
                get(|| async { complete_if(true, StatusCode::INTERNAL_SERVER_ERROR) }),
            )
            .layer(axum::middleware::from_fn(middleware));
        let mut req = Request::get(path);
        if let Some(key) = key {
            req = req.header(KEY_HEADER, key);
        }
        let res = app.oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
        let header = |name| Some(res.headers().get(name)?.to_str().unwrap().to_string());
        (header("cache-control").unwrap(), header("vary"))
    }

    #[tokio::test]
    async fn only_complete_answers_without_a_key_may_be_kept() {
        let keep = ("public, max-age=86400".into(), Some(KEY_HEADER.into()));
        assert_eq!(headers("/complete", None).await, keep);
        // Even a key that turns out to be invalid.
        for key in ["lk_nope", ""] {
            assert_eq!(headers("/complete", Some(key)).await.0, "no-store", "{key}");
        }
        for path in ["/partial", "/unmarked", "/error", "/no-such-route"] {
            assert_eq!(headers(path, None).await.0, "no-store", "{path}");
        }
    }
}
