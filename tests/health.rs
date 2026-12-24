//! Needs Redis and Postgres (`docker compose up -d`).

use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};

use axum::{
    body::Body,
    http::{Request, StatusCode},
    Router,
};
use http_body_util::BodyExt;
use liner::{build_metrics_router, build_router, cache::Cache, AppState};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use tower::ServiceExt;

const DOWN_DATABASE_URL: &str = "postgres://liner:liner@127.0.0.1:1/liner";

fn database_url() -> String {
    std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://liner:liner@localhost:5433/liner".into())
}

fn redis_url() -> String {
    std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://localhost:6380".into())
}

async fn state(database_url: &str, redis_url: &str) -> AppState {
    AppState {
        pool: sqlx::PgPool::connect_lazy(database_url).unwrap(),
        cache: Cache::connect(redis_url).await.unwrap(),
        mb_api_url: String::new(),
        wiki: Default::default(),
        lastfm: None,
        fanart: None,
        listenbrainz: Default::default(),
        cover_art: Default::default(),
        llm: None,
        rate: liner::ratelimit::RateLimitConfig {
            anon_per_min: 1000,
            key_per_min: 1000,
            trust_proxy: true,
        },
    }
}

async fn get(app: Router, path: &str) -> (StatusCode, String) {
    let res = app
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let body = res.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

/// Forwards one connection to Redis until the task is aborted, to stand in for an outage.
async fn redis_proxy(listen: &str) -> (SocketAddr, JoinHandle<()>) {
    let url = reqwest::Url::parse(&redis_url()).unwrap();
    let host = url.host_str().unwrap().trim_matches(['[', ']']).to_string();
    let target = (host, url.port().unwrap_or(6379));
    let listener = TcpListener::bind(listen).await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut redis = TcpStream::connect(target).await.unwrap();
        let _ = tokio::io::copy_bidirectional(&mut client, &mut redis).await;
    });
    (address, task)
}

/// `REDIS_URL` with another address, keeping its password and database.
fn redis_url_at(address: SocketAddr) -> String {
    let mut url = reqwest::Url::parse(&redis_url()).unwrap();
    url.set_host(Some(&address.ip().to_string())).unwrap();
    url.set_port(Some(address.port())).unwrap();
    url.into()
}

#[tokio::test]
async fn healthz_reports_dependencies_and_commit() {
    let app = build_router(state(&database_url(), &redis_url()).await);
    let (status, body) = get(app, "/healthz").await;
    assert_eq!(status, 200, "{body}");
    let health: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["postgres"], "ok");
    assert_eq!(health["redis"], "ok");
    let commit = std::env::var("GIT_COMMIT").unwrap_or_else(|_| "unknown".into());
    assert_eq!(health["commit"], commit);
}

#[tokio::test]
async fn healthz_is_503_when_postgres_is_down() {
    let app = build_router(state(DOWN_DATABASE_URL, &redis_url()).await);
    let (status, body) = get(app, "/healthz").await;
    assert_eq!(status, 503);
    let health: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(health["status"], "unavailable");
    assert_eq!(health["postgres"], "down");
    assert_eq!(health["redis"], "ok");
}

#[tokio::test]
async fn healthz_is_503_until_redis_returns() {
    let (address, proxy) = redis_proxy("127.0.0.1:0").await;
    let app = build_router(state(&database_url(), &redis_url_at(address)).await);
    assert_eq!(get(app.clone(), "/healthz").await.0, 200);

    proxy.abort();
    tokio::time::sleep(Duration::from_millis(1100)).await; // older than the cached check
    let (status, body) = get(app.clone(), "/healthz").await;
    assert_eq!(status, 503);
    let health: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(health["postgres"], "ok");
    assert_eq!(health["redis"], "down");

    // Long enough for several failed reconnects.
    let down_until = Instant::now() + Duration::from_secs(5);
    while Instant::now() < down_until {
        assert_eq!(get(app.clone(), "/healthz").await.0, 503);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let _proxy = redis_proxy(&address.to_string()).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while get(app.clone(), "/healthz").await.0 != 200 {
        assert!(Instant::now() < deadline, "redis did not reconnect");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
async fn metrics_are_not_on_the_public_router() {
    let state = state(&database_url(), &redis_url()).await;
    // Building the public router installs the metrics recorder.
    let public = build_router(state.clone());
    assert_eq!(get(public, "/metrics").await.0, 404);
    assert_eq!(get(build_metrics_router(state), "/metrics").await.0, 200);
}
