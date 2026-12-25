//! Needs Redis and Postgres (`docker compose up -d`).

mod common;

use axum::{body::Body, http::Request, Router};
use common::{redis_url, Database};
use http_body_util::BodyExt;
use liner::{build_router, cache::Cache, ratelimit::RateLimitConfig, AppState};
use serde_json::{json, Value};
use sqlx::PgPool;
use tower::ServiceExt;

async fn app(pool: &PgPool, anon: u32) -> Router {
    build_router(AppState {
        pool: pool.clone(),
        cache: Cache::connect(&redis_url()).await.unwrap(),
        mb_api_url: String::new(),
        wiki: Default::default(),
        lastfm: None,
        fanart: None,
        listenbrainz: Default::default(),
        cover_art: Default::default(),
        llm: None,
        rate: RateLimitConfig {
            anon_per_min: anon,
            key_per_min: 1000,
            trust_proxy: true,
        },
    })
}

fn get(path: &str, ip: &str, key: Option<&str>) -> Request<Body> {
    let mut b = Request::get(path).header("cf-connecting-ip", ip);
    if let Some(k) = key {
        b = b.header("x-liner-key", k);
    }
    b.body(Body::empty()).unwrap()
}

fn unique_ip() -> String {
    uuid::Uuid::new_v4().to_string()
}

#[tokio::test]
async fn anonymous_client_gets_429_after_limit() {
    let db = Database::new().await;
    let app = app(&db.pool, 2).await;
    let ip = unique_ip();
    // /v1/match with empty params returns 400, which still counts as a request.
    for _ in 0..2 {
        let res = app
            .clone()
            .oneshot(get("/v1/match?artist=&album=", &ip, None))
            .await
            .unwrap();
        assert_eq!(res.status(), 400);
    }
    let res = app
        .clone()
        .oneshot(get("/v1/match?artist=&album=", &ip, None))
        .await
        .unwrap();
    assert_eq!(res.status(), 429);
    assert!(res.headers().contains_key("retry-after"));
    assert_eq!(res.headers()["cache-control"], "no-store");

    let other = app
        .oneshot(get("/v1/match?artist=&album=", &unique_ip(), None))
        .await
        .unwrap();
    assert_eq!(other.status(), 400);
}

#[tokio::test]
async fn healthz_is_not_limited() {
    let db = Database::new().await;
    let app = app(&db.pool, 1).await;
    let ip = unique_ip();
    for _ in 0..5 {
        let res = app
            .clone()
            .oneshot(get("/healthz", &ip, None))
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
    }
}

#[tokio::test]
async fn unknown_api_key_is_rejected() {
    let db = Database::new().await;
    let app = app(&db.pool, 1000).await;
    for key in ["lk_nope", ""] {
        let res = app
            .clone()
            .oneshot(get("/v1/match?artist=&album=", &unique_ip(), Some(key)))
            .await
            .unwrap();
        assert_eq!(res.status(), 401);
        assert_eq!(res.headers()["cache-control"], "no-store");
    }
}

#[tokio::test]
async fn valid_api_key_bypasses_anonymous_limit() {
    let db = Database::new().await;
    let app = app(&db.pool, 1).await;
    let key = format!("lk_{}", uuid::Uuid::new_v4().simple());
    sqlx::query("INSERT INTO api_keys (name, key_hash) VALUES ('test', $1)")
        .bind(liner::ratelimit::hash_key(&key))
        .execute(&db.pool)
        .await
        .unwrap();
    let ip = unique_ip();
    for _ in 0..5 {
        let res = app
            .clone()
            .oneshot(get("/v1/match?artist=&album=", &ip, Some(&key)))
            .await
            .unwrap();
        assert_eq!(res.status(), 400);
    }
}

#[tokio::test]
async fn a_batch_uses_one_request_per_item() {
    let db = Database::new().await;
    let app = app(&db.pool, 150).await;
    let batch = |path: &str, ip: &str, items: Value| {
        Request::post(path)
            .header("cf-connecting-ip", ip)
            .header("content-type", "application/json")
            .body(Body::from(items.to_string()))
            .unwrap()
    };
    // The lookups fail at once, because the test has no MusicBrainz server.
    let album = json!({"artist_name": "a", "album_name": "b"});
    let label = json!({"entity_type": "label", "mbid": uuid::Uuid::nil()});
    for (path, items) in [
        ("/v1/match/batch", json!({"albums": vec![album; 100]})),
        ("/v1/entities/names", json!({"entities": vec![label; 100]})),
    ] {
        let ip = unique_ip();
        let res = app
            .clone()
            .oneshot(batch(path, &ip, items.clone()))
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
        assert_eq!(res.headers()["cache-control"], "no-store", "{path}");
        // 100 of the 150 are gone, so 50 single requests fit and the next one does not.
        for expected in std::iter::repeat_n(400, 50).chain([429]) {
            let res = app
                .clone()
                .oneshot(get("/v1/match?artist=&album=", &ip, None))
                .await
                .unwrap();
            assert_eq!(res.status(), expected);
        }

        // A second batch does not fit in the rest of the minute.
        let ip = unique_ip();
        for expected in [200, 429] {
            let res = app
                .clone()
                .oneshot(batch(path, &ip, items.clone()))
                .await
                .unwrap();
            assert_eq!(res.status(), expected);
        }
    }
}

#[tokio::test]
async fn a_batch_over_the_whole_limit_is_a_bad_request() {
    let album = json!({"artist_name": "a", "album_name": "b"});
    let req = Request::post("/v1/match/batch")
        .header("cf-connecting-ip", unique_ip())
        .header("content-type", "application/json")
        .body(Body::from(json!({"albums": vec![album; 100]}).to_string()))
        .unwrap();
    let db = Database::new().await;
    let app = app(&db.pool, 60).await;
    // Waiting would not help, so this is not a 429.
    assert_eq!(app.oneshot(req).await.unwrap().status(), 400);
}

#[tokio::test]
async fn invalid_keys_use_up_the_anonymous_limit() {
    let db = Database::new().await;
    let app = app(&db.pool, 2).await;
    let ip = unique_ip();
    for expected in [401, 401, 429] {
        let res = app
            .clone()
            .oneshot(get("/v1/match?artist=&album=", &ip, Some("lk_nope")))
            .await
            .unwrap();
        assert_eq!(res.status(), expected);
    }
}

#[tokio::test]
async fn an_ipv6_64_shares_one_limit() {
    let db = Database::new().await;
    let app = app(&db.pool, 2).await;
    let network = uuid::Uuid::new_v4().as_u128() >> 64 << 64;
    let address = |host: u128| std::net::Ipv6Addr::from_bits(network | host).to_string();
    for (host, expected) in [(1, 400), (2, 400), (u64::MAX.into(), 429)] {
        let res = app
            .clone()
            .oneshot(get("/v1/match?artist=&album=", &address(host), None))
            .await
            .unwrap();
        assert_eq!(res.status(), expected);
    }
    let next_network = std::net::Ipv6Addr::from_bits(network ^ (1 << 64)).to_string();
    let res = app
        .oneshot(get("/v1/match?artist=&album=", &next_network, None))
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
}

#[tokio::test]
async fn the_documentation_page_shows_the_limits_and_is_not_limited() {
    let db = Database::new().await;
    let app = app(&db.pool, 1).await;
    let ip = unique_ip();
    for _ in 0..3 {
        let res = app.clone().oneshot(get("/", &ip, None)).await.unwrap();
        assert_eq!(res.status(), 200);
        assert_eq!(res.headers()["cache-control"], "no-store");
        let page = res.into_body().collect().await.unwrap().to_bytes();
        let page = String::from_utf8(page.to_vec()).unwrap();
        assert!(page.contains("<td>1 for each IPv4") && page.contains("<td>1000, unless"));
        assert!(!page.contains('$'), "a placeholder was not filled in");
    }
    // Paths that no route handles are errors too.
    let res = app
        .oneshot(get("/v1/no-such-path", &ip, None))
        .await
        .unwrap();
    assert_eq!(res.status(), 404);
    assert_eq!(res.headers()["cache-control"], "no-store");
}
