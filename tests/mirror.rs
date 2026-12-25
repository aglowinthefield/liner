//! How much load liner puts on the MusicBrainz mirror, and what it answers when the mirror
//! fails. Needs Redis (`docker compose up -d redis`).

use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        Arc,
    },
    time::{Duration, Instant},
};

mod common;

use axum::{
    body::Body,
    extract::{Path, RawQuery, State},
    http::{Request, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use common::{assert_redis_keeps, redis_url, RedisProxy};
use futures::future::join_all;
use http_body_util::BodyExt;
use liner::{build_router, cache::Cache, AppState};
use serde_json::{json, Value};
use tower::ServiceExt;
use uuid::Uuid;

const ARTIST: &str = "11111111-1111-1111-1111-111111111111";

#[derive(Default)]
struct Mirror {
    lookups: AtomicUsize,
    running: AtomicUsize,
    most_running: AtomicUsize,
    /// Answer 503 with MusicBrainz's JSON error body.
    failing: AtomicBool,
    /// Answer 404.
    missing: AtomicBool,
    /// Never answer.
    hanging: AtomicBool,
}

impl Mirror {
    /// Counts the lookup, takes 50 ms, then answers `body` unless told to fail or hang.
    async fn answer(&self, body: Value) -> Response {
        self.lookups.fetch_add(1, SeqCst);
        let running = self.running.fetch_add(1, SeqCst) + 1;
        self.most_running.fetch_max(running, SeqCst);
        tokio::time::sleep(Duration::from_millis(50)).await;
        self.running.fetch_sub(1, SeqCst);
        if self.hanging.load(SeqCst) {
            std::future::pending::<()>().await;
        }
        if self.missing.load(SeqCst) {
            return (StatusCode::NOT_FOUND, Json(json!({"error": "Not Found"}))).into_response();
        }
        if self.failing.load(SeqCst) {
            let error = json!({"error": "The MusicBrainz web server is currently busy."});
            return (StatusCode::SERVICE_UNAVAILABLE, Json(error)).into_response();
        }
        Json(body).into_response()
    }
}

/// A router in front of a fake mirror whose album searches find "Album" by "Band". Only a search
/// for "Nothing" finds nothing, and one for "Weak" gives "Album" a low score.
async fn liner() -> (Router, Arc<Mirror>) {
    liner_with_redis(&redis_url()).await
}

async fn liner_with_redis(redis_url: &str) -> (Router, Arc<Mirror>) {
    let mirror = Arc::new(Mirror::default());
    let fake = Router::new()
        .route(
            "/ws/2/release-group",
            get(
                |State(m): State<Arc<Mirror>>, RawQuery(query): RawQuery| async move {
                    let query = query.unwrap_or_default();
                    let score = if query.contains("Weak") { 50 } else { 100 };
                    let mut found = vec![json!({
                        "id": ARTIST, "title": "Album", "score": score,
                        "artist-credit": [{"name": "Band", "artist": {"id": ARTIST}}]
                    })];
                    if query.contains("Nothing") {
                        found.clear();
                    }
                    m.answer(json!({"release-groups": found})).await
                },
            ),
        )
        .route(
            "/ws/2/artist",
            get(|| async { Json(json!({"artists": []})) }),
        )
        .route(
            "/ws/2/label/{id}",
            get(
                |State(m): State<Arc<Mirror>>, Path(id): Path<Uuid>| async move {
                    if id.is_nil() {
                        let error = json!({"error": "Not Found"});
                        return (StatusCode::NOT_FOUND, Json(error)).into_response();
                    }
                    m.answer(json!({"id": id, "name": "Label"})).await
                },
            ),
        )
        .route(
            "/ws/2/release-group/{id}",
            get(|Path(id): Path<Uuid>| async move {
                Json(json!({"id": id, "title": "Album", "releases": [{"id": ARTIST}]}))
            }),
        )
        .with_state(mirror.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mb_api_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, fake).await.unwrap() });

    let router = build_router(AppState {
        pool: sqlx::PgPool::connect_lazy("postgres://127.0.0.1:1/unused").unwrap(),
        cache: Cache::connect(redis_url).await.unwrap(),
        mb_api_url,
        wiki: Default::default(),
        lastfm: None,
        fanart: None,
        listenbrainz: Default::default(),
        cover_art: Default::default(),
        llm: None,
        rate: liner::ratelimit::RateLimitConfig {
            anon_per_min: 100_000,
            key_per_min: 100_000,
            trust_proxy: true,
        },
    });
    (router, mirror)
}

async fn send(app: &Router, req: Request<Body>) -> (u16, Value) {
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status().as_u16();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

/// Matches "Album" by a band. A new `band` is never cached.
async fn match_album(app: &Router, band: &str) -> (u16, Value) {
    let uri = format!("/v1/match?artist={band}&album=Album");
    send(app, Request::get(uri).body(Body::empty()).unwrap()).await
}

async fn post(app: &Router, uri: &str, body: Value) -> (u16, Value) {
    let req = Request::post(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    send(app, req).await
}

fn new_band() -> String {
    format!("Band-{}", Uuid::new_v4())
}

#[tokio::test]
async fn identical_cold_requests_share_one_lookup() {
    let (app, mirror) = liner().await;
    let band = new_band();
    let answers = join_all((0..50).map(|_| match_album(&app, &band))).await;
    for (status, body) in answers {
        assert_eq!((status, &body["status"]), (200, &json!("confident")));
    }
    assert_eq!(mirror.lookups.load(SeqCst), 1);
}

#[tokio::test]
async fn at_most_eight_lookups_run_at_once() {
    let (app, mirror) = liner().await;
    let bands: Vec<String> = (0..40).map(|_| new_band()).collect();
    let answers = join_all(bands.iter().map(|band| match_album(&app, band))).await;
    assert!(answers.iter().all(|(status, _)| *status == 200));
    assert_eq!(mirror.lookups.load(SeqCst), 40);
    let most = mirror.most_running.load(SeqCst);
    assert!((2..=8).contains(&most), "{most} at once");
}

#[tokio::test]
async fn a_hanging_lookup_times_out_and_is_not_cached() {
    let (app, mirror) = liner().await;
    let band = new_band();
    mirror.hanging.store(true, SeqCst);
    let started = Instant::now();
    let (status, _) = match_album(&app, &band).await;
    assert_eq!(status, 500);
    assert!((4..8).contains(&started.elapsed().as_secs()));

    mirror.hanging.store(false, SeqCst);
    let (status, body) = match_album(&app, &band).await;
    assert_eq!((status, &body["status"]), (200, &json!("confident")));
}

#[tokio::test]
async fn a_failed_search_is_not_an_answer() {
    let (app, mirror) = liner().await;
    let band = new_band();
    let batch = json!({"albums": [{"artist_name": band, "album_name": "Album"}]});

    mirror.failing.store(true, SeqCst);
    let (status, body) = match_album(&app, &band).await;
    assert_eq!(status, 500, "{body}");
    let (status, body) = post(&app, "/v1/match/batch", batch.clone()).await;
    assert_eq!(status, 200);
    assert_eq!(body["matches"][0]["lookup_failed"], true);
    let search = Request::get(format!("/v1/search?q={band}"));
    let res = app
        .clone()
        .oneshot(search.body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), 500);
    assert_eq!(res.headers()["cache-control"], "no-store");

    mirror.failing.store(false, SeqCst);
    let (_, body) = post(&app, "/v1/match/batch", batch).await;
    assert_eq!(body["matches"][0]["status"], "confident");
    assert_eq!(body["matches"][0]["lookup_failed"], false);
}

#[tokio::test]
async fn names_are_cached_and_failures_are_not() {
    let (app, mirror) = liner().await;
    let label = Uuid::new_v4();
    let names = json!({"entities": [{"entity_type": "label", "mbid": label}]});

    mirror.failing.store(true, SeqCst);
    let (_, body) = post(&app, "/v1/entities/names", names.clone()).await;
    assert_eq!(body["entities"][0]["name"], Value::Null);

    mirror.failing.store(false, SeqCst);
    for _ in 0..2 {
        let (status, body) = post(&app, "/v1/entities/names", names.clone()).await;
        assert_eq!(
            (status, &body["entities"][0]["name"]),
            (200, &json!("Label"))
        );
    }
    assert_eq!(mirror.lookups.load(SeqCst), 2, "one failed, one cached");

    let unknown = json!({"entities": [{"entity_type": "label", "mbid": Uuid::nil()}]});
    let (_, body) = post(&app, "/v1/entities/names", unknown).await;
    assert_eq!(body["entities"][0]["name"], Value::Null);
}

#[tokio::test]
async fn searches_that_join_to_the_same_text_stay_apart() {
    let (app, mirror) = liner().await;
    let band = new_band();
    for query in ["{band}:b&album=c", "{band}&album=b:c"] {
        let uri = format!("/v1/match?artist={}", query.replace("{band}", &band));
        send(&app, Request::get(uri).body(Body::empty()).unwrap()).await;
    }
    assert_eq!(mirror.lookups.load(SeqCst), 2);
}

/// A 404 means "no such thing" only for the thing the caller asked for.
#[tokio::test]
async fn a_404_from_another_lookup_is_an_upstream_error() {
    let (app, mirror) = liner().await;
    mirror.missing.store(true, SeqCst);
    let (status, body) = match_album(&app, &new_band()).await;
    assert_eq!(status, 500, "{body}");

    // The mirror has the release group, but not the release in it.
    let uri = format!("/v1/release-group/{}", Uuid::new_v4());
    let (status, body) = send(&app, Request::get(uri).body(Body::empty()).unwrap()).await;
    assert_eq!(status, 500, "{body}");
}

#[tokio::test]
async fn a_waiter_gives_up_even_if_others_keep_restarting_the_lookup() {
    let (app, mirror) = liner().await;
    mirror.hanging.store(true, SeqCst);
    let band = new_band();
    let mut callers = Vec::new();
    for _ in 0..3 {
        let (app, band) = (app.clone(), band.clone());
        callers.push(tokio::spawn(async move {
            let started = Instant::now();
            (match_album(&app, &band).await.0, started.elapsed())
        }));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let survivor = callers.pop().unwrap();
    // Each caller leaves shortly before its lookup would time out, and the next one starts over.
    for caller in callers {
        tokio::time::sleep(Duration::from_millis(4500)).await;
        caller.abort();
    }
    let (status, waited) = survivor.await.unwrap();
    assert_eq!(status, 500);
    assert!(waited < Duration::from_secs(12), "waited {waited:?}");
    assert!(mirror.lookups.load(SeqCst) > 1, "nobody took over");
}

#[tokio::test]
async fn requests_stay_quick_while_redis_is_down() {
    let redis = RedisProxy::start().await;
    let (app, _) = liner_with_redis(&redis.url).await;
    redis.stop().await;
    for _ in 0..5 {
        let started = Instant::now();
        assert_eq!(match_album(&app, &new_band()).await.0, 200);
        assert!(started.elapsed() < Duration::from_secs(4));
    }
}

/// MusicBrainz can gain an album at any time, so a miss must not stay for as long as a match.
#[tokio::test]
async fn only_a_found_match_is_kept_for_long() {
    let (app, _) = liner().await;
    for (album, status, days, cache_control) in [
        ("Album", "confident", 7, "public, max-age=86400"),
        ("Other", "ambiguous", 1, "no-store"),
        ("Weak", "not_found", 1, "no-store"),
        ("Nothing", "not_found", 1, "no-store"),
    ] {
        let band = new_band();
        let uri = format!("/v1/match?artist={band}&album={album}");
        let req = Request::get(uri).body(Body::empty()).unwrap();
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.headers()["cache-control"], cache_control, "{album}");
        let body = res.into_body().collect().await.unwrap().to_bytes();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["status"], status, "{album}");

        let searched = json!([band.to_lowercase(), album.to_lowercase()]);
        assert_redis_keeps(&format!("liner:match:v4:{searched}"), days).await;
        if status != "confident" {
            let by_name = format!("liner:match:artist:v3:artist:\"{band}\"");
            assert_redis_keeps(&by_name, 1).await;
        }
    }
}
