//! What happens to an artist when an outside source refuses, fails, or is turned off.
//! Needs Postgres and Redis (`docker compose up -d`).

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use axum::{
    body::Body,
    extract::Path,
    http::{header, Request, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use http_body_util::BodyExt;
use liner::{
    build_router,
    cache::Cache,
    llm::Llm,
    ratelimit::RateLimitConfig,
    sources::{fanart::Fanart, lastfm::Lastfm, listenbrainz::ListenBrainz, wikipedia::Wikipedia},
    worker, AppState,
};
use serde_json::{json, Value};
use tokio::sync::{Mutex, MutexGuard};
use tower::ServiceExt;
use uuid::Uuid;

const B: &str = "b0000000-0000-4000-8000-000000000001";
const LASTFM_KEY: &str = "lastfm-secret";
const FANART_KEY: &str = "fanart-secret";
const LLM_KEY: &str = "llm-secret";
/// Nothing listens here, so every request fails.
const DOWN: &str = "http://127.0.0.1:1";

/// The tests share the jobs table, and a worker in one would run the jobs of another.
static JOBS: Mutex<()> = Mutex::const_new(());

async fn empty_queue(state: &AppState) -> MutexGuard<'static, ()> {
    let guard = JOBS.lock().await;
    sqlx::query("DELETE FROM jobs")
        .execute(&state.pool)
        .await
        .unwrap();
    guard
}

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

/// A server that gives every request the same answer. Returns its URL and a request counter.
async fn always(
    answer: impl Fn() -> Response + Clone + Send + Sync + 'static,
) -> (String, Arc<AtomicUsize>) {
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = hits.clone();
    let url = serve(Router::new().fallback(move || {
        counter.fetch_add(1, Ordering::SeqCst);
        let response = answer();
        async move { response }
    }))
    .await;
    (url, hits)
}

/// Last.fm's answer when the key's owner has no Pro subscription.
fn pro_required() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({"message": "Pro Required - The owner of this API key must have an active Pro subscription to call this method", "error": 33})),
    )
        .into_response()
}

async fn fake_mb() -> String {
    serve(
        Router::new()
            .route(
                "/ws/2/artist/{id}",
                get(|Path(id): Path<String>| async move {
                    Json(json!({"id": id, "name": "Fake Band", "sort-name": "Fake Band",
                        "relations": [{"type": "wikidata", "url": {"resource": "https://www.wikidata.org/wiki/Q42"}}]}))
                }),
            )
            .route("/ws/2/release-group", get(|| async { Json(json!({"release-groups": []})) })),
    )
    .await
}

async fn fake_wiki() -> String {
    serve(
        Router::new()
            .route(
                "/w/api.php",
                get(|| async {
                    Json(json!({"entities": {"Q42": {"sitelinks": {"enwiki": {"title": "Fake Band"}}}}}))
                }),
            )
            .route(
                "/api/rest_v1/page/summary/{title}",
                get(|| async {
                    Json(json!({"type": "standard", "title": "Fake Band", "extract": "Fake Band is a band.",
                        "content_urls": {"desktop": {"page": "https://en.wikipedia.org/wiki/Fake_Band"}}}))
                }),
            ),
    )
    .await
}

async fn working_lastfm() -> String {
    serve(Router::new().route(
        "/2.0/",
        get(|axum::extract::RawQuery(q): axum::extract::RawQuery| async move {
            if q.unwrap().contains("artist.getinfo") {
                Json(json!({"artist": {"url": "https://www.last.fm/music/Fake+Band",
                    "bio": {"summary": "From Last.fm."}, "tags": {"tag": [{"name": "grunge"}]}}}))
            } else {
                Json(json!({"similarartists": {"artist": [{"name": "Band B", "mbid": B, "match": "0.9"}]}}))
            }
        }),
    ))
    .await
}

/// A state whose only working source is Wikipedia.
async fn state() -> AppState {
    let redis_url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://localhost:6380".into());
    let db_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://liner:liner@localhost:5433/liner".into());
    let pool = sqlx::PgPool::connect(&db_url).await.unwrap();
    sqlx::migrate!().run(&pool).await.unwrap();
    let wiki = fake_wiki().await;
    AppState {
        pool,
        cache: Cache::connect(&redis_url).await.unwrap(),
        mb_api_url: fake_mb().await,
        wiki: Wikipedia::new(&wiki, &wiki),
        lastfm: None,
        fanart: None,
        listenbrainz: ListenBrainz::new(DOWN),
        cover_art: Default::default(),
        llm: None,
        rate: RateLimitConfig {
            anon_per_min: 100_000,
            key_per_min: 100_000,
            trust_proxy: true,
        },
    }
}

async fn get_json(state: &AppState, uri: &str) -> (u16, Value) {
    send(state, Request::get(uri)).await
}

/// Like [`get_json`], from a caller who may have the LLM rank artists.
async fn get_json_with_key(state: &AppState, uri: &str) -> (u16, Value) {
    let key = format!("lk_{}", Uuid::new_v4().simple());
    sqlx::query("INSERT INTO api_keys (name, key_hash) VALUES ('test', $1)")
        .bind(liner::ratelimit::hash_key(&key))
        .execute(&state.pool)
        .await
        .unwrap();
    send(state, Request::get(uri).header("x-liner-key", key)).await
}

async fn send(state: &AppState, request: axum::http::request::Builder) -> (u16, Value) {
    let res = build_router(state.clone())
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status().as_u16();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// Requests a new artist and runs its job once. Returns its ID and the next answer.
async fn enrich_new_artist(state: &AppState) -> (Uuid, Value) {
    let id = Uuid::new_v4();
    let uri = format!("/v1/artist/{id}");
    assert_eq!(get_json(state, &uri).await.1["enrichment"], "pending");
    assert!(worker::run_one(state).await.unwrap());
    (id, get_json(state, &uri).await.1)
}

async fn last_error(state: &AppState, id: Uuid) -> Option<String> {
    sqlx::query_scalar("SELECT last_error FROM jobs WHERE mbid = $1 ORDER BY id DESC LIMIT 1")
        .bind(id)
        .fetch_one(&state.pool)
        .await
        .unwrap()
}

async fn count_jobs(state: &AppState, id: Uuid) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM jobs WHERE mbid = $1")
        .bind(id)
        .fetch_one(&state.pool)
        .await
        .unwrap()
}

/// Moves the time at which the artist's failed sources may be asked again into the past.
async fn make_retry_due(state: &AppState, id: Uuid) {
    sqlx::query("UPDATE jobs SET run_after = now() - interval '1 second' WHERE mbid = $1")
        .bind(id)
        .execute(&state.pool)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_lastfm_refusal_leaves_the_artist_complete_and_is_retried_later() {
    let (lastfm, hits) = always(pro_required).await;
    let mut state = state().await;
    state.lastfm = Some(Lastfm::new(&lastfm, LASTFM_KEY));
    let _guard = empty_queue(&state).await;

    let (id, body) = enrich_new_artist(&state).await;
    let uri = format!("/v1/artist/{id}");
    assert_eq!(body["enrichment"], "complete");
    assert_eq!(body["bio"]["source"], "wikipedia");
    assert_eq!(body["attribution"], json!([]));
    let error = last_error(&state, id).await.unwrap();
    assert!(error.contains("Pro Required"), "{error}");

    // A refusal holds for every artist, so the next one does not ask Last.fm again.
    let (_, body) = enrich_new_artist(&state).await;
    assert_eq!(body["enrichment"], "complete");
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    // Nothing is queued before the retry is due.
    get_json(&state, &uri).await;
    assert_eq!(count_jobs(&state, id).await, 1);

    // Then one job is, and the artist stays complete while it waits and after it runs.
    make_retry_due(&state, id).await;
    for _ in 0..2 {
        assert_eq!(get_json(&state, &uri).await.1["enrichment"], "complete");
    }
    assert_eq!(count_jobs(&state, id).await, 2);
    assert!(worker::run_one(&state).await.unwrap());
    assert_eq!(get_json(&state, &uri).await.1["enrichment"], "complete");
    assert_eq!(count_jobs(&state, id).await, 2);

    // Once the key works, a restarted worker fills the gap.
    state.lastfm = Some(Lastfm::new(&working_lastfm().await, LASTFM_KEY));
    make_retry_due(&state, id).await;
    get_json(&state, &uri).await;
    assert!(worker::run_one(&state).await.unwrap());
    let (_, body) = get_json(&state, &uri).await;
    assert_eq!(body["tags"], json!(["grunge"]));
    assert_eq!(body["bio"]["source"], "wikipedia");
    assert_eq!(
        body["attribution"][0]["url"],
        "https://www.last.fm/music/Fake+Band"
    );
    assert_eq!(last_error(&state, id).await, None);
}

#[tokio::test]
async fn an_artist_completes_when_its_only_source_refuses() {
    let (lastfm, _) = always(pro_required).await;
    let (wiki, _) = always(|| StatusCode::FORBIDDEN.into_response()).await;
    let mut state = state().await;
    state.wiki = Wikipedia::new(&wiki, &wiki);
    state.lastfm = Some(Lastfm::new(&lastfm, LASTFM_KEY));
    let _guard = empty_queue(&state).await;
    let (_, body) = enrich_new_artist(&state).await;
    assert_eq!(body["enrichment"], "complete");
}

#[tokio::test]
async fn a_lastfm_rate_limit_does_not_hold_up_other_sources() {
    let (lastfm, hits) = always(|| {
        (
            StatusCode::TOO_MANY_REQUESTS,
            [(header::RETRY_AFTER, "120")],
        )
            .into_response()
    })
    .await;
    let mut state = state().await;
    state.lastfm = Some(Lastfm::new(&lastfm, LASTFM_KEY));
    let _guard = empty_queue(&state).await;
    for _ in 0..2 {
        let (_, body) = enrich_new_artist(&state).await;
        assert_eq!(body["enrichment"], "complete");
        assert_eq!(body["bio"]["source"], "wikipedia");
    }
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_artist_completes_with_lastfm_turned_off() {
    let state = state().await;
    let _guard = empty_queue(&state).await;
    let (id, body) = enrich_new_artist(&state).await;
    assert_eq!(body["enrichment"], "complete");
    assert_eq!(body["bio"]["source"], "wikipedia");
    assert_eq!(last_error(&state, id).await, None);
}

#[tokio::test]
async fn stored_errors_hold_no_keys_or_query_strings() {
    let (refuses, _) = always(pro_required).await;
    let (breaks, _) = always(|| StatusCode::BAD_GATEWAY.into_response()).await;
    let (not_json, _) = always(|| "<html>".into_response()).await;
    let (echoes_key, _) = always(|| {
        Json(json!({"error": 8, "message": format!("bad call api_key={LASTFM_KEY}")}))
            .into_response()
    })
    .await;
    let mut state = state().await;
    let _guard = empty_queue(&state).await;
    for url in [&refuses, &breaks, &not_json, &echoes_key, DOWN] {
        state.lastfm = Some(Lastfm::new(url, LASTFM_KEY));
        state.fanart = Some(Fanart::new(url, FANART_KEY));
        // With Wikipedia down as well, the job takes the path for jobs that failed outright.
        for wiki in [state.wiki.clone(), Wikipedia::new(url, url)] {
            let state = AppState {
                wiki,
                ..state.clone()
            };
            let (id, _) = enrich_new_artist(&state).await;
            let error = last_error(&state, id).await.unwrap();
            assert!(!error.contains("secret") && !error.contains('?'), "{error}");
            // A job left pending would run in the next round.
            sqlx::query("DELETE FROM jobs")
                .execute(&state.pool)
                .await
                .unwrap();
        }
    }

    // The LLM's key travels in a header, but its error bodies can quote it.
    let (lb, _) =
        always(|| Json(json!([{"artist_mbid": B, "name": "Band B", "score": 1}])).into_response())
            .await;
    state.listenbrainz = ListenBrainz::new(&lb);
    state.lastfm = None;
    for status in [StatusCode::UNAUTHORIZED, StatusCode::BAD_REQUEST] {
        let (llm, _) = always(move || (status, format!("bad key {LLM_KEY}")).into_response()).await;
        state.llm = Some(Llm::new(&llm, LLM_KEY, "test-model", 1_000_000));
        let id = Uuid::new_v4();
        get_json_with_key(&state, &format!("/v1/artist/{id}/similar")).await;
        assert!(worker::run_one(&state).await.unwrap());
        let error = last_error(&state, id).await.unwrap();
        assert!(
            error.contains("llm returned") && !error.contains("secret"),
            "{error}"
        );
        sqlx::query("DELETE FROM jobs")
            .execute(&state.pool)
            .await
            .unwrap();
    }

    // MusicBrainz has no key, but its URLs have query strings.
    state.mb_api_url = breaks;
    let id = Uuid::new_v4();
    liner::jobs::enqueue(&state.pool, "enrich", id)
        .await
        .unwrap();
    assert!(worker::run_one(&state).await.unwrap());
    let error = last_error(&state, id).await.unwrap();
    assert!(error.contains("502") && !error.contains('?'), "{error}");
}

#[tokio::test]
async fn similar_artists_are_ranked_without_lastfm_and_again_once_it_answers() {
    let (lastfm, _) = always(pro_required).await;
    let (lb, _) = always(|| {
        Json(json!([{"artist_mbid": B, "name": "Band B", "score": 100}])).into_response()
    })
    .await;
    let rankings = Arc::new(AtomicUsize::new(0));
    let counter = rankings.clone();
    let llm = serve(Router::new().route(
        "/chat/completions",
        post(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            async {
                let picks = json!({"similar": [{"mbid": B, "score": 0.9, "kind": "sound", "reason": "Same city."}]});
                Json(json!({"choices": [{"message": {"content": picks.to_string()}}]}))
            }
        }),
    ))
    .await;
    let mut state = state().await;
    state.lastfm = Some(Lastfm::new(&lastfm, LASTFM_KEY));
    state.listenbrainz = ListenBrainz::new(&lb);
    state.llm = Some(Llm::new(&llm, LLM_KEY, "test-model", 1_000_000));
    let _guard = empty_queue(&state).await;

    let id = Uuid::new_v4();
    let uri = format!("/v1/artist/{id}/similar");
    assert_eq!(get_json_with_key(&state, &uri).await.0, 202);
    assert!(worker::run_one(&state).await.unwrap());
    let (_, body) = get_json_with_key(&state, &uri).await;
    assert_eq!(body["status"], "ready");
    assert_eq!(body["similar"][0]["sources"], json!(["listenbrainz"]));
    assert_eq!(body["attribution"], json!([]));

    // The retry is refused too. It must not pay for the same ranking again.
    make_retry_due(&state, id).await;
    assert_eq!(get_json_with_key(&state, &uri).await.1["status"], "ready");
    assert!(worker::run_one(&state).await.unwrap());
    assert_eq!(rankings.load(Ordering::SeqCst), 1);

    state.lastfm = Some(Lastfm::new(&working_lastfm().await, LASTFM_KEY));
    make_retry_due(&state, id).await;
    assert_eq!(get_json_with_key(&state, &uri).await.1["status"], "ready");
    assert!(worker::run_one(&state).await.unwrap());
    let (_, body) = get_json_with_key(&state, &uri).await;
    assert_eq!(
        body["similar"][0]["sources"],
        json!(["lastfm", "listenbrainz"])
    );
    assert_eq!(body["attribution"][0]["name"], "Last.fm");
    assert_eq!(rankings.load(Ordering::SeqCst), 2);
}

/// With nothing to show, a retry must not turn the finished answer back into a 202.
#[tokio::test]
async fn an_artist_without_similar_artists_stays_finished_during_a_retry() {
    let (lastfm, _) = always(pro_required).await;
    let (lb, _) = always(|| Json(json!([])).into_response()).await;
    let mut state = state().await;
    state.lastfm = Some(Lastfm::new(&lastfm, LASTFM_KEY));
    state.listenbrainz = ListenBrainz::new(&lb);
    let _guard = empty_queue(&state).await;

    let id = Uuid::new_v4();
    let uri = format!("/v1/artist/{id}/similar");
    assert_eq!(get_json(&state, &uri).await.0, 202);
    assert!(worker::run_one(&state).await.unwrap());
    assert_eq!(get_json(&state, &uri).await.0, 200);
    make_retry_due(&state, id).await;
    assert_eq!(get_json(&state, &uri).await.0, 200);
    assert_eq!(count_jobs(&state, id).await, 2);
}
