//! What happens to an artist when an outside source refuses, fails, or is turned off.
//! Needs Postgres and Redis (`docker compose up -d`).

mod common;

use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
};

use axum::{
    body::Body,
    extract::Path,
    http::{header, Request, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use common::{assert_redis_keeps, redis_url, Database, RedisProxy};
use http_body_util::BodyExt;
use liner::{
    build_router,
    cache::Cache,
    jobs, lastfm_cap,
    llm::Llm,
    ratelimit::RateLimitConfig,
    similar,
    sources::{
        coverart::CoverArt, fanart::Fanart, lastfm::Lastfm, listenbrainz::ListenBrainz,
        wikipedia::Wikipedia,
    },
    worker, AppState,
};
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, Transaction};
use tower::ServiceExt;
use uuid::Uuid;

const B: &str = "b0000000-0000-4000-8000-000000000001";
const LASTFM_KEY: &str = "lastfm-secret";
const FANART_KEY: &str = "fanart-secret";
const LLM_KEY: &str = "llm-secret";
/// Nothing listens here, so every request fails.
const DOWN: &str = "http://127.0.0.1:1";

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
            .route("/ws/2/release-group", get(|| async { Json(json!({"release-groups": []})) }))
            .route(
                "/ws/2/release-group/{id}",
                get(|Path(id): Path<String>| async move {
                    Json(json!({"id": id, "title": "Album", "releases": [{"id": B}]}))
                }),
            )
            .route("/ws/2/release/{id}", get(|| async { Json(json!({"id": B})) })),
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
async fn state(pool: &PgPool) -> AppState {
    let wiki = fake_wiki().await;
    AppState {
        pool: pool.clone(),
        cache: Cache::connect(&redis_url()).await.unwrap(),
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
    send(state, with_new_key(state, uri).await).await
}

/// A request with a valid API key.
async fn with_new_key(state: &AppState, uri: &str) -> axum::http::request::Builder {
    let key = format!("lk_{}", Uuid::new_v4().simple());
    sqlx::query("INSERT INTO api_keys (name, key_hash) VALUES ('test', $1)")
        .bind(liner::ratelimit::hash_key(&key))
        .execute(&state.pool)
        .await
        .unwrap();
    Request::get(uri).header("x-liner-key", key)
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
    sqlx::query("UPDATE artist_schedule SET next_at = now() - interval '1 second' WHERE mbid = $1")
        .bind(id)
        .execute(&state.pool)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_lastfm_refusal_leaves_the_artist_complete_and_is_retried_later() {
    let (lastfm, hits) = always(pro_required).await;
    let db = Database::new().await;
    let mut state = state(&db.pool).await;
    state.lastfm = Some(Lastfm::new(&lastfm, LASTFM_KEY));

    let (id, body) = enrich_new_artist(&state).await;
    let uri = format!("/v1/artist/{id}");
    assert_eq!(body["enrichment"], "complete");
    assert_eq!(body["bio"]["source"], "wikipedia");
    assert_eq!(body["attribution"], json!([]));
    let error = last_error(&state, id).await.unwrap();
    assert!(error.contains("error 33"), "{error}");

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
    let db = Database::new().await;
    let mut state = state(&db.pool).await;
    state.wiki = Wikipedia::new(&wiki, &wiki);
    state.lastfm = Some(Lastfm::new(&lastfm, LASTFM_KEY));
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
    let db = Database::new().await;
    let mut state = state(&db.pool).await;
    state.lastfm = Some(Lastfm::new(&lastfm, LASTFM_KEY));
    for _ in 0..2 {
        let (_, body) = enrich_new_artist(&state).await;
        assert_eq!(body["enrichment"], "complete");
        assert_eq!(body["bio"]["source"], "wikipedia");
    }
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_artist_completes_with_lastfm_turned_off() {
    let db = Database::new().await;
    let state = state(&db.pool).await;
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
    let db = Database::new().await;
    // Last.fm's answer to a good request, with a string where an object belongs.
    let (wrong_type, _) = always(|| {
        Json(json!({"artist": LASTFM_KEY, "similarartists": LASTFM_KEY})).into_response()
    })
    .await;
    let (echoes_request, _) = always(|| {
        Json(json!({"error": 8, "message": "failed: /2.0/?method=artist.getinfo&mbid=123"}))
            .into_response()
    })
    .await;
    let mut state = state(&db.pool).await;
    for url in [
        &refuses,
        &breaks,
        &not_json,
        &echoes_key,
        &wrong_type,
        &echoes_request,
        DOWN,
    ] {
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
            error.contains("llm answered") && !error.contains("secret"),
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
    jobs::request(&state.pool, "enrich", id, false, false)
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
    let db = Database::new().await;
    let mut state = state(&db.pool).await;
    state.lastfm = Some(Lastfm::new(&lastfm, LASTFM_KEY));
    state.listenbrainz = ListenBrainz::new(&lb);
    state.llm = Some(Llm::new(&llm, LLM_KEY, "test-model", 1_000_000));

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
    let db = Database::new().await;
    let mut state = state(&db.pool).await;
    state.lastfm = Some(Lastfm::new(&lastfm, LASTFM_KEY));
    state.listenbrainz = ListenBrainz::new(&lb);

    let id = Uuid::new_v4();
    let uri = format!("/v1/artist/{id}/similar");
    assert_eq!(get_json(&state, &uri).await.0, 202);
    assert!(worker::run_one(&state).await.unwrap());
    assert_eq!(get_json(&state, &uri).await.0, 200);
    make_retry_due(&state, id).await;
    assert_eq!(get_json(&state, &uri).await.0, 200);
    assert_eq!(count_jobs(&state, id).await, 2);
}

/// ListenBrainz and an LLM that rank one artist, and Last.fm refusing until `lastfm` is replaced.
struct Ranking {
    state: AppState,
    llm_calls: Arc<AtomicUsize>,
    llm_fails: Arc<AtomicBool>,
}

impl Ranking {
    async fn new(pool: &PgPool, daily_cap: u32) -> Self {
        let (lastfm, _) = always(pro_required).await;
        let (lb, _) = always(band_b).await;
        let llm_fails = Arc::new(AtomicBool::new(false));
        let fails = llm_fails.clone();
        let (llm, llm_calls) = always(move || {
            if fails.load(Ordering::SeqCst) {
                return StatusCode::BAD_GATEWAY.into_response();
            }
            let picks = json!({"similar": [{"mbid": B, "score": 0.9, "kind": "sound", "reason": "Same city."}]});
            Json(json!({"choices": [{"message": {"content": picks.to_string()}}]})).into_response()
        })
        .await;
        let mut state = state(pool).await;
        state.lastfm = Some(Lastfm::new(&lastfm, LASTFM_KEY));
        state.listenbrainz = ListenBrainz::new(&lb);
        state.llm = Some(Llm::new(&llm, LLM_KEY, "test-model", daily_cap));
        Self {
            state,
            llm_calls,
            llm_fails,
        }
    }

    /// Asks with an API key and runs the job that queues. Returns the next answer.
    async fn rank(&self, id: Uuid) -> Value {
        let uri = format!("/v1/artist/{id}/similar");
        get_json_with_key(&self.state, &uri).await;
        assert!(worker::run_one(&self.state).await.unwrap());
        get_json(&self.state, &uri).await.1
    }

    fn llm_calls(&self) -> usize {
        self.llm_calls.load(Ordering::SeqCst)
    }
}

fn band_b() -> Response {
    Json(json!([{"artist_mbid": B, "name": "Band B", "score": 100}])).into_response()
}

#[tokio::test]
async fn a_recovered_source_is_ranked_after_the_llm_failed() {
    let db = Database::new().await;
    let mut liner = Ranking::new(&db.pool, 1000).await;
    let id = Uuid::new_v4();
    assert_eq!(liner.rank(id).await["status"], "ready");

    liner.state.lastfm = Some(Lastfm::new(&working_lastfm().await, LASTFM_KEY));
    make_retry_due(&liner.state, id).await;
    liner.llm_fails.store(true, Ordering::SeqCst);
    let body = liner.rank(id).await;
    assert_eq!(body["similar"][0]["sources"], json!(["listenbrainz"]));

    liner.llm_fails.store(false, Ordering::SeqCst);
    sqlx::query("UPDATE jobs SET run_after = now()")
        .execute(&db.pool)
        .await
        .unwrap();
    let body = liner.rank(id).await;
    assert_eq!(
        body["similar"][0]["sources"],
        json!(["lastfm", "listenbrainz"])
    );
}

#[tokio::test]
async fn a_recovered_source_is_ranked_the_day_after_the_cap_ran_out() {
    let db = Database::new().await;
    let mut liner = Ranking::new(&db.pool, 1).await;
    let id = Uuid::new_v4();
    assert_eq!(liner.rank(id).await["status"], "ready");

    liner.state.lastfm = Some(Lastfm::new(&working_lastfm().await, LASTFM_KEY));
    make_retry_due(&liner.state, id).await;
    let body = liner.rank(id).await;
    assert_eq!(body["similar"][0]["sources"], json!(["listenbrainz"]));

    // Asking again today queues nothing.
    let uri = format!("/v1/artist/{id}/similar");
    get_json_with_key(&liner.state, &uri).await;
    assert!(!worker::run_one(&liner.state).await.unwrap());

    for next_day in [
        "UPDATE llm_daily_usage SET day = day - 1",
        "UPDATE artist_schedule SET rank_at = rank_at - interval '1 day'",
    ] {
        sqlx::query(next_day).execute(&db.pool).await.unwrap();
    }
    let body = liner.rank(id).await;
    assert_eq!(
        body["similar"][0]["sources"],
        json!(["lastfm", "listenbrainz"])
    );
    assert_eq!(liner.llm_calls(), 2);
}

/// Lets the artist's stored candidates and its retry come due.
async fn expire_candidates(state: &AppState, id: Uuid) {
    sqlx::query(
        "UPDATE similar_candidates SET fetched_at = fetched_at - interval '8 days'
         WHERE from_mbid = $1",
    )
    .bind(id)
    .execute(&state.pool)
    .await
    .unwrap();
    make_retry_due(state, id).await;
}

#[tokio::test]
async fn a_ranking_that_picks_nobody_is_finished() {
    let db = Database::new().await;
    let mut liner = Ranking::new(&db.pool, 1000).await;
    let (llm, llm_calls) = always(|| {
        Json(json!({"choices": [{"message": {"content": "{\"similar\": []}"}}]})).into_response()
    })
    .await;
    let picks_nobody = Some(Llm::new(&llm, LLM_KEY, "test-model", 1000));
    let picks_b = std::mem::replace(&mut liner.state.llm, picks_nobody.clone());

    let id = Uuid::new_v4();
    assert_eq!(liner.rank(id).await["status"], "candidates");
    // Neither a retry nor another request pays again.
    sqlx::query("UPDATE jobs SET run_after = now()")
        .execute(&db.pool)
        .await
        .unwrap();
    get_json_with_key(&liner.state, &format!("/v1/artist/{id}/similar")).await;
    assert!(!worker::run_one(&liner.state).await.unwrap());
    assert_eq!(llm_calls.load(Ordering::SeqCst), 1);

    // It replaces an older ranking.
    liner.state.llm = picks_b;
    let id = Uuid::new_v4();
    assert_eq!(liner.rank(id).await["status"], "ready");
    liner.state.llm = picks_nobody;
    liner.state.lastfm = Some(Lastfm::new(&working_lastfm().await, LASTFM_KEY));
    make_retry_due(&liner.state, id).await;
    assert_eq!(liner.rank(id).await["status"], "candidates");
}

#[tokio::test]
async fn picks_that_are_all_unusable_are_still_an_error() {
    let db = Database::new().await;
    let mut liner = Ranking::new(&db.pool, 1000).await;
    let (llm, _) = always(|| {
        let invented = json!({"similar": [{"mbid": Uuid::new_v4(), "score": 1, "kind": "sound", "reason": ""}]});
        Json(json!({"choices": [{"message": {"content": invented.to_string()}}]})).into_response()
    })
    .await;
    liner.state.llm = Some(Llm::new(&llm, LLM_KEY, "test-model", 1000));
    let id = Uuid::new_v4();
    liner.rank(id).await;
    let error = last_error(&liner.state, id).await.unwrap();
    assert!(error.contains("no usable picks"), "{error}");
}

#[tokio::test]
async fn a_recovered_source_is_ranked_again_only_if_its_artists_changed() {
    let db = Database::new().await;
    let mut liner = Ranking::new(&db.pool, 1000).await;
    let refusing = liner.state.lastfm.clone();
    liner.state.lastfm = Some(Lastfm::new(&working_lastfm().await, LASTFM_KEY));
    let id = Uuid::new_v4();
    liner.rank(id).await;
    assert_eq!(liner.llm_calls(), 1);

    let (changed, _) = always(|| {
        Json(json!({"similarartists": {"artist": [
            {"name": "Band C", "mbid": "c0000000-0000-4000-8000-000000000001", "match": "0.9"}]}}))
        .into_response()
    })
    .await;
    for (recovered, calls) in [(working_lastfm().await, 1), (changed, 2)] {
        expire_candidates(&liner.state, id).await;
        liner.state.lastfm = refusing.clone();
        liner.rank(id).await;
        liner.state.lastfm = Some(Lastfm::new(&recovered, LASTFM_KEY));
        make_retry_due(&liner.state, id).await;
        liner.rank(id).await;
        assert_eq!(liner.llm_calls(), calls);
    }
}

#[tokio::test]
async fn changed_candidates_are_ranked_again_only_for_a_new_request_with_a_key() {
    let db = Database::new().await;
    let mut liner = Ranking::new(&db.pool, 1000).await;
    let id = Uuid::new_v4();
    let uri = format!("/v1/artist/{id}/similar");
    get_json_with_key(&liner.state, &uri).await;
    let job = jobs::claim(&db.pool, &[]).await.unwrap().unwrap();
    similar::run_job(&liner.state, id).await.unwrap();
    // The ranking is stored, so asking now, before the job is marked done, must leave no request.
    get_json_with_key(&liner.state, &uri).await;
    jobs::complete(&db.pool, &job, None, true).await.unwrap();
    get_json_with_key(&liner.state, &uri).await;
    assert_eq!(liner.llm_calls(), 1);

    // A week later, a request without a key has the sources asked, and they changed.
    let (changed, _) = always(|| {
        Json(json!([
            {"artist_mbid": B, "name": "Band B", "score": 100},
            {"artist_mbid": "c0000000-0000-4000-8000-000000000001", "name": "Band C", "score": 90}]))
        .into_response()
    })
    .await;
    liner.state.listenbrainz = ListenBrainz::new(&changed);
    expire_candidates(&liner.state, id).await;
    get_json(&liner.state, &uri).await;
    assert!(worker::run_one(&liner.state).await.unwrap());
    get_json(&liner.state, &uri).await;
    assert!(!worker::run_one(&liner.state).await.unwrap());
    assert_eq!(liner.llm_calls(), 1);

    liner.rank(id).await;
    assert_eq!(liner.llm_calls(), 2);
}

#[tokio::test]
async fn a_requested_ranking_waits_without_jobs_while_the_llm_is_off() {
    let db = Database::new().await;
    let mut liner = Ranking::new(&db.pool, 0).await;
    let id = Uuid::new_v4();
    assert_eq!(liner.rank(id).await["status"], "candidates");
    // The cap of 0 moved the ranking to tomorrow, and now it is tomorrow.
    sqlx::query("UPDATE artist_schedule SET rank_at = now()")
        .execute(&db.pool)
        .await
        .unwrap();

    let uri = format!("/v1/artist/{id}/similar");
    let no_llm = AppState {
        llm: None,
        ..liner.state.clone()
    };
    get_json(&no_llm, &uri).await;
    get_json_with_key(&no_llm, &uri).await;
    assert!(!worker::run_one(&no_llm).await.unwrap());
    assert_eq!(count_jobs(&no_llm, id).await, 1);
    // A cached answer would hide the request that has the artist ranked later.
    sqlx::query("UPDATE artist_schedule SET next_at = now() + interval '7 days'")
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(cache_control(&no_llm, &uri).await, "no-store");

    // Once there is an LLM again, any request leads to the ranking.
    liner.state = Ranking::new(&db.pool, 1000).await.state;
    get_json(&liner.state, &uri).await;
    assert!(worker::run_one(&liner.state).await.unwrap());
    assert_eq!(get_json(&liner.state, &uri).await.1["status"], "ready");
}

/// The job of another request comes, and here even goes, between this request's first look at the
/// artist and its attempt to queue a job.
#[tokio::test]
async fn a_request_that_loses_a_race_reports_the_other_requests_job() {
    let db = Database::new().await;
    let state = state(&db.pool).await;
    for (job_status, finished, expected) in [
        ("done", "now()", "complete"),
        ("running", "NULL", "pending"),
    ] {
        let id = Uuid::new_v4();
        let mut other = db.pool.begin().await.unwrap();
        for sql in [
            format!(
                "INSERT INTO jobs (kind, mbid, status) VALUES ('enrich', '{id}', '{job_status}')"
            ),
            format!(
                "INSERT INTO artist_schedule (kind, mbid, finished_at, next_at)
                 VALUES ('enrich', '{id}', {finished}, now() + interval '30 days')"
            ),
        ] {
            sqlx::query(&sql).execute(&mut *other).await.unwrap();
        }
        // This request can't see those rows yet, and then waits for them.
        let uri = format!("/v1/artist/{id}");
        let (_, body) = commit_once_waited_for(&db.pool, other, "", get_json(&state, &uri)).await;
        assert_eq!(body["enrichment"], expected);
    }
}

/// Runs `request` until it waits for a lock that `other` holds, then runs the SQL `last` in
/// `other`, commits it, and returns the answer.
async fn commit_once_waited_for<T>(
    pool: &PgPool,
    mut other: Transaction<'_, Postgres>,
    last: &str,
    request: impl Future<Output = T>,
) -> T {
    let commit = async {
        let waits = "SELECT EXISTS (SELECT FROM pg_stat_activity
                     WHERE datname = current_database() AND wait_event_type = 'Lock')";
        while !sqlx::query_scalar::<_, bool>(waits)
            .fetch_one(pool)
            .await
            .unwrap()
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        sqlx::raw_sql(last).execute(&mut *other).await.unwrap();
        other.commit().await.unwrap();
    };
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        tokio::join!(request, commit).0
    })
    .await
    .expect("the request never waited for the other transaction")
}

#[tokio::test]
async fn a_source_that_returns_only_the_artist_itself_pays_for_no_ranking() {
    let db = Database::new().await;
    let mut liner = Ranking::new(&db.pool, 1000).await;
    let id = Uuid::new_v4();
    liner.rank(id).await;
    assert_eq!(liner.llm_calls(), 1);

    let (itself, _) = always(move || {
        Json(json!({"similarartists": {"artist": [{"name": "Fake Band", "mbid": id, "match": "1"}]}}))
            .into_response()
    })
    .await;
    liner.state.lastfm = Some(Lastfm::new(&itself, LASTFM_KEY));
    liner.state.listenbrainz = ListenBrainz::new(DOWN);
    sqlx::query("UPDATE similar_candidates SET fetched_at = now() - interval '8 days'")
        .execute(&db.pool)
        .await
        .unwrap();
    for _ in 0..2 {
        make_retry_due(&liner.state, id).await;
        liner.rank(id).await;
    }
    assert_eq!(liner.llm_calls(), 1);
}

#[tokio::test]
async fn no_endpoint_asks_a_refusing_source_early_even_without_redis() {
    let db = Database::new().await;
    let redis = RedisProxy::start().await;
    let (lastfm, _) = always(pro_required).await;
    let (lb, _) = always(|| Json(json!([])).into_response()).await;
    let mut state = state(&db.pool).await;
    state.cache = Cache::connect(&redis.url).await.unwrap();
    state.lastfm = Some(Lastfm::new(&lastfm, LASTFM_KEY));
    state.listenbrainz = ListenBrainz::new(&lb);

    let id = Uuid::new_v4();
    let uris = [
        format!("/v1/artist/{id}"),
        format!("/v1/artist/{id}/similar"),
        format!("/v1/graph/{id}"),
    ];
    for uri in &uris {
        get_json(&state, uri).await;
    }
    while worker::run_one(&state).await.unwrap() {}
    assert_eq!(count_jobs(&state, id).await, 2, "one of each kind");

    redis.stop().await;
    for uri in uris.iter().chain(&uris) {
        assert_eq!(get_json(&state, uri).await.0, 200);
    }
    assert_eq!(count_jobs(&state, id).await, 2);
}

#[tokio::test]
async fn a_missing_source_is_retried_after_its_job_was_pruned() {
    let db = Database::new().await;
    let liner = Ranking::new(&db.pool, 1000).await;
    let id = Uuid::new_v4();
    liner.rank(id).await;
    sqlx::query("UPDATE jobs SET updated_at = now() - interval '8 days'")
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(jobs::prune(&db.pool, 7).await.unwrap(), 1);

    let graph = format!("/v1/graph/{id}");
    assert_eq!(get_json(&liner.state, &graph).await.1["status"], "ready");
    assert_eq!(count_jobs(&liner.state, id).await, 0);
    make_retry_due(&liner.state, id).await;
    assert_eq!(get_json(&liner.state, &graph).await.1["status"], "ready");
    assert_eq!(count_jobs(&liner.state, id).await, 1);
}

#[tokio::test]
async fn an_oversized_lastfm_answer_is_cut_before_it_is_stored() {
    let (lastfm, _) = always(|| {
        let long = "x".repeat(1_000_000);
        let tags: Vec<Value> = (0..100)
            .map(|i| json!({"name": format!("{i}{long}")}))
            .collect();
        Json(
            json!({"artist": {"url": format!("https://www.last.fm/{long}"),
            "bio": {"summary": long}, "tags": {"tag": tags}}}),
        )
        .into_response()
    })
    .await;
    let db = Database::new().await;
    let mut state = state(&db.pool).await;
    state.lastfm = Some(Lastfm::new(&lastfm, LASTFM_KEY));
    enrich_new_artist(&state).await;
    let (bios, tags): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT sum(octet_length(b::text)) FROM artist_bios b WHERE source = 'lastfm'),
                (SELECT sum(octet_length(t::text)) FROM artist_tags t)",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!((1000..5000).contains(&bios), "{bios} bytes of bios");
    assert!((1000..5000).contains(&tags), "{tags} bytes of tags");
}

#[tokio::test]
async fn tags_without_a_bio_are_not_fetched_again_with_another_source() {
    let (lastfm, hits) = always(|| {
        Json(json!({"artist": {"bio": {"summary": ""}, "tags": {"tag": [{"name": "grunge"}]}}}))
            .into_response()
    })
    .await;
    let db = Database::new().await;
    let mut state = state(&db.pool).await;
    state.wiki = Wikipedia::new(DOWN, DOWN);
    state.lastfm = Some(Lastfm::new(&lastfm, LASTFM_KEY));
    let (id, body) = enrich_new_artist(&state).await;
    assert_eq!(body["tags"], json!(["grunge"]));

    make_retry_due(&state, id).await;
    get_json(&state, &format!("/v1/artist/{id}")).await;
    assert!(worker::run_one(&state).await.unwrap());
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

/// The `Cache-Control` header of an answer, after checking that the request succeeded.
async fn cache_control(state: &AppState, uri: &str) -> String {
    cache_control_of(state, Request::get(uri)).await
}

async fn cache_control_of(state: &AppState, request: axum::http::request::Builder) -> String {
    let res = build_router(state.clone())
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert!(res.status().is_success(), "{}", res.status());
    res.headers()["cache-control"].to_str().unwrap().into()
}

const KEPT: &str = "public, max-age=86400";

#[tokio::test]
async fn only_a_finished_artist_may_be_kept_by_caches() {
    let db = Database::new().await;
    let mut state = state(&db.pool).await;
    let id = Uuid::new_v4();
    let uri = format!("/v1/artist/{id}");
    for _ in 0..2 {
        assert_eq!(cache_control(&state, &uri).await, "no-store");
    }
    assert!(worker::run_one(&state).await.unwrap());
    assert_eq!(cache_control(&state, &uri).await, KEPT);
    assert_redis_keeps(&format!("liner:artist:{id}"), 7).await;
    let with_key = with_new_key(&state, &uri).await;
    assert_eq!(cache_control_of(&state, with_key).await, "no-store");

    // Its sources are due within the day, so a cache would hide the request that asks them.
    sqlx::query("UPDATE artist_schedule SET next_at = now() + interval '23 hours'")
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(cache_control(&state, &uri).await, "no-store");

    // `complete`, but without Last.fm's part.
    state.lastfm = Some(Lastfm::new(&always(pro_required).await.0, LASTFM_KEY));
    let (id, body) = enrich_new_artist(&state).await;
    assert_eq!(body["enrichment"], "complete");
    let uri = format!("/v1/artist/{id}");
    assert_eq!(cache_control(&state, &uri).await, "no-store");
}

#[tokio::test]
async fn similar_artists_may_be_kept_only_once_no_request_would_have_them_ranked() {
    let db = Database::new().await;
    let mut liner = Ranking::new(&db.pool, 1000).await;
    liner.state.lastfm = None;
    let id = Uuid::new_v4();
    // The graph first, because it answers even the request that queues the job with a 200.
    let uris = [
        format!("/v1/graph/{id}"),
        format!("/v1/artist/{id}/similar"),
    ];
    let assert_all = async |state: &AppState, expected: &str| {
        for uri in &uris {
            assert_eq!(cache_control(state, uri).await, expected, "{uri}");
        }
    };

    assert_all(&liner.state, "no-store").await;
    assert!(worker::run_one(&liner.state).await.unwrap());
    // Unranked candidates, which a request with a key would have ranked.
    assert_all(&liner.state, "no-store").await;
    // Without an LLM they are all there is.
    let no_llm = AppState {
        llm: None,
        ..liner.state.clone()
    };
    assert_all(&no_llm, KEPT).await;

    assert_eq!(liner.rank(id).await["status"], "ready");
    assert_all(&liner.state, KEPT).await;

    // A deeper graph shows the edges of Band B, whose own ranking is still running.
    let b = format!("/v1/artist/{B}/similar");
    assert_eq!(get_json_with_key(&liner.state, &b).await.0, 202);
    let deeper = format!("/v1/graph/{id}?depth=2");
    assert_eq!(cache_control(&liner.state, &deeper).await, "no-store");
}

/// Last.fm caps how much of its data may be stored, and nothing could count copies in a cache.
#[tokio::test]
async fn answers_with_lastfm_data_are_never_kept_by_caches() {
    let db = Database::new().await;
    let mut state = state(&db.pool).await;
    state.lastfm = Some(Lastfm::new(&working_lastfm().await, LASTFM_KEY));
    state.listenbrainz = ListenBrainz::new(&always(|| Json(json!([])).into_response()).await.0);
    let id = Uuid::new_v4();
    let uris = [
        format!("/v1/artist/{id}"),
        format!("/v1/artist/{id}/similar"),
        format!("/v1/graph/{id}"),
    ];
    for uri in &uris {
        get_json(&state, uri).await;
    }
    while worker::run_one(&state).await.unwrap() {}
    let candidates = get_json(&state, &uris[1]).await.1;
    assert_eq!(candidates["status"], "candidates");
    assert_eq!(candidates["attribution"][0]["source"], "lastfm");
    assert_eq!(cache_control(&state, &uris[1]).await, "no-store");

    sqlx::query(
        "INSERT INTO similar_edges (from_mbid, to_mbid, score, kind, sources)
         VALUES ($1, gen_random_uuid(), 1, 'sound', ARRAY['lastfm'])",
    )
    .bind(id)
    .execute(&db.pool)
    .await
    .unwrap();
    for uri in &uris {
        let (_, body) = get_json(&state, uri).await;
        assert_eq!(body["attribution"][0]["source"], "lastfm", "{uri}");
        assert_eq!(cache_control(&state, uri).await, "no-store", "{uri}");
    }

    // Nothing else keeps them out of caches: without Last.fm's rows, the same answers may stay.
    for delete in [
        "DELETE FROM artist_tags",
        "DELETE FROM similar_candidates",
        "DELETE FROM similar_edges",
    ] {
        sqlx::query(delete).execute(&db.pool).await.unwrap();
    }
    for uri in &uris {
        assert_eq!(cache_control(&state, uri).await, KEPT, "{uri}");
    }
}

/// Last.fm's artists change the scores and order of the others, so they count even if `limit`
/// leaves them out.
#[tokio::test]
async fn lastfm_artists_beyond_the_limit_keep_answers_out_of_caches() {
    const A: &str = "a0000000-0000-4000-8000-000000000001";
    let db = Database::new().await;
    let mut state = state(&db.pool).await;
    state.lastfm = Some(Lastfm::new(&working_lastfm().await, LASTFM_KEY));
    let (lb, _) =
        always(|| Json(json!([{"artist_mbid": A, "name": "Band A", "score": 1}])).into_response())
            .await;
    state.listenbrainz = ListenBrainz::new(&lb);
    let id = Uuid::new_v4();
    let similar = format!("/v1/artist/{id}/similar?limit=1");
    let graph = format!("/v1/graph/{id}?limit=1");
    let assert_both = async |status: &str, expected: &str| {
        for uri in [&similar, &graph] {
            let (_, body) = get_json(&state, uri).await;
            assert_eq!(body["status"], status, "{uri}");
            assert_eq!(body["attribution"], json!([]), "{uri}");
            assert_eq!(cache_control(&state, uri).await, expected, "{uri}");
        }
    };
    get_json(&state, &similar).await;
    assert!(worker::run_one(&state).await.unwrap());

    // Band A scores 0.5 only because Last.fm answered with Band B.
    let shown = get_json(&state, &similar).await.1["similar"].clone();
    assert_eq!(
        (&shown[0]["mbid"], &shown[0]["score"]),
        (&json!(A), &json!(0.5))
    );
    assert_both("candidates", "no-store").await;
    let run = async |sql: &str| sqlx::raw_sql(sql).execute(&db.pool).await.unwrap();
    run("DELETE FROM similar_candidates WHERE source = 'lastfm'").await;
    assert_both("candidates", KEPT).await;

    run(&format!(
        "INSERT INTO similar_edges (from_mbid, to_mbid, score, kind, sources)
         VALUES ('{id}', '{A}', 0.9, 'sound', ARRAY['listenbrainz']),
                ('{id}', '{B}', 0.1, 'sound', ARRAY['lastfm'])"
    ))
    .await;
    assert_both("ready", "no-store").await;
    run("DELETE FROM similar_edges WHERE 'lastfm' = ANY(sources)").await;
    assert_both("ready", KEPT).await;
}

#[tokio::test]
async fn a_trim_does_not_cut_short_the_wait_after_a_failure() {
    let db = Database::new().await;
    let mut state = state(&db.pool).await;
    state.lastfm = Some(Lastfm::new(&working_lastfm().await, LASTFM_KEY));
    let id = Uuid::new_v4();
    let uris = [
        format!("/v1/artist/{id}"),
        format!("/v1/artist/{id}/similar"),
        format!("/v1/graph/{id}"),
    ];
    // Last.fm answers. The others refuse, which has the longest wait.
    let (refuses, _) = always(|| StatusCode::FORBIDDEN.into_response()).await;
    state.wiki = Wikipedia::new(&refuses, &refuses);
    state.listenbrainz = ListenBrainz::new(&refuses);
    for uri in &uris {
        get_json(&state, uri).await;
    }
    while worker::run_one(&state).await.unwrap() {}
    // A ranking, and the wait after the LLM failed to make the next one.
    sqlx::raw_sql(&format!(
        "INSERT INTO similar_edges (from_mbid, to_mbid, score, kind, sources)
         VALUES ('{id}', '{B}', 1, 'sound', ARRAY['lastfm']);
         UPDATE artist_schedule SET rank_at = now() + interval '1 hour' WHERE kind = 'similar'"
    ))
    .execute(&db.pool)
    .await
    .unwrap();
    let schedule = async || -> Vec<String> {
        sqlx::query_scalar(
            "SELECT concat_ws(' ', kind, next_at, rank_at) FROM artist_schedule ORDER BY kind",
        )
        .fetch_all(&db.pool)
        .await
        .unwrap()
    };
    let before = schedule().await;
    assert_eq!(before.len(), 2);

    assert_eq!(lastfm_cap::trim(&db.pool, 0).await.unwrap(), 1);
    assert_eq!(schedule().await, before);
    for uri in &uris {
        let (_, body) = get_json(&state, uri).await;
        assert_eq!(body["attribution"], json!([]), "{uri}");
        assert_eq!(cache_control(&state, uri).await, "no-store", "{uri}");
    }
    assert_eq!(count_jobs(&state, id).await, 2);
}

/// Rows can go, or arrive, between two queries of one request.
#[tokio::test]
async fn an_answer_that_changes_while_it_is_read_is_not_kept_by_caches() {
    let db = Database::new().await;
    let state = state(&db.pool).await;
    let finished = [
        "INSERT INTO artist_tags (mbid, source, name, position) VALUES ('{id}', 'lastfm', 'rock', 0)",
        "INSERT INTO similar_edges (from_mbid, to_mbid, score, kind, sources)
         VALUES ('{id}', gen_random_uuid(), 1, 'sound', ARRAY['lastfm'])",
        "INSERT INTO artist_schedule (kind, mbid, finished_at, next_at)
         SELECT kind, '{id}', now(), now() + interval '30 days'
         FROM unnest(ARRAY['enrich', 'similar']) kind",
    ];
    let running = [
        "INSERT INTO jobs (kind, mbid, status)
         SELECT kind, '{id}', 'running' FROM unnest(ARRAY['enrich', 'similar']) kind",
        "INSERT INTO artist_schedule (kind, mbid, finished_at)
         SELECT kind, '{id}', now() FROM unnest(ARRAY['enrich', 'similar']) kind",
    ];
    // What `lastfm_cap::trim` does, and what a job does when it finishes.
    let trim = "DELETE FROM artist_tags; DELETE FROM similar_edges;
                UPDATE artist_schedule SET next_at = now(), rank_at = now()";
    let finish = "
        INSERT INTO artist_bios (mbid, source, summary) VALUES ('{id}', 'wikipedia', 'A band.');
        INSERT INTO similar_edges (from_mbid, to_mbid, score, kind, sources)
        VALUES ('{id}', gen_random_uuid(), 1, 'sound', ARRAY['listenbrainz']);
        UPDATE jobs SET status = 'done';
        UPDATE artist_schedule SET next_at = now() + interval '30 days'";
    // Each request waits for `table`. It reads the trimmed rows after that, and those that the
    // job adds before.
    for (before, change, path, table) in [
        (&finished[..], trim, "/v1/artist/{id}", "images"),
        (&finished, trim, "/v1/artist/{id}/similar", "similar_edges"),
        (&finished, trim, "/v1/graph/{id}", "similar_edges"),
        (&running, finish, "/v1/artist/{id}", "images"),
        (
            &running,
            finish,
            "/v1/artist/{id}/similar",
            "similar_candidates",
        ),
        (&running, finish, "/v1/graph/{id}", "similar_candidates"),
    ] {
        let id = Uuid::new_v4().to_string();
        for sql in before {
            sqlx::raw_sql(&sql.replace("{id}", &id))
                .execute(&db.pool)
                .await
                .unwrap();
        }
        let mut other = db.pool.begin().await.unwrap();
        sqlx::raw_sql(&format!("LOCK TABLE {table}"))
            .execute(&mut *other)
            .await
            .unwrap();
        let uri = path.replace("{id}", &id);
        let change = change.replace("{id}", &id);
        let request = cache_control(&state, &uri);
        let kept = commit_once_waited_for(&db.pool, other, &change, request).await;
        assert_eq!(kept, "no-store", "{uri} during {change}");
    }
}

/// MediaWiki reports most errors with HTTP 200.
#[tokio::test]
async fn a_wikidata_error_is_a_failed_source_but_a_missing_article_is_not() {
    let db = Database::new().await;
    let mut state = state(&db.pool).await;
    // Another source answers, so the job is done either way.
    let (fanart, _) = always(|| Json(json!({})).into_response()).await;
    state.fanart = Some(Fanart::new(&fanart, FANART_KEY));
    for (answer, error, kept) in [
        (
            json!({"error": {"code": "maxlag", "info": "Waiting for a database"}}),
            Some("wikipedia: wikidata sent an answer liner cannot read"),
            "no-store",
        ),
        (
            json!({"entities": {}}),
            Some("wikipedia: wikidata sent an answer liner cannot read"),
            "no-store",
        ),
        (json!({"entities": {"Q42": {"sitelinks": {}}}}), None, KEPT),
        (json!({"entities": {"Q42": {"missing": ""}}}), None, KEPT),
        // Good for Wikidata, but Wikipedia then sends it too.
        (
            json!({"entities": {"Q42": {"sitelinks": {"enwiki": {"title": "Fake Band"}}}},
                "type": "internal_error", "title": "This is not a summary."}),
            Some("wikipedia: wikipedia sent an answer liner cannot read"),
            "no-store",
        ),
    ] {
        let sent = answer.clone();
        let (wiki, _) = always(move || Json(sent.clone()).into_response()).await;
        state.wiki = Wikipedia::new(&wiki, &wiki);
        let (id, body) = enrich_new_artist(&state).await;
        assert_eq!(body["enrichment"], "complete", "{answer}");
        assert_eq!(last_error(&state, id).await.as_deref(), error, "{answer}");
        let uri = format!("/v1/artist/{id}");
        assert_eq!(cache_control(&state, &uri).await, kept, "{answer}");
    }
}

#[tokio::test]
async fn a_release_group_without_a_cover_is_not_kept_by_caches() {
    let db = Database::new().await;
    let mut state = state(&db.pool).await;
    for (archive_status, kept) in [
        (StatusCode::TEMPORARY_REDIRECT, KEPT),
        (StatusCode::NOT_FOUND, "no-store"),
        (StatusCode::BAD_GATEWAY, "no-store"),
    ] {
        let (archive, _) = always(move || archive_status.into_response()).await;
        state.cover_art = CoverArt::new(&archive);
        let uri = format!("/v1/release-group/{}", Uuid::new_v4());
        assert_eq!(cache_control(&state, &uri).await, kept, "{archive_status}");
    }
}
