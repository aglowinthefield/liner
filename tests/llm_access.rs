//! Who may make the LLM rank an artist, and how many artists a day.
//! Needs Postgres and Redis (`docker compose up -d`).

mod common;

use std::sync::{
    atomic::{AtomicUsize, Ordering::SeqCst},
    Arc,
};

use axum::{
    body::Body,
    extract::Path,
    http::Request,
    routing::{get, post},
    Json, Router,
};
use common::{Database, RedisProxy};
use http_body_util::BodyExt;
use liner::{
    build_router, cache::Cache, jobs, llm::Llm, ratelimit::RateLimitConfig, similar,
    sources::listenbrainz::ListenBrainz, worker, AppState,
};
use serde_json::{json, Value};
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

const OTHER: &str = "b0000000-0000-4000-8000-000000000001";
const DAILY_CAP: u32 = 2;

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

struct Liner {
    state: AppState,
    app: Router,
    key: String,
    llm_calls: Arc<AtomicUsize>,
}

impl Liner {
    async fn start(pool: PgPool, redis_url: &str) -> Self {
        let mb = Router::new()
            .route(
                "/ws/2/artist/{id}",
                get(|Path(id): Path<Uuid>| async move { Json(json!({"id": id, "name": "Band"})) }),
            )
            .route(
                "/ws/2/release-group",
                get(|| async { Json(json!({"release-groups": []})) }),
            );
        let listenbrainz = Router::new().route(
            "/similar-artists/json",
            get(|| async { Json(json!([{"artist_mbid": OTHER, "name": "Other", "score": 100}])) }),
        );
        let llm_calls = Arc::new(AtomicUsize::new(0));
        let calls = llm_calls.clone();
        let llm = Router::new().route(
            "/chat/completions",
            post(move || async move {
                calls.fetch_add(1, SeqCst);
                let pick =
                    json!({"mbid": OTHER, "score": 0.9, "kind": "sound", "reason": "Alike."});
                let content = json!({"similar": [pick]}).to_string();
                Json(json!({"choices": [{"message": {"content": content}}]}))
            }),
        );

        let key = format!("lk_{}", Uuid::new_v4().simple());
        sqlx::query("INSERT INTO api_keys (name, key_hash) VALUES ('test', $1)")
            .bind(liner::ratelimit::hash_key(&key))
            .execute(&pool)
            .await
            .unwrap();
        let state = AppState {
            pool,
            cache: Cache::connect(redis_url).await.unwrap(),
            mb_api_url: serve(mb).await,
            wiki: Default::default(),
            lastfm: None,
            fanart: None,
            listenbrainz: ListenBrainz::new(&serve(listenbrainz).await),
            cover_art: Default::default(),
            llm: Some(Llm::new(&serve(llm).await, "llm-key", "model", DAILY_CAP)),
            rate: RateLimitConfig {
                anon_per_min: 100_000,
                key_per_min: 100_000,
                trust_proxy: true,
            },
        };
        Self {
            app: build_router(state.clone()),
            state,
            key,
            llm_calls,
        }
    }

    /// The HTTP status and the `status` field of an answer.
    async fn ask(&self, uri: &str, key: Option<&str>) -> (u16, String) {
        let mut req = Request::get(uri);
        if let Some(key) = key {
            req = req.header("x-liner-key", key);
        }
        let req = req.body(Body::empty()).unwrap();
        let res = self.app.clone().oneshot(req).await.unwrap();
        let code = res.status().as_u16();
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        (code, body["status"].as_str().unwrap_or("").to_string())
    }

    async fn similar(&self, artist: Uuid, key: Option<&str>) -> (u16, String) {
        self.ask(&format!("/v1/artist/{artist}/similar"), key).await
    }

    async fn run_jobs(&self) {
        while worker::run_one(&self.state).await.unwrap() {}
    }

    fn llm_calls(&self) -> usize {
        self.llm_calls.load(SeqCst)
    }
}

fn answer(code: u16, status: &str) -> (u16, String) {
    (code, status.to_string())
}

#[tokio::test]
async fn only_api_keys_reach_the_llm_and_the_cap_outlives_redis() {
    let db = Database::new().await;
    let redis = RedisProxy::start().await;
    let liner = Liner::start(db.pool.clone(), &redis.url).await;
    let key = Some(liner.key.as_str());

    // An anonymous caller waits for candidates once, then keeps getting them, unranked.
    let first = Uuid::new_v4();
    assert_eq!(liner.similar(first, None).await, answer(202, "pending"));
    liner.run_jobs().await;
    for _ in 0..2 {
        assert_eq!(liner.similar(first, None).await, answer(200, "candidates"));
        let graph = liner.ask(&format!("/v1/graph/{first}"), None).await;
        assert_eq!(graph, answer(200, "candidates"));
        assert_eq!(liner.similar(first, Some("lk_nope")).await.0, 401);
        liner.run_jobs().await;
    }
    assert_eq!(liner.llm_calls(), 0);

    // A caller with a key gets the artist ranked, and then everyone sees the ranking.
    assert_eq!(liner.similar(first, key).await, answer(200, "candidates"));
    liner.run_jobs().await;
    assert_eq!(liner.llm_calls(), 1);
    assert_eq!(liner.similar(first, None).await, answer(200, "ready"));

    // A key also upgrades a job that an anonymous caller queued.
    let second = Uuid::new_v4();
    assert_eq!(liner.similar(second, None).await, answer(202, "pending"));
    assert_eq!(liner.similar(second, key).await, answer(202, "pending"));
    liner.run_jobs().await;
    assert_eq!(liner.llm_calls(), 2);
    assert_eq!(liner.similar(second, key).await, answer(200, "ready"));

    // That used up the cap of 2, and it holds without Redis.
    redis.stop().await;
    let third = Uuid::new_v4();
    assert_eq!(liner.similar(third, key).await, answer(202, "pending"));
    liner.run_jobs().await;
    assert_eq!(liner.similar(third, key).await, answer(200, "candidates"));
    assert_eq!(liner.llm_calls(), DAILY_CAP as usize);
}

/// Mu stops asking once it has candidates, so the request itself must lead to the ranking.
#[tokio::test]
async fn a_key_upgrades_a_job_that_is_already_running() {
    let db = Database::new().await;
    let liner = Liner::start(db.pool.clone(), &common::redis_url()).await;
    let artist = Uuid::new_v4();
    liner.similar(artist, None).await;
    let job = jobs::claim(&db.pool, &[]).await.unwrap().unwrap();
    similar::run_job(&liner.state, artist).await.unwrap();
    // The job has found that nobody asked for a ranking, and now somebody does.
    let answered = liner.similar(artist, Some(&liner.key)).await;
    assert_eq!(answered, answer(200, "candidates"));
    jobs::complete(&db.pool, &job, None, true).await.unwrap();

    liner.run_jobs().await;
    assert_eq!(liner.llm_calls(), 1);
    assert_eq!(liner.similar(artist, None).await, answer(200, "ready"));
}
