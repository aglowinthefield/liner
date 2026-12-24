//! Stored Last.fm data stays under the cap in its terms. One test, because it fills the
//! shared tables. Needs Postgres and Redis (`docker compose up -d`).

use std::time::Duration;

use liner::{cache::Cache, lastfm_cap, ratelimit::RateLimitConfig, worker, AppState};
use sqlx::PgPool;
use uuid::Uuid;

/// Stores a Last.fm bio, tag, candidate, and ranking, plus a Wikipedia bio, `age` hours old.
async fn store_artist(pool: &PgPool, age: i32, bio_bytes: i32) -> Uuid {
    let id = Uuid::new_v4();
    for insert in [
        "INSERT INTO artist_bios (mbid, source, summary, fetched_at)
         VALUES ($1, 'lastfm', repeat('x', $3), now() - make_interval(hours => $2))",
        "INSERT INTO artist_bios (mbid, source, summary, fetched_at)
         VALUES ($1, 'wikipedia', repeat('x', $3), now() - make_interval(hours => $2))",
        "INSERT INTO artist_tags (mbid, source, name, position) SELECT $1, 'lastfm', 'rock', $2 + $3",
        "INSERT INTO similar_candidates (from_mbid, to_mbid, source, raw_score, fetched_at)
         SELECT $1, gen_random_uuid(), source, $3, now() - make_interval(hours => $2)
         FROM unnest(ARRAY['lastfm', 'listenbrainz']) AS source",
        "INSERT INTO similar_edges (from_mbid, to_mbid, score, kind, sources, generated_at)
         SELECT $1, gen_random_uuid(), $3, 'sound', ARRAY[source], now() - make_interval(hours => $2)
         FROM unnest(ARRAY['lastfm', 'listenbrainz']) AS source",
    ] {
        sqlx::query(insert)
            .bind(id)
            .bind(age)
            .bind(bio_bytes)
            .execute(pool)
            .await
            .unwrap();
    }
    id
}

/// Rows left for the artist: bios, tags, candidates, and ranked edges.
async fn rows(pool: &PgPool, id: Uuid) -> [i64; 4] {
    let mut counts = [0; 4];
    for (count, query) in counts.iter_mut().zip([
        "SELECT count(*) FROM artist_bios WHERE mbid = $1",
        "SELECT count(*) FROM artist_tags WHERE mbid = $1",
        "SELECT count(*) FROM similar_candidates WHERE from_mbid = $1",
        "SELECT count(*) FROM similar_edges WHERE from_mbid = $1",
    ]) {
        *count = sqlx::query_scalar(query)
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap();
    }
    counts
}

#[tokio::test]
async fn the_worker_drops_the_oldest_lastfm_data_over_the_cap() {
    let redis_url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://localhost:6380".into());
    let db_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://liner:liner@localhost:5433/liner".into());
    let pool = PgPool::connect(&db_url).await.unwrap();
    sqlx::migrate!().run(&pool).await.unwrap();
    sqlx::query("DELETE FROM jobs")
        .execute(&pool)
        .await
        .unwrap();
    lastfm_cap::trim(&pool, 0).await.unwrap();

    let old = store_artist(&pool, 2, 10_000).await;
    let new = store_artist(&pool, 1, 10_000).await;
    assert_eq!(lastfm_cap::trim(&pool, 50_000).await.unwrap(), 0);
    assert_eq!(lastfm_cap::trim(&pool, 15_000).await.unwrap(), 1);
    // What other sources supplied stays, except the ranking, which goes as a whole.
    assert_eq!(rows(&pool, old).await, [1, 0, 1, 0]);
    assert_eq!(rows(&pool, new).await, [2, 1, 2, 2]);

    // 60 MB of Last.fm bios. The worker trims them without being asked.
    for age in 0..60 {
        store_artist(&pool, age, 1_000_000).await;
    }
    let state = AppState {
        pool: pool.clone(),
        cache: Cache::connect(&redis_url).await.unwrap(),
        mb_api_url: String::new(),
        wiki: Default::default(),
        lastfm: None,
        fanart: None,
        listenbrainz: Default::default(),
        cover_art: Default::default(),
        llm: None,
        rate: RateLimitConfig {
            anon_per_min: 1000,
            key_per_min: 1000,
            trust_proxy: true,
        },
    };
    let running = tokio::spawn(worker::run(state, Default::default()));
    let mut stored = i64::MAX;
    for _ in 0..100 {
        stored = sqlx::query_scalar(
            "SELECT coalesce(sum(octet_length(summary)), 0)::bigint FROM artist_bios WHERE source = 'lastfm'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        if stored <= lastfm_cap::MAX_BYTES {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    running.abort();
    assert!(
        (20_000_000..=lastfm_cap::MAX_BYTES).contains(&stored),
        "{stored} bytes"
    );

    // The Wikipedia bios made for this test are 60 MB as well.
    sqlx::query("DELETE FROM artist_bios WHERE octet_length(summary) >= 10000")
        .execute(&pool)
        .await
        .unwrap();
}
