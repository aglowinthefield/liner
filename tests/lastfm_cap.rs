//! Stored Last.fm data stays under the cap in its terms. Needs Postgres and Redis (`docker compose up -d`).

mod common;

use std::time::Duration;

use common::{redis_url, Database};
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

/// Which kinds of job the artist's next request would queue, and `rank` if a ranking is due.
async fn due(pool: &PgPool, id: Uuid) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT kind FROM artist_schedule WHERE mbid = $1 AND next_at <= now()
         UNION ALL SELECT 'rank' FROM artist_schedule WHERE mbid = $1 AND rank_at <= now()
         ORDER BY kind",
    )
    .bind(id)
    .fetch_all(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn the_worker_drops_the_oldest_lastfm_data_over_the_cap() {
    let db = Database::new().await;
    let pool = db.pool.clone();

    let old = store_artist(&pool, 2, 10_000).await;
    let new = store_artist(&pool, 1, 10_000).await;
    for id in [old, new] {
        sqlx::query(
            "INSERT INTO artist_schedule (kind, mbid, next_at)
             SELECT kind, $1, now() + interval '7 days' FROM unnest(ARRAY['similar', 'enrich']) kind",
        )
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    }
    assert_eq!(lastfm_cap::trim(&pool, 50_000).await.unwrap(), 0);
    assert_eq!(lastfm_cap::trim(&pool, 15_000).await.unwrap(), 1);
    // What other sources supplied stays, except the ranking, which goes as a whole.
    assert_eq!(rows(&pool, old).await, [1, 0, 1, 0]);
    assert_eq!(rows(&pool, new).await, [2, 1, 2, 2]);
    assert_eq!(due(&pool, old).await, ["enrich", "rank", "similar"]);
    assert!(due(&pool, new).await.is_empty());

    // 60 MB of Last.fm bios. The worker trims them without being asked.
    for age in 0..60 {
        store_artist(&pool, age, 1_000_000).await;
    }
    let state = AppState {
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
}

#[tokio::test]
async fn fresh_tags_without_a_bio_outlive_older_data() {
    let db = Database::new().await;
    let old = store_artist(&db.pool, 24, 10_000).await;
    let tagged = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO artist_tags (mbid, source, name, position) VALUES ($1, 'lastfm', 'rock', 0)",
    )
    .bind(tagged)
    .execute(&db.pool)
    .await
    .unwrap();
    assert_eq!(lastfm_cap::trim(&db.pool, 5_000).await.unwrap(), 1);
    assert_eq!(rows(&db.pool, old).await[1], 0);
    assert_eq!(rows(&db.pool, tagged).await[1], 1);
}
