//! What migrations 004 to 006 do to rows that liner stored before them.
//! Needs Postgres (`docker compose up -d`).

mod common;

use common::Database;
use uuid::Uuid;

async fn run(db: &Database, migrations: &[&str]) {
    for migration in migrations {
        sqlx::raw_sql(migration).execute(&db.pool).await.unwrap();
    }
}

async fn old_database() -> Database {
    let db = Database::empty().await;
    let old = [
        include_str!("../migrations/001_init.sql"),
        include_str!("../migrations/002_similar_names_tags.sql"),
        include_str!("../migrations/003_jobs_updated_at.sql"),
    ];
    run(&db, &old).await;
    db
}

async fn migrate(db: &Database) {
    let new = [
        include_str!("../migrations/004_requeue_failed_jobs.sql"),
        include_str!("../migrations/005_llm_daily_usage.sql"),
        include_str!("../migrations/006_artist_schedule.sql"),
    ];
    run(db, &new).await;
}

#[tokio::test]
async fn failed_jobs_are_requeued_once_and_old_errors_are_cleared() {
    let db = old_database().await;
    let url = "HTTP status client error (403 Forbidden) for url (https://ws.audioscrobbler.com/2.0/?api_key=secret)";
    let echo = "llm returned 400 Bad Request: bad key secret";
    let (failed_twice, retrying, queued) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    for (id, status, error) in [
        (failed_twice, "failed", url),
        (failed_twice, "failed", echo),
        (retrying, "pending", echo),
        (queued, "failed", url),
        (queued, "pending", url),
    ] {
        sqlx::query("INSERT INTO jobs (kind, mbid, status, attempts, last_error) VALUES ('enrich', $1, $2, 3, $3)")
            .bind(id)
            .bind(status)
            .bind(error)
            .execute(&db.pool)
            .await
            .unwrap();
    }
    migrate(&db).await;

    let jobs: Vec<(Uuid, String, Option<String>)> =
        sqlx::query_as("SELECT mbid, status, last_error FROM jobs")
            .fetch_all(&db.pool)
            .await
            .unwrap();
    assert_eq!(jobs.len(), 3, "one job for each artist: {jobs:?}");
    for (_, status, error) in jobs {
        assert_eq!((status.as_str(), error), ("pending", None));
    }
}

#[tokio::test]
async fn known_artists_get_a_schedule() {
    let db = old_database().await;
    let (ranked, unranked) = (Uuid::new_v4(), Uuid::new_v4());
    for id in [ranked, unranked] {
        sqlx::query(
            "INSERT INTO similar_candidates (from_mbid, to_mbid, source, raw_score)
             VALUES ($1, gen_random_uuid(), 'listenbrainz', 1)",
        )
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    }
    sqlx::query(
        "INSERT INTO similar_edges (from_mbid, to_mbid, score, kind)
         VALUES ($1, gen_random_uuid(), 1, 'sound')",
    )
    .bind(ranked)
    .execute(&db.pool)
    .await
    .unwrap();
    migrate(&db).await;

    for (id, ranking_due) in [(ranked, false), (unranked, true)] {
        let schedule: (bool, bool) = sqlx::query_as(
            "SELECT next_at > now() + interval '6 days', rank_at IS NOT NULL
             FROM artist_schedule WHERE kind = 'similar' AND mbid = $1",
        )
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(schedule, (true, ranking_due));
    }
}
