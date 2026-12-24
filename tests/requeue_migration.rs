//! Migration 004: failed jobs run again, and stored errors lose the keys they held.
//! Needs Postgres (`docker compose up -d`).

use uuid::Uuid;

#[tokio::test]
async fn failed_jobs_are_requeued_once_and_stored_keys_are_cut() {
    let db_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://liner:liner@localhost:5433/liner".into());
    let pool = sqlx::PgPool::connect(&db_url).await.unwrap();
    sqlx::migrate!().run(&pool).await.unwrap();
    // The migration has run on this database, so run its SQL again in a transaction that is
    // rolled back.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("DELETE FROM jobs")
        .execute(&mut *tx)
        .await
        .unwrap();

    let error = "HTTP status client error (403 Forbidden) for url (https://ws.audioscrobbler.com/2.0/?method=artist.getinfo&api_key=secret)";
    let (failed_twice, retrying, queued) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    for (id, status) in [
        (failed_twice, "failed"),
        (failed_twice, "failed"),
        (retrying, "pending"),
        (queued, "failed"),
        (queued, "pending"),
    ] {
        sqlx::query("INSERT INTO jobs (kind, mbid, status, attempts, last_error) VALUES ('enrich', $1, $2, 3, $3)")
            .bind(id)
            .bind(status)
            .bind(error)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    sqlx::raw_sql(include_str!("../migrations/004_requeue_failed_jobs.sql"))
        .execute(&mut *tx)
        .await
        .unwrap();

    let jobs: Vec<(Uuid, String, i32, Option<String>)> =
        sqlx::query_as("SELECT mbid, status, attempts, last_error FROM jobs")
            .fetch_all(&mut *tx)
            .await
            .unwrap();
    assert_eq!(jobs.len(), 3, "one job for each artist: {jobs:?}");
    assert!(jobs.iter().all(|(_, status, ..)| status == "pending"));
    let find = |id: Uuid| jobs.iter().find(|(mbid, ..)| *mbid == id).unwrap();
    assert_eq!((find(failed_twice).2, &find(failed_twice).3), (0, &None));
    assert_eq!(
        find(retrying).3.as_deref(),
        Some(
            "HTTP status client error (403 Forbidden) for url (https://ws.audioscrobbler.com/2.0/)"
        )
    );
}
