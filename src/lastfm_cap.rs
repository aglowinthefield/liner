//! Keeps stored Last.fm data under the 50 MB that Last.fm's API terms allow.

use sqlx::PgPool;

use crate::sources::REFUSED_SOURCE_RETRY;

/// Bytes of rows, counted as text. Indexes and page overhead can double that on disk, so half
/// the allowance goes to rows.
pub const MAX_BYTES: i64 = 25_000_000;

/// Deletes the Last.fm data of the artists that were stored longest ago, until what is left
/// fits in `max_bytes`. Returns how many artists lost theirs. The next request for one of them
/// queues a job that fetches what it lost again, unless it already waits for a retry. Then
/// the job that follows the wait does, so a trim never has a source that just failed asked early.
///
/// Rankings that Last.fm fed count too, and go as a whole so no artist keeps half a list.
pub async fn trim(pool: &PgPool, max_bytes: i64) -> anyhow::Result<u64> {
    let mut tx = pool.begin().await?;
    let artists: Vec<uuid::Uuid> = sqlx::query_scalar(
        "WITH stored AS (
             SELECT mbid, fetched_at AS stored_at, octet_length(b::text) AS bytes
             FROM artist_bios b WHERE source = 'lastfm'
             UNION ALL
             SELECT mbid, fetched_at, octet_length(t::text)
             FROM artist_tags t WHERE source = 'lastfm'
             UNION ALL
             SELECT from_mbid, fetched_at, octet_length(c::text)
             FROM similar_candidates c WHERE source = 'lastfm'
             UNION ALL
             SELECT from_mbid, generated_at, octet_length(e::text)
             FROM similar_edges e WHERE 'lastfm' = ANY(sources)
         ), artists AS (
             SELECT mbid, max(stored_at) AS stored_at, sum(bytes) AS bytes
             FROM stored GROUP BY mbid
         ), newest_first AS (
             SELECT mbid, sum(bytes) OVER (ORDER BY stored_at DESC, mbid) AS total
             FROM artists
         )
         SELECT mbid FROM newest_first WHERE total > $1",
    )
    .bind(max_bytes)
    .fetch_all(&mut *tx)
    .await?;
    if artists.is_empty() {
        return Ok(0);
    }
    for delete in [
        "WITH bios AS (
             DELETE FROM artist_bios WHERE source = 'lastfm' AND mbid = ANY($1) RETURNING mbid),
         tags AS (
             DELETE FROM artist_tags WHERE source = 'lastfm' AND mbid = ANY($1) RETURNING mbid)
         UPDATE artist_schedule SET next_at = now()
         WHERE kind = 'enrich' AND mbid IN (SELECT mbid FROM bios UNION SELECT mbid FROM tags)
           AND next_at > now() + make_interval(secs => $2)",
        "WITH dropped AS (
             DELETE FROM similar_candidates WHERE source = 'lastfm' AND from_mbid = ANY($1)
             RETURNING from_mbid)
         UPDATE artist_schedule SET next_at = now()
         WHERE kind = 'similar' AND mbid IN (SELECT from_mbid FROM dropped)
           AND next_at > now() + make_interval(secs => $2)",
    ] {
        sqlx::query(delete)
            .bind(&artists)
            .bind(REFUSED_SOURCE_RETRY.as_secs_f64())
            .execute(&mut *tx)
            .await?;
    }
    // A ranking that already waits does so for the LLM, after a failure or until its next day.
    sqlx::query(
        "WITH dropped AS (
             DELETE FROM similar_edges WHERE from_mbid IN (
                 SELECT from_mbid FROM similar_edges
                 WHERE from_mbid = ANY($1) AND 'lastfm' = ANY(sources))
             RETURNING from_mbid)
         UPDATE artist_schedule SET rank_at = coalesce(rank_at, now())
         WHERE kind = 'similar' AND mbid IN (SELECT from_mbid FROM dropped)",
    )
    .bind(&artists)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(artists.len() as u64)
}
