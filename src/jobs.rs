//! A small job queue in Postgres. Jobs are claimed with a lease, so a worker that dies
//! mid-job leaves the job to be picked up again after the lease runs out.
//!
//! `artist_schedule` holds when each artist may get another job.

use std::time::Duration;

use sqlx::{PgConnection, PgExecutor, PgPool};
use uuid::Uuid;

use crate::edge_cache;

pub const KIND_SIMILAR: &str = "similar";
pub const KIND_ENRICH: &str = "enrich";
pub const KINDS: [&str; 2] = [KIND_SIMILAR, KIND_ENRICH];
pub const STATUSES: [&str; 4] = ["pending", "running", "done", "failed"];

pub const MAX_ATTEMPTS: i32 = 3;
const LEASE_MINUTES: i32 = 10;
const FAILED_RETRY_SECS: f64 = 60.0 * 60.0;

#[derive(Debug, sqlx::FromRow)]
pub struct Job {
    pub id: i64,
    pub kind: String,
    pub mbid: Uuid,
    pub attempts: i32,
}

/// Where the work of one kind for an artist stands.
#[derive(Debug, Clone, Copy)]
pub struct Progress {
    /// How long ago a job last finished, if one ever did.
    pub finished_age_secs: Option<f64>,
    /// A job is queued or running.
    pub active: bool,
}

impl Progress {
    /// No job has finished yet, and one is on the way.
    pub fn is_first_job(&self) -> bool {
        self.active && self.finished_age_secs.is_none()
    }
}

#[derive(sqlx::FromRow)]
struct Scheduled {
    finished_age_secs: Option<f64>,
    active: bool,
    sources_due: bool,
    rank_due: bool,
    rank_requested: bool,
}

/// Queues a job for the artist if its sources may be asked again, or if there is something new
/// to rank and a caller with `may_rank` asked for it. Every request for an artist comes through
/// here, and `artist_schedule` alone decides, so this holds without Redis.
///
/// Without `can_rank` there is no LLM, so nothing is queued to rank. A ranking that a caller
/// already asked for stays due until there is one.
pub async fn request(
    pool: &PgPool,
    kind: &str,
    mbid: Uuid,
    can_rank: bool,
    may_rank: bool,
) -> anyhow::Result<Progress> {
    let may_rank = can_rank && may_rank;
    let now: Scheduled = sqlx::query_as(
        "SELECT EXTRACT(EPOCH FROM now() - s.finished_at)::float8 AS finished_age_secs,
                j.id IS NOT NULL AS active,
                coalesce(s.next_at <= now(), true) AS sources_due,
                coalesce(s.rank_at <= now(), false) AS rank_due,
                coalesce(s.rank_requested, false) AS rank_requested
         FROM (SELECT $1::text AS kind, $2::uuid AS mbid) asked
         LEFT JOIN artist_schedule s ON s.kind = asked.kind AND s.mbid = asked.mbid
         LEFT JOIN jobs j ON j.kind = asked.kind AND j.mbid = asked.mbid
                         AND j.status IN ('pending', 'running')",
    )
    .bind(kind)
    .bind(mbid)
    .fetch_one(pool)
    .await?;
    let changes_something = if now.active {
        may_rank && !now.rank_requested
    } else {
        now.sources_due || (can_rank && now.rank_due && (may_rank || now.rank_requested))
    };
    if !changes_something {
        return Ok(Progress {
            finished_age_secs: now.finished_age_secs,
            active: now.active,
        });
    }

    // The upsert locks the row, and so does `complete`. Either a running job sees this rank
    // request before it finishes, or this sees that the job finished and queues another. A job
    // may have come and gone since the first query, so the progress is read again here.
    let mut tx = pool.begin().await?;
    let (due, finished_age_secs): (bool, Option<f64>) = sqlx::query_as(
        "INSERT INTO artist_schedule AS s (kind, mbid, rank_requested) VALUES ($1, $2, $3)
         ON CONFLICT (kind, mbid) DO UPDATE
         SET rank_requested = s.rank_requested OR EXCLUDED.rank_requested
         RETURNING s.next_at <= clock_timestamp()
                OR ($4 AND s.rank_requested AND coalesce(s.rank_at <= clock_timestamp(), false)),
                EXTRACT(EPOCH FROM clock_timestamp() - s.finished_at)::float8",
    )
    .bind(kind)
    .bind(mbid)
    .bind(may_rank)
    .bind(can_rank)
    .fetch_one(&mut *tx)
    .await?;
    let active = if due {
        sqlx::query(
            "INSERT INTO jobs (kind, mbid) VALUES ($1, $2)
             ON CONFLICT (kind, mbid) WHERE status IN ('pending', 'running') DO NOTHING",
        )
        .bind(kind)
        .bind(mbid)
        .execute(&mut *tx)
        .await?;
        true
    } else {
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT FROM jobs WHERE kind = $1 AND mbid = $2
                            AND status IN ('pending', 'running'))",
        )
        .bind(kind)
        .bind(mbid)
        .fetch_one(&mut *tx)
        .await?
    };
    tx.commit().await?;
    Ok(Progress {
        finished_age_secs,
        active,
    })
}

/// Whether no job is active, and no request within [`edge_cache::MAX_AGE`] would queue one, with
/// an API key or without. False if a source is missing, because it is asked again sooner, and
/// while a ranking that a caller asked for waits, even without an LLM.
///
/// Read it in the same [`crate::db::snapshot`] as the data it is about. A job commits its data
/// before it stops being active, and the transaction in which `lastfm_cap::trim` deletes data
/// leaves a job or ranking due within that time. So a snapshot in which this is true has all of
/// the data. Reading one before the other would miss a trim or a finished job in between.
pub async fn settled(
    db: impl PgExecutor<'_>,
    kind: &str,
    mbid: Uuid,
    can_rank: bool,
) -> anyhow::Result<bool> {
    let settled: Option<bool> = sqlx::query_scalar(
        "SELECT next_at > now() + make_interval(secs => $3)
                AND NOT (rank_at IS NOT NULL AND ($4 OR rank_requested))
                AND NOT EXISTS (SELECT FROM jobs WHERE kind = $1 AND mbid = $2
                                AND status IN ('pending', 'running'))
         FROM artist_schedule WHERE kind = $1 AND mbid = $2",
    )
    .bind(kind)
    .bind(mbid)
    .bind(edge_cache::MAX_AGE.as_secs_f64())
    .bind(can_rank)
    .fetch_optional(db)
    .await?;
    Ok(settled.unwrap_or(false))
}

/// Whether a job may ask the artist's sources. A job can also be queued only to rank.
pub async fn sources_due(pool: &PgPool, kind: &str, mbid: Uuid) -> anyhow::Result<bool> {
    let due: Option<bool> = sqlx::query_scalar(
        "SELECT next_at <= now() FROM artist_schedule WHERE kind = $1 AND mbid = $2",
    )
    .bind(kind)
    .bind(mbid)
    .fetch_optional(pool)
    .await?;
    Ok(due.unwrap_or(true))
}

/// Records that a job asked the artist's sources, and when to ask them again. With
/// `new_candidates`, a ranking becomes due, unless one already waits for a later time.
pub async fn sources_asked(
    conn: &mut PgConnection,
    kind: &str,
    mbid: Uuid,
    next_in: Duration,
    new_candidates: bool,
) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO artist_schedule AS s (kind, mbid, next_at, rank_at)
         VALUES ($1, $2, now() + make_interval(secs => $3), CASE WHEN $4 THEN now() END)
         ON CONFLICT (kind, mbid) DO UPDATE
         SET next_at = EXCLUDED.next_at, rank_at = coalesce(s.rank_at, EXCLUDED.rank_at)",
    )
    .bind(kind)
    .bind(mbid)
    .bind(next_in.as_secs_f64())
    .bind(new_candidates)
    .execute(conn)
    .await?;
    Ok(())
}

/// Takes the oldest due job whose kind is not in `skip`, or None if there is nothing to do.
pub async fn claim(pool: &PgPool, skip: &[&str]) -> anyhow::Result<Option<Job>> {
    Ok(sqlx::query_as::<_, Job>(
        "UPDATE jobs SET status = 'running', attempts = attempts + 1, updated_at = now(),
                run_after = now() + make_interval(mins => $1)
         WHERE id = (
             SELECT id FROM jobs
             WHERE status IN ('pending', 'running') AND run_after <= now()
               AND kind <> ALL($2)
             ORDER BY run_after
             FOR UPDATE SKIP LOCKED
             LIMIT 1)
         RETURNING id, kind, mbid, attempts",
    )
    .bind(LEASE_MINUTES)
    .bind(skip)
    .fetch_optional(pool)
    .await?)
}

/// Marks the job done. `missing` says which sources it could not reach. If a caller asked for a
/// ranking after the job had checked for one, the job goes back in the queue instead. `can_rank`
/// is whether this worker has an LLM.
pub async fn complete(
    pool: &PgPool,
    job: &Job,
    missing: Option<&str>,
    can_rank: bool,
) -> anyhow::Result<()> {
    let mut tx = pool.begin().await?;
    let rank_now: bool = sqlx::query_scalar(
        "INSERT INTO artist_schedule AS s (kind, mbid, finished_at) VALUES ($1, $2, now())
         ON CONFLICT (kind, mbid) DO UPDATE
         SET finished_at = now(), rank_requested = s.rank_requested AND s.rank_at IS NOT NULL
         RETURNING s.rank_requested AND coalesce(s.rank_at <= clock_timestamp(), false)",
    )
    .bind(&job.kind)
    .bind(job.mbid)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE jobs SET status = CASE WHEN $3 THEN 'pending' ELSE 'done' END, attempts = 0,
                last_error = $2, updated_at = now(), run_after = now()
         WHERE id = $1",
    )
    .bind(job.id)
    .bind(missing)
    .bind(rank_now && can_rank)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Puts the job back with a growing delay. After the last attempt, marks it failed and leaves
/// the artist alone for [`FAILED_RETRY_SECS`].
pub async fn fail(pool: &PgPool, job: &Job, error: &str) -> anyhow::Result<()> {
    if job.attempts >= MAX_ATTEMPTS {
        let mut tx = pool.begin().await?;
        sqlx::query(
            "INSERT INTO artist_schedule AS s (kind, mbid, next_at)
             VALUES ($1, $2, now() + make_interval(secs => $3))
             ON CONFLICT (kind, mbid) DO UPDATE
             SET next_at = GREATEST(s.next_at, EXCLUDED.next_at),
                 rank_at = CASE WHEN s.rank_at IS NOT NULL
                                THEN GREATEST(s.rank_at, EXCLUDED.next_at) END",
        )
        .bind(&job.kind)
        .bind(job.mbid)
        .bind(FAILED_RETRY_SECS)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE jobs SET status = 'failed', last_error = $2, updated_at = now() WHERE id = $1",
        )
        .bind(job.id)
        .bind(error)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
    } else {
        sqlx::query(
            "UPDATE jobs SET status = 'pending', last_error = $2, updated_at = now(),
                    run_after = now() + make_interval(mins => $3)
             WHERE id = $1",
        )
        .bind(job.id)
        .bind(error)
        .bind(job.attempts * 2)
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// Puts the job back without using up an attempt, to run again after `delay`.
pub async fn defer(pool: &PgPool, job: &Job, delay: Duration, reason: &str) -> anyhow::Result<()> {
    sqlx::query(
        "UPDATE jobs SET status = 'pending', attempts = GREATEST(attempts - 1, 0), last_error = $2,
                updated_at = now(), run_after = now() + make_interval(secs => $3)
         WHERE id = $1",
    )
    .bind(job.id)
    .bind(reason)
    .bind(delay.as_secs_f64())
    .execute(pool)
    .await?;
    Ok(())
}

/// Deletes finished jobs older than `days`. Returns how many went.
pub async fn prune(pool: &PgPool, days: i32) -> anyhow::Result<u64> {
    Ok(sqlx::query(
        "DELETE FROM jobs WHERE status = 'done' AND updated_at < now() - make_interval(days => $1)",
    )
    .bind(days)
    .execute(pool)
    .await?
    .rows_affected())
}

#[derive(Debug, sqlx::FromRow)]
pub struct QueueStat {
    pub kind: String,
    pub status: String,
    pub count: i64,
    /// For pending jobs: how long the oldest one has been due.
    pub oldest_due_secs: Option<f64>,
}

pub async fn stats(pool: &PgPool) -> anyhow::Result<Vec<QueueStat>> {
    Ok(sqlx::query_as(
        "SELECT kind, status, count(*) AS count,
                max(EXTRACT(EPOCH FROM now() - run_after))::float8 AS oldest_due_secs
         FROM jobs GROUP BY kind, status",
    )
    .fetch_all(pool)
    .await?)
}
