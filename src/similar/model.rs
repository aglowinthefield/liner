use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use anyhow::Result;
use serde::Serialize;
use sqlx::{PgConnection, PgExecutor, PgPool};
use utoipa::ToSchema;
use uuid::Uuid;

use super::rerank;
use crate::{
    db,
    jobs::{self, Progress},
    sources::{self, Attribution, MissingSources},
    AppState,
};

const CANDIDATES_MAX_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// When to ask again after every source answered that it knows no similar artists.
const NO_CANDIDATES_RETRY: Duration = Duration::from_secs(60 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum SimilarStatus {
    /// Ranked by the LLM, with a `kind` and `reason` for each artist.
    Ready,
    /// Merged from ListenBrainz and Last.fm, not ranked by the LLM. Only requests with an API
    /// key start a ranking. Also the final answer if the LLM picks none of the candidates.
    Candidates,
    /// Nothing yet. A job is running, so ask again in a few seconds.
    Pending,
}

#[derive(Debug, Clone, Serialize, ToSchema, sqlx::FromRow)]
pub struct SimilarArtist {
    pub mbid: Uuid,
    pub name: String,
    /// 0.0 to 1.0, highest first.
    pub score: f64,
    /// How the artists relate: `members`, `collaborators`, `scene`, `sound`, `influence`, or `label`.
    /// Only set when `status` is `ready`.
    pub kind: Option<String>,
    /// One sentence on why they are similar. Only set when `status` is `ready`.
    pub reason: Option<String>,
    /// Where the pair showed up: `listenbrainz`, `lastfm`.
    pub sources: Vec<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct SimilarResponse {
    pub mbid: Uuid,
    pub name: String,
    pub status: SimilarStatus,
    pub similar: Vec<SimilarArtist>,
    /// Sources to credit, with a link, wherever you show this answer.
    pub attribution: Vec<Attribution>,
}

/// One similar artist merged across sources.
#[derive(Debug, Clone, PartialEq)]
pub struct Merged {
    pub mbid: Uuid,
    pub name: String,
    pub score: f64,
    pub sources: Vec<String>,
}

#[derive(Debug, sqlx::FromRow)]
struct CandidateRow {
    to_mbid: Uuid,
    to_name: String,
    source: String,
    raw_score: f64,
}

/// Merges per-source candidates into one list, best first.
///
/// Each source's scores are scaled so its best candidate is 1.0, then a candidate's score is the
/// average over every source that returned anything, so artists that several sources agree on rank higher.
fn merge(rows: Vec<CandidateRow>) -> Vec<Merged> {
    let mut max_by_source: HashMap<&str, f64> = HashMap::new();
    for r in &rows {
        let m = max_by_source.entry(r.source.as_str()).or_insert(0.0);
        *m = m.max(r.raw_score);
    }
    let source_count = max_by_source.len().max(1) as f64;
    let mut by_mbid: HashMap<Uuid, Merged> = HashMap::new();
    for r in &rows {
        let max = max_by_source[r.source.as_str()];
        let scaled = if max > 0.0 { r.raw_score / max } else { 0.0 };
        let entry = by_mbid.entry(r.to_mbid).or_insert_with(|| Merged {
            mbid: r.to_mbid,
            name: r.to_name.clone(),
            score: 0.0,
            sources: vec![],
        });
        entry.score += scaled / source_count;
        entry.sources.push(r.source.clone());
        if entry.name.is_empty() {
            entry.name = r.to_name.clone();
        }
    }
    let mut merged: Vec<Merged> = by_mbid.into_values().collect();
    for m in &mut merged {
        m.sources.sort();
    }
    merged.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.mbid.cmp(&b.mbid)));
    merged
}

pub async fn load_candidates(db: impl PgExecutor<'_>, mbid: Uuid) -> Result<Vec<Merged>> {
    let rows: Vec<CandidateRow> = sqlx::query_as(
        "SELECT to_mbid, to_name, source, raw_score FROM similar_candidates WHERE from_mbid = $1",
    )
    .bind(mbid)
    .fetch_all(db)
    .await?;
    Ok(merge(rows))
}

pub async fn load_edges(
    db: impl PgExecutor<'_>,
    mbid: Uuid,
    limit: i64,
) -> Result<Vec<SimilarArtist>> {
    Ok(sqlx::query_as(
        "SELECT to_mbid AS mbid, to_name AS name, score, kind, reason, sources
         FROM similar_edges WHERE from_mbid = $1 ORDER BY score DESC, to_mbid LIMIT $2",
    )
    .bind(mbid)
    .bind(limit)
    .fetch_all(db)
    .await?)
}

/// Returns the best data stored for the artist and queues a job if something better could be made
/// for this caller. `may_rank` is whether the caller may trigger LLM ranking. The last value is
/// [`complete`].
pub async fn lookup(
    state: &AppState,
    mbid: Uuid,
    limit: usize,
    may_rank: bool,
) -> Result<(SimilarStatus, Vec<SimilarArtist>, bool)> {
    // Before the data is read, so a job that finishes in between can't make an answer without
    // its results look final.
    let progress = request(state, mbid, may_rank).await?;
    let mut db = db::snapshot(&state.pool).await?;
    let complete = complete(state, &mut db, mbid).await?;
    let edges = load_edges(&mut *db, mbid, limit as i64).await?;
    if !edges.is_empty() {
        return Ok((SimilarStatus::Ready, edges, complete));
    }
    let similar: Vec<SimilarArtist> = load_candidates(&mut *db, mbid)
        .await?
        .into_iter()
        .take(limit)
        .map(|c| SimilarArtist {
            mbid: c.mbid,
            name: c.name,
            score: c.score,
            kind: None,
            reason: None,
            sources: c.sources,
        })
        .collect();
    let status = unranked_status(progress, !similar.is_empty());
    Ok((status, similar, complete))
}

/// The status of an artist without ranked edges. Without candidates it is `Pending` only until
/// the first job finishes. After that there are none to find, even while a job asks again.
pub fn unranked_status(progress: Progress, has_candidates: bool) -> SimilarStatus {
    if !has_candidates && progress.is_first_job() {
        SimilarStatus::Pending
    } else {
        SimilarStatus::Candidates
    }
}

/// Queues a similar-artists job if one is due. Both `/similar` and `/graph` ask through here.
pub async fn request(state: &AppState, mbid: Uuid, may_rank: bool) -> Result<Progress> {
    let can_rank = state.llm.is_some();
    jobs::request(&state.pool, jobs::KIND_SIMILAR, mbid, can_rank, may_rank).await
}

/// Whether an answer about the artist's similar artists is complete: it is [`jobs::settled`], and
/// Last.fm supplied none of the stored candidates or ranked edges. One that `limit` leaves out
/// counts too, because it still changes the scores and order of the others.
pub async fn complete(state: &AppState, db: &mut PgConnection, mbid: Uuid) -> Result<bool> {
    if !jobs::settled(&mut *db, jobs::KIND_SIMILAR, mbid, state.llm.is_some()).await? {
        return Ok(false);
    }
    Ok(sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT FROM similar_candidates
                            WHERE from_mbid = $1 AND source = 'lastfm')
            AND NOT EXISTS (SELECT FROM similar_edges
                            WHERE from_mbid = $1 AND 'lastfm' = ANY(sources))",
    )
    .bind(mbid)
    .fetch_one(db)
    .await?)
}

/// Whether a caller with an API key asked for the artist and there is something new to rank.
async fn rank_requested(pool: &PgPool, mbid: Uuid) -> Result<bool> {
    let requested: Option<bool> = sqlx::query_scalar(
        "SELECT rank_requested AND coalesce(rank_at <= now(), false)
         FROM artist_schedule WHERE kind = $1 AND mbid = $2",
    )
    .bind(jobs::KIND_SIMILAR)
    .bind(mbid)
    .fetch_optional(pool)
    .await?;
    Ok(requested.unwrap_or(false))
}

/// Collects candidates if the sources are due, then has the LLM rank them if a caller with an
/// API key asked for the artist and the candidates changed since the last ranking.
pub async fn run_job(state: &AppState, mbid: Uuid) -> Result<Option<MissingSources>> {
    let missing = if jobs::sources_due(&state.pool, jobs::KIND_SIMILAR, mbid).await? {
        collect_candidates(state, mbid).await?
    } else {
        None
    };

    let Some(llm) = &state.llm else {
        return Ok(missing);
    };
    if !rank_requested(&state.pool, mbid).await? {
        return Ok(missing);
    }
    let candidates = load_candidates(&state.pool, mbid).await?;
    if candidates.is_empty() {
        rank_later(&state.pool, mbid, "NULL").await?;
    } else if llm.take_daily_slot(&state.pool).await? {
        rerank::rerank(state, llm, mbid, candidates).await?;
    } else {
        tracing::info!("llm daily cap reached, leaving {mbid} until tomorrow");
        rank_later(&state.pool, mbid, NEXT_UTC_DAY).await?;
    }
    Ok(missing)
}

const NEXT_UTC_DAY: &str =
    "(date_trunc('day', now() AT TIME ZONE 'utc') + interval '1 day') AT TIME ZONE 'utc'";

/// Moves the artist's next ranking to the time that the SQL expression `rank_at` gives.
async fn rank_later(pool: &PgPool, mbid: Uuid, rank_at: &'static str) -> Result<()> {
    let update =
        format!("UPDATE artist_schedule SET rank_at = {rank_at} WHERE kind = $1 AND mbid = $2");
    sqlx::query(&update)
        .bind(jobs::KIND_SIMILAR)
        .bind(mbid)
        .execute(pool)
        .await?;
    Ok(())
}

/// A similar artist as one source reported it: MBID, name, raw score.
type Found = (Uuid, String, f64);

/// Asks the sources whose stored candidates are old or missing, and stores what they return.
async fn collect_candidates(state: &AppState, mbid: Uuid) -> Result<Option<MissingSources>> {
    let stored: Vec<(String, bool, Vec<Uuid>)> = sqlx::query_as(
        "SELECT source, bool_or(fetched_at > now() - make_interval(secs => $2)), array_agg(to_mbid)
         FROM similar_candidates WHERE from_mbid = $1 GROUP BY source",
    )
    .bind(mbid)
    .bind(CANDIDATES_MAX_AGE.as_secs_f64())
    .fetch_all(&state.pool)
    .await?;
    let stored: HashMap<&str, (bool, HashSet<Uuid>)> = stored
        .iter()
        .map(|(source, fresh, artists)| {
            (source.as_str(), (*fresh, artists.iter().copied().collect()))
        })
        .collect();
    let is_fresh = |source: &str| stored.get(source).is_some_and(|(fresh, _)| *fresh);

    let listenbrainz = async {
        if is_fresh("listenbrainz") {
            return None;
        }
        let found = state.listenbrainz.similar(mbid).await;
        Some(found.map(|artists| {
            artists
                .into_iter()
                .map(|a| (a.artist_mbid, a.name, a.score))
                .collect::<Vec<Found>>()
        }))
    };
    let lastfm = async {
        let lastfm = state.lastfm.as_ref().filter(|_| !is_fresh("lastfm"))?;
        let found = lastfm.similar(mbid, 50).await;
        Some(found.map(|artists| {
            artists
                .into_iter()
                .map(|a| (a.mbid, a.name, a.score))
                .collect::<Vec<Found>>()
        }))
    };
    let (listenbrainz, lastfm) = tokio::join!(listenbrainz, lastfm);

    let mut sets: Vec<(&str, Vec<Found>)> = Vec::new();
    let mut failures = Vec::new();
    for (source, result) in [("listenbrainz", listenbrainz), ("lastfm", lastfm)] {
        match result {
            Some(Ok(mut found)) => {
                found.retain(|(to, _, _)| *to != mbid);
                sets.push((source, found));
            }
            Some(Err(e)) => failures.push((source, e)),
            None => {}
        }
    }
    let answered = !sets.is_empty() || stored.values().any(|(fresh, _)| *fresh);
    let missing = sources::settle(answered, failures)?;
    // Other artists are worth paying for a new ranking. New scores, or none left, are not.
    let new_candidates = sets.iter().any(|(source, found)| {
        let artists: HashSet<Uuid> = found.iter().map(|(to, _, _)| *to).collect();
        !artists.is_empty()
            && stored
                .get(source)
                .is_none_or(|(_, before)| *before != artists)
    });
    let has_candidates = sets.iter().any(|(_, found)| !found.is_empty())
        || stored
            .keys()
            .any(|source| sets.iter().all(|(asked, _)| asked != source));
    let next_in = match &missing {
        Some(m) => m.retry_in,
        None if has_candidates => CANDIDATES_MAX_AGE,
        None => NO_CANDIDATES_RETRY,
    };

    let mut tx = state.pool.begin().await?;
    for (source, found) in sets {
        sqlx::query("DELETE FROM similar_candidates WHERE from_mbid = $1 AND source = $2")
            .bind(mbid)
            .bind(source)
            .execute(&mut *tx)
            .await?;
        for (to, name, score) in found {
            sqlx::query(
                "INSERT INTO similar_candidates (from_mbid, to_mbid, source, raw_score, to_name)
                 VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
            )
            .bind(mbid)
            .bind(to)
            .bind(source)
            .bind(score)
            .bind(name)
            .execute(&mut *tx)
            .await?;
        }
    }
    jobs::sources_asked(&mut tx, jobs::KIND_SIMILAR, mbid, next_in, new_candidates).await?;
    tx.commit().await?;
    Ok(missing)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(to: u128, source: &str, score: f64) -> CandidateRow {
        CandidateRow {
            to_mbid: Uuid::from_u128(to),
            to_name: format!("a{to}"),
            source: source.into(),
            raw_score: score,
        }
    }

    #[test]
    fn agreement_between_sources_ranks_higher() {
        let merged = merge(vec![
            row(1, "listenbrainz", 1000.0),
            row(2, "listenbrainz", 500.0),
            row(2, "lastfm", 0.9),
            row(3, "lastfm", 1.0),
        ]);
        let order: Vec<u128> = merged.iter().map(|m| m.mbid.as_u128()).collect();
        // 2: (0.5 + 0.9) / 2 = 0.70, 1: 0.5, 3: 0.5
        assert_eq!(order[0], 2);
        assert_eq!(merged[0].sources, vec!["lastfm", "listenbrainz"]);
        assert!((merged[0].score - 0.7).abs() < 1e-9);
    }

    #[test]
    fn a_single_source_scores_up_to_one() {
        let merged = merge(vec![
            row(1, "listenbrainz", 40.0),
            row(2, "listenbrainz", 20.0),
        ]);
        assert!((merged[0].score - 1.0).abs() < 1e-9);
        assert!((merged[1].score - 0.5).abs() < 1e-9);
    }
}
