//! Bios, tags, and images stored in Postgres. A request reads what is stored and queues an
//! `enrich` job when it is missing or old; the worker fetches from the outside sources.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    artist::model::get_artist,
    db, jobs,
    sources::{
        self,
        fanart::Fanart,
        lastfm::{self, Lastfm},
        wikipedia::qid_from_url,
        MissingSources,
    },
    AppState,
};

const WIKIPEDIA_LICENSE: &str = "CC BY-SA 4.0";
const MAX_AGE: Duration = Duration::from_secs(30 * 24 * 60 * 60);
const MISS_TTL: Duration = Duration::from_secs(6 * 60 * 60);
const FANART_TTL: Duration = Duration::from_secs(7 * 24 * 60 * 60);

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, sqlx::FromRow)]
pub struct Bio {
    /// `wikipedia` or `lastfm`.
    pub source: String,
    pub lang: String,
    pub summary: String,
    /// Page the text came from.
    pub url: Option<String>,
    /// License of the text. Show it, and a link to `url`, wherever you show the bio.
    pub license: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, sqlx::FromRow)]
pub struct Image {
    /// `thumbnail` (about 330 px wide), `primary`, `background`, or `logo`.
    pub kind: String,
    pub url: String,
    /// `wikipedia` or `fanart`.
    pub source: String,
    pub width: Option<i32>,
    pub height: Option<i32>,
}

#[derive(Debug, Default)]
pub struct Enrichment {
    pub bio: Option<Bio>,
    pub images: Vec<Image>,
    /// Only Last.fm supplies these.
    pub tags: Vec<String>,
    /// The artist's Last.fm page, if a stored bio names it.
    pub lastfm_url: Option<String>,
}

impl Enrichment {
    /// True if an answer made from this shows Last.fm data.
    pub fn uses_lastfm(&self) -> bool {
        !self.tags.is_empty() || self.bio.as_ref().is_some_and(|b| b.source == "lastfm")
    }
}

/// Whether the worker has finished fetching bios, tags, and images for an artist.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum EnrichmentStatus {
    /// A job is queued or running. Ask again in a few seconds.
    Pending,
    /// Everything liner could find is in the response. If a source was down, a later request
    /// may return more.
    Complete,
    /// The last job failed, or its state could not be read. A request after an hour can start
    /// another job.
    Failed,
}

/// What is stored for the artist now. Queues a job to fetch more if one is due, so the response
/// never waits on Wikidata, Wikipedia, Last.fm, or fanart.tv. The last value is whether the answer
/// is complete and [`jobs::settled`].
pub async fn lookup(state: &AppState, mbid: Uuid) -> (Enrichment, EnrichmentStatus, bool) {
    // Before the data is read, so a job that finishes in between can't make an answer without
    // its results look complete.
    let status = status(state, mbid).await.unwrap_or_else(|e| {
        tracing::warn!("checking the enrichment of {mbid} failed: {e}");
        EnrichmentStatus::Failed
    });
    let (stored, settled) = load(state, mbid).await.unwrap_or_else(|e| {
        tracing::warn!("loading stored enrichment for {mbid} failed: {e}");
        (Enrichment::default(), false)
    });
    let settled = settled && status == EnrichmentStatus::Complete;
    (stored, status, settled)
}

async fn status(state: &AppState, mbid: Uuid) -> anyhow::Result<EnrichmentStatus> {
    let progress = jobs::request(&state.pool, jobs::KIND_ENRICH, mbid, false, false).await?;
    // An artist that was complete stays complete while another job looks for what was missing.
    let complete = progress
        .finished_age_secs
        .is_some_and(|age| age < MAX_AGE.as_secs_f64());
    Ok(if complete {
        EnrichmentStatus::Complete
    } else if progress.active {
        EnrichmentStatus::Pending
    } else {
        // Nothing finished and nothing is due, so the last job failed and waits for its retry.
        EnrichmentStatus::Failed
    })
}

/// The worker's side: fetches from every source and stores what it finds. A source that fails
/// does not hold up the others; see [`sources::settle`]. Sources that already succeeded are
/// skipped when the job runs again.
pub async fn run_job(state: &AppState, mbid: Uuid) -> anyhow::Result<Option<MissingSources>> {
    let artist = get_artist(&state.mb_api_url, mbid, &state.cache).await?;
    let qid = artist
        .links
        .iter()
        .filter(|l| l.link_type == "wikidata")
        .find_map(|l| qid_from_url(&l.url));
    // `None` means there is nothing to ask: the source is off, or the artist has no link to it.
    let wikipedia = async {
        match qid {
            Some(qid) => Some(ensure_wikipedia(state, mbid, qid).await),
            None => None,
        }
    };
    let lastfm = async {
        match &state.lastfm {
            Some(l) => Some(ensure_lastfm(state, l, mbid).await),
            None => None,
        }
    };
    let fanart = async {
        match &state.fanart {
            Some(f) => Some(ensure_fanart(state, f, mbid).await),
            None => None,
        }
    };
    let (wikipedia, lastfm, fanart) = tokio::join!(wikipedia, lastfm, fanart);

    let mut answered = false;
    let mut failures = Vec::new();
    for (source, result) in [
        ("wikipedia", wikipedia),
        ("lastfm", lastfm),
        ("fanart", fanart),
    ] {
        match result {
            Some(Ok(())) => answered = true,
            Some(Err(e)) => failures.push((source, e)),
            None => {}
        }
    }
    let missing = sources::settle(answered, failures)?;
    let next_in = missing.as_ref().map_or(MAX_AGE, |m| m.retry_in);
    let mut conn = state.pool.acquire().await?;
    jobs::sources_asked(&mut conn, jobs::KIND_ENRICH, mbid, next_in, false).await?;
    Ok(missing)
}

/// Whether a recent answer from `source` is stored. Last.fm can send tags without a bio.
async fn is_fresh(state: &AppState, mbid: Uuid, source: &str) -> bool {
    sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT FROM (
                 SELECT mbid, source, fetched_at FROM artist_bios
                 UNION ALL
                 SELECT mbid, source, fetched_at FROM artist_tags
             ) stored
             WHERE mbid = $1 AND source = $2
               AND fetched_at > now() - make_interval(secs => $3))",
    )
    .bind(mbid)
    .bind(source)
    .bind(MAX_AGE.as_secs_f64())
    .fetch_one(&state.pool)
    .await
    .unwrap_or(false)
}

async fn ensure_wikipedia(state: &AppState, mbid: Uuid, qid: &str) -> anyhow::Result<()> {
    let miss_key = format!("liner:enrich:miss:wikipedia:{mbid}");
    if is_fresh(state, mbid, "wikipedia").await || state.cache.is_marked(&miss_key).await {
        return Ok(());
    }
    match state.wiki.summary_for_qid(qid).await? {
        Some(s) => {
            let bio = Bio {
                source: "wikipedia".into(),
                lang: "en".into(),
                summary: s.extract,
                url: Some(s.url),
                license: Some(WIKIPEDIA_LICENSE.into()),
            };
            let images: Vec<Image> = [("thumbnail", s.thumbnail), ("primary", s.original)]
                .into_iter()
                .filter_map(|(kind, p)| {
                    p.map(|p| Image {
                        kind: kind.into(),
                        url: p.source,
                        source: "wikipedia".into(),
                        width: p.width,
                        height: p.height,
                    })
                })
                .collect();
            store(state, mbid, "wikipedia", Some(&bio), &images, None).await
        }
        None => {
            state.cache.mark(&miss_key, MISS_TTL).await;
            Ok(())
        }
    }
}

async fn ensure_lastfm(state: &AppState, lastfm: &Lastfm, mbid: Uuid) -> anyhow::Result<()> {
    let miss_key = format!("liner:enrich:miss:lastfm:{mbid}");
    if is_fresh(state, mbid, "lastfm").await || state.cache.is_marked(&miss_key).await {
        return Ok(());
    }
    match lastfm.artist_info(mbid).await? {
        Some(info) => {
            let bio = (!info.summary.is_empty()).then(|| Bio {
                source: "lastfm".into(),
                lang: "en".into(),
                summary: info.summary,
                url: Some(info.url).filter(|u| !u.is_empty()),
                license: Some(lastfm::LICENSE.into()),
            });
            if bio.is_none() && info.tags.is_empty() {
                state.cache.mark(&miss_key, MISS_TTL).await;
                Ok(())
            } else {
                store(state, mbid, "lastfm", bio.as_ref(), &[], Some(&info.tags)).await
            }
        }
        None => {
            state.cache.mark(&miss_key, MISS_TTL).await;
            Ok(())
        }
    }
}

async fn ensure_fanart(state: &AppState, fanart: &Fanart, mbid: Uuid) -> anyhow::Result<()> {
    let done_key = format!("liner:enrich:done:fanart:{mbid}");
    if state.cache.is_marked(&done_key).await {
        return Ok(());
    }
    let images: Vec<Image> = fanart
        .artist_images(mbid)
        .await?
        .into_iter()
        .map(|i| Image {
            kind: i.kind.into(),
            url: i.url,
            source: "fanart".into(),
            width: None,
            height: None,
        })
        .collect();
    store(state, mbid, "fanart", None, &images, None).await?;
    state.cache.mark(&done_key, FANART_TTL).await;
    Ok(())
}

/// What is stored, and whether it is [`jobs::settled`].
async fn load(state: &AppState, mbid: Uuid) -> anyhow::Result<(Enrichment, bool)> {
    let mut db = db::snapshot(&state.pool).await?;
    let settled = jobs::settled(&mut *db, jobs::KIND_ENRICH, mbid, false).await?;
    let bios: Vec<Bio> = sqlx::query_as(
        "SELECT source, lang, summary, url, license FROM artist_bios WHERE mbid = $1",
    )
    .bind(mbid)
    .fetch_all(&mut *db)
    .await?;
    let images: Vec<Image> = sqlx::query_as(
        "SELECT kind, url, source, width, height FROM images WHERE mbid = $1 AND entity_type = 'artist'
         ORDER BY source, kind DESC",
    )
    .bind(mbid)
    .fetch_all(&mut *db)
    .await?;
    let tags: Vec<String> =
        sqlx::query_scalar("SELECT name FROM artist_tags WHERE mbid = $1 ORDER BY position")
            .bind(mbid)
            .fetch_all(&mut *db)
            .await?;
    // Prefer the Wikipedia bio: it is usually longer and better sourced.
    let bio = bios
        .iter()
        .find(|b| b.source == "wikipedia")
        .or_else(|| bios.first())
        .cloned();
    let lastfm_url = bios
        .into_iter()
        .find(|b| b.source == "lastfm")
        .and_then(|b| b.url);
    let stored = Enrichment {
        bio,
        images,
        tags,
        lastfm_url,
    };
    Ok((stored, settled))
}

/// Replaces what `source` previously stored for the artist.
async fn store(
    state: &AppState,
    mbid: Uuid,
    source: &str,
    bio: Option<&Bio>,
    images: &[Image],
    tags: Option<&[String]>,
) -> anyhow::Result<()> {
    let mut tx = state.pool.begin().await?;
    if let Some(b) = bio {
        sqlx::query(
            "INSERT INTO artist_bios (mbid, source, lang, summary, url, license)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (mbid, source, lang) DO UPDATE
             SET summary = EXCLUDED.summary, url = EXCLUDED.url, license = EXCLUDED.license, fetched_at = now()",
        )
        .bind(mbid)
        .bind(&b.source)
        .bind(&b.lang)
        .bind(&b.summary)
        .bind(&b.url)
        .bind(&b.license)
        .execute(&mut *tx)
        .await?;
    }
    if source != "lastfm" {
        sqlx::query(
            "DELETE FROM images WHERE mbid = $1 AND entity_type = 'artist' AND source = $2",
        )
        .bind(mbid)
        .bind(source)
        .execute(&mut *tx)
        .await?;
    }
    for i in images {
        sqlx::query(
            "INSERT INTO images (mbid, entity_type, kind, url, source, width, height)
             VALUES ($1, 'artist', $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING",
        )
        .bind(mbid)
        .bind(&i.kind)
        .bind(&i.url)
        .bind(&i.source)
        .bind(i.width)
        .bind(i.height)
        .execute(&mut *tx)
        .await?;
    }
    if let Some(tags) = tags {
        sqlx::query("DELETE FROM artist_tags WHERE mbid = $1 AND source = $2")
            .bind(mbid)
            .bind(source)
            .execute(&mut *tx)
            .await?;
        for (position, name) in tags.iter().enumerate() {
            sqlx::query("INSERT INTO artist_tags (mbid, source, name, position) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING")
                .bind(mbid)
                .bind(source)
                .bind(name)
                .bind(position as i32)
                .execute(&mut *tx)
                .await?;
        }
    }
    tx.commit().await?;
    Ok(())
}
