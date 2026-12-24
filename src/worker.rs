use std::time::{Duration, Instant};

use crate::{
    enrich, jobs, lastfm_cap, similar,
    sources::{MissingSources, RateLimited},
    AppState,
};

const JOB_TIMEOUT: Duration = Duration::from_secs(5 * 60);
const IDLE_POLL: Duration = Duration::from_secs(2);
const PRUNE_EVERY: Duration = Duration::from_secs(10 * 60);
const KEEP_DONE_DAYS: i32 = 7;
const TRIM_LASTFM_EVERY: Duration = Duration::from_secs(60);

#[derive(Clone, Copy)]
pub struct WorkerConfig {
    /// Least time between two `enrich` jobs, so Wikidata and Wikipedia see a steady trickle.
    pub enrich_interval: Duration,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            enrich_interval: Duration::from_millis(1000),
        }
    }
}

/// Runs jobs one at a time, forever.
pub async fn run(state: AppState, config: WorkerConfig) {
    tracing::info!("liner worker started");
    let mut last_enrich: Option<Instant> = None;
    let mut last_prune = Instant::now();
    let mut last_trim: Option<Instant> = None;
    loop {
        // Runs between jobs, not only when idle, because a busy worker is what fills the cap.
        if last_trim.is_none_or(|t| t.elapsed() > TRIM_LASTFM_EVERY) {
            last_trim = Some(Instant::now());
            match lastfm_cap::trim(&state.pool, lastfm_cap::MAX_BYTES).await {
                Ok(n) if n > 0 => tracing::info!("dropped stored Last.fm data of {n} artists"),
                Ok(_) => {}
                Err(e) => tracing::warn!("trimming stored Last.fm data failed: {e}"),
            }
        }
        let throttled = last_enrich.is_some_and(|t| t.elapsed() < config.enrich_interval);
        let skip: &[&str] = if throttled { &[jobs::KIND_ENRICH] } else { &[] };
        match run_once(&state, skip).await {
            Ok(Some(kind)) => {
                if kind == jobs::KIND_ENRICH {
                    last_enrich = Some(Instant::now());
                }
            }
            Ok(None) => {
                if last_prune.elapsed() > PRUNE_EVERY {
                    last_prune = Instant::now();
                    match jobs::prune(&state.pool, KEEP_DONE_DAYS).await {
                        Ok(n) if n > 0 => tracing::info!("pruned {n} finished jobs"),
                        Ok(_) => {}
                        Err(e) => tracing::warn!("pruning jobs failed: {e}"),
                    }
                }
                tokio::time::sleep(if throttled {
                    Duration::from_millis(100)
                } else {
                    IDLE_POLL
                })
                .await
            }
            Err(e) => {
                tracing::error!("claiming a job failed: {e}");
                tokio::time::sleep(IDLE_POLL * 5).await;
            }
        }
    }
}

/// Claims and runs one due job. Returns false if there was none.
pub async fn run_one(state: &AppState) -> anyhow::Result<bool> {
    Ok(run_once(state, &[]).await?.is_some())
}

/// Like [`run_one`], skipping the kinds in `skip`. Returns the kind that ran.
async fn run_once(state: &AppState, skip: &[&str]) -> anyhow::Result<Option<String>> {
    let Some(job) = jobs::claim(&state.pool, skip).await? else {
        return Ok(None);
    };
    let started = Instant::now();
    let outcome = match tokio::time::timeout(JOB_TIMEOUT, process(state, &job)).await {
        Ok(r) => r,
        Err(_) => Err(anyhow::anyhow!(
            "timed out after {}s",
            JOB_TIMEOUT.as_secs()
        )),
    };
    let kind: &'static str = jobs::KINDS
        .into_iter()
        .find(|k| *k == job.kind)
        .unwrap_or("other");
    metrics::histogram!("liner_job_duration_seconds", "kind" => kind)
        .record(started.elapsed().as_secs_f64());
    let (label, recorded) = match outcome {
        Ok(None) => ("done", jobs::complete(&state.pool, &job, None).await),
        Ok(Some(mut missing)) => {
            missing.errors = without_query_strings(&missing.errors);
            tracing::warn!(
                "job {} ({} {}) finished without some sources: {}",
                job.id,
                job.kind,
                job.mbid,
                missing.errors
            );
            (
                "partial",
                jobs::complete(&state.pool, &job, Some(&missing)).await,
            )
        }
        Err(e) => {
            let error = without_query_strings(&format!("{e:#}"));
            if let Some(limited) = e.downcast_ref::<RateLimited>() {
                let pause = limited.pause();
                tracing::warn!(
                    "job {} ({} {}) waits {}s: {error}",
                    job.id,
                    job.kind,
                    job.mbid,
                    pause.as_secs()
                );
                (
                    "deferred",
                    jobs::defer(&state.pool, &job, pause, &error).await,
                )
            } else {
                tracing::warn!(
                    "job {} ({} {}) failed on attempt {}: {error}",
                    job.id,
                    job.kind,
                    job.mbid,
                    job.attempts
                );
                let label = if job.attempts >= jobs::MAX_ATTEMPTS {
                    "failed"
                } else {
                    "retry"
                };
                (label, jobs::fail(&state.pool, &job, &error).await)
            }
        }
    };
    metrics::counter!("liner_jobs_total", "kind" => kind, "outcome" => label).increment(1);
    if let Err(e) = recorded {
        tracing::error!("recording the result of job {} failed: {e}", job.id);
    }
    Ok(Some(job.kind))
}

async fn process(state: &AppState, job: &jobs::Job) -> anyhow::Result<Option<MissingSources>> {
    match job.kind.as_str() {
        jobs::KIND_SIMILAR => similar::run_job(state, job.mbid).await,
        jobs::KIND_ENRICH => enrich::run_job(state, job.mbid).await,
        other => anyhow::bail!("unknown job kind `{other}`"),
    }
}

/// Cuts the query string off every URL in an error message, because it can hold an API key.
fn without_query_strings(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(scheme) = rest.find("://") {
        let end = rest[scheme..]
            .find(|c: char| c.is_whitespace() || matches!(c, ')' | '"' | '\'' | '>'))
            .map_or(rest.len(), |i| scheme + i);
        let query = rest[scheme..end].find('?').map(|i| scheme + i);
        out.push_str(&rest[..query.unwrap_or(end)]);
        rest = &rest[end..];
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::without_query_strings;

    #[test]
    fn query_strings_are_cut_and_the_rest_is_kept() {
        assert_eq!(
            without_query_strings(
                "why? HTTP 403 for url (https://a.example/2.0/?api_key=secret&mbid=1); then http://b.example/x?y=1"
            ),
            "why? HTTP 403 for url (https://a.example/2.0/); then http://b.example/x"
        );
        assert_eq!(without_query_strings("no url?"), "no url?");
    }
}
