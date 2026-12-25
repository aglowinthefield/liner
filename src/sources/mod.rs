pub mod coverart;
pub mod fanart;
pub mod lastfm;
pub mod listenbrainz;
pub mod wikipedia;

use std::{
    future::Future,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

use anyhow::Result;
use reqwest::StatusCode;
use serde::{de::DeserializeOwned, Serialize};
use utoipa::ToSchema;

use crate::musicbrainz::NotFound;

pub const USER_AGENT: &str = "liner/0.1 (https://github.com/aglowinthefield/liner)";

pub fn http_client(timeout_secs: u64) -> reqwest::Client {
    reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .timeout(Duration::from_secs(timeout_secs))
        .build()
        .expect("reqwest client")
}

/// Pause after a rate limit that gave no `Retry-After`.
const DEFAULT_RATE_LIMIT_PAUSE: Duration = Duration::from_secs(60);
const MIN_RATE_LIMIT_PAUSE: Duration = Duration::from_secs(30);
const MAX_RATE_LIMIT_PAUSE: Duration = Duration::from_secs(15 * 60);
/// Pause after a refusal. Only a person can fix the key or the account.
const REFUSED_PAUSE: Duration = Duration::from_secs(60 * 60);

/// Credit for a source whose terms ask for one. Show the name, linked to `url`.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct Attribution {
    /// `lastfm`.
    pub source: String,
    /// The name to show, for example `Last.fm`.
    pub name: String,
    /// The source's page for the artist.
    pub url: String,
}

/// An error in liner's own words, safe to log and store.
#[derive(Debug, Clone)]
pub struct Described(pub String);

impl std::fmt::Display for Described {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Described {}

/// The text to log and store for a failed job. An error of a type not listed here can quote a
/// service's answer or a URL, and with them an API key, so its text is left out.
pub fn describe(e: &anyhow::Error) -> String {
    if let Some(e) = e.downcast_ref::<Described>() {
        e.to_string()
    } else if let Some(e) = e.downcast_ref::<RateLimited>() {
        e.to_string()
    } else if let Some(e) = e.downcast_ref::<Refused>() {
        e.to_string()
    } else if let Some(e) = e.downcast_ref::<NotFound>() {
        e.to_string()
    } else if let Some(e) = e.downcast_ref::<sqlx::Error>() {
        match e.as_database_error().and_then(|e| e.code()) {
            Some(code) => format!("database error {code}"),
            None => "database error".into(),
        }
    } else {
        "unexpected error".into()
    }
}

/// Describes a failed HTTP exchange. The error's own text holds the URL.
pub fn http_error(source: &str, e: &reqwest::Error) -> Described {
    let problem = if e.is_timeout() {
        "timed out"
    } else if e.is_connect() {
        "could not be reached"
    } else if e.is_decode() {
        return unreadable(source);
    } else {
        "broke off the exchange"
    };
    Described(format!("{source} {problem}"))
}

/// For an answer that is not what the source documents. The parser's error can quote it.
pub fn unreadable(source: &str) -> Described {
    Described(format!("{source} sent an answer liner cannot read"))
}

/// An outside service answered 429.
#[derive(Debug, Clone)]
pub struct RateLimited {
    pub source: &'static str,
    pub retry_after: Option<Duration>,
}

impl RateLimited {
    /// How long to leave the source alone.
    pub fn pause(&self) -> Duration {
        self.retry_after
            .unwrap_or(DEFAULT_RATE_LIMIT_PAUSE)
            .clamp(MIN_RATE_LIMIT_PAUSE, MAX_RATE_LIMIT_PAUSE)
    }
}

impl std::fmt::Display for RateLimited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} rate limited us", self.source)?;
        if let Some(d) = self.retry_after {
            write!(f, ", retry after {}s", d.as_secs())?;
        }
        Ok(())
    }
}

impl std::error::Error for RateLimited {}

/// An outside service turned our key or client down. Asking again gives the same answer.
#[derive(Debug, Clone)]
pub struct Refused {
    pub source: &'static str,
    pub reason: String,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} refused the request: {}", self.source, self.reason)
    }
}

impl std::error::Error for Refused {}

#[derive(Clone)]
enum Closed {
    Refused(Refused),
    RateLimited(&'static str),
}

/// Holds back calls to a source for a while after it refuses or rate limits one. Clones share
/// the state. It lives in memory, so a restart with a new key asks the source again at once.
#[derive(Clone, Default)]
pub struct Gate(Arc<Mutex<Option<(Instant, Closed)>>>);

impl Gate {
    /// Runs `call`, or returns the error that closed the gate without running it.
    pub async fn run<T>(&self, call: impl Future<Output = Result<T>>) -> Result<T> {
        let closed = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some((until, reason)) = closed {
            let left = until.saturating_duration_since(Instant::now());
            if !left.is_zero() {
                return Err(match reason {
                    Closed::Refused(refused) => refused.into(),
                    Closed::RateLimited(source) => RateLimited {
                        source,
                        retry_after: Some(left),
                    }
                    .into(),
                });
            }
        }
        let result = call.await;
        if let Err(e) = &result {
            if let Some(refused) = e.downcast_ref::<Refused>() {
                self.close(REFUSED_PAUSE, Closed::Refused(refused.clone()));
            } else if let Some(limited) = e.downcast_ref::<RateLimited>() {
                self.close(limited.pause(), Closed::RateLimited(limited.source));
            }
        }
        result
    }

    fn close(&self, pause: Duration, reason: Closed) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) =
            Some((Instant::now() + pause, reason));
    }
}

/// When a source that failed is asked again for the same artist.
const FAILED_SOURCE_RETRY: Duration = Duration::from_secs(15 * 60);
/// The longest of these waits. `lastfm_cap::trim` leaves schedules alone that are due within it, so
/// it must stay shorter than [`crate::edge_cache::MAX_AGE`].
pub const REFUSED_SOURCE_RETRY: Duration = Duration::from_secs(6 * 60 * 60);

/// Sources a job could not reach. The job still counts as done. The first request for the
/// artist after `retry_in` queues another job to fill the gap.
#[derive(Debug)]
pub struct MissingSources {
    pub errors: String,
    pub retry_in: Duration,
}

/// Decides what the failed sources of a job mean for it. The job is done if any other source
/// `answered`, or if every failure is a refusal. Otherwise there is nothing to store yet, so
/// this returns an error and the job runs again.
pub fn settle(
    answered: bool,
    failures: Vec<(&'static str, anyhow::Error)>,
) -> Result<Option<MissingSources>> {
    if failures.is_empty() {
        return Ok(None);
    }
    let errors = failures
        .iter()
        .map(|(source, e)| format!("{source}: {}", describe(e)))
        .collect::<Vec<_>>()
        .join("; ");
    let mut retryable: Vec<anyhow::Error> = failures
        .into_iter()
        .map(|(_, e)| e)
        .filter(|e| !e.is::<Refused>())
        .collect();
    if answered || retryable.is_empty() {
        let retry_in = if retryable.is_empty() {
            REFUSED_SOURCE_RETRY
        } else {
            FAILED_SOURCE_RETRY
        };
        return Ok(Some(MissingSources { errors, retry_in }));
    }
    // The worker waits out a rate limit without using up an attempt. Any other failure must
    // use one, so the job ends.
    if retryable.iter().all(|e| e.is::<RateLimited>()) {
        return Err(retryable.remove(0));
    }
    Err(Described(errors).into())
}

/// Sends a request, counts it in `liner_source_requests_total{source, outcome}`, and turns a
/// 429 into [`RateLimited`]. Other statuses are returned for the caller to handle.
pub async fn send(
    source: &'static str,
    request: reqwest::RequestBuilder,
) -> Result<reqwest::Response> {
    let count = |outcome: &'static str| {
        metrics::counter!("liner_source_requests_total", "source" => source, "outcome" => outcome)
            .increment(1);
    };
    let resp = match request.send().await {
        Ok(r) => r,
        Err(e) => {
            count("network_error");
            return Err(http_error(source, &e).into());
        }
    };
    let status = resp.status();
    if status == StatusCode::TOO_MANY_REQUESTS {
        count("rate_limited");
        let retry_after = resp
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(Duration::from_secs);
        return Err(RateLimited {
            source,
            retry_after,
        }
        .into());
    }
    count(if status == StatusCode::NOT_FOUND {
        "not_found"
    } else if status.is_success() || status.is_redirection() {
        "ok"
    } else {
        "error"
    });
    Ok(resp)
}

/// Turns 401 and 403 into [`Refused`] and any other error status into a plain error.
/// Use it instead of `error_for_status`, whose error holds the URL.
pub fn check_status(source: &'static str, status: StatusCode) -> Result<()> {
    if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        return Err(Refused {
            source,
            reason: format!("HTTP {status}"),
        }
        .into());
    }
    if status.is_client_error() || status.is_server_error() {
        return Err(Described(format!("{source} answered HTTP {status}")).into());
    }
    Ok(())
}

/// Reads a JSON body. Use it instead of `Response::json`, whose error can quote the body.
pub async fn read_json<T: DeserializeOwned>(
    source: &'static str,
    resp: reqwest::Response,
) -> Result<T> {
    resp.json().await.map_err(|e| http_error(source, &e).into())
}
