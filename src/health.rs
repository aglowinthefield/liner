use std::{future::Future, sync::Arc, time::Duration};

use axum::{
    extract::State,
    http::StatusCode,
    routing::{get, MethodRouter},
    Extension, Json,
};
use serde::Serialize;
use tokio::{sync::Mutex, time::Instant};
use utoipa::ToSchema;

use crate::AppState;

const CHECK_TIMEOUT: Duration = Duration::from_secs(2);
/// `/healthz` is public and skips the rate limiter, so callers share one check this often.
const CHECK_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Serialize, ToSchema)]
pub struct Health {
    /// `ok`, or `unavailable` when Postgres or Redis is down.
    pub status: &'static str,
    /// The git commit the image was built from, or `unknown` outside CI.
    pub commit: String,
    /// `ok` or `down`.
    pub postgres: &'static str,
    /// `ok` or `down`.
    pub redis: &'static str,
}

#[derive(Clone, Copy)]
struct Dependencies {
    postgres: bool,
    redis: bool,
}

/// The last check. Holding the lock during a check makes concurrent callers wait for its result.
#[derive(Clone, Default)]
struct LastCheck(Arc<Mutex<Option<(Instant, Dependencies)>>>);

impl LastCheck {
    async fn get_or_check(&self, check: impl Future<Output = Dependencies>) -> Dependencies {
        let mut last = self.0.lock().await;
        match *last {
            Some((at, found)) if at.elapsed() < CHECK_INTERVAL => found,
            _ => {
                let found = check.await;
                *last = Some((Instant::now(), found));
                found
            }
        }
    }
}

/// The `/healthz` route. Each router gets its own [`LastCheck`].
pub fn route() -> MethodRouter<AppState> {
    get(healthz).layer(Extension(LastCheck::default()))
}

/// Checks Postgres and Redis, and reports the running commit.
#[utoipa::path(
    get,
    path = "/healthz",
    responses((status = 200, body = Health), (status = 503, body = Health))
)]
async fn healthz(
    State(state): State<AppState>,
    Extension(last): Extension<LastCheck>,
) -> (StatusCode, Json<Health>) {
    let Dependencies { postgres, redis } = last.get_or_check(check_dependencies(&state)).await;
    let up = postgres && redis;
    let word = |ok: bool| if ok { "ok" } else { "down" };
    let health = Health {
        status: if up { "ok" } else { "unavailable" },
        commit: std::env::var("GIT_COMMIT").unwrap_or_else(|_| "unknown".to_string()),
        postgres: word(postgres),
        redis: word(redis),
    };
    let code = if up {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, Json(health))
}

async fn check_dependencies(state: &AppState) -> Dependencies {
    let (postgres, redis) = tokio::join!(
        check("postgres", async {
            sqlx::query("SELECT 1").execute(&state.pool).await?;
            Ok(())
        }),
        check("redis", state.cache.ping()),
    );
    Dependencies { postgres, redis }
}

async fn check(name: &str, probe: impl Future<Output = anyhow::Result<()>>) -> bool {
    match tokio::time::timeout(CHECK_TIMEOUT, probe).await {
        Ok(Ok(())) => true,
        Ok(Err(e)) => {
            tracing::warn!("health check: {name} failed: {e}");
            false
        }
        Err(_) => {
            tracing::warn!("health check: {name} did not answer in {CHECK_TIMEOUT:?}");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[tokio::test]
    async fn callers_share_one_check_until_it_is_old() {
        let last = LastCheck::default();
        let checks = AtomicUsize::new(0);
        let check = || async {
            checks.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            Dependencies {
                postgres: true,
                redis: false,
            }
        };

        let found = futures::future::join_all((0..50).map(|_| last.get_or_check(check()))).await;
        assert!(found.iter().all(|d| d.postgres && !d.redis));
        assert_eq!(checks.load(Ordering::SeqCst), 1);

        tokio::time::sleep(CHECK_INTERVAL).await;
        last.get_or_check(check()).await;
        assert_eq!(checks.load(Ordering::SeqCst), 2);
    }
}
