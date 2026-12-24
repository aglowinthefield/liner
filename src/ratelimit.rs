//! Fixed-window rate limiting in Redis, keyed by API key or client IP.
//!
//! Requests with a valid `X-Liner-Key` header count against that key's limit.
//! Everything else, including requests with an invalid key, counts against the client IP at the
//! anonymous limit.
//! A batch counts once per item. If Redis or Postgres fails, the request is let through.

use std::{
    net::{IpAddr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use axum::{
    extract::{ConnectInfo, Request, State},
    http::{header, HeaderMap, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use sha2::{Digest, Sha256};

use crate::AppState;

pub const KEY_HEADER: &str = "x-liner-key";
const WINDOW: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct RateLimitConfig {
    pub anon_per_min: u32,
    pub key_per_min: u32,
    pub trust_proxy: bool,
}

pub fn hash_key(key: &str) -> String {
    Sha256::digest(key.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Returns the client IP. Behind a proxy, prefers `CF-Connecting-IP`, then the first
/// `X-Forwarded-For` entry. These headers can be forged by anyone who reaches the
/// origin directly, so treat the anonymous limit as best effort.
fn client_ip(headers: &HeaderMap, peer: Option<SocketAddr>, trust_proxy: bool) -> String {
    if trust_proxy {
        let from = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
        if let Some(ip) = from("cf-connecting-ip") {
            return ip.trim().to_string();
        }
        if let Some(ip) = from("x-forwarded-for").and_then(|v| v.split(',').next()) {
            return ip.trim().to_string();
        }
    }
    peer.map(|p| p.ip().to_string())
        .unwrap_or_else(|| "unknown".to_string())
}

/// Whose limit a request counts against. The middleware charges one request and passes this to
/// handlers as an extension, so batch handlers can charge the rest with [`charge_batch`].
#[derive(Clone)]
pub struct Caller {
    subject: String,
    limit: u32,
    /// The minute since 1970 in which the middleware charged the request.
    admitted: i64,
    /// True for a valid API key. Only these callers may trigger LLM ranking.
    pub has_key: bool,
}

/// Counts `cost` requests against the caller's limit for the minute of `now`, a Unix time.
/// Returns the 429 to send if that goes over the limit. Refused requests count too.
async fn charge(state: &AppState, caller: &Caller, now: i64, cost: u64) -> Option<Response> {
    let redis_key = format!("liner:rl:{}:{}", caller.subject, now / 60);
    match state.cache.incr_window(&redis_key, cost, WINDOW).await {
        Ok(count) if count > u64::from(caller.limit) => {
            let retry = 60 - now % 60;
            let mut res = (
                StatusCode::TOO_MANY_REQUESTS,
                Json(serde_json::json!({ "error": "rate limit exceeded" })),
            )
                .into_response();
            res.headers_mut()
                .insert(header::RETRY_AFTER, retry.to_string().parse().unwrap());
            Some(res)
        }
        Ok(_) => None,
        Err(e) => {
            tracing::warn!("rate limit check failed, allowing request: {e}");
            None
        }
    }
}

/// Charges a batch for every item, less the one request the middleware already counted. Returns
/// the response to send if the caller can't afford the batch.
pub async fn charge_batch(state: &AppState, caller: &Caller, items: usize) -> Option<Response> {
    // Waiting never helps a batch bigger than the limit, so don't answer 429.
    if items > caller.limit as usize {
        let error = format!(
            "{items} items is over your limit of {} a minute; send a smaller batch",
            caller.limit
        );
        return Some(
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": error })),
            )
                .into_response(),
        );
    }
    let now = chrono::Utc::now().timestamp();
    match batch_cost(items as u64, caller.admitted, now / 60) {
        0 => None,
        cost => charge(state, caller, now, cost).await,
    }
}

/// What a batch still owes in this `minute`. If a new minute began while the body arrived, the
/// request counted in the `admitted` minute, so all the items count in this one.
fn batch_cost(items: u64, admitted: i64, minute: i64) -> u64 {
    if admitted == minute {
        items.saturating_sub(1)
    } else {
        items
    }
}

/// The address an anonymous caller is counted under. One home connection usually gets a whole
/// IPv6 `/64`, so every address in it shares a limit.
fn ip_group(ip: &str) -> String {
    match ip.parse::<IpAddr>().map(|ip| ip.to_canonical()) {
        Ok(IpAddr::V6(v6)) => {
            let network = v6.to_bits() >> 64 << 64;
            format!("{}/64", Ipv6Addr::from_bits(network))
        }
        Ok(v4) => v4.to_string(),
        Err(_) => ip.to_string(),
    }
}

fn anonymous_caller(state: &AppState, req: &Request, now: i64) -> Caller {
    let peer = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|c| c.0);
    let ip = client_ip(req.headers(), peer, state.rate.trust_proxy);
    Caller {
        subject: format!("ip:{}", ip_group(&ip)),
        limit: state.rate.anon_per_min,
        admitted: now / 60,
        has_key: false,
    }
}

async fn caller_for_key(state: &AppState, key: &str, now: i64) -> Option<Caller> {
    let row: Option<(i64, Option<i32>)> = sqlx::query_as(
        "SELECT id, rate_limit_per_min FROM api_keys WHERE key_hash = $1 AND revoked_at IS NULL",
    )
    .bind(hash_key(key))
    .fetch_optional(&state.pool)
    .await
    .map_err(|e| tracing::warn!("api key lookup failed: {e}"))
    .ok()
    .flatten();
    row.map(|(id, limit)| Caller {
        subject: format!("key:{id}"),
        limit: limit.map(|l| l as u32).unwrap_or(state.rate.key_per_min),
        admitted: now / 60,
        has_key: true,
    })
}

pub async fn middleware(State(state): State<AppState>, mut req: Request, next: Next) -> Response {
    let path = req.uri().path();
    if path == "/healthz" {
        return next.run(req).await;
    }

    let supplied_key = req
        .headers()
        .get(KEY_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let now = chrono::Utc::now().timestamp();
    let key_caller = match &supplied_key {
        Some(key) => caller_for_key(&state, key, now).await,
        None => None,
    };
    let bad_key = supplied_key.is_some() && key_caller.is_none();
    let caller = key_caller.unwrap_or_else(|| anonymous_caller(&state, &req, now));
    if let Some(refusal) = charge(&state, &caller, now, 1).await {
        return refusal;
    }
    if bad_key {
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({ "error": "invalid API key" })),
        )
            .into_response();
    }
    req.extensions_mut().insert(caller);
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::{batch_cost, ip_group};

    #[test]
    fn a_batch_counts_in_one_minute() {
        assert_eq!(batch_cost(100, 7, 7), 99);
        assert_eq!(batch_cost(100, 7, 8), 100);
        assert_eq!(batch_cost(0, 7, 7), 0);
    }

    #[test]
    fn ipv6_addresses_are_grouped_by_64() {
        assert_eq!(ip_group("2001:db8:1:2:3:4:5:6"), "2001:db8:1:2::/64");
        assert_eq!(ip_group("2001:db8:1:2::"), "2001:db8:1:2::/64");
        assert_eq!(ip_group("2001:db8:1:3::1"), "2001:db8:1:3::/64");
    }

    #[test]
    fn ipv4_addresses_stand_alone() {
        assert_eq!(ip_group("203.0.113.7"), "203.0.113.7");
        assert_eq!(ip_group("::ffff:203.0.113.7"), "203.0.113.7");
    }
}
