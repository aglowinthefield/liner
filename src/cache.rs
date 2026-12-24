use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use redis::AsyncCommands;
use serde::{de::DeserializeOwned, Serialize};
use std::{sync::Arc, time::Duration};

use crate::musicbrainz::NotFound;

const DEFAULT_TTL: Duration = Duration::from_secs(24 * 60 * 60); // 24 hours
const SEARCH_TTL: Duration = Duration::from_secs(60 * 60); // 1 hour

#[derive(Clone)]
pub struct Cache {
    conn: ConnectionManager,
    /// Shares one fetch between concurrent callers of the same key. It has no capacity, so it
    /// never holds a value after the fetch; Redis does that.
    in_flight: moka::future::Cache<String, Arc<str>>,
}

impl Cache {
    pub async fn connect(redis_url: &str) -> anyhow::Result<Self> {
        let client = redis::Client::open(redis_url)?;
        // Requests wait while a reconnect retries, so give up quickly and let the next one try.
        // The default retries for minutes, with 60 seconds between attempts.
        let config = ConnectionManagerConfig::new()
            .set_number_of_retries(1)
            .set_max_delay(1000)
            .set_connection_timeout(Duration::from_secs(1));
        let conn = ConnectionManager::new_with_config(client, config).await?;
        Ok(Self {
            conn,
            in_flight: moka::future::Cache::new(0),
        })
    }

    pub async fn ping(&self) -> anyhow::Result<()> {
        let mut conn = self.conn.clone();
        redis::cmd("PING").exec_async(&mut conn).await?;
        Ok(())
    }

    pub async fn get_or_fetch<T, F, Fut>(&self, key: &str, fetch: F) -> anyhow::Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<T>>,
    {
        self.get_or_fetch_with_ttl(key, DEFAULT_TTL, fetch).await
    }

    pub async fn get_or_fetch_search<T, F, Fut>(&self, key: &str, fetch: F) -> anyhow::Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<T>>,
    {
        self.get_or_fetch_with_ttl(key, SEARCH_TTL, fetch).await
    }

    async fn get_or_fetch_with_ttl<T, F, Fut>(
        &self,
        key: &str,
        ttl: Duration,
        fetch: F,
    ) -> anyhow::Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<T>>,
    {
        let load = async {
            // Try cache first, fall through on any error
            if let Ok(Some(json)) = self.get::<T>(key).await {
                tracing::debug!("cache hit: {key}");
                return anyhow::Ok(json.into());
            }

            let json = serde_json::to_string(&fetch().await?)?;

            // Best-effort cache write
            if let Err(e) = self.set(key, &json, ttl).await {
                tracing::warn!("cache write failed for {key}: {e}");
            }

            Ok(json.into())
        };
        match self.in_flight.try_get_with_by_ref(key, load).await {
            Ok(json) => Ok(serde_json::from_str(&json)?),
            // Every waiting caller gets the same error, so rebuild one each can own.
            Err(e) if e.is::<NotFound>() => Err(NotFound.into()),
            Err(e) => Err(anyhow::anyhow!("{e:#}")),
        }
    }

    /// Adds `by` to a fixed-window counter and returns the new count.
    pub async fn incr_window(&self, key: &str, by: u64, window: Duration) -> anyhow::Result<u64> {
        let mut conn = self.conn.clone();
        let count: u64 = conn.incr(key, by).await?;
        if count == by {
            let _: () = conn.expire(key, window.as_secs() as i64).await?;
        }
        Ok(count)
    }

    /// Sets a flag key that expires after `ttl`. Errors are ignored.
    pub async fn mark(&self, key: &str, ttl: Duration) {
        let mut conn = self.conn.clone();
        let _: Result<(), _> = conn.set_ex(key, 1, ttl.as_secs()).await;
    }

    /// True if `key` was set with [`Cache::mark`] and has not expired. Errors count as false.
    pub async fn is_marked(&self, key: &str) -> bool {
        let mut conn = self.conn.clone();
        conn.exists(key).await.unwrap_or(false)
    }

    /// The stored JSON, if it still parses as a `T`.
    async fn get<T: DeserializeOwned>(&self, key: &str) -> anyhow::Result<Option<String>> {
        let mut conn = self.conn.clone();
        let raw: Option<String> = conn.get(key).await?;
        if let Some(json) = &raw {
            serde_json::from_str::<T>(json)?;
        }
        Ok(raw)
    }

    async fn set(&self, key: &str, json: &str, ttl: Duration) -> anyhow::Result<()> {
        let mut conn = self.conn.clone();
        conn.set_ex::<_, _, ()>(key, json, ttl.as_secs()).await?;
        Ok(())
    }
}
