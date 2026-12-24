use std::{sync::LazyLock, time::Duration};

use anyhow::Context;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::cache::Cache;

/// Longest a lookup may take, including the wait for one of the [`MAX_LOOKUPS`] slots.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
/// Most lookups this process sends to MusicBrainz at once.
const MAX_LOOKUPS: usize = 8;

static SLOTS: Semaphore = Semaphore::const_new(MAX_LOOKUPS);
static CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
    reqwest::Client::builder()
        .user_agent(crate::sources::USER_AGENT)
        .build()
        .expect("reqwest client")
});

/// Every MusicBrainz request goes through here, so the timeout and the limit cover them all.
/// Fails with [`NotFound`] on a 404 and with a plain error on any other error status.
pub async fn get_json<T: DeserializeOwned>(url: &str, query: &[(&str, &str)]) -> anyhow::Result<T> {
    let lookup = async {
        let _slot = SLOTS.acquire().await?;
        let resp = CLIENT.get(url).query(query).send().await?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Err(NotFound.into());
        }
        Ok(resp.error_for_status()?.json().await?)
    };
    tokio::time::timeout(LOOKUP_TIMEOUT, lookup)
        .await
        .with_context(|| format!("no answer within {}s: {url}", LOOKUP_TIMEOUT.as_secs()))?
}

#[derive(Serialize, Deserialize)]
pub struct EntityInfo {
    pub name: String,
    pub artist_name: String,
}

/// Look up the name/title and artist of a MusicBrainz entity by type and MBID.
pub async fn lookup_entity(
    base_url: &str,
    cache: &Cache,
    entity_type: &str,
    mbid: Uuid,
) -> anyhow::Result<EntityInfo> {
    cache
        .get_or_fetch(&format!("liner:name:{entity_type}:{mbid}"), || {
            fetch_entity(base_url, entity_type, mbid)
        })
        .await
}

async fn fetch_entity(base_url: &str, entity_type: &str, mbid: Uuid) -> anyhow::Result<EntityInfo> {
    let (mb_type, query): (_, &[_]) = match entity_type {
        "release_group" => (
            "release-group",
            &[("inc", "artist-credits"), ("fmt", "json")],
        ),
        other => (other, &[("fmt", "json")]),
    };
    let json: serde_json::Value =
        get_json(&format!("{base_url}/ws/2/{mb_type}/{mbid}"), query).await?;

    let name = json
        .get("title")
        .or_else(|| json.get("name"))
        .and_then(|v| v.as_str())
        .context("MusicBrainz answered without a name")?
        .to_string();

    let artist_name = json
        .get("artist-credit")
        .and_then(|v| v.as_array())
        .map(|credits| {
            credits
                .iter()
                .map(|ac| {
                    let artist_name = ac
                        .get("name")
                        .or_else(|| ac.pointer("/artist/name"))
                        .and_then(|v| v.as_str())
                        .unwrap_or_default();
                    let join = ac
                        .get("joinphrase")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default();
                    format!("{artist_name}{join}")
                })
                .collect::<String>()
        })
        .unwrap_or_default();

    Ok(EntityInfo { name, artist_name })
}

/// MusicBrainz has no entity with the requested MBID.
#[derive(Debug)]
pub struct NotFound;

impl std::fmt::Display for NotFound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "not found in MusicBrainz")
    }
}

impl std::error::Error for NotFound {}

/// Builds the response for a failed entity fetch: 404 for [`NotFound`], 500 otherwise.
pub fn error_response(e: &anyhow::Error, what: &str) -> axum::response::Response {
    use axum::{http::StatusCode, response::IntoResponse, Json};
    if e.downcast_ref::<NotFound>().is_some() {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": format!("{what} not found") })),
        )
            .into_response();
    }
    tracing::error!("Failed to fetch {what}: {e}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(serde_json::json!({ "error": format!("Failed to fetch {what}") })),
    )
        .into_response()
}
