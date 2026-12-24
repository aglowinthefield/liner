use std::{sync::LazyLock, time::Duration};

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::{
    cache::Cache,
    sources::{http_error, Described},
};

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

/// Looks up the entity a caller asked for. Fails with [`NotFound`] if MusicBrainz has none. For
/// anything else use [`get_json`], or a 404 reads as if the caller's entity did not exist.
pub async fn get_entity<T: DeserializeOwned>(
    url: &str,
    query: &[(&str, &str)],
) -> anyhow::Result<T> {
    find_json(url, query).await?.ok_or(NotFound.into())
}

/// Searches, or looks up something that a found entity refers to. A 404 is an error like any
/// other.
pub async fn get_json<T: DeserializeOwned>(url: &str, query: &[(&str, &str)]) -> anyhow::Result<T> {
    find_json(url, query)
        .await?
        .ok_or_else(|| Described("musicbrainz answered HTTP 404 Not Found".into()).into())
}

/// Every MusicBrainz request goes through here, so the timeout and the limit cover them all.
/// Returns `None` on a 404 and fails on any other error status.
async fn find_json<T: DeserializeOwned>(
    url: &str,
    query: &[(&str, &str)],
) -> anyhow::Result<Option<T>> {
    let failed = |e| http_error("musicbrainz", &e);
    let lookup = async {
        let _slot = SLOTS.acquire().await?;
        let resp = CLIENT.get(url).query(query).send().await.map_err(failed)?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(Described(format!("musicbrainz answered HTTP {status}")).into());
        }
        Ok(Some(resp.json().await.map_err(failed)?))
    };
    let limit = LOOKUP_TIMEOUT.as_secs();
    tokio::time::timeout(LOOKUP_TIMEOUT, lookup)
        .await
        .map_err(|_| Described(format!("no answer from musicbrainz within {limit}s")))?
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
        get_entity(&format!("{base_url}/ws/2/{mb_type}/{mbid}"), query).await?;

    let name = json
        .get("title")
        .or_else(|| json.get("name"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| Described("musicbrainz answered without a name".into()))?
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
