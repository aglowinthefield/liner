use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::IntoResponse,
    Extension, Json,
};
use futures::stream::{self, StreamExt};
use serde::Deserialize;
use utoipa::IntoParams;

use super::model::{self, AlbumMatch, MatchRequest, MatchResponse, MatchStatus};
use crate::{edge_cache, musicbrainz, ratelimit, AppState};

const MAX_BATCH: usize = 100;

#[derive(Deserialize, IntoParams)]
pub struct MatchParams {
    pub artist: String,
    pub album: String,
}

#[utoipa::path(
    get, path = "/v1/match",
    params(MatchParams),
    responses(
        (status = 200, description = "Ranked release group candidates", body = AlbumMatch),
        (status = 400, description = "Empty artist or album"),
        (status = 500, description = "MusicBrainz did not answer. Ask again later."),
    ),
    tag = "match"
)]
pub async fn match_album(
    State(state): State<AppState>,
    Query(params): Query<MatchParams>,
) -> impl IntoResponse {
    if params.artist.trim().is_empty() || params.album.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "'artist' and 'album' must not be empty" })),
        )
            .into_response();
    }
    match model::match_album(
        &state.mb_api_url,
        &state.cache,
        &params.artist,
        &params.album,
    )
    .await
    {
        Ok(m) => edge_cache::complete_if(m.status == MatchStatus::Confident, Json(m)),
        Err(e) => musicbrainz::error_response(&e, "match"),
    }
}

#[utoipa::path(
    post, path = "/v1/match/batch",
    request_body = MatchRequest,
    responses(
        (status = 200, description = "One match per requested album", body = MatchResponse),
        (status = 400, description = "Too many albums, or more than the caller's limit per minute"),
        (status = 429, description = "Rate limit exceeded. Each album counts as one request."),
    ),
    tag = "match"
)]
pub async fn match_batch(
    State(state): State<AppState>,
    Extension(caller): Extension<ratelimit::Caller>,
    Json(body): Json<MatchRequest>,
) -> impl IntoResponse {
    if body.albums.len() > MAX_BATCH {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": format!("at most {MAX_BATCH} albums per request") })),
        )
            .into_response();
    }
    if let Some(refusal) = ratelimit::charge_batch(&state, &caller, body.albums.len()).await {
        return refusal;
    }
    let matches = stream::iter(body.albums)
        .map(|album| {
            let mb_url = state.mb_api_url.clone();
            let cache = state.cache.clone();
            async move {
                model::match_album(&mb_url, &cache, &album.artist_name, &album.album_name)
                    .await
                    .unwrap_or_else(|e| {
                        tracing::warn!("matching one album of a batch failed: {e:#}");
                        AlbumMatch::failed(album)
                    })
            }
        })
        .buffered(10)
        .collect::<Vec<_>>()
        .await;
    (StatusCode::OK, Json(MatchResponse { matches })).into_response()
}
