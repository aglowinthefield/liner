use axum::{
    extract::{Path, State},
    response::IntoResponse,
    Json,
};
use uuid::Uuid;

use super::model::{self, ArtistResponse};
use crate::{edge_cache, enrich, musicbrainz, sources::lastfm, AppState};

#[utoipa::path(
    get, path = "/v1/artist/{mbid}",
    params(("mbid" = Uuid, Path, description = "MusicBrainz artist ID")),
    responses(
        (status = 200, description = "Artist details with bio and images", body = ArtistResponse),
        (status = 404, description = "No such artist in MusicBrainz"),
        (status = 500, description = "Failed to fetch artist"),
    ),
    tag = "artist"
)]
pub async fn get_artist(
    State(state): State<AppState>,
    Path(mbid): Path<Uuid>,
) -> impl IntoResponse {
    match model::get_artist(&state.mb_api_url, mbid, &state.cache).await {
        Ok(artist) => {
            let (enrichment, status, settled) = enrich::lookup(&state, mbid).await;
            let attribution: Vec<_> = enrichment
                .uses_lastfm()
                .then(|| lastfm::attribution(&artist.name, enrichment.lastfm_url))
                .into_iter()
                .collect();
            let complete = settled && attribution.is_empty();
            let body = ArtistResponse {
                artist,
                bio: enrichment.bio,
                images: enrichment.images,
                tags: enrichment.tags,
                enrichment: status,
                attribution,
            };
            edge_cache::complete_if(complete, Json(body))
        }
        Err(e) => musicbrainz::error_response(&e, "artist"),
    }
}
