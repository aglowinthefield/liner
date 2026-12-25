pub mod album_match;
pub mod artist;
pub mod cache;
pub mod config;
pub mod db;
pub mod docs;
pub mod edge_cache;
pub mod enrich;
pub mod entities;
pub mod graph;
pub mod health;
pub mod jobs;
pub mod label;
pub mod lastfm_cap;
pub mod llm;
pub mod metrics;
pub mod musicbrainz;
pub mod ratelimit;
pub mod release_group;
pub mod search;
pub mod similar;
pub mod sources;
pub mod worker;

use axum::{
    routing::{get, post},
    Router,
};
use sqlx::PgPool;
use utoipa::OpenApi;
use utoipa_scalar::{Scalar, Servable};

use crate::cache::Cache;

#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    pub cache: Cache,
    pub mb_api_url: String,
    pub rate: ratelimit::RateLimitConfig,
    pub wiki: sources::wikipedia::Wikipedia,
    pub lastfm: Option<sources::lastfm::Lastfm>,
    pub fanart: Option<sources::fanart::Fanart>,
    pub listenbrainz: sources::listenbrainz::ListenBrainz,
    pub cover_art: sources::coverart::CoverArt,
    pub llm: Option<llm::Llm>,
}

#[derive(OpenApi)]
#[openapi(
    paths(
        health::healthz,
        artist::handlers::get_artist,
        similar::handlers::get_similar,
        graph::get_graph,
        label::handlers::get_label,
        release_group::handlers::get_release_group,
        search::handlers::search,
        album_match::handlers::match_album,
        album_match::handlers::match_batch,
        entities::names,
    ),
    components(schemas(
        health::Health,
        artist::model::ArtistDetail,
        artist::model::ArtistResponse,
        enrich::Bio,
        enrich::Image,
        enrich::EnrichmentStatus,
        artist::model::ReleaseGroupSummary,
        label::model::LabelDetail,
        label::model::LabelRelease,
        label::model::LabelReleaseArtist,
        release_group::model::ReleaseGroupDetail,
        release_group::model::ReleaseGroupResponse,
        sources::Attribution,
        sources::coverart::Cover,
        similar::model::SimilarResponse,
        similar::model::SimilarArtist,
        similar::model::SimilarStatus,
        graph::Graph,
        graph::GraphNode,
        graph::GraphEdge,
        release_group::model::ArtistCredit,
        release_group::model::ExternalLink,
        release_group::model::LabelInfo,
        release_group::model::Medium,
        release_group::model::Track,
        search::model::SearchResponse,
        search::model::ArtistResult,
        search::model::ReleaseGroupResult,
        search::handlers::SearchParams,
        album_match::model::MatchRequest,
        album_match::model::AlbumToMatch,
        album_match::model::MatchResponse,
        album_match::model::AlbumMatch,
        album_match::model::MatchStatus,
        album_match::model::MatchCandidate,
        entities::EntityRef,
        entities::NamesRequest,
        entities::NamesResponse,
        entities::EntityName,
    )),
    info(
        title = "liner",
        version = "0.1.0",
        description = "Music metadata server"
    )
)]
pub struct ApiDoc;

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", health::route())
        .route("/v1/artist/{mbid}", get(artist::handlers::get_artist))
        .route(
            "/v1/artist/{mbid}/similar",
            get(similar::handlers::get_similar),
        )
        .route("/v1/graph/{mbid}", get(graph::get_graph))
        .route("/v1/label/{mbid}", get(label::handlers::get_label))
        .route(
            "/v1/release-group/{mbid}",
            get(release_group::handlers::get_release_group),
        )
        .route("/v1/search", get(search::handlers::search))
        .route("/v1/match", get(album_match::handlers::match_album))
        .route("/v1/match/batch", post(album_match::handlers::match_batch))
        .route("/v1/entities/names", post(entities::names))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            ratelimit::middleware,
        ))
        // Added after the rate limiter, so a caller who is over the limit can still read about it.
        .route("/", get(docs::page))
        .merge(
            Scalar::with_url("/scalar", ApiDoc::openapi())
                .custom_html(include_str!("../res/scalar.html")),
        )
        .layer(axum::middleware::from_fn(edge_cache::middleware))
        .layer(metrics::layer())
        .with_state(state)
}

/// The API's `/metrics`, served on `API_METRICS_PORT` so the public port never exposes it.
pub fn build_metrics_router(state: AppState) -> Router {
    Router::new()
        .route("/metrics", get(metrics::metrics_handler))
        .with_state(state)
}
