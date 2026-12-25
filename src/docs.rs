//! The documentation page at `/`. The endpoints are documented at `/scalar`.

use axum::{extract::State, response::Html};

use crate::AppState;

/// Fills in this server's own limits, so the page can't disagree with them.
pub async fn page(State(state): State<AppState>) -> Html<String> {
    Html(
        include_str!("../res/index.html")
            .replace("$anon_per_min", &state.rate.anon_per_min.to_string())
            .replace("$key_per_min", &state.rate.key_per_min.to_string()),
    )
}
