use aide::axum::{routing::get, ApiRouter};
use axum::{extract::DefaultBodyLimit, http::Method};
use tower_http::cors::{AllowHeaders, Any, CorsLayer};

use crate::utils::RequestPayload;

mod get;
mod head;
mod put;

pub(super) const RES_PREFIX: &str = "res:";

#[derive(serde::Deserialize, serde::Serialize)]
struct StoredResponse {
    #[serde(flatten)]
    payload: RequestPayload,
    // Optional for responses stored by older bridge versions.
    client_name: Option<String>,
    client_version: Option<String>,
}

pub fn handler(response_body_limit: usize) -> ApiRouter {
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_headers(AllowHeaders::any())
        .allow_methods([Method::GET, Method::PUT]); //TODO: PUT is required by the simulator but should not be included

    ApiRouter::new().api_route(
        "/response/{request_id}",
        get(get::handler)
            .head(head::handler)
            .put(put::handler)
            .layer((cors, DefaultBodyLimit::max(response_body_limit))),
    )
}
