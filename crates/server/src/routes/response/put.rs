use std::str::FromStr;

use axum::{extract::Path, http::StatusCode, Extension};
use axum_jsonschema::Json;
use redis::{AsyncCommands, ExistenceCheck, SetExpiry, SetOptions};

use crate::{
    routes::client_name,
    store::Stores,
    utils::{
        handle_redis_error, validate_request_id, RequestPayload, RequestStatus,
        EXPIRE_AFTER_SECONDS, REQ_STATUS_PREFIX,
    },
};

use super::{StoredResponse, RES_PREFIX};

#[tracing::instrument(
    parent = None,
    name = "message_bridge.response.create",
    skip_all,
    fields(http.route = "/response/:request_id")
)]
pub(super) async fn handler(
    Path(request_id): Path<String>,
    Extension(stores): Extension<Stores>,
    Json(request): Json<RequestPayload>,
) -> Result<StatusCode, StatusCode> {
    let request_id = request_id.to_lowercase();
    validate_request_id(&request_id)?;
    // The response must land next to the request status, where `GET /response` finds it.
    let mut redis = stores
        .locate(
            "response.put",
            &[format!("{REQ_STATUS_PREFIX}{request_id}")],
        )
        .await?;

    let status: Option<String> = redis
        .get(format!("{REQ_STATUS_PREFIX}{request_id}"))
        .await
        .map_err(handle_redis_error)?;
    let current_status = status.and_then(|status| RequestStatus::from_str(&status).ok());
    if current_status.is_none() {
        return Err(StatusCode::BAD_REQUEST);
    }

    let stored_client_name: Option<String> =
        if matches!(current_status, Some(RequestStatus::Retrieved)) {
            redis
                .get(client_name::key(&request_id))
                .await
                .unwrap_or_default()
        } else {
            None
        };
    let client_name = client_name::from_stored(stored_client_name.as_deref());
    let response = StoredResponse {
        payload: request,
        client_name: Some(client_name.to_owned()),
    };
    let serialized =
        serde_json::to_vec(&response).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let stored_bytes = serialized.len();
    let options = SetOptions::default()
        .conditional_set(ExistenceCheck::NX)
        .with_expiration(SetExpiry::EX(EXPIRE_AFTER_SECONDS));
    let set_ok: Option<String> = redis
        .set_options(format!("{RES_PREFIX}{request_id}"), serialized, options)
        .await
        .map_err(handle_redis_error)?;
    if set_ok.is_none() {
        return Err(StatusCode::CONFLICT);
    }

    #[allow(clippy::cast_precision_loss)]
    telemetry_batteries::reexports::metrics::histogram!("message_bridge.response_stored_bytes")
        .record(stored_bytes as f64);

    redis
        .del::<_, ()>(format!("{REQ_STATUS_PREFIX}{request_id}"))
        .await
        .map_err(handle_redis_error)?;

    telemetry_batteries::reexports::metrics::counter!(
        "message_bridge.response_created",
        "client_name" => client_name
    )
    .increment(1);

    Ok(StatusCode::CREATED)
}
