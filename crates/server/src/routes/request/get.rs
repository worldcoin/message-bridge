use axum::{
    extract::Path,
    http::{HeaderMap, StatusCode},
    Extension,
};
use axum_jsonschema::Json;
use redis::AsyncCommands;
use schemars::JsonSchema;

use crate::{
    routes::client_name,
    store::Stores,
    utils::{
        handle_redis_error, validate_request_id, RequestPayload, RequestStatus,
        EXPIRE_AFTER_SECONDS, REQ_STATUS_PREFIX,
    },
};

use super::REQ_PREFIX;

#[derive(Debug, serde::Serialize, JsonSchema)]
pub(super) struct RequestResponse {
    /// The initialization vector for the encrypted payload.
    iv: String,
    /// The encrypted payload.
    payload: String,
}

#[tracing::instrument(
    parent = None,
    name = "message_bridge.request.consume",
    skip_all,
    fields(http.route = "/request/:request_id")
)]
pub(super) async fn handler(
    Path(request_id): Path<String>,
    Extension(stores): Extension<Stores>,
    headers: HeaderMap,
) -> Result<Json<RequestResponse>, StatusCode> {
    let request_id = request_id.to_lowercase();
    validate_request_id(&request_id)?;
    let mut redis = stores
        .locate("request.get", &[format!("{REQ_PREFIX}{request_id}")])
        .await?;

    let value: Option<Vec<u8>> = redis
        .get_del(format!("{REQ_PREFIX}{request_id}"))
        .await
        .map_err(handle_redis_error)?;
    let value = value.ok_or(StatusCode::NOT_FOUND)?;
    let payload: RequestPayload =
        serde_json::from_slice(&value).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    redis
        .set_ex::<_, _, ()>(
            format!("{REQ_STATUS_PREFIX}{request_id}"),
            RequestStatus::Retrieved.to_string(),
            EXPIRE_AFTER_SECONDS,
        )
        .await
        .map_err(handle_redis_error)?;

    let client_name = client_name::from_headers(&headers);
    if redis
        .set_ex::<_, _, ()>(
            client_name::key(&request_id),
            client_name,
            EXPIRE_AFTER_SECONDS,
        )
        .await
        .is_err()
    {
        tracing::warn!("Failed to store the request reader's metric label");
    }

    telemetry_batteries::reexports::metrics::counter!(
        "message_bridge.request_consumed",
        "client_name" => client_name
    )
    .increment(1);

    Ok(Json(RequestResponse {
        iv: payload.iv,
        payload: payload.payload,
    }))
}
