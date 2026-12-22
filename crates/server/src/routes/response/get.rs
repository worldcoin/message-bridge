use std::str::FromStr;

use axum::{extract::Path, http::StatusCode, Extension};
use axum_jsonschema::Json;
use redis::AsyncCommands;
use schemars::JsonSchema;

use crate::{
    routes::client_name,
    store::Stores,
    utils::{
        handle_redis_error, validate_request_id, RequestPayload, RequestStatus, REQ_STATUS_PREFIX,
    },
};

use super::{StoredResponse, RES_PREFIX};

#[derive(Debug, serde::Deserialize, serde::Serialize, JsonSchema)]
pub(super) struct Response {
    status: RequestStatus,
    response: Option<RequestPayload>,
}

#[tracing::instrument(
    parent = None,
    name = "message_bridge.response.consume",
    skip_all,
    fields(http.route = "/response/:request_id")
)]
pub(super) async fn handler(
    Path(request_id): Path<String>,
    Extension(stores): Extension<Stores>,
) -> Result<Json<Response>, StatusCode> {
    let request_id = request_id.to_lowercase();
    validate_request_id(&request_id)?;
    let mut redis = stores
        .locate(
            "response.get",
            &[
                format!("{REQ_STATUS_PREFIX}{request_id}"),
                format!("{RES_PREFIX}{request_id}"),
            ],
        )
        .await?;

    let mut pipe = redis::pipe();
    pipe.atomic()
        .get(format!("{REQ_STATUS_PREFIX}{request_id}"))
        .get_del(format!("{RES_PREFIX}{request_id}"));
    let (status, value): (Option<String>, Option<Vec<u8>>) = pipe
        .query_async(&mut redis)
        .await
        .map_err(handle_redis_error)?;

    if let Some(value) = value {
        let response: StoredResponse =
            serde_json::from_slice(&value).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let client_name_key = client_name::key(&request_id);
        let response_label = if response.client_name.is_some() {
            response.client_name
        } else {
            redis.get(&client_name_key).await.unwrap_or_default()
        };
        let client_name = client_name::from_stored(response_label.as_deref());

        // PUT normally removes the status after storing the response. Retry cleanup here
        // for the partial-write case without failing one-time response delivery.
        if redis
            .del::<_, ()>(&[format!("{REQ_STATUS_PREFIX}{request_id}"), client_name_key])
            .await
            .is_err()
        {
            tracing::warn!(
                outcome = "request_status_cleanup_failed",
                operation = "response_handoff",
                "Failed to clean up request status"
            );
        }

        telemetry_batteries::reexports::metrics::counter!(
            "message_bridge.response_consumed",
            "client_name" => client_name
        )
        .increment(1);

        return Ok(Json(Response {
            response: Some(response.payload),
            status: RequestStatus::Completed,
        }));
    }

    let status = status.ok_or(StatusCode::NOT_FOUND)?;
    let status = RequestStatus::from_str(&status).map_err(|error| {
        tracing::error!("Failed to parse status: {error}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    Ok(Json(Response {
        status,
        response: None,
    }))
}
