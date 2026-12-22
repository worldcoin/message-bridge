use std::str::FromStr;

use axum::{extract::Path, http::StatusCode, Extension};
use axum_jsonschema::Json;
use redis::AsyncCommands;
use schemars::JsonSchema;

use crate::{
    routes::client::Client,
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

        let client = if response.client_name.is_some() {
            Client::from_stored(
                response.client_name.as_deref(),
                response.client_version.as_deref(),
            )
        } else {
            Client::load(&mut redis, &request_id).await
        };

        // PUT normally removes the status after storing the response. Retry cleanup here
        // for the partial-write case without failing one-time response delivery.
        if redis
            .del::<_, ()>(&[
                format!("{REQ_STATUS_PREFIX}{request_id}"),
                Client::key(&request_id),
            ])
            .await
            .is_err()
        {
            tracing::warn!(
                outcome = "request_status_cleanup_failed",
                operation = "response_handoff",
                "Failed to clean up request status"
            );
        }

        client.count("message_bridge.response_consumed");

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
