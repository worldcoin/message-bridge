use axum::{extract::Path, http::StatusCode, Extension};

use crate::{
    store::Stores,
    utils::{validate_request_id, REQ_STATUS_PREFIX},
};

pub(super) async fn handler(
    Path(request_id): Path<String>,
    Extension(stores): Extension<Stores>,
) -> StatusCode {
    let request_id = request_id.to_lowercase();
    if validate_request_id(&request_id).is_err() {
        return StatusCode::BAD_REQUEST;
    }
    let key = format!("{REQ_STATUS_PREFIX}{request_id}");
    let Ok(exists) = stores
        .contains("response.head", std::slice::from_ref(&key))
        .await
    else {
        return StatusCode::INTERNAL_SERVER_ERROR;
    };

    if exists {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    }
}
