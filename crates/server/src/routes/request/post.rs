use std::sync::Arc;

use axum::{http::StatusCode, Extension};
use axum_jsonschema::Json;
use redis::{aio::ConnectionManager, AsyncCommands, ExistenceCheck, SetExpiry, SetOptions};
use schemars::JsonSchema;
use uuid::Uuid;

use crate::{
    observability,
    store::Stores,
    utils::{
        handle_redis_error, validate_request_id, AppOverrides, RequestPayload, RequestStatus,
        EXPIRE_AFTER_SECONDS, REQ_STATUS_PREFIX,
    },
};

use super::{session_keys, CLAIM_EXPIRE_AFTER_SECONDS, CLAIM_PREFIX, REQ_PREFIX};

#[derive(Debug, serde::Deserialize, JsonSchema)]
pub(super) struct CreateRequestBody {
    /// The initialization vector for the encrypted payload (opaque to the bridge).
    iv: String,
    /// The encrypted payload (opaque to the bridge).
    payload: String,
    /// Optional client-supplied `request_id`. When present, the bridge stores
    /// the request under this key with NX semantics (409 on collision); when
    /// absent, the bridge generates a UUID v4. Lets the RP address requests by
    /// any opaque identifier they choose (e.g. an HKDF output) so the bridge
    /// stays a generic content-addressable single-use store rather than baking
    /// in any specific application's flow.
    ///
    /// **Entropy is the RP's responsibility.** The bridge enforces length
    /// bounds and a charset (see `validate_request_id`) but does not check
    /// cryptographic randomness. A predictable identifier lets a third party
    /// GETDEL the request before the legitimate consumer does — confidentiality
    /// still holds because the payload is encrypted, but the single-use
    /// guarantee is broken. RPs should use a high-entropy source (UUID v4,
    /// HKDF output, etc.). TODO: enforce a stronger guarantee at the protocol
    /// layer — e.g. a server-mixed nonce — once we have a clear story for it.
    #[serde(default)]
    request_id: Option<String>,
    /// Opt-in capability flag. The bridge only surfaces `app_overrides` in the
    /// response when the client explicitly advertises that it can parse it.
    ///
    /// Adding a field to the response is **not** safe for clients that reject
    /// unknown JSON keys (e.g. a strict `kotlinx.serialization` decoder), and
    /// those clients are already shipped — they can't be retroactively fixed.
    /// Since `POST /request` carries no platform/version, gate the field behind
    /// an explicit flag instead: clients that predate the feature omit it and
    /// get the lean `{request_id}` response, so a server-side override rollout
    /// can never break them. Updated SDKs send `true` to receive overrides.
    #[serde(default)]
    supports_app_overrides: bool,
}

#[derive(Debug, serde::Serialize, JsonSchema)]
pub(super) struct RequestCreatedPayload {
    /// The unique identifier for the request — the client-supplied value if
    /// one was provided, otherwise a server-generated UUID v4.
    request_id: String,
    /// Temporary workaround for the World ID app rollout: lets the server
    /// configure deeplink values and app-specific overrides. Only populated for
    /// clients that opt in via `supports_app_overrides`; omitted entirely
    /// otherwise (empty map) so unaware clients see the legacy `{request_id}`
    /// response shape.
    #[serde(skip_serializing_if = "AppOverrides::is_empty")]
    app_overrides: AppOverrides,
}

/// Create a new request. Optionally accepts a client-supplied `request_id`
/// with NX semantics; otherwise generates a UUID v4.
#[tracing::instrument(
    parent = None,
    name = "message_bridge.request.create",
    skip_all,
    fields(
        idkit_flow_id = tracing::field::Empty,
        http.route = "/request",
    )
)]
pub(super) async fn handler(
    Extension(stores): Extension<Stores>,
    Extension(app_overrides): Extension<Arc<AppOverrides>>,
    Json(body): Json<CreateRequestBody>,
) -> Result<Json<RequestCreatedPayload>, StatusCode> {
    let CreateRequestBody {
        iv,
        payload,
        request_id,
        supports_app_overrides,
    } = body;

    let (request_id, client_supplied) = match request_id {
        Some(id) => {
            let id = id.to_lowercase();
            validate_request_id(&id)?;
            (id, true)
        }
        None => (Uuid::new_v4().to_string(), false),
    };
    let mut redis = stores.primary();

    let payload = RequestPayload::new(iv, payload);
    let payload_bytes =
        serde_json::to_vec(&payload).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let claimed = client_supplied && stores.has_fallback();
    if claimed {
        claim_unless_taken_in_fallback(&stores, &mut redis, &request_id).await?;
    }
    let published = publish(&mut redis, &request_id, payload_bytes).await;
    if claimed {
        // The session's own keys now keep the id taken.
        release_claim(&mut redis, &request_id).await;
    }
    published?;

    if let Err(outcome) = observability::mint_and_store_idkit_flow_id(&mut redis, &request_id).await
    {
        tracing::warn!(outcome, "Failed to mint and store IDKit flow ID");
    }

    // supports_flow_telemetry/client_name are reported on GET /request/:id
    // instead — the RP calling POST has no way to know either.
    telemetry_batteries::reexports::metrics::counter!("message_bridge.request_created")
        .increment(1);

    Ok(Json(RequestCreatedPayload {
        request_id,
        app_overrides: select_response_overrides(supports_app_overrides, &app_overrides),
    }))
}

async fn publish(
    redis: &mut ConnectionManager,
    request_id: &str,
    payload_bytes: Vec<u8>,
) -> Result<(), StatusCode> {
    let options = SetOptions::default()
        .conditional_set(ExistenceCheck::NX)
        .with_expiration(SetExpiry::EX(EXPIRE_AFTER_SECONDS));

    let set_ok: Option<String> = redis
        .set_options(format!("{REQ_PREFIX}{request_id}"), payload_bytes, options)
        .await
        .map_err(handle_redis_error)?;

    if set_ok.is_none() {
        return Err(StatusCode::CONFLICT);
    }

    redis
        .set_ex::<_, _, ()>(
            format!("{REQ_STATUS_PREFIX}{request_id}"),
            RequestStatus::Initialized.to_string(),
            EXPIRE_AFTER_SECONDS,
        )
        .await
        .map_err(handle_redis_error)
}

/// Reserve a client-supplied `request_id` in the primary, unless a session in the
/// fallback already uses it, even one whose request was consumed.
///
/// The reservation comes before the check, and is a key `GET /request` cannot consume: a
/// bridge whose primary is this one's fallback reserves there first too, so of two bridges
/// creating one id at once, at least one sees the other's reservation.
async fn claim_unless_taken_in_fallback(
    stores: &Stores,
    redis: &mut ConnectionManager,
    request_id: &str,
) -> Result<(), StatusCode> {
    let options = SetOptions::default()
        .conditional_set(ExistenceCheck::NX)
        .with_expiration(SetExpiry::EX(CLAIM_EXPIRE_AFTER_SECONDS));
    let claimed: Option<String> = redis
        .set_options(format!("{CLAIM_PREFIX}{request_id}"), 1, options)
        .await
        .map_err(handle_redis_error)?;
    if claimed.is_none() {
        return Err(StatusCode::CONFLICT);
    }

    let [request, status, response] = session_keys(request_id);
    let claim = format!("{CLAIM_PREFIX}{request_id}");
    let taken = stores
        .exists_in_fallback("request.post", &[request, status, response, claim])
        .await;
    if matches!(taken, Ok(false)) {
        return Ok(());
    }
    release_claim(redis, request_id).await;
    Err(match taken {
        Err(status) => status,
        Ok(_) => StatusCode::CONFLICT,
    })
}

/// Only `POST /request` writes reservations, and only with NX, so the reservation being
/// released is always this request's own.
async fn release_claim(redis: &mut ConnectionManager, request_id: &str) {
    if let Err(e) = redis
        .del::<_, ()>(format!("{CLAIM_PREFIX}{request_id}"))
        .await
    {
        tracing::error!("Failed to release a request id reservation: {e}");
    }
}

/// Pick the overrides to echo back on `POST /request`: the configured map for
/// clients that opted in via `supports_app_overrides`, otherwise an empty map
/// (omitted from the response). Keeps the field invisible to clients that
/// predate the feature so a server-side override rollout can't break a strict,
/// unknown-key-rejecting JSON parser.
fn select_response_overrides(opted_in: bool, configured: &AppOverrides) -> AppOverrides {
    if opted_in {
        configured.clone()
    } else {
        AppOverrides::default()
    }
}
