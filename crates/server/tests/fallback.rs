//! A bridge with a fallback Redis serves requests created in the fallback and creates
//! new requests only in its primary.
//!
//! Each test plays a move from an "old" Redis (logical database 1) to a "new" one (the
//! default database): `old_bridge` only knows the old Redis, `new_bridge` writes to the
//! new one and falls back to the old one.

use std::time::{Duration, Instant};

use redis::{
    aio::{ConnectionManager, ConnectionManagerConfig},
    AsyncCommands,
};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use uuid::Uuid;

mod common;

struct Cutover {
    old: ConnectionManager,
    new: ConnectionManager,
    old_bridge: axum::Router,
    new_bridge: axum::Router,
}

async fn cutover() -> Cutover {
    let old = common::fallback_redis_connection().await;
    let new = common::redis_connection().await;
    Cutover {
        old_bridge: common::test_app_with_stores(old.clone(), None),
        new_bridge: common::test_app_with_stores(new.clone(), Some(old.clone())),
        old,
        new,
    }
}

async fn create_request(bridge: &axum::Router) -> String {
    let (status, body) = common::post(
        bridge,
        "/request",
        &json!({ "iv": "request_iv", "payload": "request_payload" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let body: Value = serde_json::from_str(&body).expect("POST /request returns JSON");
    body["request_id"]
        .as_str()
        .expect("POST /request returns a request_id")
        .to_owned()
}

async fn put_response(bridge: &axum::Router, request_id: &str) -> u16 {
    common::put(
        bridge,
        &format!("/response/{request_id}"),
        &json!({ "iv": "response_iv", "payload": "response_payload" }),
    )
    .await
    .0
}

async fn session_keys(redis: &mut ConnectionManager, request_id: &str) -> u64 {
    redis
        .exists(&[
            format!("req:{request_id}"),
            format!("req:status:{request_id}"),
            format!("res:{request_id}"),
            format!("req:claim:{request_id}"),
        ])
        .await
        .expect("count session keys")
}

async fn correlation_keys(redis: &mut ConnectionManager, request_id: &str) -> u64 {
    redis
        .exists(&[
            format!("flow:{request_id}"),
            format!("supports_flow_telemetry:{request_id}"),
            format!("client_name:{request_id}"),
        ])
        .await
        .expect("count correlation keys")
}

#[tokio::test]
async fn request_created_in_fallback_completes_through_new_bridge() {
    let mut c = cutover().await;
    let request_id = create_request(&c.old_bridge).await;

    let request_route = format!("/request/{request_id}");
    let response_route = format!("/response/{request_id}");

    assert_eq!(common::head(&c.new_bridge, &request_route).await, 200);
    assert_eq!(common::head(&c.new_bridge, &response_route).await, 200);

    let (status, body) = common::get(&c.new_bridge, &request_route).await;
    assert_eq!(status, 200);
    let body: Value = serde_json::from_str(&body).expect("GET /request returns JSON");
    assert_eq!(body["payload"], "request_payload");
    assert_eq!(correlation_keys(&mut c.old, &request_id).await, 3);
    assert_eq!(correlation_keys(&mut c.new, &request_id).await, 0);

    // Single use holds across both stores.
    assert_eq!(common::get(&c.new_bridge, &request_route).await.0, 404);
    assert_eq!(common::get(&c.old_bridge, &request_route).await.0, 404);

    let (status, body) = common::get(&c.new_bridge, &response_route).await;
    assert_eq!(status, 200);
    assert_eq!(
        serde_json::from_str::<Value>(&body).expect("JSON")["status"],
        "retrieved"
    );

    assert_eq!(put_response(&c.new_bridge, &request_id).await, 201);
    assert_eq!(session_keys(&mut c.new, &request_id).await, 0);

    let (status, body) = common::get(&c.new_bridge, &response_route).await;
    assert_eq!(status, 200);
    let body: Value = serde_json::from_str(&body).expect("GET /response returns JSON");
    assert_eq!(body["status"], "completed");
    assert_eq!(body["response"]["payload"], "response_payload");

    assert_eq!(common::get(&c.new_bridge, &response_route).await.0, 404);
    assert_eq!(common::get(&c.old_bridge, &response_route).await.0, 404);
    assert_eq!(session_keys(&mut c.old, &request_id).await, 0);
    assert_eq!(correlation_keys(&mut c.old, &request_id).await, 0);
}

#[tokio::test]
async fn response_put_through_new_bridge_reaches_old_bridge() {
    let mut c = cutover().await;
    let request_id = create_request(&c.old_bridge).await;
    let response_route = format!("/response/{request_id}");

    assert_eq!(put_response(&c.new_bridge, &request_id).await, 201);
    assert_eq!(session_keys(&mut c.new, &request_id).await, 0);

    let (status, body) = common::get(&c.old_bridge, &response_route).await;
    assert_eq!(status, 200);
    let body: Value = serde_json::from_str(&body).expect("GET /response returns JSON");
    assert_eq!(body["response"]["payload"], "response_payload");
}

#[tokio::test]
async fn bridges_mid_swap_find_requests_created_by_each_other() {
    // While the two URLs are swapped, bridges on either side of the swap serve together.
    let mut c = cutover().await;
    let before_swap = common::test_app_with_stores(c.old.clone(), Some(c.new.clone()));

    let from_new = create_request(&c.new_bridge).await;
    let from_old = create_request(&before_swap).await;
    assert_eq!(session_keys(&mut c.new, &from_new).await, 2);
    assert_eq!(session_keys(&mut c.old, &from_old).await, 2);

    for (request_id, reader, writer) in [
        (&from_new, &before_swap, &c.new_bridge),
        (&from_old, &c.new_bridge, &before_swap),
    ] {
        let request_route = format!("/request/{request_id}");
        assert_eq!(common::get(reader, &request_route).await.0, 200);
        assert_eq!(common::get(writer, &request_route).await.0, 404);
        assert_eq!(put_response(writer, request_id).await, 201);

        let (status, body) = common::get(reader, &format!("/response/{request_id}")).await;
        assert_eq!(status, 200);
        let body: Value = serde_json::from_str(&body).expect("GET /response returns JSON");
        assert_eq!(body["response"]["payload"], "response_payload");
    }
}

#[tokio::test]
async fn concurrent_claims_mid_swap_never_both_succeed() {
    let mut c = cutover().await;
    let before_swap = common::test_app_with_stores(c.old.clone(), Some(c.new.clone()));

    for _ in 0..200 {
        let request_id = Uuid::new_v4().to_string();
        let body = json!({ "iv": "iv", "payload": "payload", "request_id": request_id });
        let route = format!("/request/{request_id}");
        // Readers know IDKit-derived ids in advance, so they may poll during creation.
        let (old_side, new_side, old_read, new_read) = tokio::join!(
            common::post(&before_swap, "/request", &body),
            common::post(&c.new_bridge, "/request", &body),
            common::get(&before_swap, &route),
            common::get(&c.new_bridge, &route),
        );
        let created = [old_side.0, new_side.0]
            .iter()
            .filter(|&&status| status == 200)
            .count();
        assert!(created <= 1, "{old_side:?} {new_side:?}");
        let read = [old_read.0, new_read.0]
            .iter()
            .filter(|&&status| status == 200)
            .count();
        assert!(read <= created, "{old_read:?} {new_read:?}");

        let stored = session_keys(&mut c.old, &request_id).await
            + session_keys(&mut c.new, &request_id).await;
        if created == 0 {
            assert_eq!(stored, 0);
        }
    }
}

#[tokio::test]
async fn new_bridge_creates_requests_in_primary_only() {
    let mut c = cutover().await;
    let request_id = create_request(&c.new_bridge).await;

    assert_eq!(session_keys(&mut c.old, &request_id).await, 0);
    assert_eq!(session_keys(&mut c.new, &request_id).await, 2);

    assert_eq!(
        common::get(&c.new_bridge, &format!("/request/{request_id}"))
            .await
            .0,
        200
    );
    assert_eq!(put_response(&c.new_bridge, &request_id).await, 201);
    assert_eq!(session_keys(&mut c.old, &request_id).await, 0);
}

#[tokio::test]
async fn client_supplied_id_pending_in_fallback_conflicts() {
    let mut c = cutover().await;
    let request_id = Uuid::new_v4().to_string();
    let body = json!({ "iv": "iv", "payload": "payload", "request_id": request_id });

    assert_eq!(common::post(&c.old_bridge, "/request", &body).await.0, 200);
    assert_eq!(common::post(&c.new_bridge, "/request", &body).await.0, 409);
    assert_eq!(session_keys(&mut c.new, &request_id).await, 0);

    // A consumed request still has a status, then a response, in the fallback.
    let request_route = format!("/request/{request_id}");
    assert_eq!(common::get(&c.old_bridge, &request_route).await.0, 200);
    assert_eq!(common::post(&c.new_bridge, "/request", &body).await.0, 409);

    assert_eq!(put_response(&c.old_bridge, &request_id).await, 201);
    assert_eq!(common::post(&c.new_bridge, "/request", &body).await.0, 409);

    let (status, body) = common::get(&c.new_bridge, &format!("/response/{request_id}")).await;
    assert_eq!(status, 200);
    let body: Value = serde_json::from_str(&body).expect("GET /response returns JSON");
    assert_eq!(body["response"]["payload"], "response_payload");
}

#[tokio::test]
async fn staging_upsert_writes_where_the_session_lives() {
    // `PUT /request/:id` exists only in staging; see `test_put_request_is_staging_only`.
    if !std::env::var("ENVIRONMENT").is_ok_and(|value| value.trim().eq_ignore_ascii_case("staging"))
    {
        return;
    }
    let mut c = cutover().await;
    let request_id = create_request(&c.old_bridge).await;
    let upsert = json!({ "iv": "upsert_iv", "payload": "upsert_payload" });

    // A POST reserving the same id in the new Redis must not draw the upsert there.
    let claim = format!("req:claim:{request_id}");
    let () = c.new.set_ex(&claim, 1, 10).await.expect("reserve id");

    let route = format!("/request/{request_id}");
    assert_eq!(common::put(&c.new_bridge, &route, &upsert).await.0, 201);
    let () = c.new.del(&claim).await.expect("release id");
    assert_eq!(session_keys(&mut c.new, &request_id).await, 0);

    let (status, body) = common::get(&c.old_bridge, &route).await;
    assert_eq!(status, 200);
    let body: Value = serde_json::from_str(&body).expect("GET /request returns JSON");
    assert_eq!(body["payload"], "upsert_payload");
    assert_eq!(common::get(&c.new_bridge, &route).await.0, 404);

    let fresh = Uuid::new_v4().to_string();
    assert_eq!(
        common::put(&c.new_bridge, &format!("/request/{fresh}"), &upsert)
            .await
            .0,
        201
    );
    assert_eq!(session_keys(&mut c.old, &fresh).await, 0);
    assert_eq!(session_keys(&mut c.new, &fresh).await, 2);
}

#[tokio::test]
async fn unknown_request_is_not_found_in_either_store() {
    let c = cutover().await;
    let request_id = Uuid::new_v4().to_string();

    assert_eq!(
        common::get(&c.new_bridge, &format!("/request/{request_id}"))
            .await
            .0,
        404
    );
    assert_eq!(
        common::get(&c.new_bridge, &format!("/response/{request_id}"))
            .await
            .0,
        404
    );
    assert_eq!(put_response(&c.new_bridge, &request_id).await, 400);
}

#[tokio::test]
async fn unreachable_fallback_fails_only_requests_missing_from_primary() {
    let client = redis::Client::open("redis://127.0.0.1:1").expect("valid URL");
    let config = ConnectionManagerConfig::new()
        .set_connection_timeout(Some(Duration::from_millis(200)))
        .set_number_of_retries(0);
    let unreachable =
        ConnectionManager::new_lazy_with_config(client, config).expect("lazy connection");
    let bridge = common::test_app_with_stores(common::redis_connection().await, Some(unreachable));

    let request_id = create_request(&bridge).await;
    assert_eq!(
        common::get(&bridge, &format!("/request/{request_id}"))
            .await
            .0,
        200
    );
    assert_eq!(put_response(&bridge, &request_id).await, 201);
    assert_eq!(
        common::get(&bridge, &format!("/response/{request_id}"))
            .await
            .0,
        200
    );

    // Not finding a request is only an answer when every store could be asked.
    let missing = Uuid::new_v4().to_string();
    assert_eq!(
        common::get(&bridge, &format!("/request/{missing}")).await.0,
        500
    );
    assert_eq!(
        common::head(&bridge, &format!("/request/{missing}")).await,
        500
    );
    assert_eq!(
        common::get(&bridge, &format!("/response/{missing}"))
            .await
            .0,
        500
    );
    assert_eq!(
        common::head(&bridge, &format!("/response/{missing}")).await,
        500
    );
    assert_eq!(put_response(&bridge, &missing).await, 500);
    let body = json!({ "iv": "iv", "payload": "payload", "request_id": missing });
    assert_eq!(common::post(&bridge, "/request", &body).await.0, 500);
    assert_eq!(
        session_keys(&mut common::redis_connection().await, &missing).await,
        0
    );
}

#[tokio::test]
async fn dropped_post_blocks_its_id_only_briefly() {
    let (bridge, silent) = bridge_with_hung_fallback().await;
    let request_id = Uuid::new_v4().to_string();
    let body = json!({ "iv": "iv", "payload": "payload", "request_id": request_id });

    // The client gives up while the bridge waits on the fallback.
    let dropped = tokio::time::timeout(
        Duration::from_millis(200),
        common::post(&bridge, "/request", &body),
    )
    .await;
    assert!(dropped.is_err());

    let ttl: i64 = common::redis_connection()
        .await
        .ttl(format!("req:claim:{request_id}"))
        .await
        .expect("read claim TTL");
    assert!((1..=10).contains(&ttl), "claim TTL {ttl}");
    silent.abort();
}

/// A bridge whose fallback accepts connections and never answers, with the client's
/// default retry budget.
async fn bridge_with_hung_fallback() -> (axum::Router, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let silent = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    let client = redis::Client::open(format!("redis://{address}")).expect("valid URL");
    let hung = ConnectionManager::new_lazy_with_config(client, ConnectionManagerConfig::new())
        .expect("lazy connection");
    let bridge = common::test_app_with_stores(common::redis_connection().await, Some(hung));
    (bridge, silent)
}

#[tokio::test]
async fn hung_fallback_lookup_is_bounded() {
    let (bridge, silent) = bridge_with_hung_fallback().await;

    let started = Instant::now();
    let missing = Uuid::new_v4().to_string();
    assert_eq!(
        common::get(&bridge, &format!("/request/{missing}")).await.0,
        500
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    silent.abort();
}
