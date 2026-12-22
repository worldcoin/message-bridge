# Message Bridge (previously Wallet Bridge)

The message bridge is a **dumb**, environment and client agnostic relay of arbitrary messages. It lets two parties share an arbitrary message where parties can gossip a 
symmetric key off-band.

The bridge is made so that it cannot eavesdrop on any messages. The bridge expects only ciphertext. **All clients MUST encrypt all payloads before submitting to the bridge.**.

- **Importantly** this bridge is completely agnostic to any client or environment, it simply relays messages, hence it implements no logic or opinions related to client handling.
- All messages received by this bridge are temporarily held for delivery, but are automatically purged after a period of time. This service has and SHOULD NOT have _persisting_ storage.

## Use Case: World ID Protocol

The bridge is currently used in the [World ID Protocol](https://github.com/worldcoin/world-id-protocol). The most used path is for RPs to request proofs from users (to their Authenticators) and for Authenticators to send back proofs.

### Example Flow

```mermaid
sequenceDiagram
IDKit ->> Bridge: POST /request
Bridge ->> IDKit: <id>
IDKit ->> Bridge: Poll for updates GET /response/:id
Authenticator ->> Bridge: GET /request/:id
Bridge ->> Authenticator: <request>
Authenticator ->> Bridge: PUT /response/:id
IDKit ->> Bridge: Poll for updates GET /response/:id
Bridge ->> IDKit: <response>
```

### Endpoints

- `POST /request`: Called by IDKit. Initializes a proof verification request.
- `GET /request/:id`: Called by Authenticator. Used to fetch the proof verification request. One time use.
- `HEAD /request/:id`: Existence check for a request. `200` if present, `404` otherwise.
- `PUT /response/:id`: Called by Authenticator. Used to send the proof back to the application.
- `GET /response/:id`: Called by IDKit. Continuous pulling to fetch the status of the request and the response if available. Response can only be retrieved once.
- `HEAD /response/:id`: Existence check for a request's status. `200` if present, `404` otherwise.
- `PUT /request/:id`: Staging only (`ENVIRONMENT == "staging"`). Idempotent request upsert.

Request bodies are limited to 5 MiB. `RESPONSE_BODY_LIMIT_BYTES` sets another limit for
`PUT /response/:id` only, between 5 MiB and 64 MiB; leave it unset to keep 5 MiB. A
deployment that relays full-size WIP-109 registration responses (about 20 MiB) needs
`RESPONSE_BODY_LIMIT_BYTES=23068672` (22 MiB), and every proxy in front of the bridge must
accept bodies of that size too. Stored responses live in Redis for the session TTL, so size
Redis for the limit before raising it.

High-level request and response lifecycle metrics are emitted through
[`telemetry-batteries`](https://github.com/worldcoin/telemetry-batteries). Set
`OTEL_METRICS_EXPORTER=statsd` to export them to StatsD; metrics are disabled by default.
`message_bridge.request_consumed`, `message_bridge.response_created`, and
`message_bridge.response_consumed` tag the funnel with the request reader's
`client_name` and `client_version`. The bridge prefers `client-name` and
`client-version` and can fall back to the leading `User-Agent` product and its
version. The User-Agent version is used only when it belongs to the chosen product
and can be a build number. Unavailable values are tagged `unknown`. Each bridge
process admits up to 512 distinct client name and version pairs and tags additional
pairs as `other` with version `unknown`. `message_bridge.request_created` counts all
requests because the reader is only known once the request is fetched.

## Moving to a new Redis

Set `REDIS_FALLBACK_URL` to the old Redis and `REDIS_URL` to the new one. New requests are created in `REDIS_URL` only; every later operation on a request id runs against whichever Redis holds its keys, so requests created before the move finish in the old Redis with the usual single-use guarantees. An id with any key left in the fallback cannot be reused, so `POST /request` with a client-supplied `request_id` also needs the fallback reachable.

When a request is missing from `REDIS_URL` and the fallback lookup fails or takes longer than one second, the bridge answers `500`, not `404`. A fallback that cannot be reached at startup does not stop the bridge, which keeps reconnecting; one that keeps rejecting the connection for 10 seconds, such as with bad credentials or while loading its data, stops startup. A bridge whose fallback starts rejecting authentication later keeps failing fallback lookups after access is restored, until it restarts. Unset `REDIS_FALLBACK_URL` to run without a fallback.

Order the rollout so that no bridge serving traffic reads only one Redis while another bridge writes to the other:

1. Run every bridge with `REDIS_URL` set to the old Redis and `REDIS_FALLBACK_URL` set to the new one.
2. Swap the two values. During the rolling deploy each bridge reads both, so it finds every request wherever it was created. Two `POST /request` calls with the same client-supplied `request_id`, made concurrently to bridges on either side of the swap, never both succeed; both may answer `409`. Concurrent staging `PUT /request` upserts of one id on either side can still store it twice.
3. Once no bridge writes to the old Redis, wait `3 * EXPIRE_AFTER_SECONDS` (45 minutes),
   so a request created just before the cutover can wait for retrieval, processing, and
   response delivery, before unsetting `REDIS_FALLBACK_URL`.

If the old bridges cannot reach the new Redis, step 1 is impossible: move traffic from the old bridges to the new ones in one switch instead, since an old bridge answers `404` for requests created in the new Redis and does not see them when checking a client-supplied `request_id`. Let requests already in flight on the old bridges finish before the new ones take traffic.

`message_bridge.redis_fallback` counts fallback lookups by `route` and `result` (`hit`, `miss`, `error`). Hits and errors both staying at zero after step 3's wait confirm the fallback is drained; a fallback that cannot be reached records no hits. Leave `REDIS_FALLBACK_URL` unset in normal operation.

## Local Development

An easy way to run is using a Dockerized Redis:

```
docker run -d -p 6379:6379 redis
```

When building the Dockerfile locally remember to specify the `--platform=linux/amd64` flag.

## Testing

Integration tests build the bridge in-process and drive it directly, so the only external dependency is Redis (override its location with `REDIS_URL`):

```bash
docker-compose -f docker-compose.test.yml up -d
cargo test
```
