#![deny(clippy::all, clippy::pedantic, clippy::nursery)]

use dotenvy::dotenv;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use std::env;
use std::sync::Arc;
use std::time::Duration;

use message_bridge::analytics::Analytics;
use message_bridge::store::Stores;
use message_bridge::utils::AppOverrides;
use message_bridge::{DEFAULT_BODY_LIMIT, MAX_RESPONSE_BODY_LIMIT};

#[tokio::main]
async fn main() {
    dotenv().ok();

    // Telemetry also builds a Rustls HTTP client, so install the provider first.
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("Failed to install rustls ring crypto provider");

    let _telemetry_guard = telemetry_batteries::try_init().expect("Failed to initialize telemetry");

    tracing::info!("Starting message bridge...");

    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| {
        let host = env::var("REDIS_HOST").expect("REDIS_HOST required if REDIS_URL is not set.");
        let port = env::var("REDIS_PORT").expect("REDIS_PORT required if REDIS_URL is not set.");
        let username =
            env::var("REDIS_USERNAME").expect("REDIS_USERNAME required if REDIS_URL is not set.");
        let password =
            env::var("REDIS_PASSWORD").expect("REDIS_PASSWORD required if REDIS_URL is not set.");
        let use_tls = env::var("REDIS_USE_TLS").is_ok_and(|val| val.to_lowercase() == "true");

        format!(
            "{}://{username}:{password}@{host}:{port}",
            if use_tls { "rediss" } else { "redis" }
        )
    });

    tracing::info!("Attempting to connect to Redis...");

    let redis = build_redis_pool(redis_url)
        .await
        .map_err(|e| {
            tracing::error!("Redis connection failed: {}", e);
            e
        })
        .expect("Failed to connect to Redis");

    tracing::info!("✅ Connection to Redis established.");

    let fallback = match fallback_redis_client(env::var("REDIS_FALLBACK_URL")) {
        Some(client) => Some(connect_fallback_redis(client).await),
        None => None,
    };
    let app_overrides = Arc::new(load_app_overrides());
    let analytics = load_analytics(env::var("ANALYTICS_CALLBACK_URL")).map(Arc::new);

    let response_body_limit = load_response_body_limit(env::var("RESPONSE_BODY_LIMIT_BYTES"));

    message_bridge::server::start(
        Stores::new(redis, fallback),
        app_overrides,
        analytics,
        response_body_limit,
    )
    .await;
}

/// Reads the largest `PUT /response/:id` body from the `RESPONSE_BODY_LIMIT_BYTES` env var.
///
/// Unset ⇒ [`DEFAULT_BODY_LIMIT`]; clearing the variable and restarting restores it. A value
/// that is unparseable or outside [`DEFAULT_BODY_LIMIT`]..=[`MAX_RESPONSE_BODY_LIMIT`] is a
/// fatal startup error instead of a silent fallback to the default: a limit below the default
/// would break existing clients, and one above the maximum is most likely a units mistake.
fn load_response_body_limit(value: Result<String, env::VarError>) -> usize {
    let limit: usize = match value {
        Ok(limit) => limit
            .parse()
            .expect("RESPONSE_BODY_LIMIT_BYTES must be a number of bytes"),
        Err(env::VarError::NotPresent) => return DEFAULT_BODY_LIMIT,
        Err(error) => panic!("Failed to read RESPONSE_BODY_LIMIT_BYTES: {error}"),
    };
    assert!(
        (DEFAULT_BODY_LIMIT..=MAX_RESPONSE_BODY_LIMIT).contains(&limit),
        "RESPONSE_BODY_LIMIT_BYTES must be between {DEFAULT_BODY_LIMIT} and {MAX_RESPONSE_BODY_LIMIT}"
    );
    limit
}

/// Parse `REDIS_FALLBACK_URL`, the Redis being moved away from. Unset or empty disables it.
///
/// Errors never include the value, which carries the Redis password.
fn fallback_redis_client(value: Result<String, env::VarError>) -> Option<redis::Client> {
    let url = match value {
        Ok(url) if !url.trim().is_empty() => url,
        Ok(_) | Err(env::VarError::NotPresent) => return None,
        Err(env::VarError::NotUnicode(_)) => panic!("REDIS_FALLBACK_URL is not valid Unicode"),
    };
    let client = redis::Client::open(url)
        .unwrap_or_else(|_| panic!("REDIS_FALLBACK_URL must be a valid Redis URL"));
    Some(client)
}

/// Connect to the fallback Redis.
///
/// A fallback that cannot be reached does not stop startup: the bridge serves without it,
/// answering `500` for lookups that need it, and keeps reconnecting. Other connection
/// errors, such as bad credentials or a Redis still loading its data, are retried until
/// the startup deadline and then stop startup, because the connection would not recover
/// from them without a restart. Retries are bounded so lookups fail fast. Unset
/// `REDIS_FALLBACK_URL` to start without it.
async fn connect_fallback_redis(client: redis::Client) -> ConnectionManager {
    let config = ConnectionManagerConfig::new()
        .set_connection_timeout(Some(Duration::from_secs(1)))
        .set_number_of_retries(2)
        .set_max_delay(Duration::from_millis(500));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut refused = None;

    loop {
        let connected = tokio::time::timeout_at(
            deadline,
            ConnectionManager::new_with_config(client.clone(), config.clone()),
        )
        .await;
        match connected {
            Ok(Ok(fallback)) => {
                tracing::info!(
                    "Fallback Redis enabled: requests missing from REDIS_URL are served from it."
                );
                return fallback;
            }
            Ok(Err(e)) if e.is_io_error() => {
                tracing::error!(
                    kind = ?e.kind(),
                    "Fallback Redis unreachable at startup; lookups that need it fail until it connects."
                );
                break;
            }
            Ok(Err(e)) if tokio::time::Instant::now() >= deadline => {
                panic!("Failed to connect to the fallback Redis: {:?}", e.kind())
            }
            Ok(Err(e)) => {
                tracing::warn!(kind = ?e.kind(), "Fallback Redis refused the connection; retrying.");
                refused = Some(e.kind());
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(elapsed) => {
                if let Some(kind) = refused {
                    panic!("Failed to connect to the fallback Redis: {kind:?}");
                }
                tracing::error!(
                    "Fallback Redis connection {elapsed} at startup; lookups that need it fail until it connects."
                );
                break;
            }
        }
    }
    ConnectionManager::new_lazy_with_config(client, config)
        .expect("Failed to build the fallback Redis connection")
}

fn load_analytics(value: Result<String, env::VarError>) -> Option<Analytics> {
    let url = match value {
        Ok(url) => url,
        Err(env::VarError::NotPresent) => {
            tracing::info!("ANALYTICS_CALLBACK_URL not set; analytics callbacks disabled.");
            return None;
        }
        Err(error) => panic!("Failed to read ANALYTICS_CALLBACK_URL: {error}"),
    };
    let url = url
        .parse()
        .expect("ANALYTICS_CALLBACK_URL must be a valid URL");
    Some(Analytics::new(url).expect("Failed to build analytics client"))
}

/// Load the per-`app_id` URL override map from the `APP_URL_OVERRIDES` env var.
///
/// The value is a JSON object of `app_id → {app_clip_bundle_id?, verify_url?}`.
/// Unset or empty ⇒ the feature is off (empty map; the SDK keeps its built-in
/// defaults). This is the kill switch: clear the env var and restart.
///
/// Malformed JSON is a fatal startup error (panic) rather than a silently
/// empty map — a broken config must fail loudly at deploy time, not degrade
/// into "no overrides" that looks healthy. Parsed exactly once here; the
/// resulting map is shared read-only across all requests.
fn load_app_overrides() -> AppOverrides {
    let raw = match env::var("APP_URL_OVERRIDES") {
        Ok(s) if !s.trim().is_empty() => s,
        _ => {
            tracing::info!("APP_URL_OVERRIDES not set — app URL overrides disabled.");
            return AppOverrides::default();
        }
    };

    let overrides: AppOverrides = serde_json::from_str(&raw)
        .expect("APP_URL_OVERRIDES is set but is not valid JSON for app_id → override map");

    tracing::info!("Loaded {} app URL override(s).", overrides.len());
    overrides
}

async fn build_redis_pool(redis_url: String) -> redis::RedisResult<ConnectionManager> {
    let client = redis::Client::open(redis_url)?;

    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        ConnectionManager::new(client),
    )
    .await
    .map_err(|_| {
        redis::RedisError::from((
            redis::ErrorKind::Io,
            "Redis connection timeout after 30 seconds",
        ))
    })?
}

#[cfg(test)]
mod tests {
    use crate::{
        connect_fallback_redis, fallback_redis_client, load_analytics, load_response_body_limit,
    };
    use message_bridge::DEFAULT_BODY_LIMIT;
    use std::env::VarError;

    #[test]
    fn unset_response_body_limit_is_the_default() {
        assert_eq!(
            load_response_body_limit(Err(VarError::NotPresent)),
            DEFAULT_BODY_LIMIT
        );
    }

    #[test]
    fn configured_response_body_limit_is_used() {
        assert_eq!(
            load_response_body_limit(Ok("23068672".to_owned())),
            23_068_672
        );
    }

    #[test]
    #[should_panic(expected = "RESPONSE_BODY_LIMIT_BYTES must be between")]
    fn response_body_limit_below_the_default_fails_startup() {
        load_response_body_limit(Ok("0".to_owned()));
    }

    #[test]
    #[should_panic(expected = "RESPONSE_BODY_LIMIT_BYTES must be between")]
    fn response_body_limit_above_the_maximum_fails_startup() {
        load_response_body_limit(Ok("23068672000".to_owned()));
    }

    #[test]
    #[should_panic(expected = "RESPONSE_BODY_LIMIT_BYTES must be a number of bytes")]
    fn malformed_response_body_limit_fails_startup() {
        load_response_body_limit(Ok("22MiB".to_owned()));
    }

    #[test]
    fn unset_or_empty_fallback_url_disables_fallback() {
        assert!(fallback_redis_client(Err(VarError::NotPresent)).is_none());
        assert!(fallback_redis_client(Ok("  ".to_owned())).is_none());
    }

    #[test]
    fn fallback_url_enables_fallback() {
        assert!(fallback_redis_client(Ok("redis://127.0.0.1:6379".to_owned())).is_some());
    }

    #[test]
    #[should_panic(expected = "REDIS_FALLBACK_URL must be a valid Redis URL")]
    fn malformed_fallback_url_is_rejected() {
        fallback_redis_client(Ok("not-a-url".to_owned()));
    }

    #[tokio::test]
    async fn unreachable_fallback_does_not_stop_startup() {
        // Nothing listens on port 1.
        let client =
            fallback_redis_client(Ok("redis://127.0.0.1:1".to_owned())).expect("valid URL");
        let started = std::time::Instant::now();
        connect_fallback_redis(client).await;
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
    }

    #[tokio::test]
    async fn fallback_still_loading_at_startup_is_retried() {
        use redis::AsyncCommands;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // Answers LOADING for three seconds, longer than the client's own retries, then
        // forwards to the test Redis.
        let redis_address = std::env::var("REDIS_URL")
            .unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned())
            .trim_start_matches("redis://")
            .split('/')
            .next()
            .expect("REDIS_URL has an address")
            .to_owned();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let address = listener.local_addr().expect("address");
        let ready_at = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        let proxy = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let redis_address = redis_address.clone();
                tokio::spawn(async move {
                    if tokio::time::Instant::now() < ready_at {
                        let mut buffer = [0; 1024];
                        while let Ok(read @ 1..) = socket.read(&mut buffer).await {
                            // One error reply per pipelined command, each a RESP array.
                            let commands = buffer[..read]
                                .split(|&byte| byte == b'\n')
                                .filter(|line| line.first() == Some(&b'*'))
                                .count();
                            let reply = "-LOADING Redis is loading the dataset in memory\r\n"
                                .repeat(commands);
                            if socket.write_all(reply.as_bytes()).await.is_err() {
                                break;
                            }
                        }
                    } else if let Ok(mut redis) =
                        tokio::net::TcpStream::connect(redis_address).await
                    {
                        let _ = tokio::io::copy_bidirectional(&mut socket, &mut redis).await;
                    }
                });
            }
        });

        // RESP3 makes the client send HELLO while connecting, as AUTH does in production.
        let url = format!("redis://{address}/?protocol=resp3");
        let client = fallback_redis_client(Ok(url)).expect("valid URL");
        let mut fallback = connect_fallback_redis(client).await;
        let found: bool = fallback
            .exists("fallback-loading-probe")
            .await
            .expect("connected");
        assert!(!found);
        proxy.abort();
    }

    #[tokio::test]
    #[should_panic(expected = "Failed to connect to the fallback Redis")]
    async fn fallback_refusing_until_the_deadline_stops_startup() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let address = listener.local_addr().expect("address");
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buffer = [0; 1024];
                    while let Ok(read @ 1..) = socket.read(&mut buffer).await {
                        let commands = buffer[..read]
                            .split(|&byte| byte == b'\n')
                            .filter(|line| line.first() == Some(&b'*'))
                            .count();
                        let reply =
                            "-LOADING Redis is loading the dataset in memory\r\n".repeat(commands);
                        if socket.write_all(reply.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let url = format!("redis://{address}/?protocol=resp3");
        connect_fallback_redis(fallback_redis_client(Ok(url)).expect("valid URL")).await;
    }

    #[test]
    fn fallback_url_errors_do_not_include_the_value() {
        let value = "redis://user:secret@[bad";
        let panic = std::panic::catch_unwind(|| fallback_redis_client(Ok(value.to_owned())))
            .expect_err("malformed URL must be rejected");
        let message = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap_or_default();
        assert!(!message.contains("secret"), "{message}");

        let panic = std::panic::catch_unwind(|| {
            fallback_redis_client(Err(VarError::NotUnicode("secret".into())))
        })
        .expect_err("non-Unicode value must be rejected");
        let message = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap_or_default();
        assert!(!message.contains("secret"), "{message}");
    }

    #[test]
    fn unset_callback_disables_analytics() {
        assert!(load_analytics(Err(VarError::NotPresent)).is_none());
    }

    #[test]
    fn configured_callback_enables_analytics() {
        assert!(load_analytics(Ok("https://example.com/analytics".to_owned())).is_some());
    }

    #[test]
    #[should_panic(expected = "ANALYTICS_CALLBACK_URL must be a valid URL")]
    fn empty_callback_is_rejected() {
        load_analytics(Ok(String::new()));
    }

    #[test]
    #[should_panic(expected = "ANALYTICS_CALLBACK_URL must be a valid URL")]
    fn malformed_callback_is_rejected() {
        load_analytics(Ok("not-a-url".to_owned()));
    }

    #[test]
    #[should_panic(expected = "Failed to read ANALYTICS_CALLBACK_URL")]
    fn unreadable_callback_is_rejected() {
        load_analytics(Err(VarError::NotUnicode("invalid".into())));
    }
}
