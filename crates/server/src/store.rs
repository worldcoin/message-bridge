//! The Redis instances the bridge reads and writes.
//!
//! New requests are always created in the primary. An optional fallback holds requests
//! created before a move to a new Redis: every later operation on a request id runs
//! against whichever instance holds its keys, so in-flight requests finish where they
//! started and keep their single-use guarantees. Once no request lives in the fallback
//! (every key has expired), the fallback can be removed.

use std::time::Duration;

use axum::http::StatusCode;
use redis::{aio::ConnectionManager, AsyncCommands};

const FALLBACK_METRIC: &str = "message_bridge.redis_fallback";

/// Upper bound on one fallback lookup, reconnect attempts included.
const FALLBACK_LOOKUP_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Clone)]
pub struct Stores {
    primary: ConnectionManager,
    fallback: Option<ConnectionManager>,
}

/// A single Redis, with no fallback.
impl From<ConnectionManager> for Stores {
    fn from(primary: ConnectionManager) -> Self {
        Self::new(primary, None)
    }
}

impl Stores {
    #[must_use]
    pub const fn new(primary: ConnectionManager, fallback: Option<ConnectionManager>) -> Self {
        Self { primary, fallback }
    }

    #[must_use]
    pub const fn has_fallback(&self) -> bool {
        self.fallback.is_some()
    }

    /// The instance new requests are created in.
    #[must_use]
    pub fn primary(&self) -> ConnectionManager {
        self.primary.clone()
    }

    /// The instance holding any of `keys`, checked in the primary first.
    ///
    /// Returns the primary when neither instance holds them, so callers report a missing
    /// request exactly as they would without a fallback.
    ///
    /// # Errors
    ///
    /// Returns [`StatusCode::INTERNAL_SERVER_ERROR`] if the primary cannot be queried, or
    /// if the keys are missing from the primary and the fallback cannot be queried.
    pub async fn locate(
        &self,
        route: &'static str,
        keys: &[String],
    ) -> Result<ConnectionManager, StatusCode> {
        if self.fallback.is_none() {
            return Ok(self.primary());
        }
        Ok(self
            .find(route, keys)
            .await?
            .unwrap_or_else(|| self.primary()))
    }

    /// Whether either instance holds any of `keys`.
    ///
    /// # Errors
    ///
    /// As for [`Self::locate`].
    pub async fn contains(&self, route: &'static str, keys: &[String]) -> Result<bool, StatusCode> {
        Ok(self.find(route, keys).await?.is_some())
    }

    /// Whether any of `keys` exists in the fallback. Always `false` without one.
    ///
    /// # Errors
    ///
    /// Returns [`StatusCode::INTERNAL_SERVER_ERROR`] if the fallback cannot be queried.
    pub async fn exists_in_fallback(
        &self,
        route: &'static str,
        keys: &[String],
    ) -> Result<bool, StatusCode> {
        match &self.fallback {
            Some(fallback) => fallback_exists(fallback, route, keys).await,
            None => Ok(false),
        }
    }

    async fn find(
        &self,
        route: &'static str,
        keys: &[String],
    ) -> Result<Option<ConnectionManager>, StatusCode> {
        let in_primary = exists(&mut self.primary(), keys).await.map_err(|e| {
            tracing::error!(
                store = "primary",
                route,
                "Redis error while locating request: {e}"
            );
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
        if in_primary {
            return Ok(Some(self.primary()));
        }

        match &self.fallback {
            Some(fallback) if fallback_exists(fallback, route, keys).await? => {
                Ok(Some(fallback.clone()))
            }
            _ => Ok(None),
        }
    }
}

async fn fallback_exists(
    fallback: &ConnectionManager,
    route: &'static str,
    keys: &[String],
) -> Result<bool, StatusCode> {
    let result = tokio::time::timeout(FALLBACK_LOOKUP_TIMEOUT, exists(&mut fallback.clone(), keys))
        .await
        .map_err(|_| "timed out".to_owned())
        .and_then(|result| result.map_err(|e| e.to_string()));

    let (outcome, response) = match result {
        Ok(true) => ("hit", Ok(true)),
        Ok(false) => ("miss", Ok(false)),
        Err(error) => {
            tracing::error!(
                store = "fallback",
                route,
                "Redis error while locating request: {error}"
            );
            ("error", Err(StatusCode::INTERNAL_SERVER_ERROR))
        }
    };
    telemetry_batteries::reexports::metrics::counter!(
        FALLBACK_METRIC,
        "route" => route,
        "result" => outcome
    )
    .increment(1);
    response
}

async fn exists(redis: &mut ConnectionManager, keys: &[String]) -> redis::RedisResult<bool> {
    let count: u64 = redis.exists(keys).await?;
    Ok(count > 0)
}
