use std::{
    collections::HashSet,
    sync::{LazyLock, Mutex},
};

use axum::http::{header::USER_AGENT, HeaderMap};
use redis::{aio::ConnectionManager, AsyncCommands};

use crate::utils::EXPIRE_AFTER_SECONDS;

const UNKNOWN: &str = "unknown";
const MAX_LABEL_BYTES: usize = 64;
const MAX_CLIENT_SERIES: usize = 512;
static CLIENT_SERIES: LazyLock<Mutex<HashSet<Client>>> = LazyLock::new(Mutex::default);

#[derive(Clone, Eq, Hash, PartialEq)]
pub(super) struct Client {
    pub(super) name: String,
    pub(super) version: String,
}

impl Client {
    pub(super) fn from_headers(headers: &HeaderMap) -> Self {
        let client = Self::parse(headers);
        if client.name == UNKNOWN {
            return client;
        }

        // Admit the labels once so downstream stages keep the same cohort across processes.
        let mut series = CLIENT_SERIES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        client.admit(&mut series)
    }

    fn admit(self, series: &mut HashSet<Self>) -> Self {
        if !series.contains(&self) {
            if series.len() >= MAX_CLIENT_SERIES {
                return Self::from_stored(Some("other"), None);
            }
            series.insert(self.clone());
        }
        self
    }

    fn parse(headers: &HeaderMap) -> Self {
        let header = |name| headers.get(name)?.to_str().ok();
        let product = header(USER_AGENT.as_str())
            .and_then(|agent| agent.split_ascii_whitespace().next())
            .unwrap_or_default();
        let (product_name, product_version) = product.split_once('/').unwrap_or((product, ""));
        if let Some(name) = header("client-name").and_then(label) {
            let version = header("client-version")
                .and_then(version_label)
                .or_else(|| {
                    product_name
                        .eq_ignore_ascii_case(name)
                        .then_some(product_version)
                });
            return Self::from_stored(Some(name), version);
        }

        Self::from_stored(Some(product_name), Some(product_version))
    }

    pub(super) fn from_stored(name: Option<&str>, version: Option<&str>) -> Self {
        let name = name.and_then(label).unwrap_or(UNKNOWN);
        let version = if name.eq_ignore_ascii_case(UNKNOWN) {
            None
        } else {
            version.and_then(version_label)
        };
        Self {
            name: name.to_ascii_lowercase(),
            version: version.unwrap_or(UNKNOWN).to_ascii_lowercase(),
        }
    }

    pub(super) fn key(request_id: &str) -> String {
        format!("client_name:{request_id}")
    }

    pub(super) async fn store(&self, redis: &mut ConnectionManager, request_id: &str) {
        let product = if self.version == UNKNOWN {
            self.name.clone()
        } else {
            format!("{}/{}", self.name, self.version)
        };
        if redis
            .set_ex::<_, _, ()>(Self::key(request_id), product, EXPIRE_AFTER_SECONDS)
            .await
            .is_err()
        {
            tracing::warn!("Failed to store the request reader's metric labels");
        }
    }

    pub(super) async fn load(redis: &mut ConnectionManager, request_id: &str) -> Self {
        let product: Option<String> = redis.get(Self::key(request_id)).await.unwrap_or_default();
        let product = product.as_deref().unwrap_or_default();
        // Older bridge versions store just the name under this key.
        let (name, version) = product.split_once('/').unwrap_or((product, ""));
        Self::from_stored(Some(name), Some(version))
    }

    pub(super) fn count(self, metric: &'static str) {
        telemetry_batteries::reexports::metrics::counter!(
            metric,
            "client_name" => self.name,
            "client_version" => self.version
        )
        .increment(1);
    }
}

fn label(value: &str) -> Option<&str> {
    let value = value.trim();
    let bytes = value.as_bytes();
    (bytes.len() <= MAX_LABEL_BYTES
        && bytes.first().is_some_and(u8::is_ascii_alphanumeric)
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_' | b'+')))
    .then_some(value)
}

fn version_label(value: &str) -> Option<&str> {
    label(value).filter(|version| {
        version
            .strip_prefix(['v', 'V'])
            .unwrap_or(version)
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_digit)
    })
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

    #[test]
    fn parses_the_leading_product_and_ignores_runtime_details() {
        let mut headers = HeaderMap::new();
        headers.insert(
            USER_AGENT,
            HeaderValue::from_static("ExampleApp/417 CFNetwork/1 Darwin/2 (extra details)"),
        );
        let client = Client::parse(&headers);
        assert_eq!(client.name, "exampleapp");
        assert_eq!(client.version, "417");
    }

    #[test]
    fn uses_declared_release_without_mixing_products() {
        let mut headers = HeaderMap::new();
        headers.insert(USER_AGENT, HeaderValue::from_static("http-library/4.12.0"));
        headers.insert("client-name", HeaderValue::from_static("New-Client"));
        assert_eq!(Client::parse(&headers).version, UNKNOWN);

        headers.insert(
            "client-version",
            HeaderValue::from_static("2.3.4-rc.1+test"),
        );
        let client = Client::parse(&headers);
        assert_eq!(client.name, "new-client");
        assert_eq!(client.version, "2.3.4-rc.1+test");

        headers.remove("client-version");
        headers.insert(USER_AGENT, HeaderValue::from_static("new-client/V2.3.4"));
        assert_eq!(Client::parse(&headers).version, "v2.3.4");
    }

    #[test]
    fn omits_missing_or_malformed_labels() {
        let mut headers = HeaderMap::new();
        assert_eq!(Client::parse(&headers).name, UNKNOWN);
        headers.insert(USER_AGENT, HeaderValue::from_static("example/1.0|invalid"));
        let client = Client::parse(&headers);
        assert_eq!(client.name, "example");
        assert_eq!(client.version, UNKNOWN);
        assert!(label(&"a".repeat(MAX_LABEL_BYTES + 1)).is_none());
    }

    #[test]
    fn caps_new_metric_series_and_keeps_existing_labels() {
        let mut series = (0..MAX_CLIENT_SERIES)
            .map(|version| Client::from_stored(Some("example"), Some(&version.to_string())))
            .collect();
        let existing = Client::from_stored(Some("example"), Some("1"));
        assert_eq!(existing.admit(&mut series).version, "1");

        let extra = Client::from_stored(Some("another-product"), Some("1"));
        let overflow = extra.admit(&mut series);
        assert_eq!(overflow.name, "other");
        assert_eq!(overflow.version, UNKNOWN);
        assert_eq!(series.len(), MAX_CLIENT_SERIES);
    }
}
