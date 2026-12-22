use axum::http::HeaderMap;

// Retain the existing metric labels and bound cardinality for this caller-supplied header.
const CLIENT_NAMES: [&str; 6] = [
    "ios",
    "android",
    "ios-id",
    "android-id",
    "ios-money",
    "android-money",
];

pub(super) fn key(request_id: &str) -> String {
    format!("client_name:{request_id}")
}

pub(super) fn from_headers(headers: &HeaderMap) -> &'static str {
    let Some(value) = headers.get("client-name") else {
        return "unknown";
    };
    label(value.to_str().unwrap_or_default())
}

pub(super) fn from_stored(value: Option<&str>) -> &'static str {
    match value {
        None | Some("unknown") => "unknown",
        Some(value) => label(value),
    }
}

fn label(value: &str) -> &'static str {
    CLIENT_NAMES
        .into_iter()
        .find(|&name| value == name)
        .unwrap_or("invalid")
}

#[cfg(test)]
mod tests {
    use axum::http::{header::USER_AGENT, HeaderValue};

    use super::*;

    #[test]
    fn tags_use_only_known_client_names() {
        let mut headers = HeaderMap::new();
        headers.insert(USER_AGENT, HeaderValue::from_static("ios-id/1.0"));
        assert_eq!(from_headers(&headers), "unknown");

        headers.insert("client-name", HeaderValue::from_static("android-money"));
        assert_eq!(from_headers(&headers), "android-money");

        headers.insert("client-name", HeaderValue::from_static("android-money/1.0"));
        assert_eq!(from_headers(&headers), "invalid");
        assert_eq!(from_stored(Some("unknown")), "unknown");
        assert_eq!(from_stored(Some("android-money/1.0")), "invalid");
    }
}
