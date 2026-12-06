use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

const MAX_EVENT_AGE_SECS: i64 = 7 * 86_400;
const MAX_FUTURE_SECS: i64 = 300;

/// Wire body of `POST /v1/events`.
#[derive(Deserialize, Debug)]
pub struct IngestBatch {
    pub tenant_id: String,
    pub events: Vec<RawEvent>,
}

/// One event as sent by the client, before validation and normalization.
#[derive(Deserialize, Clone, Debug)]
pub struct RawEvent {
    pub event_id: String,
    pub event_name: String,
    pub event_time: i64,
    pub source_url: Option<String>,
    pub consent: Consent,
    pub user: Option<RawUser>,
    pub custom: Option<Value>,
}

#[derive(Deserialize, Clone, Copy, Debug, PartialEq)]
pub struct Consent {
    pub marketing: bool,
    pub analytics: bool,
}

#[derive(Deserialize, Clone, Debug, Default)]
pub struct RawUser {
    pub email: Option<String>,
    pub phone: Option<String>,
    pub external_id: Option<String>,
    pub client_ip: Option<String>,
    pub user_agent: Option<String>,
    pub fbp: Option<String>,
    pub fbc: Option<String>,
    pub ttclid: Option<String>,
}

/// Normalized event, the unit that goes to the log (protobuf-encoded with prost).
#[derive(Clone, PartialEq, prost::Message, Serialize)]
pub struct Event {
    #[prost(string, tag = "1")]
    pub tenant_id: String,
    #[prost(string, tag = "2")]
    pub event_id: String,
    #[prost(string, tag = "3")]
    pub event_name: String,
    #[prost(int64, tag = "4")]
    pub event_time: i64,
    #[prost(int64, tag = "5")]
    pub received_at: i64,
    #[prost(string, optional, tag = "6")]
    pub source_url: Option<String>,
    #[prost(bool, tag = "7")]
    pub consent_marketing: bool,
    #[prost(bool, tag = "8")]
    pub consent_analytics: bool,
    #[prost(message, optional, tag = "9")]
    pub user: Option<HashedUser>,
    /// The validated `custom` object, serialized as JSON.
    #[prost(string, optional, tag = "10")]
    pub custom_json: Option<String>,
}

#[derive(Clone, PartialEq, prost::Message, Serialize)]
pub struct HashedUser {
    #[prost(string, optional, tag = "1")]
    pub em: Option<String>,
    #[prost(string, optional, tag = "2")]
    pub ph: Option<String>,
    #[prost(string, optional, tag = "3")]
    pub external_id: Option<String>,
    #[prost(string, optional, tag = "4")]
    pub client_ip: Option<String>,
    #[prost(string, optional, tag = "5")]
    pub user_agent: Option<String>,
    #[prost(string, optional, tag = "6")]
    pub fbp: Option<String>,
    #[prost(string, optional, tag = "7")]
    pub fbc: Option<String>,
    #[prost(string, optional, tag = "8")]
    pub ttclid: Option<String>,
}

#[derive(Error, Debug)]
pub enum ValidationError {
    #[error("tenant_id must be 1-64 characters of [A-Za-z0-9_-]")]
    TenantId,
    #[error("event_id must be 1-128 bytes after trimming")]
    EventId,
    #[error("event_name must be 1-64 characters of [a-z0-9_]")]
    EventName,
    #[error("event_time is more than 7 days in the past")]
    EventTimeTooOld,
    #[error("event_time is more than 5 minutes in the future")]
    EventTimeInFuture,
    #[error("custom must be a JSON object")]
    CustomNotObject,
    #[error("purchase requires custom.value to be a number >= 0")]
    PurchaseValue,
    #[error("purchase requires custom.currency to be 3 ASCII letters")]
    PurchaseCurrency,
}

pub fn validate_tenant(tenant_id: &str) -> Result<(), ValidationError> {
    let ok = (1..=64).contains(&tenant_id.len())
        && tenant_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    if ok {
        Ok(())
    } else {
        Err(ValidationError::TenantId)
    }
}

pub fn normalize(tenant_id: &str, raw: RawEvent, now_unix: i64) -> Result<Event, ValidationError> {
    let event_id = raw.event_id.trim();
    if event_id.is_empty() || event_id.len() > 128 {
        return Err(ValidationError::EventId);
    }
    if !valid_event_name(&raw.event_name) {
        return Err(ValidationError::EventName);
    }
    if raw.event_time < now_unix - MAX_EVENT_AGE_SECS {
        return Err(ValidationError::EventTimeTooOld);
    }
    if raw.event_time > now_unix + MAX_FUTURE_SECS {
        return Err(ValidationError::EventTimeInFuture);
    }

    let mut custom = raw.custom;
    if custom.as_ref().is_some_and(|c| !c.is_object()) {
        return Err(ValidationError::CustomNotObject);
    }
    if raw.event_name == "purchase" {
        let obj = custom
            .as_mut()
            .and_then(Value::as_object_mut)
            .ok_or(ValidationError::PurchaseValue)?;
        let value_ok = obj
            .get("value")
            .and_then(Value::as_f64)
            .is_some_and(|v| v >= 0.0);
        if !value_ok {
            return Err(ValidationError::PurchaseValue);
        }
        let currency = obj
            .get("currency")
            .and_then(Value::as_str)
            .filter(|c| c.len() == 3 && c.bytes().all(|b| b.is_ascii_alphabetic()))
            .ok_or(ValidationError::PurchaseCurrency)?
            .to_ascii_uppercase();
        obj.insert("currency".to_owned(), Value::String(currency));
    }

    Ok(Event {
        tenant_id: tenant_id.to_owned(),
        event_id: event_id.to_owned(),
        event_name: raw.event_name,
        event_time: raw.event_time,
        received_at: now_unix,
        source_url: raw.source_url,
        consent_marketing: raw.consent.marketing,
        consent_analytics: raw.consent.analytics,
        user: raw.user.map(hash_user),
        custom_json: custom.map(|c| c.to_string()),
    })
}

fn valid_event_name(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

fn hash_user(u: RawUser) -> HashedUser {
    HashedUser {
        em: u.email.as_deref().and_then(hash_email),
        ph: u.phone.as_deref().and_then(hash_phone),
        external_id: u.external_id.as_deref().and_then(hash_external_id),
        client_ip: u.client_ip,
        user_agent: u.user_agent,
        fbp: u.fbp,
        fbc: u.fbc,
        ttclid: u.ttclid,
    }
}

/// True for a value that is already a SHA-256 hex digest; such values pass through unhashed.
fn is_prehashed(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn sha256_hex(s: &str) -> String {
    hex::encode(Sha256::digest(s.as_bytes()))
}

/// Trim and lowercase, then SHA-256 hex. Empty input gives None.
pub fn hash_email(s: &str) -> Option<String> {
    let s = s.trim();
    if is_prehashed(s) {
        Some(s.to_owned())
    } else if s.is_empty() {
        None
    } else {
        Some(sha256_hex(&s.to_lowercase()))
    }
}

/// Keep ASCII digits, strip leading zeros, then SHA-256 hex. No digits gives None.
pub fn hash_phone(s: &str) -> Option<String> {
    let s = s.trim();
    if is_prehashed(s) {
        return Some(s.to_owned());
    }
    let digits: String = s.chars().filter(char::is_ascii_digit).collect();
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        None
    } else {
        Some(sha256_hex(digits))
    }
}

fn hash_external_id(s: &str) -> Option<String> {
    let s = s.trim();
    if is_prehashed(s) {
        Some(s.to_owned())
    } else if s.is_empty() {
        None
    } else {
        Some(sha256_hex(s))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const NOW: i64 = 1_733_480_000;
    const EMAIL_HASH: &str = "973dfe463ec85785f5f95af5ba3906eedb2d931c24e69824a89ea65dba4e813b";
    const PHONE_HASH: &str = "e323ec626319ca94ee8bff2e4c87cf613be6ea19919ed1364124e16807ab3176";

    fn raw(v: Value) -> RawEvent {
        serde_json::from_value(v).expect("valid raw event shape")
    }

    fn page_view() -> Value {
        json!({
            "event_id": "a1b2",
            "event_name": "page_view",
            "event_time": NOW,
            "consent": {"marketing": true, "analytics": true}
        })
    }

    fn purchase(custom: Value) -> Value {
        let mut v = page_view();
        v["event_name"] = json!("purchase");
        v["custom"] = custom;
        v
    }

    #[test]
    fn email_hash_matches_test_vector() {
        assert_eq!(
            hash_email(" Test@Example.com ").as_deref(),
            Some(EMAIL_HASH)
        );
    }

    #[test]
    fn phone_hash_keeps_digits_only() {
        assert_eq!(hash_phone("+1 (650) 555-1212").as_deref(), Some(PHONE_HASH));
    }

    #[test]
    fn prehashed_values_pass_through() {
        assert_eq!(hash_email(EMAIL_HASH).as_deref(), Some(EMAIL_HASH));
        assert_eq!(hash_phone(EMAIL_HASH).as_deref(), Some(EMAIL_HASH));
    }

    #[test]
    fn empty_values_hash_to_none() {
        assert_eq!(hash_email("   "), None);
        assert_eq!(hash_phone("+ ()"), None);
    }

    #[test]
    fn tenant_ids_are_checked() {
        assert!(validate_tenant("acme-1_x").is_ok());
        assert!(validate_tenant("").is_err());
        assert!(validate_tenant("a b").is_err());
        assert!(validate_tenant(&"x".repeat(65)).is_err());
    }

    #[test]
    fn consent_is_required() {
        let mut v = page_view();
        v.as_object_mut().unwrap().remove("consent");
        assert!(serde_json::from_value::<RawEvent>(v).is_err());
    }

    #[test]
    fn rejects_bad_event_name() {
        let mut v = page_view();
        v["event_name"] = json!("Page View");
        assert!(matches!(
            normalize("acme", raw(v), NOW),
            Err(ValidationError::EventName)
        ));
    }

    #[test]
    fn rejects_empty_or_long_event_id() {
        let mut blank = page_view();
        blank["event_id"] = json!("   ");
        assert!(matches!(
            normalize("acme", raw(blank), NOW),
            Err(ValidationError::EventId)
        ));

        let mut long = page_view();
        long["event_id"] = json!("x".repeat(129));
        assert!(matches!(
            normalize("acme", raw(long), NOW),
            Err(ValidationError::EventId)
        ));
    }

    #[test]
    fn rejects_event_time_outside_window() {
        let mut old = page_view();
        old["event_time"] = json!(NOW - 7 * 86_400 - 1);
        assert!(matches!(
            normalize("acme", raw(old), NOW),
            Err(ValidationError::EventTimeTooOld)
        ));

        let mut future = page_view();
        future["event_time"] = json!(NOW + 301);
        assert!(matches!(
            normalize("acme", raw(future), NOW),
            Err(ValidationError::EventTimeInFuture)
        ));

        let mut edge = page_view();
        edge["event_time"] = json!(NOW + 300);
        assert!(normalize("acme", raw(edge), NOW).is_ok());
    }

    #[test]
    fn purchase_requires_value_and_currency() {
        assert!(matches!(
            normalize("acme", raw(purchase(json!({"currency": "usd"}))), NOW),
            Err(ValidationError::PurchaseValue)
        ));
        assert!(matches!(
            normalize(
                "acme",
                raw(purchase(json!({"value": -1, "currency": "usd"}))),
                NOW
            ),
            Err(ValidationError::PurchaseValue)
        ));
        assert!(matches!(
            normalize(
                "acme",
                raw(purchase(json!({"value": 5, "currency": "US"}))),
                NOW
            ),
            Err(ValidationError::PurchaseCurrency)
        ));
        assert!(matches!(
            normalize(
                "acme",
                raw(purchase(json!({"value": 5, "currency": "us1"}))),
                NOW
            ),
            Err(ValidationError::PurchaseCurrency)
        ));
    }

    #[test]
    fn valid_purchase_is_normalized() {
        let mut v = purchase(json!({"value": 19.99, "currency": "usd"}));
        v["event_id"] = json!(" a1b2 ");
        v["source_url"] = json!("https://shop/x");
        v["user"] = json!({
            "email": " Test@Example.com ",
            "phone": "+1 (650) 555-1212",
            "external_id": "u-42",
            "client_ip": "1.2.3.4",
            "user_agent": "UA/1.0",
            "fbp": "fb.1",
            "fbc": "fb.2",
            "ttclid": "tt"
        });
        let ev = normalize("acme", raw(v), NOW).unwrap();
        assert_eq!(ev.tenant_id, "acme");
        assert_eq!(ev.event_id, "a1b2");
        assert_eq!(ev.received_at, NOW);
        assert_eq!(ev.source_url.as_deref(), Some("https://shop/x"));
        let custom: Value = serde_json::from_str(ev.custom_json.as_deref().unwrap()).unwrap();
        assert_eq!(custom["currency"], "USD");
        let user = ev.user.unwrap();
        assert_eq!(user.em.as_deref(), Some(EMAIL_HASH));
        assert_eq!(user.ph.as_deref(), Some(PHONE_HASH));
        assert!(user.external_id.is_some());
        assert_eq!(user.client_ip.as_deref(), Some("1.2.3.4"));
        assert_eq!(user.user_agent.as_deref(), Some("UA/1.0"));
        assert_eq!(user.fbp.as_deref(), Some("fb.1"));
        assert_eq!(user.fbc.as_deref(), Some("fb.2"));
        assert_eq!(user.ttclid.as_deref(), Some("tt"));
        assert!(ev.consent_marketing && ev.consent_analytics);
    }

    #[test]
    fn event_survives_prost_round_trip() {
        use prost::Message;
        let mut with_user = purchase(json!({"value": 5, "currency": "usd"}));
        with_user["user"] = json!({"email": "a@b.c"});
        with_user["source_url"] = json!("https://shop/x");
        let ev = normalize("acme", raw(with_user), NOW).unwrap();
        assert_eq!(Event::decode(ev.encode_to_vec().as_slice()).unwrap(), ev);

        let no_user = normalize("acme", raw(page_view()), NOW).unwrap();
        assert!(no_user.user.is_none());
        assert_eq!(
            Event::decode(no_user.encode_to_vec().as_slice()).unwrap(),
            no_user
        );
    }

    #[test]
    fn external_id_is_trimmed_and_hashed() {
        let with_user = |id: &str| {
            let mut v = page_view();
            v["user"] = json!({ "external_id": id });
            normalize("acme", raw(v), NOW)
                .unwrap()
                .user
                .and_then(|u| u.external_id)
        };
        let padded = with_user(" u-42 ");
        assert_eq!(padded, with_user("u-42"));
        assert_eq!(padded.as_ref().map(String::len), Some(64));
        assert_eq!(with_user("   "), None);
    }
}
