use anyhow::Context;
use clickhouse::{Client, Row};
use serde::Serialize;
use sluice_core::event::HashedUser;

use crate::consumer::{Delivery, Sink};

const DDL: &str = "CREATE TABLE IF NOT EXISTS events (
  tenant_id LowCardinality(String), event_id String, event_name LowCardinality(String),
  event_time DateTime, received_at DateTime, source_url String,
  consent_marketing Bool, consent_analytics Bool,
  em String, ph String, external_id String, client_ip String, user_agent String, fbp String, fbc String, ttclid String,
  custom_json String, wal_offset UInt64
) ENGINE = ReplacingMergeTree(wal_offset)
PARTITION BY toYYYYMM(event_time)
ORDER BY (tenant_id, event_name, toDate(event_time), event_id)";

#[derive(Clone)]
pub struct ClickHouseSink {
    client: Client,
}

impl ClickHouseSink {
    pub async fn new(
        url: &str,
        database: &str,
        user: &str,
        password: &str,
    ) -> anyhow::Result<Self> {
        let client = Client::default()
            .with_url(url)
            .with_database(database)
            .with_user(user)
            .with_password(password);
        client
            .query(DDL)
            .execute()
            .await
            .context("creating the events table")?;
        Ok(Self { client })
    }
}

/// One row of `events`. Field order matches the column order in the DDL.
#[derive(Row, Serialize, Debug, PartialEq)]
pub struct EventRow {
    pub tenant_id: String,
    pub event_id: String,
    pub event_name: String,
    pub event_time: u32,
    pub received_at: u32,
    pub source_url: String,
    pub consent_marketing: bool,
    pub consent_analytics: bool,
    pub em: String,
    pub ph: String,
    pub external_id: String,
    pub client_ip: String,
    pub user_agent: String,
    pub fbp: String,
    pub fbc: String,
    pub ttclid: String,
    pub custom_json: String,
    pub wal_offset: u64,
}

impl EventRow {
    pub fn from_delivery(d: &Delivery) -> anyhow::Result<Self> {
        let e = &d.event;
        let user = e.user.as_ref();
        // Identifiers are only stored with analytics consent; the event itself is still counted.
        let identifier = |field: fn(&HashedUser) -> Option<&String>| match user {
            Some(u) if e.consent_analytics => field(u).cloned().unwrap_or_default(),
            _ => String::new(),
        };
        Ok(Self {
            tenant_id: e.tenant_id.clone(),
            event_id: e.event_id.clone(),
            event_name: e.event_name.clone(),
            event_time: u32::try_from(e.event_time).context("event_time out of DateTime range")?,
            received_at: u32::try_from(e.received_at)
                .context("received_at out of DateTime range")?,
            source_url: e.source_url.clone().unwrap_or_default(),
            consent_marketing: e.consent_marketing,
            consent_analytics: e.consent_analytics,
            em: identifier(|u| u.em.as_ref()),
            ph: identifier(|u| u.ph.as_ref()),
            external_id: identifier(|u| u.external_id.as_ref()),
            client_ip: identifier(|u| u.client_ip.as_ref()),
            user_agent: identifier(|u| u.user_agent.as_ref()),
            fbp: identifier(|u| u.fbp.as_ref()),
            fbc: identifier(|u| u.fbc.as_ref()),
            ttclid: identifier(|u| u.ttclid.as_ref()),
            custom_json: e.custom_json.clone().unwrap_or_default(),
            wal_offset: d.offset,
        })
    }
}

impl Sink for ClickHouseSink {
    async fn write(&mut self, batch: &[Delivery]) -> anyhow::Result<()> {
        let mut insert = self.client.insert::<EventRow>("events").await?;
        for d in batch {
            insert.write(&EventRow::from_delivery(d)?).await?;
        }
        insert.end().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sluice_core::event::{Event, HashedUser};

    fn delivery(analytics: bool) -> Delivery {
        Delivery {
            offset: 7,
            event: Event {
                tenant_id: "acme".into(),
                event_id: "a1".into(),
                event_name: "purchase".into(),
                event_time: 1_733_480_000,
                received_at: 1_733_480_005,
                source_url: Some("https://shop/x".into()),
                consent_marketing: true,
                consent_analytics: analytics,
                user: Some(HashedUser {
                    em: Some("em".into()),
                    ph: Some("ph".into()),
                    external_id: Some("ext".into()),
                    client_ip: Some("1.2.3.4".into()),
                    user_agent: Some("UA".into()),
                    fbp: Some("fbp".into()),
                    fbc: Some("fbc".into()),
                    ttclid: Some("tt".into()),
                }),
                custom_json: Some(r#"{"value":5}"#.into()),
            },
        }
    }

    fn identifiers(row: &EventRow) -> [&str; 8] {
        [
            &row.em,
            &row.ph,
            &row.external_id,
            &row.client_ip,
            &row.user_agent,
            &row.fbp,
            &row.fbc,
            &row.ttclid,
        ]
    }

    #[test]
    fn maps_fields_to_columns() {
        let row = EventRow::from_delivery(&delivery(true)).unwrap();
        assert_eq!(row.event_id, "a1");
        assert_eq!(row.event_time, 1_733_480_000);
        assert_eq!(row.received_at, 1_733_480_005);
        assert_eq!(row.source_url, "https://shop/x");
        assert!(row.consent_marketing && row.consent_analytics);
        assert_eq!(
            identifiers(&row),
            ["em", "ph", "ext", "1.2.3.4", "UA", "fbp", "fbc", "tt"]
        );
        assert_eq!(row.custom_json, r#"{"value":5}"#);
        assert_eq!(row.wal_offset, 7);
    }

    #[test]
    fn blanks_user_identifiers_without_analytics_consent() {
        let row = EventRow::from_delivery(&delivery(false)).unwrap();
        assert_eq!(identifiers(&row), [""; 8]);
        // The event is still stored and counted.
        assert_eq!(row.event_id, "a1");
        assert!(row.consent_marketing && !row.consent_analytics);
        assert_eq!(row.wal_offset, 7);
    }

    #[test]
    fn missing_optionals_become_empty_strings() {
        let mut d = delivery(true);
        d.event.user = None;
        d.event.source_url = None;
        d.event.custom_json = None;
        let row = EventRow::from_delivery(&d).unwrap();
        assert_eq!(identifiers(&row), [""; 8]);
        assert_eq!(row.source_url, "");
        assert_eq!(row.custom_json, "");
    }
}
