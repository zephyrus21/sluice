use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use serde_json::json;
use sluice_core::event::{RawEvent, normalize};
use std::hint::black_box;

const NOW: i64 = 1_733_480_000;

fn normalize_purchase(c: &mut Criterion) {
    let raw: RawEvent = serde_json::from_value(json!({
        "event_id": "a1b2c3d4",
        "event_name": "purchase",
        "event_time": NOW,
        "source_url": "https://shop.example/checkout",
        "consent": {"marketing": true, "analytics": true},
        "user": {
            "email": " Test@Example.com ",
            "phone": "+1 (650) 555-1212",
            "external_id": "u-42",
            "client_ip": "1.2.3.4",
            "user_agent": "Mozilla/5.0",
            "fbp": "fb.1.1733480000.123",
            "fbc": "fb.1.1733480000.abc"
        },
        "custom": {"value": 19.99, "currency": "usd"}
    }))
    .expect("valid bench event");

    c.bench_function("normalize", |b| {
        b.iter_batched(
            || raw.clone(),
            |r| black_box(normalize("acme", r, NOW)),
            BatchSize::SmallInput,
        )
    });
}

criterion_group!(benches, normalize_purchase);
criterion_main!(benches);
