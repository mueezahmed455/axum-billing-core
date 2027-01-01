use std::time::Instant;

use axum_billing_core::{
    BillingEngine, LatencyBudget, OutboxStatus, WebhookEvent, WebhookEventType,
};

fn main() {
    let mut engine = BillingEngine::new(3);
    let mut budget = LatencyBudget::new(1_000);
    let period_secs = 30 * 86_400;

    let mut run = |label: &str, event: WebhookEvent| {
        let start = Instant::now();
        let res = engine.process_webhook(event);
        let elapsed_us = start.elapsed().as_micros() as u64;
        budget.record(elapsed_us);
        println!("{label}: {res:?} ({elapsed_us}us)");
    };

    run(
        "1. subscribe",
        WebhookEvent {
            provider_event_id: "evt_sub_001".into(),
            idempotency_key: "idem_sub_001".into(),
            event_type: WebhookEventType::Subscribe {
                subscription_id: "sub_acme".into(),
                customer_id: "cust_acme".into(),
                plan_code: "pro".into(),
                unit_price_minor: 2_900,
                currency: "USD".into(),
                period_secs,
                trial: false,
            },
        },
    );

    let upgrade = WebhookEvent {
        provider_event_id: "evt_upg_002".into(),
        idempotency_key: "idem_upg_002".into(),
        event_type: WebhookEventType::Upgrade {
            subscription_id: "sub_acme".into(),
            new_plan_code: "enterprise".into(),
            new_price_minor: 9_900,
            remaining_secs: period_secs / 2,
        },
    };
    run("2. upgrade (prorated)", upgrade.clone());
    run("3. duplicate upgrade webhook", upgrade);

    run(
        "4. payment_failed -> past_due",
        WebhookEvent {
            provider_event_id: "evt_fail_003".into(),
            idempotency_key: "idem_fail_003".into(),
            event_type: WebhookEventType::PaymentFailed {
                subscription_id: "sub_acme".into(),
            },
        },
    );

    run(
        "5. cancel",
        WebhookEvent {
            provider_event_id: "evt_can_004".into(),
            idempotency_key: "idem_can_004".into(),
            event_type: WebhookEventType::Cancel {
                subscription_id: "sub_acme".into(),
            },
        },
    );

    run(
        "6. illegal reactivate (rejected)",
        WebhookEvent {
            provider_event_id: "evt_bad_005".into(),
            idempotency_key: "idem_bad_005".into(),
            event_type: WebhookEventType::Activate {
                subscription_id: "sub_acme".into(),
            },
        },
    );

    println!(
        "\nfinal state: {:?}, invoices: {}",
        engine.subscription("sub_acme").map(|s| s.status),
        engine.invoices().len()
    );
    for inv in engine.invoices() {
        println!(
            "  invoice #{}: {} {} ({})",
            inv.id, inv.amount_minor, inv.currency, inv.description
        );
    }

    // Drain outbox relay with one simulated transient failure on the first event.
    let mut injected_failure = false;
    let mut now_ms = 1_000;
    loop {
        let batch = engine.outbox.lease(10, now_ms, 5_000);
        if batch.is_empty() {
            break;
        }
        for evt in batch {
            if !injected_failure && evt.id == 1 {
                injected_failure = true;
                let status = engine
                    .outbox
                    .fail(evt.id, "simulated transient network error")
                    .expect("leased event must fail cleanly");
                println!("outbox retry scheduled: event={} -> {status:?}", evt.id);
            } else {
                engine
                    .outbox
                    .ack(evt.id)
                    .expect("leased event must ack cleanly");
                println!("outbox acked: event={} type={}", evt.id, evt.event_type);
            }
        }
        now_ms += 100;
    }

    let pct = budget.percentiles().expect("samples recorded");
    let ok = budget.within_budget().expect("budget evaluated");
    println!(
        "outbox counts: acked={} pending={} dead_letter={}",
        engine.outbox.count_by_status(OutboxStatus::Acked),
        engine.outbox.count_by_status(OutboxStatus::Pending),
        engine.outbox.count_by_status(OutboxStatus::DeadLetter),
    );
    println!(
        "latency budget: n={} p50={}us p95={}us p99={}us target={}us within_budget={ok}",
        pct.count,
        pct.p50_us,
        pct.p95_us,
        pct.p99_us,
        budget.target_p99_us()
    );
}
