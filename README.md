# axum-billing-core

[![CI](https://github.com/mueezahmed455/axum-billing-core/actions/workflows/ci.yml/badge.svg)](https://github.com/mueezahmed455/axum-billing-core/actions/workflows/ci.yml)

Zero-dependency Rust billing domain core (`edition = "2024"`, `std` only).

## Scope (Honest Note)

**Included today:**
- Subscription state machine (`Trialing -> Active -> PastDue -> Canceled | Unpaid`, plus `PastDue -> Active` recovery; terminal `Canceled` rejects reactivation).
- Exact `i64` minor-unit proration (`prorate_upgrade`) using `i128` intermediates with checked conversion back to `i64` (no floats, no overflow).
- Idempotent invoice and webhook processing: deduplicates by `provider_event_id`, enforces unique `idempotency_key`, and commits state, invoice, and outbox mutations atomically.
- In-memory transactional outbox relay (`lease`, `ack`, `fail` with retry limit -> `DeadLetter` and expired-lease reclaim).
- `LatencyBudget` tracking exact nearest-rank `p50`/`p95`/`p99` in microseconds against a target budget.
- Companion PostgreSQL schema in [`migrations/001_billing.sql`](migrations/001_billing.sql) with unique `provider_event_id` and partial indexes supporting `FOR UPDATE SKIP LOCKED` polling.

**Not included (future adapters):**
- No live HTTP server (`axum`), async runtime (`tokio`), database pool (`sqlx`), or Stripe SDK/HTTP transport. The crate deliberately ships only the deterministic, testable billing core and SQL contract.

## Commands

```sh
cargo clippy --all-targets -- -D warnings
cargo test
cargo run
```
