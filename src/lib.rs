use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BillingError {
    AlreadyExists(String),
    NotFound(String),
    InvalidTransition {
        from: SubscriptionStatus,
        to: SubscriptionStatus,
    },
    InvalidStateForOperation {
        status: SubscriptionStatus,
        operation: &'static str,
    },
    InvalidProration(&'static str),
    InvalidInput(&'static str),
    ArithmeticOverflow,
    DuplicateIdempotencyKey(String),
    InvalidOutboxTransition {
        event_id: u64,
        status: OutboxStatus,
        action: &'static str,
    },
    EmptyLatencySamples,
}

impl fmt::Display for BillingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyExists(id) => write!(f, "subscription already exists: {id}"),
            Self::NotFound(id) => write!(f, "resource not found: {id}"),
            Self::InvalidTransition { from, to } => {
                write!(f, "invalid subscription transition: {from:?} -> {to:?}")
            }
            Self::InvalidStateForOperation { status, operation } => {
                write!(f, "cannot {operation} subscription in state {status:?}")
            }
            Self::InvalidProration(msg) => write!(f, "invalid proration input: {msg}"),
            Self::InvalidInput(msg) => write!(f, "invalid input: {msg}"),
            Self::ArithmeticOverflow => write!(f, "integer overflow during billing calculation"),
            Self::DuplicateIdempotencyKey(key) => {
                write!(f, "duplicate idempotency_key: {key}")
            }
            Self::InvalidOutboxTransition {
                event_id,
                status,
                action,
            } => write!(
                f,
                "cannot {action} outbox event {event_id} in status {status:?}"
            ),
            Self::EmptyLatencySamples => write!(f, "no latency samples recorded"),
        }
    }
}

impl Error for BillingError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SubscriptionStatus {
    Trialing,
    Active,
    PastDue,
    Canceled,
    Unpaid,
}

impl SubscriptionStatus {
    pub const fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Trialing, Self::Active | Self::Canceled)
                | (Self::Active, Self::PastDue | Self::Canceled)
                | (Self::PastDue, Self::Active | Self::Canceled | Self::Unpaid)
                | (Self::Unpaid, Self::Canceled)
        )
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Trialing => "trialing",
            Self::Active => "active",
            Self::PastDue => "past_due",
            Self::Canceled => "canceled",
            Self::Unpaid => "unpaid",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscription {
    pub id: String,
    pub customer_id: String,
    pub plan_code: String,
    pub status: SubscriptionStatus,
    pub unit_price_minor: i64,
    pub currency: String,
    pub period_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Invoice {
    pub id: u64,
    pub subscription_id: String,
    pub customer_id: String,
    pub idempotency_key: String,
    pub amount_minor: i64,
    pub currency: String,
    pub description: String,
}

/// Exact integer proration in signed minor currency units (positive = charge, negative = credit).
/// Uses `i128` intermediates and truncates toward zero with checked conversion back to `i64`.
pub fn prorate_upgrade(
    old_price_minor: i64,
    new_price_minor: i64,
    remaining_secs: u64,
    period_secs: u64,
) -> Result<i64, BillingError> {
    if period_secs == 0 {
        return Err(BillingError::InvalidProration("period_secs must be > 0"));
    }
    if remaining_secs > period_secs {
        return Err(BillingError::InvalidProration(
            "remaining_secs must be <= period_secs",
        ));
    }

    let delta = i128::from(new_price_minor) - i128::from(old_price_minor);
    let numerator = delta
        .checked_mul(i128::from(remaining_secs))
        .ok_or(BillingError::ArithmeticOverflow)?;
    let prorated = numerator / i128::from(period_secs);
    i64::try_from(prorated).map_err(|_| BillingError::ArithmeticOverflow)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxStatus {
    Pending,
    Leased,
    Acked,
    DeadLetter,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxEvent {
    pub id: u64,
    pub aggregate_id: String,
    pub event_type: String,
    pub payload: String,
    pub status: OutboxStatus,
    pub attempts: u32,
    pub max_attempts: u32,
    pub leased_until_ms: Option<u64>,
    pub last_error: Option<String>,
}

/// In-memory transactional outbox relay matching the `FOR UPDATE SKIP LOCKED` contract in `migrations/001_billing.sql`.
#[derive(Debug, Clone)]
pub struct OutboxRelay {
    next_id: u64,
    events: Vec<OutboxEvent>,
}

impl Default for OutboxRelay {
    fn default() -> Self {
        Self::new()
    }
}

impl OutboxRelay {
    pub const fn new() -> Self {
        Self {
            next_id: 1,
            events: Vec::new(),
        }
    }

    pub fn enqueue(
        &mut self,
        aggregate_id: impl Into<String>,
        event_type: impl Into<String>,
        payload: impl Into<String>,
        max_attempts: u32,
    ) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        self.events.push(OutboxEvent {
            id,
            aggregate_id: aggregate_id.into(),
            event_type: event_type.into(),
            payload: payload.into(),
            status: OutboxStatus::Pending,
            attempts: 0,
            max_attempts: max_attempts.max(1),
            leased_until_ms: None,
            last_error: None,
        });
        id
    }

    pub fn lease(&mut self, limit: usize, now_ms: u64, lease_ms: u64) -> Vec<OutboxEvent> {
        let mut leased = Vec::new();
        for event in &mut self.events {
            if leased.len() >= limit {
                break;
            }
            let expired_lease = event.status == OutboxStatus::Leased
                && event.leased_until_ms.is_some_and(|until| until <= now_ms);
            if event.status == OutboxStatus::Pending || expired_lease {
                event.status = OutboxStatus::Leased;
                event.attempts = event.attempts.saturating_add(1);
                event.leased_until_ms = Some(now_ms.saturating_add(lease_ms));
                leased.push(event.clone());
            }
        }
        leased
    }

    pub fn ack(&mut self, event_id: u64) -> Result<(), BillingError> {
        let event = self
            .events
            .iter_mut()
            .find(|e| e.id == event_id)
            .ok_or_else(|| BillingError::NotFound(format!("outbox event {event_id}")))?;
        if event.status != OutboxStatus::Leased {
            return Err(BillingError::InvalidOutboxTransition {
                event_id,
                status: event.status,
                action: "ack",
            });
        }
        event.status = OutboxStatus::Acked;
        event.leased_until_ms = None;
        Ok(())
    }

    pub fn fail(
        &mut self,
        event_id: u64,
        error: impl Into<String>,
    ) -> Result<OutboxStatus, BillingError> {
        let event = self
            .events
            .iter_mut()
            .find(|e| e.id == event_id)
            .ok_or_else(|| BillingError::NotFound(format!("outbox event {event_id}")))?;
        if event.status != OutboxStatus::Leased {
            return Err(BillingError::InvalidOutboxTransition {
                event_id,
                status: event.status,
                action: "fail",
            });
        }
        event.last_error = Some(error.into());
        event.leased_until_ms = None;
        event.status = if event.attempts >= event.max_attempts {
            OutboxStatus::DeadLetter
        } else {
            OutboxStatus::Pending
        };
        Ok(event.status)
    }

    pub fn events(&self) -> &[OutboxEvent] {
        &self.events
    }

    pub fn count_by_status(&self, status: OutboxStatus) -> usize {
        self.events.iter().filter(|e| e.status == status).count()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WebhookEventType {
    Subscribe {
        subscription_id: String,
        customer_id: String,
        plan_code: String,
        unit_price_minor: i64,
        currency: String,
        period_secs: u64,
        trial: bool,
    },
    Activate {
        subscription_id: String,
    },
    Upgrade {
        subscription_id: String,
        new_plan_code: String,
        new_price_minor: i64,
        remaining_secs: u64,
    },
    PaymentFailed {
        subscription_id: String,
    },
    MarkUnpaid {
        subscription_id: String,
    },
    Cancel {
        subscription_id: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebhookEvent {
    pub provider_event_id: String,
    pub idempotency_key: String,
    pub event_type: WebhookEventType,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessOutcome {
    Applied {
        invoice: Option<Invoice>,
        outbox_event_id: u64,
    },
    Duplicate {
        provider_event_id: String,
    },
}

/// Coordinates subscription mutations, invoice issuance, idempotency checks, and atomic outbox appends.
#[derive(Debug, Clone)]
pub struct BillingEngine {
    subscriptions: BTreeMap<String, Subscription>,
    invoices: Vec<Invoice>,
    processed_provider_events: BTreeSet<String>,
    used_idempotency_keys: BTreeSet<String>,
    next_invoice_id: u64,
    default_max_attempts: u32,
    pub outbox: OutboxRelay,
}

impl Default for BillingEngine {
    fn default() -> Self {
        Self::new(3)
    }
}

impl BillingEngine {
    pub fn new(default_max_attempts: u32) -> Self {
        Self {
            subscriptions: BTreeMap::new(),
            invoices: Vec::new(),
            processed_provider_events: BTreeSet::new(),
            used_idempotency_keys: BTreeSet::new(),
            next_invoice_id: 1,
            default_max_attempts: default_max_attempts.max(1),
            outbox: OutboxRelay::new(),
        }
    }

    /// Processes a provider webhook atomically: all validation runs before any state,
    /// idempotency set, invoice ledger, or outbox mutation is committed.
    pub fn process_webhook(&mut self, event: WebhookEvent) -> Result<ProcessOutcome, BillingError> {
        if event.provider_event_id.is_empty() || event.idempotency_key.is_empty() {
            return Err(BillingError::InvalidInput(
                "provider_event_id and idempotency_key must be non-empty",
            ));
        }

        if self
            .processed_provider_events
            .contains(&event.provider_event_id)
        {
            return Ok(ProcessOutcome::Duplicate {
                provider_event_id: event.provider_event_id,
            });
        }

        if self.used_idempotency_keys.contains(&event.idempotency_key) {
            return Err(BillingError::DuplicateIdempotencyKey(event.idempotency_key));
        }

        let (updated_sub, pending_invoice, outbox_type, outbox_payload) = match event.event_type {
            WebhookEventType::Subscribe {
                subscription_id,
                customer_id,
                plan_code,
                unit_price_minor,
                currency,
                period_secs,
                trial,
            } => {
                if self.subscriptions.contains_key(&subscription_id) {
                    return Err(BillingError::AlreadyExists(subscription_id));
                }
                if unit_price_minor < 0 {
                    return Err(BillingError::InvalidInput("unit_price_minor must be >= 0"));
                }
                if period_secs == 0 {
                    return Err(BillingError::InvalidProration("period_secs must be > 0"));
                }

                let status = if trial {
                    SubscriptionStatus::Trialing
                } else {
                    SubscriptionStatus::Active
                };
                let sub = Subscription {
                    id: subscription_id.clone(),
                    customer_id: customer_id.clone(),
                    plan_code: plan_code.clone(),
                    status,
                    unit_price_minor,
                    currency: currency.clone(),
                    period_secs,
                };
                let invoice = (!trial && unit_price_minor > 0).then(|| Invoice {
                    id: self.next_invoice_id,
                    subscription_id: subscription_id.clone(),
                    customer_id,
                    idempotency_key: event.idempotency_key.clone(),
                    amount_minor: unit_price_minor,
                    currency,
                    description: format!("initial subscription: {plan_code}"),
                });
                let payload = format!(
                    "sub={subscription_id},plan={plan_code},status={},price={unit_price_minor}",
                    status.as_str()
                );
                (sub, invoice, "subscription.created", payload)
            }
            WebhookEventType::Activate { subscription_id } => {
                self.plan_transition(&subscription_id, SubscriptionStatus::Active, "subscription.activated")?
            }
            WebhookEventType::PaymentFailed { subscription_id } => {
                self.plan_transition(&subscription_id, SubscriptionStatus::PastDue, "subscription.past_due")?
            }
            WebhookEventType::MarkUnpaid { subscription_id } => {
                self.plan_transition(&subscription_id, SubscriptionStatus::Unpaid, "subscription.unpaid")?
            }
            WebhookEventType::Cancel { subscription_id } => {
                self.plan_transition(&subscription_id, SubscriptionStatus::Canceled, "subscription.canceled")?
            }
            WebhookEventType::Upgrade {
                subscription_id,
                new_plan_code,
                new_price_minor,
                remaining_secs,
            } => {
                if new_price_minor < 0 {
                    return Err(BillingError::InvalidInput("new_price_minor must be >= 0"));
                }
                let current = self
                    .subscriptions
                    .get(&subscription_id)
                    .ok_or_else(|| BillingError::NotFound(subscription_id.clone()))?;
                if current.status != SubscriptionStatus::Active {
                    return Err(BillingError::InvalidStateForOperation {
                        status: current.status,
                        operation: "upgrade",
                    });
                }

                let prorated_minor = prorate_upgrade(
                    current.unit_price_minor,
                    new_price_minor,
                    remaining_secs,
                    current.period_secs,
                )?;
                let mut updated = current.clone();
                let old_plan = updated.plan_code.clone();
                updated.plan_code = new_plan_code.clone();
                updated.unit_price_minor = new_price_minor;

                let invoice = Invoice {
                    id: self.next_invoice_id,
                    subscription_id: updated.id.clone(),
                    customer_id: updated.customer_id.clone(),
                    idempotency_key: event.idempotency_key.clone(),
                    amount_minor: prorated_minor,
                    currency: updated.currency.clone(),
                    description: format!("proration {old_plan}->{new_plan_code} ({remaining_secs}s/{}s)", updated.period_secs),
                };
                let payload = format!(
                    "sub={subscription_id},from={old_plan},to={new_plan_code},prorated_minor={prorated_minor}"
                );
                (updated, Some(invoice), "subscription.upgraded", payload)
            }
        };

        // Single commit phase — nothing above mutated `self`.
        let sub_id = updated_sub.id.clone();
        self.subscriptions.insert(sub_id.clone(), updated_sub);
        if let Some(ref inv) = pending_invoice {
            self.next_invoice_id += 1;
            self.invoices.push(inv.clone());
        }
        self.processed_provider_events
            .insert(event.provider_event_id);
        self.used_idempotency_keys.insert(event.idempotency_key);
        let outbox_event_id =
            self.outbox
                .enqueue(sub_id, outbox_type, outbox_payload, self.default_max_attempts);

        Ok(ProcessOutcome::Applied {
            invoice: pending_invoice,
            outbox_event_id,
        })
    }

    /// Issues an invoice guarded by `idempotency_key`, emitting an outbox event atomically.
    pub fn issue_invoice(
        &mut self,
        subscription_id: &str,
        idempotency_key: impl Into<String>,
        amount_minor: i64,
        description: impl Into<String>,
    ) -> Result<Invoice, BillingError> {
        let key = idempotency_key.into();
        if key.is_empty() {
            return Err(BillingError::InvalidInput("idempotency_key must be non-empty"));
        }
        if self.used_idempotency_keys.contains(&key) {
            return Err(BillingError::DuplicateIdempotencyKey(key));
        }
        let sub = self
            .subscriptions
            .get(subscription_id)
            .ok_or_else(|| BillingError::NotFound(subscription_id.to_owned()))?;

        let invoice = Invoice {
            id: self.next_invoice_id,
            subscription_id: sub.id.clone(),
            customer_id: sub.customer_id.clone(),
            idempotency_key: key.clone(),
            amount_minor,
            currency: sub.currency.clone(),
            description: description.into(),
        };
        self.next_invoice_id += 1;
        self.used_idempotency_keys.insert(key);
        self.invoices.push(invoice.clone());
        self.outbox.enqueue(
            sub.id.clone(),
            "invoice.issued",
            format!("invoice={},amount_minor={amount_minor}", invoice.id),
            self.default_max_attempts,
        );
        Ok(invoice)
    }

    fn plan_transition(
        &self,
        subscription_id: &str,
        target: SubscriptionStatus,
        event_type: &'static str,
    ) -> Result<(Subscription, Option<Invoice>, &'static str, String), BillingError> {
        let current = self
            .subscriptions
            .get(subscription_id)
            .ok_or_else(|| BillingError::NotFound(subscription_id.to_owned()))?;
        if !current.status.can_transition_to(target) {
            return Err(BillingError::InvalidTransition {
                from: current.status,
                to: target,
            });
        }
        let mut updated = current.clone();
        updated.status = target;
        let payload = format!(
            "sub={subscription_id},from={},to={}",
            current.status.as_str(),
            target.as_str()
        );
        Ok((updated, None, event_type, payload))
    }

    pub fn subscription(&self, id: &str) -> Option<&Subscription> {
        self.subscriptions.get(id)
    }

    pub fn invoices(&self) -> &[Invoice] {
        &self.invoices
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LatencyPercentiles {
    pub count: usize,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
}

/// Tracks operation latency samples in microseconds and checks exact nearest-rank p99 against a budget.
#[derive(Debug, Clone)]
pub struct LatencyBudget {
    target_p99_us: u64,
    samples_us: Vec<u64>,
}

impl LatencyBudget {
    pub const fn new(target_p99_us: u64) -> Self {
        Self {
            target_p99_us,
            samples_us: Vec::new(),
        }
    }

    pub const fn target_p99_us(&self) -> u64 {
        self.target_p99_us
    }

    pub fn record(&mut self, elapsed_us: u64) {
        self.samples_us.push(elapsed_us);
    }

    pub fn percentiles(&self) -> Result<LatencyPercentiles, BillingError> {
        if self.samples_us.is_empty() {
            return Err(BillingError::EmptyLatencySamples);
        }
        let mut sorted = self.samples_us.clone();
        sorted.sort_unstable();
        Ok(LatencyPercentiles {
            count: sorted.len(),
            p50_us: nearest_rank(&sorted, 50),
            p95_us: nearest_rank(&sorted, 95),
            p99_us: nearest_rank(&sorted, 99),
        })
    }

    pub fn within_budget(&self) -> Result<bool, BillingError> {
        Ok(self.percentiles()?.p99_us <= self.target_p99_us)
    }
}

fn nearest_rank(sorted: &[u64], pct: u128) -> u64 {
    let n = sorted.len() as u128;
    let rank = (n * pct).div_ceil(100) as usize;
    sorted[rank.saturating_sub(1).min(sorted.len() - 1)]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn subscribe_event(
        provider_event_id: &str,
        idem_key: &str,
        sub_id: &str,
        price_minor: i64,
        period_secs: u64,
        trial: bool,
    ) -> WebhookEvent {
        WebhookEvent {
            provider_event_id: provider_event_id.into(),
            idempotency_key: idem_key.into(),
            event_type: WebhookEventType::Subscribe {
                subscription_id: sub_id.into(),
                customer_id: "cust_1".into(),
                plan_code: "pro".into(),
                unit_price_minor: price_minor,
                currency: "USD".into(),
                period_secs,
                trial,
            },
        }
    }

    #[test]
    fn state_machine_valid_and_invalid_transitions() {
        use SubscriptionStatus::*;

        let valid = [
            (Trialing, Active),
            (Trialing, Canceled),
            (Active, PastDue),
            (Active, Canceled),
            (PastDue, Active),
            (PastDue, Canceled),
            (PastDue, Unpaid),
            (Unpaid, Canceled),
        ];
        for (from, to) in valid {
            assert!(from.can_transition_to(to), "expected {from:?} -> {to:?}");
        }

        let invalid = [
            (Canceled, Active),
            (Canceled, PastDue),
            (Canceled, Trialing),
            (Canceled, Unpaid),
            (Canceled, Canceled),
            (Unpaid, Active),
            (Unpaid, PastDue),
            (Trialing, PastDue),
            (Trialing, Unpaid),
            (Active, Trialing),
            (Active, Active),
            (PastDue, Trialing),
        ];
        for (from, to) in invalid {
            assert!(!from.can_transition_to(to), "unexpected {from:?} -> {to:?}");
        }
    }

    #[test]
    fn proration_exact_edge_cases() {
        let month = 30 * 86_400;
        // Mid-cycle upgrade: $29.00 -> $99.00 with 15/30 days left = $35.00
        assert_eq!(prorate_upgrade(2900, 9900, month / 2, month).unwrap(), 3500);
        // Zero remaining seconds => no charge
        assert_eq!(prorate_upgrade(2900, 9900, 0, month).unwrap(), 0);
        // Full period remaining => exact price delta
        assert_eq!(prorate_upgrade(2900, 9900, month, month).unwrap(), 7000);
        // Downgrade => negative credit
        assert_eq!(
            prorate_upgrade(9900, 2900, month / 2, month).unwrap(),
            -3500
        );
        // Odd division truncates toward zero symmetrically
        assert_eq!(prorate_upgrade(0, 100, 1, 3).unwrap(), 33);
        assert_eq!(prorate_upgrade(100, 0, 1, 3).unwrap(), -33);
        // Validation errors
        assert_eq!(
            prorate_upgrade(100, 200, 1, 0),
            Err(BillingError::InvalidProration("period_secs must be > 0"))
        );
        assert_eq!(
            prorate_upgrade(100, 200, 11, 10),
            Err(BillingError::InvalidProration(
                "remaining_secs must be <= period_secs"
            ))
        );
    }

    #[test]
    fn proration_i128_overflow_safety() {
        // Large intermediate delta * remaining_secs exceeds i128::MAX.
        assert_eq!(
            prorate_upgrade(i64::MIN, i64::MAX, u64::MAX, u64::MAX),
            Err(BillingError::ArithmeticOverflow)
        );
        // Delta itself exceeds i64::MAX when remaining == period.
        assert_eq!(
            prorate_upgrade(i64::MIN, 1, 10, 10),
            Err(BillingError::ArithmeticOverflow)
        );
        // Large values that fit cleanly via i128 without overflowing i64 result.
        assert_eq!(prorate_upgrade(0, i64::MAX, 1, 2).unwrap(), i64::MAX / 2);
    }

    #[test]
    fn webhook_dedup_idempotency_and_atomic_rollback() {
        let mut engine = BillingEngine::new(3);
        let sub = subscribe_event("evt_1", "req_1", "sub_1", 2900, 2_592_000, false);

        let first = engine.process_webhook(sub.clone()).unwrap();
        assert!(matches!(first, ProcessOutcome::Applied { invoice: Some(_), .. }));
        assert_eq!(engine.invoices().len(), 1);
        assert_eq!(engine.outbox.events().len(), 1);

        // Duplicate provider_event_id is ignored cleanly with no side effects.
        let dup = engine.process_webhook(sub).unwrap();
        assert_eq!(
            dup,
            ProcessOutcome::Duplicate {
                provider_event_id: "evt_1".into()
            }
        );
        assert_eq!(engine.invoices().len(), 1);
        assert_eq!(engine.outbox.events().len(), 1);

        // Distinct provider_event_id reusing idempotency_key is rejected.
        let reused_key = WebhookEvent {
            provider_event_id: "evt_2".into(),
            idempotency_key: "req_1".into(),
            event_type: WebhookEventType::PaymentFailed {
                subscription_id: "sub_1".into(),
            },
        };
        assert_eq!(
            engine.process_webhook(reused_key),
            Err(BillingError::DuplicateIdempotencyKey("req_1".into()))
        );
        assert_eq!(engine.subscription("sub_1").unwrap().status, SubscriptionStatus::Active);

        // Valid cancel then invalid reactivate must leave state, idempotency keys, and outbox untouched.
        engine
            .process_webhook(WebhookEvent {
                provider_event_id: "evt_3".into(),
                idempotency_key: "req_3".into(),
                event_type: WebhookEventType::Cancel {
                    subscription_id: "sub_1".into(),
                },
            })
            .unwrap();
        assert_eq!(
            engine.subscription("sub_1").unwrap().status,
            SubscriptionStatus::Canceled
        );
        let outbox_before = engine.outbox.events().len();

        let err = engine.process_webhook(WebhookEvent {
            provider_event_id: "evt_4".into(),
            idempotency_key: "req_4".into(),
            event_type: WebhookEventType::Activate {
                subscription_id: "sub_1".into(),
            },
        });
        assert_eq!(
            err,
            Err(BillingError::InvalidTransition {
                from: SubscriptionStatus::Canceled,
                to: SubscriptionStatus::Active,
            })
        );
        assert_eq!(engine.outbox.events().len(), outbox_before);

        // Rejected event did not poison idempotency_key `req_4`.
        assert!(engine.issue_invoice("sub_1", "req_4", 0, "final zero invoice").is_ok());
        assert_eq!(
            engine.issue_invoice("sub_1", "req_4", 100, "dup"),
            Err(BillingError::DuplicateIdempotencyKey("req_4".into()))
        );
    }

    #[test]
    fn outbox_lease_ack_retry_and_dead_letter() {
        let mut relay = OutboxRelay::new();
        let id_ok = relay.enqueue("sub_1", "subscription.created", "ok", 2);
        let id_dlq = relay.enqueue("sub_2", "subscription.upgraded", "flaky", 2);

        // Ack before lease fails.
        assert_eq!(
            relay.ack(id_ok),
            Err(BillingError::InvalidOutboxTransition {
                event_id: id_ok,
                status: OutboxStatus::Pending,
                action: "ack",
            })
        );

        let batch = relay.lease(10, 1_000, 500);
        assert_eq!(batch.len(), 2);
        assert!(relay.lease(10, 1_200, 500).is_empty());

        relay.ack(id_ok).unwrap();
        assert_eq!(relay.fail(id_dlq, "timeout").unwrap(), OutboxStatus::Pending);

        // Second attempt fails => DeadLetter.
        let retry = relay.lease(10, 1_300, 500);
        assert_eq!(retry.len(), 1);
        assert_eq!(retry[0].id, id_dlq);
        assert_eq!(retry[0].attempts, 2);
        assert_eq!(
            relay.fail(id_dlq, "permanent 500").unwrap(),
            OutboxStatus::DeadLetter
        );

        assert_eq!(relay.count_by_status(OutboxStatus::Acked), 1);
        assert_eq!(relay.count_by_status(OutboxStatus::DeadLetter), 1);
        assert_eq!(relay.count_by_status(OutboxStatus::Pending), 0);

        // Expired lease is reclaimable.
        let id_stale = relay.enqueue("sub_3", "invoice.issued", "stale", 3);
        assert_eq!(relay.lease(1, 2_000, 100).len(), 1);
        assert!(relay.lease(1, 2_050, 100).is_empty());
        let reclaimed = relay.lease(1, 2_100, 100);
        assert_eq!(reclaimed.len(), 1);
        assert_eq!(reclaimed[0].id, id_stale);
        assert_eq!(reclaimed[0].attempts, 2);
    }

    #[test]
    fn latency_budget_percentiles_accuracy() {
        let empty = LatencyBudget::new(100);
        assert_eq!(empty.percentiles(), Err(BillingError::EmptyLatencySamples));

        let mut single = LatencyBudget::new(50);
        single.record(42);
        assert_eq!(
            single.percentiles().unwrap(),
            LatencyPercentiles {
                count: 1,
                p50_us: 42,
                p95_us: 42,
                p99_us: 42,
            }
        );
        assert!(single.within_budget().unwrap());

        let mut budget = LatencyBudget::new(98);
        for v in (1..=100).rev() {
            budget.record(v);
        }
        assert_eq!(
            budget.percentiles().unwrap(),
            LatencyPercentiles {
                count: 100,
                p50_us: 50,
                p95_us: 95,
                p99_us: 99,
            }
        );
        assert!(!budget.within_budget().unwrap());
    }
}
