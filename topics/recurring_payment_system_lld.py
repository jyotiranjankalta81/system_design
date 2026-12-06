"""Low-Level Design (LLD) reference implementation for a Recurring Payment System.

Covers the core interview pillars using Python 3 standard library only:
1. Sharded & Hierarchical Timer Scheduling (`ShardedTimerWheel`):
   - Partitions scheduled tasks across `num_shards` by `hash(sub_id)` and clusters
     into `bucket_minute = fire_at_ts // 60` with deterministic spike-smoothing jitter.
   - Lease + monotonic fencing token claiming prevents zombie/duplicate worker execution.
2. Dual State Machines (`SubscriptionStatus`, `InvoiceStatus`) & Minor-Unit Math:
   - Strictly integer minor-unit (`int` cents) pricing, prorations, and credit carryover.
   - Calendar-anchor month math (`Jan 31 -> Feb 28 -> Mar 31` without anchor drift).
3. Idempotent Billing (`RecurringBillingEngine` + `PaymentClient`):
   - Enforces `UNIQUE (sub_id, period_start)` per cycle invoice.
   - Atomic `OPEN -> PAYMENT_PENDING` lock + deterministic gateway `idempotency_key`
     (`inv_{invoice_id}:att_{attempt_count}`) guarantees zero double-charges.
4. Smart Dunning & Grace Periods (`DunningPolicy`):
   - Hard declines (`STOLEN_CARD`, `INVALID_ACCOUNT`) halt retries immediately.
   - Soft declines (`INSUFFICIENT_FUNDS`, `ISSUER_TIMEOUT`) schedule smart retries
     while preserving product entitlement during the `PAST_DUE` grace period.
5. Transactional Outbox & HMAC-SHA256 Webhooks (`OutboxStore`, `WebhookSigner`).
"""

from __future__ import annotations

import calendar
import datetime
import hashlib
import hmac
import json
import threading
import time
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Domain Enums, Errors & Calendar-Anchor Helpers
# ---------------------------------------------------------------------------


class SubscriptionStatus(Enum):
    TRIALING = "TRIALING"
    ACTIVE = "ACTIVE"
    PAST_DUE = "PAST_DUE"
    PAUSED = "PAUSED"
    UNPAID = "UNPAID"
    CANCELED = "CANCELED"


class InvoiceStatus(Enum):
    DRAFT = "DRAFT"
    OPEN = "OPEN"
    PAYMENT_PENDING = "PAYMENT_PENDING"
    PAID = "PAID"
    UNCOLLECTIBLE = "UNCOLLECTIBLE"
    VOID = "VOID"


class DeclineType(Enum):
    HARD = "HARD"
    SOFT = "SOFT"


class ChargeStatus(Enum):
    PAID = "PAID"
    DECLINED = "DECLINED"
    TIMEOUT_UNKNOWN = "TIMEOUT_UNKNOWN"


class BillingError(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def validate_minor(amount_minor: int, allow_zero: bool = False) -> int:
    if not isinstance(amount_minor, int) or isinstance(amount_minor, bool):
        raise BillingError("INVALID_AMOUNT_TYPE", "Amount must be integer minor units")
    if allow_zero and amount_minor < 0:
        raise BillingError("INVALID_AMOUNT", "Amount must be >= 0")
    if not allow_zero and amount_minor <= 0:
        raise BillingError("INVALID_AMOUNT", "Amount must be > 0")
    return amount_minor


def add_billing_months(ts_utc: int, anchor_day: int, months: int = 1) -> int:
    """Advance UTC epoch timestamp by `months` while preserving original `anchor_day`
    (e.g., Jan 31 -> Feb 28 -> Mar 31, never drifting permanently to the 28th).
    """
    dt = datetime.datetime.fromtimestamp(ts_utc, tz=datetime.timezone.utc)
    total_months = (dt.year * 12 + (dt.month - 1)) + months
    target_year = total_months // 12
    target_month = (total_months % 12) + 1
    max_day = calendar.monthrange(target_year, target_month)[1]
    target_day = min(anchor_day, max_day)
    target_dt = datetime.datetime(
        target_year, target_month, target_day, dt.hour, dt.minute, dt.second, tzinfo=datetime.timezone.utc
    )
    return int(target_dt.timestamp())


# ---------------------------------------------------------------------------
# 2. Sharded & Hierarchical Timer Scheduler (with Lease + Fencing Tokens)
# ---------------------------------------------------------------------------


class TaskType(Enum):
    TRIAL_END = "TRIAL_END"
    RENEWAL = "RENEWAL"
    DUNNING_RETRY = "DUNNING_RETRY"
    GRACE_EXPIRY = "GRACE_EXPIRY"


class TimerState(Enum):
    PENDING = "PENDING"
    LEASED = "LEASED"
    DONE = "DONE"
    CANCELED = "CANCELED"


@dataclass
class TimerTask:
    task_id: str
    shard_id: int
    bucket_minute: int
    fire_at_ts: int
    sub_id: str
    task_type: TaskType
    invoice_id: Optional[str] = None
    state: TimerState = TimerState.PENDING
    lease_owner: Optional[str] = None
    lease_until_ts: int = 0
    fencing_token: int = 0


class ShardedTimerWheel:
    """Sharded time-bucketed timer store with hierarchical minute->second dispatch
    and lease/fencing-token exclusivity across concurrent scheduler workers.
    """

    def __init__(self, num_shards: int = 16, jitter_window_sec: int = 0) -> None:
        self.num_shards = num_shards
        self.jitter_window_sec = jitter_window_sec
        self._shard_locks: List[threading.Lock] = [threading.Lock() for _ in range(num_shards)]
        # shard_id -> bucket_minute -> list of TimerTask
        self._buckets: List[Dict[int, List[TimerTask]]] = [defaultdict(list) for _ in range(num_shards)]
        self._tasks_by_id: Dict[str, TimerTask] = {}

    def shard_for(self, sub_id: str) -> int:
        return int(hashlib.sha256(sub_id.encode("utf-8")).hexdigest(), 16) % self.num_shards

    def deterministic_jitter(self, sub_id: str) -> int:
        if self.jitter_window_sec <= 0:
            return 0
        return int(hashlib.sha256(f"jit:{sub_id}".encode("utf-8")).hexdigest(), 16) % self.jitter_window_sec

    def schedule(
        self,
        sub_id: str,
        task_type: TaskType,
        fire_at_ts: int,
        invoice_id: Optional[str] = None,
        apply_spike_jitter: bool = False,
    ) -> TimerTask:
        effective_ts = fire_at_ts + (self.deterministic_jitter(sub_id) if apply_spike_jitter else 0)
        shard_id = self.shard_for(sub_id)
        bucket = effective_ts // 60
        task = TimerTask(
            task_id=f"tmr_{uuid.uuid4().hex[:12]}",
            shard_id=shard_id,
            bucket_minute=bucket,
            fire_at_ts=effective_ts,
            sub_id=sub_id,
            task_type=task_type,
            invoice_id=invoice_id,
        )
        with self._shard_locks[shard_id]:
            self._buckets[shard_id][bucket].append(task)
            self._tasks_by_id[task.task_id] = task
        return task

    def cancel_for_subscription(self, sub_id: str, task_types: Optional[Set[TaskType]] = None) -> int:
        shard_id = self.shard_for(sub_id)
        canceled = 0
        with self._shard_locks[shard_id]:
            for tasks in self._buckets[shard_id].values():
                for t in tasks:
                    if t.sub_id == sub_id and t.state in (TimerState.PENDING, TimerState.LEASED):
                        if task_types is None or t.task_type in task_types:
                            t.state = TimerState.CANCELED
                            canceled += 1
        return canceled

    def claim_due_tasks(
        self, shard_id: int, now_ts: int, worker_id: str, lease_sec: int = 60
    ) -> List[TimerTask]:
        """Claim due tasks in a specific shard up to `now_ts`, issuing a monotonic fencing token."""
        current_bucket = now_ts // 60
        claimed: List[TimerTask] = []
        with self._shard_locks[shard_id]:
            due_buckets = [b for b in self._buckets[shard_id].keys() if b <= current_bucket]
            for b in sorted(due_buckets):
                for t in self._buckets[shard_id][b]:
                    if t.fire_at_ts > now_ts:
                        continue
                    is_pending = t.state == TimerState.PENDING
                    is_expired_lease = t.state == TimerState.LEASED and t.lease_until_ts <= now_ts
                    if is_pending or is_expired_lease:
                        t.state = TimerState.LEASED
                        t.lease_owner = worker_id
                        t.lease_until_ts = now_ts + lease_sec
                        t.fencing_token += 1
                        claimed.append(
                            TimerTask(
                                task_id=t.task_id,
                                shard_id=t.shard_id,
                                bucket_minute=t.bucket_minute,
                                fire_at_ts=t.fire_at_ts,
                                sub_id=t.sub_id,
                                task_type=t.task_type,
                                invoice_id=t.invoice_id,
                                state=t.state,
                                lease_owner=t.lease_owner,
                                lease_until_ts=t.lease_until_ts,
                                fencing_token=t.fencing_token,
                            )
                        )
        return claimed

    def complete_task(self, task_id: str, fencing_token: int) -> bool:
        """Only the current fencing-token holder may mark the timer DONE."""
        task = self._tasks_by_id.get(task_id)
        if task is None:
            return False
        with self._shard_locks[task.shard_id]:
            if task.fencing_token != fencing_token or task.state == TimerState.CANCELED:
                return False
            task.state = TimerState.DONE
            return True


# ---------------------------------------------------------------------------
# 3. Smart Dunning Policy (Hard vs Soft Declines)
# ---------------------------------------------------------------------------


class DunningPolicy:
    HARD_DECLINES: Set[str] = {
        "STOLEN_CARD",
        "LOST_CARD",
        "FRAUDULENT",
        "INVALID_ACCOUNT",
        "PICKUP_CARD",
        "CURRENCY_NOT_SUPPORTED",
    }

    def __init__(
        self,
        soft_retry_delays_sec: Optional[List[int]] = None,
        issuer_timeout_delay_sec: int = 900,
        grace_period_sec: int = 7 * 86400,
    ) -> None:
        # e.g. +1 day, +2 days, +4 days (3 dunning retries over 7-day grace window)
        self.soft_retry_delays_sec = soft_retry_delays_sec or [86400, 2 * 86400, 4 * 86400]
        self.issuer_timeout_delay_sec = issuer_timeout_delay_sec
        self.grace_period_sec = grace_period_sec

    def classify(self, decline_code: str) -> DeclineType:
        if decline_code.upper() in self.HARD_DECLINES:
            return DeclineType.HARD
        return DeclineType.SOFT

    def next_retry_ts(
        self, attempt_count: int, decline_code: str, now_ts: int, sub_id: str
    ) -> Optional[int]:
        if self.classify(decline_code) == DeclineType.HARD:
            return None
        # `attempt_count` includes the initial cycle attempt (attempt 1)
        retry_idx = attempt_count - 1
        if retry_idx >= len(self.soft_retry_delays_sec):
            return None
        if decline_code.upper() == "ISSUER_TIMEOUT" and retry_idx == 0:
            base_delay = self.issuer_timeout_delay_sec
        else:
            base_delay = self.soft_retry_delays_sec[retry_idx]
        # Deterministic micro-jitter (0..299s) prevents synchronized retry herds
        jitter = int(hashlib.sha256(f"{sub_id}:{attempt_count}".encode("utf-8")).hexdigest(), 16) % 300
        return now_ts + base_delay + jitter


# ---------------------------------------------------------------------------
# 4. Payment Gateway Client Simulator (Idempotent by Charge Key)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ChargeResult:
    status: ChargeStatus
    charge_id: Optional[str] = None
    decline_code: str = ""


class PaymentGatewayClient:
    """Simulates downstream Payment Gateway with strict idempotency_key deduplication."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._idem_cache: Dict[str, ChargeResult] = {}
        self.charge_call_count: int = 0
        # Scriptable customer behaviors: customer_id -> (ChargeStatus, decline_code)
        self.customer_behavior: Dict[str, Tuple[ChargeStatus, str]] = {}

    def charge(
        self, idempotency_key: str, customer_id: str, amount_minor: int, currency: str
    ) -> ChargeResult:
        validate_minor(amount_minor)
        with self._lock:
            if idempotency_key in self._idem_cache:
                return self._idem_cache[idempotency_key]
            self.charge_call_count += 1
            behavior = self.customer_behavior.get(customer_id, (ChargeStatus.PAID, ""))
            status, code = behavior
            res = ChargeResult(
                status=status,
                charge_id=f"ch_{uuid.uuid4().hex[:10]}" if status == ChargeStatus.PAID else None,
                decline_code=code,
            )
            if status != ChargeStatus.TIMEOUT_UNKNOWN:
                self._idem_cache[idempotency_key] = res
            else:
                # Suppose on TIMEOUT_UNKNOWN, the charge actually went through remotely!
                self._idem_cache[idempotency_key] = ChargeResult(
                    ChargeStatus.PAID, f"ch_{uuid.uuid4().hex[:10]}", ""
                )
            return res


# ---------------------------------------------------------------------------
# 5. Subscription, Invoice, Outbox & Webhook Signer
# ---------------------------------------------------------------------------


@dataclass
class Subscription:
    sub_id: str
    customer_id: str
    plan_id: str
    unit_amount_minor: int
    currency: str
    anchor_day: int
    status: SubscriptionStatus
    current_period_start: int
    current_period_end: int
    grace_until_ts: Optional[int] = None
    credit_balance_minor: int = 0
    cancel_at_period_end: bool = False
    version: int = 1

    def has_entitlement(self, now_ts: int) -> bool:
        if self.status in (SubscriptionStatus.TRIALING, SubscriptionStatus.ACTIVE):
            return True
        if self.status == SubscriptionStatus.PAST_DUE and self.grace_until_ts is not None:
            return now_ts < self.grace_until_ts
        return False


@dataclass
class Invoice:
    invoice_id: str
    sub_id: str
    customer_id: str
    period_start: int
    period_end: int
    amount_due_minor: int
    currency: str
    status: InvoiceStatus = InvoiceStatus.OPEN
    attempt_count: int = 0
    last_charge_id: Optional[str] = None
    last_decline_code: str = ""
    version: int = 1


@dataclass
class OutboxWebhook:
    event_id: str
    event_type: str
    payload: Dict[str, Any]
    signature_header: str


class WebhookSigner:
    @staticmethod
    def sign(secret: str, timestamp: int, raw_body: str) -> str:
        digest = hmac.new(
            secret.encode("utf-8"), f"{timestamp}.{raw_body}".encode("utf-8"), hashlib.sha256
        ).hexdigest()
        return f"t={timestamp},v1={digest}"

    @staticmethod
    def verify(secret: str, header: str, raw_body: str, now_ts: int, tolerance_sec: int = 300) -> bool:
        parts = dict(item.split("=", 1) for item in header.split(",") if "=" in item)
        if "t" not in parts or "v1" not in parts:
            return False
        ts = int(parts["t"])
        if abs(now_ts - ts) > tolerance_sec:
            return False
        expected = hmac.new(
            secret.encode("utf-8"), f"{ts}.{raw_body}".encode("utf-8"), hashlib.sha256
        ).hexdigest()
        return hmac.compare_digest(expected, parts["v1"])


# ---------------------------------------------------------------------------
# 6. Recurring Billing Engine
# ---------------------------------------------------------------------------


class RecurringBillingEngine:
    def __init__(
        self,
        scheduler: ShardedTimerWheel,
        payment_client: PaymentGatewayClient,
        dunning_policy: Optional[DunningPolicy] = None,
        webhook_secret: str = "whsec_billing_secret",
    ) -> None:
        self.scheduler = scheduler
        self.payment_client = payment_client
        self.dunning_policy = dunning_policy or DunningPolicy()
        self.webhook_secret = webhook_secret

        self._lock = threading.RLock()
        self._subs: Dict[str, Subscription] = {}
        self._invoices: Dict[str, Invoice] = {}
        # Enforces DB-level UNIQUE(sub_id, period_start)
        self._cycle_invoice_idx: Dict[Tuple[str, int], str] = {}
        self.webhooks: List[OutboxWebhook] = []

    def _emit_webhook(self, event_type: str, payload: Dict[str, Any], now_ts: int) -> None:
        evt_id = f"evt_{uuid.uuid4().hex[:12]}"
        body = json.dumps({"event_id": evt_id, "type": event_type, "data": payload}, sort_keys=True)
        sig = WebhookSigner.sign(self.webhook_secret, now_ts, body)
        self.webhooks.append(OutboxWebhook(evt_id, event_type, payload, sig))

    def create_subscription(
        self,
        customer_id: str,
        plan_id: str,
        unit_amount_minor: int,
        currency: str,
        now_ts: int,
        trial_days: int = 0,
    ) -> Subscription:
        validate_minor(unit_amount_minor)
        dt = datetime.datetime.fromtimestamp(now_ts, tz=datetime.timezone.utc)
        sub_id = f"sub_{uuid.uuid4().hex[:12]}"

        if trial_days > 0:
            period_end = now_ts + trial_days * 86400
            end_dt = datetime.datetime.fromtimestamp(period_end, tz=datetime.timezone.utc)
            sub = Subscription(
                sub_id=sub_id,
                customer_id=customer_id,
                plan_id=plan_id,
                unit_amount_minor=unit_amount_minor,
                currency=currency.upper(),
                anchor_day=end_dt.day,
                status=SubscriptionStatus.TRIALING,
                current_period_start=now_ts,
                current_period_end=period_end,
            )
            with self._lock:
                self._subs[sub_id] = sub
                self._emit_webhook("subscription.created", {"sub_id": sub_id, "status": "TRIALING"}, now_ts)
            self.scheduler.schedule(sub_id, TaskType.TRIAL_END, period_end, apply_spike_jitter=True)
            return Subscription(**sub.__dict__)

        # Immediate first charge
        period_end = add_billing_months(now_ts, dt.day, 1)
        sub = Subscription(
            sub_id=sub_id,
            customer_id=customer_id,
            plan_id=plan_id,
            unit_amount_minor=unit_amount_minor,
            currency=currency.upper(),
            anchor_day=dt.day,
            status=SubscriptionStatus.ACTIVE,
            current_period_start=now_ts,
            current_period_end=period_end,
        )
        with self._lock:
            self._subs[sub_id] = sub
        inv = self._create_or_get_cycle_invoice(sub_id, now_ts, period_end, unit_amount_minor, currency.upper())
        self._attempt_invoice_payment(inv.invoice_id, now_ts, schedule_next_on_paid=False)
        with self._lock:
            cur = self._subs[sub_id]
            if cur.status == SubscriptionStatus.ACTIVE:
                self.scheduler.schedule(sub_id, TaskType.RENEWAL, cur.current_period_end, apply_spike_jitter=True)
            return Subscription(**cur.__dict__)

    def _create_or_get_cycle_invoice(
        self, sub_id: str, period_start: int, period_end: int, raw_amount_minor: int, currency: str
    ) -> Invoice:
        """Idempotent cycle invoice creation enforcing UNIQUE(sub_id, period_start)."""
        with self._lock:
            key = (sub_id, period_start)
            existing_id = self._cycle_invoice_idx.get(key)
            if existing_id is not None:
                return Invoice(**self._invoices[existing_id].__dict__)

            sub = self._subs[sub_id]
            applied_credit = min(sub.credit_balance_minor, raw_amount_minor)
            sub.credit_balance_minor -= applied_credit
            amount_due = raw_amount_minor - applied_credit

            inv = Invoice(
                invoice_id=f"inv_{uuid.uuid4().hex[:12]}",
                sub_id=sub_id,
                customer_id=sub.customer_id,
                period_start=period_start,
                period_end=period_end,
                amount_due_minor=amount_due,
                currency=currency,
                status=InvoiceStatus.PAID if amount_due == 0 else InvoiceStatus.OPEN,
            )
            self._invoices[inv.invoice_id] = inv
            self._cycle_invoice_idx[key] = inv.invoice_id
            return Invoice(**inv.__dict__)

    def change_plan_with_proration(
        self, sub_id: str, new_plan_id: str, new_amount_minor: int, now_ts: int
    ) -> Optional[Invoice]:
        """Exact integer minor-unit proration on mid-cycle upgrade or downgrade."""
        validate_minor(new_amount_minor)
        with self._lock:
            sub = self._subs[sub_id]
            if sub.status != SubscriptionStatus.ACTIVE:
                raise BillingError("INVALID_SUB_STATE", "Only ACTIVE subscriptions can prorate")
            total_sec = sub.current_period_end - sub.current_period_start
            remaining_sec = max(0, sub.current_period_end - now_ts)
            unused_old = (sub.unit_amount_minor * remaining_sec) // total_sec
            cost_new = (new_amount_minor * remaining_sec) // total_sec
            delta = cost_new - unused_old

            sub.plan_id = new_plan_id
            sub.unit_amount_minor = new_amount_minor
            sub.version += 1

            if delta <= 0:
                # Downgrade credit saved for future cycle invoices
                sub.credit_balance_minor += -delta
                return None

            # Upgrade: generate an immediate proration invoice
            inv = Invoice(
                invoice_id=f"inv_pro_{uuid.uuid4().hex[:10]}",
                sub_id=sub_id,
                customer_id=sub.customer_id,
                period_start=now_ts,
                period_end=sub.current_period_end,
                amount_due_minor=delta,
                currency=sub.currency,
                status=InvoiceStatus.OPEN,
            )
            self._invoices[inv.invoice_id] = inv

        self._attempt_invoice_payment(inv.invoice_id, now_ts, schedule_next_on_paid=False)
        with self._lock:
            return Invoice(**self._invoices[inv.invoice_id].__dict__)

    def cancel_subscription(self, sub_id: str, now_ts: int, at_period_end: bool = True) -> Subscription:
        with self._lock:
            sub = self._subs[sub_id]
            if at_period_end:
                sub.cancel_at_period_end = True
            else:
                sub.status = SubscriptionStatus.CANCELED
                sub.grace_until_ts = None
                self.scheduler.cancel_for_subscription(sub_id)
                self._emit_webhook("subscription.canceled", {"sub_id": sub_id}, now_ts)
            sub.version += 1
            return Subscription(**sub.__dict__)

    def pause_subscription(self, sub_id: str, now_ts: int) -> Subscription:
        with self._lock:
            sub = self._subs[sub_id]
            sub.status = SubscriptionStatus.PAUSED
            sub.version += 1
            self.scheduler.cancel_for_subscription(sub_id)
            self._emit_webhook("subscription.paused", {"sub_id": sub_id}, now_ts)
            return Subscription(**sub.__dict__)

    def tick_shard(self, shard_id: int, now_ts: int, worker_id: str) -> int:
        due = self.scheduler.claim_due_tasks(shard_id, now_ts, worker_id)
        processed = 0
        for task in due:
            self._execute_task(task, now_ts)
            self.scheduler.complete_task(task.task_id, task.fencing_token)
            processed += 1
        return processed

    def tick_all(self, now_ts: int, worker_id: str = "worker_0") -> int:
        total = 0
        for s in range(self.scheduler.num_shards):
            total += self.tick_shard(s, now_ts, worker_id)
        return total

    def _execute_task(self, task: TimerTask, now_ts: int) -> None:
        with self._lock:
            sub = self._subs.get(task.sub_id)
            if sub is None or sub.status in (SubscriptionStatus.CANCELED, SubscriptionStatus.PAUSED, SubscriptionStatus.UNPAID):
                return

            if task.task_type in (TaskType.TRIAL_END, TaskType.RENEWAL):
                if sub.cancel_at_period_end:
                    sub.status = SubscriptionStatus.CANCELED
                    self._emit_webhook("subscription.canceled", {"sub_id": sub.sub_id}, now_ts)
                    return
                # Compute next period preserving anchor_day!
                next_start = sub.current_period_end
                next_end = add_billing_months(next_start, sub.anchor_day, 1)
                inv = self._create_or_get_cycle_invoice(
                    sub.sub_id, next_start, next_end, sub.unit_amount_minor, sub.currency
                )
            elif task.task_type == TaskType.DUNNING_RETRY:
                assert task.invoice_id is not None
                inv = Invoice(**self._invoices[task.invoice_id].__dict__)
            elif task.task_type == TaskType.GRACE_EXPIRY:
                if sub.status == SubscriptionStatus.PAST_DUE and sub.grace_until_ts and now_ts >= sub.grace_until_ts:
                    sub.status = SubscriptionStatus.UNPAID
                    if task.invoice_id and task.invoice_id in self._invoices:
                        self._invoices[task.invoice_id].status = InvoiceStatus.UNCOLLECTIBLE
                    self.scheduler.cancel_for_subscription(sub.sub_id, {TaskType.DUNNING_RETRY})
                    self._emit_webhook("subscription.unpaid", {"sub_id": sub.sub_id}, now_ts)
                return
            else:
                return

        self._attempt_invoice_payment(inv.invoice_id, now_ts, schedule_next_on_paid=True)

    def _attempt_invoice_payment(
        self, invoice_id: str, now_ts: int, schedule_next_on_paid: bool
    ) -> None:
        # Phase 1: Atomically claim Invoice OPEN -> PAYMENT_PENDING
        with self._lock:
            inv = self._invoices[invoice_id]
            if inv.status == InvoiceStatus.PAID:
                # Fully covered by credit balance or already paid
                sub = self._subs[inv.sub_id]
                if schedule_next_on_paid:
                    self._advance_active_subscription(sub, inv, now_ts)
                return
            if inv.status != InvoiceStatus.OPEN:
                return  # Already PAYMENT_PENDING, UNCOLLECTIBLE, or VOID
            inv.status = InvoiceStatus.PAYMENT_PENDING
            inv.attempt_count += 1
            attempt_no = inv.attempt_count
            amount_due = inv.amount_due_minor
            currency = inv.currency
            customer_id = inv.customer_id
            sub_id = inv.sub_id

        # Phase 2: Call Payment Gateway outside engine lock with deterministic idempotency key
        idem_key = f"inv_{invoice_id}:att_{attempt_no}"
        res = self.payment_client.charge(idem_key, customer_id, amount_due, currency)
        if res.status == ChargeStatus.TIMEOUT_UNKNOWN:
            # Replay exact same idempotency_key to recover true outcome without double-charging!
            res = self.payment_client.charge(idem_key, customer_id, amount_due, currency)

        # Phase 3: Commit state transitions + Outbox + Dunning/Grace timers
        with self._lock:
            inv = self._invoices[invoice_id]
            sub = self._subs[sub_id]
            if res.status == ChargeStatus.PAID:
                inv.status = InvoiceStatus.PAID
                inv.last_charge_id = res.charge_id
                inv.version += 1
                self._emit_webhook(
                    "invoice.paid",
                    {"invoice_id": invoice_id, "sub_id": sub_id, "amount_minor": amount_due},
                    now_ts,
                )
                if schedule_next_on_paid:
                    self._advance_active_subscription(sub, inv, now_ts)
                return

            # Payment declined
            inv.last_decline_code = res.decline_code
            decline_type = self.dunning_policy.classify(res.decline_code)
            next_retry = self.dunning_policy.next_retry_ts(
                inv.attempt_count, res.decline_code, now_ts, sub_id
            )

            if decline_type == DeclineType.HARD or next_retry is None:
                inv.status = InvoiceStatus.UNCOLLECTIBLE
                sub.status = SubscriptionStatus.UNPAID
                sub.grace_until_ts = None
                self.scheduler.cancel_for_subscription(sub_id)
                self._emit_webhook(
                    "invoice.payment_failed",
                    {"invoice_id": invoice_id, "sub_id": sub_id, "decline": res.decline_code, "final": True},
                    now_ts,
                )
                self._emit_webhook("subscription.unpaid", {"sub_id": sub_id}, now_ts)
                return

            # Soft decline with remaining dunning retries
            inv.status = InvoiceStatus.OPEN
            if sub.status != SubscriptionStatus.PAST_DUE:
                sub.status = SubscriptionStatus.PAST_DUE
                sub.grace_until_ts = now_ts + self.dunning_policy.grace_period_sec
                self.scheduler.schedule(
                    sub_id, TaskType.GRACE_EXPIRY, sub.grace_until_ts, invoice_id=invoice_id
                )
                self._emit_webhook(
                    "subscription.past_due",
                    {"sub_id": sub_id, "grace_until_ts": sub.grace_until_ts},
                    now_ts,
                )

            self.scheduler.schedule(
                sub_id, TaskType.DUNNING_RETRY, next_retry, invoice_id=invoice_id
            )
            self._emit_webhook(
                "invoice.payment_failed",
                {
                    "invoice_id": invoice_id,
                    "sub_id": sub_id,
                    "decline": res.decline_code,
                    "next_retry_ts": next_retry,
                },
                now_ts,
            )

    def _advance_active_subscription(self, sub: Subscription, inv: Invoice, now_ts: int) -> None:
        sub.status = SubscriptionStatus.ACTIVE
        sub.grace_until_ts = None
        sub.current_period_start = inv.period_start
        sub.current_period_end = inv.period_end
        sub.version += 1
        self.scheduler.cancel_for_subscription(sub.sub_id, {TaskType.GRACE_EXPIRY, TaskType.DUNNING_RETRY})
        self.scheduler.schedule(
            sub.sub_id, TaskType.RENEWAL, sub.current_period_end, apply_spike_jitter=True
        )

    def get_subscription(self, sub_id: str) -> Subscription:
        with self._lock:
            return Subscription(**self._subs[sub_id].__dict__)

    def get_invoice(self, invoice_id: str) -> Invoice:
        with self._lock:
            return Invoice(**self._invoices[invoice_id].__dict__)


# ---------------------------------------------------------------------------
# 7. Comprehensive Self-Tests
# ---------------------------------------------------------------------------


def run_tests() -> None:
    scheduler = ShardedTimerWheel(num_shards=8, jitter_window_sec=60)
    gw = PaymentGatewayClient()
    dunning = DunningPolicy(
        soft_retry_delays_sec=[86400, 2 * 86400],
        issuer_timeout_delay_sec=900,
        grace_period_sec=5 * 86400,
    )
    engine = RecurringBillingEngine(scheduler, gw, dunning, webhook_secret="whsec_test_999")

    # 1. Calendar-anchor preservation: Jan 31 -> Feb 28 -> Mar 31 (leap/non-leap safe)
    jan_31 = int(datetime.datetime(2026, 1, 31, 0, 0, 0, tzinfo=datetime.timezone.utc).timestamp())
    feb_28 = add_billing_months(jan_31, anchor_day=31, months=1)
    mar_31 = add_billing_months(feb_28, anchor_day=31, months=1)
    assert datetime.datetime.fromtimestamp(feb_28, tz=datetime.timezone.utc).day == 28
    assert datetime.datetime.fromtimestamp(mar_31, tz=datetime.timezone.utc).day == 31

    # 2. Trial -> Active conversion + spike-jittered renewal
    sub1 = engine.create_subscription("cus_alice", "pro_monthly", 1999, "USD", now_ts=jan_31, trial_days=7)
    assert sub1.status == SubscriptionStatus.TRIALING and sub1.has_entitlement(jan_31)
    trial_end_ts = sub1.current_period_end + 120  # +120s covers up to 60s jitter
    fired = engine.tick_all(trial_end_ts)
    assert fired == 1
    sub1_after = engine.get_subscription(sub1.sub_id)
    assert sub1_after.status == SubscriptionStatus.ACTIVE
    assert gw.charge_call_count == 1

    # 3. Concurrent worker race on same shard never double-bills!
    calls_before = gw.charge_call_count
    sub_race = engine.create_subscription("cus_race", "pro_monthly", 1500, "USD", now_ts=jan_31)
    assert gw.charge_call_count == calls_before + 1
    due_ts = sub_race.current_period_end + 120

    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(lambda w: engine.tick_all(due_ts, worker_id=f"w_{w}"), range(6)))

    assert gw.charge_call_count == calls_before + 2  # Exactly 1 renewal charge across 6 workers!

    # 4. Soft Decline -> PAST_DUE (Grace Period retains entitlement) -> Smart Dunning Recovery!
    gw.customer_behavior["cus_bob"] = (ChargeStatus.DECLINED, "INSUFFICIENT_FUNDS")
    sub_bob = engine.create_subscription("cus_bob", "pro_monthly", 2500, "USD", now_ts=jan_31)
    assert sub_bob.status == SubscriptionStatus.PAST_DUE
    assert sub_bob.has_entitlement(jan_31 + 3600)  # Grace period active!

    # Bob deposits funds before dunning retry (+1 day + jitter)
    gw.customer_behavior["cus_bob"] = (ChargeStatus.PAID, "")
    engine.tick_all(jan_31 + 86400 + 400)
    sub_bob_recovered = engine.get_subscription(sub_bob.sub_id)
    assert sub_bob_recovered.status == SubscriptionStatus.ACTIVE

    # 5. Soft Decline exhausting retries -> GRACE_EXPIRY revokes entitlement -> UNPAID
    gw.customer_behavior["cus_carl"] = (ChargeStatus.DECLINED, "INSUFFICIENT_FUNDS")
    sub_carl = engine.create_subscription("cus_carl", "pro_monthly", 2500, "USD", now_ts=jan_31)
    assert sub_carl.status == SubscriptionStatus.PAST_DUE
    # Advance through all retry windows + past 5-day grace period
    engine.tick_all(jan_31 + 86400 + 400)
    engine.tick_all(jan_31 + 3 * 86400 + 800)
    engine.tick_all(jan_31 + 6 * 86400)
    sub_carl_end = engine.get_subscription(sub_carl.sub_id)
    assert sub_carl_end.status == SubscriptionStatus.UNPAID
    assert not sub_carl_end.has_entitlement(jan_31 + 6 * 86400)

    # 6. Hard Decline (STOLEN_CARD) stops immediately with zero retries!
    calls_before_hard = gw.charge_call_count
    gw.customer_behavior["cus_dave"] = (ChargeStatus.DECLINED, "STOLEN_CARD")
    sub_dave = engine.create_subscription("cus_dave", "pro_monthly", 2500, "USD", now_ts=jan_31)
    assert sub_dave.status == SubscriptionStatus.UNPAID
    assert gw.charge_call_count == calls_before_hard + 1
    engine.tick_all(jan_31 + 10 * 86400)
    assert gw.charge_call_count == calls_before_hard + 1  # Zero retry attempts!

    # 7. Exact integer proration on mid-cycle upgrade & downgrade credit
    t0 = 1_700_000_000
    sub_pro = engine.create_subscription("cus_pro", "basic_1000", 1000, "USD", now_ts=t0)
    midpoint = (sub_pro.current_period_start + sub_pro.current_period_end) // 2
    pro_inv = engine.change_plan_with_proration(sub_pro.sub_id, "plus_3000", 3000, now_ts=midpoint)
    assert pro_inv is not None and pro_inv.status == InvoiceStatus.PAID
    assert pro_inv.amount_due_minor == 1000  # Half of (3000 - 1000) = 1000 cents!

    # Downgrade gives credit balance instead of negative charge
    down_inv = engine.change_plan_with_proration(sub_pro.sub_id, "basic_1000", 1000, now_ts=midpoint)
    assert down_inv is None
    assert engine.get_subscription(sub_pro.sub_id).credit_balance_minor == 1000

    # 8. Gateway TIMEOUT_UNKNOWN recovers via exact same idempotency_key (no double charge)
    gw.customer_behavior["cus_timeout"] = (ChargeStatus.TIMEOUT_UNKNOWN, "")
    sub_to = engine.create_subscription("cus_timeout", "pro_monthly", 1200, "USD", now_ts=t0)
    assert sub_to.status == SubscriptionStatus.ACTIVE

    # 9. HMAC-SHA256 Webhook verification
    assert len(engine.webhooks) > 0
    last_evt = engine.webhooks[-1]
    raw_payload = json.dumps(
        {"event_id": last_evt.event_id, "type": last_evt.event_type, "data": last_evt.payload},
        sort_keys=True,
    )
    ts_part = int(last_evt.signature_header.split(",")[0].split("=")[1])
    assert WebhookSigner.verify("whsec_test_999", last_evt.signature_header, raw_payload, now_ts=ts_part)
    assert not WebhookSigner.verify("wrong_secret", last_evt.signature_header, raw_payload, now_ts=ts_part)

    print("ALL RECURRING PAYMENT SYSTEM LLD TESTS PASSED! Idempotent billing & dunning verified.")


if __name__ == "__main__":
    run_tests()
