"""Low-Level Design (LLD) reference implementation for a Payment Gateway.

Covers the core interview pillars using Python 3 standard library only:
1. Strict Idempotency (`IdempotencyStore`):
   - Per-(merchant_id, idempotency_key) atomic lock/state (`IN_PROGRESS`, `COMPLETED`).
   - Payload SHA-256 hash verification: exact replay returns cached response;
     mutated payload with same key fails with 422; concurrent duplicate returns 409.
2. Auth / Capture / Void / Refund State Machine (`PaymentStateMachine`) + Minor-Unit Math:
   - All monetary values are integer minor units (`int` cents/paise) — NEVER `float`.
   - Optimistic concurrency version checks (`version`) & strict transition table.
   - Supports partial capture, void of uncaptured auth, and multiple partial refunds.
3. Smart PSP Routing & Safe Retries (`PspRouter`, `PspAdapter`, `CircuitBreaker`):
   - Scores healthy PSPs by success rate, fee bps, and latency; trips CircuitBreaker on outages.
   - Failover to backup PSP ONLY on deterministic pre-execution failures (`503`/connect);
     network read timeouts enter `AUTHORIZING_UNKNOWN` and resolve via `query_status()`.
4. Double-Entry Ledger & Transactional Outbox (`LedgerService`, `OutboxStore`, `OutboxRelay`):
   - Atomic unit-of-work commits payment state + balanced debit/credit entries + outbox event.
   - `verify_zero_sum()` proves SUM(DEBIT) == SUM(CREDIT) per currency.
5. HMAC-SHA256 Webhook Signing & Replay Protection (`WebhookSigner`, `WebhookDispatcher`):
   - Constant-time `hmac.compare_digest` verification and timestamp tolerance window.
6. 3-Way Reconciliation (`ReconciliationEngine`):
   - Compares Internal Ledger vs PSP Settlement Report vs Bank Deposit totals.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import random
import threading
import time
import uuid
from abc import ABC, abstractmethod
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Domain Enums, Errors & Minor-Unit Money Validation
# ---------------------------------------------------------------------------


class PaymentStatus(Enum):
    CREATED = "CREATED"
    AUTHORIZING = "AUTHORIZING"
    AUTHORIZING_UNKNOWN = "AUTHORIZING_UNKNOWN"
    AUTHORIZED = "AUTHORIZED"
    CAPTURING = "CAPTURING"
    CAPTURING_UNKNOWN = "CAPTURING_UNKNOWN"
    CAPTURED = "CAPTURED"
    PARTIALLY_REFUNDED = "PARTIALLY_REFUNDED"
    REFUNDED = "REFUNDED"
    VOIDED = "VOIDED"
    FAILED = "FAILED"


class PspOutcome(Enum):
    SUCCESS = "SUCCESS"
    DECLINED = "DECLINED"             # Card declined (insufficient funds, etc.) — do not retry
    PRE_EXEC_ERROR = "PRE_EXEC_ERROR" # Safe to failover/retry (503 / connect failure before PSP processed)
    TIMEOUT_UNKNOWN = "TIMEOUT_UNKNOWN"  # Read timeout — NEVER failover to another PSP!


class LedgerDirection(Enum):
    DEBIT = "DEBIT"
    CREDIT = "CREDIT"


class GatewayError(Exception):
    def __init__(self, status_code: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message


def validate_minor_amount(amount_minor: int, label: str = "amount_minor") -> int:
    if not isinstance(amount_minor, int) or isinstance(amount_minor, bool):
        raise GatewayError(400, "INVALID_AMOUNT_TYPE", f"{label} must be integer minor units")
    if amount_minor <= 0:
        raise GatewayError(400, "INVALID_AMOUNT", f"{label} must be > 0")
    return amount_minor


def canonical_hash(payload: Dict[str, Any]) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


# ---------------------------------------------------------------------------
# 2. Payment State Machine
# ---------------------------------------------------------------------------


class PaymentStateMachine:
    ALLOWED_TRANSITIONS: Dict[PaymentStatus, Set[PaymentStatus]] = {
        PaymentStatus.CREATED: {PaymentStatus.AUTHORIZING},
        PaymentStatus.AUTHORIZING: {
            PaymentStatus.AUTHORIZED,
            PaymentStatus.FAILED,
            PaymentStatus.AUTHORIZING_UNKNOWN,
        },
        PaymentStatus.AUTHORIZING_UNKNOWN: {
            PaymentStatus.AUTHORIZED,
            PaymentStatus.FAILED,
        },
        PaymentStatus.AUTHORIZED: {
            PaymentStatus.CAPTURING,
            PaymentStatus.VOIDED,
        },
        PaymentStatus.CAPTURING: {
            PaymentStatus.CAPTURED,
            PaymentStatus.AUTHORIZED,       # Revert if pre-exec capture error
            PaymentStatus.CAPTURING_UNKNOWN,
        },
        PaymentStatus.CAPTURING_UNKNOWN: {
            PaymentStatus.CAPTURED,
            PaymentStatus.AUTHORIZED,
        },
        PaymentStatus.CAPTURED: {
            PaymentStatus.PARTIALLY_REFUNDED,
            PaymentStatus.REFUNDED,
        },
        PaymentStatus.PARTIALLY_REFUNDED: {
            PaymentStatus.PARTIALLY_REFUNDED,
            PaymentStatus.REFUNDED,
        },
        PaymentStatus.REFUNDED: set(),
        PaymentStatus.VOIDED: set(),
        PaymentStatus.FAILED: set(),
    }

    @classmethod
    def assert_transition(cls, current: PaymentStatus, target: PaymentStatus) -> None:
        allowed = cls.ALLOWED_TRANSITIONS.get(current, set())
        if target not in allowed:
            raise GatewayError(
                409,
                "INVALID_STATE_TRANSITION",
                f"Cannot transition payment from {current.value} to {target.value}",
            )


# ---------------------------------------------------------------------------
# 3. Core Entities & Idempotency Store
# ---------------------------------------------------------------------------


@dataclass
class PaymentRecord:
    payment_id: str
    merchant_id: str
    amount_minor: int
    currency: str
    payment_method_token: str
    status: PaymentStatus = PaymentStatus.CREATED
    captured_minor: int = 0
    refunded_minor: int = 0
    psp_name: Optional[str] = None
    psp_txn_id: Optional[str] = None
    last_psp_idem_key: Optional[str] = None
    version: int = 1
    created_at: float = field(default_factory=time.time)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "payment_id": self.payment_id,
            "merchant_id": self.merchant_id,
            "amount_minor": self.amount_minor,
            "captured_minor": self.captured_minor,
            "refunded_minor": self.refunded_minor,
            "currency": self.currency,
            "status": self.status.value,
            "psp_name": self.psp_name,
            "psp_txn_id": self.psp_txn_id,
            "version": self.version,
        }


class IdemState(Enum):
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"


@dataclass
class IdempotencyRecord:
    merchant_id: str
    idem_key: str
    request_hash: str
    state: IdemState
    status_code: int = 0
    response_body: Optional[Dict[str, Any]] = None
    expires_at: float = 0.0


class IdempotencyStore:
    """Thread-safe idempotency gate with payload-hash verification."""

    def __init__(self, ttl_sec: float = 86400.0) -> None:
        self._ttl_sec = ttl_sec
        self._lock = threading.Lock()
        self._records: Dict[Tuple[str, str], IdempotencyRecord] = {}

    def acquire(
        self, merchant_id: str, idem_key: str, request_hash: str, now: Optional[float] = None
    ) -> Optional[Tuple[int, Dict[str, Any]]]:
        """Returns cached (status_code, response_body) on exact COMPLETED replay,
        or None if lock was acquired for fresh execution.
        Raises 422 on payload mismatch or 409 if another request is IN_PROGRESS.
        """
        if not idem_key:
            raise GatewayError(400, "MISSING_IDEMPOTENCY_KEY", "Idempotency-Key header is required")
        ts = now if now is not None else time.time()
        composite = (merchant_id, idem_key)
        with self._lock:
            existing = self._records.get(composite)
            if existing is not None and existing.expires_at > ts:
                if existing.request_hash != request_hash:
                    raise GatewayError(
                        422,
                        "IDEMPOTENCY_PAYLOAD_MISMATCH",
                        "Idempotency-Key reused with different request parameters",
                    )
                if existing.state == IdemState.IN_PROGRESS:
                    raise GatewayError(
                        409,
                        "IDEMPOTENCY_CONFLICT",
                        "Request with this Idempotency-Key is currently in progress",
                    )
                return existing.status_code, dict(existing.response_body or {})

            self._records[composite] = IdempotencyRecord(
                merchant_id=merchant_id,
                idem_key=idem_key,
                request_hash=request_hash,
                state=IdemState.IN_PROGRESS,
                expires_at=ts + self._ttl_sec,
            )
            return None

    def complete(
        self, merchant_id: str, idem_key: str, status_code: int, response_body: Dict[str, Any]
    ) -> None:
        composite = (merchant_id, idem_key)
        with self._lock:
            rec = self._records.get(composite)
            if rec is None:
                return
            rec.state = IdemState.COMPLETED
            rec.status_code = status_code
            rec.response_body = dict(response_body)

    def release_on_infra_error(self, merchant_id: str, idem_key: str) -> None:
        """Release IN_PROGRESS lock only if no irreversible state was committed."""
        composite = (merchant_id, idem_key)
        with self._lock:
            rec = self._records.get(composite)
            if rec is not None and rec.state == IdemState.IN_PROGRESS:
                del self._records[composite]


# ---------------------------------------------------------------------------
# 4. Double-Entry Ledger & Transactional Outbox
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class LedgerEntry:
    entry_id: str
    txn_group_id: str
    payment_id: str
    account_id: str
    direction: LedgerDirection
    amount_minor: int
    currency: str
    created_at: float


class LedgerService:
    """Append-only double-entry accounting ledger."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._entries: List[LedgerEntry] = []

    def post_transfer(
        self,
        txn_group_id: str,
        payment_id: str,
        debit_account: str,
        credit_account: str,
        amount_minor: int,
        currency: str,
    ) -> None:
        validate_minor_amount(amount_minor)
        now = time.time()
        e_debit = LedgerEntry(
            entry_id=f"le_{uuid.uuid4().hex[:12]}",
            txn_group_id=txn_group_id,
            payment_id=payment_id,
            account_id=debit_account,
            direction=LedgerDirection.DEBIT,
            amount_minor=amount_minor,
            currency=currency,
            created_at=now,
        )
        e_credit = LedgerEntry(
            entry_id=f"le_{uuid.uuid4().hex[:12]}",
            txn_group_id=txn_group_id,
            payment_id=payment_id,
            account_id=credit_account,
            direction=LedgerDirection.CREDIT,
            amount_minor=amount_minor,
            currency=currency,
            created_at=now,
        )
        with self._lock:
            self._entries.extend([e_debit, e_credit])

    def account_balance_minor(self, account_id: str, currency: str) -> int:
        """Net credit - debit balance for payable/revenue accounts."""
        with self._lock:
            bal = 0
            for e in self._entries:
                if e.account_id == account_id and e.currency == currency:
                    bal += e.amount_minor if e.direction == LedgerDirection.CREDIT else -e.amount_minor
            return bal

    def verify_zero_sum(self) -> bool:
        """Accounting invariant: per currency and per txn_group_id, SUM(DEBIT) == SUM(CREDIT)."""
        with self._lock:
            by_currency: Dict[str, int] = defaultdict(int)
            by_group: Dict[str, int] = defaultdict(int)
            for e in self._entries:
                delta = e.amount_minor if e.direction == LedgerDirection.CREDIT else -e.amount_minor
                by_currency[e.currency] += delta
                by_group[e.txn_group_id] += delta
            return all(v == 0 for v in by_currency.values()) and all(
                v == 0 for v in by_group.values()
            )

    def entries_for_payment(self, payment_id: str) -> List[LedgerEntry]:
        with self._lock:
            return [e for e in self._entries if e.payment_id == payment_id]


@dataclass
class OutboxEvent:
    event_id: str
    aggregate_id: str
    merchant_id: str
    event_type: str
    payload: Dict[str, Any]
    published: bool = False
    created_at: float = field(default_factory=time.time)


class OutboxStore:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._events: List[OutboxEvent] = []

    def append(
        self, aggregate_id: str, merchant_id: str, event_type: str, payload: Dict[str, Any]
    ) -> OutboxEvent:
        evt = OutboxEvent(
            event_id=f"evt_{uuid.uuid4().hex[:12]}",
            aggregate_id=aggregate_id,
            merchant_id=merchant_id,
            event_type=event_type,
            payload=dict(payload),
        )
        with self._lock:
            self._events.append(evt)
        return evt

    def fetch_unpublished(self, limit: int = 100) -> List[OutboxEvent]:
        with self._lock:
            return [e for e in self._events if not e.published][:limit]

    def mark_published(self, event_id: str) -> None:
        with self._lock:
            for e in self._events:
                if e.event_id == event_id:
                    e.published = True
                    return


# ---------------------------------------------------------------------------
# 5. Smart PSP Routing, Circuit Breaker & Adapters
# ---------------------------------------------------------------------------


@dataclass
class PspResponse:
    outcome: PspOutcome
    psp_name: str
    psp_txn_id: Optional[str] = None
    reason: str = ""


class PspAdapter(ABC):
    def __init__(self, name: str, fee_bps: int, base_auth_rate: float, avg_latency_ms: int) -> None:
        self.name = name
        self.fee_bps = fee_bps
        self.base_auth_rate = base_auth_rate
        self.avg_latency_ms = avg_latency_ms

    @abstractmethod
    def authorize(
        self, psp_idem_key: str, amount_minor: int, currency: str, token: str
    ) -> PspResponse: ...

    @abstractmethod
    def capture(self, psp_txn_id: str, psp_idem_key: str, amount_minor: int) -> PspResponse: ...

    @abstractmethod
    def void(self, psp_txn_id: str, psp_idem_key: str) -> PspResponse: ...

    @abstractmethod
    def refund(self, psp_txn_id: str, psp_idem_key: str, amount_minor: int) -> PspResponse: ...

    @abstractmethod
    def query_status(self, psp_idem_key: str) -> PspResponse: ...


class SimulatedPspAdapter(PspAdapter):
    """Deterministic/scriptable PSP simulator for testing happy paths, pre-exec errors, and timeouts."""

    def __init__(
        self,
        name: str,
        fee_bps: int = 290,
        base_auth_rate: float = 0.97,
        avg_latency_ms: int = 250,
    ) -> None:
        super().__init__(name, fee_bps, base_auth_rate, avg_latency_ms)
        self._lock = threading.Lock()
        self._idem_results: Dict[str, PspResponse] = {}
        self._txns: Dict[str, Dict[str, Any]] = {}
        self.forced_auth_behavior: Optional[PspOutcome] = None
        self.forced_capture_behavior: Optional[PspOutcome] = None
        self.timeout_actually_succeeded: bool = True

    def authorize(
        self, psp_idem_key: str, amount_minor: int, currency: str, token: str
    ) -> PspResponse:
        with self._lock:
            if psp_idem_key in self._idem_results:
                return self._idem_results[psp_idem_key]

            behavior = self.forced_auth_behavior
            if token == "pm_tok_declined":
                resp = PspResponse(PspOutcome.DECLINED, self.name, None, "insufficient_funds")
                self._idem_results[psp_idem_key] = resp
                return resp

            if behavior == PspOutcome.PRE_EXEC_ERROR:
                # Did not record txn at PSP; safe to retry or failover
                return PspResponse(PspOutcome.PRE_EXEC_ERROR, self.name, None, "503_service_unavailable")

            if behavior == PspOutcome.TIMEOUT_UNKNOWN:
                # Might have succeeded remotely even though caller saw read timeout!
                if self.timeout_actually_succeeded:
                    txn_id = f"{self.name}_ch_{uuid.uuid4().hex[:10]}"
                    self._txns[txn_id] = {"authorized": amount_minor, "captured": 0, "refunded": 0}
                    self._idem_results[psp_idem_key] = PspResponse(
                        PspOutcome.SUCCESS, self.name, txn_id, "authorized_remotely"
                    )
                else:
                    self._idem_results[psp_idem_key] = PspResponse(
                        PspOutcome.DECLINED, self.name, None, "timed_out_before_auth"
                    )
                return PspResponse(PspOutcome.TIMEOUT_UNKNOWN, self.name, None, "read_timeout")

            txn_id = f"{self.name}_ch_{uuid.uuid4().hex[:10]}"
            self._txns[txn_id] = {"authorized": amount_minor, "captured": 0, "refunded": 0}
            resp = PspResponse(PspOutcome.SUCCESS, self.name, txn_id, "authorized")
            self._idem_results[psp_idem_key] = resp
            return resp

    def capture(self, psp_txn_id: str, psp_idem_key: str, amount_minor: int) -> PspResponse:
        with self._lock:
            if psp_idem_key in self._idem_results:
                return self._idem_results[psp_idem_key]
            if self.forced_capture_behavior == PspOutcome.PRE_EXEC_ERROR:
                return PspResponse(PspOutcome.PRE_EXEC_ERROR, self.name, psp_txn_id, "503_unavailable")
            txn = self._txns.get(psp_txn_id)
            if txn is None or amount_minor > txn["authorized"]:
                resp = PspResponse(PspOutcome.DECLINED, self.name, psp_txn_id, "invalid_capture_amount")
                self._idem_results[psp_idem_key] = resp
                return resp
            txn["captured"] += amount_minor
            resp = PspResponse(PspOutcome.SUCCESS, self.name, psp_txn_id, "captured")
            self._idem_results[psp_idem_key] = resp
            return resp

    def void(self, psp_txn_id: str, psp_idem_key: str) -> PspResponse:
        with self._lock:
            if psp_idem_key in self._idem_results:
                return self._idem_results[psp_idem_key]
            txn = self._txns.get(psp_txn_id)
            if txn is None or txn["captured"] > 0:
                resp = PspResponse(PspOutcome.DECLINED, self.name, psp_txn_id, "already_captured")
            else:
                txn["authorized"] = 0
                resp = PspResponse(PspOutcome.SUCCESS, self.name, psp_txn_id, "voided")
            self._idem_results[psp_idem_key] = resp
            return resp

    def refund(self, psp_txn_id: str, psp_idem_key: str, amount_minor: int) -> PspResponse:
        with self._lock:
            if psp_idem_key in self._idem_results:
                return self._idem_results[psp_idem_key]
            txn = self._txns.get(psp_txn_id)
            if txn is None or txn["refunded"] + amount_minor > txn["captured"]:
                resp = PspResponse(PspOutcome.DECLINED, self.name, psp_txn_id, "exceeds_captured")
            else:
                txn["refunded"] += amount_minor
                resp = PspResponse(PspOutcome.SUCCESS, self.name, psp_txn_id, "refunded")
            self._idem_results[psp_idem_key] = resp
            return resp

    def query_status(self, psp_idem_key: str) -> PspResponse:
        with self._lock:
            return self._idem_results.get(
                psp_idem_key, PspResponse(PspOutcome.DECLINED, self.name, None, "not_found")
            )


class CircuitState(Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class CircuitBreaker:
    def __init__(self, failure_threshold: int = 3, cooldown_sec: float = 30.0) -> None:
        self.failure_threshold = failure_threshold
        self.cooldown_sec = cooldown_sec
        self._lock = threading.Lock()
        self._state = CircuitState.CLOSED
        self._failures = 0
        self._opened_at = 0.0

    def allow_request(self, now: Optional[float] = None) -> bool:
        ts = now if now is not None else time.time()
        with self._lock:
            if self._state == CircuitState.CLOSED:
                return True
            if self._state == CircuitState.OPEN:
                if ts - self._opened_at >= self.cooldown_sec:
                    self._state = CircuitState.HALF_OPEN
                    return True
                return False
            return True  # HALF_OPEN probe

    def record_success(self) -> None:
        with self._lock:
            self._failures = 0
            self._state = CircuitState.CLOSED

    def record_infra_failure(self, now: Optional[float] = None) -> None:
        ts = now if now is not None else time.time()
        with self._lock:
            self._failures += 1
            if self._failures >= self.failure_threshold:
                self._state = CircuitState.OPEN
                self._opened_at = ts

    @property
    def state(self) -> CircuitState:
        with self._lock:
            return self._state


class PspRouter:
    """Selects optimal healthy PSP using weighted score (auth_rate, fee_bps, latency)."""

    def __init__(self, adapters: List[PspAdapter]) -> None:
        if not adapters:
            raise ValueError("At least one PSP adapter required")
        self._adapters: Dict[str, PspAdapter] = {a.name: a for a in adapters}
        self._breakers: Dict[str, CircuitBreaker] = {a.name: CircuitBreaker() for a in adapters}

    def ranked_candidates(self, now: Optional[float] = None) -> List[PspAdapter]:
        candidates = []
        for name, adapter in self._adapters.items():
            if self._breakers[name].allow_request(now):
                score = (
                    adapter.base_auth_rate * 1000.0
                    - adapter.fee_bps * 0.1
                    - adapter.avg_latency_ms * 0.02
                )
                candidates.append((score, adapter))
        candidates.sort(key=lambda item: item[0], reverse=True)
        return [a for _, a in candidates]

    def get_adapter(self, name: str) -> PspAdapter:
        if name not in self._adapters:
            raise GatewayError(500, "UNKNOWN_PSP", f"PSP {name} is not registered")
        return self._adapters[name]

    def breaker(self, name: str) -> CircuitBreaker:
        return self._breakers[name]


# ---------------------------------------------------------------------------
# 6. Webhook Signing, Verification & Outbox Relay
# ---------------------------------------------------------------------------


class WebhookSigner:
    """HMAC-SHA256 webhook signer and verifier with replay-window protection."""

    @staticmethod
    def sign(secret: str, timestamp: int, raw_body: str) -> str:
        signed_payload = f"{timestamp}.{raw_body}".encode("utf-8")
        digest = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
        return f"t={timestamp},v1={digest}"

    @staticmethod
    def verify(
        secret: str,
        signature_header: str,
        raw_body: str,
        tolerance_sec: int = 300,
        now: Optional[int] = None,
    ) -> bool:
        parts: Dict[str, str] = {}
        for item in signature_header.split(","):
            if "=" in item:
                k, v = item.strip().split("=", 1)
                parts[k] = v
        if "t" not in parts or "v1" not in parts:
            return False
        try:
            ts = int(parts["t"])
        except ValueError:
            return False

        current_ts = int(time.time()) if now is None else now
        if abs(current_ts - ts) > tolerance_sec:
            return False

        expected_sig = hmac.new(
            secret.encode("utf-8"), f"{ts}.{raw_body}".encode("utf-8"), hashlib.sha256
        ).hexdigest()
        return hmac.compare_digest(expected_sig, parts["v1"])


class WebhookDispatcher:
    def __init__(self, merchant_secrets: Dict[str, str]) -> None:
        self._secrets = merchant_secrets
        self.delivered_webhooks: List[Tuple[str, str, str]] = []  # (merchant_id, sig_header, raw_body)

    def dispatch(self, event: OutboxEvent) -> bool:
        secret = self._secrets.get(event.merchant_id)
        if not secret:
            return False
        raw_body = json.dumps(
            {
                "event_id": event.event_id,
                "event_type": event.event_type,
                "aggregate_id": event.aggregate_id,
                "data": event.payload,
            },
            sort_keys=True,
        )
        sig = WebhookSigner.sign(secret, int(time.time()), raw_body)
        self.delivered_webhooks.append((event.merchant_id, sig, raw_body))
        return True


class OutboxRelay:
    def __init__(self, outbox: OutboxStore, dispatcher: WebhookDispatcher) -> None:
        self._outbox = outbox
        self._dispatcher = dispatcher

    def pump_once(self) -> int:
        events = self._outbox.fetch_unpublished()
        count = 0
        for evt in events:
            if self._dispatcher.dispatch(evt):
                self._outbox.mark_published(evt.event_id)
                count += 1
        return count


# ---------------------------------------------------------------------------
# 7. Payment Gateway Orchestrator
# ---------------------------------------------------------------------------


class PaymentGateway:
    """Orchestrates Idempotency, 3-Phase DB/PSP execution, State Machine, Ledger & Outbox."""

    def __init__(
        self,
        router: PspRouter,
        idem_store: Optional[IdempotencyStore] = None,
        ledger: Optional[LedgerService] = None,
        outbox: Optional[OutboxStore] = None,
        fee_bps: int = 290,
        max_pre_exec_retries: int = 2,
    ) -> None:
        self.router = router
        self.idem_store = idem_store or IdempotencyStore()
        self.ledger = ledger or LedgerService()
        self.outbox = outbox or OutboxStore()
        self.fee_bps = fee_bps
        self.max_pre_exec_retries = max_pre_exec_retries
        self._db_lock = threading.Lock()
        self._payments: Dict[str, PaymentRecord] = {}
        self._processed_inbound_events: Set[str] = set()

    def _get_payment_copy(self, payment_id: str) -> PaymentRecord:
        with self._db_lock:
            rec = self._payments.get(payment_id)
            if rec is None:
                raise GatewayError(404, "PAYMENT_NOT_FOUND", f"Unknown payment {payment_id}")
            return PaymentRecord(**rec.__dict__)

    def authorize(
        self,
        merchant_id: str,
        amount_minor: int,
        currency: str,
        payment_method_token: str,
        idem_key: str,
        auto_capture: bool = False,
    ) -> Tuple[int, Dict[str, Any]]:
        validate_minor_amount(amount_minor)
        req_hash = canonical_hash(
            {
                "op": "authorize",
                "merchant_id": merchant_id,
                "amount_minor": amount_minor,
                "currency": currency,
                "token": payment_method_token,
                "auto_capture": auto_capture,
            }
        )
        cached = self.idem_store.acquire(merchant_id, idem_key, req_hash)
        if cached is not None:
            return cached

        # Phase A: Pre-call commit (no DB lock held across PSP HTTP call!)
        payment_id = f"pay_{uuid.uuid4().hex[:12]}"
        with self._db_lock:
            rec = PaymentRecord(
                payment_id=payment_id,
                merchant_id=merchant_id,
                amount_minor=amount_minor,
                currency=currency.upper(),
                payment_method_token=payment_method_token,
                status=PaymentStatus.AUTHORIZING,
                version=1,
            )
            self._payments[payment_id] = rec

        # Phase B: Call PSP Router (failover ONLY on PRE_EXEC_ERROR, NEVER on TIMEOUT_UNKNOWN)
        candidates = self.router.ranked_candidates()
        if not candidates:
            self._transition_failed(payment_id, 1, "NO_HEALTHY_PSP")
            self.idem_store.release_on_infra_error(merchant_id, idem_key)
            raise GatewayError(503, "NO_HEALTHY_PSP", "All payment providers unavailable")

        psp_resp: Optional[PspResponse] = None
        used_psp_idem_key: Optional[str] = None

        for idx, adapter in enumerate(candidates[: self.max_pre_exec_retries + 1]):
            psp_idem_key = f"{payment_id}:auth:{adapter.name}"
            used_psp_idem_key = psp_idem_key
            psp_resp = adapter.authorize(psp_idem_key, amount_minor, currency.upper(), payment_method_token)
            if psp_resp.outcome == PspOutcome.SUCCESS:
                self.router.breaker(adapter.name).record_success()
                break
            elif psp_resp.outcome == PspOutcome.DECLINED:
                self.router.breaker(adapter.name).record_success()  # Card decline != PSP outage
                break
            elif psp_resp.outcome == PspOutcome.PRE_EXEC_ERROR:
                self.router.breaker(adapter.name).record_infra_failure()
                if idx > 0:
                    time.sleep(0.001 * (2**idx) + random.uniform(0, 0.001))
                continue
            elif psp_resp.outcome == PspOutcome.TIMEOUT_UNKNOWN:
                self.router.breaker(adapter.name).record_infra_failure()
                # CRITICAL: Do NOT failover to another PSP! Park in AUTHORIZING_UNKNOWN.
                with self._db_lock:
                    cur = self._payments[payment_id]
                    PaymentStateMachine.assert_transition(cur.status, PaymentStatus.AUTHORIZING_UNKNOWN)
                    cur.status = PaymentStatus.AUTHORIZING_UNKNOWN
                    cur.psp_name = adapter.name
                    cur.last_psp_idem_key = psp_idem_key
                    cur.version += 1
                    body = cur.to_dict()
                self.idem_store.complete(merchant_id, idem_key, 202, body)
                return 202, body

        assert psp_resp is not None
        # Phase C: Optimistic CAS commit + Outbox
        if psp_resp.outcome == PspOutcome.SUCCESS:
            with self._db_lock:
                cur = self._payments[payment_id]
                PaymentStateMachine.assert_transition(cur.status, PaymentStatus.AUTHORIZED)
                cur.status = PaymentStatus.AUTHORIZED
                cur.psp_name = psp_resp.psp_name
                cur.psp_txn_id = psp_resp.psp_txn_id
                cur.last_psp_idem_key = used_psp_idem_key
                cur.version += 1
                self.outbox.append(payment_id, merchant_id, "payment.authorized", cur.to_dict())
                body = cur.to_dict()
            self.idem_store.complete(merchant_id, idem_key, 201, body)
            if auto_capture:
                return self.capture(merchant_id, payment_id, amount_minor, f"{idem_key}:autocap")
            return 201, body

        # Declined or exhausted pre-exec errors
        self._transition_failed(payment_id, 1, psp_resp.reason, psp_name=psp_resp.psp_name)
        body = self._get_payment_copy(payment_id).to_dict()
        body["failure_reason"] = psp_resp.reason
        code = 402 if psp_resp.outcome == PspOutcome.DECLINED else 503
        self.idem_store.complete(merchant_id, idem_key, code, body)
        return code, body

    def _transition_failed(
        self, payment_id: str, expected_version: int, reason: str, psp_name: Optional[str] = None
    ) -> None:
        with self._db_lock:
            cur = self._payments[payment_id]
            if cur.version != expected_version:
                return
            PaymentStateMachine.assert_transition(cur.status, PaymentStatus.FAILED)
            cur.status = PaymentStatus.FAILED
            if psp_name:
                cur.psp_name = psp_name
            cur.version += 1
            payload = cur.to_dict()
            payload["reason"] = reason
            self.outbox.append(payment_id, cur.merchant_id, "payment.failed", payload)

    def resolve_unknown_authorization(self, payment_id: str) -> PaymentRecord:
        """Background recovery worker polls PSP status API for AUTHORIZING_UNKNOWN payments."""
        snap = self._get_payment_copy(payment_id)
        if snap.status != PaymentStatus.AUTHORIZING_UNKNOWN:
            return snap
        assert snap.psp_name and snap.last_psp_idem_key
        adapter = self.router.get_adapter(snap.psp_name)
        resp = adapter.query_status(snap.last_psp_idem_key)

        with self._db_lock:
            cur = self._payments[payment_id]
            if cur.version != snap.version:
                return PaymentRecord(**cur.__dict__)
            if resp.outcome == PspOutcome.SUCCESS:
                PaymentStateMachine.assert_transition(cur.status, PaymentStatus.AUTHORIZED)
                cur.status = PaymentStatus.AUTHORIZED
                cur.psp_txn_id = resp.psp_txn_id
                cur.version += 1
                self.outbox.append(payment_id, cur.merchant_id, "payment.authorized", cur.to_dict())
            elif resp.outcome == PspOutcome.DECLINED:
                PaymentStateMachine.assert_transition(cur.status, PaymentStatus.FAILED)
                cur.status = PaymentStatus.FAILED
                cur.version += 1
                self.outbox.append(payment_id, cur.merchant_id, "payment.failed", cur.to_dict())
            return PaymentRecord(**cur.__dict__)

    def capture(
        self, merchant_id: str, payment_id: str, amount_minor: int, idem_key: str
    ) -> Tuple[int, Dict[str, Any]]:
        validate_minor_amount(amount_minor)
        req_hash = canonical_hash(
            {"op": "capture", "merchant_id": merchant_id, "payment_id": payment_id, "amount_minor": amount_minor}
        )
        cached = self.idem_store.acquire(merchant_id, idem_key, req_hash)
        if cached is not None:
            return cached

        with self._db_lock:
            cur = self._payments.get(payment_id)
            if cur is None or cur.merchant_id != merchant_id:
                self.idem_store.release_on_infra_error(merchant_id, idem_key)
                raise GatewayError(404, "PAYMENT_NOT_FOUND", "Payment not found")
            if amount_minor > cur.amount_minor - cur.captured_minor:
                self.idem_store.release_on_infra_error(merchant_id, idem_key)
                raise GatewayError(400, "EXCEEDS_AUTHORIZED", "Capture exceeds remaining authorized amount")
            PaymentStateMachine.assert_transition(cur.status, PaymentStatus.CAPTURING)
            cur.status = PaymentStatus.CAPTURING
            cur.version += 1
            expected_ver = cur.version
            psp_name = cur.psp_name
            psp_txn_id = cur.psp_txn_id

        assert psp_name and psp_txn_id
        adapter = self.router.get_adapter(psp_name)
        psp_resp = adapter.capture(psp_txn_id, f"{payment_id}:cap:{idem_key}", amount_minor)

        if psp_resp.outcome == PspOutcome.SUCCESS:
            fee_minor = (amount_minor * self.fee_bps) // 10000
            net_merchant_minor = amount_minor - fee_minor
            with self._db_lock:
                cur = self._payments[payment_id]
                if cur.version != expected_ver:
                    raise GatewayError(409, "CONCURRENT_MODIFICATION", "Payment changed concurrently")
                PaymentStateMachine.assert_transition(cur.status, PaymentStatus.CAPTURED)
                cur.status = PaymentStatus.CAPTURED
                cur.captured_minor += amount_minor
                cur.version += 1

                txn_group = f"grp_cap_{uuid.uuid4().hex[:10]}"
                self.ledger.post_transfer(
                    txn_group,
                    payment_id,
                    f"psp_{psp_name}_receivable",
                    f"merchant_{merchant_id}_payable",
                    amount_minor,
                    cur.currency,
                )
                if fee_minor > 0:
                    self.ledger.post_transfer(
                        f"{txn_group}_fee",
                        payment_id,
                        f"merchant_{merchant_id}_payable",
                        "gateway_fee_revenue",
                        fee_minor,
                        cur.currency,
                    )
                payload = cur.to_dict()
                payload["net_merchant_minor"] = net_merchant_minor
                payload["fee_minor"] = fee_minor
                self.outbox.append(payment_id, merchant_id, "payment.captured", payload)
                body = cur.to_dict()
            self.idem_store.complete(merchant_id, idem_key, 200, body)
            return 200, body

        # Revert CAPTURING -> AUTHORIZED on pre-exec error so merchant can retry cleanly
        with self._db_lock:
            cur = self._payments[payment_id]
            if cur.version == expected_ver:
                PaymentStateMachine.assert_transition(cur.status, PaymentStatus.AUTHORIZED)
                cur.status = PaymentStatus.AUTHORIZED
                cur.version += 1
        self.idem_store.release_on_infra_error(merchant_id, idem_key)
        raise GatewayError(502, "CAPTURE_FAILED", f"PSP capture failed: {psp_resp.reason}")

    def void(self, merchant_id: str, payment_id: str, idem_key: str) -> Tuple[int, Dict[str, Any]]:
        req_hash = canonical_hash({"op": "void", "merchant_id": merchant_id, "payment_id": payment_id})
        cached = self.idem_store.acquire(merchant_id, idem_key, req_hash)
        if cached is not None:
            return cached

        snap = self._get_payment_copy(payment_id)
        if snap.merchant_id != merchant_id:
            self.idem_store.release_on_infra_error(merchant_id, idem_key)
            raise GatewayError(404, "PAYMENT_NOT_FOUND", "Payment not found")
        PaymentStateMachine.assert_transition(snap.status, PaymentStatus.VOIDED)

        assert snap.psp_name and snap.psp_txn_id
        resp = self.router.get_adapter(snap.psp_name).void(snap.psp_txn_id, f"{payment_id}:void")
        if resp.outcome != PspOutcome.SUCCESS:
            self.idem_store.release_on_infra_error(merchant_id, idem_key)
            raise GatewayError(409, "VOID_REJECTED", resp.reason)

        with self._db_lock:
            cur = self._payments[payment_id]
            PaymentStateMachine.assert_transition(cur.status, PaymentStatus.VOIDED)
            cur.status = PaymentStatus.VOIDED
            cur.version += 1
            self.outbox.append(payment_id, merchant_id, "payment.voided", cur.to_dict())
            body = cur.to_dict()
        self.idem_store.complete(merchant_id, idem_key, 200, body)
        return 200, body

    def refund(
        self, merchant_id: str, payment_id: str, amount_minor: int, idem_key: str
    ) -> Tuple[int, Dict[str, Any]]:
        validate_minor_amount(amount_minor)
        req_hash = canonical_hash(
            {"op": "refund", "merchant_id": merchant_id, "payment_id": payment_id, "amount_minor": amount_minor}
        )
        cached = self.idem_store.acquire(merchant_id, idem_key, req_hash)
        if cached is not None:
            return cached

        snap = self._get_payment_copy(payment_id)
        if snap.merchant_id != merchant_id:
            self.idem_store.release_on_infra_error(merchant_id, idem_key)
            raise GatewayError(404, "PAYMENT_NOT_FOUND", "Payment not found")
        if snap.refunded_minor + amount_minor > snap.captured_minor:
            self.idem_store.release_on_infra_error(merchant_id, idem_key)
            raise GatewayError(400, "EXCEEDS_CAPTURED", "Refund exceeds captured amount")

        new_refunded = snap.refunded_minor + amount_minor
        target_status = (
            PaymentStatus.REFUNDED
            if new_refunded == snap.captured_minor
            else PaymentStatus.PARTIALLY_REFUNDED
        )
        PaymentStateMachine.assert_transition(snap.status, target_status)

        assert snap.psp_name and snap.psp_txn_id
        resp = self.router.get_adapter(snap.psp_name).refund(
            snap.psp_txn_id, f"{payment_id}:ref:{idem_key}", amount_minor
        )
        if resp.outcome != PspOutcome.SUCCESS:
            self.idem_store.release_on_infra_error(merchant_id, idem_key)
            raise GatewayError(502, "REFUND_FAILED", resp.reason)

        with self._db_lock:
            cur = self._payments[payment_id]
            if cur.version != snap.version:
                raise GatewayError(409, "CONCURRENT_MODIFICATION", "Concurrent refund conflict")
            PaymentStateMachine.assert_transition(cur.status, target_status)
            cur.refunded_minor += amount_minor
            cur.status = target_status
            cur.version += 1
            self.ledger.post_transfer(
                f"grp_ref_{uuid.uuid4().hex[:10]}",
                payment_id,
                f"merchant_{merchant_id}_payable",
                f"psp_{cur.psp_name}_receivable",
                amount_minor,
                cur.currency,
            )
            self.outbox.append(payment_id, merchant_id, "payment.refunded", cur.to_dict())
            body = cur.to_dict()
        self.idem_store.complete(merchant_id, idem_key, 200, body)
        return 200, body

    def get_payment(self, payment_id: str) -> PaymentRecord:
        return self._get_payment_copy(payment_id)


# ---------------------------------------------------------------------------
# 8. Three-Way Reconciliation Engine
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PspSettlementRow:
    psp_txn_id: str
    psp_name: str
    captured_minor: int
    refunded_minor: int
    fee_minor: int
    currency: str


@dataclass
class ReconReport:
    matched_count: int
    missing_in_ledger: List[str]
    missing_in_psp: List[str]
    amount_mismatches: List[str]
    bank_wire_diff_minor: int

    @property
    def is_clean(self) -> bool:
        return (
            not self.missing_in_ledger
            and not self.missing_in_psp
            and not self.amount_mismatches
            and self.bank_wire_diff_minor == 0
        )


class ReconciliationEngine:
    """3-Way Reconciliation: Internal Payments/Ledger vs PSP Settlement Report vs Bank Deposit."""

    @staticmethod
    def reconcile(
        internal_payments: List[PaymentRecord],
        psp_rows: List[PspSettlementRow],
        bank_deposit_minor: int,
    ) -> ReconReport:
        internal_by_psp_txn: Dict[str, PaymentRecord] = {
            p.psp_txn_id: p
            for p in internal_payments
            if p.psp_txn_id and p.captured_minor > 0
        }
        psp_by_txn: Dict[str, PspSettlementRow] = {r.psp_txn_id: r for r in psp_rows}

        matched = 0
        missing_in_ledger: List[str] = []
        missing_in_psp: List[str] = []
        amount_mismatches: List[str] = []

        expected_bank_net = 0
        for psp_txn_id, psp_row in psp_by_txn.items():
            expected_bank_net += psp_row.captured_minor - psp_row.refunded_minor - psp_row.fee_minor
            internal = internal_by_psp_txn.get(psp_txn_id)
            if internal is None:
                missing_in_ledger.append(psp_txn_id)
                continue
            if (
                internal.captured_minor != psp_row.captured_minor
                or internal.refunded_minor != psp_row.refunded_minor
            ):
                amount_mismatches.append(psp_txn_id)
            else:
                matched += 1

        for psp_txn_id in internal_by_psp_txn:
            if psp_txn_id not in psp_by_txn:
                missing_in_psp.append(psp_txn_id)

        return ReconReport(
            matched_count=matched,
            missing_in_ledger=missing_in_ledger,
            missing_in_psp=missing_in_psp,
            amount_mismatches=amount_mismatches,
            bank_wire_diff_minor=bank_deposit_minor - expected_bank_net,
        )


# ---------------------------------------------------------------------------
# 9. Comprehensive Self-Tests
# ---------------------------------------------------------------------------


def run_tests() -> None:
    stripe = SimulatedPspAdapter("stripe", fee_bps=290, base_auth_rate=0.98, avg_latency_ms=200)
    adyen = SimulatedPspAdapter("adyen", fee_bps=260, base_auth_rate=0.95, avg_latency_ms=220)
    router = PspRouter([stripe, adyen])
    gw = PaymentGateway(router=router, fee_bps=290)
    dispatcher = WebhookDispatcher({"m_1": "whsec_test_secret_123"})
    relay = OutboxRelay(gw.outbox, dispatcher)

    # 1. Happy path: Authorize -> Partial Capture -> Partial Refund -> Full Refund
    code, auth_res = gw.authorize("m_1", 10000, "USD", "pm_tok_visa", idem_key="idem_1")
    assert code == 201 and auth_res["status"] == "AUTHORIZED"
    pay_id = auth_res["payment_id"]

    # Idempotent replay returns exact same response and does NOT create a second payment
    code_replay, auth_replay = gw.authorize("m_1", 10000, "USD", "pm_tok_visa", idem_key="idem_1")
    assert code_replay == 201 and auth_replay["payment_id"] == pay_id

    # Payload mismatch with same idempotency key -> 422
    try:
        gw.authorize("m_1", 20000, "USD", "pm_tok_visa", idem_key="idem_1")
        raise AssertionError("Expected 422 payload mismatch")
    except GatewayError as err:
        assert err.status_code == 422

    # Partial capture ($80.00 of $100.00)
    cap_code, cap_res = gw.capture("m_1", pay_id, 8000, idem_key="cap_1")
    assert cap_code == 200 and cap_res["status"] == "CAPTURED" and cap_res["captured_minor"] == 8000

    # Partial refund ($30.00) -> PARTIALLY_REFUNDED
    r1_code, r1_res = gw.refund("m_1", pay_id, 3000, idem_key="ref_1")
    assert r1_code == 200 and r1_res["status"] == "PARTIALLY_REFUNDED"
    assert r1_res["refunded_minor"] == 3000

    # Remaining refund ($50.00) -> REFUNDED
    r2_code, r2_res = gw.refund("m_1", pay_id, 5000, idem_key="ref_2")
    assert r2_code == 200 and r2_res["status"] == "REFUNDED" and r2_res["refunded_minor"] == 8000

    # Over-refund rejected
    try:
        gw.refund("m_1", pay_id, 1, idem_key="ref_3")
        raise AssertionError("Expected 400 over-refund error")
    except GatewayError as err:
        assert err.status_code == 400

    # Ledger zero-sum invariant & net merchant balance check:
    # 8000 captured - 232 fee (2.9% of 8000) - 8000 refunded = -232
    assert gw.ledger.verify_zero_sum()
    assert gw.ledger.account_balance_minor("gateway_fee_revenue", "USD") == 232

    # 2. Outbox relay + HMAC webhook signature verification + replay protection
    pumped = relay.pump_once()
    assert pumped == 4  # authorized, captured, refunded x2
    assert len(dispatcher.delivered_webhooks) == 4
    m_id, sig, raw_body = dispatcher.delivered_webhooks[-1]
    now_ts = int(time.time())
    assert WebhookSigner.verify("whsec_test_secret_123", sig, raw_body, tolerance_sec=300, now=now_ts)
    assert not WebhookSigner.verify("wrong_secret", sig, raw_body, tolerance_sec=300, now=now_ts)
    assert not WebhookSigner.verify("whsec_test_secret_123", sig, raw_body, tolerance_sec=300, now=now_ts + 600)

    # 3. Void uncaptured authorization
    _, v_auth = gw.authorize("m_1", 5000, "USD", "pm_tok_mc", idem_key="idem_void_1")
    v_code, v_res = gw.void("m_1", v_auth["payment_id"], idem_key="void_1")
    assert v_code == 200 and v_res["status"] == "VOIDED"

    # Illegal capture after void rejected
    try:
        gw.capture("m_1", v_auth["payment_id"], 5000, idem_key="cap_after_void")
        raise AssertionError("Expected 409 state transition error")
    except GatewayError as err:
        assert err.status_code == 409

    # 4. Safe failover on PRE_EXEC_ERROR + CircuitBreaker tripping
    stripe.forced_auth_behavior = PspOutcome.PRE_EXEC_ERROR
    f_code, f_res = gw.authorize("m_1", 2500, "USD", "pm_tok_visa", idem_key="idem_failover")
    assert f_code == 201 and f_res["psp_name"] == "adyen"  # Safely failed over to Adyen!
    stripe.forced_auth_behavior = None

    # 5. NEVER failover on TIMEOUT_UNKNOWN; park & resolve via query_status
    adyen.forced_auth_behavior = PspOutcome.TIMEOUT_UNKNOWN
    adyen.timeout_actually_succeeded = True
    # Force stripe circuit open or pick adyen explicitly by temporarily raising stripe fee
    stripe.base_auth_rate = 0.50
    t_code, t_res = gw.authorize("m_1", 4000, "USD", "pm_tok_visa", idem_key="idem_timeout")
    assert t_code == 202 and t_res["status"] == "AUTHORIZING_UNKNOWN"
    resolved = gw.resolve_unknown_authorization(t_res["payment_id"])
    assert resolved.status == PaymentStatus.AUTHORIZED and resolved.psp_txn_id is not None
    adyen.forced_auth_behavior = None
    stripe.base_auth_rate = 0.98

    # 6. Concurrent identical idempotency key race test (1 succeeds, others get 409 or replay)
    results: List[int] = []
    race_lock = threading.Lock()

    def call_concurrent() -> None:
        try:
            c, _ = gw.authorize("m_1", 999, "USD", "pm_tok_visa", idem_key="idem_race")
            with race_lock:
                results.append(c)
        except GatewayError as e:
            with race_lock:
                results.append(e.status_code)

    with ThreadPoolExecutor(max_workers=8) as pool:
        for _ in range(8):
            pool.submit(call_concurrent)
    assert all(c in (201, 409) for c in results)
    assert results.count(201) >= 1

    # 7. Float amount rejected (integer minor units enforced)
    try:
        gw.authorize("m_1", 19.99, "USD", "pm_tok_visa", idem_key="idem_float")  # type: ignore[arg-type]
        raise AssertionError("Expected float rejection")
    except GatewayError as err:
        assert err.code == "INVALID_AMOUNT_TYPE"

    # 8. 3-Way Reconciliation (clean + mismatch detection)
    p1 = gw.get_payment(pay_id)
    assert p1.psp_txn_id is not None
    clean_report = ReconciliationEngine.reconcile(
        internal_payments=[p1],
        psp_rows=[
            PspSettlementRow(
                psp_txn_id=p1.psp_txn_id,
                psp_name="stripe",
                captured_minor=8000,
                refunded_minor=8000,
                fee_minor=232,
                currency="USD",
            )
        ],
        bank_deposit_minor=-232,
    )
    assert clean_report.is_clean and clean_report.matched_count == 1

    ghost_report = ReconciliationEngine.reconcile(
        internal_payments=[p1],
        psp_rows=[
            PspSettlementRow(p1.psp_txn_id, "stripe", 8000, 8000, 232, "USD"),
            PspSettlementRow("stripe_ch_ghost", "stripe", 5000, 0, 145, "USD"),
        ],
        bank_deposit_minor=-232,
    )
    assert not ghost_report.is_clean
    assert ghost_report.missing_in_ledger == ["stripe_ch_ghost"]
    assert ghost_report.bank_wire_diff_minor == -(5000 - 145)

    print("ALL PAYMENT GATEWAY LLD TESTS PASSED! Ledger zero-sum verified.")


if __name__ == "__main__":
    run_tests()
