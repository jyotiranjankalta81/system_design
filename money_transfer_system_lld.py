"""Low-Level Design (LLD) reference implementation for a Money Transfer System.

Covers:
1. Per-Currency Double-Entry Accounting (`CurrencyLedger`):
   - Integer minor units (`int`) with currency exponent awareness (USD=100, EUR=100, JPY=1).
   - Separate FX Position Pool accounts (`FX_POOL_<CURR>`) so each currency
     independently satisfies `SUM(debits) == SUM(credits)`.
2. FX Rate Quote Locking (`FxQuoteService`):
   - Fixed-point scaled integer FX rates (`RATE_SCALE = 1_000_000`) — zero floats!
   - Time-bound quote locking (`expires_at`) and atomic `ACTIVE -> CONSUMED` state transition.
3. Saga Orchestration + Transactional Outbox (`TransferOrchestrator`, `TransactionalOutbox`):
   - Step 1: Debit source account + credit `FX_POOL_SRC` (or domestic transit) + enqueue Outbox.
   - Step 2: FX conversion confirmation -> enqueue Outbox.
   - Step 3: Debit `FX_POOL_DST` + credit destination account (idempotent consumer).
4. Compensating Transactions:
   - If destination credit fails permanently (e.g., destination account closed/frozen),
     execute reverse FX and refund source account via new compensating ledger postings.
5. Idempotency & At-Least-Once Deduplication:
   - API-level `IdempotencyGuard` (key + request payload hash).
   - Worker-level `(transfer_id, step_name)` deduplication against duplicate Outbox delivery.
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Constants & Exceptions
# ---------------------------------------------------------------------------

RATE_SCALE = 1_000_000  # 1.000000 = 1_000_000

CURRENCY_MINOR_SCALE: Dict[str, int] = {
    "USD": 100,
    "EUR": 100,
    "GBP": 100,
    "JPY": 1,
    "KWD": 1000,
}


class TransferError(Exception):
    pass


class InsufficientFundsError(TransferError):
    pass


class AccountClosedError(TransferError):
    pass


class QuoteNotFoundError(TransferError):
    pass


class QuoteExpiredError(TransferError):
    pass


class QuoteAlreadyConsumedError(TransferError):
    pass


class IdempotencyConflictError(TransferError):
    pass


# ---------------------------------------------------------------------------
# 2. Data Models & Enums
# ---------------------------------------------------------------------------


class AccountStatus(Enum):
    ACTIVE = "ACTIVE"
    CLOSED = "CLOSED"
    BLOCKED = "BLOCKED"


class QuoteStatus(Enum):
    ACTIVE = "ACTIVE"
    CONSUMED = "CONSUMED"
    EXPIRED = "EXPIRED"


class TransferStatus(Enum):
    INITIATED = "INITIATED"
    SOURCE_DEBITED = "SOURCE_DEBITED"
    FX_CONVERTED = "FX_CONVERTED"
    COMPLETED = "COMPLETED"
    COMPENSATING = "COMPENSATING"
    FAILED_REFUNDED = "FAILED_REFUNDED"


@dataclass
class Account:
    account_id: str
    owner_id: str
    currency: str
    balance_minor: int = 0
    status: AccountStatus = AccountStatus.ACTIVE
    allow_negative: bool = False  # True only for system FX/clearing pool accounts
    version: int = 0

    def clone(self) -> "Account":
        return Account(
            account_id=self.account_id,
            owner_id=self.owner_id,
            currency=self.currency,
            balance_minor=self.balance_minor,
            status=self.status,
            allow_negative=self.allow_negative,
            version=self.version,
        )


@dataclass
class FxQuote:
    quote_id: str
    source_currency: str
    dest_currency: str
    rate_scaled: int
    source_amount_minor: int
    fee_minor: int
    net_source_minor: int
    dest_amount_minor: int
    expires_at: float
    status: QuoteStatus = QuoteStatus.ACTIVE

    def clone(self) -> "FxQuote":
        return FxQuote(
            quote_id=self.quote_id,
            source_currency=self.source_currency,
            dest_currency=self.dest_currency,
            rate_scaled=self.rate_scaled,
            source_amount_minor=self.source_amount_minor,
            fee_minor=self.fee_minor,
            net_source_minor=self.net_source_minor,
            dest_amount_minor=self.dest_amount_minor,
            expires_at=self.expires_at,
            status=self.status,
        )


@dataclass
class TransferRecord:
    transfer_id: str
    idempotency_key: str
    source_account_id: str
    dest_account_id: str
    source_currency: str
    dest_currency: str
    source_amount_minor: int
    fee_minor: int
    net_source_minor: int
    dest_amount_minor: int
    fx_quote_id: Optional[str]
    status: TransferStatus
    failure_reason: Optional[str] = None
    created_at: float = field(default_factory=time.time)

    def clone(self) -> "TransferRecord":
        return TransferRecord(
            transfer_id=self.transfer_id,
            idempotency_key=self.idempotency_key,
            source_account_id=self.source_account_id,
            dest_account_id=self.dest_account_id,
            source_currency=self.source_currency,
            dest_currency=self.dest_currency,
            source_amount_minor=self.source_amount_minor,
            fee_minor=self.fee_minor,
            net_source_minor=self.net_source_minor,
            dest_amount_minor=self.dest_amount_minor,
            fx_quote_id=self.fx_quote_id,
            status=self.status,
            failure_reason=self.failure_reason,
            created_at=self.created_at,
        )


@dataclass(frozen=True)
class LedgerPosting:
    journal_id: str
    transfer_id: str
    account_id: str
    currency: str
    direction: int  # -1 = DEBIT, +1 = CREDIT
    amount_minor: int
    reason: str


@dataclass
class OutboxEvent:
    event_id: str
    aggregate_id: str  # transfer_id
    event_type: str
    payload: Dict[str, Any]
    published: bool = False
    attempts: int = 0
    created_at: float = field(default_factory=time.time)

    def clone(self) -> "OutboxEvent":
        return OutboxEvent(
            event_id=self.event_id,
            aggregate_id=self.aggregate_id,
            event_type=self.event_type,
            payload=dict(self.payload),
            published=self.published,
            attempts=self.attempts,
            created_at=self.created_at,
        )


# ---------------------------------------------------------------------------
# 3. Per-Currency Double-Entry Ledger
# ---------------------------------------------------------------------------


class CurrencyLedger:
    """Maintains immutable postings and enforces zero-sum per currency."""

    def __init__(self) -> None:
        self._postings: List[LedgerPosting] = []

    def append_balanced_unsafe(
        self,
        transfer_id: str,
        currency: str,
        entries: Sequence[Tuple[str, int, int, str]],  # (account_id, dir, amount, reason)
    ) -> str:
        if not entries:
            raise TransferError("Journal cannot be empty.")
        net = 0
        for _, direction, amt, _ in entries:
            if direction not in (-1, 1) or amt <= 0:
                raise TransferError("Invalid ledger posting entry.")
            net += direction * amt
        if net != 0:
            raise TransferError(f"Unbalanced {currency} journal: net={net} != 0")

        jid = f"jrn_{uuid.uuid4().hex[:12]}"
        for acc_id, direction, amt, reason in entries:
            self._postings.append(
                LedgerPosting(
                    journal_id=jid,
                    transfer_id=transfer_id,
                    account_id=acc_id,
                    currency=currency,
                    direction=direction,
                    amount_minor=amt,
                    reason=reason,
                )
            )
        return jid

    def per_currency_net_sums(self) -> Dict[str, int]:
        sums: Dict[str, int] = {}
        for p in self._postings:
            sums[p.currency] = sums.get(p.currency, 0) + p.direction * p.amount_minor
        return sums

    def postings_for_transfer(self, transfer_id: str) -> List[LedgerPosting]:
        return [p for p in self._postings if p.transfer_id == transfer_id]


# ---------------------------------------------------------------------------
# 4. FX Quote Service (Integer Fixed-Point + TTL Quote Locking)
# ---------------------------------------------------------------------------


class FxQuoteService:
    """Issues and atomically consumes time-bound FX quotes using integer math."""

    def __init__(self, fee_bps: int = 50) -> None:
        self._lock = threading.Lock()
        self._rates_scaled: Dict[Tuple[str, str], int] = {}
        self._quotes: Dict[str, FxQuote] = {}
        self._fee_bps = fee_bps  # 50 bps = 0.50%

    def set_rate(self, src_curr: str, dst_curr: str, rate_scaled: int) -> None:
        if src_curr not in CURRENCY_MINOR_SCALE or dst_curr not in CURRENCY_MINOR_SCALE:
            raise TransferError(f"Unsupported currency pair {src_curr}/{dst_curr}")
        if rate_scaled <= 0:
            raise TransferError("FX rate must be positive.")
        with self._lock:
            self._rates_scaled[(src_curr, dst_curr)] = rate_scaled

    @staticmethod
    def convert_minor(
        net_src_minor: int,
        src_curr: str,
        dst_curr: str,
        rate_scaled: int,
    ) -> int:
        """Exact integer conversion accounting for differing minor-unit exponents.

        dest_minor = round_half_up(net_src_minor * rate_scaled * dst_scale / (src_scale * RATE_SCALE))
        """
        src_scale = CURRENCY_MINOR_SCALE[src_curr]
        dst_scale = CURRENCY_MINOR_SCALE[dst_curr]
        numerator = net_src_minor * rate_scaled * dst_scale
        denominator = src_scale * RATE_SCALE
        return (numerator + denominator // 2) // denominator

    def create_quote(
        self,
        src_curr: str,
        dst_curr: str,
        source_amount_minor: int,
        ttl_seconds: float = 30.0,
        now_ts: Optional[float] = None,
    ) -> FxQuote:
        if source_amount_minor <= 0:
            raise TransferError("source_amount_minor must be positive.")
        if src_curr == dst_curr:
            raise TransferError("FX quote is only for cross-currency transfers.")
        ts = now_ts if now_ts is not None else time.time()
        with self._lock:
            rate_scaled = self._rates_scaled.get((src_curr, dst_curr))
            if rate_scaled is None:
                raise TransferError(f"No FX rate configured for {src_curr}->{dst_curr}")
            fee_minor = (source_amount_minor * self._fee_bps + 5_000) // 10_000
            if fee_minor >= source_amount_minor:
                fee_minor = 0
            net_src = source_amount_minor - fee_minor
            dest_minor = self.convert_minor(net_src, src_curr, dst_curr, rate_scaled)
            if dest_minor <= 0:
                raise TransferError("Converted destination amount rounds to zero.")
            quote = FxQuote(
                quote_id=f"fxq_{uuid.uuid4().hex[:12]}",
                source_currency=src_curr,
                dest_currency=dst_curr,
                rate_scaled=rate_scaled,
                source_amount_minor=source_amount_minor,
                fee_minor=fee_minor,
                net_source_minor=net_src,
                dest_amount_minor=dest_minor,
                expires_at=ts + ttl_seconds,
                status=QuoteStatus.ACTIVE,
            )
            self._quotes[quote.quote_id] = quote
            return quote.clone()

    def consume_quote(
        self,
        quote_id: str,
        src_curr: str,
        dst_curr: str,
        source_amount_minor: int,
        now_ts: Optional[float] = None,
    ) -> FxQuote:
        ts = now_ts if now_ts is not None else time.time()
        with self._lock:
            q = self._quotes.get(quote_id)
            if q is None:
                raise QuoteNotFoundError(f"FX quote '{quote_id}' not found.")
            if q.status == QuoteStatus.CONSUMED:
                raise QuoteAlreadyConsumedError(f"FX quote '{quote_id}' already consumed.")
            if q.status == QuoteStatus.EXPIRED or ts > q.expires_at:
                q.status = QuoteStatus.EXPIRED
                raise QuoteExpiredError(f"FX quote '{quote_id}' has expired.")
            if (
                q.source_currency != src_curr
                or q.dest_currency != dst_curr
                or q.source_amount_minor != source_amount_minor
            ):
                raise TransferError("Transfer parameters do not match locked FX quote.")
            q.status = QuoteStatus.CONSUMED
            return q.clone()


# ---------------------------------------------------------------------------
# 5. Idempotency Guard & Transactional Outbox
# ---------------------------------------------------------------------------


class IdempotencyGuard:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._entries: Dict[str, Tuple[str, Optional[str]]] = {}  # key -> (hash, transfer_id)

    @staticmethod
    def hash_request(payload: Dict[str, Any]) -> str:
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def check_or_reserve(self, key: str, req_hash: str) -> Optional[str]:
        with self._lock:
            existing = self._entries.get(key)
            if existing is None:
                self._entries[key] = (req_hash, None)
                return None
            saved_hash, transfer_id = existing
            if saved_hash != req_hash:
                raise IdempotencyConflictError(f"Idempotency-Key '{key}' reused with different payload.")
            if transfer_id is None:
                raise IdempotencyConflictError(f"Idempotency-Key '{key}' is currently in flight.")
            return transfer_id

    def finalize(self, key: str, req_hash: str, transfer_id: str) -> None:
        with self._lock:
            self._entries[key] = (req_hash, transfer_id)

    def clear_inflight(self, key: str) -> None:
        with self._lock:
            existing = self._entries.get(key)
            if existing is not None and existing[1] is None:
                del self._entries[key]


class TransactionalOutbox:
    """Stores outbox events created atomically inside shard commits."""

    def __init__(self) -> None:
        self._events: List[OutboxEvent] = []

    def append_unsafe(self, aggregate_id: str, event_type: str, payload: Dict[str, Any]) -> OutboxEvent:
        ev = OutboxEvent(
            event_id=f"evt_{uuid.uuid4().hex[:12]}",
            aggregate_id=aggregate_id,
            event_type=event_type,
            payload=dict(payload),
        )
        self._events.append(ev)
        return ev

    def unpublished_events(self, limit: int = 100) -> List[OutboxEvent]:
        return [e.clone() for e in self._events if not e.published][:limit]

    def mark_published(self, event_id: str) -> None:
        for e in self._events:
            if e.event_id == event_id:
                e.published = True
                return

    def all_events(self) -> List[OutboxEvent]:
        return [e.clone() for e in self._events]


# ---------------------------------------------------------------------------
# 6. Money Transfer Saga Orchestrator
# ---------------------------------------------------------------------------


class TransferOrchestrator:
    """Coordinates domestic & cross-currency transfers via Saga + Transactional Outbox."""

    def __init__(self, fx_service: Optional[FxQuoteService] = None) -> None:
        self._db_lock = threading.RLock()
        self._accounts: Dict[str, Account] = {}
        self._transfers: Dict[str, TransferRecord] = {}
        self._processed_steps: Set[Tuple[str, str]] = set()
        self.ledger = CurrencyLedger()
        self.outbox = TransactionalOutbox()
        self.idempotency = IdempotencyGuard()
        self.fx = fx_service or FxQuoteService()

    def _ensure_system_accounts_unsafe(self, currency: str) -> Tuple[str, str, str]:
        fx_pool = f"FX_POOL_{currency}"
        transit = f"TRANSIT_{currency}"
        fee_acc = f"FEE_REVENUE_{currency}"
        for acc_id in (fx_pool, transit, fee_acc):
            if acc_id not in self._accounts:
                self._accounts[acc_id] = Account(
                    account_id=acc_id,
                    owner_id="SYSTEM",
                    currency=currency,
                    balance_minor=0,
                    allow_negative=True,
                )
        return fx_pool, transit, fee_acc

    def create_account(self, account_id: str, owner_id: str, currency: str, initial_minor: int = 0) -> Account:
        if currency not in CURRENCY_MINOR_SCALE:
            raise TransferError(f"Unsupported currency '{currency}'")
        if initial_minor < 0:
            raise TransferError("Initial balance cannot be negative.")
        with self._db_lock:
            if account_id in self._accounts:
                raise TransferError(f"Account '{account_id}' already exists.")
            _, transit, _ = self._ensure_system_accounts_unsafe(currency)
            acc = Account(account_id=account_id, owner_id=owner_id, currency=currency, balance_minor=0)
            self._accounts[account_id] = acc
            if initial_minor > 0:
                self._accounts[transit].balance_minor -= initial_minor
                acc.balance_minor += initial_minor
                self.ledger.append_balanced_unsafe(
                    transfer_id=f"seed_{account_id}",
                    currency=currency,
                    entries=[
                        (transit, -1, initial_minor, "SEED_FUNDING"),
                        (account_id, +1, initial_minor, "SEED_FUNDING"),
                    ],
                )
            return acc.clone()

    def set_account_status(self, account_id: str, status: AccountStatus) -> None:
        with self._db_lock:
            acc = self._accounts.get(account_id)
            if acc is None:
                raise TransferError(f"Account '{account_id}' not found.")
            acc.status = status

    def get_account(self, account_id: str) -> Account:
        with self._db_lock:
            acc = self._accounts.get(account_id)
            if acc is None:
                raise TransferError(f"Account '{account_id}' not found.")
            return acc.clone()

    def get_transfer(self, transfer_id: str) -> TransferRecord:
        with self._db_lock:
            tr = self._transfers.get(transfer_id)
            if tr is None:
                raise TransferError(f"Transfer '{transfer_id}' not found.")
            return tr.clone()

    def initiate_transfer(
        self,
        source_account_id: str,
        dest_account_id: str,
        source_amount_minor: int,
        idempotency_key: str,
        fx_quote_id: Optional[str] = None,
        now_ts: Optional[float] = None,
    ) -> TransferRecord:
        if source_amount_minor <= 0:
            raise TransferError("source_amount_minor must be positive.")
        if source_account_id == dest_account_id:
            raise TransferError("Source and destination accounts must differ.")

        payload = {
            "src": source_account_id,
            "dst": dest_account_id,
            "amt": source_amount_minor,
            "quote": fx_quote_id,
        }
        req_hash = self.idempotency.hash_request(payload)
        existing_tid = self.idempotency.check_or_reserve(idempotency_key, req_hash)
        if existing_tid is not None:
            return self.get_transfer(existing_tid)

        try:
            with self._db_lock:
                src = self._accounts.get(source_account_id)
                dst = self._accounts.get(dest_account_id)
                if src is None or dst is None:
                    raise TransferError("Source or destination account not found.")
                if src.status != AccountStatus.ACTIVE:
                    raise AccountClosedError(f"Source account '{source_account_id}' is {src.status.value}.")

                is_fx = src.currency != dst.currency
                if is_fx:
                    if not fx_quote_id:
                        raise TransferError("fx_quote_id is required for cross-currency transfer.")
                    quote = self.fx.consume_quote(
                        fx_quote_id, src.currency, dst.currency, source_amount_minor, now_ts=now_ts
                    )
                    fee_minor = quote.fee_minor
                    net_src_minor = quote.net_source_minor
                    dest_amount_minor = quote.dest_amount_minor
                else:
                    fee_minor = 0
                    net_src_minor = source_amount_minor
                    dest_amount_minor = source_amount_minor

                # Validate funds & atomically execute Saga Step 1 + Outbox write
                if src.balance_minor < source_amount_minor:
                    raise InsufficientFundsError(
                        f"Insufficient balance on '{source_account_id}': {src.balance_minor} < {source_amount_minor}"
                    )

                fx_pool_src, transit_src, fee_acc_src = self._ensure_system_accounts_unsafe(src.currency)
                bridge_acc = fx_pool_src if is_fx else transit_src

                src.balance_minor -= source_amount_minor
                src.version += 1
                self._accounts[bridge_acc].balance_minor += net_src_minor
                entries: List[Tuple[str, int, int, str]] = [
                    (source_account_id, -1, source_amount_minor, "SAGA_DEBIT_SOURCE"),
                    (bridge_acc, +1, net_src_minor, "SAGA_BRIDGE_HOLD"),
                ]
                if fee_minor > 0:
                    self._accounts[fee_acc_src].balance_minor += fee_minor
                    entries.append((fee_acc_src, +1, fee_minor, "SAGA_FX_FEE"))

                transfer_id = f"tr_{uuid.uuid4().hex[:12]}"
                self.ledger.append_balanced_unsafe(transfer_id, src.currency, entries)

                record = TransferRecord(
                    transfer_id=transfer_id,
                    idempotency_key=idempotency_key,
                    source_account_id=source_account_id,
                    dest_account_id=dest_account_id,
                    source_currency=src.currency,
                    dest_currency=dst.currency,
                    source_amount_minor=source_amount_minor,
                    fee_minor=fee_minor,
                    net_source_minor=net_src_minor,
                    dest_amount_minor=dest_amount_minor,
                    fx_quote_id=fx_quote_id,
                    status=TransferStatus.SOURCE_DEBITED,
                )
                self._transfers[transfer_id] = record
                self.outbox.append_unsafe(
                    aggregate_id=transfer_id,
                    event_type="SourceDebited",
                    payload={"transfer_id": transfer_id},
                )
                self.idempotency.finalize(idempotency_key, req_hash, transfer_id)
                return record.clone()
        except Exception:
            self.idempotency.clear_inflight(idempotency_key)
            raise

    def relay_and_process_outbox(self, max_cycles: int = 10) -> int:
        """Simulates Outbox Relay -> Kafka -> Idempotent Saga Step Workers."""
        total_processed = 0
        for _ in range(max_cycles):
            with self._db_lock:
                batch = self.outbox.unpublished_events(limit=50)
            if not batch:
                break
            for ev in batch:
                self.handle_event(ev)
                with self._db_lock:
                    self.outbox.mark_published(ev.event_id)
                total_processed += 1
        return total_processed

    def handle_event(self, event: OutboxEvent) -> None:
        """Idempotent event consumer (safe under duplicate at-least-once delivery)."""
        transfer_id = event.payload["transfer_id"]
        step_key = (transfer_id, event.event_type)

        with self._db_lock:
            if step_key in self._processed_steps:
                return  # Duplicate delivery safely ignored!

            tr = self._transfers[transfer_id]
            if event.event_type == "SourceDebited":
                if tr.source_currency != tr.dest_currency:
                    tr.status = TransferStatus.FX_CONVERTED
                    self.outbox.append_unsafe(
                        aggregate_id=transfer_id,
                        event_type="FxConverted",
                        payload={"transfer_id": transfer_id},
                    )
                else:
                    self._attempt_credit_dest_unsafe(tr)
                self._processed_steps.add(step_key)

            elif event.event_type == "FxConverted":
                self._attempt_credit_dest_unsafe(tr)
                self._processed_steps.add(step_key)

            elif event.event_type == "CompensationRequested":
                self._execute_compensation_unsafe(tr)
                self._processed_steps.add(step_key)

    def _attempt_credit_dest_unsafe(self, tr: TransferRecord) -> None:
        dst = self._accounts[tr.dest_account_id]
        if dst.status != AccountStatus.ACTIVE:
            tr.status = TransferStatus.COMPENSATING
            tr.failure_reason = f"Destination account '{dst.account_id}' is {dst.status.value}"
            self.outbox.append_unsafe(
                aggregate_id=tr.transfer_id,
                event_type="CompensationRequested",
                payload={"transfer_id": tr.transfer_id},
            )
            return

        is_fx = tr.source_currency != tr.dest_currency
        fx_pool_dst, transit_dst, _ = self._ensure_system_accounts_unsafe(tr.dest_currency)
        bridge_acc = fx_pool_dst if is_fx else transit_dst

        self._accounts[bridge_acc].balance_minor -= tr.dest_amount_minor
        dst.balance_minor += tr.dest_amount_minor
        dst.version += 1
        self.ledger.append_balanced_unsafe(
            tr.transfer_id,
            tr.dest_currency,
            [
                (bridge_acc, -1, tr.dest_amount_minor, "SAGA_DEST_BRIDGE_RELEASE"),
                (dst.account_id, +1, tr.dest_amount_minor, "SAGA_CREDIT_DEST"),
            ],
        )
        tr.status = TransferStatus.COMPLETED

    def _execute_compensation_unsafe(self, tr: TransferRecord) -> None:
        """Reverse-order compensation: refund net principal + fee back to source account."""
        is_fx = tr.source_currency != tr.dest_currency
        fx_pool_src, transit_src, fee_acc_src = self._ensure_system_accounts_unsafe(tr.source_currency)
        bridge_acc = fx_pool_src if is_fx else transit_src
        src = self._accounts[tr.source_account_id]

        self._accounts[bridge_acc].balance_minor -= tr.net_source_minor
        entries: List[Tuple[str, int, int, str]] = [
            (bridge_acc, -1, tr.net_source_minor, "COMPENSATE_BRIDGE_UNWIND"),
            (src.account_id, +1, tr.source_amount_minor, "COMPENSATE_SOURCE_REFUND"),
        ]
        if tr.fee_minor > 0:
            self._accounts[fee_acc_src].balance_minor -= tr.fee_minor
            entries.append((fee_acc_src, -1, tr.fee_minor, "COMPENSATE_FEE_REFUND"))

        src.balance_minor += tr.source_amount_minor
        src.version += 1
        self.ledger.append_balanced_unsafe(tr.transfer_id, tr.source_currency, entries)
        tr.status = TransferStatus.FAILED_REFUNDED


# ---------------------------------------------------------------------------
# 7. Comprehensive Test Suite
# ---------------------------------------------------------------------------


def run_tests() -> None:
    print("Running Money Transfer System LLD tests...")

    # 1. Cross-currency USD -> EUR transfer with locked FX quote & Outbox relay
    fx = FxQuoteService(fee_bps=100)  # 1.00% fee
    fx.set_rate("USD", "EUR", 920_000)  # 1 USD = 0.92 EUR
    fx.set_rate("USD", "JPY", 150_000_000)  # 1 USD = 150.00 JPY

    orch = TransferOrchestrator(fx_service=fx)
    orch.create_account("acc_us", "alice", "USD", initial_minor=50_000)  # $500.00
    orch.create_account("acc_eu", "bob", "EUR", initial_minor=0)

    quote = fx.create_quote("USD", "EUR", source_amount_minor=10_000, ttl_seconds=60.0, now_ts=1000.0)
    assert quote.fee_minor == 100  # $1.00
    assert quote.net_source_minor == 9_900  # $99.00
    assert quote.dest_amount_minor == 9_108  # €91.08

    tr = orch.initiate_transfer("acc_us", "acc_eu", 10_000, "tx_fx_1", fx_quote_id=quote.quote_id, now_ts=1010.0)
    assert tr.status == TransferStatus.SOURCE_DEBITED
    assert orch.get_account("acc_us").balance_minor == 40_000

    # Replay same idempotency key -> exact same transfer_id, no second debit
    replay = orch.initiate_transfer("acc_us", "acc_eu", 10_000, "tx_fx_1", fx_quote_id=quote.quote_id, now_ts=1012.0)
    assert replay.transfer_id == tr.transfer_id
    assert orch.get_account("acc_us").balance_minor == 40_000

    # Run Outbox Relay -> FX -> Credit Dest
    processed = orch.relay_and_process_outbox()
    assert processed == 2  # SourceDebited -> FxConverted
    assert orch.get_transfer(tr.transfer_id).status == TransferStatus.COMPLETED
    assert orch.get_account("acc_eu").balance_minor == 9_108

    # 2. Different minor-unit currency test: USD (2 decimals) -> JPY (0 decimals)
    orch.create_account("acc_jp", "kenji", "JPY", initial_minor=0)
    jpy_quote = fx.create_quote("USD", "JPY", source_amount_minor=10_000, ttl_seconds=60.0, now_ts=2000.0)
    # net $99.00 * 150 = 14,850 JPY (integer minor units!)
    assert jpy_quote.dest_amount_minor == 14_850
    tr_jp = orch.initiate_transfer("acc_us", "acc_jp", 10_000, "tx_fx_jp", fx_quote_id=jpy_quote.quote_id, now_ts=2005.0)
    orch.relay_and_process_outbox()
    assert orch.get_transfer(tr_jp.transfer_id).status == TransferStatus.COMPLETED
    assert orch.get_account("acc_jp").balance_minor == 14_850

    # 3. Duplicate Outbox event delivery test (at-least-once safety)
    events = orch.outbox.all_events()
    for ev in events:
        orch.handle_event(ev)  # Replay every event again!
    assert orch.get_account("acc_eu").balance_minor == 9_108
    assert orch.get_account("acc_jp").balance_minor == 14_850

    # 4. Expired & reused FX quote rejection
    exp_q = fx.create_quote("USD", "EUR", 5_000, ttl_seconds=5.0, now_ts=3000.0)
    try:
        orch.initiate_transfer("acc_us", "acc_eu", 5_000, "tx_expired_q", fx_quote_id=exp_q.quote_id, now_ts=3010.0)
        raise AssertionError("Expired FX quote must fail")
    except QuoteExpiredError:
        pass

    try:
        orch.initiate_transfer("acc_us", "acc_eu", 10_000, "tx_reuse_q", fx_quote_id=quote.quote_id, now_ts=1020.0)
        raise AssertionError("Already-consumed FX quote must fail")
    except QuoteAlreadyConsumedError:
        pass

    # 5. Idempotency payload mismatch rejection
    try:
        orch.initiate_transfer("acc_us", "acc_eu", 20_000, "tx_fx_1", fx_quote_id=quote.quote_id)
        raise AssertionError("Reused idempotency key with different payload must fail")
    except IdempotencyConflictError:
        pass

    # 6. Compensating Transaction when destination account is CLOSED/BLOCKED mid-flight
    orch.create_account("acc_closed", "charlie", "EUR", initial_minor=0)
    comp_q = fx.create_quote("USD", "EUR", 5_000, ttl_seconds=60.0, now_ts=4000.0)
    before_bal = orch.get_account("acc_us").balance_minor
    tr_comp = orch.initiate_transfer("acc_us", "acc_closed", 5_000, "tx_comp_1", fx_quote_id=comp_q.quote_id, now_ts=4001.0)
    assert orch.get_account("acc_us").balance_minor == before_bal - 5_000

    # Destination closes before Saga reaches Step 3
    orch.set_account_status("acc_closed", AccountStatus.CLOSED)
    orch.relay_and_process_outbox()

    comp_record = orch.get_transfer(tr_comp.transfer_id)
    assert comp_record.status == TransferStatus.FAILED_REFUNDED
    assert orch.get_account("acc_us").balance_minor == before_bal  # Fully refunded (principal + fee)!
    assert orch.get_account("acc_closed").balance_minor == 0
    # Original debit postings remain immutable; refund postings were appended
    assert len(orch.ledger.postings_for_transfer(tr_comp.transfer_id)) >= 4

    # 7. Concurrent domestic transfers competing for limited balance (no negative balance)
    conc_orch = TransferOrchestrator()
    conc_orch.create_account("c_src", "src", "USD", initial_minor=10_000)
    conc_orch.create_account("c_dst", "dst", "USD", initial_minor=0)

    wins = 0
    fails = 0
    count_lock = threading.Lock()

    def worker(idx: int) -> None:
        nonlocal wins, fails
        try:
            conc_orch.initiate_transfer("c_src", "c_dst", 2_500, f"conc_{idx}")
            with count_lock:
                wins += 1
        except InsufficientFundsError:
            with count_lock:
                fails += 1

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    conc_orch.relay_and_process_outbox()

    assert wins == 4 and fails == 6
    assert conc_orch.get_account("c_src").balance_minor == 0
    assert conc_orch.get_account("c_dst").balance_minor == 10_000

    # 8. Verify per-currency zero-sum invariant across ALL ledgers
    for ledger in (orch.ledger, conc_orch.ledger):
        net_sums = ledger.per_currency_net_sums()
        for curr, net in net_sums.items():
            assert net == 0, f"Currency {curr} ledger unbalanced: net={net}"

    print("All Money Transfer System LLD tests passed!")


if __name__ == "__main__":
    run_tests()
