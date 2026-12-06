"""Low-Level Design (LLD) reference implementation for a Digital Wallet.

Covers the core architecture & concurrency pillars:
1. Ledger-Backed Balances & Integer Minor Units:
   - All money represented strictly as integer minor units (`int` cents/paise).
   - Materialized `(available_minor, held_minor)` updated atomically alongside an
     append-only `DoubleEntryLedger` enforcing zero-sum (`SUM(debits) == SUM(credits)`).
2. Two-Phase Authorization Holds (`HoldStatus`):
   - `reserve_hold`: moves funds from `available_minor` -> `held_minor`.
   - `capture_hold`: full or partial capture; unused portion auto-released to `available_minor`.
   - `release_hold` / `expire_stale_holds`: returns held funds safely with state guards.
3. Deadlock-Free Concurrency (`ConcurrencyStrategy`):
   - `PessimisticOrderedLockStrategy`: acquires per-wallet locks in canonical sorted
     `wallet_id` order (`sorted(set(wallet_ids))`), eliminating circular waits.
   - `OptimisticRetryStrategy`: version-based CAS (`OptimisticLockError`) with bounded
     exponential backoff + jitter.
4. Hot-Account Sharding (`HotAccountRouter`):
   - Splits mega-merchant / fee accounts across `K` sub-shards (`m_uber#0..K-1`).
   - Credits scatter deterministically/round-robin; reads aggregate across shards;
     `consolidate_hot_account()` sweeps shard balances back into the primary shard.
5. Idempotency Guard (`IdempotencyStore`):
   - Enforces `(idempotency_key, request_hash)` uniqueness: replays exact cached
     receipts, rejects payload mismatches, and blocks concurrent in-flight duplicates.
"""

from __future__ import annotations

import hashlib
import json
import random
import threading
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, TypeVar

T = TypeVar("T")


# ---------------------------------------------------------------------------
# 1. Domain Exceptions
# ---------------------------------------------------------------------------


class WalletError(Exception):
    """Base exception for wallet domain errors."""


class WalletNotFoundError(WalletError):
    pass


class WalletFrozenError(WalletError):
    pass


class InsufficientFundsError(WalletError):
    pass


class CurrencyMismatchError(WalletError):
    pass


class InvalidAmountError(WalletError):
    pass


class HoldNotFoundError(WalletError):
    pass


class InvalidHoldStateError(WalletError):
    pass


class IdempotencyConflictError(WalletError):
    """Raised when an idempotency key is in-flight or reused with different payload."""


class OptimisticLockError(WalletError):
    """Raised when OCC version check fails after retries."""


# ---------------------------------------------------------------------------
# 2. Core Data Models & Enums
# ---------------------------------------------------------------------------


class WalletType(Enum):
    USER = "USER"
    MERCHANT = "MERCHANT"
    SYSTEM_CLEARING = "SYSTEM_CLEARING"
    FEE = "FEE"


class WalletStatus(Enum):
    ACTIVE = "ACTIVE"
    FROZEN = "FROZEN"
    CLOSED = "CLOSED"


class HoldStatus(Enum):
    RESERVED = "RESERVED"
    CAPTURED = "CAPTURED"
    RELEASED = "RELEASED"
    EXPIRED = "EXPIRED"


class TxType(Enum):
    TOPUP = "TOPUP"
    WITHDRAWAL = "WITHDRAWAL"
    P2P = "P2P"
    MERCHANT_PAY = "MERCHANT_PAY"
    HOLD_CAPTURE = "HOLD_CAPTURE"
    SHARD_CONSOLIDATION = "SHARD_CONSOLIDATION"


@dataclass
class Wallet:
    wallet_id: str
    owner_id: str
    wallet_type: WalletType
    currency: str
    available_minor: int = 0
    held_minor: int = 0
    status: WalletStatus = WalletStatus.ACTIVE
    version: int = 0
    allow_negative: bool = False  # True only for SYSTEM_CLEARING external offset accounts

    @property
    def total_minor(self) -> int:
        return self.available_minor + self.held_minor

    def clone(self) -> "Wallet":
        return Wallet(
            wallet_id=self.wallet_id,
            owner_id=self.owner_id,
            wallet_type=self.wallet_type,
            currency=self.currency,
            available_minor=self.available_minor,
            held_minor=self.held_minor,
            status=self.status,
            version=self.version,
            allow_negative=self.allow_negative,
        )


@dataclass
class WalletHold:
    hold_id: str
    wallet_id: str
    merchant_id: str
    currency: str
    amount_minor: int
    captured_minor: int = 0
    status: HoldStatus = HoldStatus.RESERVED
    expires_at: float = 0.0
    created_at: float = field(default_factory=time.time)

    def clone(self) -> "WalletHold":
        return WalletHold(
            hold_id=self.hold_id,
            wallet_id=self.wallet_id,
            merchant_id=self.merchant_id,
            currency=self.currency,
            amount_minor=self.amount_minor,
            captured_minor=self.captured_minor,
            status=self.status,
            expires_at=self.expires_at,
            created_at=self.created_at,
        )


@dataclass(frozen=True)
class LedgerPosting:
    wallet_id: str
    direction: int  # -1 = DEBIT, +1 = CREDIT
    amount_minor: int
    balance_after_minor: int


@dataclass(frozen=True)
class LedgerJournal:
    journal_id: str
    idempotency_key: str
    tx_type: TxType
    currency: str
    postings: Tuple[LedgerPosting, ...]
    created_at: float = field(default_factory=time.time)

    def net_sum(self) -> int:
        return sum(p.direction * p.amount_minor for p in self.postings)


@dataclass(frozen=True)
class TxReceipt:
    journal_id: str
    tx_type: TxType
    currency: str
    amount_minor: int
    from_wallet_id: str
    to_wallet_id: str
    fee_minor: int = 0
    hold_id: Optional[str] = None
    released_minor: int = 0


@dataclass(frozen=True)
class BalanceSummary:
    wallet_id: str
    currency: str
    available_minor: int
    held_minor: int
    total_minor: int
    shard_count: int


# ---------------------------------------------------------------------------
# 3. Double-Entry Ledger (Immutable Source of Truth)
# ---------------------------------------------------------------------------


class DoubleEntryLedger:
    """Append-only double-entry ledger enforcing zero-sum invariants."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._journals: List[LedgerJournal] = []

    def append(
        self,
        tx_type: TxType,
        currency: str,
        postings: Sequence[LedgerPosting],
        idempotency_key: str,
    ) -> LedgerJournal:
        if not postings:
            raise InvalidAmountError("Ledger journal must have at least two postings.")
        net = sum(p.direction * p.amount_minor for p in postings)
        if net != 0:
            raise WalletError(f"Unbalanced journal rejected: net={net} != 0")
        for p in postings:
            if p.amount_minor <= 0 or p.direction not in (-1, 1):
                raise InvalidAmountError("Invalid posting amount or direction.")

        journal = LedgerJournal(
            journal_id=f"jrn_{uuid.uuid4().hex[:12]}",
            idempotency_key=idempotency_key,
            tx_type=tx_type,
            currency=currency,
            postings=tuple(postings),
        )
        with self._lock:
            self._journals.append(journal)
        return journal

    def all_journals(self) -> List[LedgerJournal]:
        with self._lock:
            return list(self._journals)

    def verify_zero_sum_invariant(self) -> bool:
        with self._lock:
            return all(j.net_sum() == 0 for j in self._journals)

    def ledger_balance_for(self, wallet_ids: Sequence[str]) -> int:
        targets = set(wallet_ids)
        total = 0
        with self._lock:
            for j in self._journals:
                for p in j.postings:
                    if p.wallet_id in targets:
                        total += p.direction * p.amount_minor
        return total


# ---------------------------------------------------------------------------
# 4. Idempotency Store
# ---------------------------------------------------------------------------


class IdempotencyState(Enum):
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"


@dataclass
class IdempotencyRecord:
    key: str
    request_hash: str
    state: IdempotencyState
    response: Any = None


class IdempotencyStore:
    """Thread-safe idempotency guard with payload-hash verification."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._records: Dict[str, IdempotencyRecord] = {}

    @staticmethod
    def hash_payload(payload: Dict[str, Any]) -> str:
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    def begin(self, key: str, request_hash: str) -> Tuple[bool, Any]:
        """Register an in-flight key. Returns (is_replay, cached_response)."""
        if not key:
            raise WalletError("Idempotency-Key must be non-empty.")
        with self._lock:
            existing = self._records.get(key)
            if existing is None:
                self._records[key] = IdempotencyRecord(
                    key=key,
                    request_hash=request_hash,
                    state=IdempotencyState.IN_PROGRESS,
                )
                return False, None
            if existing.request_hash != request_hash:
                raise IdempotencyConflictError(
                    f"Idempotency-Key '{key}' reused with different payload."
                )
            if existing.state == IdempotencyState.IN_PROGRESS:
                raise IdempotencyConflictError(
                    f"Idempotency-Key '{key}' is currently in progress."
                )
            return True, existing.response

    def complete(self, key: str, response: Any) -> None:
        with self._lock:
            rec = self._records[key]
            rec.state = IdempotencyState.COMPLETED
            rec.response = response

    def abort(self, key: str) -> None:
        with self._lock:
            rec = self._records.get(key)
            if rec is not None and rec.state == IdempotencyState.IN_PROGRESS:
                del self._records[key]


# ---------------------------------------------------------------------------
# 5. Hot-Account Router (Sharded Sub-Accounts)
# ---------------------------------------------------------------------------


class HotAccountRouter:
    """Routes credits across K sub-shards for high-throughput merchant/fee wallets."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._shard_counts: Dict[str, int] = {}

    @staticmethod
    def shard_id(base_wallet_id: str, index: int) -> str:
        return f"{base_wallet_id}#shard_{index}"

    def register_hot_account(self, base_wallet_id: str, num_shards: int) -> List[str]:
        if num_shards < 2:
            raise ValueError("Hot account must have at least 2 shards.")
        with self._lock:
            self._shard_counts[base_wallet_id] = num_shards
        return [self.shard_id(base_wallet_id, i) for i in range(num_shards)]

    def is_hot(self, base_wallet_id: str) -> bool:
        with self._lock:
            return base_wallet_id in self._shard_counts

    def all_shard_ids(self, base_wallet_id: str) -> List[str]:
        with self._lock:
            count = self._shard_counts.get(base_wallet_id)
        if count is None:
            return [base_wallet_id]
        return [self.shard_id(base_wallet_id, i) for i in range(count)]

    def resolve_credit_target(self, wallet_id: str, routing_seed: str) -> str:
        with self._lock:
            count = self._shard_counts.get(wallet_id)
        if count is None:
            return wallet_id
        digest = hashlib.sha256(routing_seed.encode("utf-8")).digest()
        idx = int.from_bytes(digest[:4], "big") % count
        return self.shard_id(wallet_id, idx)

    def primary_shard_id(self, wallet_id: str) -> str:
        with self._lock:
            count = self._shard_counts.get(wallet_id)
        if count is None:
            return wallet_id
        return self.shard_id(wallet_id, 0)


# ---------------------------------------------------------------------------
# 6. Wallet Store & Concurrency Strategies (Pessimistic Ordered vs OCC)
# ---------------------------------------------------------------------------


class WalletStore:
    """In-memory transactional storage simulating row-level locks & OCC versions."""

    def __init__(self) -> None:
        self._meta_lock = threading.Lock()
        self._wallets: Dict[str, Wallet] = {}
        self._holds: Dict[str, WalletHold] = {}
        self._wallet_locks: Dict[str, threading.RLock] = {}

    def create_wallet(self, wallet: Wallet) -> Wallet:
        with self._meta_lock:
            if wallet.wallet_id in self._wallets:
                raise WalletError(f"Wallet '{wallet.wallet_id}' already exists.")
            self._wallets[wallet.wallet_id] = wallet.clone()
            self._wallet_locks[wallet.wallet_id] = threading.RLock()
            return wallet.clone()

    def get_wallet_snapshot(self, wallet_id: str) -> Wallet:
        with self._meta_lock:
            w = self._wallets.get(wallet_id)
            if w is None:
                raise WalletNotFoundError(f"Wallet '{wallet_id}' not found.")
            return w.clone()

    def get_lock(self, wallet_id: str) -> threading.RLock:
        with self._meta_lock:
            lock = self._wallet_locks.get(wallet_id)
            if lock is None:
                raise WalletNotFoundError(f"Wallet '{wallet_id}' not found.")
            return lock

    def read_for_tx(self, wallet_ids: Sequence[str]) -> Dict[str, Wallet]:
        with self._meta_lock:
            result: Dict[str, Wallet] = {}
            for wid in wallet_ids:
                w = self._wallets.get(wid)
                if w is None:
                    raise WalletNotFoundError(f"Wallet '{wid}' not found.")
                result[wid] = w.clone()
            return result

    def commit_wallets_occ(self, updated: Dict[str, Wallet], expected_versions: Dict[str, int]) -> None:
        """Atomic multi-row CAS check simulating an ACID DB transaction."""
        with self._meta_lock:
            for wid, expected_ver in expected_versions.items():
                current = self._wallets.get(wid)
                if current is None:
                    raise WalletNotFoundError(f"Wallet '{wid}' not found.")
                if current.version != expected_ver:
                    raise OptimisticLockError(
                        f"OCC conflict on '{wid}': expected v{expected_ver}, got v{current.version}"
                    )
            for wid, new_state in updated.items():
                committed = new_state.clone()
                committed.version += 1
                self._wallets[wid] = committed

    def save_hold(self, hold: WalletHold) -> None:
        with self._meta_lock:
            self._holds[hold.hold_id] = hold.clone()

    def get_hold(self, hold_id: str) -> WalletHold:
        with self._meta_lock:
            h = self._holds.get(hold_id)
            if h is None:
                raise HoldNotFoundError(f"Hold '{hold_id}' not found.")
            return h.clone()

    def list_expired_reserved_holds(self, now_ts: float) -> List[WalletHold]:
        with self._meta_lock:
            return [
                h.clone()
                for h in self._holds.values()
                if h.status == HoldStatus.RESERVED and h.expires_at <= now_ts
            ]

    def all_wallets(self) -> List[Wallet]:
        with self._meta_lock:
            return [w.clone() for w in self._wallets.values()]


class ConcurrencyStrategy(ABC):
    """Strategy interface for executing atomic multi-wallet mutations."""

    @abstractmethod
    def execute(
        self,
        store: WalletStore,
        wallet_ids: Sequence[str],
        mutator: Callable[[Dict[str, Wallet]], T],
    ) -> T:
        """Load wallets, apply `mutator`, and commit atomically."""


class PessimisticOrderedLockStrategy(ConcurrencyStrategy):
    """Acquires per-wallet locks in canonical sorted wallet_id order (deadlock-free)."""

    def execute(
        self,
        store: WalletStore,
        wallet_ids: Sequence[str],
        mutator: Callable[[Dict[str, Wallet]], T],
    ) -> T:
        ordered_ids = sorted(set(wallet_ids))
        locks = [store.get_lock(wid) for wid in ordered_ids]
        acquired: List[threading.RLock] = []
        try:
            for lk in locks:
                lk.acquire()
                acquired.append(lk)
            working = store.read_for_tx(ordered_ids)
            expected_versions = {wid: w.version for wid, w in working.items()}
            result = mutator(working)
            store.commit_wallets_occ(working, expected_versions)
            return result
        finally:
            for lk in reversed(acquired):
                lk.release()


class OptimisticRetryStrategy(ConcurrencyStrategy):
    """Optimistic Concurrency Control (OCC) with bounded exponential backoff + jitter."""

    def __init__(self, max_retries: int = 8, base_backoff_sec: float = 0.001) -> None:
        self._max_retries = max_retries
        self._base_backoff_sec = base_backoff_sec

    def execute(
        self,
        store: WalletStore,
        wallet_ids: Sequence[str],
        mutator: Callable[[Dict[str, Wallet]], T],
    ) -> T:
        unique_ids = sorted(set(wallet_ids))
        last_err: Optional[OptimisticLockError] = None
        for attempt in range(self._max_retries):
            working = store.read_for_tx(unique_ids)
            expected_versions = {wid: w.version for wid, w in working.items()}
            result = mutator(working)
            try:
                store.commit_wallets_occ(working, expected_versions)
                return result
            except OptimisticLockError as err:
                last_err = err
                sleep_s = self._base_backoff_sec * (2 ** min(attempt, 5))
                sleep_s *= random.uniform(0.5, 1.5)
                time.sleep(sleep_s)
        raise OptimisticLockError(
            f"Exceeded {self._max_retries} OCC retries on {unique_ids}: {last_err}"
        )


# ---------------------------------------------------------------------------
# 7. Wallet Service (Orchestrates Ledger, Holds, Idempotency & Sharding)
# ---------------------------------------------------------------------------


class WalletService:
    """Core Digital Wallet engine coordinating ledger, holds, locks, and hot shards."""

    CLEARING_PREFIX = "SYS_CLEARING_"

    def __init__(
        self,
        concurrency: Optional[ConcurrencyStrategy] = None,
        store: Optional[WalletStore] = None,
        ledger: Optional[DoubleEntryLedger] = None,
        hot_router: Optional[HotAccountRouter] = None,
    ) -> None:
        self.store = store or WalletStore()
        self.ledger = ledger or DoubleEntryLedger()
        self.idempotency = IdempotencyStore()
        self.hot_router = hot_router or HotAccountRouter()
        self.concurrency = concurrency or PessimisticOrderedLockStrategy()

    def _ensure_clearing_wallet(self, currency: str) -> str:
        cid = f"{self.CLEARING_PREFIX}{currency}"
        try:
            self.store.get_wallet_snapshot(cid)
        except WalletNotFoundError:
            try:
                self.store.create_wallet(
                    Wallet(
                        wallet_id=cid,
                        owner_id="SYSTEM",
                        wallet_type=WalletType.SYSTEM_CLEARING,
                        currency=currency,
                        available_minor=0,
                        allow_negative=True,
                    )
                )
            except WalletError:
                pass
        return cid

    def create_wallet(
        self,
        wallet_id: str,
        owner_id: str,
        currency: str,
        wallet_type: WalletType = WalletType.USER,
        hot_shards: int = 0,
    ) -> Wallet:
        self._ensure_clearing_wallet(currency)
        if hot_shards >= 2:
            shard_ids = self.hot_router.register_hot_account(wallet_id, hot_shards)
            first: Optional[Wallet] = None
            for sid in shard_ids:
                w = self.store.create_wallet(
                    Wallet(
                        wallet_id=sid,
                        owner_id=owner_id,
                        wallet_type=wallet_type,
                        currency=currency,
                    )
                )
                if first is None:
                    first = w
            assert first is not None
            return first
        return self.store.create_wallet(
            Wallet(
                wallet_id=wallet_id,
                owner_id=owner_id,
                wallet_type=wallet_type,
                currency=currency,
            )
        )

    def freeze_wallet(self, wallet_id: str) -> None:
        for sid in self.hot_router.all_shard_ids(wallet_id):
            def _freeze(wallets: Dict[str, Wallet], target: str = sid) -> None:
                wallets[target].status = WalletStatus.FROZEN
            self.concurrency.execute(self.store, [sid], _freeze)

    def get_balance(self, wallet_id: str) -> BalanceSummary:
        shards = self.hot_router.all_shard_ids(wallet_id)
        avail = 0
        held = 0
        currency = ""
        for sid in shards:
            w = self.store.get_wallet_snapshot(sid)
            avail += w.available_minor
            held += w.held_minor
            currency = w.currency
        return BalanceSummary(
            wallet_id=wallet_id,
            currency=currency,
            available_minor=avail,
            held_minor=held,
            total_minor=avail + held,
            shard_count=len(shards),
        )

    @staticmethod
    def _validate_positive_int(amount_minor: int) -> None:
        if not isinstance(amount_minor, int) or isinstance(amount_minor, bool) or amount_minor <= 0:
            raise InvalidAmountError(f"Amount must be positive int minor units, got {amount_minor!r}")

    @staticmethod
    def _validate_active(wallet: Wallet) -> None:
        if wallet.status != WalletStatus.ACTIVE:
            raise WalletFrozenError(f"Wallet '{wallet.wallet_id}' is {wallet.status.value}")

    def _run_idempotent(
        self,
        idempotency_key: str,
        payload: Dict[str, Any],
        fn: Callable[[], T],
    ) -> T:
        req_hash = self.idempotency.hash_payload(payload)
        is_replay, cached = self.idempotency.begin(idempotency_key, req_hash)
        if is_replay:
            return cached
        try:
            result = fn()
            self.idempotency.complete(idempotency_key, result)
            return result
        except Exception:
            self.idempotency.abort(idempotency_key)
            raise

    def topup(
        self,
        wallet_id: str,
        amount_minor: int,
        currency: str,
        idempotency_key: str,
    ) -> TxReceipt:
        self._validate_positive_int(amount_minor)
        payload = {"op": "topup", "wallet_id": wallet_id, "amount": amount_minor, "currency": currency}

        def _op() -> TxReceipt:
            clearing_id = self._ensure_clearing_wallet(currency)
            target_id = self.hot_router.resolve_credit_target(wallet_id, idempotency_key)

            def _mutate(wallets: Dict[str, Wallet]) -> TxReceipt:
                dst = wallets[target_id]
                clr = wallets[clearing_id]
                self._validate_active(dst)
                if dst.currency != currency:
                    raise CurrencyMismatchError(f"Expected {dst.currency}, got {currency}")
                clr.available_minor -= amount_minor
                dst.available_minor += amount_minor
                journal = self.ledger.append(
                    tx_type=TxType.TOPUP,
                    currency=currency,
                    idempotency_key=idempotency_key,
                    postings=[
                        LedgerPosting(clearing_id, -1, amount_minor, clr.total_minor),
                        LedgerPosting(target_id, +1, amount_minor, dst.total_minor),
                    ],
                )
                return TxReceipt(
                    journal_id=journal.journal_id,
                    tx_type=TxType.TOPUP,
                    currency=currency,
                    amount_minor=amount_minor,
                    from_wallet_id=clearing_id,
                    to_wallet_id=target_id,
                )

            return self.concurrency.execute(self.store, [clearing_id, target_id], _mutate)

        return self._run_idempotent(idempotency_key, payload, _op)

    def transfer(
        self,
        from_wallet_id: str,
        to_wallet_id: str,
        amount_minor: int,
        currency: str,
        idempotency_key: str,
        fee_wallet_id: Optional[str] = None,
        fee_minor: int = 0,
        tx_type: TxType = TxType.P2P,
    ) -> TxReceipt:
        self._validate_positive_int(amount_minor)
        if fee_minor < 0 or fee_minor >= amount_minor:
            raise InvalidAmountError("fee_minor must satisfy 0 <= fee_minor < amount_minor")
        if from_wallet_id == to_wallet_id:
            raise WalletError("Self-transfer is not allowed.")

        payload = {
            "op": "transfer",
            "from": from_wallet_id,
            "to": to_wallet_id,
            "amount": amount_minor,
            "currency": currency,
            "fee_wallet": fee_wallet_id,
            "fee": fee_minor,
        }

        def _op() -> TxReceipt:
            src_id = self.hot_router.primary_shard_id(from_wallet_id)
            dst_id = self.hot_router.resolve_credit_target(to_wallet_id, idempotency_key)
            involved = [src_id, dst_id]
            fee_target_id: Optional[str] = None
            if fee_minor > 0:
                if not fee_wallet_id:
                    raise WalletError("fee_wallet_id required when fee_minor > 0")
                fee_target_id = self.hot_router.resolve_credit_target(fee_wallet_id, idempotency_key)
                involved.append(fee_target_id)

            def _mutate(wallets: Dict[str, Wallet]) -> TxReceipt:
                src = wallets[src_id]
                dst = wallets[dst_id]
                self._validate_active(src)
                self._validate_active(dst)
                if src.currency != currency or dst.currency != currency:
                    raise CurrencyMismatchError("Currency mismatch between wallets.")
                if src.available_minor < amount_minor:
                    raise InsufficientFundsError(
                        f"Wallet '{src_id}' has {src.available_minor}, needs {amount_minor}"
                    )

                net_to_dst = amount_minor - fee_minor
                src.available_minor -= amount_minor
                dst.available_minor += net_to_dst
                postings = [
                    LedgerPosting(src_id, -1, amount_minor, src.total_minor),
                    LedgerPosting(dst_id, +1, net_to_dst, dst.total_minor),
                ]
                if fee_minor > 0 and fee_target_id is not None:
                    fee_w = wallets[fee_target_id]
                    self._validate_active(fee_w)
                    if fee_w.currency != currency:
                        raise CurrencyMismatchError("Fee wallet currency mismatch.")
                    fee_w.available_minor += fee_minor
                    postings.append(LedgerPosting(fee_target_id, +1, fee_minor, fee_w.total_minor))

                journal = self.ledger.append(
                    tx_type=tx_type,
                    currency=currency,
                    idempotency_key=idempotency_key,
                    postings=postings,
                )
                return TxReceipt(
                    journal_id=journal.journal_id,
                    tx_type=tx_type,
                    currency=currency,
                    amount_minor=amount_minor,
                    from_wallet_id=src_id,
                    to_wallet_id=dst_id,
                    fee_minor=fee_minor,
                )

            return self.concurrency.execute(self.store, involved, _mutate)

        return self._run_idempotent(idempotency_key, payload, _op)

    def reserve_hold(
        self,
        wallet_id: str,
        merchant_id: str,
        amount_minor: int,
        currency: str,
        ttl_seconds: float,
        idempotency_key: str,
        now_ts: Optional[float] = None,
    ) -> WalletHold:
        self._validate_positive_int(amount_minor)
        if ttl_seconds <= 0:
            raise InvalidAmountError("ttl_seconds must be positive.")
        ts = now_ts if now_ts is not None else time.time()
        payload = {
            "op": "reserve",
            "wallet_id": wallet_id,
            "merchant_id": merchant_id,
            "amount": amount_minor,
            "currency": currency,
        }

        def _op() -> WalletHold:
            src_id = self.hot_router.primary_shard_id(wallet_id)

            def _mutate(wallets: Dict[str, Wallet]) -> WalletHold:
                w = wallets[src_id]
                self._validate_active(w)
                if w.currency != currency:
                    raise CurrencyMismatchError("Wallet currency mismatch.")
                if w.available_minor < amount_minor:
                    raise InsufficientFundsError(
                        f"Insufficient available balance: {w.available_minor} < {amount_minor}"
                    )
                w.available_minor -= amount_minor
                w.held_minor += amount_minor
                hold = WalletHold(
                    hold_id=f"hold_{uuid.uuid4().hex[:12]}",
                    wallet_id=src_id,
                    merchant_id=merchant_id,
                    currency=currency,
                    amount_minor=amount_minor,
                    status=HoldStatus.RESERVED,
                    expires_at=ts + ttl_seconds,
                    created_at=ts,
                )
                self.store.save_hold(hold)
                return hold.clone()

            return self.concurrency.execute(self.store, [src_id], _mutate)

        return self._run_idempotent(idempotency_key, payload, _op)

    def capture_hold(
        self,
        hold_id: str,
        capture_amount_minor: int,
        idempotency_key: str,
        fee_wallet_id: Optional[str] = None,
        fee_minor: int = 0,
        now_ts: Optional[float] = None,
    ) -> TxReceipt:
        self._validate_positive_int(capture_amount_minor)
        if fee_minor < 0 or fee_minor >= capture_amount_minor:
            raise InvalidAmountError("fee_minor must satisfy 0 <= fee_minor < capture_amount_minor")
        ts = now_ts if now_ts is not None else time.time()
        payload = {
            "op": "capture",
            "hold_id": hold_id,
            "capture_amount": capture_amount_minor,
            "fee": fee_minor,
        }

        def _op() -> TxReceipt:
            hold_snapshot = self.store.get_hold(hold_id)
            dst_id = self.hot_router.resolve_credit_target(hold_snapshot.merchant_id, idempotency_key)
            involved = [hold_snapshot.wallet_id, dst_id]
            fee_target_id: Optional[str] = None
            if fee_minor > 0:
                if not fee_wallet_id:
                    raise WalletError("fee_wallet_id required when fee_minor > 0")
                fee_target_id = self.hot_router.resolve_credit_target(fee_wallet_id, idempotency_key)
                involved.append(fee_target_id)

            def _mutate(wallets: Dict[str, Wallet]) -> TxReceipt:
                hold = self.store.get_hold(hold_id)
                if hold.status != HoldStatus.RESERVED:
                    raise InvalidHoldStateError(f"Hold '{hold_id}' is {hold.status.value}, cannot capture.")
                if ts > hold.expires_at:
                    raise InvalidHoldStateError(f"Hold '{hold_id}' has expired.")
                if capture_amount_minor > hold.amount_minor:
                    raise InvalidAmountError(
                        f"Capture {capture_amount_minor} exceeds reserved {hold.amount_minor}"
                    )

                payer = wallets[hold.wallet_id]
                merchant = wallets[dst_id]
                self._validate_active(merchant)
                if payer.held_minor < hold.amount_minor:
                    raise WalletError("Corrupted held_minor invariant.")

                unused_minor = hold.amount_minor - capture_amount_minor
                payer.held_minor -= hold.amount_minor
                payer.available_minor += unused_minor

                net_merchant = capture_amount_minor - fee_minor
                merchant.available_minor += net_merchant

                postings = [
                    LedgerPosting(hold.wallet_id, -1, capture_amount_minor, payer.total_minor),
                    LedgerPosting(dst_id, +1, net_merchant, merchant.total_minor),
                ]
                if fee_minor > 0 and fee_target_id is not None:
                    fee_w = wallets[fee_target_id]
                    self._validate_active(fee_w)
                    fee_w.available_minor += fee_minor
                    postings.append(LedgerPosting(fee_target_id, +1, fee_minor, fee_w.total_minor))

                journal = self.ledger.append(
                    tx_type=TxType.HOLD_CAPTURE,
                    currency=hold.currency,
                    idempotency_key=idempotency_key,
                    postings=postings,
                )
                hold.captured_minor = capture_amount_minor
                hold.status = HoldStatus.CAPTURED
                self.store.save_hold(hold)
                return TxReceipt(
                    journal_id=journal.journal_id,
                    tx_type=TxType.HOLD_CAPTURE,
                    currency=hold.currency,
                    amount_minor=capture_amount_minor,
                    from_wallet_id=hold.wallet_id,
                    to_wallet_id=dst_id,
                    fee_minor=fee_minor,
                    hold_id=hold_id,
                    released_minor=unused_minor,
                )

            return self.concurrency.execute(self.store, involved, _mutate)

        return self._run_idempotent(idempotency_key, payload, _op)

    def release_hold(
        self,
        hold_id: str,
        idempotency_key: str,
        mark_expired: bool = False,
    ) -> WalletHold:
        payload = {"op": "release", "hold_id": hold_id, "expired": mark_expired}

        def _op() -> WalletHold:
            hold_snapshot = self.store.get_hold(hold_id)

            def _mutate(wallets: Dict[str, Wallet]) -> WalletHold:
                hold = self.store.get_hold(hold_id)
                if hold.status != HoldStatus.RESERVED:
                    raise InvalidHoldStateError(f"Hold '{hold_id}' is {hold.status.value}, cannot release.")
                payer = wallets[hold.wallet_id]
                payer.held_minor -= hold.amount_minor
                payer.available_minor += hold.amount_minor
                hold.status = HoldStatus.EXPIRED if mark_expired else HoldStatus.RELEASED
                self.store.save_hold(hold)
                return hold.clone()

            return self.concurrency.execute(self.store, [hold_snapshot.wallet_id], _mutate)

        return self._run_idempotent(idempotency_key, payload, _op)

    def expire_stale_holds(self, now_ts: Optional[float] = None) -> int:
        ts = now_ts if now_ts is not None else time.time()
        expired_count = 0
        for hold in self.store.list_expired_reserved_holds(ts):
            try:
                self.release_hold(
                    hold.hold_id,
                    idempotency_key=f"sys_expire_{hold.hold_id}",
                    mark_expired=True,
                )
                expired_count += 1
            except InvalidHoldStateError:
                pass
        return expired_count

    def consolidate_hot_account(self, base_wallet_id: str) -> int:
        """Sweeps balances from shards #1..K-1 into #shard_0 for payout readiness."""
        shards = self.hot_router.all_shard_ids(base_wallet_id)
        if len(shards) < 2:
            return 0
        primary = shards[0]
        total_swept = 0
        for sid in shards[1:]:
            snap = self.store.get_wallet_snapshot(sid)
            if snap.available_minor <= 0:
                continue

            def _sweep(wallets: Dict[str, Wallet], src_id: str = sid) -> int:
                src = wallets[src_id]
                dst = wallets[primary]
                amt = src.available_minor
                if amt <= 0:
                    return 0
                src.available_minor -= amt
                dst.available_minor += amt
                self.ledger.append(
                    tx_type=TxType.SHARD_CONSOLIDATION,
                    currency=src.currency,
                    idempotency_key=f"consolidate_{src_id}_{uuid.uuid4().hex[:8]}",
                    postings=[
                        LedgerPosting(src_id, -1, amt, src.total_minor),
                        LedgerPosting(primary, +1, amt, dst.total_minor),
                    ],
                )
                return amt

            total_swept += self.concurrency.execute(self.store, [sid, primary], _sweep)
        return total_swept

    def reconcile_all(self) -> None:
        """Verifies ledger zero-sum and materialized vs ledger balance parity."""
        assert self.ledger.verify_zero_sum_invariant(), "Global ledger zero-sum violated!"
        for w in self.store.all_wallets():
            ledger_bal = self.ledger.ledger_balance_for([w.wallet_id])
            assert w.total_minor == ledger_bal, (
                f"Parity mismatch on {w.wallet_id}: materialized={w.total_minor} vs ledger={ledger_bal}"
            )


# ---------------------------------------------------------------------------
# 8. Comprehensive Test Suite
# ---------------------------------------------------------------------------


def run_tests() -> None:
    print("Running Digital Wallet LLD tests...")

    # 1. Happy path: top-up, P2P with fee, reserve -> partial capture -> reconciliation
    svc = WalletService(concurrency=PessimisticOrderedLockStrategy())
    svc.create_wallet("w_alice", "alice", "USD")
    svc.create_wallet("w_bob", "bob", "USD")
    svc.create_wallet("w_fee", "platform", "USD", wallet_type=WalletType.FEE)
    svc.create_wallet("m_uber", "uber", "USD", wallet_type=WalletType.MERCHANT)

    svc.topup("w_alice", 10_000, "USD", "topup_1")  # $100.00
    r1 = svc.transfer("w_alice", "w_bob", 2_500, "USD", "p2p_1", fee_wallet_id="w_fee", fee_minor=50)
    assert r1.amount_minor == 2_500 and r1.fee_minor == 50
    assert svc.get_balance("w_alice").available_minor == 7_500
    assert svc.get_balance("w_bob").available_minor == 2_450
    assert svc.get_balance("w_fee").available_minor == 50

    # Reserve $50.00, partial capture $37.50 -> $12.50 released automatically
    hold = svc.reserve_hold("w_alice", "m_uber", 5_000, "USD", ttl_seconds=60.0, idempotency_key="hold_1", now_ts=1000.0)
    assert svc.get_balance("w_alice").available_minor == 2_500
    assert svc.get_balance("w_alice").held_minor == 5_000

    cap = svc.capture_hold(hold.hold_id, 3_750, idempotency_key="cap_1", fee_wallet_id="w_fee", fee_minor=100, now_ts=1010.0)
    assert cap.released_minor == 1_250
    assert svc.get_balance("w_alice").available_minor == 3_750
    assert svc.get_balance("w_alice").held_minor == 0
    assert svc.get_balance("m_uber").available_minor == 3_650
    assert svc.get_balance("w_fee").available_minor == 150
    svc.reconcile_all()

    # 2. Hold release & expiry sweeper
    h2 = svc.reserve_hold("w_alice", "m_uber", 1_000, "USD", ttl_seconds=10.0, idempotency_key="hold_2", now_ts=2000.0)
    svc.release_hold(h2.hold_id, idempotency_key="rel_2")
    assert svc.get_balance("w_alice").available_minor == 3_750
    assert svc.get_balance("w_alice").held_minor == 0

    h3 = svc.reserve_hold("w_alice", "m_uber", 1_000, "USD", ttl_seconds=10.0, idempotency_key="hold_3", now_ts=2000.0)
    expired = svc.expire_stale_holds(now_ts=2015.0)
    assert expired == 1
    assert svc.get_balance("w_alice").held_minor == 0
    try:
        svc.capture_hold(h3.hold_id, 500, idempotency_key="cap_expired", now_ts=2016.0)
        raise AssertionError("Should not capture expired hold")
    except InvalidHoldStateError:
        pass

    # 3. Idempotency replay & payload mismatch guard
    replay = svc.transfer("w_alice", "w_bob", 2_500, "USD", "p2p_1", fee_wallet_id="w_fee", fee_minor=50)
    assert replay.journal_id == r1.journal_id
    assert svc.get_balance("w_alice").available_minor == 3_750  # unchanged
    try:
        svc.transfer("w_alice", "w_bob", 9_999, "USD", "p2p_1")
        raise AssertionError("Should reject reused idempotency key with different payload")
    except IdempotencyConflictError:
        pass

    # 4. Frozen wallet & insufficient funds guards
    svc.freeze_wallet("w_bob")
    try:
        svc.transfer("w_bob", "w_alice", 100, "USD", "frozen_tx")
        raise AssertionError("Frozen wallet must not transfer")
    except WalletFrozenError:
        pass

    try:
        svc.transfer("w_alice", "m_uber", 999_999, "USD", "overdraft_tx")
        raise AssertionError("Insufficient funds must fail")
    except InsufficientFundsError:
        pass

    # 5. Concurrency & deadlock-free lock ordering: bidirectional A <-> B storm
    concurrent_svc = WalletService(concurrency=PessimisticOrderedLockStrategy())
    concurrent_svc.create_wallet("w_a", "a", "USD")
    concurrent_svc.create_wallet("w_b", "b", "USD")
    concurrent_svc.topup("w_a", 100_000, "USD", "seed_a")
    concurrent_svc.topup("w_b", 100_000, "USD", "seed_b")

    errors: List[Exception] = []

    def bidir_worker(worker_id: int) -> None:
        try:
            for i in range(40):
                if (worker_id + i) % 2 == 0:
                    concurrent_svc.transfer("w_a", "w_b", 10, "USD", f"bidir_{worker_id}_{i}")
                else:
                    concurrent_svc.transfer("w_b", "w_a", 10, "USD", f"bidir_{worker_id}_{i}")
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=bidir_worker, args=(tid,)) for tid in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10.0)
        assert not t.is_alive(), "Deadlock detected!"
    assert not errors, f"Unexpected errors in bidirectional test: {errors}"
    total_ab = concurrent_svc.get_balance("w_a").total_minor + concurrent_svc.get_balance("w_b").total_minor
    assert total_ab == 200_000
    concurrent_svc.reconcile_all()

    # 6. Optimistic Concurrency Control (OCC) under concurrent contention
    occ_svc = WalletService(concurrency=OptimisticRetryStrategy(max_retries=25, base_backoff_sec=0.0005))
    occ_svc.create_wallet("w_occ_src", "src", "USD")
    occ_svc.create_wallet("w_occ_dst", "dst", "USD")
    occ_svc.topup("w_occ_src", 10_000, "USD", "occ_seed")

    occ_success = 0
    occ_insufficient = 0
    occ_lock = threading.Lock()

    def occ_worker(idx: int) -> None:
        nonlocal occ_success, occ_insufficient
        try:
            occ_svc.transfer("w_occ_src", "w_occ_dst", 2_000, "USD", f"occ_tx_{idx}")
            with occ_lock:
                occ_success += 1
        except InsufficientFundsError:
            with occ_lock:
                occ_insufficient += 1

    occ_threads = [threading.Thread(target=occ_worker, args=(i,)) for i in range(10)]
    for t in occ_threads:
        t.start()
    for t in occ_threads:
        t.join()

    assert occ_success == 5 and occ_insufficient == 5
    assert occ_svc.get_balance("w_occ_src").available_minor == 0
    assert occ_svc.get_balance("w_occ_dst").available_minor == 10_000
    occ_svc.reconcile_all()

    # 7. Hot-account sharding + scatter-credit + consolidation
    hot_svc = WalletService(concurrency=PessimisticOrderedLockStrategy())
    hot_svc.create_wallet("m_starbucks", "sbux", "USD", wallet_type=WalletType.MERCHANT, hot_shards=8)
    for i in range(24):
        uid = f"u_{i}"
        hot_svc.create_wallet(uid, uid, "USD")
        hot_svc.topup(uid, 500, "USD", f"top_{i}")

    def pay_hot(i: int) -> None:
        hot_svc.transfer(f"u_{i}", "m_starbucks", 500, "USD", f"pay_sbux_{i}", tx_type=TxType.MERCHANT_PAY)

    hot_threads = [threading.Thread(target=pay_hot, args=(i,)) for i in range(24)]
    for t in hot_threads:
        t.start()
    for t in hot_threads:
        t.join()

    summary = hot_svc.get_balance("m_starbucks")
    assert summary.shard_count == 8
    assert summary.available_minor == 24 * 500

    # Verify funds are distributed across >1 shard before consolidation
    non_empty_shards = sum(
        1 for sid in hot_svc.hot_router.all_shard_ids("m_starbucks")
        if hot_svc.store.get_wallet_snapshot(sid).available_minor > 0
    )
    assert non_empty_shards > 1

    swept = hot_svc.consolidate_hot_account("m_starbucks")
    assert swept > 0
    primary_bal = hot_svc.store.get_wallet_snapshot("m_starbucks#shard_0").available_minor
    assert primary_bal == 24 * 500
    hot_svc.reconcile_all()

    print("All Digital Wallet LLD tests passed!")


if __name__ == "__main__":
    run_tests()
